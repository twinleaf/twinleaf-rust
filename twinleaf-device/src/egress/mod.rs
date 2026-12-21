//! What a device keeps for the hosts on its ports and the order each port sends it in, as plain
//! state a platform locks and wakes around.
//!
//! Every port reads one ring of control, one of logs and one of data, each at its own pace, and
//! has a queue of its own for the replies to what it asked. A ring overwrites its oldest packet to
//! take a new one, and a port it overtakes skips to the oldest kept. A request takes one of its
//! port's credits before the device reads it and the reply gives it back once sent, so a reply
//! always finds room and a request waits instead. A port sends its control and replies in the
//! order they were written, then its logs, then its data.

#[cfg(test)]
mod tests;

use twinleaf_proto::heartbeat::Heartbeat;
use twinleaf_proto::packet::{self, lane_of, Header, Lane, Packet, PacketType, PacketView};
use twinleaf_proto::settings::Setting;
use twinleaf_proto::{DeviceRoute, RpcRequestId, SessionId};

use crate::device::Deferred;
use crate::rpc::Reply;

/// Bytes of control a ring keeps: setting announcements, heartbeats and device records, about
/// ninety announcements, room for a configuration load to announce at once with its children's.
pub const CONTROL_CAPACITY: usize = 3072;
/// Bytes of logs a ring keeps, about forty typical logs.
pub const LOG_CAPACITY: usize = 2048;
/// Milliseconds of every stream at decimation one a data ring holds, riding out a host that stops
/// reading for a USB scheduling hiccup or a delayed TCP ACK.
pub const STALL_MS: usize = 100;
/// The fewest bytes a data ring holds: eight packets of the largest size, which a hub's forwarded
/// child data can fill however slowly its own streams run.
pub const DATA_FLOOR: usize = 8 * Packet::MAX_SIZE;
/// The most bytes a data ring holds, an eighth of the smallest board's RAM.
pub const DATA_CEILING: usize = 16 * 1024;
/// Requests the device's inbox holds from all its ports, so it reads one before a port hands on
/// the next.
pub const INBOX: usize = 1;
/// Bytes each of a TCP port's socket buffers holds, four of the largest packets.
pub const SOCKET_BYTES: usize = 4 * Packet::MAX_SIZE;
/// Nanoseconds a shutdown waits for every port to drain before it resets regardless.
pub const FENCE_NS: u64 = 250_000_000;
/// What a port that the data ring overtook warns of, with how many samples it missed.
pub const LAGGED: &str = "the data lane has lagged a port";
/// Origins a leaf's control ring keeps the overwritten numbered control of: its own.
pub const LEAF_ORIGINS: usize = 1;
/// Origins a hub's control ring keeps the overwritten numbered control of: its own and its
/// children's.
pub const HUB_ORIGINS: usize = 32;

/// Bytes a second a stream at `rate` sends of `sample_size`-byte samples, each in its own packet.
pub const fn stream_bytes(rate: u32, sample_size: usize) -> usize {
    rate as usize * (Header::SIZE + twinleaf_proto::data::SAMPLE_HEADER_SIZE + sample_size)
}

/// Bytes a data ring holds for [`STALL_MS`] of streams sending `per_second` bytes, within
/// [`DATA_FLOOR`] and [`DATA_CEILING`].
pub const fn data_capacity(per_second: usize) -> usize {
    let stall = per_second * STALL_MS / 1000;
    match (stall < DATA_FLOOR, stall > DATA_CEILING) {
        (true, _) => DATA_FLOOR,
        (false, true) => DATA_CEILING,
        (false, false) => stall,
    }
}

/// A packet's sequence number and the ring byte it starts at, both counted from boot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cursor {
    seq: u64,
    at: u64,
}

/// Packets packed end to end in `bytes`, wrapping, which every port reads at its own pace.
#[derive(Clone)]
pub struct Ring<B: ?Sized = [u8]> {
    oldest: Cursor,
    head: Cursor,
    bytes: B,
}

/// Bytes a ring refuses to keep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// Bytes that do not start with a packet header.
    NoPacket,
    /// Bytes that are not the one packet of `len` bytes their header names, or a packet larger
    /// than [`Packet::MAX_SIZE`] or the ring.
    Mismatched {
        /// The length the header names.
        len: usize,
    },
}

impl<B> Ring<B> {
    /// A ring that has kept nothing in `bytes`.
    pub const fn new(bytes: B) -> Self {
        Self {
            oldest: Cursor { seq: 0, at: 0 },
            head: Cursor { seq: 0, at: 0 },
            bytes,
        }
    }
}

impl<B: AsRef<[u8]> + AsMut<[u8]> + ?Sized> Ring<B> {
    /// Appends a packet, overwriting the oldest to make room.
    pub fn push(&mut self, packet: &[u8]) -> Result<(), Refused> {
        self.put(packet, |_, _, _| {})
    }

    /// Appends a packet as [`Ring::push`] does, handing `overwritten` the ring, and where each
    /// packet it overwrites starts and ends.
    fn put(
        &mut self,
        packet: &[u8],
        mut overwritten: impl FnMut(&Self, Cursor, Cursor),
    ) -> Result<(), Refused> {
        let len = match Header::parse_prefix(packet) {
            Ok(header) => header.packet_len(),
            Err(_) => return Err(Refused::NoPacket),
        };
        let capacity = self.bytes.as_ref().len();
        if len != packet.len() || len > Packet::MAX_SIZE.min(capacity) {
            return Err(Refused::Mismatched { len });
        }
        while self.head.at - self.oldest.at + len as u64 > capacity as u64 {
            let next = self.after(self.oldest);
            overwritten(self, self.oldest, next);
            self.oldest = next;
        }
        let start = (self.head.at % capacity as u64) as usize;
        let (tail, wrapped) = packet.split_at(len.min(capacity - start));
        let bytes = self.bytes.as_mut();
        bytes[start..start + tail.len()].copy_from_slice(tail);
        bytes[..wrapped.len()].copy_from_slice(wrapped);
        self.head = Cursor {
            seq: self.head.seq + 1,
            at: self.head.at + len as u64,
        };
        Ok(())
    }

    /// Where the next packet goes.
    pub fn head(&self) -> Cursor {
        self.head
    }

    /// Reads the packet at `place` into `out` and steps past it, with how many packets the ring
    /// overwrote before `place` got to them; `None` once `place` has read them all.
    pub fn read(
        &self,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>) {
        let skipped = self.skip(place);
        if place.next == self.head {
            return (skipped, None);
        }
        let next = self.after(place.next);
        let len = (next.at - place.next.at) as usize;
        self.copy(place.next.at, &mut out[..len]);
        place.last = core::mem::replace(&mut place.next, next);
        (skipped, Some(len))
    }

    /// Steps `place` to the oldest packet kept, with how many the ring overwrote before `place`
    /// got to them.
    pub fn skip(&self, place: &mut Place) -> u32 {
        let skipped =
            u32::try_from(self.oldest.seq.saturating_sub(place.next.seq)).unwrap_or(u32::MAX);
        place.next = place.next.max(self.oldest);
        skipped
    }

    /// Where the packet after the one at `packet` starts.
    fn after(&self, packet: Cursor) -> Cursor {
        let mut header = [0; Header::SIZE];
        self.copy(packet.at, &mut header);
        let len = Header::parse(&header)
            .expect("a kept packet is one")
            .packet_len();
        Cursor {
            seq: packet.seq + 1,
            at: packet.at + len as u64,
        }
    }

    /// Fills `out` from byte `at` since boot, wrapping once.
    fn copy(&self, at: u64, out: &mut [u8]) {
        let bytes = self.bytes.as_ref();
        let start = (at % bytes.len() as u64) as usize;
        let split = out.len().min(bytes.len() - start);
        let (tail, wrapped) = out.split_at_mut(split);
        tail.copy_from_slice(&bytes[start..start + split]);
        wrapped.copy_from_slice(&bytes[..wrapped.len()]);
    }
}

/// One reader's place in a [`Ring`]: the next packet it reads and the one it read last.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Place {
    next: Cursor,
    last: Cursor,
}

impl Place {
    /// At the first packet since boot.
    pub const BOOT: Self = Self {
        next: Cursor { seq: 0, at: 0 },
        last: Cursor { seq: 0, at: 0 },
    };

    /// Steps back to the packet read last, so the next read returns it again.
    fn rewind(&mut self) {
        self.next = self.last;
    }

    /// Whether every packet before `fence` has been read.
    fn reached(&self, fence: Cursor) -> bool {
        self.next >= fence
    }
}

/// The origins whose numbered control a ring overwrote, the `K` it overwrote last, and the end
/// of the newest numbered packet it overwrote and can no longer mark: its floor.
#[derive(Clone)]
pub struct Overwritten<const K: usize> {
    origins: [Option<Origin>; K],
    floor: Option<Cursor>,
}

/// An origin's newest overwritten numbered packet: a setting announcement or a heartbeat that
/// carries its sequence, with its session, its sequence and where it ends.
#[derive(Clone, Copy)]
struct Origin {
    route: DeviceRoute,
    session: SessionId,
    seq: u32,
    through: Cursor,
}

/// What a port owes its host for the control it lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owed {
    /// Nothing: a marker stands for each origin's loss.
    Nothing,
    /// A heartbeat of `len` bytes, routed as its origin, carrying the session and sequence of the
    /// origin's newest lost numbered packet, which ends at `through`.
    Marker {
        /// Where the packet it stands for ends.
        through: Cursor,
        /// Its length.
        len: usize,
    },
    /// A loss no marker stands for.
    Discontinuity,
}

impl<const K: usize> Overwritten<K> {
    /// No origin and no floor.
    pub const fn new() -> Self {
        Self {
            origins: [None; K],
            floor: None,
        }
    }

    /// Appends `packet` to `ring` as [`Ring::push`] does, keeping the origin of each numbered
    /// packet it overwrites and raising the floor for each it cannot mark.
    pub fn push<B: AsRef<[u8]> + AsMut<[u8]> + ?Sized>(
        &mut self,
        ring: &mut Ring<B>,
        packet: &[u8],
    ) -> Result<(), Refused> {
        ring.put(packet, |ring, at, through| {
            let mut lost = [0; Packet::MAX_SIZE];
            let lost = &mut lost[..(through.at - at.at) as usize];
            ring.copy(at.at, lost);
            self.overwrite(lost, through);
        })
    }

    /// Writes into `out` the marker a port owes whose unmarked loss starts at `lost`: the one for
    /// the origin whose overwritten numbered packet ends first after it.
    pub fn owed(&self, lost: Cursor, out: &mut [u8; Packet::MAX_SIZE]) -> Owed {
        if self.floor > Some(lost) {
            return Owed::Discontinuity;
        }
        let first = (self.origins.iter().flatten())
            .filter(|origin| origin.through > lost)
            .min_by_key(|origin| origin.through);
        let Some(origin) = first else {
            return Owed::Nothing;
        };
        let settings = Some(origin.seq);
        let session = origin.session;
        let beat = (Heartbeat::Session { session, settings })
            .write(out)
            .expect("a heartbeat fits a packet");
        let len = packet::write_routing(out, beat, origin.route).expect("a route fits a packet");
        let through = origin.through;
        Owed::Marker { through, len }
    }

    /// Keeps the origin of numbered `packet`, overwritten up to `through`; a new session, an
    /// announcement with no session kept, or the oldest origin it displaces raises the floor.
    fn overwrite(&mut self, packet: &[u8], through: Cursor) {
        let Ok((view, _)) = PacketView::parse_prefix(packet) else {
            return;
        };
        let Ok(route) = view.route() else {
            return;
        };
        let (session, seq) = match view.header.ptype {
            PacketType::HEARTBEAT => match Heartbeat::parse(view.payload) {
                Some(Heartbeat::Session {
                    session,
                    settings: Some(seq),
                }) => (Some(session), seq),
                Some(Heartbeat::Session { settings: None, .. } | Heartbeat::Any(_)) | None => {
                    return
                }
            },
            PacketType::SETTING => match Setting::parse(view.payload) {
                Some(Setting { seq: Some(seq), .. }) => (None, seq),
                Some(Setting { seq: None, .. }) | None => return,
            },
            _ => return,
        };
        let kept = (self.origins.iter_mut().flatten()).find(|origin| origin.route == route);
        match (kept, session) {
            (Some(origin), Some(session)) => {
                if origin.session != session {
                    self.floor = self.floor.max(Some(origin.through));
                }
                *origin = Origin {
                    route,
                    session,
                    seq,
                    through,
                };
            }
            (Some(origin), None) => (origin.seq, origin.through) = (seq, through),
            (None, Some(session)) => {
                let origin = Origin {
                    route,
                    session,
                    seq,
                    through,
                };
                let oldest =
                    (self.origins.iter_mut()).min_by_key(|slot| slot.map(|kept| kept.through));
                let displaced = match oldest {
                    Some(slot) => slot.replace(origin).map(|displaced| displaced.through),
                    None => Some(through),
                };
                self.floor = self.floor.max(displaced);
            }
            (None, None) => self.floor = self.floor.max(Some(through)),
        }
    }
}

impl<const K: usize> Default for Overwritten<K> {
    fn default() -> Self {
        Self::new()
    }
}

/// One port's replies in the order it sends them, each after the control written before it, the
/// deferred requests waiting in the slots their credits hold, and its credits: the free slots not
/// owed to a request it took.
#[derive(Clone)]
pub struct Replies<S: ?Sized = [Slot]> {
    credits: usize,
    written: u64,
    sent: u64,
    slots: S,
}

/// A deferred request a slot keeps: the `seq`th to arrive, waiting for its worker or `served` by
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Kept {
    /// Its place among every deferred request's arrivals.
    pub seq: u64,
    /// The id its answer carries.
    pub id: RpcRequestId,
    /// What it asks of its worker.
    pub work: Deferred,
    /// Whether its worker serves it.
    pub served: bool,
}

/// One slot of a port's replies.
#[derive(Clone)]
pub struct Slot(Held);

/// What a slot holds.
#[derive(Clone)]
enum Held {
    Free,
    Kept(Kept, Reply),
    Ready {
        write: u64,
        control: Cursor,
        reply: Packet,
    },
}

impl<const DEPTH: usize> Replies<[Slot; DEPTH]> {
    /// `DEPTH` free slots, with no credits until [`Replies::open`].
    pub const fn new() -> Self {
        Self {
            credits: 0,
            written: 0,
            sent: 0,
            slots: [const { Slot(Held::Free) }; DEPTH],
        }
    }
}

impl<const DEPTH: usize> Default for Replies<[Slot; DEPTH]> {
    fn default() -> Self {
        Self::new()
    }
}

impl Replies {
    /// Gives a credit for every free slot, as the device opens.
    pub fn open(&mut self) {
        self.credits = (self.slots.iter())
            .filter(|slot| matches!(slot.0, Held::Free))
            .count();
    }

    /// Takes a credit for a request, if one is free.
    pub fn credit(&mut self) -> bool {
        match self.credits.checked_sub(1) {
            Some(left) => {
                self.credits = left;
                true
            }
            None => false,
        }
    }

    /// Gives back a credit whose request will not be answered here.
    pub fn refund(&mut self) {
        self.credits += 1;
    }

    /// Queues a reply to go after the control before `control`, the control ring's head; whether
    /// a slot was free.
    pub fn push(&mut self, control: Cursor, reply: Packet) -> bool {
        let Some(slot) = (self.slots.iter_mut()).find(|slot| matches!(slot.0, Held::Free)) else {
            return false;
        };
        self.written += 1;
        slot.0 = Held::Ready {
            write: self.written,
            control,
            reply,
        };
        true
    }

    /// Takes the reply written first, giving back the credit its request held.
    pub fn pop(&mut self) -> Option<Packet> {
        let next = self.sent + 1;
        let first = (self.slots.iter_mut()).find(|slot| slot.written() == Some(next))?;
        match core::mem::replace(&mut first.0, Held::Free) {
            Held::Ready { reply, .. } => {
                self.sent = next;
                self.refund();
                Some(reply)
            }
            held @ (Held::Free | Held::Kept(..)) => {
                first.0 = held;
                None
            }
        }
    }

    /// The control ring's head as the reply written first was queued, if one is.
    pub fn queued(&self) -> Option<Cursor> {
        let next = self.sent + 1;
        self.slots.iter().find_map(|slot| match slot.0 {
            Held::Ready { write, control, .. } if write == next => Some(control),
            Held::Free | Held::Kept(..) | Held::Ready { .. } => None,
        })
    }

    /// Credits free.
    pub fn credits(&self) -> usize {
        self.credits
    }

    /// Keeps request `id`, the `seq`th deferred request to arrive, in a free slot to wait for
    /// `work` with `args`; whether a slot was free and the arguments fit.
    pub fn park(&mut self, seq: u64, id: RpcRequestId, work: Deferred, args: &[u8]) -> bool {
        let (Some(slot), Ok(args)) = (
            (self.slots.iter_mut()).find(|slot| matches!(slot.0, Held::Free)),
            Reply::from_slice(args),
        ) else {
            return false;
        };
        let served = false;
        slot.0 = Held::Kept(
            Kept {
                seq,
                id,
                work,
                served,
            },
            args,
        );
        true
    }

    /// Every deferred request kept here.
    pub fn kept(&self) -> impl Iterator<Item = Kept> + '_ {
        self.slots.iter().filter_map(|slot| match slot.0 {
            Held::Kept(kept, _) => Some(kept),
            Held::Free | Held::Ready { .. } => None,
        })
    }

    /// Hands the `seq`th request to its worker, with its arguments, if it waits here.
    pub fn serve(&mut self, seq: u64) -> Option<Reply> {
        self.slots.iter_mut().find_map(|slot| match &mut slot.0 {
            Held::Kept(kept, args) if kept.seq == seq && !kept.served => {
                kept.served = true;
                Some(core::mem::take(args))
            }
            Held::Free | Held::Kept(..) | Held::Ready { .. } => None,
        })
    }

    /// Answers the `seq`th request, waiting or served here, with `reply` to go after the control
    /// before `control`.
    pub fn fill(&mut self, seq: u64, control: Cursor, reply: Packet) {
        let asked = (self.slots.iter_mut())
            .find(|slot| matches!(&slot.0, Held::Kept(kept, _) if kept.seq == seq));
        if let Some(slot) = asked {
            self.written += 1;
            slot.0 = Held::Ready {
                write: self.written,
                control,
                reply,
            };
        }
    }

    /// Frees every slot a request waits or is served in, as its host let the port go.
    pub fn close(&mut self) {
        let asked = (self.slots.iter_mut())
            .filter(|slot| matches!(slot.0, Held::Kept(..)))
            .map(|slot| slot.0 = Held::Free)
            .count();
        self.credits += asked;
    }
}

impl Slot {
    /// When the reply it holds was written, if it holds one.
    fn written(&self) -> Option<u64> {
        match self.0 {
            Held::Ready { write, .. } => Some(write),
            Held::Free | Held::Kept(..) => None,
        }
    }
}

/// Where a packet a device writes goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// To the replies of the port that asked.
    Reply,
    /// To the control ring.
    Control,
    /// To the data ring.
    Data,
    /// To the log ring, a log or a packet of no lane.
    Event,
}

/// Where `packet` goes by the lane [`lane_of`] names, or `None` for bytes that are no packet.
pub fn route(packet: &[u8]) -> Option<Route> {
    let (view, _) = PacketView::parse_prefix(packet).ok()?;
    Some(match lane_of(view) {
        Some(Lane::Control) => match view.header.ptype {
            PacketType::RPC_REP | PacketType::RPC_ERROR => Route::Reply,
            _ => Route::Control,
        },
        Some(Lane::Data) => Route::Data,
        Some(Lane::Event) | None => Route::Event,
    })
}

/// One port's lanes as its platform reaches them, each read registering to be woken by a write
/// if it finds nothing.
pub trait Outbound {
    /// The control ring's head as the oldest reply was queued, as [`Replies::queued`] says.
    fn replied(&mut self) -> Option<Cursor>;
    /// Takes the oldest reply into `out`, returning its length.
    fn reply(&mut self, out: &mut [u8; Packet::MAX_SIZE]) -> Option<usize>;
    /// Steps `place` past what `lane`'s ring overwrote, as [`Ring::skip`] does.
    fn skip(&mut self, lane: Lane, place: &mut Place) -> u32;
    /// Reads `lane`'s ring at `place`, as [`Ring::read`] does.
    fn read(
        &mut self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>);
    /// What the port owes whose unmarked loss of control starts at `lost`, as
    /// [`Overwritten::owed`] writes it.
    fn owed(&mut self, lost: Cursor, out: &mut [u8; Packet::MAX_SIZE]) -> Owed;
    /// The fence a shutdown set this port since it last asked, the log ring's head then.
    fn fenced(&mut self) -> Option<Cursor>;
}

/// What a port sends next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// A packet of `len` bytes on `lane`, a reply's being control.
    Packet {
        /// The lane it was read from.
        lane: Lane,
        /// Its length.
        len: usize,
    },
    /// A sample of `len` bytes, the data ring having overtaken the port `behind` samples in all,
    /// a power of two, which it warns of with [`LAGGED`].
    Lagged {
        /// The sample's length.
        len: usize,
        /// The samples missed since boot.
        behind: u32,
    },
    /// Everything before the fence is sent: flush, and report the port drained.
    Flush,
    /// The control ring overwrote what the port owed and no marker stands for: reset its link.
    Discontinuity,
    /// Nothing until a lane is written.
    Idle,
}

/// One port's places in the rings, and what it holds back for its host.
#[derive(Clone, Debug, Default)]
pub struct Egress {
    control: Place,
    lost: Option<(Cursor, Cursor)>,
    logs: Place,
    data: Place,
    behind: u32,
    stalled: bool,
    handed: Handed,
    fence: Option<Cursor>,
}

/// What [`Egress::next`] handed out last, which its host's collecting or leaving settles.
#[derive(Clone, Copy, Debug, Default)]
enum Handed {
    #[default]
    Gone,
    Control,
    Marker(Cursor),
    Log,
}

impl Egress {
    /// A port at the first packet of every ring since boot.
    pub const fn new() -> Self {
        Self {
            control: Place::BOOT,
            lost: None,
            logs: Place::BOOT,
            data: Place::BOOT,
            behind: 0,
            stalled: false,
            handed: Handed::Gone,
            fence: None,
        }
    }

    /// Copies what the port sends next into `out`: its control and replies in write order, then,
    /// if `open` and the host collected the last packet, its logs, then its data.
    ///
    /// A fenced port flushes once its control and replies are sent and, if `open`, its logs
    /// before the fence; a closed one discards all it reads.
    pub fn next(
        &mut self,
        lanes: &mut impl Outbound,
        open: bool,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> Next {
        self.handed = Handed::Gone;
        self.stalled &= open;
        let next = self.control.next;
        if lanes.skip(Lane::Control, &mut self.control) > 0 {
            self.lost.get_or_insert((next, next));
        }
        let replied = lanes.replied();
        if let Some((from, marked)) = self.lost {
            match lanes.owed(marked, out) {
                Owed::Marker { through, len } => {
                    if replied.is_none_or(|control| from < control) {
                        self.handed = Handed::Marker(through);
                        let lane = Lane::Control;
                        return Next::Packet { lane, len };
                    }
                }
                Owed::Nothing => self.lost = None,
                Owed::Discontinuity => {
                    self.lost = None;
                    return Next::Discontinuity;
                }
            }
        }
        if self.lost.is_none() && replied.is_none_or(|control| !self.control.reached(control)) {
            if let (_, Some(len)) = lanes.read(Lane::Control, &mut self.control, out) {
                self.handed = Handed::Control;
                let lane = Lane::Control;
                return Next::Packet { lane, len };
            }
        }
        if let Some(len) = replied.and_then(|_| lanes.reply(out)) {
            let lane = Lane::Control;
            return Next::Packet { lane, len };
        }
        if let Some(at) = lanes.fenced() {
            self.fence = Some(at);
        }
        if self.fence.is_some_and(|at| !open || self.logs.reached(at)) {
            self.fence = None;
            return Next::Flush;
        }
        if open && !self.stalled {
            if let (_, Some(len)) = lanes.read(Lane::Event, &mut self.logs, out) {
                self.handed = Handed::Log;
                let lane = Lane::Event;
                return Next::Packet { lane, len };
            }
        }
        let (missed, sample) = lanes.read(Lane::Data, &mut self.data, out);
        self.behind = self.behind.saturating_add(missed);
        match (sample, missed > 0 && open && self.behind.is_power_of_two()) {
            (Some(len), true) => Next::Lagged {
                len,
                behind: self.behind,
            },
            (Some(len), false) => Next::Packet {
                lane: Lane::Data,
                len,
            },
            (None, true | false) => Next::Idle,
        }
    }

    /// Records whether the host collected the packet [`Egress::next`] handed out last, holding
    /// logs back until it collects one and sending again the control or log it left.
    pub fn sent(&mut self, collected: bool) {
        match (core::mem::take(&mut self.handed), collected) {
            (Handed::Control, false) => self.control.rewind(),
            (Handed::Log, false) => self.logs.rewind(),
            (Handed::Marker(through), true) => {
                self.lost = self.lost.map(|(from, _)| (from, through))
            }
            (Handed::Gone | Handed::Control | Handed::Log, true)
            | (Handed::Gone | Handed::Marker(_), false) => {}
        }
        self.stalled = !collected;
    }
}
