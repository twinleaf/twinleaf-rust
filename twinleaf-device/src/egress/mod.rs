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

use twinleaf_proto::packet::{lane_of, Header, Lane, Packet, PacketType, PacketView};
use twinleaf_proto::RpcRequestId;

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
        let len = match Header::parse_prefix(packet) {
            Ok(header) => header.packet_len(),
            Err(_) => return Err(Refused::NoPacket),
        };
        let capacity = self.bytes.as_ref().len();
        if len != packet.len() || len > Packet::MAX_SIZE.min(capacity) {
            return Err(Refused::Mismatched { len });
        }
        while self.head.at - self.oldest.at + len as u64 > capacity as u64 {
            self.oldest = self.after(self.oldest);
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
        let skipped =
            u32::try_from(self.oldest.seq.saturating_sub(place.next.seq)).unwrap_or(u32::MAX);
        place.next = place.next.max(self.oldest);
        if place.next == self.head {
            return (skipped, None);
        }
        let next = self.after(place.next);
        let len = (next.at - place.next.at) as usize;
        self.copy(place.next.at, &mut out[..len]);
        place.last = core::mem::replace(&mut place.next, next);
        (skipped, Some(len))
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

/// One port's replies in the order it sends them, each after the control written before it, the
/// deferred requests waiting in the slots their credits hold, and its credits: the free slots not
/// owed to a request it took.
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
    /// Reads `lane`'s ring at `place`, as [`Ring::read`] does.
    fn read(
        &mut self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>);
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
    /// Nothing until a lane is written.
    Idle,
}

/// One port's places in the rings, and what it holds back for its host.
#[derive(Clone, Debug, Default)]
pub struct Egress {
    control: Place,
    logs: Place,
    data: Place,
    behind: u32,
    stalled: bool,
    replaying: bool,
    fence: Option<Cursor>,
}

impl Egress {
    /// A port at the first packet of every ring since boot.
    pub const fn new() -> Self {
        Self {
            control: Place::BOOT,
            logs: Place::BOOT,
            data: Place::BOOT,
            behind: 0,
            stalled: false,
            replaying: false,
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
        self.replaying = false;
        self.stalled &= open;
        let replied = lanes.replied();
        if replied.is_none_or(|control| !self.control.reached(control)) {
            if let (_, Some(len)) = lanes.read(Lane::Control, &mut self.control, out) {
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
                self.replaying = true;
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
    /// logs back until it collects one and sending again a log it left.
    pub fn sent(&mut self, collected: bool) {
        match (collected, core::mem::take(&mut self.replaying)) {
            (true, true | false) | (false, false) => {}
            (false, true) => self.logs.rewind(),
        }
        self.stalled = !collected;
    }
}
