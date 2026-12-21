//! A device's control actor and its ports as one sans-IO host: [`Host::handle`] takes what the
//! driver's links, storage, acquisition and board did, [`Host::poll`] says what the driver does
//! next, [`Host::poll_port`] what each port sends, and [`Host::deadline_ns`] when to poll again.

use twinleaf_proto::log::{LogLevel, LogMessage};
use twinleaf_proto::packet::{Lane, Packet, PacketType, PacketView};
use twinleaf_proto::rpc::RpcError;
use twinleaf_proto::{RpcRequestId, SessionId};

use crate::control::{self, Asker, Asking, Control, Effects, Event, Seen};
use crate::data::Streams;
use crate::declare::Board;
use crate::device::{self, FlashOp, Identity, Pending, Restart, SyncRequest, DEFAULT_LOGLEVEL};
use crate::egress::{
    self, Cursor, Egress, Next, Outbound, Overwritten, Owed, Place, Refused, Replies, Ring, Route,
};
use crate::rpc::RpcSpec;
use crate::{Device, Sink};

#[cfg(test)]
mod tests;

/// Nanoseconds after boot an image no request vouched for is confirmed regardless.
pub const CONFIRM_NS: u64 = 300_000_000_000;
/// Nanoseconds between lifetime checkpoints, counted from boot.
pub const CHECKPOINT_NS: u64 = 3_600_000_000_000;
/// Nanoseconds a failed lifetime checkpoint waits to try again.
pub const RETRY_NS: u64 = 60_000_000_000;

/// What happened, as a host's driver hands it in.
pub enum Input<'p> {
    /// The configuration and lifetime hours [`Output::Load`] read.
    Loaded {
        /// The configuration stored.
        image: Result<&'p [u8], RpcError>,
        /// The lifetime hours stored.
        hours: Result<u32, RpcError>,
        /// Why the device last restarted.
        restart: Restart,
    },
    /// The storage operation under way finished: what a flash operation answers, the
    /// configuration a `dev.conf.load` read, or nothing.
    Flashed(Result<&'p [u8], RpcError>),
    /// The acquisition's outcome for the request it took.
    Acquired(Result<(), RpcError>),
    /// The acquisition request [`Output::Withdraw`] asked back, `unserved` if it still waited.
    Withdrawn {
        /// Whether the acquisition had not taken it.
        unserved: bool,
    },
    /// The board's answer to [`Output::Call`].
    Answered {
        /// The port that asked.
        port: usize,
        /// The id the answer carries.
        id: RpcRequestId,
        /// The answer.
        result: Result<&'p [u8], RpcError>,
    },
    /// The time status the synchronization stored, for `sync.status`.
    Status(u8),
    /// A host holds `port`, hearing its logs if `listening`.
    Connected {
        /// The port.
        port: usize,
        /// Whether the host hears logs, which a UART's parent does once it speaks.
        listening: bool,
    },
    /// The host let this port go.
    Disconnected(usize),
    /// A port's host sent `packet`.
    Received {
        /// The port.
        port: usize,
        /// The packet.
        packet: &'p [u8],
    },
    /// This port's link took the packet it was handed, and has room for the next.
    Room(usize),
    /// This port's link gave up on the packet it was handed, its host not collecting.
    Uncollected(usize),
    /// This port's link flushed for [`Outgoing::Flush`].
    Flushed(usize),
    /// A packet a child sent up wearing its hop, a reply to `asking`.
    Forward {
        /// The packet.
        packet: &'p [u8],
        /// The port whose request it answers.
        asking: Option<usize>,
    },
    /// A credit of this port whose request a child will not answer.
    Refund(usize),
}

/// What a host's driver does next.
#[allow(clippy::large_enum_variant)]
pub enum Output {
    /// Read the configuration and lifetime hours stored, for [`Input::Loaded`].
    Load,
    /// Mark the running image good, then hand in [`Input::Flashed`].
    Confirm,
    /// Store these lifetime hours, then hand in [`Input::Flashed`].
    Lifetime(u32),
    /// Do this flash operation, then hand in [`Input::Flashed`].
    Flash(FlashOp),
    /// Hand the acquisition this request, which [`Input::Acquired`] answers.
    Acquire(SyncRequest),
    /// Take back the acquisition request if it still waits, for [`Input::Withdrawn`].
    Withdraw,
    /// Answer request `id` of `port` for the entry `name`, its arguments the buffer's first `len`
    /// bytes, with [`Input::Answered`].
    Call {
        /// The port that asked.
        port: usize,
        /// The id the answer carries.
        id: RpcRequestId,
        /// The name the table declares.
        name: &'static str,
        /// The length of its arguments.
        len: usize,
    },
    /// Hand the hub the buffer's first `len` bytes, which `port`'s host sent toward a child; an
    /// RPC_REQ, parseable or not, holds a credit of `port` until its one answer or a refund.
    Route {
        /// The port it came in on.
        port: usize,
        /// Its length.
        len: usize,
    },
    /// Gate the platform's own logs at this level.
    LogLevel(LogLevel),
    /// Every port sent what came before the shutdown, or its time is up: reset.
    Reset,
    /// Nothing until an input or [`Host::deadline_ns`].
    Idle,
}

/// What a port's driver hands its link next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outgoing {
    /// The buffer's first `len` bytes, read from `lane`, for [`Input::Room`] or
    /// [`Input::Uncollected`].
    Transmit {
        /// The lane it was read from, a reply's being control.
        lane: Lane,
        /// Its length.
        len: usize,
    },
    /// Flush the link, then hand in [`Input::Flushed`].
    Flush,
    /// The port lost control no marker stands for: reset the link, closing it, detaching it or
    /// falling silent past its parent's unplug time, then hand in [`Input::Disconnected`].
    Discontinuity,
    /// Nothing until a ring is written or an input.
    Idle,
}

/// The rings every port reads, one for each lane, which tasks on other executors may write, and
/// each port's replies.
pub trait Buffers {
    /// Appends `packet` to `lane`'s ring, as [`Ring::push`] does.
    fn push(&mut self, lane: Lane, packet: &[u8]) -> Result<(), Refused>;
    /// Where `lane`'s next packet goes.
    fn head(&self, lane: Lane) -> Cursor;
    /// Steps `place` past what `lane`'s ring overwrote, as [`Ring::skip`] does.
    fn skip(&self, lane: Lane, place: &mut Place) -> u32;
    /// Reads `lane`'s ring at `place`, as [`Ring::read`] does.
    fn read(
        &self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>);
    /// What a port owes whose unmarked loss of control starts at `lost`, as
    /// [`Overwritten::owed`] writes it.
    fn owed(&self, lost: Cursor, out: &mut [u8; Packet::MAX_SIZE]) -> Owed;
    /// `port`'s replies and their credits.
    fn replies(&mut self, port: usize) -> &mut Replies;
    /// Every log the device writes, before `dev.loglevel` decides which reach a host.
    fn logged(&mut self, _log: LogMessage<'_>) {}
}

/// Buffers a host owns outright, for a platform whose every writer runs where the host does.
pub struct Owned<B, const PORTS: usize, const DEPTH: usize, const ORIGINS: usize> {
    control: Ring<B>,
    overwritten: Overwritten<ORIGINS>,
    logs: Ring<B>,
    data: Ring<B>,
    replies: [Replies<[egress::Slot; DEPTH]>; PORTS],
}

impl<B, const PORTS: usize, const DEPTH: usize, const ORIGINS: usize>
    Owned<B, PORTS, DEPTH, ORIGINS>
{
    /// Empty rings in `control`, `logs` and `data`, and `DEPTH` free reply slots for each port.
    pub const fn new(control: B, logs: B, data: B) -> Self {
        Self {
            control: Ring::new(control),
            overwritten: Overwritten::new(),
            logs: Ring::new(logs),
            data: Ring::new(data),
            replies: [const { Replies::new() }; PORTS],
        }
    }

    fn ring(&self, lane: Lane) -> &Ring<B> {
        match lane {
            Lane::Control => &self.control,
            Lane::Event => &self.logs,
            Lane::Data => &self.data,
        }
    }
}

impl<
        B: AsRef<[u8]> + AsMut<[u8]>,
        const PORTS: usize,
        const DEPTH: usize,
        const ORIGINS: usize,
    > Buffers for Owned<B, PORTS, DEPTH, ORIGINS>
{
    fn push(&mut self, lane: Lane, packet: &[u8]) -> Result<(), Refused> {
        match lane {
            Lane::Control => self.overwritten.push(&mut self.control, packet),
            Lane::Event => self.logs.push(packet),
            Lane::Data => self.data.push(packet),
        }
    }

    fn head(&self, lane: Lane) -> Cursor {
        self.ring(lane).head()
    }

    fn skip(&self, lane: Lane, place: &mut Place) -> u32 {
        self.ring(lane).skip(place)
    }

    fn read(
        &self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>) {
        self.ring(lane).read(place, out)
    }

    fn owed(&self, lost: Cursor, out: &mut [u8; Packet::MAX_SIZE]) -> Owed {
        self.overwritten.owed(lost, out)
    }

    fn replies(&mut self, port: usize) -> &mut Replies {
        &mut self.replies[port]
    }
}

/// What a port lost of each lane since boot, each count holding at its most.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Losses {
    /// Control other than replies the control ring overwrote before the port read it.
    pub announcements: u32,
    /// Logs the log ring overwrote before the port read them.
    pub events: u32,
    /// Samples the data ring overwrote before the port read them.
    pub data: u32,
    /// Replies with no slot to go to.
    pub replies: u32,
}

impl core::ops::Add for Losses {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            announcements: self.announcements.saturating_add(other.announcements),
            events: self.events.saturating_add(other.events),
            data: self.data.saturating_add(other.data),
            replies: self.replies.saturating_add(other.replies),
        }
    }
}

/// Who holds a port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holder {
    /// No host: the port discards what it reads.
    Absent,
    /// A host that hears all but logs, as a UART's parent does until it speaks.
    Silent,
    /// A host that hears everything.
    Listening,
}

/// What a port's link does with what the port handed it last.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    /// Nothing: it takes the next packet.
    Ready,
    /// It sends a packet.
    Sending,
    /// It flushes what came before a fence.
    Flushing,
    /// It resets after a loss no marker stands for, until its host lets the port go.
    Resetting,
}

/// One port: its places in the rings, the fence a shutdown set it and whether it still drains for
/// it, what its link does, who holds it, and what it lost.
pub struct Port {
    egress: Egress,
    fence: Option<Cursor>,
    draining: bool,
    link: Link,
    holder: Holder,
    losses: Losses,
}

impl Port {
    /// A port no host holds at the first packet of every ring since boot.
    fn new() -> Self {
        Self {
            egress: Egress::new(),
            fence: None,
            draining: false,
            link: Link::Ready,
            holder: Holder::Absent,
            losses: Losses::default(),
        }
    }

    /// What the port, `port` of `buffers`, hands its link next, read into `out`: nothing while the
    /// link is busy, and nothing while no host holds the port, all it reads discarded.
    fn poll(
        &mut self,
        buffers: &mut impl Buffers,
        port: usize,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> Next {
        while self.link == Link::Ready {
            let mut lanes = Reading {
                buffers: &mut *buffers,
                port,
                fence: &mut self.fence,
                losses: (self.holder != Holder::Absent).then_some(&mut self.losses),
            };
            let next = self
                .egress
                .next(&mut lanes, self.holder == Holder::Listening, out);
            match (next, self.holder) {
                (Next::Packet { .. } | Next::Lagged { .. }, Holder::Silent | Holder::Listening) => {
                    self.link = Link::Sending
                }
                (Next::Flush, Holder::Silent | Holder::Listening) => self.link = Link::Flushing,
                (Next::Discontinuity, Holder::Silent | Holder::Listening) => {
                    self.link = Link::Resetting
                }
                (
                    Next::Packet { .. } | Next::Lagged { .. } | Next::Flush | Next::Discontinuity,
                    Holder::Absent,
                ) => {
                    self.egress.sent(true);
                    continue;
                }
                (Next::Idle, Holder::Absent | Holder::Silent | Holder::Listening) => {}
            }
            return next;
        }
        Next::Idle
    }

    /// The link took the packet [`Port::poll`] handed it, and its host `collected` it or left it.
    fn sent(&mut self, collected: bool) {
        self.egress.sent(collected);
        self.link = Link::Ready;
    }

    /// The link flushed what came before the fence, which drains the port.
    fn flushed(&mut self) {
        if self.link == Link::Flushing {
            (self.link, self.draining) = (Link::Ready, false);
        }
    }

    /// A host takes the port, hearing its logs if `listening`.
    fn connect(&mut self, listening: bool) {
        self.holder = match listening {
            true => Holder::Listening,
            false => Holder::Silent,
        };
    }

    /// Its host lets the port go, the requests waiting or served in `replies` freeing their slots
    /// and the link what it held, which drains it.
    fn disconnect(&mut self, replies: &mut Replies) {
        replies.close();
        (self.holder, self.link, self.draining) = (Holder::Absent, Link::Ready, false);
    }

    /// Fences the port at `at`, the log ring's head, to drain once it has sent what came before
    /// if a host holds it.
    fn fence(&mut self, at: Cursor) {
        self.fence = Some(at);
        self.draining = self.holder != Holder::Absent;
    }

    /// Queues `reply` in `replies` after the control before `control`, the control ring's head,
    /// counting it lost if no slot is free.
    fn reply(&mut self, replies: &mut Replies, control: Cursor, reply: Packet) {
        if !replies.push(control, reply) {
            self.losses.replies = self.losses.replies.saturating_add(1);
        }
    }

    /// Who holds it.
    pub fn holder(&self) -> Holder {
        self.holder
    }

    /// What it lost while a host held it.
    pub fn losses(&self) -> Losses {
        self.losses
    }
}

/// The storage lane, which does one thing at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Storage {
    /// The boot's load is owed.
    Unloaded,
    /// The boot's load is under way.
    Loading,
    /// Nothing.
    Idle,
    /// A flash operation, whose outcome the control actor hears as `Outcome` says.
    Flashing(Outcome),
    /// The running image's confirmation.
    Confirming,
    /// Storing these lifetime hours.
    Checkpointing(u32),
}

/// How the control actor hears a flash operation's outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Loaded,
    Upgraded,
    Flashed,
}

/// Whether the running image is confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Confirm {
    /// Not yet, and not asked for until a request vouches for it or this nanosecond.
    Waiting(u64),
    /// Owed to the storage lane.
    Owed,
    /// Done.
    Done,
}

/// The lifetime hours stored last and when the next checkpoint is due.
#[derive(Clone, Copy, Debug)]
struct Checkpoint {
    saved: u32,
    due: u64,
}

/// A device's control actor, its ports and the buffers they read, with what it owes the driver.
pub struct Host<S: Board, B, const PORTS: usize> {
    control: Control<S>,
    wires: Wires<B, PORTS>,
    inbox: Option<(usize, Packet)>,
    routed: Option<(usize, Packet)>,
    shutdown: Option<u64>,
    storage: Storage,
    flash: Option<FlashOp>,
    confirm: Confirm,
    checkpoint: Option<Checkpoint>,
    acquire: Option<SyncRequest>,
    withdrawing: bool,
    loglevel: LogLevel,
    time_status: u8,
    booted_ns: u64,
}

impl<S: Board, B: Buffers, const PORTS: usize> Host<S, B, PORTS> {
    /// A device powered on at `now_ns` in `session` as [`Device::new`] opens one, its session on
    /// `buffers`, every port free with a credit for each reply slot, and the boot's load owed.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        identity: Identity,
        session: SessionId,
        table: &'static [RpcSpec],
        settings: S,
        password: &str,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
        buffers: B,
    ) -> Self {
        let mut wires = Wires {
            buffers,
            ports: core::array::from_fn(|_| Port::new()),
            unasked: 0,
            loglevel: DEFAULT_LOGLEVEL,
        };
        (0..PORTS).for_each(|port| wires.buffers.replies(port).open());
        let mut lanes = Asking {
            wires: &mut wires,
            port: None,
        };
        let device = Device::new(
            identity, session, table, settings, password, now_ns, streams, &mut lanes,
        );
        Self {
            loglevel: device.loglevel(),
            control: Control::new(device),
            wires,
            inbox: None,
            routed: None,
            shutdown: None,
            storage: Storage::Unloaded,
            flash: None,
            confirm: Confirm::Waiting(now_ns + CONFIRM_NS),
            checkpoint: None,
            acquire: None,
            withdrawing: false,
            time_status: 0,
            booted_ns: now_ns,
        }
    }

    /// Takes `input` at `now_ns`; false only for a packet received while the inbox, the toward
    /// a child, or its port's credits have no room, which the port hands in again later.
    pub fn handle(
        &mut self,
        input: Input<'_>,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
    ) -> bool {
        match input {
            Input::Loaded {
                image,
                hours,
                restart,
            } => match self.storage {
                Storage::Loading => {
                    self.storage = Storage::Idle;
                    if let Ok(saved) = hours {
                        self.control.device.restore_lifetime(saved);
                        let due = self.booted_ns + CHECKPOINT_NS;
                        self.checkpoint = Some(Checkpoint { saved, due });
                    }
                    self.step(Event::Loaded(Some(restart), image), now_ns, streams);
                    self.step(Event::Tick, now_ns, streams);
                }
                Storage::Unloaded
                | Storage::Idle
                | Storage::Flashing(_)
                | Storage::Confirming
                | Storage::Checkpointing(_) => {}
            },
            Input::Flashed(result) => match core::mem::replace(&mut self.storage, Storage::Idle) {
                Storage::Flashing(Outcome::Loaded) => {
                    self.step(Event::Loaded(None, result), now_ns, streams);
                }
                Storage::Flashing(Outcome::Upgraded) => {
                    self.step(Event::Upgraded(result.map(|_| ())), now_ns, streams);
                }
                Storage::Flashing(Outcome::Flashed) => {
                    self.step(Event::Flashed(result), now_ns, streams);
                }
                Storage::Confirming => self.confirm = Confirm::Done,
                Storage::Checkpointing(hours) => {
                    if let Some(at) = &mut self.checkpoint {
                        (at.saved, at.due) = match result {
                            Ok(_) => (hours, now_ns),
                            Err(_) => (at.saved, now_ns + RETRY_NS),
                        };
                    }
                }
                unasked @ (Storage::Unloaded | Storage::Loading | Storage::Idle) => {
                    self.storage = unasked
                }
            },
            Input::Acquired(result) => {
                self.step(Event::Acquired(result), now_ns, streams);
            }
            Input::Withdrawn { unserved } => {
                self.withdrawing = false;
                self.step(Event::Expired { unserved }, now_ns, streams);
            }
            Input::Answered { port, id, result } => {
                let mut lanes = Asking {
                    wires: &mut self.wires,
                    port: Some(port),
                };
                device::answer(Pending::local(id), result, &mut lanes);
            }
            Input::Status(code) => self.time_status = code,
            Input::Connected { port, listening } => self.wires.ports[port].connect(listening),
            Input::Disconnected(port) => {
                self.wires.ports[port].disconnect(self.wires.buffers.replies(port))
            }
            Input::Received { port, packet } => return self.receive(port, packet),
            Input::Room(port) => self.wires.ports[port].sent(true),
            Input::Uncollected(port) => self.wires.ports[port].sent(false),
            Input::Flushed(port) => self.wires.ports[port].flushed(),
            Input::Forward { packet, asking } => self.wires.write(packet, asking),
            Input::Refund(port) => self.wires.buffers.replies(port).refund(),
        }
        true
    }

    /// What the driver does next at `now_ns`, a call's arguments or a routed packet in `out`.
    pub fn poll(
        &mut self,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> Output {
        loop {
            if let Some(output) = self.store(now_ns) {
                return output;
            }
            if matches!(self.storage, Storage::Unloaded | Storage::Loading) {
                return Output::Idle;
            }
            let drained = self.wires.ports.iter().all(|port| !port.draining);
            if self.shutdown.is_some_and(|due| due <= now_ns || drained) {
                return Output::Reset;
            }
            if let Some(request) = self.acquire.take() {
                return Output::Acquire(request);
            }
            let level = self.wires.loglevel;
            if core::mem::replace(&mut self.loglevel, level) != level {
                return Output::LogLevel(level);
            }
            if !self.withdrawing && self.control.deadline().is_some_and(|due| due <= now_ns) {
                self.withdrawing = true;
                return Output::Withdraw;
            }
            if let Some((port, request)) = self.inbox.take() {
                let (view, _) = PacketView::parse_prefix(request.as_slice()).expect("a packet");
                let call = self.step(Event::Packet(port, view), now_ns, streams);
                if let Some((Asker { id, port }, name, args)) = call {
                    out[..args.len()].copy_from_slice(args);
                    let len = args.len();
                    return Output::Call {
                        port,
                        id,
                        name,
                        len,
                    };
                }
                continue;
            }
            if let Some((port, packet)) = self.routed.take() {
                let len = packet.as_slice().len();
                out[..len].copy_from_slice(packet.as_slice());
                return Output::Route { port, len };
            }
            if matches!(self.confirm, Confirm::Waiting(due) if due <= now_ns) {
                self.confirm = Confirm::Owed;
                continue;
            }
            if self.control.due() <= now_ns {
                self.step(Event::Tick, now_ns, streams);
                continue;
            }
            return Output::Idle;
        }
    }

    /// What `port` hands its link next, in `out`.
    pub fn poll_port(&mut self, port: usize, out: &mut [u8; Packet::MAX_SIZE]) -> Outgoing {
        match self.wires.ports[port].poll(&mut self.wires.buffers, port, out) {
            Next::Packet { lane, len } => Outgoing::Transmit { lane, len },
            Next::Lagged { len, behind } => {
                self.log(LogLevel::WARNING, behind, egress::LAGGED);
                let lane = Lane::Data;
                Outgoing::Transmit { lane, len }
            }
            Next::Flush => Outgoing::Flush,
            Next::Discontinuity => Outgoing::Discontinuity,
            Next::Idle => Outgoing::Idle,
        }
    }

    /// When [`Host::poll`] next has something to do unasked, `None` while it waits on an input.
    pub fn deadline_ns(&self) -> Option<u64> {
        let booted = !matches!(self.storage, Storage::Unloaded | Storage::Loading);
        let confirm = match self.confirm {
            Confirm::Waiting(due) => Some(due),
            Confirm::Owed | Confirm::Done => None,
        };
        let checkpoint = (self.checkpoint)
            .filter(|_| self.storage == Storage::Idle)
            .map(|at| at.due);
        let withdraw = self.control.deadline().filter(|_| !self.withdrawing);
        [
            self.shutdown,
            withdraw,
            Some(self.control.due()),
            confirm,
            checkpoint,
        ]
        .into_iter()
        .flatten()
        .filter(|_| booted)
        .min()
    }

    /// Logs `message` with `data` where every port hears it, as `dev.loglevel` lets it.
    pub fn log(&mut self, level: LogLevel, data: u32, message: &str) {
        device::log(level, data, message, self);
    }

    /// The device it answers for.
    pub fn device(&self) -> &Device<S> {
        &self.control.device
    }

    /// The device, to change what its board holds.
    pub fn device_mut(&mut self) -> &mut Device<S> {
        &mut self.control.device
    }

    /// One of its ports.
    pub fn port(&self, port: usize) -> &Port {
        &self.wires.ports[port]
    }

    /// The reply credits `port` has free.
    pub fn credits(&mut self, port: usize) -> usize {
        self.wires.buffers.replies(port).credits()
    }

    /// What its ports lost, with the replies no port asked for.
    pub fn losses(&self) -> Losses {
        let unasked = Losses {
            replies: self.wires.unasked,
            ..Losses::default()
        };
        (self.wires.ports.iter())
            .map(Port::losses)
            .fold(unasked, core::ops::Add::add)
    }

    /// Takes a packet `port`'s host sent: a request to the inbox, one toward a child to the hub,
    /// the rest dropped, each RPC_REQ holding a credit to its one answer or refund; whether room.
    fn receive(&mut self, port: usize, packet: &[u8]) -> bool {
        let (Ok((view, _)), Some(whole)) =
            (PacketView::parse_prefix(packet), Packet::from_slice(packet))
        else {
            return true;
        };
        let request = view.header.ptype == PacketType::RPC_REQ;
        let held = match (view.routing.is_empty(), request) {
            (true, false) => return true,
            (true, true) => &mut self.inbox,
            (false, true | false) => &mut self.routed,
        };
        if held.is_some() || (request && !self.wires.buffers.replies(port).credit()) {
            return false;
        }
        *held = Some((port, whole));
        true
    }

    /// What the storage lane does next, if it is free: the boot's load, the image's confirmation
    /// ahead of any flash operation, the control actor's operation, or a lifetime checkpoint.
    fn store(&mut self, now_ns: u64) -> Option<Output> {
        match self.storage {
            Storage::Unloaded => {
                self.storage = Storage::Loading;
                return Some(Output::Load);
            }
            Storage::Idle => {}
            Storage::Loading
            | Storage::Flashing(_)
            | Storage::Confirming
            | Storage::Checkpointing(_) => return None,
        }
        if self.confirm == Confirm::Owed || (self.flash.is_some() && self.confirm != Confirm::Done)
        {
            self.storage = Storage::Confirming;
            return Some(Output::Confirm);
        }
        if let Some(op) = self.flash.take() {
            self.storage = Storage::Flashing(match op {
                FlashOp::ConfLoad => Outcome::Loaded,
                FlashOp::Upgrade => Outcome::Upgraded,
                FlashOp::Upload(_) | FlashOp::Abort | FlashOp::ConfSave(_) | FlashOp::ConfReset => {
                    Outcome::Flashed
                }
            });
            return Some(Output::Flash(op));
        }
        let at = self.checkpoint.as_mut().filter(|at| at.due <= now_ns)?;
        let hours = self.control.device.lifetime(now_ns);
        if hours > at.saved {
            self.storage = Storage::Checkpointing(hours);
            return Some(Output::Lifetime(hours));
        }
        at.due = self.booted_ns + ((now_ns - self.booted_ns) / CHECKPOINT_NS + 1) * CHECKPOINT_NS;
        None
    }

    /// Hands the control actor `event` and keeps what it leaves to the driver, a call coming back.
    fn step<'p>(
        &mut self,
        event: Event<'p, usize>,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
    ) -> Option<(Asker<usize>, &'static str, &'p [u8])> {
        self.control.device.set_losses(self.losses());
        let seen = Seen {
            time_status: self.time_status,
        };
        let Effects {
            call,
            flash,
            acquire,
            confirm,
            reboot,
            log,
        } = (self.control).step(event, now_ns, seen, streams, &mut self.wires);
        self.wires.loglevel = self.control.device.loglevel();
        self.flash = self.flash.take().or(flash);
        self.acquire = self.acquire.or(acquire);
        if confirm && matches!(self.confirm, Confirm::Waiting(_)) {
            self.confirm = Confirm::Owed;
        }
        if let Some((level, message)) = log {
            let ms = u32::try_from((now_ns - self.booted_ns) / 1_000_000).unwrap_or(u32::MAX);
            self.log(level, ms, message);
        }
        if reboot {
            let head = self.wires.buffers.head(Lane::Event);
            self.wires
                .ports
                .iter_mut()
                .for_each(|port| port.fence(head));
            self.shutdown.get_or_insert(now_ns + egress::FENCE_NS);
        }
        call
    }
}

impl<S: Board, B: Buffers, const PORTS: usize> Sink for Host<S, B, PORTS> {
    fn send(&mut self, packet: &[u8]) {
        self.wires.write(packet, None);
    }
}

/// The buffers and ports a device writes into, how many replies it wrote no port asked for, and
/// the level its logs reach a host at or under.
struct Wires<B, const PORTS: usize> {
    buffers: B,
    ports: [Port; PORTS],
    unasked: u32,
    loglevel: LogLevel,
}

impl<B: Buffers, const PORTS: usize> Wires<B, PORTS> {
    /// Writes `packet` where [`egress::route`] sends it, a reply to `asking`, dropping what is
    /// no packet and the device's own logs above its level.
    fn write(&mut self, packet: &[u8], asking: Option<usize>) {
        let lane = match egress::route(packet) {
            Some(Route::Reply) => {
                let control = self.buffers.head(Lane::Control);
                match (asking, Packet::from_slice(packet)) {
                    (Some(port), Some(reply)) => {
                        self.ports[port].reply(self.buffers.replies(port), control, reply)
                    }
                    (None, Some(_) | None) | (Some(_), None) => {
                        self.unasked = self.unasked.saturating_add(1)
                    }
                }
                return;
            }
            Some(Route::Control) => Lane::Control,
            Some(Route::Data) => Lane::Data,
            Some(Route::Event) => {
                let (view, _) = PacketView::parse_prefix(packet).expect("a packet it routes");
                let log = LogMessage::parse(view.payload);
                if let (PacketType::LOG, [], Some(log)) = (view.header.ptype, view.routing, log) {
                    self.buffers.logged(log);
                    if log.level > self.loglevel {
                        return;
                    }
                }
                Lane::Event
            }
            None => return,
        };
        let _ = self.buffers.push(lane, packet);
    }
}

impl<B: Buffers, const PORTS: usize> control::Wires<usize> for Wires<B, PORTS> {
    fn send(&mut self, packet: &[u8], asking: Option<usize>) {
        self.write(packet, asking);
    }
}

impl<B: Buffers, const PORTS: usize> control::Slots<usize> for Wires<B, PORTS> {
    fn visit(&mut self, visit: &mut dyn FnMut(usize, Cursor, &mut Replies)) {
        let control = self.buffers.head(Lane::Control);
        (0..PORTS).for_each(|port| visit(port, control, self.buffers.replies(port)));
    }
}

/// One port's lanes as its egress reads them, what each ring overwrote first lost only while a
/// host holds the port.
struct Reading<'a, B> {
    buffers: &'a mut B,
    port: usize,
    fence: &'a mut Option<Cursor>,
    losses: Option<&'a mut Losses>,
}

impl<B: Buffers> Outbound for Reading<'_, B> {
    fn replied(&mut self) -> Option<Cursor> {
        self.buffers.replies(self.port).queued()
    }

    fn reply(&mut self, out: &mut [u8; Packet::MAX_SIZE]) -> Option<usize> {
        let reply = self.buffers.replies(self.port).pop()?;
        let reply = reply.as_slice();
        out[..reply.len()].copy_from_slice(reply);
        Some(reply.len())
    }

    fn skip(&mut self, lane: Lane, place: &mut Place) -> u32 {
        let skipped = self.buffers.skip(lane, place);
        self.lost(lane, skipped)
    }

    fn read(
        &mut self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>) {
        let (skipped, read) = self.buffers.read(lane, place, out);
        (self.lost(lane, skipped), read)
    }

    fn owed(&mut self, lost: Cursor, out: &mut [u8; Packet::MAX_SIZE]) -> Owed {
        self.buffers.owed(lost, out)
    }

    fn fenced(&mut self) -> Option<Cursor> {
        self.fence.take()
    }
}

impl<B> Reading<'_, B> {
    /// Counts `skipped` packets of `lane` lost while a host holds the port, and returns what it
    /// counts.
    fn lost(&mut self, lane: Lane, skipped: u32) -> u32 {
        let Some(losses) = &mut self.losses else {
            return 0;
        };
        let lost = match lane {
            Lane::Control => &mut losses.announcements,
            Lane::Event => &mut losses.events,
            Lane::Data => &mut losses.data,
        };
        *lost = lost.saturating_add(skipped);
        skipped
    }
}
