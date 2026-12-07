//! A deterministic host platform for a [`Device`] and its streams, built to the lane rules.
//!
//! Its ports keep and send what the device writes as a board's do, by [`egress`] at a board's
//! sizes, and a request waits for its port's credit. Time is the nanosecond each call is handed,
//! never the system clock, and the configuration and firmware slot are memory.

extern crate std;

use std::boxed::Box;
use std::vec;
use std::vec::Vec;

use heapless::deque::Deque;
use twinleaf_proto::log::LogLevel;
use twinleaf_proto::packet::{Lane, Packet, PacketType, PacketView};
use twinleaf_proto::rpc::RpcError;
use twinleaf_proto::sync::{self as wire, Clock, Epoch, TimeSource};
use twinleaf_proto::{RpcRequestId, SessionId};

use crate::data::{DataStream, Params, Timeref};
use crate::device::{
    self, Actions, Deferred, Entries, FlashOp, Identity, Input, Lanes, Pending, SyncRequest,
};
use crate::egress::{self, Cursor, Egress, Next, Outbound, Place, Replies, Ring, Route};
use crate::rpc::RpcSpec;
use crate::storage::conf;
use crate::storage::update::{Package, Take, Upload};
use crate::sync::{
    AcquisitionError, CounterDomain, Effect, PulseConfig, Reference, ReferenceIdentity,
    Synchronizer, TimeStatus,
};
use crate::{Device, Sink};

/// Nanoseconds in a second.
const SECOND: u64 = 1_000_000_000;

/// A board's entries and the streams each of its boots builds.
pub trait Board<const N: usize>: crate::declare::Board {
    /// Its streams, stopped, as a boot builds them.
    fn streams(&self) -> Vec<DataStream<N>>;
}

/// Replies each port's queue holds, as the smallest board's.
pub const DEPTH: usize = 8;

/// A request the device does not read yet: every credit of its port is held by a request whose
/// reply its host has still to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Busy;

/// One port: its places in the rings, its replies, and whether a host holds it open.
struct Port {
    egress: Egress,
    replies: Replies<Deque<Packet, DEPTH>>,
    fence: Option<Cursor>,
    lost: u64,
    open: bool,
}

impl Port {
    /// A port at the first packet of every ring since boot, its credits given.
    fn new(open: bool) -> Self {
        let mut replies = Replies::new();
        (&mut replies as &mut Replies).open();
        Self {
            egress: Egress::new(),
            replies,
            fence: None,
            lost: 0,
            open,
        }
    }
}

/// The rings every port reads, and each port's own replies and places, at a board's sizes.
struct Ports {
    control: Ring<Box<[u8]>>,
    logs: Ring<Box<[u8]>>,
    data: Ring<Box<[u8]>>,
    ports: Vec<Port>,
}

impl Ports {
    /// Empty rings, the data ring of `data` bytes, and `open` hosts' ports.
    fn new(open: impl IntoIterator<Item = bool>, data: usize) -> Self {
        let ring = |capacity| Ring::new(vec![0; capacity].into_boxed_slice());
        Self {
            control: ring(egress::CONTROL_CAPACITY),
            logs: ring(egress::LOG_CAPACITY),
            data: ring(data),
            ports: open.into_iter().map(Port::new).collect(),
        }
    }

    /// Writes `packet` where [`egress::route`] sends it, a reply to `asking`.
    fn write(&mut self, packet: &[u8], asking: Option<usize>) {
        let kept = match egress::route(packet) {
            Some(Route::Reply) => asking.is_none_or(|port| {
                let replies: &mut Replies = &mut self.ports[port].replies;
                let reply = Packet::from_slice(packet).expect("a reply fits a packet");
                replies.push(reply)
            }),
            Some(Route::Control) => self.control.push(packet).is_ok(),
            Some(Route::Data) => self.data.push(packet).is_ok(),
            Some(Route::Event) => self.logs.push(packet).is_ok(),
            None => false,
        };
        assert!(
            kept,
            "a credit holds every reply's slot and the device writes whole packets"
        );
    }

    /// What `port` sends next into `out`.
    fn next(&mut self, port: usize, out: &mut [u8; Packet::MAX_SIZE]) -> Next {
        let Self {
            control,
            logs,
            data,
            ports,
        } = self;
        let Port {
            egress,
            replies,
            fence,
            lost,
            open,
        } = &mut ports[port];
        let mut lanes = Reading {
            control,
            logs,
            data,
            replies,
            fence,
            lost,
        };
        egress.next(&mut lanes, *open, out)
    }
}

/// One port's lanes as its egress reads them.
struct Reading<'a> {
    control: &'a Ring<Box<[u8]>>,
    logs: &'a Ring<Box<[u8]>>,
    data: &'a Ring<Box<[u8]>>,
    replies: &'a mut Replies,
    fence: &'a mut Option<Cursor>,
    lost: &'a mut u64,
}

impl Outbound for Reading<'_> {
    fn replied(&mut self) -> bool {
        self.replies.queued()
    }

    fn reply(&mut self, out: &mut [u8; Packet::MAX_SIZE]) -> Option<usize> {
        let reply = self.replies.pop()?;
        out[..reply.as_slice().len()].copy_from_slice(reply.as_slice());
        Some(reply.as_slice().len())
    }

    fn read(
        &mut self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>) {
        let (skipped, read) = match lane {
            Lane::Control => self.control.read(place, out),
            Lane::Event => self.logs.read(place, out),
            Lane::Data => self.data.read(place, out),
        };
        *self.lost += u64::from(skipped);
        (skipped, read)
    }

    fn fenced(&mut self) -> Option<Cursor> {
        self.fence.take()
    }
}

/// A reset a request asked for, waiting until each port has drained or its deadline.
struct Shutdown {
    deadline: u64,
    drained: usize,
}

/// A firmware slot, as the kind of device being simulated keeps it.
pub enum Slot {
    /// One that takes images, counting the image bytes of each chunk past its `envelope`.
    Image {
        /// The bytes of a chunk that are envelope rather than image.
        envelope: usize,
        /// The image bytes taken so far.
        uploaded: u32,
    },
    /// A signed package for `Package`, through this crate's own cursor; no key checks it.
    Signed(Package, Upload),
}

impl Slot {
    fn upload(&mut self, chunk: &[u8], now_ns: u64) -> Result<Vec<u8>, RpcError> {
        match self {
            Self::Image { uploaded, .. } if chunk.is_empty() => Ok(uploaded.to_le_bytes().to_vec()),
            Self::Image { envelope, uploaded } => {
                *uploaded = uploaded.saturating_add(chunk.len().saturating_sub(*envelope) as u32);
                Ok(Vec::new())
            }
            Self::Signed(_, upload) if chunk.is_empty() => {
                Ok(upload.cursor(now_ns).to_le_bytes().to_vec())
            }
            Self::Signed(package, upload) => match upload.chunk(package, chunk, now_ns)? {
                Take::Header { .. } => Ok(Vec::new()),
                Take::Image(image) => {
                    image.written();
                    Ok(Vec::new())
                }
            },
        }
    }

    fn upgrade(&mut self, now_ns: u64) -> Result<(), RpcError> {
        match self {
            Self::Image { .. } => Ok(()),
            Self::Signed(_, upload) => {
                upload.upgrade(now_ns)?;
                upload.armed();
                Ok(())
            }
        }
    }

    fn abort(&mut self) -> Result<(), RpcError> {
        match self {
            Self::Image { .. } => Err(RpcError::NotFound),
            Self::Signed(_, upload) => upload.abort(),
        }
    }

    fn emptied(&mut self) {
        match self {
            Self::Image { uploaded, .. } => *uploaded = 0,
            Self::Signed(_, upload) => *upload = Upload::new(),
        }
    }
}

/// A request no table entry answers, handed back for the board to answer with [`Sim::answer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Call {
    /// The port that asked.
    pub port: usize,
    /// The id its answer carries.
    pub id: RpcRequestId,
    /// The name the table declares.
    pub name: &'static str,
    /// Its argument bytes.
    pub args: Vec<u8>,
}

/// A device, its streams and its ports, with the storage and acquisition a board would own.
pub struct Sim<B: Board<N>, const N: usize> {
    /// The device.
    pub device: Device<B>,
    /// Its streams, in id order.
    pub streams: Vec<DataStream<N>>,
    /// The configuration `dev.conf.save` or an autosave stored.
    pub stored: Option<Entries>,
    /// The firmware slot, or `None` for a device that refuses an upload.
    pub slot: Option<Slot>,
    /// The identity a firmware upgrade boots into, or `None` to keep this one.
    pub upgraded: Option<Identity>,
    /// The time reference of a parent whose pulses and SYNC packets the device follows, naming
    /// the clock's second zero by its `start_time`, or `None` for a device that free-runs.
    pub reference: Option<Timeref>,
    fresh: Box<dyn Fn() -> B>,
    ports: Ports,
    shutdown: Option<Shutdown>,
    sync: Synchronizer,
    started: Option<u64>,
    synced: u64,
}

impl<B: Board<N>, const N: usize> Sim<B, N> {
    /// A device come up at `now_ns` in `session` with `ports` hosts on its ports, its own clock
    /// its time reference, `fresh` building its board as each boot does.
    pub fn new(
        identity: Identity,
        session: SessionId,
        table: &'static [RpcSpec],
        fresh: impl Fn() -> B + 'static,
        password: &str,
        now_ns: u64,
        ports: usize,
    ) -> Self {
        let board = fresh();
        let streams = board.streams();
        let mut ports = Ports::new(vec![true; ports], data_capacity(&streams));
        let device = Device::new(
            identity,
            session,
            table,
            board,
            password,
            now_ns,
            &streams[..],
            &mut Wires::new(&mut ports, None),
        );
        let mut sim = Self {
            fresh: Box::new(fresh),
            sync: synchronizer(&device),
            device,
            streams,
            ports,
            shutdown: None,
            stored: None,
            slot: None,
            upgraded: None,
            reference: None,
            started: None,
            synced: now_ns,
        };
        sim.synchronize(now_ns);
        sim
    }

    /// The device reads `packet` from `port` once a credit of the port is free for a request's
    /// reply; a call no entry answers comes back.
    pub fn request(
        &mut self,
        port: usize,
        packet: &[u8],
        now_ns: u64,
    ) -> Result<Option<Call>, Busy> {
        let Ok((view, _)) = PacketView::parse_prefix(packet) else {
            return Ok(None);
        };
        if view.header.ptype == PacketType::RPC_REQ {
            self.credit(port)?;
        }
        let actions = self.device.handle(
            &self.streams[..],
            Input::Packet(view),
            now_ns,
            &mut Wires::new(&mut self.ports, Some(port)),
        );
        Ok(self.carry_out(port, actions, now_ns))
    }

    /// Takes a credit of `port` for a request it passes on to a child, given back once the
    /// child's answer is sent, or by [`Sim::refund`] if none comes.
    pub fn credit(&mut self, port: usize) -> Result<(), Busy> {
        let replies: &mut Replies = &mut self.ports.ports[port].replies;
        match replies.credit() {
            true => Ok(()),
            false => Err(Busy),
        }
    }

    /// Gives back a credit of `port` whose request a child will not answer.
    pub fn refund(&mut self, port: usize) {
        let replies: &mut Replies = &mut self.ports.ports[port].replies;
        replies.refund();
    }

    /// Answers `call` on the port that asked.
    pub fn answer(&mut self, call: &Call, result: Result<&[u8], RpcError>) {
        device::answer(
            Pending::local(call.id),
            result,
            &mut self.wires(Some(call.port)),
        );
    }

    /// The next packet `port` sends its host, in the order its egress takes the lanes, or `None`
    /// until one is written; the host collects each.
    pub fn egress(&mut self, port: usize, now_ns: u64) -> Option<Vec<u8>> {
        let mut out = [0; Packet::MAX_SIZE];
        loop {
            match self.ports.next(port, &mut out) {
                Next::Packet(len) => {
                    self.ports.ports[port].egress.sent(true);
                    return Some(out[..len].to_vec());
                }
                Next::Lagged { len, behind } => {
                    self.ports.ports[port].egress.sent(true);
                    self.log(LogLevel::WARNING, behind, egress::LAGGED);
                    return Some(out[..len].to_vec());
                }
                Next::Flush => self.drained(now_ns),
                Next::Idle => return None,
            }
        }
    }

    /// The packets the rings overwrote before `port` read them.
    pub fn lost(&self, port: usize) -> u64 {
        self.ports.ports[port].lost
    }

    /// Hands the synchronizer what is due by `now_ns`, sends what is due then, and stores what an
    /// autosave hands back.
    pub fn tick(&mut self, now_ns: u64) {
        if self
            .shutdown
            .as_ref()
            .is_some_and(|shutdown| shutdown.deadline <= now_ns)
        {
            self.reset(now_ns);
        }
        self.synchronize(now_ns);
        let stored = self
            .device
            .tick(
                now_ns,
                &self.streams[..],
                &mut Wires::new(&mut self.ports, None),
            )
            .map(|image| self.store(&image));
        if stored == Some(Ok(())) {
            self.device.saved();
        }
    }

    /// Stream `stream` takes one sample.
    pub fn push(&mut self, stream: usize, sample: &[u8]) {
        let mut data = Wires::new(&mut self.ports, None);
        self.streams[stream].push(sample, &mut data);
    }

    /// Stream `stream` loses `count` samples.
    pub fn skip(&mut self, stream: usize, count: u32) {
        let mut data = Wires::new(&mut self.ports, None);
        self.streams[stream].skip(count, &mut data);
    }

    /// Every stream sends the packet it is filling.
    pub fn flush(&mut self) {
        let mut data = Wires::new(&mut self.ports, None);
        self.streams
            .iter_mut()
            .for_each(|stream| stream.flush(&mut data));
    }

    /// Stream `stream` acquires with `params` from its next segment.
    pub fn retune(&mut self, stream: usize, params: Params) {
        let mut data = Wires::new(&mut self.ports, None);
        self.streams[stream].retune(params, &mut data);
    }

    /// Stream `stream` begins a new segment.
    pub fn rollover(&mut self, stream: usize) {
        let mut data = Wires::new(&mut self.ports, None);
        self.streams[stream].rollover(&mut data);
    }

    /// Asks the synchronizer for `request` at `now_ns`, as `dev.start`, `dev.stop` and
    /// `dev.restart` do.
    pub fn acquire(&mut self, request: SyncRequest, now_ns: u64) -> Result<(), RpcError> {
        self.synchronize(now_ns);
        let requested = self
            .sync
            .request(request)
            .map_err(|AcquisitionError(_)| RpcError::State);
        self.act(now_ns);
        requested
    }

    /// When the acquisition under way began, `None` while stopped.
    pub fn started(&self) -> Option<u64> {
        self.started
    }

    /// Power-cycles into `session`: every lane empties, the board's entries go back to their
    /// defaults and then to what is stored, and the streams are built anew.
    pub fn reboot(&mut self, session: SessionId, now_ns: u64) {
        let open = self
            .ports
            .ports
            .iter()
            .map(|port| port.open)
            .collect::<Vec<_>>();
        self.ports = Ports::new(open, data_capacity(&self.streams));
        self.shutdown = None;
        self.boot(session, now_ns);
    }

    /// Fences every port at the logs written so far, to reset once each has sent what came
    /// before, or at [`egress::FENCE_NS`] regardless; a closed port drains at once.
    fn shut_down(&mut self, now_ns: u64) {
        let head = self.ports.logs.head();
        self.ports
            .ports
            .iter_mut()
            .for_each(|port| port.fence = Some(head));
        self.shutdown = Some(Shutdown {
            deadline: now_ns + egress::FENCE_NS,
            drained: 0,
        });
        let closed = (0..self.ports.ports.len())
            .filter(|&port| !self.ports.ports[port].open)
            .collect::<Vec<_>>();
        closed
            .into_iter()
            .for_each(|port| self.discard(port, now_ns));
    }

    /// Counts a port drained, and resets once every port has.
    fn drained(&mut self, now_ns: u64) {
        let ports = self.ports.ports.len();
        if let Some(shutdown) = &mut self.shutdown {
            shutdown.drained += 1;
            if shutdown.drained == ports {
                self.reset(now_ns);
            }
        }
    }

    /// Resets into the next session, as a board does once its ports drained.
    fn reset(&mut self, now_ns: u64) {
        let session = SessionId::new(self.device.session.value().wrapping_add(1));
        self.reboot(session, now_ns);
    }

    /// Takes everything `port` has to send and drops it, as a port no host holds does.
    fn discard(&mut self, port: usize, now_ns: u64) {
        let mut out = [0; Packet::MAX_SIZE];
        loop {
            match self.ports.next(port, &mut out) {
                Next::Packet(_) | Next::Lagged { .. } => {}
                Next::Flush => self.drained(now_ns),
                Next::Idle => return,
            }
        }
    }

    /// Comes up in `session` on emptied lanes. What a task signalled before it is lost, and each
    /// task is handed the entries as the boot leaves them.
    fn boot(&mut self, session: SessionId, now_ns: u64) {
        struct Lost;
        impl Sink for Lost {
            fn send(&mut self, _: &[u8]) {}
        }
        if let Some(identity) = self.upgraded.take() {
            self.device.identity = identity;
        }
        self.device.refresh(now_ns, &mut Lost);
        *self.device.settings_mut() = (self.fresh)();
        self.streams = self.device.settings().streams();
        self.device.reboot(
            session,
            now_ns,
            &self.streams[..],
            &mut Wires::new(&mut self.ports, None),
        );
        let stored = self.stored.clone();
        let actions = self.device.handle(
            &self.streams[..],
            Input::Loaded(None, stored.as_deref().ok_or(RpcError::State)),
            now_ns,
            &mut Wires::new(&mut self.ports, None),
        );
        self.carry_out(0, actions, now_ns);
        if let Some(slot) = &mut self.slot {
            slot.emptied();
        }
        self.sync = synchronizer(&self.device);
        (self.started, self.synced) = (None, now_ns);
        self.synchronize(now_ns);
    }

    /// A host opens `port`, which discarded what came while it was closed, and every port hears
    /// a heartbeat and every record.
    pub fn connect(&mut self, port: usize, now_ns: u64) {
        self.discard(port, now_ns);
        self.ports.ports[port].open = true;
        let mut wires = Wires::new(&mut self.ports, Some(port));
        self.device.connected(&self.streams[..], now_ns, &mut wires);
    }

    /// The host lets `port` go, and the port drops what it queued and discards what comes.
    pub fn disconnect(&mut self, port: usize, now_ns: u64) {
        self.ports.ports[port].open = false;
        self.discard(port, now_ns);
    }

    /// Sends `packet`, which a child sent up wearing its hop, where [`egress::route`] sends it, a
    /// reply to `asking`, as a hub forwards it.
    pub fn forward(&mut self, packet: &[u8], asking: Option<usize>) {
        self.ports.write(packet, asking);
    }

    fn wires(&mut self, asking: Option<usize>) -> Wires<'_> {
        Wires::new(&mut self.ports, asking)
    }

    /// Hands the synchronizer, each at its instant, every edge of the reference with its SYNC
    /// packet and every wake due by `now_ns`, as a board's synchronization task does.
    fn synchronize(&mut self, now_ns: u64) {
        loop {
            let wake = self.sync.next_wake_deadline_ns(self.synced);
            let edge = (self.synced / SECOND + 1) * SECOND;
            let pulsed = self.reference.is_some() && edge <= wake;
            let at = if pulsed { edge } else { wake };
            if at > now_ns {
                return;
            }
            self.synced = at;
            self.sync.set_autostart_seconds(self.device.autostart());
            self.sync.set_input_delay_ns(self.device.sync_delay_ns());
            let counter = (at % SECOND) as u32;
            match pulsed {
                true => self.sync.capture(counter, at),
                false => self.sync.wake(counter, at),
            };
            self.act(at);
            if let Some(reference) = self.reference.as_ref().filter(|_| pulsed) {
                let timeref = wire::Timeref {
                    epoch: reference.epoch,
                    time: reference.start_time.wrapping_add((at / SECOND) as u32),
                    session: reference.session,
                    serial: reference.serial.as_bytes(),
                    clock: None,
                };
                self.sync
                    .observe_parent(timeref, TimeStatus::Legacy.bits(), at);
            }
        }
    }

    /// Does at `at` what the synchronizer asks of a board, its counter on time for every arm.
    fn act(&mut self, at: u64) {
        while let Some(effect) = self.sync.effect((at % SECOND) as u32, at) {
            let mut data = Wires::new(&mut self.ports, None);
            match effect {
                Effect::Arm(_) | Effect::Disarm => {}
                Effect::Start(timeref) => {
                    self.streams.iter_mut().for_each(|stream| {
                        stream
                            .start(timeref.clone(), &mut data)
                            .expect("a stopped stream starts")
                    });
                    self.started = Some(at);
                }
                Effect::Stop => {
                    self.streams
                        .iter_mut()
                        .for_each(|stream| stream.stop(&mut data));
                    self.started = None;
                }
                Effect::Relabel { from, to } => self
                    .streams
                    .iter_mut()
                    .for_each(|stream| stream.relabel(from, to.clone(), &mut data)),
                Effect::Status(status) => self.device.set_time_status(status.announced.code()),
                Effect::Holdover(held) => self
                    .streams
                    .iter_mut()
                    .for_each(|stream| stream.set_holdover(held)),
                Effect::Log(level, message, value) => self.log(level, value.unwrap_or(0), message),
            }
        }
    }

    /// Does what the device left to its platform for a request from `port`.
    fn carry_out(&mut self, port: usize, actions: Actions<'_>, now_ns: u64) -> Option<Call> {
        let Actions {
            call,
            deferred,
            reboot,
            log,
            ..
        } = actions;
        if let Some((level, message)) = log {
            self.log(level, 0, message);
        }
        let call = call.map(|(pending, name, args)| Call {
            port,
            id: pending.id,
            name,
            args: args.to_vec(),
        });
        match deferred {
            Some((pending, Deferred::Flash(op))) => self.flash(port, pending.id, op, now_ns),
            Some((pending, Deferred::Acquire(request))) => {
                let reply = self.acquire(request, now_ns).map(|()| &[][..]);
                device::answer(pending, reply, &mut self.wires(Some(port)));
            }
            None => {}
        }
        if reboot {
            self.shut_down(now_ns);
        }
        call
    }

    /// Merge what a save hands the flash into what it stores.
    fn store(&mut self, image: &[u8]) -> Result<(), RpcError> {
        let mut stored = self.stored.clone().unwrap_or_default();
        conf::merge(&mut stored, image)?;
        self.stored = Some(stored);
        Ok(())
    }

    /// What the flash answers, in memory.
    fn flash(&mut self, port: usize, id: RpcRequestId, op: FlashOp, now_ns: u64) {
        let answered: Result<Vec<u8>, RpcError> = match op {
            FlashOp::ConfSave(image) => self.store(&image).map(|()| Vec::new()),
            FlashOp::ConfReset => {
                self.stored = None;
                Ok(Vec::new())
            }
            FlashOp::ConfLoad => {
                let stored = self.stored.clone();
                let actions = self.device.handle(
                    &self.streams[..],
                    Input::Loaded(
                        Some(Pending::local(id)),
                        stored.as_deref().ok_or(RpcError::State),
                    ),
                    now_ns,
                    &mut Wires::new(&mut self.ports, Some(port)),
                );
                self.carry_out(port, actions, now_ns);
                return;
            }
            FlashOp::Upload(chunk) => self
                .slot
                .as_mut()
                .map_or(Err(RpcError::State), |slot| slot.upload(&chunk, now_ns)),
            FlashOp::Upgrade => {
                let upgraded = self
                    .slot
                    .as_mut()
                    .map_or(Err(RpcError::State), |slot| slot.upgrade(now_ns));
                let reply = upgraded.map(|()| &[][..]);
                device::answer(Pending::local(id), reply, &mut self.wires(Some(port)));
                if upgraded.is_ok() {
                    self.shut_down(now_ns);
                }
                return;
            }
            FlashOp::Abort => self.slot.as_mut().map_or(Err(RpcError::State), |slot| {
                slot.abort().map(|()| Vec::new())
            }),
        };
        device::answer(
            Pending::local(id),
            answered.as_deref().map_err(|&error| error),
            &mut self.wires(Some(port)),
        );
    }

    /// Logs `message` with `data` on every port's event lane, as the device's threshold lets it.
    pub fn log(&mut self, level: LogLevel, data: u32, message: &str) {
        let mut wires = Wires::new(&mut self.ports, None);
        self.device.log(level, data, message, &mut wires);
    }
}

/// The synchronizer of `device`'s board, free-running on its own clock until it follows a parent.
fn synchronizer<B: crate::declare::Board>(device: &Device<B>) -> Synchronizer {
    let identity = &device.identity.serial;
    let local = Reference {
        identity: ReferenceIdentity::new(Epoch::SYSTIME, device.session, identity.as_bytes()),
        second: 0,
        clock: Clock::root(TimeSource::InternalOscillator),
    };
    Synchronizer::new(
        CounterDomain::new(SECOND as u32),
        PulseConfig::DEFAULT,
        local,
        None,
        device.autostart(),
    )
}

/// The bytes a board's data ring holds for `streams`.
fn data_capacity<const N: usize>(streams: &[DataStream<N>]) -> usize {
    egress::data_capacity(
        streams
            .iter()
            .map(|stream| {
                egress::stream_bytes(
                    stream.current().params().rate.get(),
                    stream.def().sample_size(),
                )
            })
            .sum(),
    )
}

/// Every port's lanes as the device writes into them, a reply going only to the port that asked.
struct Wires<'a> {
    ports: &'a mut Ports,
    asking: Option<usize>,
}

impl<'a> Wires<'a> {
    fn new(ports: &'a mut Ports, asking: Option<usize>) -> Self {
        Self { ports, asking }
    }
}

impl Lanes for Wires<'_> {
    fn reply(&mut self, packet: &[u8]) {
        self.ports.write(packet, self.asking);
    }

    fn announce(&mut self, packet: &[u8]) {
        self.ports.write(packet, self.asking);
    }

    fn event(&mut self, packet: &[u8]) {
        self.ports.write(packet, self.asking);
    }
}

impl Sink for Wires<'_> {
    fn send(&mut self, packet: &[u8]) {
        self.ports.write(packet, self.asking);
    }
}
