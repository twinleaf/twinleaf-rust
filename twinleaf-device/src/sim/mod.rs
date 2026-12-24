//! A deterministic host platform for a [`Device`] and its streams, built to the lane rules.
//!
//! It runs as a board's task does: the device handles what its inbox holds, then each port sends
//! by [`egress`] into its host's [`Link`] while it has room and reads what the inbox takes. Time
//! is the nanosecond each call is handed, never the system clock, and the configuration and
//! firmware slot are memory.

extern crate std;

pub mod board;
pub mod simulated;
pub mod tree;

use std::boxed::Box;
use std::collections::VecDeque;
use std::vec;
use std::vec::Vec;

use twinleaf_proto::data::{self, MetadataType, METADATA_HEADER_SIZE, METADATA_REPLY_FRAME_HEADER};
use twinleaf_proto::heartbeat::Heartbeat;
use twinleaf_proto::log::LogLevel;
use twinleaf_proto::packet::{Header, Packet, PacketView, Payload};
use twinleaf_proto::rpc::RpcError;
use twinleaf_proto::rpc::{Method, REPLY_HEADER_SIZE};
use twinleaf_proto::settings::Setting;
use twinleaf_proto::sync::{self as wire, Clock, Epoch, TimeSource};
use twinleaf_proto::{RpcRequestId, SessionId};

use crate::data::{DataStream, Params, Timeref};
use crate::device::{Entries, FlashOp, Identity, Restart, SyncRequest};
use crate::egress;
use crate::host::{Host, Input, Losses, Outgoing, Output, Owned};
use crate::rpc::RpcSpec;
use crate::storage::conf;
use crate::storage::update::{Package, Take, Upload};
use crate::sync::{
    AcquisitionError, CounterDomain, Effect, PulseConfig, Reference, ReferenceIdentity,
    Synchronizer, TimeStatus,
};
use crate::Device;

/// Nanoseconds in a second.
const SECOND: u64 = 1_000_000_000;

/// A board's entries and the streams each of its boots builds.
pub trait Board<const N: usize>: crate::declare::Board {
    /// Its streams, stopped, as a boot builds them.
    fn streams(&self) -> Vec<DataStream<N>>;
}

/// Replies each port's queue holds, as the smallest board's.
pub const DEPTH: usize = 8;

/// What carries a port's packets to its host, holding those the host has not collected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    /// A TCP socket, taking a packet while its send buffer of [`egress::SOCKET_BYTES`] has room.
    Tcp,
    /// A UART, whose DMA sends one frame at a time.
    Uart,
}

impl Link {
    /// Whether a link holding `held` bytes takes another packet.
    fn room(self, held: usize) -> bool {
        match self {
            Self::Tcp => held < egress::SOCKET_BYTES,
            Self::Uart => held == 0,
        }
    }

    /// Whether the board sees the room of `freed` collected bytes while the link holds `held`, as
    /// a TCP host acknowledges at least half a window at a time (RFC 9293 §3.8.6.2.2).
    fn frees(self, freed: usize, held: usize) -> bool {
        match self {
            Self::Tcp => freed >= egress::SOCKET_BYTES / 2 || held == 0,
            Self::Uart => true,
        }
    }
}

/// One port's link each way, what the host has not collected and what it lost by the last it did.
struct Port {
    link: Link,
    inbound: VecDeque<Vec<u8>>,
    outbound: VecDeque<(u64, Vec<u8>)>,
    freed: usize,
    collected: u64,
    flushing: bool,
}

impl Port {
    /// A port whose links are empty.
    fn new(link: Link) -> Self {
        Self {
            link,
            inbound: VecDeque::new(),
            outbound: VecDeque::new(),
            freed: 0,
            collected: 0,
            flushing: false,
        }
    }

    /// The bytes its link holds that the host has not collected.
    fn held(&self) -> usize {
        self.outbound.iter().map(|(_, packet)| packet.len()).sum()
    }

    /// Whether the port waits on its link, writing a packet it has no room for or flushing what
    /// its host has not collected.
    fn blocked(&self) -> bool {
        let held = self.held() + self.freed;
        match self.flushing {
            true => held > 0,
            false => !self.link.room(held),
        }
    }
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
            Self::Image { envelope, uploaded } => {
                *uploaded = uploaded.saturating_add(chunk.len().saturating_sub(*envelope) as u32);
                Ok(uploaded.to_le_bytes().to_vec())
            }
            Self::Signed(_, upload) if chunk.is_empty() => {
                Ok(upload.cursor(now_ns).to_le_bytes().to_vec())
            }
            Self::Signed(package, upload) => {
                let offset = match upload.chunk(package, chunk, now_ns)? {
                    Take::Header { .. } => 0,
                    Take::Image(image) => image.written(),
                };
                Ok(offset.to_le_bytes().to_vec())
            }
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

/// The firmware a device behaves as.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Profile {
    /// The firmware built on this crate.
    #[default]
    Current,
    /// Firmware of protocol 0, which numbers nothing, announces only `rpc.hash`, sends a device
    /// head with no protocol byte and lacks `settings.version` and `rpc.description`.
    C,
}

impl Profile {
    /// Whether a device of this profile lacks the entry `name`.
    pub fn lacks(self, name: &str) -> bool {
        self == Profile::C && ["settings.version", "rpc.description"].contains(&name)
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

/// The ports a simulated device's host keeps, more than any simulation links.
pub const PORTS: usize = 4;

/// The host a simulated device runs on.
type Simulated<B> = Host<B, Owned<Box<[u8]>, PORTS, DEPTH, { egress::HUB_ORIGINS }>, PORTS>;

/// A device on its host, its streams and its ports' links, with the storage and acquisition a
/// board would own.
pub struct Sim<B: Board<N>, const N: usize> {
    /// Its streams, in id order.
    pub streams: Vec<DataStream<N>>,
    /// The configuration `dev.conf.save` or an autosave stored.
    pub stored: Option<Entries>,
    /// How many images the flash has stored.
    pub writes: usize,
    /// Whether the flash refuses the next image a save hands it.
    pub refusing: bool,
    /// The firmware slot, or `None` for a device that refuses an upload.
    pub slot: Option<Slot>,
    /// The identity a firmware upgrade boots into, or `None` to keep this one.
    pub upgraded: Option<Identity>,
    /// The time reference of a parent whose pulses and SYNC packets the device follows, naming
    /// the clock's second zero by its `start_time`, or `None` for a device that free-runs.
    pub reference: Option<Timeref>,
    /// The firmware it behaves as.
    pub profile: Profile,
    host: Simulated<B>,
    table: &'static [RpcSpec],
    password: String,
    fresh: Box<dyn Fn() -> B>,
    described: Vec<RpcRequestId>,
    ports: Vec<Port>,
    routed: VecDeque<(usize, Vec<u8>)>,
    hours: u32,
    /// Why it last came up, which its boot's load passes on.
    restart: Restart,
    flashing: Option<(FlashOp, u64)>,
    acquiring: Option<(Result<(), RpcError>, u64)>,
    sync: Synchronizer,
    started: Option<u64>,
    synced: u64,
}

impl<B: Board<N>, const N: usize> Sim<B, N> {
    /// A device come up at `now_ns` in `session` with a host on a port at the end of each of
    /// `links`, its own clock its time reference, `fresh` building its board as each boot does.
    pub fn new(
        identity: Identity,
        session: SessionId,
        table: &'static [RpcSpec],
        fresh: impl Fn() -> B + 'static,
        password: &str,
        now_ns: u64,
        links: impl IntoIterator<Item = Link>,
    ) -> Self {
        let board = fresh();
        let streams = board.streams();
        let host = power_on(identity, session, table, board, password, now_ns, &streams);
        let mut sim = Self {
            sync: synchronizer(host.device()),
            host,
            table,
            password: password.into(),
            fresh: Box::new(fresh),
            ports: links.into_iter().map(Port::new).collect(),
            routed: VecDeque::new(),
            hours: 0,
            restart: Restart::Power,
            flashing: None,
            acquiring: None,
            streams,
            stored: None,
            writes: 0,
            refusing: false,
            slot: None,
            upgraded: None,
            reference: None,
            profile: Profile::Current,
            described: Vec::new(),
            started: None,
            synced: now_ns,
        };
        (0..sim.ports.len()).for_each(|port| sim.open(port, now_ns));
        sim.boot(now_ns);
        sim
    }

    /// The device it simulates.
    pub fn device(&self) -> &Device<B> {
        self.host.device()
    }

    /// Whether the storage or the acquisition holds work it finishes once the clock moves on.
    pub fn busy(&self) -> bool {
        self.flashing.is_some() || self.acquiring.is_some()
    }

    /// `port`'s host sends `packet`, which waits on its link until the port reads it.
    pub fn send(&mut self, port: usize, packet: &[u8]) {
        self.ports[port].inbound.push_back(packet.to_vec());
        if self.profile == Profile::Current {
            return;
        }
        let Ok((view, _)) = PacketView::parse_prefix(packet) else {
            return;
        };
        let Ok(Payload::RpcRequest(request)) = view.payload() else {
            return;
        };
        if own(&view) && request.method == Method::ByName(b"dev.metadata") {
            self.described.push(request.id);
        }
    }

    /// Runs the board's task until it waits on its links, or hands back a call no entry answers
    /// for the board to answer before it runs on: the host does what is due, then each port in
    /// turn sends into its link while it has room and reads what the host takes.
    pub fn run(&mut self, now_ns: u64) -> Option<Call> {
        loop {
            if let Some(call) = self.drive(now_ns) {
                return Some(call);
            }
            let served = (0..self.ports.len())
                .filter(|&port| self.serve(port, now_ns))
                .count();
            if served == 0 {
                return None;
            }
        }
    }

    /// Does what the host asks until it waits, the storage and acquisition finishing what they
    /// took once the clock moves on; a call no entry answers comes back.
    fn drive(&mut self, now_ns: u64) -> Option<Call> {
        loop {
            self.finish(now_ns);
            let mut out = [0; Packet::MAX_SIZE];
            match self.host.poll(now_ns, &self.streams[..], &mut out) {
                Output::Load => {
                    let image = self.stored.as_deref().ok_or(RpcError::State);
                    let loaded = Input::Loaded {
                        image,
                        hours: Ok(self.hours),
                        restart: self.restart,
                    };
                    self.host.handle(loaded, now_ns, &self.streams[..]);
                }
                Output::Confirm => {
                    (self.host).handle(Input::Flashed(Ok(&[])), now_ns, &self.streams[..]);
                }
                Output::Lifetime(hours) => {
                    self.hours = hours;
                    (self.host).handle(Input::Flashed(Ok(&[])), now_ns, &self.streams[..]);
                }
                Output::Flash(op) => {
                    assert!(self.flashing.is_none(), "the flash already runs a job");
                    self.flashing = Some((op, now_ns));
                }
                Output::Acquire(request) => {
                    assert!(self.acquiring.is_none(), "an acquisition already runs");
                    self.acquiring = Some((self.acquire(request, now_ns), now_ns));
                }
                Output::Withdraw => {
                    let withdrawn = Input::Withdrawn { unserved: false };
                    self.host.handle(withdrawn, now_ns, &self.streams[..]);
                }
                Output::Call {
                    port,
                    id,
                    name,
                    len,
                } => {
                    let args = out[..len].to_vec();
                    return Some(Call {
                        port,
                        id,
                        name,
                        args,
                    });
                }
                Output::Route { port, len } => self.routed.push_back((port, out[..len].to_vec())),
                Output::LogLevel(_) => {}
                Output::Reset => {
                    let session = self.device().session.value().wrapping_add(1);
                    self.reboot(SessionId::new(session), Restart::Software, now_ns);
                }
                Output::Idle => {
                    if cfg!(debug_assertions) {
                        let due = self.host.deadline_ns();
                        let early = due.map_or(now_ns, |due| due.saturating_sub(1));
                        let idle = self.host.poll(early, &self.streams[..], &mut out);
                        assert!(
                            early >= now_ns && matches!(idle, Output::Idle),
                            "the host idles at {now_ns} with work due before {due:?}"
                        );
                    }
                    return None;
                }
            }
        }
    }

    /// `port` reads what the host takes from its host and then sends one packet, by turns, until
    /// it has nothing to send or waits on its link; whether it did either.
    fn serve(&mut self, port: usize, now_ns: u64) -> bool {
        let mut moved = false;
        while !self.ports[port].blocked() {
            let read = self.read(port, now_ns);
            let sent = self.transmit(port, now_ns);
            moved |= read | sent;
            if !sent {
                break;
            }
        }
        moved
    }

    /// `port` hands the host what its host sent while the host takes it; whether it handed any.
    fn read(&mut self, port: usize, now_ns: u64) -> bool {
        let mut read = false;
        while let Some(packet) = self.ports[port].inbound.front() {
            let received = Input::Received { port, packet };
            if !self.host.handle(received, now_ns, &self.streams[..]) {
                break;
            }
            self.ports[port].inbound.pop_front();
            read = true;
        }
        read
    }

    /// Hands `port`'s link the packet it sends next, or reports the port flushed once a fence's
    /// flush found the link empty; whether there was either.
    fn transmit(&mut self, port: usize, now_ns: u64) -> bool {
        if core::mem::take(&mut self.ports[port].flushing) {
            self.host
                .handle(Input::Flushed(port), now_ns, &self.streams[..]);
            return true;
        }
        let mut out = [0; Packet::MAX_SIZE];
        match self.host.poll_port(port, &mut out) {
            Outgoing::Transmit { len, .. } => {
                let lost = overwritten(self.host.port(port).losses());
                self.ports[port]
                    .outbound
                    .push_back((lost, out[..len].to_vec()));
                self.host
                    .handle(Input::Room(port), now_ns, &self.streams[..]);
                true
            }
            Outgoing::Flush => {
                self.ports[port].flushing = true;
                true
            }
            Outgoing::Discontinuity => {
                self.disconnect(port, now_ns);
                self.open(port, now_ns);
                true
            }
            Outgoing::Idle => false,
        }
    }

    /// Gives back a credit of `port` whose request a child will not answer.
    pub fn refund(&mut self, port: usize) {
        (self.host).handle(Input::Refund(port), 0, &self.streams[..]);
    }

    /// Answers `call` on the port that asked.
    pub fn answer(&mut self, call: &Call, result: Result<&[u8], RpcError>) {
        let (port, id) = (call.port, call.id);
        let answered = Input::Answered { port, id, result };
        self.host.handle(answered, 0, &self.streams[..]);
    }

    /// The oldest packet on `port`'s link, which its host collects.
    pub fn collect(&mut self, port: usize) -> Option<Vec<u8>> {
        loop {
            let at = &mut self.ports[port];
            let (lost, packet) = at.outbound.pop_front()?;
            at.collected = lost;
            at.freed += packet.len();
            if at.link.frees(at.freed, at.held()) {
                at.freed = 0;
            }
            let sent = match self.profile {
                Profile::C => unnumbered(packet, &mut self.described),
                Profile::Current => Some(packet),
            };
            if sent.is_some() {
                return sent;
            }
        }
    }

    /// The oldest packet a host sent toward a child, with the port it came in on, as the hub's
    /// switch takes it.
    pub fn routed(&mut self) -> Option<(usize, Vec<u8>)> {
        self.routed.pop_front()
    }

    /// The packets the rings overwrote before what `port`'s host collected last, or before it
    /// opened the port.
    pub fn lost(&self, port: usize) -> u64 {
        self.ports[port].collected
    }

    /// Hands the synchronizer what is due by `now_ns`; what the host has due then, [`Sim::run`]
    /// does.
    pub fn tick(&mut self, now_ns: u64) {
        self.synchronize(now_ns);
    }

    /// Stream `stream` takes one sample.
    pub fn push(&mut self, stream: usize, sample: &[u8]) {
        self.streams[stream].push(sample, &mut self.host);
    }

    /// Stream `stream` loses `count` samples.
    pub fn skip(&mut self, stream: usize, count: u32) {
        self.streams[stream].skip(count, &mut self.host);
    }

    /// Every stream sends the packet it is filling.
    pub fn flush(&mut self) {
        (self.streams.iter_mut()).for_each(|stream| stream.flush(&mut self.host));
    }

    /// Stream `stream` acquires with `params` from its next segment.
    pub fn retune(&mut self, stream: usize, params: Params) {
        self.streams[stream].retune(params, &mut self.host);
    }

    /// Stream `stream` begins a new segment.
    pub fn rollover(&mut self, stream: usize) {
        self.streams[stream].rollover(&mut self.host);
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

    /// Restarts into `session` for `restart`: every lane empties and a TCP host loses its link, the
    /// board comes up at its defaults and loads what is stored, and the streams are built anew.
    /// What a task signalled before it is lost.
    pub fn reboot(&mut self, session: SessionId, restart: Restart, now_ns: u64) {
        let identity = (self.upgraded.take()).unwrap_or_else(|| self.device().identity.clone());
        let board = (self.fresh)();
        self.streams = board.streams();
        self.host = power_on(
            identity,
            session,
            self.table,
            board,
            &self.password,
            now_ns,
            &self.streams,
        );
        let links = self.ports.iter().map(|port| port.link).collect::<Vec<_>>();
        self.ports = links.iter().copied().map(Port::new).collect();
        self.routed.clear();
        self.described.clear();
        (self.flashing, self.acquiring, self.restart) = (None, None, restart);
        if let Some(slot) = &mut self.slot {
            slot.emptied();
        }
        self.sync = synchronizer(self.host.device());
        (self.started, self.synced) = (None, now_ns);
        (links.into_iter().enumerate())
            .filter(|&(_, link)| link == Link::Uart)
            .for_each(|(port, _)| self.open(port, now_ns));
        self.boot(now_ns);
    }

    /// Loads what is stored and follows the clock, as a boot does.
    fn boot(&mut self, now_ns: u64) {
        self.drive(now_ns);
        self.synchronize(now_ns);
    }

    /// A host opens `port`, which discards what came while it was closed.
    pub fn connect(&mut self, port: usize, now_ns: u64) {
        self.transmit(port, now_ns);
        self.open(port, now_ns);
    }

    /// A host listens on `port` from what the rings hold now.
    fn open(&mut self, port: usize, now_ns: u64) {
        let connected = Input::Connected {
            port,
            listening: true,
        };
        self.host.handle(connected, now_ns, &self.streams[..]);
        self.ports[port].collected = overwritten(self.host.port(port).losses());
    }

    /// The host lets `port` go, its link losing what either end had not read, and the port drops
    /// what it queued and the requests waiting or served, and discards what comes.
    pub fn disconnect(&mut self, port: usize, now_ns: u64) {
        (self.host).handle(Input::Disconnected(port), now_ns, &self.streams[..]);
        self.ports[port] = Port::new(self.ports[port].link);
        self.transmit(port, now_ns);
    }

    /// Sends `packet`, which a child sent up wearing its hop, where [`egress::route`] sends it, a
    /// reply to `asking`, as a hub forwards it.
    pub fn forward(&mut self, packet: &[u8], asking: Option<usize>) {
        let forwarded = Input::Forward { packet, asking };
        self.host.handle(forwarded, 0, &self.streams[..]);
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
            self.sync.set_autostart_seconds(self.device().autostart());
            self.sync.set_input_delay_ns(self.device().sync_delay_ns());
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
            let data = &mut self.host;
            match effect {
                Effect::Arm(_) | Effect::Disarm => {}
                Effect::Start(timeref) => {
                    self.streams.iter_mut().for_each(|stream| {
                        stream
                            .start(timeref.clone(), data)
                            .expect("a stopped stream starts")
                    });
                    self.started = Some(at);
                }
                Effect::Stop => {
                    self.streams.iter_mut().for_each(|stream| stream.stop(data));
                    self.started = None;
                }
                Effect::Relabel { from, to } => self
                    .streams
                    .iter_mut()
                    .for_each(|stream| stream.relabel(from, to.clone(), data)),
                Effect::Status(status) => {
                    let code = status.announced.code();
                    data.handle(Input::Status(code), at, &self.streams[..]);
                }
                Effect::Holdover(held) => self
                    .streams
                    .iter_mut()
                    .for_each(|stream| stream.set_holdover(held)),
                Effect::Log(level, message, value) => data.log(level, value.unwrap_or(0), message),
            }
        }
    }

    /// Merge what a save hands the flash into what it stores.
    fn store(&mut self, image: &[u8]) -> Result<(), RpcError> {
        if core::mem::take(&mut self.refusing) {
            return Err(RpcError::Internal);
        }
        let mut stored = self.stored.clone().unwrap_or_default();
        conf::merge(&mut stored, image)?;
        self.stored = Some(stored);
        self.writes += 1;
        Ok(())
    }

    /// Hands the host what the flash and the acquisition took at an earlier time, the device
    /// having served on meanwhile.
    fn finish(&mut self, now_ns: u64) {
        if let Some((op, _)) = self.flashing.take_if(|(_, taken)| *taken < now_ns) {
            let flashed = self.flash(op, now_ns);
            let flashed = flashed.as_deref().map_err(|&error| error);
            self.host
                .handle(Input::Flashed(flashed), now_ns, &self.streams[..]);
        }
        if let Some((outcome, _)) = self.acquiring.take_if(|(_, taken)| *taken < now_ns) {
            self.host
                .handle(Input::Acquired(outcome), now_ns, &self.streams[..]);
        }
    }

    /// What the flash does, in memory: its reply, or the configuration a load reads.
    fn flash(&mut self, op: FlashOp, now_ns: u64) -> Result<Vec<u8>, RpcError> {
        let slot = self.slot.as_mut().ok_or(RpcError::State);
        match op {
            FlashOp::ConfSave(image) => self.store(&image).map(|()| Vec::new()),
            FlashOp::ConfReset => {
                self.stored = None;
                Ok(Vec::new())
            }
            FlashOp::ConfLoad => self
                .stored
                .as_deref()
                .map(<[u8]>::to_vec)
                .ok_or(RpcError::State),
            FlashOp::Upload(chunk) => slot?.upload(&chunk, now_ns),
            FlashOp::Upgrade => slot?.upgrade(now_ns).map(|()| Vec::new()),
            FlashOp::Abort => slot?.abort().map(|()| Vec::new()),
        }
    }

    /// Logs `message` with `data` on every port's event lane, as the device's threshold lets it.
    pub fn log(&mut self, level: LogLevel, data: u32, message: &str) {
        self.host.log(level, data, message);
    }
}

/// A host powered on at `now_ns` in `session` for `board`, on rings of a board's sizes.
fn power_on<B: Board<N>, const N: usize>(
    identity: Identity,
    session: SessionId,
    table: &'static [RpcSpec],
    board: B,
    password: &str,
    now_ns: u64,
    streams: &[DataStream<N>],
) -> Simulated<B> {
    let ring = |capacity| vec![0; capacity].into_boxed_slice();
    let buffers = Owned::new(
        ring(egress::CONTROL_CAPACITY),
        ring(egress::LOG_CAPACITY),
        ring(data_capacity(streams)),
    );
    Host::new(
        identity, session, table, board, password, now_ns, streams, buffers,
    )
}

/// Whether `view` is the device's own, not a child's that passes through it.
fn own(view: &PacketView<'_>) -> bool {
    view.route().is_ok_and(|route| route.is_empty())
}

/// `packet` as a device that numbers nothing sends it, or `None` for an announcement it never
/// makes.
fn unnumbered(mut packet: Vec<u8>, described: &mut Vec<RpcRequestId>) -> Option<Vec<u8>> {
    let protocol = data::Device::HEAD_SIZE - 1;
    let headless = |packet: &mut Vec<u8>, record: usize| {
        packet.remove(record + protocol);
        packet[record] -= 1;
    };
    let shortened = |mut packet: Vec<u8>, cut: u16| {
        let mut header =
            Header::parse(packet.first_chunk().expect("a header")).expect("a sent header");
        header.payload_size -= cut;
        header.write(packet.first_chunk_mut().expect("a header"));
        Some(packet)
    };
    let view = PacketView::parse_exact(&packet).expect("a sent packet");
    if !own(&view) {
        return Some(packet);
    }
    let mut buf = [0u8; Packet::MAX_SIZE];
    let written = match view.payload().expect("a sent packet") {
        Payload::Heartbeat(Heartbeat::Session { session, .. }) => Heartbeat::Session {
            session,
            settings: None,
        }
        .write(&mut buf),
        Payload::Setting(setting) if setting.name == b"rpc.hash" => Setting {
            seq: None,
            ends: false,
            ..setting
        }
        .write(&mut buf),
        Payload::Setting(_) => return None,
        Payload::Metadata(record, _) if record.kind() == MetadataType::Device => {
            headless(&mut packet, Header::SIZE + METADATA_HEADER_SIZE);
            return shortened(packet, 1);
        }
        Payload::RpcReply(reply) if described.contains(&reply.req_id) => {
            let id = reply.req_id;
            described.retain(|described| *described != id);
            let (mut at, mut cut) = (Header::SIZE + REPLY_HEADER_SIZE, 0);
            while let Some(&[kind, len]) = packet.get(at..at + METADATA_REPLY_FRAME_HEADER) {
                let device = MetadataType::from(kind) == MetadataType::Device;
                if device {
                    headless(&mut packet, at + METADATA_REPLY_FRAME_HEADER);
                    (packet[at + 1], cut) = (len - 1, cut + 1);
                }
                at += METADATA_REPLY_FRAME_HEADER + usize::from(len) - usize::from(device);
            }
            return shortened(packet, cut);
        }
        _ => return Some(packet),
    };
    Some(buf[..written.expect("an announcement fits a packet")].to_vec())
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

/// The packets the rings overwrote before a port read them, of what it `lost`.
fn overwritten(lost: Losses) -> u64 {
    [lost.announcements, lost.events, lost.data]
        .map(u64::from)
        .iter()
        .sum()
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

/// Steps drawn from the state of the world they are taken in, for a suite of random steps.
#[cfg(test)]
pub(crate) mod steps {
    use proptest::prelude::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::{RngAlgorithm, TestRng, TestRunner};
    use std::fmt::Debug;
    use std::vec::Vec;

    /// A seed for each step of a run, which only drops steps as it shrinks.
    pub(crate) fn seeds() -> impl Strategy<Value = Vec<u128>> {
        prop::collection::vec(any::<u128>().no_shrink(), 1..60)
    }

    /// What `seed` draws of `steps`.
    pub(crate) fn drawn<S: Strategy>(steps: S, seed: u128) -> S::Value {
        let rng = TestRng::from_seed(RngAlgorithm::XorShift, &seed.to_le_bytes());
        let mut runner = TestRunner::new_with_rng(ProptestConfig::default(), rng);
        steps.new_tree(&mut runner).unwrap().current()
    }

    /// The steps a world took, printed if the last breaks a law.
    pub(crate) struct Taken<S: Debug>(pub(crate) Vec<S>);

    impl<S: Debug> Drop for Taken<S> {
        fn drop(&mut self) {
            if std::thread::panicking() {
                std::println!("a law breaks at the last of {:?}", self.0);
            }
        }
    }
}
