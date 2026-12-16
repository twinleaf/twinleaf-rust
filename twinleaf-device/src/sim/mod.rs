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

use heapless::deque::Deque;
use twinleaf_proto::data::{self, MetadataType, METADATA_HEADER_SIZE, METADATA_REPLY_FRAME_HEADER};
use twinleaf_proto::heartbeat::Heartbeat;
use twinleaf_proto::log::LogLevel;
use twinleaf_proto::packet::{Header, Lane, Packet, PacketType, PacketView, Payload};
use twinleaf_proto::rpc::RpcError;
use twinleaf_proto::rpc::{Method, REPLY_HEADER_SIZE};
use twinleaf_proto::settings::Setting;
use twinleaf_proto::sync::{self as wire, Clock, Epoch, TimeSource};
use twinleaf_proto::{RpcRequestId, SessionId};

use crate::control::{self, Control, Effects, Event, Seen};
use crate::data::{DataStream, Params, Timeref};
use crate::device::{self, Entries, FlashOp, Identity, Lanes, Pending, SyncRequest};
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

/// One port: its places in the rings, its replies, its link each way, and whether a host holds
/// it open.
struct Port {
    egress: Egress,
    replies: Replies<[egress::Slot; DEPTH]>,
    fence: Option<Cursor>,
    lost: u64,
    open: bool,
    link: Link,
    inbound: VecDeque<Vec<u8>>,
    outbound: VecDeque<(u64, Vec<u8>)>,
    freed: usize,
    collected: u64,
    flushing: bool,
}

impl Port {
    /// A port at the first packet of every ring since boot, its credits given and its links empty.
    fn new((open, link): (bool, Link)) -> Self {
        let mut replies = Replies::new();
        (&mut replies as &mut Replies).open();
        Self {
            egress: Egress::new(),
            replies,
            fence: None,
            lost: 0,
            open,
            link,
            inbound: VecDeque::new(),
            outbound: VecDeque::new(),
            freed: 0,
            collected: 0,
            flushing: false,
        }
    }
}

impl Port {
    /// The bytes its link holds that the host has not collected.
    fn held(&self) -> usize {
        self.outbound.iter().map(|(_, packet)| packet.len()).sum()
    }

    /// Whether the port waits on its link, writing a packet it has no room for or flushing what
    /// its host has not collected.
    fn blocked(&self) -> bool {
        let held = self.held() + self.freed;
        self.open
            && match self.flushing {
                true => held > 0,
                false => !self.link.room(held),
            }
    }
}

/// The rings every port reads, each port's own replies, places and links, the inbox every port
/// hands requests to, and what the hub's switch takes toward a child, at a board's sizes.
struct Ports {
    control: Ring<Box<[u8]>>,
    logs: Ring<Box<[u8]>>,
    data: Ring<Box<[u8]>>,
    ports: Vec<Port>,
    inbox: Deque<(usize, Packet), { egress::INBOX }>,
    routed: VecDeque<(usize, Vec<u8>)>,
}

impl Ports {
    /// Empty rings, the data ring of `data` bytes, and a port for each of `hosts`, open or not on
    /// its link.
    fn new(hosts: impl IntoIterator<Item = (bool, Link)>, data: usize) -> Self {
        let ring = |capacity| Ring::new(vec![0; capacity].into_boxed_slice());
        Self {
            control: ring(egress::CONTROL_CAPACITY),
            logs: ring(egress::LOG_CAPACITY),
            data: ring(data),
            ports: hosts.into_iter().map(Port::new).collect(),
            inbox: Deque::new(),
            routed: VecDeque::new(),
        }
    }

    /// Writes `packet` where [`egress::route`] sends it, a reply to `asking`.
    fn write(&mut self, packet: &[u8], asking: Option<usize>) {
        let kept = match egress::route(packet) {
            Some(Route::Reply) => asking.is_none_or(|port| {
                let replies: &mut Replies = &mut self.ports[port].replies;
                let reply = Packet::from_slice(packet).expect("a reply fits a packet");
                replies.push(self.control.head(), reply)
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

    /// Takes a credit of `port` for a request it reads, if one is free.
    fn credit(&mut self, port: usize) -> bool {
        let replies: &mut Replies = &mut self.ports[port].replies;
        replies.credit()
    }

    /// `port` reads what its host sent while the inbox and its credits take it, handing a request
    /// to the inbox, one toward a child to the switch, and dropping the rest; whether it read any.
    fn read(&mut self, port: usize) -> bool {
        let mut read = false;
        while let Some(packet) = self.ports[port].inbound.front() {
            let heading = PacketView::parse_prefix(packet).ok().map(|(view, _)| {
                (
                    view.routing.is_empty(),
                    view.header.ptype == PacketType::RPC_REQ,
                )
            });
            let held = match heading {
                Some((true, true)) => self.inbox.is_full() || !self.credit(port),
                Some((false, true)) => !self.credit(port),
                Some((false, false) | (true, false)) | None => false,
            };
            if held {
                return read;
            }
            let packet = self.ports[port]
                .inbound
                .pop_front()
                .expect("a packet waits");
            match heading {
                Some((true, true)) => {
                    let request = Packet::from_slice(&packet).expect("a request fits a packet");
                    assert!(self.inbox.push_back((port, request)).is_ok());
                }
                Some((false, true | false)) => self.routed.push_back((port, packet)),
                Some((true, false)) | None => {}
            }
            read = true;
        }
        read
    }

    /// What `port` sends next into `out`.
    fn next(&mut self, port: usize, out: &mut [u8; Packet::MAX_SIZE]) -> Next {
        let Self {
            control,
            logs,
            data,
            ports,
            ..
        } = self;
        let Port {
            egress,
            replies,
            fence,
            lost,
            open,
            ..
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
    fn replied(&mut self) -> Option<Cursor> {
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

/// What one turn of a board's task did.
enum Turn {
    /// Nothing, every port waiting on its link, its host or the inbox.
    Waiting,
    /// It handled a request, or a port sent or read.
    Moved,
    /// It handed back a call no entry answers.
    Call(Call),
}

/// A device, its streams and its ports, with the storage and acquisition a board would own.
pub struct Sim<B: Board<N>, const N: usize> {
    /// The control actor and the device it answers for.
    pub control: Control<B>,
    /// Its streams, in id order.
    pub streams: Vec<DataStream<N>>,
    /// The configuration `dev.conf.save` or an autosave stored.
    pub stored: Option<Entries>,
    /// How many images the flash has stored.
    pub writes: usize,
    /// The firmware slot, or `None` for a device that refuses an upload.
    pub slot: Option<Slot>,
    /// The identity a firmware upgrade boots into, or `None` to keep this one.
    pub upgraded: Option<Identity>,
    /// The time reference of a parent whose pulses and SYNC packets the device follows, naming
    /// the clock's second zero by its `start_time`, or `None` for a device that free-runs.
    pub reference: Option<Timeref>,
    /// The firmware it behaves as.
    pub profile: Profile,
    described: Vec<RpcRequestId>,
    fresh: Box<dyn Fn() -> B>,
    ports: Ports,
    shutdown: Option<Shutdown>,
    flashing: Option<(FlashOp, u64)>,
    acquiring: Option<(Result<(), RpcError>, u64)>,
    sync: Synchronizer,
    time_status: u8,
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
        let hosts = links.into_iter().map(|link| (true, link));
        let mut ports = Ports::new(hosts, data_capacity(&streams));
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
            control: Control::new(device),
            flashing: None,
            acquiring: None,
            time_status: 0,
            streams,
            ports,
            shutdown: None,
            stored: None,
            writes: 0,
            slot: None,
            upgraded: None,
            reference: None,
            profile: Profile::Current,
            described: Vec::new(),
            started: None,
            synced: now_ns,
        };
        sim.synchronize(now_ns);
        sim
    }

    /// `port`'s host sends `packet`, which waits on its link until the port reads it.
    pub fn send(&mut self, port: usize, packet: &[u8]) {
        self.ports.ports[port].inbound.push_back(packet.to_vec());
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
    /// for the board to answer before it runs on.
    pub fn run(&mut self, now_ns: u64) -> Option<Call> {
        loop {
            match self.turn(now_ns) {
                Turn::Waiting => return None,
                Turn::Moved => {}
                Turn::Call(call) => return Some(call),
            }
        }
    }

    /// One turn in a board's order: the device handles what the inbox holds, then each port in
    /// turn sends into its link while it has room and reads what the inbox takes.
    fn turn(&mut self, now_ns: u64) -> Turn {
        let mut handled = self.flashed(now_ns) | self.acquired(now_ns);
        while let Some((port, request)) = self.ports.inbox.pop_front() {
            handled = true;
            let (view, _) = PacketView::parse_prefix(request.as_slice()).expect("a read packet");
            if let Some(call) = self.step(Event::Packet(port, view), now_ns) {
                return Turn::Call(call);
            }
        }
        let served = (0..self.ports.ports.len())
            .filter(|&port| self.serve(port, now_ns))
            .count();
        match handled || served > 0 {
            true => Turn::Moved,
            false => Turn::Waiting,
        }
    }

    /// `port` reads what the inbox takes from its host and then sends one packet, by turns, until
    /// it has nothing to send or waits on its link; whether it did either.
    fn serve(&mut self, port: usize, now_ns: u64) -> bool {
        let mut moved = false;
        while !self.ports.ports[port].blocked() {
            let read = self.ports.read(port);
            let sent = match self.ports.ports[port].open {
                true => self.transmit(port, now_ns),
                false => self.discard(port, now_ns),
            };
            moved |= read | sent;
            if !sent {
                break;
            }
        }
        moved
    }

    /// Hands `port`'s link the packet its egress sends next, or reports the port drained once a
    /// fence's flush found the link empty; whether there was either.
    fn transmit(&mut self, port: usize, now_ns: u64) -> bool {
        if core::mem::take(&mut self.ports.ports[port].flushing) {
            self.drained(now_ns);
            return true;
        }
        let mut out = [0; Packet::MAX_SIZE];
        let (len, lagged) = match self.ports.next(port, &mut out) {
            Next::Packet(len) => (len, None),
            Next::Lagged { len, behind } => (len, Some(behind)),
            Next::Flush => {
                self.ports.ports[port].flushing = true;
                return true;
            }
            Next::Idle => return false,
        };
        let Port {
            egress,
            lost,
            outbound,
            ..
        } = &mut self.ports.ports[port];
        outbound.push_back((*lost, out[..len].to_vec()));
        egress.sent(true);
        if let Some(behind) = lagged {
            self.log(LogLevel::WARNING, behind, egress::LAGGED);
        }
        true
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

    /// The oldest packet on `port`'s link, which its host collects.
    pub fn collect(&mut self, port: usize) -> Option<Vec<u8>> {
        loop {
            let at = &mut self.ports.ports[port];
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
        self.ports.routed.pop_front()
    }

    /// The packets the rings overwrote before what `port`'s host collected last, or before it
    /// opened the port.
    pub fn lost(&self, port: usize) -> u64 {
        self.ports.ports[port].collected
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
        self.flashed(now_ns);
        self.acquired(now_ns);
        self.step(Event::Tick, now_ns);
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
        let hosts = self
            .ports
            .ports
            .iter()
            .map(|port| (port.open, port.link))
            .collect::<Vec<_>>();
        self.ports = Ports::new(hosts, data_capacity(&self.streams));
        self.shutdown = None;
        self.described.clear();
        self.boot(session, now_ns);
    }

    /// Fences every port at the logs written so far, to reset once each has sent what came
    /// before, or at [`egress::FENCE_NS`] regardless; a closed port drains on its turn.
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
        let session = SessionId::new(self.control.device.session.value().wrapping_add(1));
        self.reboot(session, now_ns);
    }

    /// Takes everything `port` has to send and drops it, as a port no host holds does; whether
    /// it had anything.
    fn discard(&mut self, port: usize, now_ns: u64) -> bool {
        let mut out = [0; Packet::MAX_SIZE];
        let mut discarded = false;
        loop {
            match self.ports.next(port, &mut out) {
                Next::Packet(_) | Next::Lagged { .. } => {}
                Next::Flush => self.drained(now_ns),
                Next::Idle => return discarded,
            }
            discarded = true;
        }
    }

    /// Comes up in `session` on emptied lanes. What a task signalled before it is lost, and each
    /// task is handed the entries as the boot leaves them.
    fn boot(&mut self, session: SessionId, now_ns: u64) {
        struct Lost;
        impl Sink for Lost {
            fn send(&mut self, _: &[u8]) {}
        }
        (self.flashing, self.acquiring) = (None, None);
        let device = &mut self.control.device;
        if let Some(identity) = self.upgraded.take() {
            device.identity = identity;
        }
        device.refresh(now_ns, &mut Lost);
        *device.settings_mut() = (self.fresh)();
        self.streams = device.settings().streams();
        self.control.reboot(
            session,
            now_ns,
            &self.streams[..],
            &mut Wires::new(&mut self.ports, None),
        );
        let stored = self.stored.clone();
        let restored = stored.as_deref().ok_or(RpcError::State);
        self.step(Event::Loaded(restored), now_ns);
        if let Some(slot) = &mut self.slot {
            slot.emptied();
        }
        self.sync = synchronizer(&self.control.device);
        (self.started, self.synced) = (None, now_ns);
        self.synchronize(now_ns);
        self.step(Event::Tick, now_ns);
    }

    /// A host opens `port`, which discarded what came while it was closed, and every port hears
    /// a heartbeat and every record.
    pub fn connect(&mut self, port: usize, now_ns: u64) {
        self.discard(port, now_ns);
        let opened = &mut self.ports.ports[port];
        (opened.open, opened.collected) = (true, opened.lost);
        let mut wires = Wires::new(&mut self.ports, Some(port));
        (self.control.device).connected(&self.streams[..], now_ns, &mut wires);
    }

    /// The host lets `port` go, its link losing what either end had not read, and the port drops
    /// what it queued and the requests waiting or served, reports a flush under way drained, and
    /// discards what comes.
    pub fn disconnect(&mut self, port: usize, now_ns: u64) {
        let closed = &mut self.ports.ports[port];
        (&mut closed.replies as &mut Replies).close();
        closed.open = false;
        closed.inbound.clear();
        closed.outbound.clear();
        closed.freed = 0;
        if core::mem::take(&mut closed.flushing) {
            self.drained(now_ns);
        }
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
            self.sync
                .set_autostart_seconds(self.control.device.autostart());
            self.sync
                .set_input_delay_ns(self.control.device.sync_delay_ns());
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
                Effect::Status(status) => self.time_status = status.announced.code(),
                Effect::Holdover(held) => self
                    .streams
                    .iter_mut()
                    .for_each(|stream| stream.set_holdover(held)),
                Effect::Log(level, message, value) => self.log(level, value.unwrap_or(0), message),
            }
        }
    }

    /// Hands the control actor `event`, then does what it leaves to a board, the synchronizer and
    /// the flash finishing once the clock moves on; a call no entry answers comes back.
    fn step(&mut self, event: Event<'_, usize>, now_ns: u64) -> Option<Call> {
        let seen = Seen {
            time_status: self.time_status,
        };
        let Effects {
            call,
            flash,
            acquire,
            confirm: _,
            reboot,
            loglevel: _,
            log,
        } = (self.control).step(event, now_ns, seen, &self.streams[..], &mut self.ports);
        if let Some((level, message)) = log {
            self.log(level, 0, message);
        }
        let call = call.map(|(asker, name, args)| Call {
            port: asker.port,
            id: asker.id,
            name,
            args: args.to_vec(),
        });
        if let Some(op) = flash {
            self.flashing = Some((op, now_ns));
        }
        if let Some(request) = acquire {
            self.acquiring = Some((self.acquire(request, now_ns), now_ns));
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
        self.writes += 1;
        Ok(())
    }

    /// Finishes the operation the flash took at an earlier time, the device having served on
    /// meanwhile; whether one finished.
    fn flashed(&mut self, now_ns: u64) -> bool {
        let finished = self.flashing.take_if(|(_, taken)| *taken < now_ns);
        let done = finished.is_some();
        if let Some((op, _)) = finished {
            self.flash(op, now_ns);
        }
        done
    }

    /// Hands the control actor the outcome of the request the synchronizer took at an earlier
    /// time, then the deadline if it passed, every request handed over having been taken; whether
    /// one finished.
    fn acquired(&mut self, now_ns: u64) -> bool {
        let finished = self.acquiring.take_if(|(_, taken)| *taken < now_ns);
        let done = finished.is_some();
        if let Some((outcome, _)) = finished {
            self.step(Event::Acquired(outcome), now_ns);
        }
        if self.control.deadline().is_some_and(|due| due <= now_ns) {
            self.step(Event::Expired { unserved: false }, now_ns);
        }
        done
    }

    /// What the flash does, in memory, its outcome handed back to the control actor.
    fn flash(&mut self, op: FlashOp, now_ns: u64) {
        let flashed: Result<Vec<u8>, RpcError> = match op {
            FlashOp::ConfSave(image) => self.store(&image).map(|()| Vec::new()),
            FlashOp::ConfReset => {
                self.stored = None;
                Ok(Vec::new())
            }
            FlashOp::ConfLoad => {
                let stored = self.stored.clone();
                let loaded = stored.as_deref().ok_or(RpcError::State);
                self.step(Event::Loaded(loaded), now_ns);
                return;
            }
            FlashOp::Upload(chunk) => self
                .slot
                .as_mut()
                .map_or(Err(RpcError::State), |slot| slot.upload(&chunk, now_ns)),
            FlashOp::Upgrade => {
                let upgraded =
                    (self.slot.as_mut()).map_or(Err(RpcError::State), |slot| slot.upgrade(now_ns));
                self.step(Event::Upgraded(upgraded), now_ns);
                return;
            }
            FlashOp::Abort => self.slot.as_mut().map_or(Err(RpcError::State), |slot| {
                slot.abort().map(|()| Vec::new())
            }),
        };
        let flashed = flashed.as_deref().map_err(|&error| error);
        self.step(Event::Flashed(flashed), now_ns);
    }

    /// Logs `message` with `data` on every port's event lane, as the device's threshold lets it.
    pub fn log(&mut self, level: LogLevel, data: u32, message: &str) {
        let mut wires = Wires::new(&mut self.ports, None);
        self.control.device.log(level, data, message, &mut wires);
    }
}

/// The synchronizer of `device`'s board, free-running on its own clock until it follows a parent.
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

impl control::Wires<usize> for Ports {
    fn send(&mut self, packet: &[u8], asking: Option<usize>) {
        self.write(packet, asking);
    }
}

impl control::Slots<usize> for Ports {
    fn visit(&mut self, visit: &mut dyn FnMut(usize, Cursor, &mut Replies)) {
        let control = self.control.head();
        (self.ports.iter_mut().enumerate())
            .for_each(|(port, opened)| visit(port, control, &mut opened.replies));
    }
}

impl Sink for Wires<'_> {
    fn send(&mut self, packet: &[u8]) {
        self.ports.write(packet, self.asking);
    }
}
