//! The device `tio simulate` runs, behind a TCP port of the crate's sockets, the loopback in a
//! normal build and turmoil's network in its tests. A test reaches it through [`Device`].

#![cfg_attr(turmoil, allow(dead_code))]

use crate::net::{TcpListener, TcpStream};
use crate::proto::data::{Metadata, MetadataFlags};
use crate::proto::rpc::Method;
use crate::proto::{DeviceRoute, PacketType};
use crate::tio::packet::{Packet, Payload};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;
use twinleaf_device::sim::simulated::{Config, SimDevice, UploadKind};
use twinleaf_device::sim::tree::{Node, Queue};

/// The name the device answers `dev.name` with.
pub(crate) const NAME: &str = "tio-test";

/// The stream whose `session` column holds the session that took each sample.
pub(crate) const STATUS: u8 = 2;

/// Something a boot of the device did, by the boot's index.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Did {
    /// The device at the root, or the hub child, came up in `session` with the table `hash`.
    Booted { child: bool, session: u32, hash: u32 },
    /// It accepted the connection it numbers next, from 0.
    Accepted,
    /// Its connection `connection` ended.
    Ended { connection: u32 },
    /// It was asked `name` with `args` on `connection`, at the root or the hub child.
    Asked { connection: u32, child: bool, name: String, args: Vec<u8> },
}

/// What a test does to the device and reads of it, across its boots.
#[derive(Default)]
pub(crate) struct Device {
    /// Whether a hub child stands at `/1`, read as the device boots.
    pub(crate) has_child: AtomicBool,
    /// Whether the device withholds its metadata, so a host keeps asking for it.
    pub(crate) withholds_metadata: AtomicBool,
    /// Whether it numbers nothing, as a device of protocol 0 does, read as it boots.
    pub(crate) unnumbered: AtomicBool,
    child_silent: AtomicBool,
    bursting: AtomicU32,
    boots: AtomicU32,
    served: AtomicU32,
    accepted: AtomicUsize,
    open: AtomicUsize,
    refused: AtomicUsize,
    generation: AtomicUsize,
    outbox: Mutex<Vec<Packet>>,
    received: Mutex<Vec<Packet>>,
    reply_delay: Mutex<Duration>,
    log: Mutex<Option<Log>>,
}

/// What hears each thing a boot did.
type Log = Box<dyn Fn(u32, Did) + Send>;

impl Device {
    /// Hands `log` each thing the device does from now on.
    #[cfg(turmoil)]
    pub(crate) fn log(&self, log: impl Fn(u32, Did) + Send + 'static) {
        *crate::chan::lock(&self.log) = Some(Box::new(log));
    }

    fn did(&self, boot: u32, did: Did) {
        if let Some(log) = crate::chan::lock(&self.log).as_ref() {
            log(boot, did);
        }
    }

    /// How many connections it accepted, the refused ones too.
    pub(crate) fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    /// How many connections it serves, at most one.
    pub(crate) fn connections(&self) -> usize {
        self.open.load(Ordering::SeqCst)
    }

    /// How many connections it closed at once, as each came while it served another.
    pub(crate) fn refused(&self) -> usize {
        self.refused.load(Ordering::SeqCst)
    }

    /// Closes the connection it serves, as a device that resets does.
    pub(crate) fn drop_connections(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
    }

    /// Delays each answer to `dev.name` by `delay`, the rest going on meanwhile.
    pub(crate) fn delay_replies(&self, delay: Duration) {
        *crate::chan::lock(&self.reply_delay) = delay;
    }

    /// Sends `packet` on the connection it serves.
    pub(crate) fn send(&self, packet: Packet) {
        crate::chan::lock(&self.outbox).push(packet);
    }

    /// Silences the hub child, or lets it be heard again after a reboot.
    pub(crate) fn silence_child(&self, silent: bool) {
        self.child_silent.store(silent, Ordering::SeqCst);
    }

    /// Announces `count` writes of `test.status`, made at the device itself.
    #[cfg(turmoil)]
    pub(crate) fn burst(&self, count: u32) {
        self.bursting.store(count, Ordering::SeqCst);
    }

    /// Every request it received, by route and name.
    pub(crate) fn asked(&self) -> Vec<(DeviceRoute, String)> {
        let received = crate::chan::lock(&self.received);
        let named = |packet: &Packet| match packet.payload() {
            Payload::RpcRequest(request) => match request.method {
                Method::ByName(name) => Some((packet.route(), String::from_utf8_lossy(name).into_owned())),
                Method::ById(_) => None,
            },
            _ => None,
        };
        received.iter().filter_map(named).collect()
    }

    /// How many times it was asked `name`.
    pub(crate) fn calls(&self, name: &str) -> usize {
        self.asked().iter().filter(|(_, asked)| asked == name).count()
    }

    /// Waits until it has received `count` packets of `ptype`, and returns them.
    pub(crate) fn expect_received(&self, ptype: PacketType, count: usize) -> Vec<Packet> {
        let deadline = std::time::Instant::now() + super::WAIT;
        loop {
            let received: Vec<Packet> = (crate::chan::lock(&self.received).iter())
                .filter(|packet| packet.ptype() == ptype)
                .cloned()
                .collect();
            if received.len() >= count {
                return received;
            }
            assert!(std::time::Instant::now() < deadline, "received {} of {count}", received.len());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Whether a packet the layout sends up goes on. One of a silent child, the metadata of a device
    /// that withholds it, and the samples and periodic records of streams no test reads do not.
    fn passes(&self, packet: &Packet) -> bool {
        let silenced = !packet.route().is_empty() && self.child_silent.load(Ordering::SeqCst);
        let withheld = packet.ptype() == PacketType::METADATA && self.withholds_metadata.load(Ordering::SeqCst);
        let read = |stream: u8| stream == STATUS && packet.route().is_empty();
        let unread = match packet.payload() {
            Payload::Metadata(record, flags) if flags.contains(MetadataFlags::PERIODIC) => {
                matches!(record.read(), Some(Metadata::Segment(segment)) if !read(segment.stream_id.value()))
            }
            _ => packet.ptype().stream_id().is_some_and(|stream| !read(stream)),
        };
        !silenced && !withheld && !unread
    }
}

/// How the tests' device comes up, with slow streams, one segment and no random drops, numbering
/// nothing if `unnumbered`.
fn config(seed: u64, unnumbered: bool) -> Config {
    Config {
        samplerate: 1,
        aux_rate: 1,
        frequency: 0.1,
        amplitude: 1.0,
        noise: 0.0,
        fid_frequency: 175_000.0,
        fid_t2: 250e-6,
        fid_amplitude: 1.0,
        fid_noise: 0.01,
        segment_seconds: u32::MAX,
        no_drop: true,
        upload: UploadKind::Image,
        name: NAME.to_string(),
        build: "2026-06-08/000001-DEV".to_string(),
        seed,
        unnumbered,
    }
}

/// The child's route.
fn child() -> DeviceRoute {
    DeviceRoute::from_hops(&[1]).expect("a route")
}

/// How long the layout has run when a boot comes up, so it acquires from the moment it is up.
const RUNNING: Duration = Duration::from_secs(2);

/// How often the layout runs, a divisor of its streams' sample periods.
const BEAT: Duration = Duration::from_millis(100);

/// One boot of the layout, and the connection it serves.
struct Boot {
    index: u32,
    born: Instant,
    tree: Node,
    device: Arc<Device>,
    beat: tokio::time::Interval,
}

impl Boot {
    fn now(&self) -> u64 {
        self.born.elapsed().as_nanos() as u64
    }

    /// Tells the log that each device of the layout came up.
    fn booted(&self, child: bool) {
        for device in self.tree.devices().into_iter().filter(|device| device.route.is_empty() != child) {
            let session = device.session().value();
            let hash = device.sim.control.device.hash();
            self.device.did(self.index, Did::Booted { child, session, hash });
        }
    }

    /// What the layout sends up as `act` drives it, as the test lets it through.
    fn up(&mut self, act: impl FnOnce(&mut Node, u64, &mut Queue)) -> Vec<Packet> {
        let mut up = Queue::default();
        let now = self.now();
        act(&mut self.tree, now, &mut up);
        let packet = |raw: Vec<u8>| Packet::from_slice_prefix(&raw).ok().map(|(packet, _)| packet);
        up.0.into_iter().filter_map(packet).filter(|packet| self.device.passes(packet)).collect()
    }

    /// Hands `packet` down the layout, and returns what came up. One `connection` read is
    /// logged, and a request for withheld metadata goes unanswered.
    fn handle(&mut self, packet: &Packet, connection: Option<u32>) -> Vec<Packet> {
        if let (Some(connection), Payload::RpcRequest(request)) = (connection, packet.payload()) {
            crate::chan::lock(&self.device.received).push(packet.clone());
            let name = match request.method {
                Method::ByName(name) => String::from_utf8_lossy(name).into_owned(),
                Method::ById(id) => format!("{id:?}"),
            };
            let withheld = name == "dev.metadata" && self.device.withholds_metadata.load(Ordering::SeqCst);
            let (child, args) = (!packet.route().is_empty(), request.args.to_vec());
            self.device.did(self.index, Did::Asked { connection, child, name, args });
            if withheld {
                return Vec::new();
            }
        } else if connection.is_some() {
            crate::chan::lock(&self.device.received).push(packet.clone());
        }
        let mut raw = [0u8; crate::proto::packet::Packet::MAX_SIZE];
        raw[..packet.as_bytes().len()].copy_from_slice(packet.as_bytes());
        self.up(|tree, now, up| tree.route_down(&mut raw, now, up))
    }

    /// Asks the device at `route` `name` with `args` from within, and returns what came up but
    /// its answer.
    fn ask(&mut self, route: DeviceRoute, name: &str, args: &[u8]) -> Vec<Packet> {
        let id = 0xF000;
        let answer = |packet: &Packet| match packet.payload() {
            Payload::RpcReply(reply) => reply.req_id.value() == id,
            Payload::RpcError(error) => error.req_id.value() == id,
            _ => false,
        };
        let mut came = self.handle(&Packet::rpc_request(name, args, id, route).expect("a request fits"), None);
        came.retain(|packet| !answer(packet));
        came
    }

    /// Stops the metadata carousel of the device at `route`, whose passes would fill a slow link.
    fn quiet(&mut self, route: DeviceRoute) -> Vec<Packet> {
        self.ask(route, "dev.metadata.broadcast.period", &0u16.to_le_bytes())
    }

    /// Runs the layout to now, rebooting the child once it is heard again and making the writes a
    /// burst asks for, and returns what came up.
    fn tick(&mut self, silent: &mut bool) -> Vec<Packet> {
        let mut sent = Vec::new();
        let heard = *silent && !self.device.child_silent.load(Ordering::SeqCst);
        *silent = self.device.child_silent.load(Ordering::SeqCst);
        if heard {
            let child = child();
            sent.extend(self.up(|tree, now, up| {
                tree.each(now, up, &mut |device, up| if device.route == child { device.reboot(now, up) })
            }));
            sent.extend(self.quiet(child));
            self.booted(true);
        }
        for value in 0..self.device.bursting.swap(0, Ordering::SeqCst) {
            sent.extend(self.ask(DeviceRoute::root(), "test.status", &[(value % 255) as u8 + 1]));
        }
        sent.extend(self.up(|tree, now, up| tree.tick(now, up)));
        sent
    }
}

/// Serves one boot of the device on `listener` until its host stops. It serves one connection at
/// a time, and closes at once each that comes while it serves one.
pub(crate) async fn serve(device: Arc<Device>, listener: TcpListener) {
    let index = device.boots.fetch_add(1, Ordering::SeqCst);
    let routes = match device.has_child.load(Ordering::SeqCst) {
        true => vec![DeviceRoute::root(), child()],
        false => vec![DeviceRoute::root()],
    };
    let config = config(u64::from(index) * 2 + 1, device.unnumbered.load(Ordering::SeqCst));
    let devices = routes.iter().enumerate().map(|(at, route)| SimDevice::new(&config, *route, at, 0));
    let mut boot = Boot {
        index,
        born: Instant::now() - RUNNING,
        tree: Node::build(devices.collect()).expect("a layout"),
        device,
        beat: tokio::time::interval(BEAT),
    };
    for route in routes {
        boot.quiet(route);
    }
    boot.booted(false);
    boot.booted(true);
    let (handed, incoming) = crate::chan::unbounded();
    crate::chan::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            if handed.send(stream).is_err() {
                return;
            }
        }
    });
    let mut silent = false;
    loop {
        let stream = tokio::select! {
            accepted = incoming.recv_async() => match accepted {
                Ok(stream) => stream,
                Err(_) => return,
            },
            _ = boot.beat.tick() => {
                boot.tick(&mut silent);
                continue;
            }
        };
        boot.device.accepted.fetch_add(1, Ordering::SeqCst);
        let connection = boot.device.served.fetch_add(1, Ordering::SeqCst);
        boot.device.did(index, Did::Accepted);
        boot.device.open.fetch_add(1, Ordering::SeqCst);
        connected(&mut boot, &incoming, stream, connection, &mut silent).await;
        boot.device.open.fetch_sub(1, Ordering::SeqCst);
        boot.device.did(index, Did::Ended { connection });
    }
}

/// Serves `stream`, the device's connection `connection`, until it ends, refusing each other
/// that comes `incoming` meanwhile.
async fn connected(
    boot: &mut Boot,
    incoming: &crate::chan::Receiver<TcpStream>,
    mut stream: TcpStream,
    connection: u32,
    silent: &mut bool,
) {
    let generation = boot.device.generation.load(Ordering::SeqCst);
    let mut outgoing = boot.up(|tree, now, up| tree.each(now, up, &mut |device, up| device.connected(now, up)));
    let mut delayed: Vec<(Instant, Packet)> = Vec::new();
    let (mut read, mut chunk) = (Vec::new(), [0u8; 512]);
    let mut unread = Unread::of(&stream);
    while boot.device.generation.load(Ordering::SeqCst) == generation {
        outgoing.extend(crate::chan::lock(&boot.device.outbox).drain(..));
        let bytes: Vec<u8> = outgoing.drain(..).flat_map(|packet| packet.as_bytes().to_vec()).collect();
        if !bytes.is_empty() && !unread.write(&mut stream, &bytes).await {
            return;
        }
        tokio::select! {
            biased;
            got = stream.read(&mut chunk) => match got {
                Ok(0) | Err(_) => return,
                Ok(n) => read.extend_from_slice(&chunk[..n]),
            },
            refused = incoming.recv_async() => if refused.is_ok() {
                boot.device.accepted.fetch_add(1, Ordering::SeqCst);
                boot.device.refused.fetch_add(1, Ordering::SeqCst);
            },
            () = unread.given_up() => return,
            _ = boot.beat.tick() => outgoing.extend(boot.tick(silent)),
        }
        while let Ok((packet, used)) = Packet::from_slice_prefix(&read) {
            read.drain(..used);
            let named = |name: &[u8]| matches!(packet.payload(), Payload::RpcRequest(r) if r.method == Method::ByName(name));
            match named(b"dev.name") {
                true => delayed.push((Instant::now() + *crate::chan::lock(&boot.device.reply_delay), packet)),
                false => outgoing.extend(boot.handle(&packet, Some(connection))),
            }
        }
        let due = delayed.extract_if(.., |(at, _)| *at <= Instant::now()).collect::<Vec<_>>();
        for (_, packet) in due {
            outgoing.extend(boot.handle(&packet, Some(connection)));
        }
    }
}

/// How long what the device wrote may go unread before it drops its peer. The firmware drops a
/// peer that has not acknowledged what it sent for 20 s, and turmoil, which has no
/// acknowledgements, gives a write's room back once the peer reads it.
#[cfg(turmoil)]
const UNACKNOWLEDGED: Duration = Duration::from_secs(20);

/// What the peer of a connection has read of what the device wrote, under turmoil.
#[cfg(turmoil)]
struct Unread {
    ends: (std::net::SocketAddr, std::net::SocketAddr),
    written: u64,
    read: u64,
    since: Instant,
}

#[cfg(turmoil)]
impl Unread {
    fn of(stream: &TcpStream) -> Unread {
        let ends = (stream.local_addr().expect("an address"), stream.peer_addr().expect("a peer"));
        Unread { ends, written: 0, read: 0, since: Instant::now() }
    }

    /// Takes in what the peer has read since the device last looked.
    fn look(&mut self) {
        let read = crate::seam::turmoil::bytes_read(self.ends.1, self.ends.0);
        if read != self.read {
            (self.read, self.since) = (read, Instant::now());
        }
    }

    /// When the device drops its peer unless the peer reads first.
    fn deadline(&mut self) -> Instant {
        self.look();
        match self.written > self.read {
            true => self.since + UNACKNOWLEDGED,
            false => Instant::now() + UNACKNOWLEDGED,
        }
    }

    /// Whether the peer has left what the device wrote unread for [`UNACKNOWLEDGED`].
    fn over(&mut self) -> bool {
        self.look();
        self.written > self.read && self.since + UNACKNOWLEDGED <= Instant::now()
    }

    /// Writes `bytes`, and returns whether the connection lasts, as it does not once the write
    /// fails or the peer is [`over`](Self::over). A write that waits for room writes nothing, so
    /// one dropped at the deadline is made again in full.
    async fn write(&mut self, stream: &mut TcpStream, bytes: &[u8]) -> bool {
        self.look();
        if self.read >= self.written {
            self.since = Instant::now();
        }
        self.written += bytes.len() as u64;
        loop {
            let deadline = self.deadline();
            tokio::select! {
                written = stream.write_all(bytes) => return written.is_ok(),
                () = crate::chan::sleep_until(deadline) => if self.over() {
                    return false;
                },
            }
        }
    }

    /// Waits until the peer is [`over`](Self::over).
    async fn given_up(&mut self) {
        while !self.over() {
            crate::chan::sleep_until(self.deadline()).await;
        }
    }
}

/// A connection on the loopback, where the kernel drops a peer that stops acknowledging.
#[cfg(not(turmoil))]
struct Unread;

#[cfg(not(turmoil))]
impl Unread {
    fn of(_stream: &TcpStream) -> Unread {
        Unread
    }

    async fn write(&mut self, stream: &mut TcpStream, bytes: &[u8]) -> bool {
        stream.write_all(bytes).await.is_ok()
    }

    async fn given_up(&mut self) {
        std::future::pending().await
    }
}

/// The device on a free port of `127.0.0.1`, served from a thread of its own until dropped.
pub(crate) struct Served {
    /// The URL it listens at.
    pub(crate) url: String,
    device: Arc<Device>,
    _stop: crate::chan::oneshot::Sender<()>,
}

impl Served {
    /// Serves a device of its own.
    pub(crate) fn start() -> Served {
        Served::of(Device::default())
    }

    /// Serves `device`, which boots as it was set up.
    pub(crate) fn of(device: Device) -> Served {
        let device = Arc::new(device);
        let (stop, stopped) = crate::chan::oneshot::channel();
        let (bound, address) = crate::chan::unbounded();
        let serving = device.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build();
            runtime.expect("a runtime").block_on(async move {
                let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await;
                let listener = listener.expect("a free port");
                let _ = bound.send(listener.local_addr().expect("an address"));
                tokio::select! {
                    () = serve(serving, listener) => {}
                    _ = stopped => {}
                }
            });
        });
        let url = format!("tcp://{}", address.recv().expect("a bound port"));
        Served { url, device, _stop: stop }
    }
}

impl std::ops::Deref for Served {
    type Target = Device;

    fn deref(&self) -> &Device {
        &self.device
    }
}
