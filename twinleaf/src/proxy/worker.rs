//! The link worker, the one task of a link. It owns the device's port and the
//! link's [`Engine`], and shares the port among many ports of clients.
//! [`new`] creates it, and it reports its state in a [`Readiness`].
//!
//! The worker reopens a device whose port closes, fails with an I/O error,
//! or goes quiet. A serial or UDP device that has answered goes quiet after
//! 1 s without a packet. A device on a TCP connection goes quiet after 3 s
//! without one, counted from the start of the attempt that opened the
//! connection. A proxy of this build at the other end of a TCP connection
//! goes quiet after 10 s without one, counted from its answer to the open,
//! as the open waits for that proxy's own device. Its connection ends first
//! if it hears nothing for 5 s, the quiet time of the link's keep alive,
//! while a proxy that is serving beats each second. The worker follows a
//! serial device that a replug moved to another port. Its ports stay open
//! meanwhile. The link's engine hears the device drop out as
//! [`SensorDisconnected`](crate::tio::packet::LinkStatus::SensorDisconnected)
//! and come back as
//! [`SensorReconnected`](crate::tio::packet::LinkStatus::SensorReconnected).
//! A reopened port counts only once the device answers on it. One the device
//! never answered on is a failed attempt, and the ports hear nothing of it.
//! Attempts run beside the ports' traffic and are tried each second.
//!
//! The worker stops when its first open fails, when its command sender
//! drops, or when a reconnect gives up after the reconnect timeout. The engine
//! hears a reconnect that gives up as
//! [`FailedToReconnect`](crate::tio::packet::LinkStatus::FailedToReconnect).
//! Its task ends once the device's port has let go of the device. An open in
//! flight on a blocking thread runs to its end first. A TCP open in flight is
//! dropped.
//!
//! The worker negotiates the serial rate, and hands the engine what arrives,
//! in the order the device sent it. Each port takes what one client's mount
//! sends, and the engine hears the answers to that client's requests with the
//! mount, and queues them on the client's urgent queue. The worker sends the
//! requests of the ports, of the engine and of its own rate negotiation under
//! ids of its own, and gives each port's reply back its original id. It fails
//! a request that the device does not answer in time, that a lost or
//! restarted device leaves, or that finds the queue to the device full, and a
//! port hears the failure as an RPC error. Control packets a port sends go to
//! the proxy and never reach the device.
//!
//! The worker never waits for a write to the device, so a device that takes
//! its packets slowly holds up neither its own samples nor the clients. Each
//! turn handles at most what the device's port held as the turn began, so a
//! device that sends faster than the worker handles leaves the ports theirs.
//!
//! The worker logs its device's events under the target `proxy::<url>`, and
//! those that say a link status it also announces to the engine, which the
//! proxy's clients hear as a device lost or back, under `status::<url>`. It
//! logs the device's own log packets under `device::<route>` at their own
//! level, and the traffic [`DumpFlags`] asks for.

use super::engine::{self, Engine, Follow, Mount};
use super::DumpFlags;
use crate::chan::StreamMap;
use crate::proto::heartbeat::{self, Heartbeat};
use crate::proto::log::LogLevel;
use crate::proto::rpc::{Method, RpcError};
use crate::proto::{DeviceRoute, PacketType};
use crate::rt::{finish, sleep_until_some, BoxFuture, Supervisor};
use crate::session::rpc::CallError;
use crate::session::{
    call_outcome, decode, older_build, Calls, Introduction, Layout, RawCallResult, Request, AUTO,
    CLIENT_KEEPALIVE, DEFAULT_RPC_TIMEOUT, HELLO_TIMEOUT, MAX_RPC_TIMEOUT,
};
use crate::tio::packet::{self, Packet};
use crate::tio::transport;
use crate::tio::transport::Port as HardwarePort;
use crate::tio::transport::{ReceiveResult, TransportEvent};

use futures_util::{FutureExt, StreamExt};
use std::env;
use std::fs;
use std::io;
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamNotifyClose;

/// How long a new link may take to deliver its first packet.
pub(super) const READY_TIMEOUT: Duration = Duration::from_secs(10);

/// Returns the depth of the queue each port fills for the proxy.
/// `TWINLEAF_PROXY_INTERFACE_TX_BUFSIZE` may raise it above the default.
pub(super) fn client_tx_channel_size() -> usize {
    let min_size = transport::DEFAULT_TX_CHANNEL_SIZE;
    if let Ok(req) = env::var("TWINLEAF_PROXY_INTERFACE_TX_BUFSIZE") {
        std::cmp::max(req.parse().unwrap_or(0), min_size)
    } else {
        min_size
    }
}

/// Whether a link's device has answered. The worker sets it, and the
/// proxy's link table reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) enum Readiness {
    /// Nothing has arrived yet.
    #[default]
    Pending,
    /// The device sent its first packet.
    Ready,
    /// The first open failed, for this reason.
    Failed(String),
}

/// What a link asks of its worker, to adopt the port of a client's mount.
pub(super) struct OpenPort {
    /// The mount, which the engine feeds until the port closes.
    pub(super) mount: Mount,
    /// The client's packets for the device, at their routes on the link.
    pub(super) from_client: mpsc::Receiver<Packet>,
    /// What each watch of the client, by its id, follows of the link from
    /// then on. The port closes once this ends.
    pub(super) watches: mpsc::Receiver<(u16, Follow)>,
}

/// A worker [`new`] created, and what its link holds of it.
pub(super) struct Started {
    /// The sender of the ports for the worker to adopt. The worker stops
    /// once every clone of it has dropped.
    pub(super) commands: mpsc::Sender<OpenPort>,
    /// The worker's readiness.
    pub(super) readiness: watch::Receiver<Readiness>,
    /// Runs the worker, as its link's task.
    pub(super) run: BoxFuture<'static, ()>,
}

/// What opens a device's port. It takes the sender the port delivers to,
/// and returns a future of the open port and of what answers at its other
/// end.
pub(super) struct Opener {
    opens: Box<dyn Fn(crate::chan::Sender<ReceiveResult>) -> Opening + Send + Sync>,
    /// Whether the worker may drop an open in flight when it stops.
    droppable: bool,
}

/// A future of an open port and of what answers at its other end.
type Opening = BoxFuture<'static, io::Result<Reached>>;

/// A port an open opened, and what answers at its other end.
pub(super) struct Reached {
    pub(super) port: HardwarePort,
    pub(super) peer: PeerKind,
}

/// What answers at the other end of a device's port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerKind {
    /// The device, or a proxy from an older build, which forwards its
    /// device's packets as its own.
    Device,
    /// A proxy of this build, whose `auto` the open opened.
    Proxy,
}

/// A port alone is one a device answers on.
impl From<HardwarePort> for Reached {
    fn from(port: HardwarePort) -> Reached {
        Reached {
            port,
            peer: PeerKind::Device,
        }
    }
}

impl Opener {
    /// Returns an opener that opens with `open`. The worker lets an open in
    /// flight run to its end before it stops.
    pub(super) fn new<F, R>(
        open: impl Fn(crate::chan::Sender<ReceiveResult>) -> F + Send + Sync + 'static,
    ) -> Opener
    where
        F: std::future::Future<Output = io::Result<R>> + Send + 'static,
        R: Into<Reached>,
    {
        Opener {
            opens: Opener::boxed(open),
            droppable: false,
        }
    }

    /// Returns an opener that opens with `open`, whose open in flight the
    /// worker drops when it stops. Dropping the open must leave nothing open.
    pub(super) fn droppable<F, R>(
        open: impl Fn(crate::chan::Sender<ReceiveResult>) -> F + Send + Sync + 'static,
    ) -> Opener
    where
        F: std::future::Future<Output = io::Result<R>> + Send + 'static,
        R: Into<Reached>,
    {
        Opener {
            opens: Opener::boxed(open),
            droppable: true,
        }
    }

    /// Returns `open` as an opener's function, whose future resolves to what
    /// the open reached.
    #[allow(clippy::type_complexity)]
    fn boxed<F, R>(
        open: impl Fn(crate::chan::Sender<ReceiveResult>) -> F + Send + Sync + 'static,
    ) -> Box<dyn Fn(crate::chan::Sender<ReceiveResult>) -> Opening + Send + Sync>
    where
        F: std::future::Future<Output = io::Result<R>> + Send + 'static,
        R: Into<Reached>,
    {
        Box::new(move |results| Box::pin(open(results).map(|opened| opened.map(Into::into))))
    }

    /// Returns a future that opens a port delivering to `results`.
    pub(super) fn open(&self, results: crate::chan::Sender<ReceiveResult>) -> Opening {
        (self.opens)(results)
    }
}

/// The name a TCP link gives in its hello to a proxy at the other end.
const LINK_NAME: &str = "a proxy's link";

/// The ids of a TCP link's hello and of its open of a proxy's `auto`.
const HELLO_ID: u16 = 1;
const OPEN_ID: u16 = 2;

/// What answers at the other end of a TCP link.
enum Peer {
    /// A proxy of this build, whose `auto` the link opened.
    Proxy,
    /// A device, or a proxy from an older build, with what it sent first if
    /// it sent anything.
    Device(Option<ReceiveResult>),
}

/// Connects to the TCP peer at `url`, and returns its port, which delivers
/// to `results`, and what answers on it. The link says hello first. A proxy of this build answers,
/// and the link then opens its `auto` as a control client does, so that it
/// hears the proxy's link statuses for each route and keeps the connection
/// alive. Any other peer answers with something else, or with nothing
/// within [`HELLO_TIMEOUT`], and its packets are a device's. A
/// proxy from an older build forwards its device's packets, so it is such a
/// peer.
///
/// The task `link relay <url>` on `tasks` hands what the port receives to
/// `results`. No one holds it. It ends once the port's task has ended and
/// so closed what the relay reads, which the drop of the port brings about,
/// or once nothing receives from `results`.
///
/// # Errors
///
/// Returns an error if the connection fails, closes before the peer
/// answers, or a proxy at the other end refuses the hello or the open.
async fn open_tcp(
    url: &str,
    results: crate::chan::Sender<ReceiveResult>,
    tasks: &Supervisor,
) -> io::Result<Reached> {
    let (deliver, received) = crate::chan::bounded(transport::DEFAULT_RX_CHANNEL_SIZE);
    let port = HardwarePort::open(url, deliver, tasks).await?;
    let (peer, first) = match greet(&port, &received, url).await? {
        Peer::Proxy => (PeerKind::Proxy, None),
        Peer::Device(first) => (PeerKind::Device, first),
    };
    let proxied = peer == PeerKind::Proxy;
    tasks.spawn(format_args!("link relay {url}"), async move {
        if let Some(first) = first {
            if results.send_async(first).await.is_err() {
                return;
            }
        }
        while let Ok(result) = received.recv_async().await {
            if proxied && !relayed(&result) {
                continue;
            }
            if results.send_async(result).await.is_err() {
                break;
            }
        }
    });
    Ok(Reached { port, peer })
}

/// Says hello on `port` and tells from the answer, read from `received`,
/// what is at `url`. Opens the `auto` of a proxy that answers.
async fn greet(
    port: &HardwarePort,
    received: &crate::chan::Receiver<ReceiveResult>,
    url: &str,
) -> io::Result<Peer> {
    let (name, hello) = Request::Hello(Introduction::of_this_process(LINK_NAME)).encode();
    let request = Packet::proxy_request(name, &hello, HELLO_ID).map_err(io::Error::other)?;
    port.send_async(request).await.map_err(io::Error::other)?;
    let first = match tokio::time::timeout(HELLO_TIMEOUT, received.recv_async()).await {
        Err(_) => return Ok(Peer::Device(None)),
        Ok(Err(_)) => return Err(closed(url)),
        Ok(Ok(first)) => first,
    };
    let host = match &first {
        Ok(TransportEvent::Packet(pkt)) => match pkt.payload() {
            packet::Payload::ProxyRx(packet::ProxyRx::Reply(reply))
                if reply.req_id.value() == HELLO_ID =>
            {
                decode::<Introduction>(reply.value).map_err(|_| older_build(url))?
            }
            packet::Payload::ProxyRx(packet::ProxyRx::Error(error))
                if error.req_id.value() == HELLO_ID =>
            {
                return Err(refused(url, error.message));
            }
            _ => return Ok(Peer::Device(Some(first))),
        },
        _ => return Ok(Peer::Device(Some(first))),
    };
    log::debug!("the proxy at {url} is {host}");
    let (name, target) = Request::Open {
        target: AUTO.to_string(),
    }
    .encode();
    let request = Packet::proxy_request(name, &target, OPEN_ID).map_err(io::Error::other)?;
    port.send_async(request).await.map_err(io::Error::other)?;
    // The other proxy hangs up on a client that is quiet too long, and an
    // open may wait longer than that for its device.
    port.keep_alive(CLIENT_KEEPALIVE).await;
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        let event = tokio::time::timeout_at(deadline, received.recv_async())
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("{url} did not open its auto in time"),
                )
            })?
            .map_err(|_| closed(url))?;
        let Ok(TransportEvent::Packet(pkt)) = event else {
            continue;
        };
        match pkt.payload() {
            packet::Payload::ProxyRx(packet::ProxyRx::Reply(reply))
                if reply.req_id.value() == OPEN_ID =>
            {
                let opened = String::from_utf8_lossy(reply.value);
                log::debug!("{url} is {host}, which opened {opened} for this link");
                break;
            }
            packet::Payload::ProxyRx(packet::ProxyRx::Error(error))
                if error.req_id.value() == OPEN_ID =>
            {
                return Err(refused(url, error.message));
            }
            packet::Payload::ProxyRx(packet::ProxyRx::Link(packet::LinkStatus::Stopped)) => {
                return Err(closed(url));
            }
            _ => {}
        }
    }
    Ok(Peer::Proxy)
}

/// Returns `true` if a link to a proxy passes `result` on to its worker. A
/// status of a subtree is passed on, and so is a sign of life, which keeps
/// the link alive. Replies are the link's own, and a stop of the proxy is
/// heard as the connection closes.
fn relayed(result: &ReceiveResult) -> bool {
    let Ok(TransportEvent::Packet(pkt)) = result else {
        return true;
    };
    match pkt.payload() {
        packet::Payload::ProxyRx(packet::ProxyRx::Link(packet::LinkStatus::Stopped)) => false,
        packet::Payload::ProxyRx(packet::ProxyRx::Link(_) | packet::ProxyRx::Alive) => true,
        packet::Payload::ProxyRx(_) => false,
        _ => true,
    }
}

/// Returns the error for a TCP peer at `url` that closed before it answered.
fn closed(url: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        format!("{url} closed the connection before it answered"),
    )
}

/// Returns the error for a proxy at `url` that refused a request, saying
/// `message`.
fn refused(url: &str, message: &[u8]) -> io::Error {
    let message = String::from_utf8_lossy(message);
    io::Error::other(format!("the proxy at {url} refused this link: {message}"))
}

/// How many commands may wait for a worker.
const COMMAND_LANE: usize = 64;

/// Creates the worker of the device at `url`, which `open` opens. A lost
/// device is retried for `reconnect_timeout`, or forever with `None`. The
/// worker logs the traffic `dump` asks for, and names the device's routes as
/// the proxy's `default` layout shows them. It hands `engine` every packet of
/// the device, and sends what the engine asks.
pub(super) fn new(
    url: &str,
    reconnect_timeout: Option<Duration>,
    dump: DumpFlags,
    default: watch::Receiver<Option<Layout>>,
    open: Opener,
    engine: Engine,
) -> Started {
    let (commands, command_queue) = mpsc::channel(COMMAND_LANE);
    let (readiness, watched) = watch::channel(Readiness::Pending);
    let mut worker = Worker::new(
        url.to_string(),
        reconnect_timeout,
        command_queue,
        dump,
        readiness,
        open,
        engine,
    );
    worker.default = Some(default);
    Started {
        commands,
        readiness: watched,
        run: Box::pin(worker.run()),
    }
}

/// Returns the opener of the device at `url`. A TCP device connects as a
/// future, which the worker drops if it stops meanwhile. Any other device
/// opens in one blocking step on `tasks`. If that port does not open, the
/// step looks for a serial device that a replug moved to another port, and
/// opens that.
pub(super) fn opener(tasks: &Supervisor, url: &str) -> Opener {
    let tasks = tasks.clone();
    let url = url.to_string();
    if HardwarePort::opens_as_future(&url) {
        return Opener::droppable(move |results| {
            let (url, tasks) = (url.clone(), tasks.clone());
            async move {
                match transport::is_tcp(&url) {
                    true => open_tcp(&url, results, &tasks).await,
                    false => HardwarePort::open(&url, results, &tasks)
                        .await
                        .map(Reached::from),
                }
            }
        });
    }
    // The key of a serial device, taken on the first attempt while the
    // device is likely present.
    let identity = Arc::new(OnceLock::new());
    Opener::new(move |results| {
        let (url, identity, on) = (url.clone(), identity.clone(), tasks.clone());
        let opening = tasks.spawn_blocking(move || {
            let key: &Option<String> = identity.get_or_init(|| self::identity(&url));
            match HardwarePort::new_on(&url, results.clone(), &on) {
                Ok(port) => Ok(port),
                Err(error) => match relocate(&url, key.as_deref()) {
                    Some(moved) => HardwarePort::new_on(&moved, results, &on),
                    None => Err(error),
                },
            }
        });
        async move { opening.await.map_err(io::Error::other)? }
    })
}

/// A state of the rate autonegotiation.
#[derive(Debug, Clone)]
enum RateChange {
    DoNothing,
    WaitingForSession,
    QueryDeviceRate,
    WaitingDeviceRate,
    SetDeviceRate,
    WaitingNewRate,
    SettingPort,
    RateChanged,
    ResettingPort,
    GaveUp,
}

/// A device's port and the state of its rate negotiation.
struct Device {
    port: HardwarePort,
    /// What answers at the other end of the port.
    peer: PeerKind,
    /// What the port receives.
    results: crate::chan::RecvStream<'static, ReceiveResult>,
    rate_change_state: RateChange,
    /// The change of the port's own rate under way.
    setting_rate: Option<BoxFuture<'static, io::Result<()>>>,
    /// When the port last received a packet or text. Before it has received
    /// either, it is when a proxy's open of its `auto` answered, or for any
    /// other peer when the attempt that opened the port started.
    last_rx: Instant,
    seen_since_connect: bool,
    last_session: Option<u32>,
    restarted: bool,
}

impl Device {
    /// Creates a device reached as `reached` says, whose results arrive on
    /// `results`, by an attempt to open it that started at `started`. It is
    /// called as the open ends.
    fn new(
        reached: Reached,
        results: crate::chan::Receiver<ReceiveResult>,
        started: Instant,
    ) -> Device {
        let Reached { port, peer } = reached;
        // Kickstart rate autonegotiation only if the port supports
        // changing rates and the target rate differs from the default.
        let mut rate_change_state = RateChange::DoNothing;
        if let Some(rates) = port.rate_info() {
            if rates.target_bps != rates.default_bps {
                rate_change_state = RateChange::WaitingForSession;
            }
        }
        // A proxy's answer to the open is a sign of life. The open itself
        // may wait for the proxy's own device for as long as
        // `READY_TIMEOUT`.
        let last_rx = match peer {
            PeerKind::Proxy => Instant::now(),
            PeerKind::Device => started,
        };
        Device {
            port,
            peer,
            results: results.into_stream(),
            rate_change_state,
            setting_rate: None,
            last_rx,
            seen_since_connect: false,
            last_session: None,
            restarted: false,
        }
    }

    /// Returns `true` if the device's rate is not negotiated.
    fn has_static_rate(&self) -> bool {
        matches!(self.rate_change_state, RateChange::DoNothing)
    }

    /// Returns `false` while the device's rate is changing. Packets for the
    /// device are held back until it returns `true`.
    fn safe_to_forward(&self) -> bool {
        !matches!(
            self.rate_change_state,
            RateChange::SetDeviceRate
                | RateChange::WaitingNewRate
                | RateChange::SettingPort
                | RateChange::ResettingPort
        )
    }

    /// Changes the port's own rate to `bps` once what is queued to the
    /// device is written, and moves the negotiation to `state` meanwhile.
    fn set_rate(&mut self, bps: u32, state: RateChange) {
        self.setting_rate = Some(Box::pin(self.port.set_rate(bps)));
        self.rate_change_state = state;
    }

    /// Waits for what comes of the port next. What the port receives while
    /// its rate changes comes after the change.
    async fn next(&mut self) -> FromPort {
        if self.setting_rate.is_some() {
            return FromPort::RateSet(finish(&mut self.setting_rate).await);
        }
        let result = self.results.next().await;
        FromPort::Received(result.unwrap_or(Err(transport::RecvError::Disconnected)))
    }

    /// Returns how many results the port holds that are due.
    fn held(&self) -> usize {
        match self.setting_rate {
            Some(_) => 0,
            None => self.results.len(),
        }
    }

    /// Returns how long the device may stay silent before the watchdog tears
    /// it down.
    fn liveness_timeout(&self) -> Duration {
        match (self.peer, self.port.kind()) {
            (PeerKind::Proxy, _) => LIVENESS_TIMEOUT_PROXY,
            (PeerKind::Device, transport::TransportKind::Tcp) => LIVENESS_TIMEOUT_TCP,
            (
                PeerKind::Device,
                transport::TransportKind::Serial | transport::TransportKind::Udp,
            ) => LIVENESS_TIMEOUT,
        }
    }

    /// Returns when the device counts as lost if nothing more arrives. A TCP
    /// port's clock runs from the moment [`Device::new`] sets, so a
    /// connection nothing ever answers on is lost too. Any other port has no
    /// deadline, and returns `None`, before the device has answered. Nor has
    /// a port whose rate changes, as what it receives then is not read yet.
    fn liveness_deadline(&self) -> Option<Instant> {
        let tcp = matches!(self.port.kind(), transport::TransportKind::Tcp);
        let counts = self.setting_rate.is_none() && (tcp || self.seen_since_connect);
        counts.then(|| self.last_rx + self.liveness_timeout())
    }

    /// Returns when the port goes back to its default rate if nothing
    /// arrives at the new rate, or `None` while no new rate is on trial.
    fn rate_trial_deadline(&self) -> Option<Instant> {
        matches!(self.rate_change_state, RateChange::RateChanged).then(|| self.last_rx + RATE_TRIAL)
    }

    /// Returns the device's rate information. Panics if the port's rate is
    /// not settable.
    fn rates(&self) -> transport::RateInfo {
        self.port
            .rate_info()
            .expect("Rates requested for unsupported device")
    }

    /// Notes `result`, which the port received. Packets and text refresh
    /// the device's liveness. A heartbeat of the root device moves the rate
    /// negotiation on, and marks the device restarted when its session
    /// changes.
    fn received(&mut self, result: &ReceiveResult) {
        if let Ok(TransportEvent::Packet(_) | TransportEvent::Text(_)) = result {
            self.last_rx = Instant::now();
        }
        let Ok(TransportEvent::Packet(pkt)) = result else {
            return;
        };
        // Every packet passes here, so its type is read before its payload.
        if pkt.ptype() != PacketType::HEARTBEAT || !pkt.route().is_empty() {
            return;
        }
        let packet::Payload::Heartbeat(Heartbeat::Session { session, .. }) = pkt.payload() else {
            return;
        };
        let old_session = self.last_session.replace(session.value());
        if let RateChange::WaitingForSession = self.rate_change_state {
            self.rate_change_state = RateChange::QueryDeviceRate;
        } else if old_session.is_some_and(|old| old != session.value()) {
            if !self.has_static_rate() {
                self.rate_change_state = RateChange::QueryDeviceRate;
            }
            self.restarted = true;
        }
    }
}

/// What comes of a device's port.
enum FromPort {
    Received(ReceiveResult),
    /// How the change of the port's own rate ended.
    RateSet(io::Result<()>),
}

/// A request the device was sent, and who waits for its answer.
struct Call {
    /// The route the request went to, the only one its answer comes from.
    route: DeviceRoute,
    asker: Asker,
}

/// Who waits for the answer to a request.
enum Asker {
    /// A port, by the id it gave the request and the name it called, if it
    /// called one.
    Port {
        port: u64,
        id: u16,
        name: Option<String>,
    },
    /// The rate negotiation, by its step.
    Rate(RateStep),
    /// The link's engine.
    Engine(engine::Asker),
}

impl Asker {
    /// Returns how long the asker waits for the answer. A port's own deadline
    /// comes first, and this one only frees the id of a request never
    /// answered.
    fn timeout(&self) -> Duration {
        match self {
            Asker::Port { .. } => MAX_RPC_TIMEOUT,
            Asker::Rate(_) => RATE_TIMEOUT,
            Asker::Engine(_) => DEFAULT_RPC_TIMEOUT,
        }
    }
}

/// A request of the rate negotiation.
#[derive(Debug, Clone, Copy)]
enum RateStep {
    /// Asks for the device's closest rate to the target.
    Query,
    /// Tells the device to change to the target.
    Set,
}

/// The state of one device's link. [`new`] creates it, with the future that
/// runs it as the link's task.
struct Worker {
    url: String,
    reconnect_timeout: Option<Duration>,
    command_queue: mpsc::Receiver<OpenPort>,
    /// The target the worker logs under, `proxy::<url>`.
    log_target: String,
    /// The target it logs a link status it announces under, `status::<url>`.
    status_target: String,
    /// The traffic to log.
    dump: DumpFlags,
    /// The worker's readiness, which the link watches.
    readiness: watch::Sender<Readiness>,
    /// What opens the device's port.
    open: Opener,
    /// The proxy's default layout, which says where its clients see this
    /// device, for the log. `None` for a worker on its own.
    default: Option<watch::Receiver<Option<Layout>>>,

    device: Option<Device>,
    /// The attempt in flight to open the device.
    attempt: Option<BoxFuture<'static, io::Result<Device>>>,
    /// Whether an attempt has opened the device. The worker stops if the
    /// first one fails.
    opened: bool,
    /// When reconnecting gives up, counted from when the device was lost. It
    /// is cleared once the device answers again. `None` while the device is
    /// not being reconnected, or if it is retried forever.
    reconnect_deadline: Option<Instant>,
    /// When the next attempt to reopen the device is due.
    next_attempt: Instant,

    /// The number to give the next port.
    next_port: u64,
    /// The state of the link's devices and the mount of each client's port.
    /// It hears every packet and answer, and lets the clients go as it drops.
    engine: Engine,
    /// The packets of each port, which wait while the device cannot be sent
    /// any.
    inputs: StreamMap<u64, ReceiverStream<Packet>>,
    /// The watches of each port, which never wait for the device. Each
    /// notifies when its port closes.
    watches: StreamMap<u64, StreamNotifyClose<ReceiverStream<(u16, Follow)>>>,

    /// The requests the device has not answered yet.
    calls: Calls<Call>,
}

/// How long a device on a serial or UDP port that has already sent a packet
/// may stay silent before its port is torn down and reopened. It may miss
/// five heartbeats.
const LIVENESS_TIMEOUT: Duration = heartbeat::PERIOD.saturating_mul(5);

/// How long a device on a TCP connection may stay silent. It allows one RTO
/// plus slack. The silence counts from the start of the attempt to open the
/// connection, so the connect, the hello and the wait for the first packet
/// together take at most this long.
const LIVENESS_TIMEOUT_TCP: Duration = Duration::from_millis(3000);

/// How long a proxy of this build at the other end of a TCP connection may
/// stay silent. The silence counts from the proxy's answer to the open of
/// its `auto`, as that open may itself take up to [`READY_TIMEOUT`]
/// while the proxy waits for its own device.
///
/// The connection ends sooner on its own. The link keeps it alive as a
/// client does, with [`CLIENT_KEEPALIVE`], whose transport ends a
/// connection that hears nothing for 5 s, and the worker then loses the
/// device as on any failed port. The proxy beats each second it sends
/// nothing else, so a proxy that is serving is never silent that long.
const LIVENESS_TIMEOUT_PROXY: Duration = Duration::from_secs(10);

/// How long the worker waits after an attempt to reopen a device fails, or
/// opens a port the device never answers on, before the next attempt.
pub(super) const RECONNECT_INTERVAL: Duration = Duration::from_secs(1);

/// How long a port at a new rate may go without receiving before it goes
/// back to its default rate.
const RATE_TRIAL: Duration = Duration::from_millis(1000);

/// How long the device may take to answer a request of the rate negotiation.
const RATE_TIMEOUT: Duration = Duration::from_secs(1);

impl Worker {
    /// Creates the worker of the device at `url`, which `open` opens. It
    /// hands `engine` every packet of the device, and sends what the engine
    /// asks. It adopts the ports `command_queue` brings, reports its
    /// state in `readiness`, and stops once every command sender has dropped.
    fn new(
        url: String,
        reconnect_timeout: Option<Duration>,
        command_queue: mpsc::Receiver<OpenPort>,
        dump: DumpFlags,
        readiness: watch::Sender<Readiness>,
        open: Opener,
        engine: Engine,
    ) -> Worker {
        Worker {
            log_target: format!("proxy::{url}"),
            status_target: format!("status::{url}"),
            url,
            reconnect_timeout,
            command_queue,
            dump,
            readiness,
            open,
            device: None,
            attempt: None,
            opened: false,
            reconnect_deadline: None,
            next_attempt: Instant::now(),
            next_port: 0,
            engine,
            inputs: StreamMap::new(),
            watches: StreamMap::new(),
            calls: Calls::new(),
            default: None,
        }
    }

    /// The route at which a client of the proxy's default layout sees `route`
    /// of this device. A device the layout does not mount there is named by
    /// its URL and the route on it.
    fn shown(&self, route: DeviceRoute) -> String {
        let default = self.default.as_ref().map(|default| default.borrow());
        let mounted = default
            .as_deref()
            .and_then(Option::as_ref)
            .into_iter()
            .flat_map(|layout| &layout.mounts)
            .filter(|mount| mount.url == self.url)
            .filter_map(|mount| {
                let shown = route.rerooted(&mount.source, &mount.prefix).ok()?;
                Some((mount.source.len(), shown))
            })
            .max_by_key(|(depth, _)| *depth);
        match mounted {
            Some((_, shown)) => shown.to_string(),
            None => format!("{} {route}", self.url),
        }
    }

    /// Returns a future that opens the device's port.
    fn open_device(&self) -> BoxFuture<'static, io::Result<Device>> {
        let (sender, results) = crate::chan::bounded(transport::DEFAULT_RX_CHANNEL_SIZE);
        let started = Instant::now();
        let opening = self.open.open(sender);
        Box::pin(async move { Ok(Device::new(opening.await?, results, started)) })
    }

    /// Drops the port after it closed, failed, or went quiet. The ports
    /// stay open, and the worker reopens the device until the reconnect
    /// timeout passes. If the device had answered on the port, every port
    /// hears that it was lost. If not, the ports hear nothing, and the next
    /// attempt is put off as after a failed open.
    fn lose_device(&mut self) {
        let Some(device) = self.device.take() else {
            return;
        };
        let now = Instant::now();
        if self.reconnect_deadline.is_none() {
            self.reconnect_deadline = self.reconnect_timeout.map(|timeout| now + timeout);
        }
        if device.seen_since_connect {
            log::warn!(target: &self.status_target, "Sensor disconnected");
            self.tell(packet::LinkStatus::SensorDisconnected);
        } else {
            log::debug!("lost {} before it answered", self.url);
            self.next_attempt = now + RECONNECT_INTERVAL;
        }
    }

    /// Adopts the port of a client's mount that `open` brings.
    fn adopt(&mut self, open: OpenPort) {
        let port = self.next_port;
        self.next_port += 1;
        self.inputs
            .insert(port, ReceiverStream::new(open.from_client));
        let watches = StreamNotifyClose::new(ReceiverStream::new(open.watches));
        self.watches.insert(port, watches);
        self.engine.open(port, open.mount);
        log::trace!(target: &self.log_target, "Port {port} opened");
    }

    /// Tells the engine, and through it the clients, the link's `status`.
    fn tell(&mut self, status: packet::LinkStatus) {
        self.engine.hear(&Packet::link(status));
    }

    /// Forwards a packet from port `port` to the device. Drops a control
    /// packet, and answers a request the device cannot be sent with an RPC
    /// error.
    fn port_packet(&mut self, port: u64, pkt: Packet) {
        // A control packet talks to the proxy itself, never to a device.
        // Only PROXY_TX and PROXY_RX talk to the proxy, so a packet of type
        // 64 from a port is forwarded like any other packet.
        if matches!(pkt.ptype(), PacketType::PROXY_TX | PacketType::PROXY_RX) {
            log::debug!("dropping a control packet from port {port}: {pkt:?}");
            return;
        }
        let packet::Payload::RpcRequest(request) = pkt.payload() else {
            if let Some(Err(error)) = self.device.as_ref().map(|device| device.port.try_send(pkt)) {
                log::debug!("dropping a packet from port {port}: {error}");
            }
            return;
        };
        let id = request.id.value();
        let name = match request.method {
            Method::ByName(name) => String::from_utf8(name.to_vec()).ok(),
            Method::ById(_) => None,
        };
        self.call(&pkt, Asker::Port { port, id, name });
    }

    /// Sends `request` to the device, and keeps `asker` until its answer or
    /// its timeout. Fails the call at once if every id is taken, the port's
    /// queue is full or there is no device to send to.
    fn call(&mut self, request: &Packet, asker: Asker) {
        let route = request.route();
        let deadline = Instant::now() + asker.timeout();
        let sent = (self.calls).send(request, deadline, Call { route, asker }, |request| {
            let Some(device) = &self.device else {
                return Err(CallError::ResponseLost);
            };
            // A fault of the device shows in the main loop.
            device.port.try_send(request).map_err(|error| match error {
                transport::SendError::Full => CallError::RequestNotSubmitted,
                transport::SendError::Disconnected => CallError::ResponseLost,
            })
        });
        if let Err((call, error)) = sent {
            let unsent = match error {
                CallError::RequestNotSubmitted => RpcError::NoBufs,
                _ => RpcError::Undefined,
            };
            self.fail(call, error, unsent);
        }
    }

    /// Handles what the device's port holds now, without waiting. What
    /// arrives meanwhile waits for the next turn, so a device that sends
    /// faster than the worker handles leaves the ports theirs.
    async fn receive_device(&mut self) {
        let held = self.device.as_ref().map_or(0, Device::held);
        for _ in 0..held {
            let device = self.device.as_mut();
            let next = device.and_then(|device| device.results.next().now_or_never().flatten());
            let Some(result) = next else { return };
            self.device_received(result);
            crate::chan::work().await;
        }
    }

    /// Handles `result`, which the device's port received. An I/O error or
    /// a disconnect loses the device.
    fn device_received(&mut self, result: ReceiveResult) {
        let Some(device) = self.device.as_mut() else {
            return;
        };
        device.received(&result);
        match result {
            // A proxy's sign of life keeps the link alive, which `received`
            // noted. It is no answer of the device, and no port hears it.
            Ok(TransportEvent::Packet(pkt))
                if matches!(
                    pkt.payload(),
                    packet::Payload::ProxyRx(packet::ProxyRx::Alive)
                ) => {}
            Ok(TransportEvent::Packet(pkt)) => {
                // First packet since (re)connect: the device is live, announce it.
                let first_packet = !std::mem::replace(&mut device.seen_since_connect, true);
                if first_packet {
                    self.reconnect_deadline = None;
                    if *self.readiness.borrow() == Readiness::Ready {
                        log::info!(target: &self.status_target, "Sensor reconnected");
                        self.tell(packet::LinkStatus::SensorReconnected);
                    } else {
                        // Initial connect needs no wire status.
                        log::trace!(target: &self.log_target, "Sensor connected");
                        self.readiness.send_replace(Readiness::Ready);
                    }
                }
                log_device_packet(&pkt, self.dump, || self.shown(pkt.route()));
                self.dispatch_device_packet(pkt);
            }
            Ok(TransportEvent::Text(text)) => {
                log::info!(target: &self.log_target, "Text: {text}");
            }
            Ok(TransportEvent::RejectedFrame(perror)) => {
                log::debug!(target: &self.log_target, "Protocol error: {perror:?}");
            }
            // A port that failed is lost as one that closed is, and the
            // device is reopened.
            Err(err) => {
                log::debug!("lost {}: {err}", self.url);
                self.lose_device();
            }
        }
    }

    /// Hands `pkt`, which the device sent, to the engine, or the answer of a
    /// request to who asked it.
    fn dispatch_device_packet(&mut self, pkt: Packet) {
        let Some((wire_id, outcome)) = call_outcome(&pkt) else {
            return self.engine.hear(&pkt);
        };
        let route = pkt.route();
        let Some(call) = self.calls.answer_if(wire_id, |call| call.route == route) else {
            log::trace!(target: &self.log_target, "No request waits for reply {wire_id}");
            return;
        };
        match call.asker {
            Asker::Port { port, id, name } => {
                log::trace!(
                    target: &self.log_target,
                    "Reply {wire_id} goes to port {port} as {id}"
                );
                self.engine.answer(port, pkt.with_rpc_id(id), name);
            }
            Asker::Rate(step) => self.rate_answered(step, outcome),
            Asker::Engine(asker) => self.engine.complete(asker, outcome),
        }
    }

    /// Fails `call` for the reason `error`, which a port hears as the RPC
    /// error `code` in place of its reply.
    fn fail(&mut self, call: Call, error: CallError, code: RpcError) {
        let Call { route, asker } = call;
        match asker {
            Asker::Port { port, id, .. } => {
                log::trace!(target: &self.log_target, "RPC {id} of port {port} failed: {error}");
                (self.engine).answer(port, Packet::rpc_error(id, code, route), None);
            }
            Asker::Rate(step) => self.rate_answered(step, Err(error)),
            Asker::Engine(asker) => self.engine.complete(asker, Err(error)),
        }
    }

    /// Fails every request whose timeout has come at `now`.
    fn fail_late(&mut self, now: Instant) {
        for call in self.calls.expire(now) {
            self.fail(call, CallError::Timeout, RpcError::Timeout);
        }
    }

    /// Fails every request in flight, as the device is lost or restarted or
    /// the worker stops. A port hears a timeout, as the request was sent and
    /// may have taken effect.
    fn fail_all(&mut self) {
        for call in self.calls.drain().collect::<Vec<_>>() {
            self.fail(call, CallError::ResponseLost, RpcError::Timeout);
        }
    }

    /// Sends the device the request of `step` for the `target` rate, and moves
    /// the negotiation to `state`.
    fn ask_rate(&mut self, step: RateStep, target: u32, state: RateChange) {
        let method = match step {
            RateStep::Query => "dev.port.rate.near",
            RateStep::Set => "dev.port.rate",
        };
        let request = Packet::rpc_request(method, &target.to_le_bytes(), 0, DeviceRoute::root())
            .expect("the request fits a packet");
        if let Some(device) = self.device.as_mut() {
            device.rate_change_state = state;
        }
        log::trace!(target: &self.log_target, "Asking the device for {target} bps: {step:?}");
        self.call(&request, Asker::Rate(step));
    }

    /// Moves the rate negotiation on by `outcome`, that of the request of
    /// `step`. A request that failed ends it, and the device keeps its default
    /// rate until its port opens again.
    fn rate_answered(&mut self, step: RateStep, outcome: RawCallResult) {
        let Some(device) = self.device.as_mut() else {
            return;
        };
        let Some(target) = device.port.rate_info().map(|rates| rates.target_bps) else {
            return;
        };
        let value = match outcome {
            Ok(value) => value,
            Err(error) => {
                log::trace!(target: &self.log_target, "The rate change failed: {error}");
                device.rate_change_state = RateChange::GaveUp;
                return;
            }
        };
        match (step, &device.rate_change_state) {
            (RateStep::Query, RateChange::WaitingDeviceRate) => {
                let offered = <[u8; 4]>::try_from(value).map(u32::from_le_bytes);
                log::trace!(target: &self.log_target, "The device offers {offered:?} bps for {target}");
                device.rate_change_state = match offered {
                    Ok(offered) if close_to(offered, target) => RateChange::SetDeviceRate,
                    Ok(_) | Err(_) => RateChange::GaveUp,
                };
            }
            (RateStep::Set, RateChange::WaitingNewRate) => {
                log::trace!(target: &self.log_target, "Setting the port to {target} bps");
                device.set_rate(target, RateChange::SettingPort);
            }
            (step, state) => {
                log::debug!("Unexpected reply to the rate step {step:?} in state {state:?}");
            }
        }
    }

    /// Moves the rate negotiation on by how the change of the port's own
    /// rate ended. A port that cannot go back to its default rate is lost, and
    /// opens again at that rate.
    fn rate_set(&mut self, set: io::Result<()>) {
        let Some(device) = self.device.as_mut() else {
            return;
        };
        let resetting = matches!(device.rate_change_state, RateChange::ResettingPort);
        device.rate_change_state = match (&set, resetting) {
            (Ok(()), false) => RateChange::RateChanged,
            (Ok(()), true) | (Err(_), false) => RateChange::GaveUp,
            (Err(_), true) => return self.lose_device(),
        };
        log::trace!(target: &self.log_target, "The port's rate changed: {set:?}");
    }

    /// Takes the step of the rate negotiation that is due, if one is.
    fn autonegotiation(&mut self) {
        let Some(device) = self.device.as_mut() else {
            return;
        };
        match device.rate_change_state {
            RateChange::QueryDeviceRate => {
                let target = device.rates().target_bps;
                self.ask_rate(RateStep::Query, target, RateChange::WaitingDeviceRate);
            }
            // The device answers what it was sent at the old rate first.
            RateChange::SetDeviceRate if self.calls.is_empty() => {
                let target = device.rates().target_bps;
                self.ask_rate(RateStep::Set, target, RateChange::WaitingNewRate);
            }
            RateChange::RateChanged
                if (device.rate_trial_deadline())
                    .is_some_and(|deadline| Instant::now() >= deadline) =>
            {
                let default_bps = device.rates().default_bps;
                log::trace!(
                    target: &self.log_target,
                    "Nothing arrived at the new rate, so the port goes back to {default_bps} bps"
                );
                device.set_rate(default_bps, RateChange::ResettingPort);
            }
            _ => {}
        }
    }

    /// Returns the earliest deadline the worker keeps. It is the first RPC
    /// timeout, the reconnect deadline, when the device counts as lost, when
    /// the trial of a new rate ends, or when the next attempt to reopen it is
    /// due.
    fn next_deadline(&self) -> Option<Instant> {
        let reopen = self.device.is_none() && self.attempt.is_none();
        [
            self.calls.next_deadline(),
            self.reconnect_deadline,
            self.device.as_ref().and_then(Device::liveness_deadline),
            self.device.as_ref().and_then(Device::rate_trial_deadline),
            reopen.then_some(self.next_attempt),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Runs the worker until it stops, and shuts it down. Its first turn
    /// starts to open the device.
    async fn run(mut self) {
        while self.turn().await.is_continue() {}
        self.shutdown().await;
    }

    /// Runs one turn of the worker. Handles what the device has sent, acts
    /// on each deadline that has come, and takes the step of the rate
    /// negotiation that is due. Then waits for the next deadline or a
    /// channel, and handles it. Returns [`ControlFlow::Break`] once the
    /// worker stops.
    async fn turn(&mut self) -> ControlFlow<()> {
        // What arrived before a deadline counts before the deadline is
        // checked.
        self.receive_device().await;
        let now = Instant::now();
        self.fail_late(now);
        if self.device.is_none() {
            self.fail_all();
            if self.attempt.is_none() && now >= self.next_attempt {
                self.attempt = Some(self.open_device());
            }
        }
        // Giving up is the only way a lost device ends the worker. Only the
        // device answering clears the deadline, so a port that opens again
        // but never answers is given up too.
        if self
            .reconnect_deadline
            .is_some_and(|deadline| now >= deadline)
        {
            log::error!(
                target: &self.status_target,
                "Stopping reconnection attempts due to timeout"
            );
            self.tell(packet::LinkStatus::FailedToReconnect);
            return ControlFlow::Break(());
        }
        let liveness = self.device.as_ref().and_then(Device::liveness_deadline);
        if liveness.is_some_and(|deadline| now >= deadline) {
            self.lose_device();
            return ControlFlow::Continue(());
        }
        let restarted = self
            .device
            .as_mut()
            .is_some_and(|device| std::mem::take(&mut device.restarted));
        if restarted {
            log::trace!(target: &self.log_target, "The root device restarted");
            self.fail_all();
        }
        // A step falls due when what the device sent was just handled, or
        // when the trial of a new rate runs out, which `next_deadline` wakes
        // for. A step that is not due does nothing.
        self.autonegotiation();
        self.engine.discover();
        let wake = self.next_deadline();

        // The packets of the ports and the engine wait in their queues until
        // the device first opens, and while its rate changes. Without a device
        // after that, their requests fail. The watches ask the device nothing.
        let device = self.device.as_ref();
        let forwarding = device.map_or(self.opened, Device::safe_to_forward);
        let connected = self.device.is_some();
        tokio::select! {
            command = self.command_queue.recv() => match command {
                Some(open) => self.adopt(open),
                None => {
                    log::trace!(target: &self.log_target, "The link closed");
                    return ControlFlow::Break(());
                }
            },
            Some((port, pkt)) = self.inputs.next(), if forwarding && !self.inputs.is_empty() => {
                self.port_packet(port, pkt);
            }
            Some((port, watch)) = self.watches.next(), if !self.watches.is_empty() => match watch {
                Some((id, follow)) => self.engine.watch(port, id, follow),
                None => {
                    self.engine.close(port);
                    log::trace!(target: &self.log_target, "Port {port} terminated");
                }
            },
            asked = self.engine.work(forwarding) => {
                if let Some(engine::Request { packet, asker }) = asked {
                    self.call(&packet, Asker::Engine(asker));
                }
            }
            next = async { self.device.as_mut().expect("a device is present").next().await }, if connected => {
                match next {
                    FromPort::Received(received) => {
                        self.device_received(received);
                        crate::chan::work().await;
                    }
                    FromPort::RateSet(set) => self.rate_set(set),
                }
            }
            opened = finish(&mut self.attempt) => match opened {
                Ok(device) => (self.device, self.opened) = (Some(device), true),
                Err(error) => {
                    log::debug!(target: &self.log_target, "Failed to open the device: {error}");
                    if !self.opened {
                        let failed = Readiness::Failed("failed to connect".to_string());
                        self.readiness.send_replace(failed);
                        return ControlFlow::Break(());
                    }
                    self.next_attempt = Instant::now() + RECONNECT_INTERVAL;
                }
            },
            () = sleep_until_some(wake) => {}
        }
        ControlFlow::Continue(())
    }

    /// Refuses new ports and fails every request still waiting. Waits for an
    /// attempt in flight to open the device, or drops it if the opener
    /// allows. Closes the device's port and waits until it has let go of the
    /// device, for at most [`transport::CLOSE_TIMEOUT`]. Then drops the ports.
    async fn shutdown(&mut self) {
        self.command_queue.close();
        self.fail_all();
        // An open on a blocking thread cannot be stopped, and the device it
        // opens must be closed before the next worker opens it.
        if let Some(attempt) = self.attempt.take() {
            if !self.open.droppable {
                self.device = attempt.await.ok();
            }
        }
        if let Some(mut device) = self.device.take() {
            // A change of the rate under way holds the port open.
            device.setting_rate = None;
            if !device.port.close(transport::CLOSE_TIMEOUT).await {
                log::warn!(
                    target: &self.log_target,
                    "The transport did not let go of the device within {:?}",
                    transport::CLOSE_TIMEOUT
                );
            }
        }
        self.inputs.clear();
        self.watches.clear();
    }
}

/// Has the engine take each port the worker never adopted, so that as it
/// drops it lets the client of every port go.
impl Drop for Worker {
    fn drop(&mut self) {
        self.command_queue.close();
        while let Ok(open) = self.command_queue.try_recv() {
            self.adopt(open);
        }
    }
}

/// Returns `true` if `offered` is within 1.5 percent of `target`, both in bps.
fn close_to(offered: u32, target: u32) -> bool {
    let (offered, target) = (f64::from(offered), f64::from(target));
    offered != 0.0 && ((target - offered) / offered).abs() <= 0.015
}

/// Logs a packet from the device if `dump` asks for its kind. Logs a device's
/// log packet under `device::<route>` at the device's level. Either names the
/// device's route as `shown` does.
fn log_device_packet(pkt: &Packet, dump: DumpFlags, shown: impl Fn() -> String) {
    let payload = pkt.payload();
    let dump = match payload {
        packet::Payload::Heartbeat(_) => dump.heartbeats,
        packet::Payload::Metadata(..) => dump.meta,
        packet::Payload::Samples(_) => dump.data,
        _ => dump.traffic,
    };
    if dump {
        log::info!("Packet from {} -- {:?}", shown(), payload);
    }
    if let packet::Payload::Log(message) = payload {
        // Map the device-reported level onto the log crate's level
        // so the logger filter and prefix reflect it.
        let level = match message.level {
            LogLevel::CRITICAL | LogLevel::ERROR => log::Level::Error,
            LogLevel::WARNING => log::Level::Warn,
            LogLevel::DEBUG => log::Level::Debug,
            _ => log::Level::Info,
        };
        let text = String::from_utf8_lossy(message.message);
        log::log!(target: &format!("device::{}", shown()), level, "{text}");
    }
}

fn key_from(identity: &str) -> String {
    identity
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

/// Returns the key the proxy files a device's link under. A network URL is
/// its own key. A serial port is keyed by its USB serial number if it
/// reports one, else by its path. The baud rate is ignored.
pub(super) fn device_key(url: &str) -> String {
    let Some((path, _)) = transport::serial_locator(url) else {
        return key_from(url);
    };
    let path = match path.strip_prefix("/dev/tty.") {
        Some(rest) if cfg!(target_os = "macos") => format!("/dev/cu.{rest}"),
        _ => path.to_string(),
    };
    key_from(&usb_identity(&path).unwrap_or_else(|| {
        let canonical = fs::canonicalize(&path).unwrap_or_else(|_| path.into());
        format!("path:{}", canonical.display())
    }))
}

/// Returns the key of a serial `url`, or `None` for a network transport.
fn identity(url: &str) -> Option<String> {
    transport::serial_locator(url).map(|_| device_key(url))
}

/// Returns the URL of the device with `identity` if a replug moved it off
/// `url`.
fn relocate(url: &str, identity: Option<&str>) -> Option<String> {
    let (key, (_, baud)) = (identity?, transport::serial_locator(url)?);
    transport::enumerate_serial(true)
        .into_iter()
        .map(|device| device.url)
        .filter(|candidate| {
            !(cfg!(target_os = "macos") && candidate.starts_with("serial:///dev/tty."))
        })
        .find(|candidate| device_key(candidate) == key)
        .map(|candidate| format!("{candidate}{baud}"))
        .filter(|moved| moved != url)
}

/// Returns `usb:<vid>:<pid>:<serial>` for the port at `path`. Returns `None`
/// if the port reports no serial number or several ports share it.
#[cfg(feature = "serial")]
fn usb_identity(path: &str) -> Option<String> {
    let ports = serialport::available_ports().ok()?;
    let usb = |port: &serialport::SerialPortInfo| match &port.port_type {
        serialport::SerialPortType::UsbPort(info) => info
            .serial_number
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|s| format!("usb:{:04x}:{:04x}:{s}", info.vid, info.pid)),
        _ => None,
    };
    let identity = usb(ports.iter().find(|p| p.port_name == path)?)?;
    let sharing = ports
        .iter()
        .filter(|p| !(cfg!(target_os = "macos") && p.port_name.starts_with("/dev/tty.")))
        .filter(|p| usb(p).as_ref() == Some(&identity))
        .count();
    (sharing == 1).then_some(identity)
}

#[cfg(not(feature = "serial"))]
fn usb_identity(_path: &str) -> Option<String> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chan::{JoinHandle, Notify};
    use crate::proxy::engine::Place;
    use crate::proxy::outbox::Outbox;
    use crate::rt;
    use crate::session::Watch;
    use crate::tio::tests::{assert_took, PAUSED_WAIT, UNREACHABLE, WAIT};
    use crate::tio::transport::tests::fake::{self, FakeEnd};
    use crate::tio::transport::{RateInfo, TransportKind};
    use std::collections::VecDeque;
    use std::future::{self, Future};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::timeout;

    /// An opener that never opens anything.
    fn never() -> Opener {
        Opener::new(|_| future::pending::<io::Result<Reached>>())
    }

    fn idle_worker() -> Worker {
        let (_commands, command_queue) = mpsc::channel(1);
        let (readiness, _) = watch::channel(Readiness::Pending);
        let dump = DumpFlags::default();
        Worker::new(
            String::new(),
            None,
            command_queue,
            dump,
            readiness,
            never(),
            Engine::new("a test link", &Supervisor::new()),
        )
    }

    /// A device's routes are logged where the proxy's default layout mounts
    /// them, and by the device's URL where it does not.
    #[test]
    fn a_device_is_logged_where_the_default_layout_mounts_it() {
        let route = |path: &str| path.parse::<DeviceRoute>().unwrap();
        let mount = |url: &str, source: &str, prefix: &str| crate::session::Mount {
            url: url.into(),
            source: route(source),
            prefix: route(prefix),
        };
        let layout = Layout {
            mounts: vec![
                mount("udp://a", "/", "/2"),
                mount("udp://a", "/1", "/5"),
                mount("udp://b", "/", "/"),
            ],
        };
        let (_default, watched) = watch::channel(Some(layout));
        let mut worker = idle_worker();
        worker.url = "udp://a".into();
        worker.default = Some(watched);

        assert_eq!(worker.shown(route("/")), "/2");
        assert_eq!(worker.shown(route("/0/3")), "/2/0/3");
        assert_eq!(
            worker.shown(route("/1/0")),
            "/5/0",
            "the deepest mount names it"
        );

        let mut alone = idle_worker();
        alone.url = "udp://c".into();
        assert_eq!(alone.shown(route("/1")), "udp://c /1");
    }

    /// A client's mount of the subtree at `source`, seen at the root, and
    /// its outbox.
    fn mount(source: &str) -> (Mount, Arc<Outbox>) {
        let outbox = Arc::default();
        let (source, prefix) = (source.parse().unwrap(), DeviceRoute::root());
        (Mount::new(Place { source, prefix }, &outbox), outbox)
    }

    /// What `outbox` holds.
    fn answers(outbox: &Outbox) -> Vec<Packet> {
        outbox.take().packets.into()
    }

    /// Puts a request of `port`, which it sent as `id`, in flight to `route`.
    /// Returns the id it went out with.
    fn ask(worker: &mut Worker, port: u64, id: u16, route: DeviceRoute, deadline: Instant) -> u16 {
        let name = None;
        let asker = Asker::Port { port, id, name };
        let kept = worker.calls.keep(Call { route, asker }, deadline);
        kept.unwrap_or_else(|_| panic!("every id is taken"))
    }

    #[test]
    fn keys_ignore_baud_and_stay_filesystem_safe() {
        assert_eq!(device_key("tcp://192.0.2.1:7855"), "tcp---192.0.2.1-7855");
        assert_eq!(
            device_key("serial:///dev/twinleaf-test"),
            device_key("serial:///dev/twinleaf-test:115200:115200")
        );
        assert_eq!(
            device_key("serial:///dev/twinleaf-none:9600"),
            key_from("path:/dev/twinleaf-none")
        );
        assert!(key_from("mount:usb/1=/1+tcp://h:1=/2")
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-'));
    }

    /// Waits for a worker's `task` to end, and checks that it did not panic.
    fn join(task: JoinHandle<Option<()>>) {
        let (ended, outcome) = crate::chan::bounded(1);
        crate::chan::spawn_on(rt::handle(), async move {
            let _ = ended.send(task.await);
        });
        let outcome = outcome
            .recv_timeout(WAIT)
            .expect("the worker never stopped");
        assert!(matches!(outcome, Ok(Some(()))), "the worker panicked");
    }

    /// A control packet talks to the proxy, so neither control type a port
    /// sends reaches the device. A packet of type 64 is no control packet, so
    /// it still does.
    #[test]
    fn a_ports_control_packets_never_reach_the_device() {
        use std::io::Read;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("tcp://{}", listener.local_addr().unwrap());
        let tasks = Supervisor::new();
        let open = opener(&tasks, &url);
        let (layout, default) = watch::channel(None);
        let engine = Engine::new(&url, &tasks);
        let started = new(&url, None, DumpFlags::default(), default, open, engine);
        assert!(!layout.is_closed(), "the worker reads the default layout");
        let commands = started.commands;
        let (mount, _) = mount("/");
        let (port, from_client) = mpsc::channel(4);
        let (_follows, watches) = mpsc::channel(1);
        let open = OpenPort {
            mount,
            from_client,
            watches,
        };
        commands.try_send(open).unwrap();
        let worker = tasks.spawn("a test worker", started.run);
        let (mut device, _) = listener.accept().unwrap();

        let user = Packet::legacy_status(packet::LinkStatus::SensorReconnected);
        for pkt in [
            Packet::proxy_request("proxy.open", b"auto", 1).unwrap(),
            Packet::proxy_reply(1, b"").unwrap(),
            Packet::link(packet::LinkStatus::SensorReconnected),
            user.clone(),
        ] {
            port.try_send(pkt).unwrap();
        }

        // The link's own hello comes first, as it asks whether a proxy is at
        // the other end. The port's packets are forwarded in order after it,
        // so a control packet of the port that got through would arrive
        // ahead of the USER packet.
        device
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut header = [0; 4];
        device.read_exact(&mut header).unwrap();
        assert_eq!(header[0], 66, "the link did not say hello first");
        let mut hello = vec![0; usize::from(u16::from_le_bytes([header[2], header[3]]))];
        device.read_exact(&mut hello).unwrap();
        let mut first = vec![0; user.as_bytes().len()];
        device.read_exact(&mut first).unwrap();
        assert_eq!(
            first,
            user.as_bytes(),
            "a control packet reached the device"
        );
        device
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        assert!(
            device.read(&mut [0; 1]).is_err(),
            "the device was sent more"
        );
        drop(commands);
        join(worker);
    }

    /// A status names a subtree, so a mount must receive it in its own
    /// coordinates, never in the proxy's, and never for a disjoint mount. The
    /// link packet and the legacy status are clamped alike.
    #[test]
    fn a_status_is_clamped_into_the_ports_subtree_or_skipped() {
        let forms: [fn(packet::LinkStatus) -> Packet; 2] = [Packet::link, Packet::legacy_status];
        for form in forms {
            let status = |route: &str| {
                form(packet::LinkStatus::SensorDisconnected).with_route(route.parse().unwrap())
            };
            let ptype = status("/").ptype();
            let delivered_routes = |outbox: &Outbox| -> Vec<DeviceRoute> {
                answers(outbox)
                    .iter()
                    .map(|pkt| {
                        assert_eq!(pkt.ptype(), ptype, "the status keeps its form");
                        pkt.route()
                    })
                    .collect()
            };

            let (mount, outbox) = mount("/1");
            let mut engine = Engine::new("a test link", &Supervisor::new());
            engine.open(1, mount);
            for route in ["/", "/1/3", "/2"] {
                engine.hear(&status(route));
            }
            assert_eq!(
                delivered_routes(&outbox),
                [DeviceRoute::root(), "/3".parse().unwrap()],
                "{ptype:?}: clamped into port coordinates, the disjoint mount skipped"
            );
        }
    }

    /// A reply goes to the port that asked, under the id it asked with, in
    /// whatever order the device replies. One from a route the request did
    /// not go to answers nobody, and the request stays in flight.
    #[test]
    fn each_reply_goes_to_the_port_that_asked_the_route_it_comes_from() {
        let mut worker = idle_worker();
        let deadline = Instant::now() + Duration::from_secs(3);
        let asked = [(1, 100, "/1"), (2, 100, "/2")].map(|(port, id, route)| {
            let (mount, outbox) = mount("/");
            worker.engine.open(port, mount);
            let route = route.parse().unwrap();
            (
                ask(&mut worker, port, id, route, deadline),
                id,
                route,
                outbox,
            )
        });

        let reply = |id: u16, route: DeviceRoute| {
            Packet::rpc_reply(id, route.to_string().as_bytes(), route).unwrap()
        };
        let stray = reply(asked[0].0, asked[1].2);
        worker.dispatch_device_packet(stray);
        for (sent, _, route, _) in asked.iter().rev() {
            worker.dispatch_device_packet(reply(*sent, *route));
        }

        for (_, id, route, outbox) in asked {
            let heard: Vec<_> = answers(&outbox)
                .iter()
                .map(|p| p.as_bytes().to_vec())
                .collect();
            assert_eq!(heard, [reply(id, route).as_bytes()]);
        }
        assert!(worker.calls.is_empty());
    }

    /// Whatever ends the wait, each port with a request waiting hears once
    /// that it failed, with the RPC error `Timeout` under the id it asked
    /// with, at the request's route.
    #[tokio::test(start_paused = true)]
    async fn each_request_left_unanswered_fails_once_as_it_was_sent() {
        for end in ["a timeout", "a disconnect", "a shutdown"] {
            let mut worker = idle_worker();
            let route: DeviceRoute = "/3".parse().unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            let asked = [(1, 100), (2, 200)].map(|(port, id)| {
                let (mount, outbox) = mount("/");
                worker.engine.open(port, mount);
                ask(&mut worker, port, id, route, deadline);
                (outbox, id)
            });

            match end {
                "a timeout" => {
                    crate::chan::sleep_until(deadline).await;
                    worker.fail_late(Instant::now());
                }
                "a disconnect" => worker.fail_all(),
                _ => worker.shutdown().await,
            }

            for (outbox, id) in asked {
                let failed = answers(&outbox);
                assert_eq!(failed.len(), 1, "{end}");
                assert_eq!(rpc_error(&failed[0]), (id, RpcError::Timeout), "{end}");
                assert_eq!(failed[0].route(), route, "{end}");
            }
            assert!(worker.calls.is_empty());
        }
    }

    /// A restart of the root device fails the calls waiting on it at once,
    /// on a link whose rate is fixed too.
    #[tokio::test(start_paused = true)]
    async fn a_restart_fails_the_calls_in_flight_on_a_link_with_a_fixed_rate() {
        let (open, mut ends) = fakes(TransportKind::Tcp);
        let (_commands, command_queue) = mpsc::channel(1);
        let mut worker = idle_worker();
        worker.open = open;
        worker.command_queue = command_queue;
        worker.device = Some(worker.open_device().await.unwrap());
        let mut device = opened(&mut ends).await;
        let (port, outbox) = mount("/");
        let mut client = Client::of(outbox);
        worker.engine.open(1, port);
        let deadline = Instant::now() + MAX_RPC_TIMEOUT;
        ask(&mut worker, 1, 100, DeviceRoute::root(), deadline);
        let began = Instant::now();
        let session = |n| Packet::heartbeat_session(n, DeviceRoute::root());
        device.send(&session(1)).await;
        device.send(&session(2)).await;
        let turns = async { while worker.turn().await.is_continue() {} };
        let failed = tokio::select! { pkt = client.next() => pkt, _ = turns => panic!() };
        assert_eq!(rpc_error(&failed), (100, RpcError::Timeout));
        assert_eq!(began.elapsed(), Duration::ZERO, "the call waited");
    }

    /// Returns an opener whose attempt number `n`, counted from 0, runs
    /// `attempt(n, results)`.
    fn scripted<F, R>(
        attempt: impl Fn(usize, crate::chan::Sender<ReceiveResult>) -> F + Send + Sync + 'static,
    ) -> Opener
    where
        F: Future<Output = io::Result<R>> + Send + 'static,
        R: Into<Reached>,
    {
        let attempts = AtomicUsize::new(0);
        Opener::new(move |results| {
            let number = attempts.fetch_add(1, Ordering::Relaxed);
            attempt(number, results)
        })
    }

    /// Opens a fake port of `kind` that delivers to `results`, and hands its
    /// end to the test through `ends`.
    fn fake(
        kind: TransportKind,
        results: crate::chan::Sender<ReceiveResult>,
        ends: &mpsc::UnboundedSender<FakeEnd>,
    ) -> io::Result<HardwarePort> {
        let (port, end) = fake::port(kind, None, results);
        let _ = ends.send(end);
        Ok(port)
    }

    /// Returns an opener of fake ports of `kind`, and the receiver of their
    /// ends.
    fn fakes(kind: TransportKind) -> (Opener, mpsc::UnboundedReceiver<FakeEnd>) {
        let (ends, opened) = mpsc::unbounded_channel();
        let open = scripted(move |_, results| future::ready(fake(kind, results, &ends)));
        (open, opened)
    }

    /// Waits for the opener to open the next fake port, and returns its end.
    async fn opened(ends: &mut mpsc::UnboundedReceiver<FakeEnd>) -> FakeEnd {
        let opened = timeout(WAIT, ends.recv()).await;
        let opened = opened.expect("the worker opened nothing");
        opened.expect("the worker stopped")
    }

    /// What one client of a worker hears.
    struct Client {
        outbox: Arc<Outbox>,
        taken: VecDeque<Packet>,
        /// Whether the link has let the client go.
        let_go: bool,
    }

    impl Client {
        fn of(outbox: Arc<Outbox>) -> Client {
            let (taken, let_go) = (VecDeque::new(), false);
            Client {
                outbox,
                taken,
                let_go,
            }
        }

        /// Takes what the outbox holds.
        fn take(&mut self) {
            let taken = self.outbox.take();
            self.taken.extend(taken.packets);
            self.let_go |= taken.end.is_some();
        }

        /// Waits for the next packet for the client. Lets the other tasks run
        /// before it lets time pass, a millisecond at a time.
        async fn next(&mut self) -> Packet {
            let deadline = Instant::now() + WAIT;
            for polls in 0.. {
                self.take();
                if let Some(pkt) = self.taken.pop_front() {
                    return pkt;
                }
                assert!(Instant::now() < deadline, "nothing was delivered");
                if polls < 10 {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            unreachable!()
        }

        /// Waits for the next `count` packets for the client, and returns
        /// each one's link status or packet type.
        async fn delivered(&mut self, count: usize) -> Vec<String> {
            let mut seen = Vec::new();
            for _ in 0..count {
                let pkt = self.next().await;
                seen.push(match pkt.link_status() {
                    Some(status) => format!("{status:?}"),
                    None => format!("{:?}", pkt.ptype()),
                });
            }
            seen
        }

        /// Returns `true` once the link has let the client go. The client has
        /// heard everything by then.
        fn let_go(&mut self) -> bool {
            self.take();
            assert!(self.taken.is_empty(), "more was delivered");
            self.let_go
        }
    }

    /// Where a client of a worker sends its packets, and its watches.
    struct Input {
        packets: mpsc::Sender<Packet>,
        /// Its port closes once this drops.
        _follows: mpsc::Sender<(u16, Follow)>,
    }

    impl Input {
        fn send(&self, packet: Packet) {
            let sent = self.packets.try_send(packet);
            sent.expect("the worker takes packets");
        }
    }

    /// A worker running as a task on the test's runtime, with a client that
    /// hears all of its link and asks nothing.
    struct Running {
        commands: mpsc::Sender<OpenPort>,
        readiness: watch::Receiver<Readiness>,
        client: Client,
        task: JoinHandle<Option<()>>,
    }

    impl Running {
        /// Runs a worker that opens its device with `open`, and gives up a
        /// lost device after `reconnect_timeout`.
        fn start(open: Opener, reconnect_timeout: Option<Duration>) -> Running {
            let (_, default) = watch::channel(None);
            let (dump, tasks) = (DumpFlags::default(), Supervisor::current());
            let (mount, outbox) = mount("/");
            let mut engine = Engine::new("fake", &tasks);
            engine.open(u64::MAX, mount);
            let started = new("fake", reconnect_timeout, dump, default, open, engine);
            Running {
                commands: started.commands,
                readiness: started.readiness,
                client: Client::of(outbox),
                task: tasks.spawn("a test worker", started.run),
            }
        }

        /// Gives the worker the port of a client of the subtree at `source`.
        /// Returns where the client sends, and what it is answered.
        fn port(&self, source: &str) -> (Input, Client) {
            let (mount, outbox) = mount(source);
            let ((packets, from_client), (_follows, watches)) =
                (mpsc::channel(4), mpsc::channel(4));
            let adopted = (self.commands).try_send(OpenPort {
                mount,
                from_client,
                watches,
            });
            adopted.expect("the worker takes ports");
            (Input { packets, _follows }, Client::of(outbox))
        }

        /// Waits until the worker's readiness is no longer `from`, and
        /// returns it.
        async fn settled(&mut self, from: Readiness) -> Readiness {
            let changed = self.readiness.wait_for(|readiness| *readiness != from);
            let settled = timeout(WAIT, changed).await;
            let settled = settled.unwrap_or_else(|_| panic!("the worker stayed {from:?}"));
            settled.expect("the worker kept its readiness").clone()
        }

        /// Closes the link, and waits for the worker to stop.
        async fn stop(self) {
            drop(self.commands);
            ended(self.task).await;
        }
    }

    /// Waits for a worker's `task` to end, and checks that it did not panic.
    async fn ended(task: JoinHandle<Option<()>>) {
        let ended = timeout(WAIT, task).await.expect("the worker never stopped");
        assert!(matches!(ended, Ok(Some(()))), "the worker panicked");
    }

    /// Returns the id and error of `pkt`, an RPC error.
    fn rpc_error(pkt: &Packet) -> (u16, RpcError) {
        let packet::Payload::RpcError(error) = pkt.payload() else {
            panic!("expected an RPC error, got {:?}", pkt.payload());
        };
        (error.req_id.value(), RpcError::from(error.code))
    }

    fn heartbeat() -> Packet {
        Packet::heartbeat(DeviceRoute::root())
    }

    /// The type of [`heartbeat`], as [`Client::delivered`] gives it.
    fn beat() -> String {
        format!("{:?}", heartbeat().ptype())
    }

    /// A closed input drains its queued packets and releases its port.
    /// Other inputs keep forwarding both ways, and a mount hears the answer
    /// to its request in its own coordinates.
    #[tokio::test(start_paused = true)]
    async fn a_closed_input_drains_without_disrupting_other_scoped_ports() {
        let (open, mut ends) = fakes(TransportKind::Tcp);
        let mut worker = Running::start(open, None);
        let mut device = opened(&mut ends).await;
        device.send(&heartbeat()).await;
        assert_eq!(worker.settled(Readiness::Pending).await, Readiness::Ready);

        let (first_input, first) = worker.port("/1");
        let (second_input, mut second) = worker.port("/2");
        let at = |route: &str| heartbeat().with_route(route.parse().unwrap());
        first_input.send(at("/1"));
        first_input.send(at("/1/3"));
        drop(first_input);
        second_input.send(at("/2/4"));

        let mut routes = Vec::new();
        for _ in 0..3 {
            let sent = timeout(WAIT, device.recv()).await.unwrap().unwrap();
            routes.push(sent.route().to_string());
        }
        routes.sort();
        assert_eq!(routes, ["/1", "/1/3", "/2/4"]);
        while Arc::strong_count(&first.outbox) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        let request = Packet::rpc_request("dev.name", &[], 9, "/2/5".parse().unwrap());
        second_input.send(request.unwrap());
        let sent = timeout(WAIT, device.recv()).await.unwrap().unwrap();
        assert_eq!(sent.route(), "/2/5".parse().unwrap());
        let packet::Payload::RpcRequest(request) = sent.payload() else {
            panic!("expected the request, got {:?}", sent.payload());
        };
        let reply = Packet::rpc_reply(request.id.value(), b"d", sent.route()).unwrap();
        device.send(&reply).await;
        let answer = second.next().await;
        assert_eq!(answer.route(), "/5".parse().unwrap());
        let packet::Payload::RpcReply(reply) = answer.payload() else {
            panic!("expected the reply, got {:?}", answer.payload());
        };
        assert_eq!(reply.req_id.value(), 9);
        worker.stop().await;
    }

    /// A device may take as long as the call's own timeout allows, so a reply that comes
    /// seconds after a port's request reaches the port under the id it asked with.
    #[tokio::test(start_paused = true)]
    async fn a_slow_reply_reaches_the_port_that_asked() {
        let (open, mut ends) = fakes(TransportKind::Tcp);
        let mut worker = Running::start(open, None);
        let mut device = opened(&mut ends).await;
        device.send(&heartbeat()).await;
        assert_eq!(worker.settled(Readiness::Pending).await, Readiness::Ready);
        let (input, mut client) = worker.port("/");
        input.send(Packet::rpc_request("dev.name", &[], 9, DeviceRoute::root()).unwrap());
        let sent = timeout(WAIT, device.recv()).await.unwrap().unwrap();
        let packet::Payload::RpcRequest(request) = sent.payload() else {
            panic!("expected the request, got {:?}", sent.payload());
        };
        tokio::time::sleep(Duration::from_millis(2500)).await;
        device
            .send(&Packet::rpc_reply(request.id.value(), b"d", sent.route()).unwrap())
            .await;
        let answer = client.next().await;
        let packet::Payload::RpcReply(reply) = answer.payload() else {
            panic!("expected the reply, got {:?}", answer.payload());
        };
        assert_eq!(reply.req_id.value(), 9);
        worker.stop().await;
    }

    /// An attempt that is refused, or whose port closes before its device
    /// answers on it, is a failed attempt, and the next one waits the
    /// reconnect interval. A device lost for good ends the worker once the
    /// reconnect timeout passes, however readily its port opens. The worker's
    /// port hears only that reconnecting failed before it closes, and the
    /// link's readiness stays as it was.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_never_comes_back_ends_the_worker_with_failed_to_reconnect() {
        for refused in [true, false] {
            let (ends, mut opened_ends) = mpsc::unbounded_channel();
            let open = scripted(move |attempt, results| {
                future::ready(match attempt {
                    1.. if refused => Err(io::ErrorKind::ConnectionRefused.into()),
                    _ => fake(TransportKind::Tcp, results, &ends),
                })
            });
            let reconnect_timeout = Duration::from_millis(200);
            let mut worker = Running::start(open, Some(reconnect_timeout));
            let mut first = opened(&mut opened_ends).await;
            first.send(&heartbeat()).await;
            assert_eq!(worker.settled(Readiness::Pending).await, Readiness::Ready);

            first.fail(io::ErrorKind::ConnectionReset);
            let lost = Instant::now();

            // Each port that opens closes at once. The ends stop once the
            // worker has stopped.
            let mut reopened = 0;
            while let Some(end) = timeout(WAIT, opened_ends.recv()).await.unwrap() {
                reopened += 1;
                drop(end);
            }
            assert_eq!(reopened, usize::from(!refused), "the attempts");
            ended(worker.task).await;
            assert_took(lost.elapsed(), reconnect_timeout, "giving up");
            assert_eq!(*worker.readiness.borrow(), Readiness::Ready);
            assert_eq!(
                worker.client.delivered(3).await[1..],
                ["SensorDisconnected", "FailedToReconnect"]
            );
            assert!(worker.client.let_go());
        }
    }

    /// A device lost to an I/O error is opened again. The port the worker
    /// had hears the device drop out, come back, and send again. The answer
    /// clears the reconnect timeout, so the worker keeps the device once the
    /// timeout has passed.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_answers_again_outlasts_the_reconnect_timeout() {
        let (open, mut ends) = fakes(TransportKind::Tcp);
        let reconnect_timeout = Duration::from_millis(200);
        let mut worker = Running::start(open, Some(reconnect_timeout));
        let mut first = opened(&mut ends).await;
        first.send(&heartbeat()).await;
        first.fail(io::ErrorKind::ConnectionReset);
        let mut second = opened(&mut ends).await;
        second.send(&heartbeat()).await;
        assert_eq!(
            worker.client.delivered(4).await[1..],
            ["SensorDisconnected", "SensorReconnected", &beat()]
        );

        // Well within how long a TCP device may stay silent.
        tokio::time::sleep(2 * reconnect_timeout).await;

        assert!(!worker.task.is_finished(), "the worker gave up");
        assert_eq!(*worker.readiness.borrow(), Readiness::Ready);
        worker.stop().await;
    }

    /// A device that has answered is lost once it stays silent for a second,
    /// or three over TCP. Its port is opened again at once.
    #[tokio::test(start_paused = true)]
    async fn a_silent_device_is_lost_after_a_second_or_three_over_tcp() {
        for (kind, silence) in [
            (TransportKind::Serial, LIVENESS_TIMEOUT),
            (TransportKind::Udp, LIVENESS_TIMEOUT),
            (TransportKind::Tcp, LIVENESS_TIMEOUT_TCP),
        ] {
            let (open, mut ends) = fakes(kind);
            let mut worker = Running::start(open, None);
            let mut first = opened(&mut ends).await;
            first.send(&heartbeat()).await;
            let answered = Instant::now();

            let _second = opened(&mut ends).await;

            assert_took(answered.elapsed(), silence, kind);
            assert_eq!(
                worker.client.delivered(2).await,
                [beat(), "SensorDisconnected".to_string()]
            );
            worker.stop().await;
        }
    }

    /// A port reopened after the device was lost, on which nothing ever
    /// arrives, is a failed attempt after its time, and the next attempt
    /// waits the reconnect interval. A device's time over TCP counts from the
    /// start of the attempt, the connect included. A proxy's counts from its
    /// answer to the open, as it may wait for its own device before that. A
    /// serial port has no such time, and is kept. The ports hear nothing of
    /// it.
    #[tokio::test(start_paused = true)]
    async fn a_reopened_port_that_stays_silent_is_given_up_after_its_time() {
        let soon = Duration::from_millis(1200);
        let slow = READY_TIMEOUT - Duration::from_secs(1);
        let quiet = LIVENESS_TIMEOUT_PROXY;
        let (tcp, serial) = (TransportKind::Tcp, TransportKind::Serial);
        for (kind, peer, connect, time) in [
            (tcp, PeerKind::Device, soon, Some(LIVENESS_TIMEOUT_TCP)),
            (tcp, PeerKind::Proxy, soon, Some(soon + quiet)),
            (tcp, PeerKind::Proxy, slow, Some(slow + quiet)),
            (serial, PeerKind::Device, soon, None),
        ] {
            let (ends, mut opened_ends) = mpsc::unbounded_channel();
            let (starts, mut started) = mpsc::unbounded_channel();
            let open = scripted(move |attempt, results| {
                let _ = starts.send(Instant::now());
                let port = fake(kind, results, &ends);
                async move {
                    if attempt > 0 {
                        tokio::time::sleep(connect).await;
                    }
                    port.map(|port| Reached { port, peer })
                }
            });
            let mut worker = Running::start(open, None);
            let mut first = opened(&mut opened_ends).await;
            first.send(&heartbeat()).await;
            assert_eq!(worker.settled(Readiness::Pending).await, Readiness::Ready);
            first.fail(io::ErrorKind::ConnectionReset);
            let silent = opened(&mut opened_ends).await;
            started.recv().await.expect("the first attempt");
            let second = started.recv().await.expect("the second attempt");

            let third = timeout(PAUSED_WAIT, started.recv()).await;

            assert_eq!(silent.released(), time.is_some(), "{kind:?}");
            assert_eq!(third.is_ok(), time.is_some(), "{kind:?}");
            if let (Ok(third), Some(time)) = (third, time) {
                let took = third.expect("the worker stopped") - second;
                assert_took(took, time + RECONNECT_INTERVAL, (kind, connect));
            }
            assert_eq!(
                worker.client.delivered(2).await,
                [beat(), "SensorDisconnected".to_string()]
            );
            assert!(!worker.client.let_go());
            assert!(!worker.task.is_finished(), "the worker stopped");
        }
    }

    /// While an attempt to reopen the device hangs, a port that joins is
    /// adopted at once, and hears first that the device is lost. A port's
    /// request fails at once, as does the request the device took before it was
    /// lost.
    #[tokio::test(start_paused = true)]
    async fn a_hung_reopen_delays_neither_a_new_port_nor_a_ports_rpc_errors() {
        let (ends, mut opened_ends) = mpsc::unbounded_channel();
        let open = scripted(move |attempt, results| {
            let opened = (attempt == 0).then(|| fake(TransportKind::Tcp, results, &ends));
            async move {
                match opened {
                    Some(opened) => opened,
                    None => future::pending().await,
                }
            }
        });
        let mut worker = Running::start(open, None);
        let mut device = opened(&mut opened_ends).await;
        device.send(&heartbeat()).await;
        let request = |id| Packet::rpc_request("dev.name", &[], id, DeviceRoute::root()).unwrap();
        let (first, mut asked) = worker.port("/");
        first.send(request(7));
        let taken = timeout(WAIT, device.recv()).await.unwrap().unwrap();
        assert!(matches!(taken.payload(), packet::Payload::RpcRequest(_)));

        device.fail(io::ErrorKind::ConnectionReset);
        let lost = Instant::now();

        assert_eq!(
            worker.client.delivered(2).await,
            [beat(), "SensorDisconnected".to_string()]
        );
        assert_eq!(rpc_error(&asked.next().await), (7, RpcError::Timeout));
        let (joined, mut refused) = worker.port("/");
        joined.send(request(8));
        assert_eq!(refused.delivered(1).await, ["SensorDisconnected"]);
        assert_eq!(rpc_error(&refused.next().await), (8, RpcError::Undefined));
        assert_eq!(
            lost.elapsed(),
            Duration::ZERO,
            "a port waited for the reopen"
        );
    }

    /// A worker that stops while an attempt to reopen the device is in
    /// flight waits for the attempt, however long it takes. It closes the
    /// port the attempt opened before it ends, and drops its ports last.
    #[tokio::test(start_paused = true)]
    async fn shutdown_waits_for_a_reopen_in_flight() {
        let gate = Arc::new(Notify::new());
        let (ends, mut opened_ends) = mpsc::unbounded_channel();
        let open = {
            let gate = gate.clone();
            scripted(move |attempt, results| {
                let (gate, ends) = (gate.clone(), ends.clone());
                async move {
                    if attempt > 0 {
                        gate.notified().await;
                    }
                    fake(TransportKind::Tcp, results, &ends)
                }
            })
        };
        let mut worker = Running::start(open, None);
        let mut first = opened(&mut opened_ends).await;
        first.send(&heartbeat()).await;
        first.fail(io::ErrorKind::ConnectionReset);
        assert_eq!(
            worker.client.delivered(2).await,
            [beat(), "SensorDisconnected".to_string()]
        );
        let Running {
            commands,
            mut client,
            task,
            ..
        } = worker;

        drop(commands);
        tokio::time::sleep(WAIT).await;

        assert!(!task.is_finished(), "the worker left an attempt in flight");
        assert!(!client.let_go());
        gate.notify_one();
        let reopened = opened(&mut opened_ends).await;
        ended(task).await;
        assert!(
            reopened.released(),
            "the reopened port still holds the device"
        );
        assert!(client.let_go());
    }

    /// Returns a droppable opener whose first open is a fake TCP port, handed
    /// to the test through `ends`, if `first_opens`. Every other open never
    /// ends, and the receiver it returns disconnects once the open is
    /// dropped.
    fn droppable_hang(
        first_opens: bool,
        ends: mpsc::UnboundedSender<FakeEnd>,
    ) -> (Opener, crate::chan::oneshot::Receiver<()>) {
        let (held, dropped) = crate::chan::oneshot::channel();
        let held = std::sync::Mutex::new(Some(held));
        let attempts = AtomicUsize::new(0);
        let open = Opener::droppable(move |results| -> Opening {
            if first_opens && attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                let port = fake(TransportKind::Tcp, results, &ends);
                return Box::pin(future::ready(port.map(Reached::from)));
            }
            let held = crate::chan::lock(&held).take();
            Box::pin(async move {
                let _held = held;
                future::pending().await
            })
        });
        (open, dropped)
    }

    /// A worker whose opener lets it drop an open in flight, as a TCP opener
    /// does, ends at once when its link closes during the first open or a
    /// reopen, and drops the open.
    #[tokio::test(start_paused = true)]
    async fn a_link_closed_during_a_droppable_open_ends_at_once() {
        use crate::chan::oneshot::error::TryRecvError;
        for (first_opens, readiness) in [(false, Readiness::Pending), (true, Readiness::Ready)] {
            let (ends, mut opened_ends) = mpsc::unbounded_channel();
            let (open, mut dropped) = droppable_hang(first_opens, ends);
            let worker = Running::start(open, None);
            if first_opens {
                let mut first = opened(&mut opened_ends).await;
                first.send(&heartbeat()).await;
                first.fail(io::ErrorKind::ConnectionReset);
            }
            tokio::time::sleep(WAIT).await;
            assert_eq!(dropped.try_recv(), Err(TryRecvError::Empty));

            drop(worker.commands);
            let closed = Instant::now();

            ended(worker.task).await;
            assert_eq!(closed.elapsed(), Duration::ZERO, "the worker waited");
            assert_eq!(*worker.readiness.borrow(), readiness);
            assert_eq!(dropped.try_recv(), Err(TryRecvError::Closed));
        }
    }

    /// Returns an opener of fake serial ports whose device may switch from
    /// 115200 to 230400 baud, and the receiver of their ends.
    fn two_rates() -> (Opener, mpsc::UnboundedReceiver<FakeEnd>) {
        let (ends, opened) = mpsc::unbounded_channel();
        let open = scripted(move |_, results| {
            let rates = RateInfo {
                default_bps: 115200,
                target_bps: 230400,
            };
            let (port, end) = fake::port(TransportKind::Serial, Some(rates), results);
            let _ = ends.send(end);
            future::ready(Ok(port))
        });
        (open, opened)
    }

    /// The rate negotiation gives up as soon as the device turns the target
    /// rate down, and then wakes the worker no more.
    #[tokio::test(start_paused = true)]
    async fn the_rate_negotiation_gives_up_at_once_and_wakes_no_more() {
        let (open, mut opened_ends) = two_rates();
        let (_commands, command_queue) = mpsc::channel(1);
        let mut worker = idle_worker();
        worker.open = open;
        worker.command_queue = command_queue;
        worker.device = Some(worker.open_device().await.unwrap());
        // The device starts a session, and offers its default rate when it
        // is asked for the target.
        let mut device = opened(&mut opened_ends).await;
        crate::chan::spawn(async move {
            device
                .send(&Packet::heartbeat_session(1, DeviceRoute::root()))
                .await;
            while let Some(pkt) = device.recv().await {
                let reply = match pkt.payload() {
                    packet::Payload::RpcRequest(request) => {
                        let rate = 115200u32.to_le_bytes();
                        Packet::rpc_reply(request.id.value(), &rate, pkt.route()).ok()
                    }
                    _ => None,
                };
                if let Some(reply) = reply {
                    device.send(&reply).await;
                }
            }
        });
        let began = Instant::now();
        let gave_up = |worker: &Worker| {
            let device = worker.device.as_ref().expect("the device stays");
            matches!(device.rate_change_state, RateChange::GaveUp)
        };

        while !gave_up(&worker) {
            let turned = timeout(WAIT, worker.turn()).await;
            assert!(turned.is_ok(), "the negotiation stalled");
        }
        assert_eq!(began.elapsed(), Duration::ZERO, "the negotiation waited");

        let turned = timeout(LIVENESS_TIMEOUT / 2, worker.turn()).await;
        assert!(turned.is_err(), "the negotiation still wakes the worker");
    }

    /// Each step of the rate negotiation goes out as soon as what makes it
    /// due arrives. The device's first session heartbeat brings the query
    /// for the target rate, and the device's answer brings the switch, with
    /// no time passing in between.
    #[tokio::test(start_paused = true)]
    async fn each_step_of_the_rate_negotiation_goes_out_at_once() {
        use crate::proto::rpc::Method;

        let (open, mut opened_ends) = two_rates();
        let _worker = Running::start(open, None);
        let mut device = opened(&mut opened_ends).await;
        let began = Instant::now();

        device
            .send(&Packet::heartbeat_session(1, DeviceRoute::root()))
            .await;
        let mut asked = Vec::new();
        while asked.len() < 2 {
            let pkt = timeout(WAIT, device.recv()).await.unwrap().unwrap();
            let packet::Payload::RpcRequest(request) = pkt.payload() else {
                continue;
            };
            let Method::ByName(name) = request.method else {
                continue;
            };
            asked.push((String::from_utf8_lossy(name).into_owned(), began.elapsed()));
            let rate = 230400u32.to_le_bytes();
            let reply = Packet::rpc_reply(request.id.value(), &rate, pkt.route()).unwrap();
            device.send(&reply).await;
        }

        let at_once = |name: &str| (name.to_string(), Duration::ZERO);
        assert_eq!(
            asked,
            [at_once("dev.port.rate.near"), at_once("dev.port.rate")]
        );
    }

    /// While the port's rate changes, a client's watch is answered, the
    /// device is not lost, as what it sent is not read yet, and the worker
    /// stops at once.
    #[tokio::test(start_paused = true)]
    async fn a_change_of_the_ports_rate_holds_up_no_watch_and_no_stop() {
        let (open, _ends) = two_rates();
        let (commands, command_queue) = mpsc::channel(1);
        let mut worker = idle_worker();
        (worker.open, worker.command_queue) = (open, command_queue);
        let mut device = worker.open_device().await.unwrap();
        device.seen_since_connect = true;
        // The change holds the port, as every change does, and never ends.
        let change = device.port.set_rate(230400);
        device.setting_rate = Some(Box::pin(async move {
            future::pending::<()>().await;
            change.await
        }));
        device.rate_change_state = RateChange::SettingPort;
        worker.device = Some(device);
        let (mount, outbox) = mount("/");
        let ((_input, from_client), (follows, watches)) = (mpsc::channel(1), mpsc::channel(1));
        let open = OpenPort {
            mount,
            from_client,
            watches,
        };
        commands.try_send(open).unwrap();
        let (route, table) = (DeviceRoute::root(), false);
        let device = Some(Watch { route, table });
        let follow = Follow {
            device,
            ..Follow::default()
        };
        follows.try_send((1, follow)).unwrap();

        let turns = async { while worker.turn().await.is_continue() {} };
        let stopped = timeout(2 * LIVENESS_TIMEOUT, turns).await;
        assert!(stopped.is_err(), "the worker stopped");
        let changing = |device: &Device| device.setting_rate.is_some();
        assert!(worker.device.as_ref().is_some_and(changing), "it was lost");
        assert!(!answers(&outbox).is_empty(), "the watch waited");

        let stopping = Instant::now();
        worker.shutdown().await;
        assert_eq!(stopping.elapsed(), Duration::ZERO, "the stop waited");
    }

    /// A port that fails as it goes back to the default rate loses the
    /// device, and the worker runs on to open it again.
    #[tokio::test(start_paused = true)]
    async fn a_port_that_cannot_go_back_to_the_default_rate_loses_the_device() {
        let (open, mut opened_ends) = two_rates();
        let mut worker = idle_worker();
        worker.open = open;
        worker.device = Some(worker.open_device().await.unwrap());
        worker.device.as_mut().unwrap().rate_change_state = RateChange::RateChanged;

        // The device is unplugged, so its port ends, and nothing arrives at
        // the new rate.
        drop(opened(&mut opened_ends).await);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        worker.autonegotiation();
        while worker.device.is_some() {
            let turned = timeout(WAIT, worker.turn()).await;
            assert!(turned.is_ok(), "the worker kept a failed port");
        }
    }

    /// A port that opens again is no reconnect until its device answers on
    /// it. So a silent TCP peer, or a UDP device, whose port always opens,
    /// still ends the worker once the reconnect timeout passes.
    #[tokio::test]
    async fn a_device_that_never_answers_again_ends_the_worker_with_failed_to_reconnect() {
        // Neither ever answers, and the TCP one never even accepts.
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        for url in [
            format!("tcp://{}", tcp.local_addr().unwrap()),
            format!("udp://{}", udp.local_addr().unwrap()),
        ] {
            // The device answers on a fake port at first, and is reopened at
            // `url`.
            let (ends, mut opened_ends) = mpsc::unbounded_channel();
            let reopen = opener(&Supervisor::current(), &url);
            let open = scripted(move |attempt, results| -> Opening {
                match attempt {
                    0 => {
                        let port = fake(TransportKind::Tcp, results, &ends);
                        Box::pin(future::ready(port.map(Reached::from)))
                    }
                    _ => reopen.open(results),
                }
            });
            let mut worker = Running::start(open, Some(Duration::from_millis(200)));
            let mut first = opened(&mut opened_ends).await;
            first.send(&heartbeat()).await;
            assert_eq!(worker.settled(Readiness::Pending).await, Readiness::Ready);

            first.fail(io::ErrorKind::ConnectionReset);

            assert_eq!(
                worker.client.delivered(3).await[1..],
                ["SensorDisconnected", "FailedToReconnect"],
                "{url}"
            );
            ended(worker.task).await;
        }
    }

    /// A worker whose first open fails stops, and the link learns why.
    #[tokio::test]
    async fn a_first_open_that_fails_ends_the_worker_and_says_so() {
        let open = opener(&Supervisor::current(), UNREACHABLE);
        let worker = Running::start(open, None);
        ended(worker.task).await;

        assert_eq!(
            *worker.readiness.borrow(),
            Readiness::Failed("failed to connect".to_string())
        );
    }
}
