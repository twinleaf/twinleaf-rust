//! Finding the Twinleaf devices reachable from this host.
//!
//! Devices are found on local serial ports and, with the `mdns` feature, on
//! the network, where they advertise the `_twinleaf._tcp` or `_twinleaf._udp`
//! mDNS service. [`Discovery`] streams devices from both sources as they
//! appear and disappear. [`enumerate_serial`] returns a one-shot list of
//! serial devices, and [`query_name`] reads one device's name.

use super::connection::NamedRoute;
use super::connection::{Connection, DeviceTree};
use super::runtime::chosen_proxy;
use crate::chan::{oneshot, StreamMap};
use crate::proto::DeviceRoute;
use crate::rt::{BoxFuture, Supervisor};
use crate::session::Session;
use crate::session::{ProxyAddress, Purpose, RecvError};
use crate::tio::rpc::RpcReply;
#[doc(inline)]
pub use crate::tio::transport::{enumerate_serial, DiscoveredDevice, PortInterface};
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::convert::Infallible;
use std::io;
use std::panic;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::StreamExt;

/// What a discovery session looks for and how far it probes.
#[derive(Debug, Clone, Copy)]
pub struct DiscoveryConfig {
    /// Include serial ports with unrecognized USB VID/PID. They are reported
    /// but not probed.
    pub include_unknown: bool,
    /// Browse the local network for mDNS-advertised devices.
    pub network: bool,
    /// Keep a probe connection to each recognized device to read its
    /// `dev.name` and follow the subdevices routed behind it.
    pub probe_names: bool,
    /// Prefer the UDP transport when a device advertises both TCP and UDP.
    pub prefer_udp: bool,
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            include_unknown: false,
            network: true,
            probe_names: true,
            prefer_udp: false,
        }
    }
}

/// What a discovery session reports as it runs.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum DiscoveryEvent {
    /// A device appeared. `name` is set for mDNS instances (from the
    /// advertisement) and `None` for serial ports until a probe resolves it.
    Added(DiscoveredDevice),
    /// A device's `dev.name` was resolved after it was added.
    Named {
        /// The device's locator.
        url: String,
        /// Its `dev.name`.
        name: String,
    },
    /// The subdevices alive behind a device. It is reported after the first
    /// check of a probe connection and then whenever they change. Each event
    /// supersedes the previous one for `url`.
    Subdevices {
        /// The device's locator.
        url: String,
        /// The routes behind it, each with its name when known.
        routes: Vec<NamedRoute>,
    },
    /// A previously-added device went away (mDNS goodbye or serial unplug).
    Removed {
        /// The device's locator.
        url: String,
    },
    /// Network browsing could not start, and no network devices are
    /// reported. Serial discovery goes on.
    NetworkUnavailable {
        /// Why browsing could not start.
        reason: String,
    },
}

/// A running discovery session streaming [`DiscoveryEvent`]s from serial ports
/// and, when enabled, the network.
///
/// With [`DiscoveryConfig::probe_names`] set, each recognized device gets a
/// probe task of its own. The task keeps one probe connection to the device
/// through the proxy. Dropping the session stops browsing and probing.
///
/// Call [`start`](Discovery::start) from synchronous code. Its session runs
/// its tasks on the crate's runtime, and its drop blocks until every task has
/// ended, each probe with its connection dropped, for at most five seconds.
/// Await [`start_async`](Discovery::start_async) from a task of a tokio
/// runtime. Its session runs its tasks on that runtime, and its drop ends
/// them without waiting. Await [`shutdown_async`](Discovery::shutdown_async)
/// in place of the drop when the caller must know every probe connection has
/// been dropped before it goes on.
#[derive(Debug)]
pub struct Discovery {
    events: crate::chan::Receiver<DiscoveryEvent>,
    /// Ends the session's scan and browse once dropped.
    lifelines: Vec<oneshot::Sender<Infallible>>,
    tasks: Supervisor,
    /// Whether a drop waits for the session's tasks, as for a session from
    /// [`start`](Discovery::start), which runs on the crate's runtime.
    drop_waits: bool,
}

impl Discovery {
    /// Starts a discovery session with `config`.
    ///
    /// Lists the serial ports before returning and reports them as the first
    /// events. Lists them again every two seconds on a task of the crate's
    /// runtime. Network browsing runs on another task, and each recognized
    /// device is probed on a task of its own. A failed probe is tried again
    /// after a delay that grows from half a second to four seconds. Each try
    /// may take longer to open than the one before, up to four seconds.
    pub fn start(config: DiscoveryConfig) -> Discovery {
        Self::start_with(config, Backend::system(config), &Supervisor::new())
    }

    /// Starts a discovery session with `config` as [`start`](Self::start)
    /// does, without blocking. Must be awaited on a tokio runtime, which runs
    /// every task of the session. When a probe finds nothing at the
    /// machine's proxy address and this process hosts the proxy itself, that
    /// proxy runs on the crate's runtime, as it outlives the session.
    ///
    /// Lists the serial ports on a blocking thread of that runtime before it
    /// returns, and reports them as the first events. Dropping the session
    /// ends its tasks without waiting for them. Await
    /// [`shutdown_async`](Self::shutdown_async) to wait until they have
    /// ended.
    ///
    /// # Panics
    ///
    /// Panics if it is awaited outside a tokio runtime, and if listing the
    /// serial ports panics.
    pub async fn start_async(config: DiscoveryConfig) -> Discovery {
        Self::start_async_with(config, Backend::system(config)).await
    }

    /// Ends the session as dropping it does, and waits until every task of
    /// the session has ended, each probe with its connection dropped, for at
    /// most five seconds. Waits without blocking the thread it runs on.
    pub async fn shutdown_async(mut self) {
        self.lifelines.clear();
        if !ended(&self.tasks).await {
            log::warn!("the discovery tasks did not end within {STOP_TIMEOUT:?}");
        }
        self.drop_waits = false;
    }

    /// Starts a discovery session as [`start`](Self::start) does, with
    /// `backend` to list ports and open probes, and its tasks on `tasks`.
    fn start_with(config: DiscoveryConfig, backend: Backend, tasks: &Supervisor) -> Discovery {
        let serial = (backend.list)();
        let mut discovery = Self::run(config, serial, backend, tasks);
        discovery.drop_waits = true;
        discovery
    }

    /// Starts a discovery session as [`start_async`](Self::start_async)
    /// does, with `backend` to list ports and open probes.
    async fn start_async_with(config: DiscoveryConfig, backend: Backend) -> Discovery {
        let tasks = Supervisor::current();
        let list = backend.list.clone();
        let serial = match tasks.spawn_blocking(move || list()).await {
            Ok(serial) => serial,
            Err(failed) if failed.is_panic() => panic::resume_unwind(failed.into_panic()),
            // The runtime is shutting down, and runs no task of the session.
            Err(_) => Vec::new(),
        };
        Self::run(config, serial, backend, &tasks)
    }

    /// Reports the serial ports in `serial` as the first events, and starts
    /// the session's scan, browse and probes on `tasks`. Its drop does not
    /// wait for them.
    fn run(
        config: DiscoveryConfig,
        serial: Vec<DiscoveredDevice>,
        backend: Backend,
        tasks: &Supervisor,
    ) -> Discovery {
        let (tx, events) = crate::chan::unbounded();

        for device in &serial {
            let _ = tx.send(DiscoveryEvent::Added(device.clone()));
        }
        let probing = config.probe_names.then(|| backend.clone());

        let (scanning, alive) = oneshot::channel();
        let probes = Probes::new(probing.clone(), tasks);
        let scan = scan_serial(serial, backend, probes, tx.clone(), alive);
        tasks.spawn("twinleaf discovery serial", scan);

        #[cfg(feature = "mdns")]
        let browsing = config.network.then(|| {
            let (browsing, alive) = oneshot::channel();
            let probes = Probes::new(probing, tasks);
            let browse = browse_network(tx, probes, config.prefer_udp, alive);
            tasks.spawn("twinleaf discovery network", browse);
            browsing
        });
        #[cfg(not(feature = "mdns"))]
        let browsing = {
            let _ = config.network;
            None
        };

        Discovery {
            events,
            lifelines: [Some(scanning), browsing].into_iter().flatten().collect(),
            tasks: tasks.clone(),
            drop_waits: false,
        }
    }

    /// Returns the channel of discovery events. Drain it with `try_recv`, or
    /// wait on it with `recv` or `recv_async`.
    pub fn events(&self) -> &crate::chan::Receiver<DiscoveryEvent> {
        &self.events
    }
}

impl Drop for Discovery {
    /// Ends the session's tasks. A session from [`start`](Discovery::start)
    /// blocks until they have ended, for at most five seconds. A session from
    /// [`start_async`](Discovery::start_async) runs on its caller's runtime
    /// and does not wait, since on a runtime of one thread a wait
    /// would block the tasks themselves. Await
    /// [`shutdown_async`](Discovery::shutdown_async) to wait for them.
    fn drop(&mut self) {
        self.lifelines.clear();
        if !self.drop_waits {
            return;
        }
        let tasks = self.tasks.clone();
        let stopping = async move { Ok(ended(&tasks).await) };
        let waited = Supervisor::new().run("twinleaf discovery stop", stopping);
        if !matches!(waited, Ok(true)) {
            log::warn!("the discovery tasks did not end within {STOP_TIMEOUT:?}");
        }
    }
}

/// Waits until every task on `tasks` has ended, for at most
/// [`STOP_TIMEOUT`]. Returns `false` if one outlasts it.
async fn ended(tasks: &Supervisor) -> bool {
    tokio::time::timeout(STOP_TIMEOUT, tasks.wait())
        .await
        .is_ok()
}

/// Lists the serial ports.
type Lister = Arc<dyn Fn() -> Vec<DiscoveredDevice> + Send + Sync>;

/// Opens a probe connection to a device's URL, waiting at most the time
/// given.
type Opener =
    Arc<dyn Fn(String, Duration) -> BoxFuture<'static, io::Result<Connection>> + Send + Sync>;

/// What a discovery session lists ports and opens probes with, and how often.
#[derive(Clone)]
struct Backend {
    /// Lists the serial ports. It may block, so a task runs it on a blocking
    /// thread.
    list: Lister,
    /// Opens each probe connection.
    open: Opener,
    /// How often the serial ports are listed, and each probe connection
    /// checks its device's routes.
    period: Duration,
    /// How long a probe waits before it tries a failed open again. The wait
    /// doubles after each failure in a row, up to [`RETRY_MAX`].
    retry: Duration,
}

impl Backend {
    /// Returns the backend that lists this host's serial ports as `config`
    /// asks, and opens each probe through the proxy [`Connection::open`]
    /// uses.
    fn system(config: DiscoveryConfig) -> Backend {
        let include_unknown = config.include_unknown;
        Backend {
            list: Arc::new(move || enumerate_serial(include_unknown)),
            open: Arc::new(|url, timeout| Box::pin(probe(url, timeout))),
            period: REPROBE_PERIOD,
            retry: RETRY_FIRST,
        }
    }
}

/// Opens a probe connection to `url` through the proxy [`Connection::open`]
/// uses. A probe does not make the device a choice for `auto`. A TCP `url`
/// on this machine names a proxy instead, and the connection opens that
/// proxy's `auto`. Fails if the proxy does not open the device within
/// `timeout`.
async fn probe(url: String, timeout: Duration) -> io::Result<Connection> {
    Connection::open_at_async(&chosen_proxy(), &url, Purpose::Probe, timeout).await
}

/// Connects briefly to `url` and reads its `dev.name`, through the proxy
/// [`Connection::open`] uses. The probe does not make the device a choice
/// for `auto`. A TCP `url` on this machine names a proxy instead, and the
/// name read is that of the root device of its `auto`.
///
/// Returns `None` if the port is busy, nothing answers at a proxy that
/// `TWINLEAF_PROXY` names, or the device does not answer within about twice
/// `timeout`.
pub fn query_name(url: &str, timeout: Duration) -> Option<String> {
    let proxy = chosen_proxy();
    let connection = Connection::open_at(&proxy, url, Purpose::Probe, timeout).ok()?;
    root_name(connection, timeout)
}

/// Reads the `dev.name` of `url` as [`query_name`] does, through the proxy at
/// `proxy_url`, such as one an app hosts on a port of its own.
///
/// Ignores `TWINLEAF_PROXY`. Opens even a TCP `url` on this machine through
/// that proxy, as a probe. Does not start a proxy, and returns `None` also
/// when nothing answers at `proxy_url`.
pub fn query_name_via(proxy_url: &str, url: &str, timeout: Duration) -> Option<String> {
    let proxy = ProxyAddress {
        url: proxy_url.to_string(),
        ensure: None,
    };
    let session = Session::open(&proxy, url, Purpose::Probe, timeout).ok()?;
    root_name(Connection::over(session), timeout)
}

/// Reads the `dev.name` of the root device of `connection`, giving up after
/// `timeout`.
fn root_name(connection: Connection, timeout: Duration) -> Option<String> {
    connection
        .device(DeviceRoute::root())
        .with_timeout(timeout)
        .get("dev.name")
        .ok()
}

/// How long a probe's first open may take, and each RPC of a probe.
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// How long each check of a probe connection listens for routes. Devices
/// send heartbeats at 5 Hz.
const ROUTE_DISCOVERY_WINDOW: Duration = Duration::from_millis(300);

/// How often serial ports are listed, and each probe connection checks its
/// device's routes for subdevices that boot late.
const REPROBE_PERIOD: Duration = Duration::from_secs(2);

/// How long a probe first waits to try a failed open again.
const RETRY_FIRST: Duration = Duration::from_millis(500);

/// The longest a probe waits to try a failed open again, and the longest a
/// later try may take to open.
const RETRY_MAX: Duration = Duration::from_secs(4);

/// How long [`Discovery::shutdown_async`], and dropping a session from
/// [`Discovery::start`], wait for its tasks to end.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// Returns `true` if a device found on a serial port is a Twinleaf device,
/// which discovery probes.
fn recognized(device: &DiscoveredDevice) -> bool {
    !matches!(device.interface, PortInterface::Unknown(..))
}

/// Runs [`Discovery`]'s serial scan until the session stops or nothing
/// receives events. Lists the ports every [`Backend::period`] on a blocking
/// thread, and reports each port that appears or goes. Probes each
/// recognized port with `probes`. Starts from the ports in `known`, which are
/// already reported.
async fn scan_serial(
    known: Vec<DiscoveredDevice>,
    backend: Backend,
    mut probes: Probes,
    tx: crate::chan::Sender<DiscoveryEvent>,
    mut alive: oneshot::Receiver<Infallible>,
) {
    let tasks = probes.tasks.clone();
    let mut ports: Vec<String> = Vec::new();
    for device in known {
        if recognized(&device) {
            probes.start(&device.url);
        }
        ports.push(device.url);
    }
    let mut scans = tokio::time::interval_at(Instant::now() + backend.period, backend.period);
    scans.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let current = tokio::select! {
            _ = &mut alive => return,
            event = probes.report() => {
                if tx.send(event).is_err() {
                    return;
                }
                continue;
            }
            _ = scans.tick() => {
                let list = backend.list.clone();
                match tasks.spawn_blocking(move || list()).await {
                    Ok(current) => current,
                    Err(_) => return,
                }
            }
        };
        let gone: Vec<String> = ports
            .extract_if(.., |url| !current.iter().any(|device| &device.url == url))
            .collect();
        for url in gone {
            probes.retire(&url);
            if tx.send(DiscoveryEvent::Removed { url }).is_err() {
                return;
            }
        }
        for device in current {
            if ports.contains(&device.url) {
                continue;
            }
            ports.push(device.url.clone());
            let url = device.url.clone();
            let probe = recognized(&device);
            if tx.send(DiscoveryEvent::Added(device)).is_err() {
                return;
            }
            if probe {
                probes.start(&url);
            }
        }
    }
}

/// The probe tasks one owner runs, by URL, and the events they send it.
struct Probes {
    /// What the probes open with, or `None` when discovery reads no names.
    backend: Option<Backend>,
    /// Runs the owner and its probes.
    tasks: Supervisor,
    /// The events of each current probe, by URL. A probe ends once its
    /// events have no receiver.
    running: StreamMap<String, UnboundedReceiverStream<DiscoveryEvent>>,
}

impl Probes {
    /// Creates an empty set that probes with `backend` on `tasks`, or starts
    /// no probe with `None`. Dropping it ends its probes.
    fn new(backend: Option<Backend>, tasks: &Supervisor) -> Probes {
        Probes {
            backend,
            tasks: tasks.clone(),
            running: StreamMap::new(),
        }
    }

    /// Starts a probe of `url`, unless discovery reads no names. Retires any
    /// probe `url` already had.
    fn start(&mut self, url: &str) {
        let Some(backend) = self.backend.clone() else {
            return;
        };
        let (reports, reported) = mpsc::unbounded_channel();
        let unheard = reports.clone();
        let reporter = Reporter {
            url: url.to_string(),
            reports,
        };
        let probe = async move {
            tokio::select! {
                () = unheard.closed() => {}
                () = run_probe(backend, reporter) => {}
            }
        };
        self.tasks
            .spawn(format_args!("twinleaf probe {url}"), probe);
        let reported = UnboundedReceiverStream::new(reported);
        self.running.insert(url.to_string(), reported);
    }

    /// Retires the probe of `url`, if it has one. Nothing it reports is
    /// forwarded once this returns.
    fn retire(&mut self, url: &str) {
        self.running.remove(url);
    }

    /// Waits for the next report of a current probe, and returns its event.
    /// Never returns while no probe runs.
    async fn report(&mut self) -> DiscoveryEvent {
        match self.running.next().await {
            Some((_, event)) => event,
            None => std::future::pending().await,
        }
    }
}

/// Why a probe stopped watching its connection.
enum Interrupt {
    /// The connection ended. The probe opens another.
    Ended,
    /// Its owner retired it or ended. The probe ends.
    Stopped,
}

/// Where one probe sends its events.
struct Reporter {
    /// The device's URL.
    url: String,
    reports: mpsc::UnboundedSender<DiscoveryEvent>,
}

impl Reporter {
    /// Sends `event` to the probe's owner.
    ///
    /// Returns [`Interrupt::Stopped`] if its owner retired it or ended.
    fn send(&self, event: DiscoveryEvent) -> Result<(), Interrupt> {
        self.reports.send(event).map_err(|_| Interrupt::Stopped)
    }
}

/// Runs one probe until it is retired or its owner ends. Opens a probe
/// connection to the device and watches it. Opens another after a delay when
/// the open fails or the connection ends. Each failed open doubles the delay
/// and the time the next open may take, up to [`RETRY_MAX`].
async fn run_probe(backend: Backend, reporter: Reporter) {
    let url = &reporter.url;
    let mut delay = backend.retry;
    // A link that only probes use closes when its probe gives up, so a
    // device that is slow to answer gets more time at each try.
    let mut patience = PROBE_TIMEOUT;
    loop {
        match (backend.open)(url.clone(), patience).await {
            Ok(connection) => {
                (delay, patience) = (backend.retry, PROBE_TIMEOUT);
                match watch(&connection, backend.period, &reporter).await {
                    Interrupt::Ended => log::debug!("the probe connection to {url} ended"),
                    Interrupt::Stopped => return,
                }
            }
            Err(error) => log::debug!("could not probe {url}: {error}"),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(RETRY_MAX);
        patience = (patience * 2).min(RETRY_MAX);
    }
}

/// Watches a device over its probe `connection`. Checks the routes heard
/// every `period`, and reports the root's name and the subdevices to
/// `reporter` when they change. Returns why it stopped.
async fn watch(connection: &Connection, period: Duration, reporter: &Reporter) -> Interrupt {
    let root = DeviceRoute::root();
    let tree = connection.tree(root).with_timeout(PROBE_TIMEOUT);
    let mut names: HashMap<DeviceRoute, String> = HashMap::new();
    let mut named: Option<String> = None;
    let mut reported: Option<Vec<NamedRoute>> = None;
    loop {
        let mut heard = match heard_routes(connection, ROUTE_DISCOVERY_WINDOW).await {
            Ok(heard) => heard,
            Err(interrupt) => return interrupt,
        };
        // The root is what the connection opened, heard or not.
        heard.insert(root);
        names.retain(|route, _| heard.contains(route));
        for route in &heard {
            if names.contains_key(route) {
                continue;
            }
            if let Some(name) = device_name(&tree, *route).await {
                names.insert(*route, name);
            }
        }

        if let Some(name) = names
            .get(&root)
            .filter(|&name| named.as_ref() != Some(name))
        {
            let event = DiscoveryEvent::Named {
                url: reporter.url.clone(),
                name: name.clone(),
            };
            if let Err(interrupt) = reporter.send(event) {
                return interrupt;
            }
            named = Some(name.clone());
        }
        let routes: Vec<NamedRoute> = heard
            .iter()
            .filter(|route| !route.is_empty())
            .map(|route| NamedRoute {
                route: *route,
                name: names.get(route).cloned(),
            })
            .collect();
        if reported
            .as_ref()
            .is_none_or(|last| !same_routes(last, &routes))
        {
            let event = DiscoveryEvent::Subdevices {
                url: reporter.url.clone(),
                routes: routes.clone(),
            };
            if let Err(interrupt) = reporter.send(event) {
                return interrupt;
            }
            reported = Some(routes);
        }

        tokio::time::sleep(period).await;
    }
}

/// Listens to `connection` for `window` and returns the routes it heard
/// from.
///
/// Returns [`Interrupt::Ended`] if the connection ends first.
async fn heard_routes(
    connection: &Connection,
    window: Duration,
) -> Result<BTreeSet<DeviceRoute>, Interrupt> {
    let packets = connection.packets();
    let deadline = Instant::now() + window;
    let mut heard = BTreeSet::new();
    loop {
        let received = tokio::select! {
            received = packets.recv_async() => received,
            () = crate::chan::sleep_until(deadline) => return Ok(heard),
        };
        match received {
            Ok(packet) if packet.link_status().is_none() => {
                heard.insert(packet.route());
            }
            Ok(_) | Err(RecvError::Lagged(_) | RecvError::Timeout) => {}
            Err(RecvError::Disconnected | RecvError::Stopped | RecvError::Closed) => {
                return Err(Interrupt::Ended)
            }
        }
    }
}

/// Returns the trimmed `dev.name` of the device at `route`, or `None` if it
/// does not answer or its name is empty.
async fn device_name(tree: &DeviceTree, route: DeviceRoute) -> Option<String> {
    let reply = tree.submit(route, "dev.name", &[]).await.ok()?;
    let name = String::decode_reply(&reply).ok()?;
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_string())
}

/// Returns `true` if `a` and `b` list the same routes with the same names.
fn same_routes(a: &[NamedRoute], b: &[NamedRoute]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| a.route == b.route && a.name == b.name)
}

/// The mDNS service type of a Twinleaf device or proxy served over TCP.
pub const TWINLEAF_MDNS_SERVICE: &str = "_twinleaf._tcp.local.";

/// Service types Twinleaf network devices advertise. TCP is preferred when
/// both appear. Firmware built before 2026-06-15 advertises `_tio`.
#[cfg(feature = "mdns")]
const TWINLEAF_MDNS_SERVICES: [&str; 4] = [
    TWINLEAF_MDNS_SERVICE,
    "_twinleaf._udp.local.",
    "_tio._tcp.local.",
    "_tio._udp.local.",
];

/// The records one mDNS instance advertises, keyed by fullname, and the URL
/// announced for it.
#[cfg(feature = "mdns")]
#[derive(Default)]
struct Instance {
    // Keyed by fullname, so one device under several service types stays
    // distinct.
    urls: HashMap<String, String>,
    announced: Option<String>,
}

#[cfg(feature = "mdns")]
impl Instance {
    /// Returns this instance's URL on the `preferred` transport if one is
    /// advertised, or else the first URL in sorted order.
    fn preferred_url(&self, preferred: &str) -> Option<&str> {
        let mut urls: Vec<&str> = self.urls.values().map(String::as_str).collect();
        urls.sort_unstable();
        urls.iter()
            .find(|url| url.starts_with(preferred))
            .or(urls.first())
            .copied()
    }
}

/// Reports that network browsing could not start, as an event and in the
/// log.
#[cfg(feature = "mdns")]
fn network_unavailable(tx: &crate::chan::Sender<DiscoveryEvent>, reason: String) {
    log::warn!("network discovery unavailable: {reason}");
    let _ = tx.send(DiscoveryEvent::NetworkUnavailable { reason });
}

/// Updates the URL announced for `label` from its current records. When it
/// changes, re-announces the instance and moves its probe in `probes` to
/// the new URL.
///
/// Returns an error if nothing receives events.
#[cfg(feature = "mdns")]
fn sync_instance(
    instances: &mut HashMap<String, Instance>,
    label: &str,
    preferred: &str,
    tx: &crate::chan::Sender<DiscoveryEvent>,
    probes: &mut Probes,
) -> Result<(), ()> {
    let Some(instance) = instances.get_mut(label) else {
        return Ok(());
    };
    let wanted = instance.preferred_url(preferred).map(str::to_string);
    if wanted == instance.announced {
        return Ok(());
    }
    if let Some(url) = instance.announced.take() {
        probes.retire(&url);
        tx.send(DiscoveryEvent::Removed { url }).map_err(|_| ())?;
    }
    let Some(url) = wanted else {
        instances.remove(label);
        return Ok(());
    };
    instance.announced = Some(url.clone());
    let device = DiscoveredDevice {
        url: url.clone(),
        interface: PortInterface::Network,
        name: Some(label.to_string()),
    };
    tx.send(DiscoveryEvent::Added(device)).map_err(|_| ())?;
    probes.start(&url);
    Ok(())
}

/// Runs [`Discovery`]'s network browse until the session stops or nothing
/// receives events. Starts browsing on a blocking thread, announces
/// instances as they resolve, move, or leave, and probes each with `probes`.
#[cfg(feature = "mdns")]
async fn browse_network(
    tx: crate::chan::Sender<DiscoveryEvent>,
    mut probes: Probes,
    prefer_udp: bool,
    mut alive: oneshot::Receiver<Infallible>,
) {
    use mdns_sd::{ServiceDaemon, ServiceEvent};

    let tasks = probes.tasks.clone();

    let started = tasks.spawn_blocking(|| {
        let daemon = ServiceDaemon::new().map_err(|error| format!("mDNS daemon: {error}"))?;
        let browser = Browser(daemon);
        let receivers: Vec<_> = TWINLEAF_MDNS_SERVICES
            .iter()
            .filter_map(|service| browser.0.browse(service).ok())
            .collect();
        match receivers.is_empty() {
            true => Err("no mDNS service type could be browsed".to_string()),
            false => Ok((browser, receivers)),
        }
    });
    let (browser, receivers) = match started.await {
        Ok(Ok(browsing)) => browsing,
        Ok(Err(reason)) => return network_unavailable(&tx, reason),
        Err(error) => return network_unavailable(&tx, error.to_string()),
    };
    // The daemon blocks on a full listener, and a probe may wait on the
    // daemon to resolve its device. So a task drains each receiver into an
    // unbounded queue until discovery stops.
    let (found, mut events) = mpsc::unbounded_channel();
    for receiver in receivers {
        let found = found.clone();
        tasks.spawn("twinleaf discovery mdns", async move {
            while let Ok(event) = receiver.recv_async().await {
                if found.send(event).is_err() {
                    break;
                }
            }
        });
    }
    drop(found);

    let (heard, mut answered) = mpsc::unbounded_channel();
    let asking = crate::tio::mdns::one_shot::browse(&TWINLEAF_MDNS_SERVICES, heard);
    tokio::pin!(asking);
    let mut asked = false;

    let mut instances: HashMap<String, Instance> = HashMap::new();
    let preferred = if prefer_udp { "udp" } else { "tcp" };
    loop {
        let (fullname, url) = tokio::select! {
            _ = &mut alive => break,
            event = probes.report() => {
                if tx.send(event).is_err() {
                    break;
                }
                continue;
            }
            () = &mut asking, if !asked => {
                asked = true;
                continue;
            }
            Some(event) = events.recv() => match event {
                ServiceEvent::ServiceResolved(info) => {
                    let url = instance_url(&info.ty_domain, &info.host, info.port, info.get_addresses_v4());
                    (info.fullname, url)
                }
                ServiceEvent::ServiceRemoved(_, fullname) => (fullname, None),
                _ => continue,
            },
            Some(found) = answered.recv() => {
                let url = instance_url(&found.service, &found.host, found.port, found.v4);
                (found.fullname, url)
            }
        };
        let label = instance_label(&fullname);
        match url {
            Some(url) => {
                instances
                    .entry(label.clone())
                    .or_default()
                    .urls
                    .insert(fullname, url);
            }
            None => {
                if let Some(instance) = instances.get_mut(&label) {
                    instance.urls.remove(&fullname);
                }
            }
        }
        if sync_instance(&mut instances, &label, preferred, &tx, &mut probes).is_err() {
            break;
        }
    }
    tasks.spawn_blocking(move || drop(browser));
}

/// The mDNS daemon of one discovery session's browse. Dropping it shuts the
/// daemon down, which stops the browsing.
#[cfg(feature = "mdns")]
struct Browser(mdns_sd::ServiceDaemon);

#[cfg(feature = "mdns")]
impl Drop for Browser {
    fn drop(&mut self) {
        let _ = self.0.shutdown();
    }
}

/// Returns the instance name in a resolved fullname, without its service
/// type, such as `Twinleaf COMM-ETH R7 (COMM-ETH.00019)`.
#[cfg(feature = "mdns")]
fn instance_label(fullname: &str) -> String {
    for service in TWINLEAF_MDNS_SERVICES {
        if let Some(label) = fullname.strip_suffix(service) {
            return label.trim_end_matches('.').to_string();
        }
    }
    fullname.to_string()
}

/// Returns the URL of an instance of `service` at `host` and `port` with the IPv4 addresses `v4`.
/// Its host is loopback for a service this machine advertises, so a proxy knows its own
/// advertisement, or else its advertised hostname, or else its lowest routable IPv4 address.
// The hostname stays the same when the device's address changes, and a
// person can read it. Each open of the URL resolves it again.
#[cfg(feature = "mdns")]
fn instance_url(
    service: &str,
    host: &str,
    port: u16,
    v4: impl IntoIterator<Item = std::net::Ipv4Addr>,
) -> Option<String> {
    let scheme = if service.contains("._udp.") {
        "udp"
    } else {
        "tcp"
    };
    let mut v4: Vec<_> = v4.into_iter().collect();
    v4.sort();
    let local = if_addrs::get_if_addrs().unwrap_or_default();
    let named = host.trim_end_matches('.');
    let host = if local.iter().any(
        |interface| matches!(interface.addr, if_addrs::IfAddr::V4(ref own) if v4.contains(&own.ip)),
    ) {
        std::net::Ipv4Addr::LOCALHOST.to_string()
    } else if !named.is_empty() {
        named.to_string()
    } else {
        v4.iter()
            .find(|ip| !ip.is_loopback() && !ip.is_link_local())
            .or_else(|| v4.first())?
            .to_string()
    };
    Some(format!("{scheme}://{host}:{port}"))
}

#[cfg(all(test, not(turmoil)))]
mod tests {
    use super::*;
    use crate::chan::lock;
    use crate::device::tests::{fixtures::open_through, ENVIRONMENT};
    use crate::proto::rpc::Method;
    use crate::proxy::tests::fixtures::NAME;
    use crate::proxy::tests::fixtures::{self, attached};
    use crate::proxy::Proxy;
    use crate::session::TestProxy;
    use crate::sim::{Asks, Config, Listen, Served};
    use crate::tio::packet::Payload;
    use crate::tio::tests::{assert_took, wait_until, ClosedPort, PAUSED_WAIT, WAIT};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::thread;
    use std::time::Instant;

    /// A URL no test device listens at, which only a test's own opener
    /// handles.
    const SLOW: &str = "serial:///dev/twinleaf-test-slow";

    /// How often the tests' discovery lists ports and checks routes.
    const PERIOD: Duration = Duration::from_millis(100);

    /// A port at `url` behind `interface`.
    fn port(url: &str, interface: PortInterface) -> DiscoveredDevice {
        DiscoveredDevice {
            url: url.to_string(),
            interface,
            name: None,
        }
    }

    /// A port with a Twinleaf device behind it.
    fn twinleaf(url: &str) -> DiscoveredDevice {
        port(url, PortInterface::STM32)
    }

    /// The ports a test lists, which it may change as discovery runs.
    type Ports = Arc<Mutex<Vec<DiscoveredDevice>>>;

    /// A backend that lists `ports` and opens each probe through `proxy`,
    /// local TCP URLs included.
    fn backend(proxy: &Proxy, ports: &Ports) -> Backend {
        let address = ProxyAddress {
            url: proxy.endpoint(),
            ensure: None,
        };
        let ports = ports.clone();
        Backend {
            list: Arc::new(move || lock(&ports).clone()),
            open: Arc::new(move |url, _| {
                let address = address.clone();
                Box::pin(async move {
                    let opened = Session::open_async(&address, &url, Purpose::Probe, WAIT).await;
                    opened.map(Connection::over)
                })
            }),
            period: PERIOD,
            retry: Duration::from_millis(50),
        }
    }

    /// Starts a discovery whose tasks run on the crate's runtime.
    fn start(config: DiscoveryConfig, backend: Backend) -> Discovery {
        Discovery::start_with(config, backend, &Supervisor::new())
    }

    /// The configuration of a discovery that lists serial ports alone.
    fn serial_only() -> DiscoveryConfig {
        DiscoveryConfig {
            network: false,
            ..DiscoveryConfig::default()
        }
    }

    /// Returns the first event `pick` accepts, skipping others. Panics if
    /// none arrives within [`WAIT`].
    fn expect<T>(discovery: &Discovery, mut pick: impl FnMut(DiscoveryEvent) -> Option<T>) -> T {
        let deadline = Instant::now() + WAIT;
        loop {
            match discovery.events().recv_deadline(deadline) {
                Ok(event) => {
                    if let Some(found) = pick(event) {
                        return found;
                    }
                }
                Err(error) => panic!("no expected event arrived: {error}"),
            }
        }
    }

    /// Returns the name discovery reports for `url`.
    fn expect_named(discovery: &Discovery, url: &str) -> String {
        expect(discovery, |event| match event {
            DiscoveryEvent::Named { url: named, name } if named == url => Some(name),
            _ => None,
        })
    }

    /// Returns the subdevices discovery reports for `url`, by route.
    fn expect_subdevices(discovery: &Discovery, url: &str) -> Vec<(String, Option<String>)> {
        expect(discovery, |event| match event {
            DiscoveryEvent::Subdevices { url: at, routes } if at == url => Some(
                routes
                    .into_iter()
                    .map(|named| (named.route.to_string(), named.name))
                    .collect(),
            ),
            _ => None,
        })
    }

    /// Each device has a probe task of its own, so a device that is slow to
    /// open delays no other.
    #[test]
    fn devices_are_probed_in_parallel() {
        let device = fixtures::device();
        let proxy = fixtures::proxy(None);
        let ports = Arc::new(Mutex::new(vec![twinleaf(SLOW), twinleaf(&device.url)]));
        let mut backend = backend(&proxy, &ports);
        let (release, held) = crate::chan::bounded::<()>(0);
        let slow_done = Arc::new(AtomicBool::new(false));
        let through = backend.open.clone();
        let done = slow_done.clone();
        backend.open = Arc::new(move |url, timeout| {
            if url != SLOW {
                return through(url, timeout);
            }
            let (held, done) = (held.clone(), done.clone());
            Box::pin(async move {
                let _ = tokio::time::timeout(WAIT, held.recv_async()).await;
                done.store(true, Ordering::SeqCst);
                Err(io::Error::other("the slow device never opened"))
            })
        });
        let discovery = start(serial_only(), backend);

        assert_eq!(expect_named(&discovery, &device.url), NAME);

        assert!(!slow_done.load(Ordering::SeqCst), "the probes ran in turn");
        drop(release);
        drop(discovery);
    }

    /// A port with an unrecognized USB interface is reported but never
    /// opened.
    #[test]
    fn an_unrecognized_port_is_never_opened() {
        let known = fixtures::device();
        let proxy = fixtures::proxy(None);
        let ports = Arc::new(Mutex::new(vec![
            port(FIRST, PortInterface::Unknown(0x1234, 0x5678)),
            twinleaf(&known.url),
        ]));
        let mut backend = backend(&proxy, &ports);
        let opened = Arc::new(Mutex::new(Vec::new()));
        let through = backend.open.clone();
        let record = opened.clone();
        backend.open = Arc::new(move |url, timeout| {
            lock(&record).push(url.clone());
            through(url, timeout)
        });
        let config = DiscoveryConfig {
            include_unknown: true,
            ..serial_only()
        };
        let discovery = start(config, backend);

        expect(&discovery, |event| match event {
            DiscoveryEvent::Added(device) if device.url == FIRST => Some(()),
            _ => None,
        });
        assert_eq!(expect_named(&discovery, &known.url), NAME);
        // Several more listings of the ports.
        thread::sleep(PERIOD * 4);
        drop(discovery);

        assert_eq!(*lock(&opened), std::slice::from_ref(&known.url));
    }

    /// A probe opened by discovery alone closes when discovery stops.
    #[test]
    fn a_probe_only_link_is_released_when_discovery_stops() {
        let device = fixtures::device();
        let proxy = fixtures::proxy(None);
        let ports = Arc::new(Mutex::new(vec![twinleaf(&device.url)]));
        let discovery = start(serial_only(), backend(&proxy, &ports));
        assert_eq!(expect_named(&discovery, &device.url), NAME);
        assert_eq!(proxy.clients().len(), 1);

        drop(discovery);

        wait_until(Duration::from_secs(2), "the probe closed", || {
            proxy.clients().is_empty()
        });
    }

    /// A serial scan that ends while discovery runs on closes its probe
    /// connections.
    #[test]
    fn a_scan_that_ends_closes_its_probes() {
        let device = fixtures::device();
        let proxy = fixtures::proxy(None);
        let ports = Arc::new(Mutex::new(vec![twinleaf(&device.url)]));
        let mut backend = backend(&proxy, &ports);
        let failing = Arc::new(AtomicBool::new(false));
        let (list, fail) = (backend.list.clone(), failing.clone());
        backend.list = Arc::new(move || {
            if fail.load(Ordering::SeqCst) {
                panic!("a test failure to list the ports");
            }
            list()
        });
        let discovery = start(serial_only(), backend);
        assert_eq!(expect_named(&discovery, &device.url), NAME);
        assert_eq!(proxy.clients().len(), 1);

        failing.store(true, Ordering::SeqCst);

        wait_until(Duration::from_secs(2), "the probe closed", || {
            proxy.clients().is_empty()
        });
        drop(discovery);
    }

    /// A port that goes away is reported removed, and its probe connection
    /// closes.
    #[test]
    fn a_port_that_goes_away_is_removed_and_its_probe_closes() {
        let device = fixtures::device();
        let proxy = fixtures::proxy(None);
        let ports = Arc::new(Mutex::new(vec![twinleaf(&device.url)]));
        let discovery = start(serial_only(), backend(&proxy, &ports));
        assert_eq!(expect_named(&discovery, &device.url), NAME);
        assert_eq!(expect_subdevices(&discovery, &device.url), []);

        lock(&ports).clear();

        expect(&discovery, |event| match event {
            DiscoveryEvent::Removed { url } if url == device.url => Some(()),
            _ => None,
        });
        wait_until(Duration::from_secs(2), "the probe closed", || {
            proxy.clients().is_empty()
        });
        let late = discovery.events().try_recv();
        assert!(late.is_err(), "an event came after the removal: {late:?}");
    }

    /// A probe that fails is tried again until it opens, and each try may
    /// take longer to open than the one before.
    #[test]
    fn a_failed_probe_is_tried_again_with_more_time() {
        let device = fixtures::device();
        let proxy = fixtures::proxy(None);
        let ports = Arc::new(Mutex::new(vec![twinleaf(&device.url)]));
        let mut backend = backend(&proxy, &ports);
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let through = backend.open.clone();
        let counted = attempts.clone();
        backend.open = Arc::new(move |url, timeout| {
            let mut attempts = lock(&counted);
            attempts.push(timeout);
            if attempts.len() <= 2 {
                return Box::pin(async { Err(io::Error::other("the device is not up yet")) });
            }
            through(url, timeout)
        });
        let discovery = start(serial_only(), backend);

        assert_eq!(expect_named(&discovery, &device.url), NAME);

        drop(discovery);
        let first = PROBE_TIMEOUT;
        assert_eq!(*lock(&attempts), [first, first * 2, first * 4]);
    }

    /// The probe connection stays open. A subdevice that boots late is
    /// found over it, and subdevices are reported only when they change.
    #[test]
    fn a_late_subdevice_is_found_over_the_same_connection() {
        let child = DeviceRoute::from_hops(&[1]).unwrap();
        let hub = Config {
            layout: vec![DeviceRoute::root(), child],
            ..Config::quiet(1)
        };
        let asks = Arc::new(Asks::default());
        asks.ask(child, "test.silence", &[1]);
        let device = Served::new(hub, Listen::Process, asks.clone()).unwrap();
        let proxy = fixtures::proxy(None);
        let ports = Arc::new(Mutex::new(vec![twinleaf(&device.url)]));
        let discovery = start(serial_only(), backend(&proxy, &ports));
        assert_eq!(expect_subdevices(&discovery, &device.url), []);
        let probes = || {
            proxy
                .clients()
                .iter()
                .map(|client| client.id)
                .collect::<Vec<_>>()
        };
        let probing = probes();
        // Several more checks of the routes, none of them reported.
        thread::sleep(PERIOD * 6);
        while let Ok(event) = discovery.events().try_recv() {
            assert!(
                !matches!(event, DiscoveryEvent::Subdevices { .. }),
                "unchanged subdevices were reported again: {event:?}"
            );
        }

        asks.ask(child, "dev.reboot", &[]);
        let found = expect_subdevices(&discovery, &device.url);

        assert_eq!(found, [("/1".to_string(), Some(NAME.to_string()))]);
        assert_eq!(probes(), probing);
    }

    /// A name is read through the proxy named, as a probe, so the device is
    /// open there but no choice for `auto`.
    #[test]
    fn query_name_via_reads_a_name_through_that_proxy_as_a_probe() {
        let device = fixtures::device();
        let proxy = fixtures::proxy(None);

        let name = query_name_via(&proxy.endpoint(), &device.url, WAIT);

        assert_eq!(name.as_deref(), Some(NAME));
        // With no device attached, auto finds the probed one no choice.
        if attached() == 0 {
            let auto = open_through(&proxy, "auto");
            assert!(auto.is_err(), "a probe made the device a choice for auto");
        }
    }

    /// Nothing answering at the proxy `TWINLEAF_PROXY` names names nothing,
    /// and no proxy is started in its place.
    #[test]
    fn no_name_is_read_where_the_named_proxy_does_not_answer() {
        let _environment = lock(&ENVIRONMENT);
        let dir = tempfile::tempdir().unwrap();
        std::env::set_var("TWINLEAF_TIO", dir.path().join("no-such-tio"));
        std::env::set_var("TWINLEAF_RUNTIME_DIR", dir.path());
        let closed = ClosedPort::new();
        let silent = closed.url();
        std::env::set_var("TWINLEAF_PROXY", &silent);

        let name = query_name("tcp://192.0.2.1", Duration::from_millis(500));

        for variable in ["TWINLEAF_TIO", "TWINLEAF_RUNTIME_DIR", "TWINLEAF_PROXY"] {
            std::env::remove_var(variable);
        }
        assert_eq!(name, None);
        assert!(
            std::fs::read_dir(dir.path()).unwrap().next().is_none(),
            "a proxy was spawned, and logs in {}",
            dir.path().display()
        );
    }

    /// A serial port no test opens.
    const FIRST: &str = "serial:///dev/twinleaf-test-first";

    /// Another serial port no test opens.
    const SECOND: &str = "serial:///dev/twinleaf-test-second";

    /// A backend for a paused clock that lists `ports` and opens probes with
    /// `open`, at the period and retry discovery runs with.
    fn paused_backend(ports: &Ports, open: Opener) -> Backend {
        let ports = ports.clone();
        Backend {
            list: Arc::new(move || lock(&ports).clone()),
            open,
            period: REPROBE_PERIOD,
            retry: RETRY_FIRST,
        }
    }

    /// An opener whose every open fails.
    fn never_opens() -> Opener {
        Arc::new(|_, _| Box::pin(async { Err(io::Error::other("the device is not up yet")) }))
    }

    /// Returns the next event of `discovery`. Panics if none arrives within
    /// [`PAUSED_WAIT`].
    async fn next_event(discovery: &Discovery) -> DiscoveryEvent {
        let next = tokio::time::timeout(PAUSED_WAIT, discovery.events().recv_async()).await;
        next.expect("an event arrives").expect("discovery runs")
    }

    /// Returns the method name and id of the next call `proxy` receives.
    /// Panics if none arrives within [`PAUSED_WAIT`].
    async fn next_call(proxy: &TestProxy) -> (String, u16) {
        let next = tokio::time::timeout(PAUSED_WAIT, proxy.sent.recv_async()).await;
        let packet = next.expect("a call arrives").expect("the session runs");
        let Payload::RpcRequest(request) = packet.payload() else {
            panic!("expected an RPC request, got {:?}", packet.payload());
        };
        let Method::ByName(name) = request.method else {
            panic!("a probe calls by name");
        };
        (
            String::from_utf8_lossy(name).into_owned(),
            request.id.value(),
        )
    }

    /// An opener whose every open succeeds over a session whose socket is a
    /// pair of channels, with its task on `sessions`. Returns the far end of
    /// each session it opens, which keeps the session open.
    fn test_pairs(sessions: Supervisor) -> (Opener, crate::chan::Receiver<TestProxy>) {
        let (opened, proxies) = crate::chan::unbounded();
        let open: Opener = Arc::new(move |_, _| {
            let (session, proxy) = Session::test_pair_on(&sessions);
            let _ = opened.send(proxy);
            Box::pin(async { Ok(Connection::over(session)) })
        });
        (open, proxies)
    }

    /// The serial ports are listed again every period, and a port that
    /// appears or goes is reported at the listing that sees it.
    #[tokio::test(start_paused = true)]
    async fn the_serial_ports_are_listed_every_period() {
        let ports = Arc::new(Mutex::new(vec![twinleaf(FIRST)]));
        let config = DiscoveryConfig {
            probe_names: false,
            ..serial_only()
        };
        let backend = paused_backend(&ports, never_opens());
        let started = tokio::time::Instant::now();
        let discovery = Discovery::start_with(config, backend, &Supervisor::current());
        let event = next_event(&discovery).await;
        assert!(matches!(&event, DiscoveryEvent::Added(device) if device.url == FIRST));

        lock(&ports).push(twinleaf(SECOND));
        let event = next_event(&discovery).await;
        assert!(matches!(&event, DiscoveryEvent::Added(device) if device.url == SECOND));
        assert_took(started.elapsed(), REPROBE_PERIOD, "the second listing");

        lock(&ports).remove(0);
        let event = next_event(&discovery).await;
        assert!(matches!(&event, DiscoveryEvent::Removed { url } if url == FIRST));
        assert_took(started.elapsed(), REPROBE_PERIOD * 2, "the third listing");
        discovery.shutdown_async().await;
    }

    /// A probe that keeps failing waits twice as long before each try, from
    /// the first retry delay up to the longest. Each try may take twice as
    /// long to open, from the probe timeout up to the longest.
    #[tokio::test(start_paused = true)]
    async fn a_failing_probe_backs_off_up_to_the_longest_delay() {
        let ports = Arc::new(Mutex::new(vec![twinleaf(FIRST)]));
        let (tried, tries) = crate::chan::unbounded();
        let open: Opener = Arc::new(move |_, patience| {
            let _ = tried.send((tokio::time::Instant::now(), patience));
            Box::pin(async { Err(io::Error::other("the device is not up yet")) })
        });
        let backend = paused_backend(&ports, open);
        let discovery = Discovery::start_with(serial_only(), backend, &Supervisor::current());

        let ms = Duration::from_millis;
        let expected = [
            (ms(0), PROBE_TIMEOUT),
            (RETRY_FIRST, ms(1000)),
            (ms(1000), ms(2000)),
            (ms(2000), RETRY_MAX),
            (RETRY_MAX, RETRY_MAX),
            (RETRY_MAX, RETRY_MAX),
        ];
        let mut last = None;
        for (index, (delay, patience)) in expected.into_iter().enumerate() {
            let next = tokio::time::timeout(PAUSED_WAIT, tries.recv_async()).await;
            let (at, given) = next.expect("the probe tries again").unwrap();
            if let Some(last) = last {
                assert_took(at - last, delay, format!("the wait before try {index}"));
            }
            assert_eq!(given, patience, "the time try {index} may take");
            last = Some(at);
        }
        discovery.shutdown_async().await;
    }

    /// Each check of a probe connection listens for routes for the route
    /// window, then asks the names it lacks. The next check starts a period
    /// after the last one ended.
    #[tokio::test(start_paused = true)]
    async fn each_check_listens_for_the_route_window_then_waits_a_period() {
        let sessions = Supervisor::current();
        let ports = Arc::new(Mutex::new(vec![twinleaf(FIRST)]));
        let (opened, proxies) = crate::chan::unbounded();
        let open: Opener = Arc::new(move |_, _| {
            let (session, proxy) = Session::test_pair_on(&sessions);
            let _ = opened.send(proxy);
            Box::pin(async { Ok(Connection::over(session)) })
        });
        let backend = paused_backend(&ports, open);
        let discovery = Discovery::start_with(serial_only(), backend, &Supervisor::current());
        assert!(matches!(
            next_event(&discovery).await,
            DiscoveryEvent::Added(_)
        ));
        let next = tokio::time::timeout(PAUSED_WAIT, proxies.recv_async()).await;
        let proxy = next.expect("the probe opens").unwrap();
        let started = tokio::time::Instant::now();

        assert_eq!(next_call(&proxy).await.0, "dev.name");
        let window = ROUTE_DISCOVERY_WINDOW;
        assert_took(started.elapsed(), window, "the first check");
        // Unanswered, the name is missing from the first report.
        let event = next_event(&discovery).await;
        assert!(matches!(&event, DiscoveryEvent::Subdevices { routes, .. } if routes.is_empty()));
        assert_took(
            started.elapsed(),
            window + PROBE_TIMEOUT,
            "the first report",
        );

        let (method, id) = next_call(&proxy).await;
        assert_eq!(method, "dev.name");
        let second = window + PROBE_TIMEOUT + REPROBE_PERIOD + window;
        assert_took(started.elapsed(), second, "the second check");
        proxy.reply(id, b"FAKE", DeviceRoute::root());
        let event = next_event(&discovery).await;
        assert!(matches!(&event, DiscoveryEvent::Named { name, .. } if name == "FAKE"));
        discovery.shutdown_async().await;
    }

    /// Runs `test` on a thread of its own and returns what it returns.
    /// Panics if `test` panics, or does not return within twice [`WAIT`].
    fn on_a_thread<T: Send + 'static>(test: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, returned) = crate::chan::bounded(1);
        let caller = thread::spawn(move || {
            let _ = done.send(test());
        });
        match returned.recv_timeout(WAIT * 2) {
            Ok(value) => value,
            Err(crate::chan::RecvTimeoutError::Timeout) => {
                panic!("the test did not return within {:?}", WAIT * 2)
            }
            Err(crate::chan::RecvTimeoutError::Disconnected) => match caller.join() {
                Err(panic) => std::panic::resume_unwind(panic),
                Ok(()) => unreachable!("the test returned without an answer"),
            },
        }
    }

    /// The tests that run over the system's sockets.
    #[cfg(all(sockets, not(shuttle)))]
    mod sockets {
        use super::*;
        use crate::proxy::tests::fixtures::options;
        use crate::proxy::HostOptions;
        use crate::rt;
        use crate::session::Layout;

        /// A TCP URL on this machine names a proxy, so the name is read through
        /// it, whatever proxy `TWINLEAF_PROXY` names.
        #[test]
        fn a_name_at_a_local_tcp_url_is_read_through_that_proxy() {
            let _environment = lock(&ENVIRONMENT);
            let device = fixtures::device();
            let options = HostOptions {
                default: Some(Layout::single(&device.url)),
                ..options()
            };
            let named = Proxy::host(options).unwrap();
            let closed = ClosedPort::new();
            let silent = closed.url();

            std::env::set_var("TWINLEAF_PROXY", &silent);
            let name = query_name(&named.endpoint(), WAIT);

            std::env::remove_var("TWINLEAF_PROXY");
            assert_eq!(name.as_deref(), Some(NAME));
        }

        /// A session the async entry point starts runs every task on the runtime
        /// it is awaited on, here one of a single thread, and never reaches the
        /// crate's runtime. It lists the serial ports on a blocking thread of
        /// that runtime, reports them as its first events, and probes them.
        #[test]
        fn an_async_session_runs_on_the_runtime_it_is_awaited_on() {
            let device = fixtures::device();
            let url = device.url.clone();
            on_a_thread(move || {
                rt::forbid_crate_runtime();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .thread_name("a test caller")
                    .on_thread_start(rt::forbid_crate_runtime)
                    .build()
                    .unwrap();
                let caller = thread::current().id();
                runtime.block_on(async {
                    let proxy = crate::proxy::host(options()).await.unwrap();
                    let ports = Arc::new(Mutex::new(vec![twinleaf(&url)]));
                    let mut backend = backend(&proxy, &ports);
                    let (listed, listings) = crate::chan::unbounded();
                    let list = backend.list.clone();
                    backend.list = Arc::new(move || {
                        let thread = thread::current();
                        let _ = listed.send((thread.id(), thread.name().map(str::to_string)));
                        list()
                    });

                    let discovery = Discovery::start_async_with(serial_only(), backend).await;

                    let first = discovery.events().try_recv();
                    let reported =
                        matches!(&first, Ok(DiscoveryEvent::Added(found)) if found.url == url);
                    assert!(reported, "the first event is {first:?}");
                    let (lister, named) = listings.try_recv().expect("the ports were listed");
                    assert_ne!(
                        lister, caller,
                        "the ports were listed on the runtime's thread"
                    );
                    assert_eq!(named.as_deref(), Some("a test caller"));
                    let name = async {
                        loop {
                            match discovery.events().recv_async().await {
                                Ok(DiscoveryEvent::Named { name, .. }) => return name,
                                Ok(_) => {}
                                Err(error) => panic!("discovery ended: {error}"),
                            }
                        }
                    };
                    let name = tokio::time::timeout(WAIT, name).await;
                    assert_eq!(name.expect("the name in time"), NAME);
                    discovery.shutdown_async().await;
                    proxy.shutdown_async().await;
                });
            });
        }
    }

    /// The async shutdown returns once every probe has dropped its
    /// connection. A probe holds the opener for as long as it holds its
    /// connection, so once each has dropped it the test alone holds the
    /// opener.
    #[tokio::test(start_paused = true)]
    async fn the_async_shutdown_returns_once_every_probe_dropped_its_connection() {
        let ports = Arc::new(Mutex::new(vec![twinleaf(FIRST), twinleaf(SECOND)]));
        let (open, proxies) = test_pairs(Supervisor::current());
        let held = open.clone();
        let backend = paused_backend(&ports, open);
        let discovery = Discovery::start_async_with(serial_only(), backend).await;
        let mut far_ends = Vec::new();
        for _ in 0..2 {
            let next = tokio::time::timeout(PAUSED_WAIT, proxies.recv_async()).await;
            far_ends.push(next.expect("each probe opens").unwrap());
        }

        discovery.shutdown_async().await;

        assert_eq!(Arc::strong_count(&held), 1, "a probe kept its connection");
    }

    /// Dropping a session the async entry point starts, inside a task of a
    /// runtime of one thread, does not block the task, and the session's
    /// tasks end after the drop.
    #[test]
    fn dropping_an_async_session_does_not_block_its_task() {
        let took = on_a_thread(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let ports = Arc::new(Mutex::new(vec![twinleaf(FIRST)]));
                let (open, proxies) = test_pairs(Supervisor::current());
                let held = open.clone();
                let backend = paused_backend(&ports, open);
                let discovery = Discovery::start_async_with(serial_only(), backend).await;
                let next = tokio::time::timeout(WAIT, proxies.recv_async()).await;
                let _far_end = next.expect("the probe opens").unwrap();

                let dropping = crate::chan::spawn(async move {
                    let started = Instant::now();
                    drop(discovery);
                    started.elapsed()
                });
                let took = dropping.await.expect("the drop returns");

                let ended = async {
                    while Arc::strong_count(&held) > 1 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                };
                let ended = tokio::time::timeout(WAIT, ended).await;
                assert!(ended.is_ok(), "the session's tasks did not end");
                took
            })
        });
        // On a runtime of one thread, a drop that waits waits out the whole
        // STOP_TIMEOUT, as the tasks cannot run during it.
        assert!(took < STOP_TIMEOUT, "the drop blocked for {took:?}");
    }
}
