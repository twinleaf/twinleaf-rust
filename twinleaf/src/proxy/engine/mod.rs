//! The engine of one link, the one place its devices' state is computed, and
//! the one reader of its device's packets.
//!
//! The engine reads what the link's worker hears over a [`Port`] whose
//! queue has no limit, so it loses nothing. That is every packet of the
//! device, the answers to the engine's own calls, and the answer to each
//! request of a client of the link with the mount it is for, all in the
//! order the device sent them. The engine calls `dev.metadata`, loads the
//! RPC table and reads the settings of each device over the port itself.
//! It follows each device's presence from the packets it hears and the
//! link's statuses, and loses a device silent for [`QUIET`], or one a
//! reconnect left connecting that stays silent as long. A device heard again
//! after it was lost has reconnected, just as one whose link reconnected
//! has, and its table is loaded again. It collects the metadata of each
//! device a watch follows, and publishes it once it is complete. It loads
//! the RPC table and keeps the settings of each device it has heard whose
//! table a watch follows, until no watch has followed the table for
//! [`LINGER`]. It keeps all of this in the link's [`Store`], whose receivers
//! and the watches of whose clients start from it, for as long as the link
//! runs.
//!
//! The engine also feeds the link's [`Mounts`], in one step for each thing
//! it hears, in the order the worker heard them. It takes a device's packet
//! into the store, and then puts the packet on the stream of each client's
//! [`Outbox`] whose mount covers its route. Each time it sets a device's
//! metadata it puts the metadata update on the stream of each client whose
//! watch follows that device, in the same step. So a client hears a
//! metadata update ahead of every sample the device sent after the metadata
//! changed. Each time it sets a device's RPC table, at the end of each
//! commit of its settings and at each setting it announces, it puts the
//! update on the urgent queue of each client whose watch follows it, in the
//! same step, and it puts each answer to a client's request on the client's
//! urgent queue in its own step. So a client hears each setting the device
//! announced ahead of each answer the device sent after it, and so too the
//! settings of each commit, once the engine follows them. A commit announced
//! while the table loads or the settings are read reaches the client when
//! that ends, and the answers sent meanwhile go ahead of it.
//!
//! A `dev.metadata` reply fills in only metadata the parser still lacks for
//! a device, so it replaces no record that a sample was sent under, and the
//! client's parser decodes each sample with the record of the sample's own
//! segment. Until a device's metadata is complete the client has none for
//! it, and its parser drops the device's samples.
//!
//! Locks nest in one order. The list of mounts comes first, then a mount's
//! watches, and then the store or an outbox. The engine holds no
//! other lock while it holds the store.

mod metadata;
mod settings;

use super::outbox::{ClientError, Outbox};
use crate::chan::lock;
use crate::data::{MetadataQuery, PacketParser};
use crate::proto::data::METADATA_RPC_METHOD;
use crate::proto::rpc::RpcError;
use crate::proto::{DeviceRoute, RouteError, SessionId};
use crate::rt::{sleep_until_some, BoxFuture};
use crate::session::rpc::{CallError, PendingReply, RpcRegistry, RpcRegistryError};
use crate::session::{call_outcome, pruned, rpc_hash, Calls, Store, DEFAULT_RPC_TIMEOUT};
use crate::session::{LostCause, MetadataState, Presence, RawCallResult, SettingChange, Settings};
use crate::session::{Update, Watch, METADATA, PRESENCE, REGISTRY, SETTINGS};
use crate::tio::packet::{self, LinkStatus, Packet};
use metadata::{Completed, MetadataSchedule};
use settings::{CacheAction, DeviceEvent, SettingsCache, Snapshot, Step, Ticket};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::{poll_fn, Future};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

/// How long a device may be silent before the engine loses it. The link
/// loses the device at its root sooner, as it goes quiet.
const QUIET: Duration = Duration::from_secs(3);

/// How long a tracker waits after its RPC table failed to load before it
/// loads it again, unless the device announces a new table first. It loads
/// it again only once the device is heard after the wait.
const RELOAD_DELAY: Duration = Duration::from_secs(5);

/// How long a tracker keeps a device's table and settings once no watch
/// follows them, so a client that watches again soon finds them current.
#[cfg(not(test))]
const LINGER: Duration = Duration::from_secs(10);
#[cfg(test)]
const LINGER: Duration = Duration::from_millis(500);

/// What the link's worker hands its engine, in the order the worker heard it.
pub(super) enum Heard {
    /// A packet of the device, or the answer to one of the engine's calls.
    Packet(Packet),
    /// The answer to a request of the client of the mount.
    Answer(Arc<Mount>, Packet, Option<String>),
}

/// The engine's port on its link, what the link's worker hands it and where
/// it sends its calls.
pub(super) struct Port {
    pub(super) heard: mpsc::UnboundedReceiver<Heard>,
    pub(super) sent: mpsc::Sender<Packet>,
}

/// Keeps `store` from what arrives over `port`, and feeds `mounts`, until
/// the worker lets the port go. Then ends every receiver of the store and
/// lets every client of `mounts` go.
pub(super) fn serve(
    store: Arc<Mutex<Store>>,
    mounts: Arc<Mounts>,
    port: Port,
) -> impl Future<Output = ()> {
    let engine = Engine::new(&store, &mounts, port);
    async move {
        engine.run().await;
        lock(&store).end_all(None);
        mounts.end();
    }
}

/// The clients' mounts of one link, which the link's engine feeds.
pub(super) struct Mounts {
    /// The link's URL, which names it when a client is let go.
    url: String,
    list: Mutex<MountList>,
}

/// What [`Mounts`] holds behind its lock.
#[derive(Default)]
struct MountList {
    mounts: Vec<Arc<Mount>>,
    /// The last link status the engine took at the root, which says whether
    /// the link has lost its device or given it up.
    status: Option<LinkStatus>,
}

/// One client's mount of a subtree of a link, which the client sees at a
/// prefix of its own. It maps routes between the two, and holds the
/// client's [`Outbox`] and what the client's watches follow through it.
pub(super) struct Mount {
    /// The subtree of the link's device the mount shows.
    source: DeviceRoute,
    /// Where the client sees the subtree.
    prefix: DeviceRoute,
    outbox: Arc<Outbox>,
    /// The link's store, which a watch starts from.
    store: Arc<Mutex<Store>>,
    /// What each watch follows here, by the id of its `proxy.watch`.
    watches: Mutex<BTreeMap<u16, Fed>>,
}

/// What one watch follows through a mount, at its route on the link, and
/// the identity of the table its last announced setting was recorded under.
struct Fed {
    watch: Watch,
    named: Option<Identity>,
}

/// The hash and session of a table, or `None` for no table.
type Identity = Option<(Option<u32>, Option<SessionId>)>;

impl Mount {
    /// Returns the mount of the subtree at `source` that the client of
    /// `outbox` sees at `prefix`, on the link whose store is `store`.
    pub(super) fn new(
        source: DeviceRoute,
        prefix: DeviceRoute,
        outbox: &Arc<Outbox>,
        store: &Arc<Mutex<Store>>,
    ) -> Arc<Mount> {
        Arc::new(Mount {
            source,
            prefix,
            outbox: Arc::clone(outbox),
            store: Arc::clone(store),
            watches: Mutex::default(),
        })
    }

    /// Returns `packet` at the route the client sees, or `None` for a packet
    /// outside the mount or one whose route there would be deeper than a
    /// route can be. A link status whose route is above the subtree concerns
    /// the subtree's root.
    fn shown(&self, packet: &Packet) -> Option<Packet> {
        let mut route = packet.route();
        if packet.link_status().is_some() && self.source.starts_with(&route) {
            route = self.source;
        }
        let Some(shown) = self.to_client(route) else {
            if let Ok(below) = self.source.relative_route(&route) {
                log::warn!("Dropping a packet whose route {below} exceeds the max depth");
            }
            return None;
        };
        Some(packet.with_route(shown))
    }

    /// Returns the route on the link of `route`, a route the client sees, or
    /// `None` if the mount does not show it.
    ///
    /// # Errors
    ///
    /// Returns an error if the route on the link would be deeper than a
    /// route can be.
    pub(super) fn to_device(&self, route: DeviceRoute) -> Option<Result<DeviceRoute, RouteError>> {
        route
            .starts_with(&self.prefix)
            .then(|| route.rerooted(&self.prefix, &self.source))
    }

    /// Returns the route the client sees of `route`, a route on the link, or
    /// `None` if the mount does not show it.
    pub(super) fn to_client(&self, route: DeviceRoute) -> Option<DeviceRoute> {
        route.rerooted(&self.source, &self.prefix).ok()
    }

    /// Returns the subtree on the link that the client sees at or below
    /// `route`, or `None` if the mount shows nothing there. That is the
    /// route's own subtree for a route the mount shows, and the whole mount
    /// for a route above the mount's prefix.
    pub(super) fn subtree_at(&self, route: DeviceRoute) -> Option<DeviceRoute> {
        match self.to_device(route) {
            Some(device) => device.ok(),
            None if self.prefix.starts_with(&route) => Some(self.source),
            None => None,
        }
    }

    /// Queues `packet` ahead of the client's stream, at the route the client
    /// sees, such as the answer to one of its requests.
    pub(super) fn urgent(&self, packet: &Packet) {
        if let Some(shown) = self.shown(packet) {
            self.outbox.urgent(shown);
        }
    }

    /// Has the link's engine queue what `watch` follows, at its route on the
    /// link, for watch `id`, starting with what the store holds now, in
    /// place of what the watch followed here before. A table watch starts
    /// with the table and the settings read with it, and a device watch with
    /// the device's metadata, pending for a device the engine has not
    /// described, and its announced settings from now on. The engine sets
    /// the store before it takes this mount's lock to queue a change, so a
    /// change made while the watch starts comes once or twice, and never not
    /// at all. The client takes a repeat as the same latest value. Samples
    /// queued for the client before the watch starts reach it ahead of its
    /// first metadata update, and its parser drops them for want of
    /// metadata, unless an earlier watch gave it the metadata they were sent
    /// under.
    pub(super) fn watch(&self, id: u16, watch: Watch) {
        let mut watches = lock(&self.watches);
        let mut store = lock(&self.store);
        let route = watch.route;
        let updates: Vec<Update> = match watch.table {
            true => {
                let table = store
                    .value(route, REGISTRY)
                    .map(|table| Update::table(&table));
                let settings = store.value(route, SETTINGS);
                table
                    .into_iter()
                    .chain(settings.map(|settings| Update::settings(&settings)))
                    .collect()
            }
            false => Update::metadata(
                &store
                    .value(route, METADATA)
                    .unwrap_or(MetadataState::Pending),
            )
            .into_iter()
            .collect(),
        };
        store.followed.notify_one();
        drop(store);
        for update in &updates {
            self.outbox.update(id, update);
        }
        watches.insert(id, Fed { watch, named: None });
    }

    /// Stops following what watch `id` follows here.
    pub(super) fn unwatch(&self, id: u16) {
        if lock(&self.watches).remove(&id).is_some() {
            lock(&self.store).followed.notify_one();
        }
    }
}

impl Mounts {
    /// Creates the mounts of the link to `url`, none yet.
    pub(super) fn new(url: &str) -> Arc<Mounts> {
        Arc::new(Mounts {
            url: url.to_string(),
            list: Mutex::default(),
        })
    }

    /// Feeds `mount` the packets of its subtree from now on. A mount added
    /// while the link has lost its device hears so first. The status goes
    /// on the urgent queue, which here keeps device order, as nothing of
    /// this mount is queued on its client's stream yet.
    pub(super) fn add(&self, mount: Arc<Mount>) {
        let mut list = lock(&self.list);
        if list.status == Some(LinkStatus::SensorDisconnected) {
            mount.urgent(&Packet::link(LinkStatus::SensorDisconnected));
        }
        list.mounts.push(mount);
    }

    /// Stops feeding `mount`.
    pub(super) fn remove(&self, mount: &Arc<Mount>) {
        let mut list = lock(&self.list);
        list.mounts.retain(|held| !Arc::ptr_eq(held, mount));
        lock(&mount.store).followed.notify_one();
    }

    /// Returns what the watches of every mount follow.
    fn demand(&self) -> BTreeSet<Watch> {
        let list = lock(&self.list);
        let watches = list.mounts.iter().map(|mount| lock(&mount.watches));
        watches
            .flat_map(|watches| watches.values().map(|fed| fed.watch).collect::<Vec<_>>())
            .collect()
    }

    /// Puts `packet` on the stream of each client whose mount it falls in,
    /// at the route the client sees.
    fn feed(&self, packet: &Packet) {
        let mut list = lock(&self.list);
        let status = packet.link_status();
        if status.is_some() && packet.route().is_empty() {
            list.status = status;
        }
        for mount in &list.mounts {
            if let Some(shown) = mount.shown(packet) {
                mount.outbox.stream(shown);
            }
        }
    }

    /// Queues `update` for each watch that follows `watch`.
    fn update(&self, watch: Watch, update: &Update) {
        let list = lock(&self.list);
        for mount in &list.mounts {
            let watches = lock(&mount.watches);
            let following = watches.iter().filter(|(_, fed)| fed.watch == watch);
            for (id, _) in following {
                mount.outbox.update(*id, update);
            }
        }
    }

    /// Queues `change`, a setting the device at `route` announced, for each
    /// watch that follows the device, after the table it was recorded under
    /// unless that table is the one of the watch's setting before.
    fn change(&self, route: DeviceRoute, change: &SettingChange) {
        let table = change.rpc_registry();
        let identity = table.map(|table| (table.hash, table.session));
        let watch = Watch {
            route,
            table: false,
        };
        let list = lock(&self.list);
        for mount in &list.mounts {
            let mut watches = lock(&mount.watches);
            let following = watches.iter_mut().filter(|(_, fed)| fed.watch == watch);
            for (id, fed) in following {
                if fed.named != Some(identity) {
                    mount.outbox.update(*id, &Update::recorded(table));
                    fed.named = Some(identity);
                }
                mount.outbox.update(*id, &Update::setting(change.clone()));
            }
        }
    }

    /// Lets each client go, as the link ended. The clients hear that the
    /// proxy gave up on the link if the last status was `FailedToReconnect`.
    fn end(&self) {
        let mut list = lock(&self.list);
        let url = self.url.clone();
        let error = match list.status {
            Some(LinkStatus::FailedToReconnect) => ClientError::GaveUp(url),
            _ => ClientError::LinkEnded(url),
        };
        for mount in list.mounts.drain(..) {
            mount.outbox.end(error.clone());
        }
    }
}

/// The engine's state, besides what it keeps in the store.
struct Engine {
    store: Arc<Mutex<Store>>,
    /// The clients the engine feeds.
    mounts: Arc<Mounts>,
    inlet: mpsc::UnboundedReceiver<Heard>,
    /// Where the engine sends its calls, and the calls in flight there.
    port: mpsc::Sender<Packet>,
    calls: Calls<Asker>,
    /// The calls of the table loads, which the engine sends for them.
    table_calls: (
        crate::chan::Sender<TableCall>,
        crate::chan::Receiver<TableCall>,
    ),
    parser: PacketParser,
    schedule: MetadataSchedule,
    /// When each device alive or connecting was last heard, or set
    /// connecting.
    heard: BTreeMap<DeviceRoute, Instant>,
    /// What the store's receivers and the mounts' watches follow, as they
    /// last said.
    demand: BTreeSet<Watch>,
    /// The tracker of each device whose RPC table a watch follows.
    trackers: BTreeMap<DeviceRoute, Tracker>,
}

/// Who asked one of the engine's calls, and takes its outcome.
enum Asker {
    Metadata(MetadataQuery),
    /// A table load, which awaits the outcome.
    Table(crate::chan::Sender<RawCallResult>),
    /// The snapshot of the settings of the device at the route.
    Snapshot(DeviceRoute, Ticket),
}

/// A call a table load asks the engine to send.
struct TableCall {
    route: DeviceRoute,
    name: String,
    args: Vec<u8>,
    resolve: crate::chan::Sender<RawCallResult>,
}

/// The engine's hold on the RPC table and settings of one device, with the
/// events that came while it held them back, which it takes in order after.
struct Tracker {
    /// Since when no watch has followed the device's table.
    unwatched: Option<Instant>,
    state: Tracking,
    held: VecDeque<DeviceEvent>,
    /// The number of the device's latest numbered announcement or heartbeat.
    newest: Option<u32>,
    /// Whether it has published settings, which a client may show until it publishes the next.
    shown: bool,
    /// The replies to clients that wait for the settings to cover what came before them.
    replies: VecDeque<Reply>,
}

/// A reply to a client's call by `name`, which waits until the settings cover announcement `need`
/// or fails at `deadline`.
struct Reply {
    mount: Arc<Mount>,
    answer: Packet,
    id: u16,
    name: Option<String>,
    need: Option<u32>,
    deadline: Instant,
}

impl Reply {
    /// Fails the call, whose outcome is unknown.
    fn fail(self) {
        let route = self.answer.route();
        self.mount
            .urgent(&Packet::rpc_error(self.id, RpcError::Timeout, route));
    }
}

/// Where a [`Tracker`] is.
enum Tracking {
    /// The table loads, in a load that started in the epoch `started`.
    Loading {
        load: BoxFuture<'static, Result<RpcRegistry, RpcRegistryError>>,
        started: u64,
    },
    /// The table is loaded and the settings kept, by a snapshot while one
    /// is taken.
    Loaded {
        registry: Arc<RpcRegistry>,
        cache: SettingsCache,
        snapshot: Option<Box<Snapshot>>,
    },
    /// The table failed to load, and loads again once a new table is
    /// announced, or once the device is heard after `until`.
    Failed { until: Instant },
}

impl Tracker {
    /// Whether it holds back the device's events, as its table loads or a
    /// snapshot is taken.
    fn holds(&self) -> bool {
        match self.state {
            Tracking::Loading { .. }
            | Tracking::Loaded {
                snapshot: Some(_), ..
            } => true,
            Tracking::Loaded { snapshot: None, .. } | Tracking::Failed { .. } => false,
        }
    }

    /// Whether the settings it publishes are settled, as of announcement `need` or later if one is
    /// named, or its table failed to load.
    fn covers(&self, need: Option<u32>) -> bool {
        match &self.state {
            Tracking::Loaded {
                cache,
                snapshot: None,
                ..
            } => need.is_none_or(|need| cache.covers(need)),
            Tracking::Loaded {
                snapshot: Some(_), ..
            }
            | Tracking::Loading { .. } => false,
            Tracking::Failed { .. } => true,
        }
    }
}

impl Calls<Asker> {
    /// Sends the call of `name` with `args` at `route` that `asker` asks on
    /// `port`, and keeps it until its answer or [`DEFAULT_RPC_TIMEOUT`]
    /// later. Returns `asker` and why if the call was not sent.
    fn ask(
        &mut self,
        port: &mpsc::Sender<Packet>,
        route: DeviceRoute,
        name: &str,
        args: &[u8],
        asker: Asker,
    ) -> Result<(), (Asker, CallError)> {
        let Ok(request) = Packet::rpc_request(name, args, 0, route) else {
            return Err((asker, CallError::RequestNotSubmitted));
        };
        let deadline = Instant::now() + DEFAULT_RPC_TIMEOUT;
        self.send(&request, deadline, asker, |request| {
            port.try_send(request).map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => CallError::RequestNotSubmitted,
                mpsc::error::TrySendError::Closed(_) => CallError::ResponseLost,
            })
        })
    }

    /// Drops each read of the snapshot of `route` in flight, so its answer
    /// reaches no later snapshot.
    fn forget_snapshot(&mut self, route: DeviceRoute) {
        self.retain(|asker| !matches!(asker, Asker::Snapshot(of, _) if *of == route));
    }
}

impl Engine {
    /// Returns the engine of the link that `port` reaches, which keeps
    /// `store` and feeds `mounts`.
    fn new(store: &Arc<Mutex<Store>>, mounts: &Arc<Mounts>, port: Port) -> Engine {
        lock(store).list(DeviceRoute::root(), []);
        Engine {
            store: Arc::clone(store),
            mounts: Arc::clone(mounts),
            inlet: port.heard,
            port: port.sent,
            calls: Calls::new(),
            table_calls: crate::chan::unbounded(),
            parser: PacketParser::new(false),
            schedule: MetadataSchedule::default(),
            heard: BTreeMap::new(),
            demand: BTreeSet::new(),
            trackers: BTreeMap::new(),
        }
    }

    /// Runs until the worker lets the port go.
    async fn run(mut self) {
        let store = Arc::clone(&self.store);
        let followed = Arc::clone(&lock(&self.store).followed);
        loop {
            let wake = self.next_wake();
            tokio::select! {
                biased;
                () = followed.notified() => self.follow_demand(),
                () = pruned(|cx| lock(&store).prune_gone(cx)) => self.follow_demand(),
                Ok(call) = self.table_calls.1.recv_async() => {
                    let TableCall { route, name, args, resolve } = call;
                    self.ask(route, &name, &args, Asker::Table(resolve));
                }
                (route, loaded) = poll_fn(|cx| poll_loads(&mut self.trackers, cx)) => {
                    self.loaded(route, loaded);
                }
                heard = self.inlet.recv() => {
                    let Some(first) = heard else { return };
                    self.take_inlet(first);
                }
                () = sleep_until_some(wake) => self.expire(),
            }
            self.discover();
        }
    }

    /// Returns the earliest moment the engine has work that no packet
    /// brings, which is the deadline of a call, a metadata retry of a route
    /// it asks, a device going quiet, or the end of a tracker's linger. A
    /// retry of a route the engine does not ask is never due, so it sets no
    /// wake.
    fn next_wake(&self) -> Option<Instant> {
        let replies = self
            .trackers
            .values()
            .filter_map(|tracker| tracker.replies.front());
        let deadline = (self.calls.next_deadline().into_iter())
            .chain(replies.map(|reply| reply.deadline))
            .min();
        let retry = self.schedule.next_retry(asked(&self.heard, &self.demand));
        let quiet = self.heard.values().map(|at| *at + QUIET).min();
        let unwatched = self
            .trackers
            .values()
            .filter_map(|tracker| tracker.unwatched);
        let linger = unwatched.min().map(|since| since + LINGER);
        [deadline, retry, quiet, linger].into_iter().flatten().min()
    }

    /// Fails each call and held reply whose deadline has come, loses each device gone quiet, and
    /// stops each tracker whose linger ended.
    fn expire(&mut self) {
        let now = Instant::now();
        for asker in self.calls.expire(now) {
            self.complete(asker, Err(CallError::Timeout));
        }
        for tracker in self.trackers.values_mut() {
            let due = (tracker.replies.iter()).take_while(|reply| reply.deadline <= now);
            let due = due.count();
            tracker.replies.drain(..due).for_each(Reply::fail);
        }
        self.lose_quiet();
        self.stop_unwatched();
    }

    /// Takes `first` and what else the inlet holds now, in order.
    fn take_inlet(&mut self, first: Heard) {
        let held = self.inlet.len();
        let held: Vec<Heard> = std::iter::from_fn(|| self.inlet.try_recv().ok())
            .take(held)
            .collect();
        for heard in std::iter::once(first).chain(held) {
            self.take_heard(heard);
        }
    }

    /// Takes one thing the worker heard. Puts an answer to a client's
    /// request on the client's urgent queue, hands an answer to one of the
    /// engine's calls to who asked it, and takes any other packet into the
    /// store and then feeds it to the mounts.
    fn take_heard(&mut self, heard: Heard) {
        let packet = match heard {
            Heard::Answer(mount, answer, name) => return self.answer(mount, answer, name),
            Heard::Packet(packet) => packet,
        };
        let Some((id, outcome)) = call_outcome(&packet) else {
            self.take(&packet);
            return self.mounts.feed(&packet);
        };
        match self.calls.answer(id) {
            Some(asker) => self.complete(asker, outcome),
            None => log::debug!("dropping a reply to {id}, which no call of the engine waits for"),
        }
    }

    /// Puts `answer`, to the client of `mount`'s call by `name`, on the client's urgent queue, or
    /// holds a reply while the settings its client sees of the device do not cover what came
    /// before it.
    fn answer(&mut self, mount: Arc<Mount>, answer: Packet, name: Option<String>) {
        let packet::Payload::RpcReply(reply) = answer.payload() else {
            return mount.urgent(&answer);
        };
        let (id, route) = (reply.req_id.value(), answer.route());
        let tracker = (self.trackers.get_mut(&route))
            .filter(|tracker| tracker.shown && !tracker.covers(tracker.newest));
        let Some(tracker) = tracker else {
            return mount.urgent(&answer);
        };
        let (need, deadline) = (tracker.newest, Instant::now() + DEFAULT_RPC_TIMEOUT);
        tracker.replies.push_back(Reply {
            mount,
            answer,
            id,
            name,
            need,
            deadline,
        });
    }

    /// Sends the call of `name` with `args` at `route` that `asker` asks, or
    /// hands it why the call was not sent.
    fn ask(&mut self, route: DeviceRoute, name: &str, args: &[u8], asker: Asker) {
        if let Err((asker, error)) = self.calls.ask(&self.port, route, name, args, asker) {
            self.complete(asker, Err(error));
        }
    }

    /// Hands `outcome`, the outcome of one of the engine's calls, to
    /// `asker`, who asked it.
    fn complete(&mut self, asker: Asker, outcome: RawCallResult) {
        match asker {
            Asker::Metadata(query) => {
                let route = query.route;
                match self.schedule.complete(&mut self.parser, query, outcome) {
                    Completed::Applied => self.publish_metadata(route),
                    Completed::Unsupported => self.set_metadata(route, MetadataState::Unsupported),
                    Completed::BackedOff => {}
                }
            }
            Asker::Table(resolve) => {
                let _ = resolve.send(outcome);
            }
            Asker::Snapshot(route, ticket) => {
                let Some(snapshot) = self.snapshot_of(route) else {
                    return;
                };
                snapshot.answer(ticket, outcome);
                self.take_snapshot(route);
            }
        }
    }

    /// Returns the snapshot taken of the settings of the device at `route`,
    /// if one is.
    fn snapshot_of(&mut self, route: DeviceRoute) -> Option<&mut Snapshot> {
        match &mut self.trackers.get_mut(&route)?.state {
            Tracking::Loaded { snapshot, .. } => snapshot.as_deref_mut(),
            Tracking::Loading { .. } | Tracking::Failed { .. } => None,
        }
    }

    /// Starts tracking each table a watch now follows of a device heard, and
    /// notes since when no watch follows the table of each other tracker.
    fn follow_demand(&mut self) {
        let watched = self.mounts.demand();
        let mut store = lock(&self.store);
        self.demand = store.demand().into_iter().chain(watched).collect();
        let now = Instant::now();
        for (route, tracker) in &mut self.trackers {
            match self.demand.contains(&Watch {
                route: *route,
                table: true,
            }) {
                true => tracker.unwatched = None,
                false => tracker.unwatched = tracker.unwatched.or(Some(now)),
            }
        }
        let wanted: Vec<_> = self
            .demand
            .iter()
            .filter(|watch| watch.table && store.routes().contains(&watch.route))
            .filter(|watch| !self.trackers.contains_key(&watch.route))
            .map(|watch| watch.route)
            .collect();
        drop(store);
        for route in wanted {
            let state = self.loading(route);
            let (held, replies) = (VecDeque::new(), VecDeque::new());
            self.trackers.insert(
                route,
                Tracker {
                    unwatched: None,
                    state,
                    held,
                    newest: None,
                    shown: false,
                    replies,
                },
            );
        }
    }

    /// Stops each tracker whose table no watch has followed for [`LINGER`],
    /// and drops the table and settings it kept, which no one keeps current
    /// after.
    fn stop_unwatched(&mut self) {
        let now = Instant::now();
        let lingered =
            |tracker: &Tracker| tracker.unwatched.is_some_and(|since| since + LINGER <= now);
        let (stopped, kept): (BTreeMap<_, _>, _) = std::mem::take(&mut self.trackers)
            .into_iter()
            .partition(|(_, tracker)| lingered(tracker));
        self.trackers = kept;
        let mut store = lock(&self.store);
        for (route, tracker) in stopped {
            tracker.replies.into_iter().for_each(Reply::fail);
            self.calls.forget_snapshot(route);
            store.clear(Watch { route, table: true });
        }
    }

    /// Returns the tracking of a new load of the table of the device at
    /// `route`, whose calls the engine sends.
    fn loading(&self, route: DeviceRoute) -> Tracking {
        let started = lock(&self.store).epoch(route);
        let calls = self.table_calls.0.clone();
        let load = RpcRegistry::load_with(move |name, args| {
            let (resolve, reply) = crate::chan::bounded(1);
            let (name, args) = (name.to_string(), args.to_vec());
            let _ = calls.send(TableCall {
                route,
                name,
                args,
                resolve,
            });
            PendingReply { reply }
        });
        Tracking::Loading {
            load: Box::pin(load),
            started,
        }
    }

    /// Loads the table of the device at `route` again, as its tracker's is
    /// out of date. A snapshot under way is dropped.
    fn load(&mut self, route: DeviceRoute) {
        self.calls.forget_snapshot(route);
        let state = self.loading(route);
        if let Some(tracker) = self.trackers.get_mut(&route) {
            tracker.state = state;
        }
    }

    /// Takes the table that the load of the device at `route` read, or why
    /// it failed. Sets it in the store and queues it for each watch that
    /// follows it. A load that started before the device last reconnected
    /// puts no table in force, and the table loads again. A table in force
    /// starts a snapshot of the settings, and one that failed waits to load
    /// again.
    fn loaded(&mut self, route: DeviceRoute, loaded: Result<RpcRegistry, RpcRegistryError>) {
        let Some(Tracker {
            state: Tracking::Loading { started, .. },
            ..
        }) = self.trackers.get(&route)
        else {
            return;
        };
        let registry = loaded.map(Arc::new);
        let mut store = lock(&self.store);
        store.set_loaded(route, registry.clone(), *started);
        let restarted = store.restarted(route);
        if restarted {
            store.reconnect(route);
        }
        drop(store);
        self.mounts
            .update(Watch { route, table: true }, &Update::table(&registry));
        if restarted {
            return self.load(route);
        }
        let Some(tracker) = self.trackers.get_mut(&route) else {
            return;
        };
        match registry {
            Ok(registry) => {
                let (cache, snapshot) = (SettingsCache::new(&registry), None);
                tracker.state = Tracking::Loaded {
                    registry,
                    cache,
                    snapshot,
                };
                self.start_snapshot(route);
            }
            Err(error) => {
                log::warn!("could not load the RPC table of {route}: {error}");
                let until = Instant::now() + RELOAD_DELAY;
                tracker.state = Tracking::Failed { until };
                self.deliver(route);
                self.release(route);
            }
        }
    }

    /// Hands a fact about the device at `route` to its tracker, if it has
    /// one. A tracker that holds back events takes it later.
    fn tell(&mut self, route: DeviceRoute, event: DeviceEvent) {
        let Some(tracker) = self.trackers.get_mut(&route) else {
            return;
        };
        let (registry, cache) = match &mut tracker.state {
            Tracking::Loading { .. }
            | Tracking::Loaded {
                snapshot: Some(_), ..
            } => {
                return tracker.held.push_back(event);
            }
            Tracking::Failed { until } => {
                let due = matches!(event, DeviceEvent::NewHash(_)) || *until <= Instant::now();
                return if due {
                    self.load(route)
                };
            }
            Tracking::Loaded {
                registry,
                cache,
                snapshot: None,
            } => (registry, cache),
        };
        let stale = match &event {
            DeviceEvent::NewHash(None) => true,
            DeviceEvent::NewHash(Some(hash)) => Some(*hash) != registry.hash,
            DeviceEvent::Heartbeat { .. } | DeviceEvent::Setting { .. } => false,
        };
        if stale {
            return self.load(route);
        }
        let before = cache.version();
        match cache.observe(&event) {
            CacheAction::Keep if cache.version() == before => self.deliver(route),
            CacheAction::Keep => self.publish(route),
            CacheAction::Snapshot => self.start_snapshot(route),
        }
    }

    /// Takes the events held back for the device at `route`, in order, until
    /// its tracker holds them back again.
    fn release(&mut self, route: DeviceRoute) {
        while let Some(event) = (self.trackers.get_mut(&route))
            .filter(|tracker| !tracker.holds())
            .and_then(|tracker| tracker.held.pop_front())
        {
            self.tell(route, event);
        }
    }

    /// Starts a snapshot of the settings of the device at `route`, or
    /// publishes them at once for a device whose cache holds nothing.
    fn start_snapshot(&mut self, route: DeviceRoute) {
        let Some(Tracker {
            state: Tracking::Loaded {
                cache, snapshot, ..
            },
            ..
        }) = self.trackers.get_mut(&route)
        else {
            return;
        };
        *snapshot = cache.snapshot().map(Box::new);
        match snapshot {
            Some(_) => self.take_snapshot(route),
            None => {
                self.publish(route);
                self.release(route);
            }
        }
    }

    /// Sends each read the snapshot of the device at `route` asks for, until
    /// it waits or ends. Once it ends, settles the cache with what it read,
    /// or logs why it failed and leaves the cache to ask for another at the
    /// next heartbeat, then publishes the settings and takes the events held
    /// back meanwhile.
    fn take_snapshot(&mut self, route: DeviceRoute) {
        let Some(Tracker {
            state:
                Tracking::Loaded {
                    cache,
                    snapshot: taking @ Some(_),
                    ..
                },
            ..
        }) = self.trackers.get_mut(&route)
        else {
            return;
        };
        let taken = loop {
            let snapshot = taking.as_mut().expect("the snapshot is taken");
            match snapshot.poll() {
                Step::Read(ticket, name) => {
                    let asker = Asker::Snapshot(route, ticket);
                    if let Err((_, error)) = self.calls.ask(&self.port, route, &name, &[], asker) {
                        snapshot.answer(ticket, Err(error));
                    }
                }
                Step::Wait => return,
                Step::Done(taken) => break taken,
            }
        };
        *taking = None;
        match taken {
            Ok(settled) => cache.settle(settled),
            Err(error) => log::warn!("could not read the settings of {route}: {error}"),
        }
        self.calls.forget_snapshot(route);
        self.publish(route);
        self.release(route);
    }

    /// Puts the settings the tracker of the device at `route` holds in the
    /// store, and queues them for each watch that follows its table, in
    /// place of settings queued for the watch that it has not taken.
    fn publish(&mut self, route: DeviceRoute) {
        let Some(Tracker {
            state: Tracking::Loaded {
                registry, cache, ..
            },
            shown,
            ..
        }) = self.trackers.get_mut(&route)
        else {
            return;
        };
        *shown = true;
        let values = cache.values().clone();
        let settings = Arc::new(Settings::new(Arc::clone(registry), cache.version(), values));
        lock(&self.store).set_settings(route, Arc::clone(&settings));
        self.mounts
            .update(Watch { route, table: true }, &Update::settings(&settings));
        self.deliver(route);
    }

    /// Puts each reply held for the device at `route` that its settings now cover on its client's
    /// urgent queue, in order, carrying the settings' value of the entry it called.
    fn deliver(&mut self, route: DeviceRoute) {
        let Some(tracker) = self.trackers.get_mut(&route) else {
            return;
        };
        let covered = (tracker.replies.iter())
            .take_while(|reply| tracker.covers(reply.need))
            .count();
        let values = match &tracker.state {
            Tracking::Loaded { cache, .. } => Some(cache.values()),
            Tracking::Loading { .. } | Tracking::Failed { .. } => None,
        };
        for reply in tracker.replies.drain(..covered) {
            let value = (reply.name.as_ref()).and_then(|name| values?.get(name));
            let held = value.and_then(|value| Packet::rpc_reply(reply.id, value, route).ok());
            reply.mount.urgent(held.as_ref().unwrap_or(&reply.answer));
        }
    }

    /// Takes one packet the link delivered into the store.
    fn take(&mut self, packet: &Packet) {
        let route = packet.route();
        if let Some(status) = packet.link_status() {
            return self.apply_status(route, status);
        }
        self.heard.insert(route, Instant::now());
        let shared = Arc::clone(&self.store);
        let mut store = lock(&shared);
        let new = !store.routes().contains(&route);
        if new {
            store.list(DeviceRoute::root(), [route]);
        }
        let epoch = store.epoch(route);
        let held = match store.value(route, PRESENCE) {
            Some(Presence::Alive { session }) => Some(session),
            Some(Presence::Lost { .. }) => {
                self.reconnect(&mut store, route);
                None
            }
            _ => None,
        };
        let session = match packet.payload() {
            packet::Payload::Heartbeat(beat) => beat.session().or(held.flatten()),
            _ => held.flatten(),
        };
        if held != Some(session) {
            store.set(route, PRESENCE, Presence::Alive { session });
        }
        let restarted = held.flatten().is_some_and(|known| session != Some(known));
        if restarted || store.restarted(route) {
            self.reconnect(&mut store, route);
        }
        let reconnected = store.epoch(route) != epoch;
        drop(store);
        if new {
            self.follow_demand();
        }
        if let Some(tracker) = self.trackers.get_mut(&route) {
            if reconnected {
                tracker.replies.drain(..).for_each(Reply::fail);
            }
            let numbered = match packet.payload() {
                packet::Payload::Heartbeat(beat) => beat.settings(),
                packet::Payload::Setting(setting) => setting.seq,
                _ => None,
            };
            tracker.newest = numbered.or(tracker.newest.filter(|_| !reconnected));
        }
        if reconnected {
            self.tell(route, DeviceEvent::NewHash(None));
        }
        match packet.payload() {
            packet::Payload::Heartbeat(beat) => self.tell(
                route,
                DeviceEvent::Heartbeat {
                    session_id: beat.session(),
                    settings: beat.settings(),
                },
            ),
            packet::Payload::Setting(setting) => {
                if let Some(hash) = rpc_hash(setting.name, setting.reply) {
                    self.tell(route, DeviceEvent::NewHash(Some(hash)));
                }
                if let Some(name) = setting.name_str() {
                    let mut store = lock(&self.store);
                    let (seq, reply) = (setting.seq, setting.reply.to_vec());
                    let change = store.record_change(route, name.to_string(), seq, reply);
                    drop(store);
                    self.mounts.change(route, &change);
                    let ends = setting.ends;
                    self.tell(route, DeviceEvent::Setting { change, ends });
                }
            }
            packet::Payload::Samples(_) => return,
            _ => {}
        }
        if let Err(error) = self.parser.push_packet(packet) {
            log::debug!("the engine dropped an invalid packet: {error}");
        }
        while self.parser.pop_batch().is_some() {}
        self.publish_metadata(route);
    }

    /// Applies a link's status to the subtree it concerns. A device it loses
    /// has the status as the cause in its lost presence. A device it sets
    /// connecting is lost unless it speaks within [`QUIET`].
    fn apply_status(&mut self, subtree: DeviceRoute, status: LinkStatus) {
        let cause = LostCause::from_status(status);
        if cause.is_none() && status != LinkStatus::SensorReconnected {
            return;
        }
        let since = Instant::now().into_std();
        self.heard.retain(|route, _| !route.starts_with(&subtree));
        let forget = status.forgets_device();
        if forget {
            self.parser.reset_subtree(subtree);
            self.schedule.forget(subtree);
        }
        // A device a receiver follows that was not heard yet goes with its
        // link too.
        let shared = Arc::clone(&self.store);
        let mut store = lock(&shared);
        let followed = self.demand.iter().map(|watch| &watch.route);
        let served: BTreeSet<_> = store
            .routes()
            .iter()
            .chain(followed)
            .filter(|route| route.starts_with(&subtree))
            .copied()
            .collect();
        for &route in &served {
            match cause {
                Some(_) => store.lose(route, since, cause),
                None => store.set(route, PRESENCE, Presence::Connecting),
            }
            if cause.is_none() {
                self.reconnect(&mut store, route);
            }
        }
        drop(store);
        for &route in &served {
            if forget {
                self.set_metadata(route, MetadataState::Pending);
            }
            if cause.is_none() {
                self.tell(route, DeviceEvent::NewHash(None));
            }
        }
    }

    /// Takes the device at `route` as reconnected, as its link reconnected,
    /// it was heard again after it was lost or it restarted. A reconnected
    /// device may run
    /// another table, so `store` holds its table out of force until the
    /// tracker loads it again, and the engine loses the device unless it
    /// speaks within [`QUIET`].
    fn reconnect(&mut self, store: &mut Store, route: DeviceRoute) {
        self.heard.insert(route, Instant::now());
        store.reconnect(route);
    }

    /// Loses each device silent for [`QUIET`], with that as the cause in its
    /// lost presence.
    fn lose_quiet(&mut self) {
        let now = Instant::now();
        let mut store = lock(&self.store);
        let cause = Some(LostCause::Quiet);
        self.heard.retain(|route, at| {
            let heard = *at + QUIET > now;
            if !heard {
                let since = now.into_std();
                store.set(*route, PRESENCE, Presence::Lost { since, cause });
            }
            heard
        });
    }

    /// Publishes the metadata of `route` if it is complete and a revision
    /// not yet published. Metadata that is not complete is not published, so
    /// a client has none of the device's metadata until then.
    fn publish_metadata(&mut self, route: DeviceRoute) {
        let Some((first, snapshot)) = self.parser.revised_metadata(route) else {
            return;
        };
        if first && !snapshot.device().declares_protocol() {
            log::warn!(
                "the device at {route} runs deprecated C firmware, which Twinleaf is porting to \
                 Rust. Its stops and starts read as lost data. Ask Twinleaf for its Rust firmware."
            );
        }
        self.set_metadata(route, MetadataState::Ready(snapshot));
    }

    /// Sets the metadata of the device at `route` in the store, and puts its
    /// update on the stream of each client that follows it, ahead of every
    /// packet the engine takes after.
    fn set_metadata(&mut self, route: DeviceRoute, state: MetadataState) {
        lock(&self.store).set(route, METADATA, state.clone());
        if let Some(update) = Update::metadata(&state) {
            self.mounts.update(
                Watch {
                    route,
                    table: false,
                },
                &update,
            );
        }
    }

    /// Asks each device the engine asks that is due for whatever metadata
    /// the parser still wants.
    fn discover(&mut self) {
        let asked = asked(&self.heard, &self.demand);
        let due = self.schedule.due(asked, Instant::now());
        for route in due {
            for query in self.schedule.queries(&mut self.parser, route) {
                let args = query.args();
                self.ask(route, METADATA_RPC_METHOD, &args, Asker::Metadata(query));
            }
        }
    }
}

/// Returns each route the engine asks for metadata, given when each device
/// was `heard` and the `demand` of the store's receivers and the mounts'
/// watches. That is each device heard that one of them follows.
/// [`Engine::discover`] asks these routes and [`Engine::next_wake`] wakes
/// for their retries alone. A route that is not asked, as its device was
/// lost or nothing follows it, keeps its backoff, and sets no wake until it is asked again.
fn asked<'a>(
    heard: &'a BTreeMap<DeviceRoute, Instant>,
    demand: &'a BTreeSet<Watch>,
) -> impl Iterator<Item = DeviceRoute> + 'a {
    let followed = |route: &DeviceRoute| demand.iter().any(|watch| watch.route == *route);
    heard.keys().copied().filter(followed)
}

/// Polls the table load of each tracker that loads, and returns the route
/// and outcome of one that finished.
fn poll_loads(
    trackers: &mut BTreeMap<DeviceRoute, Tracker>,
    cx: &mut Context<'_>,
) -> Poll<(DeviceRoute, Result<RpcRegistry, RpcRegistryError>)> {
    let finished = trackers
        .iter_mut()
        .find_map(|(route, tracker)| match &mut tracker.state {
            Tracking::Loading { load, .. } => match load.as_mut().poll(cx) {
                Poll::Ready(loaded) => Some((*route, loaded)),
                Poll::Pending => None,
            },
            Tracking::Loaded { .. } | Tracking::Failed { .. } => None,
        });
    finished.map_or(Poll::Pending, Poll::Ready)
}

#[cfg(test)]
mod tests;
