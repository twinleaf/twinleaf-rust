//! The engine of one link, the one place its devices' state is computed, and
//! the one reader of its device's packets.
//!
//! The link's task owns the engine and hands it every packet of the device,
//! the outcome of each of the engine's own requests, what each client of the
//! link watches, and the answer to each client's request, all in the order
//! they come. The engine puts what it asks of the devices on a queue of
//! [`Request`]s, which the task sends. It calls `dev.metadata`, loads the RPC
//! table and reads the settings of each device itself. A table loads in a
//! task of its own, as the load reads and writes a file.
//! It follows each device's presence from the packets it hears and the
//! link's statuses, and loses a device silent for [`QUIET`], or one a
//! reconnect left connecting that stays silent as long. A device heard again
//! after it was lost has reconnected, just as one whose link reconnected
//! has, and its table is loaded again. It collects the metadata of each
//! device a watch follows, and publishes it once it is complete. It loads
//! the RPC table and keeps the settings of each device it has heard whose
//! table a watch follows, until no watch has followed the table for
//! [`LINGER`]. No one else holds any of this, and a client hears it through
//! its watches alone.
//!
//! The engine holds the clients' [`Mount`]s, by the number of each client's
//! port, and feeds them in one step for each thing it hears, in the order
//! the device sent them. It takes a device's packet, and then puts the packet
//! on the stream of each client's
//! [`Outbox`](crate::proxy::outbox::Outbox) whose mount covers its route.
//! Each time it sets a device's
//! metadata it puts the metadata update on the stream of each client whose
//! watch follows that device, in the same step. So a client hears a
//! metadata update ahead of every sample the device sent after the metadata
//! changed. Each time it sets a device's presence or RPC table, at each new
//! route it hears, at the end of each commit of a device's settings and at
//! each setting a device announces, it puts the
//! update on the urgent queue of each client whose watch follows it, in the
//! same step, and it puts each answer to a client's request on the client's
//! urgent queue in its own step. So a client hears each setting the device
//! announced ahead of each answer the device sent after it, and so too the
//! settings of each commit, once the engine follows them. A commit announced
//! while the table loads or the settings are read reaches the client when
//! that ends. A reply sent meanwhile waits for it if the engine has published
//! settings of the device before, and goes ahead of it otherwise.
//!
//! A `dev.metadata` reply fills in only metadata the parser still lacks for
//! a device, so it replaces no record that a sample was sent under, and the
//! client's parser decodes each sample with the record of the sample's own
//! segment. Until a device's metadata is complete the client has none for
//! it, and its parser drops the device's samples.

mod metadata;
mod mounts;
mod settings;
mod shared;
mod tracker;

use super::outbox::ClientError;
use crate::data::PacketParser;
use crate::proto::data::METADATA_RPC_METHOD;
use crate::proto::{DeviceRoute, SessionId};
use crate::rt::{sleep_until_some, Supervisor};
use crate::session::rpc::{CallError, RpcRegistry, RpcRegistryError};
use crate::session::{LostCause, MetadataState, Presence, RawCallResult, SettingChange};
use crate::session::{Update, Watch};
use crate::tio::packet::{self, LinkStatus, Packet};
use metadata::{Completed, Schedule};
pub(super) use mounts::{Follow, ListPart, Mount, Place};
use settings::DeviceEvent;
use shared::Shared;
pub(super) use shared::{Asker, Request};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::Instant;
use tracker::Tracker;

/// How long a device may be silent before the engine loses it. The link
/// loses the device at its root sooner, as it goes quiet.
const QUIET: Duration = Duration::from_secs(3);

/// How long a tracker keeps a device's table and settings once no watch
/// follows them, so a client that watches again soon finds them current.
#[cfg(not(test))]
const LINGER: Duration = Duration::from_secs(10);
#[cfg(test)]
const LINGER: Duration = Duration::from_millis(500);

/// The state of a link's devices, and the clients it feeds.
pub(super) struct Engine {
    shared: Shared,
    parser: PacketParser,
    /// Each device heard, and each one a watch follows that was not.
    known: BTreeMap<DeviceRoute, Known>,
    /// What the clients' watches follow.
    demand: BTreeSet<Watch>,
    /// The last link status at the root, which says whether the link has lost
    /// its device or given it up.
    status: Option<LinkStatus>,
}

/// What the engine keeps of one device, all of it of one session of the
/// device.
struct Known {
    /// Whether it was ever heard.
    listed: bool,
    presence: Presence,
    metadata: MetadataState,
    /// When it was last heard or set connecting, unless it is lost.
    heard: Option<Instant>,
    /// When it is asked for metadata.
    schedule: Schedule,
    /// What keeps its RPC table and settings current, while a watch follows
    /// its table and for [`LINGER`] after.
    tracker: Option<Tracker>,
}

impl Default for Known {
    /// A device not heard yet, which is connecting with its metadata pending.
    fn default() -> Known {
        Known {
            listed: false,
            presence: Presence::Connecting,
            metadata: MetadataState::Pending,
            heard: None,
            schedule: Schedule::default(),
            tracker: None,
        }
    }
}

impl Engine {
    /// Returns the engine of the link to `url`, which loads the tables of the
    /// link's devices on `tasks`.
    pub(super) fn new(url: &str, tasks: &Supervisor) -> Engine {
        Engine {
            shared: Shared::new(url, tasks),
            parser: PacketParser::new(false),
            known: BTreeMap::new(),
            demand: BTreeSet::new(),
            status: None,
        }
    }

    /// Feeds `mount`, the mount of the client of `port`, from now on. A mount
    /// added while the link has lost its device hears so first. The status
    /// goes on the urgent queue, which here keeps device order, as nothing of
    /// this mount is queued on its client's stream yet.
    pub(super) fn open(&mut self, port: u64, mount: Mount) {
        if self.status == Some(LinkStatus::SensorDisconnected) {
            mount.urgent(&Packet::link(LinkStatus::SensorDisconnected));
        }
        self.shared.mounts.insert(port, mount);
    }

    /// Stops feeding the client of `port`.
    pub(super) fn close(&mut self, port: u64) {
        self.shared.mounts.remove(&port);
        self.follow_demand();
    }

    /// Has watch `id` of the client of `port` follow what `follow` names of
    /// this link, in place of what it followed here before. The client hears
    /// the state it has now, and then each change. A watch of a table starts
    /// with the table and the settings read with it, once the engine has them,
    /// and a watch of a device with its presence, its metadata, pending until
    /// it is complete, and its announced settings from now on. Samples queued
    /// for the client before the watch starts reach it ahead of its first
    /// metadata update, and its parser drops them for want of metadata, unless
    /// an earlier watch gave it the metadata they were sent under.
    pub(super) fn watch(&mut self, port: u64, id: u16, follow: Follow) {
        let state: Vec<_> = match follow.device {
            None => Vec::new(),
            Some(Watch { route, table }) => {
                let known = self.known.entry(route).or_default();
                let updates = match (table, &known.tracker) {
                    (true, Some(tracker)) => tracker.published(),
                    (true, None) => [None, None],
                    (false, _) => [
                        Some(Update::presence(known.presence, Some(&self.shared.url))),
                        Update::metadata(&known.metadata),
                    ],
                };
                updates.into_iter().flatten().collect()
            }
        };
        let heard = self.heard();
        if let Some(mount) = self.shared.mounts.get_mut(&port) {
            mount.follow(id, follow, &state);
            mount.list(|watch, _| watch == id, &heard);
        }
        self.follow_demand();
    }

    /// Returns the routes heard, sorted.
    fn heard(&self) -> Vec<DeviceRoute> {
        let heard = self.known.iter().filter(|(_, known)| known.listed);
        heard.map(|(route, _)| *route).collect()
    }

    /// Waits for what the engine has to do that no packet brings, and does
    /// it. Returns the next request to send if that comes first, but none
    /// unless `sending`. It has done nothing if it is dropped while it waits.
    pub(super) async fn work(&mut self, sending: bool) -> Option<Request> {
        let wake = self.next_wake();
        tokio::select! {
            biased;
            Some((route, loaded)) = self.shared.loads.join_next() => {
                if let Ok(Some(loaded)) = loaded {
                    self.loaded(route, loaded);
                }
            }
            Ok(request) = self.shared.asks.1.recv_async(), if sending => return Some(request),
            () = sleep_until_some(wake) => self.expire(),
        }
        None
    }

    /// Returns the earliest moment the engine has work that no packet
    /// brings, which is the deadline of a held reply, a metadata retry of a
    /// device it asks, a device going quiet, or the end of a tracker's
    /// linger. A retry of a device the engine does not ask is never due, so
    /// it sets no wake.
    fn next_wake(&self) -> Option<Instant> {
        let wakes = self.known.iter().flat_map(|(&route, known)| {
            let retry = known.schedule.next_retry();
            let tracker = known.tracker.as_ref();
            [
                known.heard.map(|at| at + QUIET),
                retry.filter(|_| known.asked(route, &self.demand)),
                tracker.and_then(Tracker::next_deadline),
                tracker.and_then(|tracker| Some(tracker.unwatched? + LINGER)),
            ]
        });
        wakes.flatten().min()
    }

    /// Fails each held reply whose deadline has come. Loses each device
    /// silent for [`QUIET`], with that as the cause in its lost presence.
    /// Stops each tracker whose table no watch has followed for [`LINGER`],
    /// and drops the table and settings it kept, which no one keeps current
    /// after.
    fn expire(&mut self) {
        let now = Instant::now();
        for (&route, known) in &mut self.known {
            if known.heard.take_if(|at| *at + QUIET <= now).is_some() {
                let (since, cause) = (now.into_std(), Some(LostCause::Quiet));
                known.set_presence(&self.shared, route, Presence::Lost { since, cause });
            }
            let Some(tracker) = &mut known.tracker else {
                continue;
            };
            tracker.fail_until(&self.shared, now);
            if tracker.unwatched.is_some_and(|since| since + LINGER <= now) {
                tracker.fail_replies(&self.shared);
                known.tracker = None;
                self.shared.loads.abort(&route);
            }
        }
    }

    /// Takes `packet`, which a device sent or which tells the link's status,
    /// and then puts it on the stream of each client whose mount it falls in.
    pub(super) fn hear(&mut self, packet: &Packet) {
        self.take(packet);
        let status = packet.link_status();
        if status.is_some() && packet.route().is_empty() {
            self.status = status;
        }
        for mount in self.shared.mounts.values() {
            mount.stream(packet);
        }
    }

    /// Puts `answer`, to the call by `name` of the client of `port`, on the
    /// client's urgent queue, or holds a reply while the settings the client
    /// sees of the device do not cover what came before it.
    pub(super) fn answer(&mut self, port: u64, answer: Packet, name: Option<String>) {
        let reply = match answer.payload() {
            packet::Payload::RpcReply(reply) => Some(reply.req_id.value()),
            _ => None,
        };
        let known = self.known.get_mut(&answer.route());
        match (reply, known.and_then(|known| known.tracker.as_mut())) {
            (Some(id), Some(tracker)) if tracker.behind() => tracker.hold(port, answer, id, name),
            _ => self.shared.answer(port, &answer),
        }
    }

    /// Hands `outcome`, the outcome of one of the engine's requests, to
    /// `asker`, who asked it.
    pub(super) fn complete(&mut self, asker: Asker, outcome: RawCallResult) {
        match asker {
            Asker::Metadata(query) => {
                let route = query.route;
                let known = self.known.entry(route).or_default();
                match known.schedule.complete(&mut self.parser, query, outcome) {
                    Completed::Applied => self.publish_metadata(route),
                    Completed::Unsupported => {
                        known.set_metadata(&self.shared, route, MetadataState::Unsupported);
                    }
                    Completed::BackedOff => {}
                }
            }
            Asker::Table(resolve) => {
                let _ = resolve.send(outcome);
            }
            Asker::Snapshot(route, number, ticket) => {
                self.tracked(route, |tracker, shared| {
                    tracker.answer(shared, number, ticket, outcome);
                });
            }
        }
    }

    /// Runs `work` on the tracker of the device at `route`, if it has one.
    fn tracked(&mut self, route: DeviceRoute, work: impl FnOnce(&mut Tracker, &mut Shared)) {
        let known = self.known.get_mut(&route);
        if let Some(tracker) = known.and_then(|known| known.tracker.as_mut()) {
            work(tracker, &mut self.shared);
        }
    }

    /// Forgets each device never heard that no watch follows now. Starts
    /// tracking each table a watch now follows of a device heard, and notes
    /// since when no watch follows the table of each other tracker.
    fn follow_demand(&mut self) {
        let mounts = self.shared.mounts.values();
        self.demand = mounts.flat_map(Mount::devices).collect();
        let demand = &self.demand;
        self.known
            .retain(|route, known| known.listed || followed(demand, *route));
        for (&route, known) in &mut self.known {
            let watched = demand.contains(&Watch { route, table: true });
            match &mut known.tracker {
                Some(tracker) if watched => tracker.unwatched = None,
                Some(tracker) => tracker.unwatched = tracker.unwatched.or(Some(Instant::now())),
                None if watched && known.listed => {
                    known.tracker = Some(Tracker::new(&mut self.shared, route));
                }
                None => {}
            }
        }
    }

    /// Hands the tracker of the device at `route` the table its load read,
    /// or why it failed. A load that ended as its tracker stopped is of no
    /// use.
    fn loaded(&mut self, route: DeviceRoute, loaded: Result<RpcRegistry, RpcRegistryError>) {
        let session = self.known.get(&route).and_then(Known::session);
        self.tracked(route, |tracker, shared| {
            tracker.loaded(shared, loaded, session);
        });
    }

    /// Takes one packet the link delivered.
    fn take(&mut self, packet: &Packet) {
        let route = packet.route();
        if let Some(status) = packet.link_status() {
            return self.apply_status(route, status);
        }
        let known = self.known.entry(route).or_default();
        known.heard = Some(Instant::now());
        let new = !std::mem::replace(&mut known.listed, true);
        let (before, held) = (known.presence, known.session());
        let session = match packet.payload() {
            packet::Payload::Heartbeat(beat) => beat.session().or(held),
            _ => held,
        };
        let alive = Presence::Alive { session };
        if before != alive {
            known.set_presence(&self.shared, route, alive);
        }
        let tracker = known.tracker.as_ref();
        let reconnected = matches!(before, Presence::Lost { .. })
            || held.is_some_and(|held| session != Some(held))
            || tracker.is_some_and(|tracker| tracker.restarted(session));
        if reconnected {
            known.reconnect(&mut self.shared);
        }
        if new {
            let heard = self.heard();
            for mount in self.shared.mounts.values() {
                mount.list(|_, subtree| route.starts_with(subtree), &heard);
            }
            self.follow_demand();
        }
        let numbered = match packet.payload() {
            packet::Payload::Heartbeat(beat) => beat.settings(),
            packet::Payload::Setting(setting) => setting.seq,
            _ => None,
        };
        self.tracked(route, |tracker, shared| {
            if reconnected {
                tracker.fail_replies(shared);
                tracker.newest = None;
            }
            tracker.newest = numbered.or(tracker.newest);
        });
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
                    self.tracked(route, |tracker, shared| tracker.announced(shared, hash));
                }
                if let Some(name) = setting.name_str() {
                    let tracker = self
                        .known
                        .get(&route)
                        .and_then(|known| known.tracker.as_ref());
                    let table = tracker.and_then(Tracker::in_force).cloned();
                    let (seq, reply) = (setting.seq, setting.reply.to_vec());
                    let change = SettingChange::new(name.to_string(), seq, reply, table);
                    for mount in self.shared.mounts.values_mut() {
                        mount.change(route, &change);
                    }
                    let ends = setting.ends;
                    // Before the device names its session, this may be of an
                    // earlier boot, and the heartbeat that names it has the count.
                    if session.is_some() {
                        self.tell(route, DeviceEvent::Setting { change, ends });
                    }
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

    /// Applies a link's status to the subtree it concerns, the devices a
    /// watch follows there that were not heard yet too. A device it loses has
    /// the status as the cause in its lost presence, unless it was lost
    /// already. A device it sets connecting is lost unless it speaks within
    /// [`QUIET`].
    fn apply_status(&mut self, subtree: DeviceRoute, status: LinkStatus) {
        let cause = LostCause::from_status(status);
        if cause.is_none() && status != LinkStatus::SensorReconnected {
            return;
        }
        let since = Instant::now().into_std();
        let forget = status.forgets_device();
        if forget {
            self.parser.reset_subtree(subtree);
        }
        for (&route, known) in &mut self.known {
            if !route.starts_with(&subtree) {
                continue;
            }
            known.heard = None;
            match cause {
                Some(_) if matches!(known.presence, Presence::Lost { .. }) => {}
                Some(_) => {
                    known.set_presence(&self.shared, route, Presence::Lost { since, cause });
                }
                None => {
                    known.set_presence(&self.shared, route, Presence::Connecting);
                    known.reconnect(&mut self.shared);
                }
            }
            if forget {
                known.schedule = Schedule::default();
                known.set_metadata(&self.shared, route, MetadataState::Pending);
            }
        }
    }

    /// Hands `event`, a fact about the device at `route`, to its tracker, if
    /// it has one.
    fn tell(&mut self, route: DeviceRoute, event: DeviceEvent) {
        self.tracked(route, |tracker, shared| tracker.tell(shared, event));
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
        let known = self.known.entry(route).or_default();
        known.set_metadata(&self.shared, route, MetadataState::Ready(snapshot));
    }

    /// Asks each device the engine asks that is due for whatever metadata
    /// the parser still wants.
    pub(super) fn discover(&mut self) {
        let now = Instant::now();
        let mut queries = Vec::new();
        for (&route, known) in &mut self.known {
            if known.asked(route, &self.demand) && known.schedule.due(now) {
                queries.extend(known.schedule.queries(&mut self.parser, route));
            }
        }
        for query in queries {
            let (route, args) = (query.route, query.args());
            match Request::new(route, METADATA_RPC_METHOD, &args, Asker::Metadata(query)) {
                Ok(request) => {
                    let _ = self.shared.asks.0.send(request);
                }
                Err(asker) => self.complete(asker, Err(CallError::RequestNotSubmitted)),
            }
        }
    }
}

impl Known {
    /// Returns the session the device reports, if it is alive and has.
    fn session(&self) -> Option<SessionId> {
        match self.presence {
            Presence::Alive { session } => session,
            _ => None,
        }
    }

    /// Whether the engine asks the device, which is at `route`, for
    /// metadata. That is a device heard that `demand` names. A device that is
    /// not asked keeps its backoff, and sets no wake until it is asked again.
    fn asked(&self, route: DeviceRoute, demand: &BTreeSet<Watch>) -> bool {
        self.heard.is_some() && followed(demand, route)
    }

    /// Sets the presence of the device, which is at `route`, and tells each
    /// client whose watch follows it.
    fn set_presence(&mut self, shared: &Shared, route: DeviceRoute, presence: Presence) {
        self.presence = presence;
        shared.update(route, false, &Update::presence(presence, Some(&shared.url)));
    }

    /// Sets the metadata of the device, which is at `route`, and puts its
    /// update on the stream of each client whose watch follows it, ahead of
    /// every packet the engine takes after.
    fn set_metadata(&mut self, shared: &Shared, route: DeviceRoute, metadata: MetadataState) {
        if let Some(update) = Update::metadata(&metadata) {
            shared.update(route, false, &update);
        }
        self.metadata = metadata;
    }

    /// Takes the device as reconnected, as its link reconnected, it was heard
    /// again after it was lost or it restarted. A reconnected device may run
    /// another table, so its tracker holds the table out of force until it
    /// has loaded it again. The engine loses the device unless it speaks
    /// within [`QUIET`].
    fn reconnect(&mut self, shared: &mut Shared) {
        self.heard = Some(Instant::now());
        if let Some(tracker) = &mut self.tracker {
            tracker.reload(shared);
        }
    }
}

/// Lets every client go, as the link's task has ended. The clients hear that
/// the proxy gave up on the link if the last status was `FailedToReconnect`.
impl Drop for Engine {
    fn drop(&mut self) {
        let url = self.shared.url.clone();
        let error = match self.status {
            Some(LinkStatus::FailedToReconnect) => ClientError::GaveUp(url),
            _ => ClientError::LinkEnded(url),
        };
        for mount in self.shared.mounts.values() {
            mount.end(error.clone());
        }
    }
}

/// Returns the RPC table hash an announcement of `name` with `reply` gives,
/// a little endian `u32` from `rpc.hash`, or `None` for any other setting.
fn rpc_hash(name: &[u8], reply: &[u8]) -> Option<u32> {
    let value = reply.get(..4).filter(|_| name == b"rpc.hash")?;
    Some(u32::from_le_bytes(value.try_into().ok()?))
}

/// Whether `demand` names the device at `route`, or its table.
fn followed(demand: &BTreeSet<Watch>, route: DeviceRoute) -> bool {
    demand.iter().any(|watch| watch.route == route)
}

#[cfg(test)]
mod tests;
