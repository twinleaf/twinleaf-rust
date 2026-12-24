//! The [`Tracker`] that keeps the RPC table and settings of one device
//! current.

use super::settings::{rpc_hash, CacheAction, DeviceEvent, SettingsCache, Snapshot, Step, Ticket};
use super::shared::{Asker, Request, Shared};
use crate::proto::rpc::RpcError;
use crate::proto::{DeviceRoute, SessionId};
use crate::session::rpc::{CallError, RpcRegistry, RpcRegistryError};
use crate::session::{RawCallResult, RegistryState, Settings, Update, DEFAULT_RPC_TIMEOUT};
use crate::tio::packet::Packet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// How long a tracker waits after its RPC table failed to load before it
/// loads it again, unless the device announces a new table first. It loads
/// it again only once the device is heard after the wait.
pub(super) const RELOAD_DELAY: Duration = Duration::from_secs(5);

/// The engine's hold on the RPC table and settings of one device, with the
/// events that came while it held them back, which it takes in order after.
pub(super) struct Tracker {
    route: DeviceRoute,
    /// Since when no watch has followed the device's table.
    pub(super) unwatched: Option<Instant>,
    pub(super) state: Tracking,
    held: VecDeque<DeviceEvent>,
    /// The table its last load read, or why it failed.
    table: Option<RegistryState>,
    /// Whether the device has reconnected since that load.
    outdated: bool,
    /// The last `rpc.hash` the device announced since it last reconnected.
    announced: Option<u32>,
    /// The settings it last published, unless the table was loaded since.
    settings: Option<Settings>,
    /// The number of the device's latest numbered announcement or heartbeat.
    pub(super) newest: Option<u32>,
    /// Whether it has published settings, which a client may show until it publishes the next.
    shown: bool,
    /// The replies to clients that wait for the settings to cover what came before them.
    replies: VecDeque<Reply>,
}

/// A reply to a client's call by `name`, which waits until the settings cover announcement `need`
/// or fails at `deadline`.
struct Reply {
    port: u64,
    answer: Packet,
    id: u16,
    name: Option<String>,
    need: Option<u32>,
    deadline: Instant,
}

impl Reply {
    /// Fails the call, whose outcome is unknown.
    fn fail(self, shared: &Shared) {
        let route = self.answer.route();
        shared.answer(
            self.port,
            &Packet::rpc_error(self.id, RpcError::Timeout, route),
        );
    }
}

/// Where a [`Tracker`] is.
pub(super) enum Tracking {
    /// The table loads.
    Loading,
    /// The table is loaded and the settings kept, by a snapshot, with its
    /// number, while one is taken.
    Loaded {
        registry: Arc<RpcRegistry>,
        cache: SettingsCache,
        snapshot: Option<(u64, Box<Snapshot>)>,
    },
    /// The table failed to load, and loads again once a new table is
    /// announced, or once the device is heard after `until`.
    Failed { until: Instant },
}

impl Tracker {
    /// Returns the tracker of the device at `route`, whose table starts to
    /// load.
    pub(super) fn new(shared: &mut Shared, route: DeviceRoute) -> Tracker {
        shared.load(route);
        Tracker {
            route,
            unwatched: None,
            state: Tracking::Loading,
            held: VecDeque::new(),
            table: None,
            outdated: false,
            announced: None,
            settings: None,
            newest: None,
            shown: false,
            replies: VecDeque::new(),
        }
    }

    /// Loads the table again at once, which takes the table it has out of
    /// force, fails the replies held and drops the events held back, as the
    /// device reconnected and what it said before says nothing of it now.
    pub(super) fn reload(&mut self, shared: &mut Shared) {
        self.held.clear();
        self.newest = None;
        self.fail_replies(shared);
        self.load_again(shared);
    }

    /// Takes the table it has out of force and loads it again, keeping the
    /// events held back.
    fn load_again(&mut self, shared: &mut Shared) {
        (self.outdated, self.announced) = (true, None);
        shared.load(self.route);
        self.state = Tracking::Loading;
    }

    /// Returns the table in force. That is the table loaded since the device
    /// last reconnected, while it has the hash the device last announced
    /// since then.
    pub(super) fn in_force(&self) -> Option<&Arc<RpcRegistry>> {
        let table = self.table.as_ref()?.as_ref().ok()?;
        let same_hash = self.announced.is_none_or(|hash| table.hash == Some(hash));
        (!self.outdated && same_hash).then_some(table)
    }

    /// Whether the table in force was read in another session than `session`,
    /// the one the device reports, as the device restarted.
    pub(super) fn restarted(&self, session: Option<SessionId>) -> bool {
        let read_in = self.in_force().and_then(|table| table.session);
        matches!((read_in, session), (Some(read_in), Some(session)) if read_in != session)
    }

    /// Takes `hash`, that of the table the device announced it has now.
    pub(super) fn announced(&mut self, shared: &mut Shared, hash: u32) {
        self.announced = Some(hash);
        self.tell(shared, DeviceEvent::NewHash(hash));
    }

    /// Returns the updates of the table and, while that is in force, the
    /// settings it last published.
    pub(super) fn published(&self) -> [Option<Update>; 2] {
        let settings = self.settings.as_ref().filter(|_| self.in_force().is_some());
        [
            self.table.as_ref().map(Update::table),
            settings.map(Update::settings),
        ]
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
            | Tracking::Loading => false,
            Tracking::Failed { .. } => true,
        }
    }

    /// Whether a client shows settings that do not cover what the device announced last.
    pub(super) fn behind(&self) -> bool {
        self.shown && !self.covers(self.newest)
    }

    /// Holds `answer`, the reply to call `id` of the client of `port` by `name`, until the
    /// settings cover what the device announced last.
    pub(super) fn hold(&mut self, port: u64, answer: Packet, id: u16, name: Option<String>) {
        let (need, deadline) = (self.newest, Instant::now() + DEFAULT_RPC_TIMEOUT);
        self.replies.push_back(Reply {
            port,
            answer,
            id,
            name,
            need,
            deadline,
        });
    }

    /// Returns the deadline of the first reply held.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.replies.front().map(|reply| reply.deadline)
    }

    /// Fails each reply held whose deadline is `now` or before.
    pub(super) fn fail_until(&mut self, shared: &Shared, now: Instant) {
        let due = self.replies.partition_point(|reply| reply.deadline <= now);
        for reply in self.replies.drain(..due) {
            reply.fail(shared);
        }
    }

    /// Fails every reply held.
    pub(super) fn fail_replies(&mut self, shared: &Shared) {
        for reply in self.replies.drain(..) {
            reply.fail(shared);
        }
    }

    /// Takes the table that its load read, or why it failed, and queues it
    /// for each watch that follows it. A table read in another session than
    /// `session`, the one the device reports, is not in force, and the table
    /// loads again. A table in force starts a snapshot of the settings, and
    /// one that failed waits to load again.
    pub(super) fn loaded(
        &mut self,
        shared: &mut Shared,
        loaded: Result<RpcRegistry, RpcRegistryError>,
        session: Option<SessionId>,
    ) {
        let (route, registry) = (self.route, loaded.map(Arc::new));
        shared.update(route, true, &Update::table(&registry));
        (self.table, self.settings) = (Some(registry.clone()), None);
        self.outdated = false;
        if self.restarted(session) {
            return self.load_again(shared);
        }
        match registry {
            Ok(registry) => {
                let (cache, snapshot) = (SettingsCache::new(&registry), None);
                self.state = Tracking::Loaded {
                    registry,
                    cache,
                    snapshot,
                };
                self.start_snapshot(shared);
            }
            Err(error) => {
                log::warn!("could not load the RPC table of {route}: {error}");
                let until = Instant::now() + RELOAD_DELAY;
                self.state = Tracking::Failed { until };
                self.deliver(shared);
                self.release(shared);
            }
        }
    }

    /// Takes a fact about the device, later if its table loads or a snapshot
    /// is taken.
    pub(super) fn tell(&mut self, shared: &mut Shared, event: DeviceEvent) {
        match &mut self.state {
            Tracking::Loading
            | Tracking::Loaded {
                snapshot: Some(_), ..
            } => self.held.push_back(event),
            Tracking::Failed { until } => {
                if matches!(event, DeviceEvent::NewHash(_)) || *until <= Instant::now() {
                    shared.load(self.route);
                    self.state = Tracking::Loading;
                }
            }
            Tracking::Loaded { registry, .. } if matches!(event, DeviceEvent::NewHash(hash) if Some(hash) != registry.hash) =>
            {
                shared.load(self.route);
                self.state = Tracking::Loading;
            }
            Tracking::Loaded { cache, .. } => {
                let before = cache.version();
                match cache.observe(&event) {
                    CacheAction::Keep if cache.version() == before => self.deliver(shared),
                    CacheAction::Keep => self.publish(shared),
                    CacheAction::Snapshot => self.start_snapshot(shared),
                }
            }
        }
    }

    /// Takes the events held back, in order, until it holds them back again.
    fn release(&mut self, shared: &mut Shared) {
        while let Tracking::Failed { .. } | Tracking::Loaded { snapshot: None, .. } = self.state {
            let Some(event) = self.held.pop_front() else {
                return;
            };
            self.tell(shared, event);
        }
    }

    /// Starts a snapshot of the settings, or publishes them at once for a
    /// device whose cache holds nothing.
    fn start_snapshot(&mut self, shared: &mut Shared) {
        let Tracking::Loaded {
            cache, snapshot, ..
        } = &mut self.state
        else {
            return;
        };
        shared.snapshots += 1;
        *snapshot = (cache.snapshot()).map(|taken| (shared.snapshots, Box::new(taken)));
        match snapshot {
            Some(_) => self.take_snapshot(shared),
            None => {
                self.publish(shared);
                self.release(shared);
            }
        }
    }

    /// Hands the snapshot with `number`, if it is still taken, the `outcome`
    /// of the read `ticket`.
    pub(super) fn answer(
        &mut self,
        shared: &mut Shared,
        number: u64,
        ticket: Ticket,
        outcome: RawCallResult,
    ) {
        match &mut self.state {
            Tracking::Loaded {
                snapshot: Some((taken, snapshot)),
                ..
            } if *taken == number => snapshot.answer(ticket, outcome),
            _ => return,
        }
        self.take_snapshot(shared);
    }

    /// Sends each read the snapshot asks for, until it waits or ends. Once it
    /// ends, settles the cache with what it read, or logs why it failed and
    /// leaves the cache to ask for another at the next heartbeat, then
    /// publishes the settings and takes the events held back meanwhile. A read
    /// of another `rpc.hash` than the table's shows that the device has another
    /// table, which loads in place of all that.
    fn take_snapshot(&mut self, shared: &mut Shared) {
        let route = self.route;
        let Tracking::Loaded {
            registry,
            cache,
            snapshot: taking,
        } = &mut self.state
        else {
            return;
        };
        let taken = loop {
            let Some((number, snapshot)) = taking else {
                return;
            };
            match snapshot.poll() {
                Step::Read(ticket, name) => {
                    let asker = Asker::Snapshot(route, *number, ticket);
                    match Request::new(route, &name, &[], asker) {
                        Ok(request) => {
                            let _ = shared.asks.0.send(request);
                        }
                        Err(_) => snapshot.answer(ticket, Err(CallError::RequestNotSubmitted)),
                    }
                }
                Step::Wait => return,
                Step::Done(taken) => break taken,
            }
        };
        *taking = None;
        match taken {
            Ok(settled) => {
                let read = settled.1.get("rpc.hash");
                let read = read.and_then(|reply| rpc_hash(b"rpc.hash", reply));
                if read.is_some_and(|hash| Some(hash) != registry.hash) {
                    return self.load_again(shared);
                }
                cache.settle(settled);
            }
            Err(error) => log::warn!("could not read the settings of {route}: {error}"),
        }
        self.publish(shared);
        self.release(shared);
    }

    /// Queues the settings it holds for each watch that follows the table, in
    /// place of settings queued for the watch that it has not taken.
    fn publish(&mut self, shared: &Shared) {
        let Tracking::Loaded {
            registry, cache, ..
        } = &self.state
        else {
            return;
        };
        let values = cache.values().clone();
        let settings = Settings::new(Arc::clone(registry), cache.version(), values);
        shared.update(self.route, true, &Update::settings(&settings));
        (self.settings, self.shown) = (Some(settings), true);
        self.deliver(shared);
    }

    /// Puts each reply held that the settings now cover on its client's urgent queue, in order,
    /// carrying the settings' value of the entry it called.
    fn deliver(&mut self, shared: &Shared) {
        let covered = (self.replies.iter())
            .take_while(|reply| self.covers(reply.need))
            .count();
        let values = match &self.state {
            Tracking::Loaded { cache, .. } => Some(cache.values()),
            Tracking::Loading | Tracking::Failed { .. } => None,
        };
        for reply in self.replies.drain(..covered) {
            let value = (reply.name.as_ref()).and_then(|name| values?.get(name));
            let held = value.and_then(|value| Packet::rpc_reply(reply.id, value, self.route).ok());
            shared.answer(reply.port, held.as_ref().unwrap_or(&reply.answer));
        }
    }
}
