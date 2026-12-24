//! The [`Store`] of the state of every device in one tree.
//!
//! It holds each device's latest presence, link, metadata, RPC table and
//! settings, and the routes heard, and sends each new value to the receivers that
//! follow it. A receiver that follows a value already held gets it at once,
//! on a latest-value lane, so one that falls behind skips to the newest.
//! Setting changes are the one ordered stream, queued in full for each
//! receiver and held by no one.
//!
//! A client keeps one store per connection, which its pump fills from its
//! watches of the devices. The store holds no value the proxy has not sent.
//! Each setting change carries the RPC table the proxy named ahead of it, the
//! one the device's settings were recorded under then.

use super::control::{Update, Watch, CHANGED, TIMED_OUT, UNANSWERED};
use super::rpc::{CallError, RpcErrorPayload, RpcRegistry, RpcRegistryError};
use super::state::{
    LinkState, LostCause, MetadataState, Presence, RegistryState, SettingChange, Settings,
};
use super::subscription::{End, Lane, Receiver, Scope, Sink};
use crate::chan::Notify;
use crate::data::{DeviceMetadataSnapshot, PacketParser};
use crate::proto::rpc::RpcError;
use crate::proto::{DeviceRoute, SessionId};
use crate::tio::packet::Packet;
use std::collections::{BTreeMap, BTreeSet};
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant as StdInstant};
use tokio::time::Instant;

/// How many setting changes a receiver's queue holds.
pub(crate) const CHANGE_QUEUE_LEN: usize = 4096;

/// One value of a device, and the receivers that follow it. A slot that
/// queues holds no value, and queues each one in full for each receiver.
pub(crate) struct Slot<T> {
    value: Option<T>,
    sinks: Vec<Sink<Lane<T>>>,
    queues: bool,
}

impl<T: Clone> Slot<T> {
    fn new(queues: bool) -> Slot<T> {
        let (value, sinks) = (None, Vec::new());
        Slot {
            value,
            sinks,
            queues,
        }
    }

    /// Sends `value` to each receiver, and holds it unless the slot queues.
    fn set(&mut self, value: T) {
        self.sinks.retain_mut(|sink| sink.lane.send(value.clone()));
        self.value = (!self.queues).then_some(value);
    }

    /// Returns a new receiver, which gets the value held at once.
    fn follow(&mut self, route: DeviceRoute) -> Receiver<T> {
        let (mut sink, receiver) = match self.queues {
            true => Sink::new(CHANGE_QUEUE_LEN, Scope::point(route)),
            false => Sink::latest(Scope::point(route)),
        };
        if self.value.clone().is_none_or(|value| sink.lane.send(value)) {
            self.sinks.push(sink);
        }
        receiver
    }
}

/// The state of one device.
pub(crate) struct Entry {
    presence: Slot<Presence>,
    link: Slot<LinkState>,
    metadata: Slot<MetadataState>,
    registry: Slot<RegistryState>,
    settings: Slot<Arc<Settings>>,
    changes: Slot<SettingChange>,
    /// The table the proxy names for the changes recorded next.
    named: Option<Arc<RpcRegistry>>,
}

impl Entry {
    /// Returns the table of this device the store holds with `hash` and
    /// `session`, if any.
    fn table_of(&self, hash: Option<u32>, session: Option<SessionId>) -> Option<Arc<RpcRegistry>> {
        let held = match &self.registry.value {
            Some(Ok(table)) => Some(table),
            _ => None,
        };
        held.into_iter()
            .chain(&self.named)
            .find(|table| (table.hash, table.session) == (hash, session))
            .cloned()
    }
}

/// Evaluates `$body` with `$sinks` bound to the receivers of each slot of
/// `$entry` in turn, into an array of the results.
macro_rules! each_slot {
    ($entry:expr, |$sinks:ident| $body:expr) => {{
        let entry: &mut Entry = $entry;
        [
            {
                let $sinks = &mut entry.presence.sinks;
                $body
            },
            {
                let $sinks = &mut entry.metadata.sinks;
                $body
            },
            {
                let $sinks = &mut entry.registry.sinks;
                $body
            },
            {
                let $sinks = &mut entry.settings.sinks;
                $body
            },
            {
                let $sinks = &mut entry.changes.sinks;
                $body
            },
            {
                let $sinks = &mut entry.link.sinks;
                $body
            },
        ]
    }};
}

/// Picks one value of a device's state.
pub(crate) type Field<T> = fn(&mut Entry) -> &mut Slot<T>;
pub(crate) const PRESENCE: Field<Presence> = |entry| &mut entry.presence;
pub(crate) const LINK: Field<LinkState> = |entry| &mut entry.link;
pub(crate) const METADATA: Field<MetadataState> = |entry| &mut entry.metadata;
pub(crate) const REGISTRY: Field<RegistryState> = |entry| &mut entry.registry;
pub(crate) const SETTINGS: Field<Arc<Settings>> = |entry| &mut entry.settings;
pub(crate) const CHANGES: Field<SettingChange> = |entry| &mut entry.changes;

/// The state of every device in one tree, and its receivers.
#[derive(Default)]
pub(crate) struct Store {
    devices: BTreeMap<DeviceRoute, Entry>,
    /// The routes heard.
    routes: BTreeSet<DeviceRoute>,
    /// The roots of the subtrees whose routes are all in `routes`.
    listed: BTreeSet<DeviceRoute>,
    route_sinks: Vec<Sink<Lane<Vec<DeviceRoute>>>>,
    /// Whether the store has ended, and why when it was told.
    ended: Option<Option<End>>,
    /// Wakes whoever fills the store when a receiver starts to follow it.
    pub(crate) followed: Arc<Notify>,
}

impl Store {
    fn entry(&mut self, route: DeviceRoute) -> &mut Entry {
        self.devices.entry(route).or_insert_with(|| Entry {
            presence: Slot::new(false),
            link: Slot::new(false),
            metadata: Slot::new(false),
            registry: Slot::new(false),
            settings: Slot::new(false),
            changes: Slot::new(true),
            named: None,
        })
    }

    /// Follows the `field` of the device at `route`. The receiver yields
    /// the value held now, if any, then each new one, and ends at once if
    /// the store has ended.
    pub(crate) fn follow<T: Clone>(&mut self, route: DeviceRoute, field: Field<T>) -> Receiver<T> {
        self.followed.notify_one();
        let ended = self.ended;
        let slot = field(self.entry(route));
        let receiver = slot.follow(route);
        if let Some(end) = ended {
            end_sinks(&mut slot.sinks, end);
        }
        receiver
    }

    /// Follows the sorted list of the routes heard in `scope`. The receiver
    /// yields it once the list of a subtree that holds `scope` is known.
    pub(crate) fn follow_routes(&mut self, scope: Scope) -> Receiver<Vec<DeviceRoute>> {
        let (mut sink, receiver) = Sink::latest(scope);
        self.followed.notify_one();
        if !self.knows(scope) || sink.lane.send(in_scope(&self.routes, scope)) {
            self.route_sinks.push(sink);
        }
        if let Some(end) = self.ended {
            end_sinks(&mut self.route_sinks, end);
        }
        receiver
    }

    /// Sets the `field` of the device at `route`.
    pub(crate) fn set<T: Clone>(&mut self, route: DeviceRoute, field: Field<T>, value: T) {
        field(self.entry(route)).set(value);
    }

    /// Returns the `field` of the device at `route`, if it holds one.
    pub(crate) fn value<T: Clone>(&mut self, route: DeviceRoute, field: Field<T>) -> Option<T> {
        field(self.devices.get_mut(&route)?).value.clone()
    }

    /// Sets the RPC table of the device at `route`, and drops the settings
    /// read with the table before.
    fn set_registry(&mut self, route: DeviceRoute, registry: RegistryState) {
        let entry = self.entry(route);
        entry.settings.value = None;
        entry.registry.set(registry);
    }

    /// Sets the settings of the device at `route` if they were read with the
    /// table the store holds, and drops them otherwise.
    fn set_settings(&mut self, route: DeviceRoute, settings: Arc<Settings>) {
        let entry = self.entry(route);
        if let Some(Ok(registry)) = &entry.registry.value {
            if Arc::ptr_eq(registry, settings.rpc_registry()) {
                entry.settings.set(settings);
            }
        }
    }

    /// Records a setting the device at `route` announced, the change of
    /// `name` to `reply` counted as `seq`, and sends it to each receiver of
    /// its changes. The change carries the table named for the device's
    /// changes last.
    fn record_change(
        &mut self,
        route: DeviceRoute,
        name: String,
        seq: Option<u32>,
        reply: Vec<u8>,
    ) {
        let entry = self.entry(route);
        let change = SettingChange::new(name, seq, reply, entry.named.clone());
        entry.changes.set(change);
    }

    /// Names `table` as the table the changes of the device at `route` that
    /// come next were recorded under, or no table. A table with the hash and session of one the store holds is that one.
    pub(crate) fn name_table(&mut self, route: DeviceRoute, table: Option<RpcRegistry>) {
        let entry = self.entry(route);
        entry.named = table.map(|table| {
            entry
                .table_of(table.hash, table.session)
                .unwrap_or_else(|| Arc::new(table))
        });
    }

    /// Returns the table of the device at `route` the store holds with
    /// `hash` and `session`, either as its table or as the one named for its
    /// changes, if any.
    pub(crate) fn table_of(
        &self,
        route: DeviceRoute,
        hash: Option<u32>,
        session: Option<SessionId>,
    ) -> Option<Arc<RpcRegistry>> {
        self.devices.get(&route)?.table_of(hash, session)
    }

    /// Tells each receiver of the changes of the device at `route` that it
    /// missed `missed` of them.
    pub(crate) fn lag(&mut self, route: DeviceRoute, missed: u64) {
        if let Some(entry) = self.devices.get_mut(&route) {
            entry.changes.sinks.retain_mut(|sink| sink.lane.lag(missed));
        }
    }

    /// Returns the complete metadata the store holds of each device in
    /// `scope`.
    pub(crate) fn described(&self, scope: Scope) -> Vec<DeviceMetadataSnapshot> {
        self.devices
            .iter()
            .filter(|(route, _)| scope.covers(**route))
            .filter_map(|(_, entry)| match &entry.metadata.value {
                Some(MetadataState::Ready(snapshot)) => Some(snapshot.clone()),
                _ => None,
            })
            .collect()
    }

    /// Returns the RPC table the store holds of each device in `scope`, or why it did not load.
    pub(crate) fn tabled(&self, scope: Scope) -> Vec<(DeviceRoute, RegistryState)> {
        (self.devices.iter())
            .filter(|(route, _)| scope.covers(**route))
            .filter_map(|(route, entry)| Some((*route, entry.registry.value.clone()?)))
            .collect()
    }

    /// Returns the routes heard, sorted.
    pub(crate) fn routes(&self) -> &BTreeSet<DeviceRoute> {
        &self.routes
    }

    /// Adds `routes`, and notes that they are every route heard below
    /// `below`. Sends the new list to each receiver it changes.
    pub(crate) fn list(
        &mut self,
        below: DeviceRoute,
        routes: impl IntoIterator<Item = DeviceRoute>,
    ) {
        let added: Vec<_> = routes
            .into_iter()
            .filter(|route| self.routes.insert(*route))
            .collect();
        let listed = self.listed.insert(below);
        let (all, known) = (&self.routes, &self.listed);
        self.route_sinks.retain_mut(|sink| {
            let scope = sink.scope;
            let changed = (listed && scope.route.starts_with(&below))
                || added.iter().any(|route| scope.covers(*route));
            let held = known.iter().any(|root| scope.route.starts_with(root));
            !(changed && held) || sink.lane.send(in_scope(all, scope))
        });
    }

    /// Returns `true` once the routes of a subtree that holds `scope` are
    /// known.
    fn knows(&self, scope: Scope) -> bool {
        self.listed.iter().any(|root| scope.route.starts_with(root))
    }

    /// Returns the watch of each device a receiver follows. A list of
    /// routes counts as following the device at its root. A receiver of the
    /// changes follows the table too, so that the proxy loads the table the
    /// changes are recorded under.
    pub(crate) fn demand(&mut self) -> BTreeSet<Watch> {
        let lists = self.route_sinks.iter().map(|sink| Watch {
            route: sink.scope.route,
            table: false,
        });
        let devices = self.devices.iter_mut().flat_map(|(route, entry)| {
            let [presence, metadata, registry, settings, changes, link] =
                each_slot!(entry, |sinks| !sinks.is_empty());
            [
                (presence || metadata || changes || link, false),
                (registry || settings || changes, true),
            ]
            .into_iter()
            .filter(|(followed, _)| *followed)
            .map(|(_, table)| Watch {
                route: *route,
                table,
            })
        });
        lists.chain(devices).collect()
    }

    /// Drops each receiver that is gone, as its lifeline reports in `cx`,
    /// and each device no receiver follows that holds nothing. Returns `true`
    /// if a receiver was gone.
    pub(crate) fn prune_gone(&mut self, cx: &mut Context<'_>) -> bool {
        let mut pruned = prune(&mut self.route_sinks, cx);
        self.devices.retain(|_, entry| {
            pruned |= each_slot!(entry, |sinks| prune(sinks, cx)).contains(&true);
            let followed = each_slot!(entry, |sinks| !sinks.is_empty()).contains(&true);
            let holds = [
                entry.presence.value.is_some(),
                entry.metadata.value.is_some(),
            ];
            let holds = holds.contains(&true) || entry.registry.value.is_some();
            followed || holds
        });
        pruned
    }

    /// Ends every receiver of the device at `route`, and of the routes below
    /// it, which no one sends since the proxy refused to watch it.
    pub(crate) fn end_device(&mut self, route: DeviceRoute) {
        self.route_sinks.retain(|sink| sink.scope.route != route);
        if let Some(entry) = self.devices.get_mut(&route) {
            each_slot!(entry, |sinks| sinks.clear());
        }
    }

    /// Drops the values `watch` kept, which no one keeps current once it
    /// stops, so a receiver that follows them later waits for new ones.
    pub(crate) fn clear(&mut self, watch: Watch) {
        if let Some(entry) = self.devices.get_mut(&watch.route) {
            match watch.table {
                true => (entry.registry.value, entry.settings.value) = (None, None),
                false => {
                    (entry.presence.value, entry.metadata.value) = (None, None);
                    entry.link.value = None;
                    entry.named = None;
                }
            }
        }
        if !watch.table && self.listed.remove(&watch.route) {
            let listed = &self.listed;
            self.routes.retain(|heard| {
                !heard.starts_with(&watch.route)
                    || listed.iter().any(|root| heard.starts_with(root))
            });
        }
    }

    /// Makes every device the store holds lost, as the client lost its
    /// connection to the proxy and no one can say more of them. A device
    /// lost already keeps the moment it was lost and why.
    pub(crate) fn mark_lost(&mut self) {
        let since = tokio::time::Instant::now().into_std();
        let cause = Some(LostCause::ProxyLost);
        for route in self.devices.keys().copied().collect::<Vec<_>>() {
            self.lose(route, since, cause);
        }
    }

    /// Makes the device at `route` lost since `since` for `cause`. A device
    /// lost already keeps the moment and the cause of its first loss.
    pub(crate) fn lose(&mut self, route: DeviceRoute, since: StdInstant, cause: Option<LostCause>) {
        let presence = &mut self.entry(route).presence;
        if !matches!(presence.value, Some(Presence::Lost { .. })) {
            presence.set(Presence::Lost { since, cause });
        }
    }

    /// Ends every receiver, saying why if `end` does, and each that follows
    /// later.
    pub(crate) fn end_all(&mut self, end: Option<End>) {
        self.ended = Some(end);
        end_sinks(&mut self.route_sinks, end);
        for entry in self.devices.values_mut() {
            each_slot!(entry, |sinks| end_sinks(sinks, end));
        }
    }

    /// Keeps what `update` says of the device at `route`. Its
    /// metadata records reach `parser` as the device's own, and the
    /// metadata the parser then holds is the value kept, and no metadata
    /// resets any route but `route`. Settings are kept only when they were
    /// read with the table the store holds, and a table with the hash and
    /// session of the one held keeps them. A table with the hash and session
    /// of one the store holds already is that one, so the device's table and
    /// the table its changes carry are one value while they are the same.
    /// The URL a presence carries is set ahead of the presence.
    pub(crate) fn apply(&mut self, route: DeviceRoute, update: Update, parser: &mut PacketParser) {
        match update {
            Update::Presence(presence, cause, url) => {
                if let Some(url) = url {
                    self.set(route, LINK, LinkState { url });
                }
                let now = Instant::now().into_std();
                let presence = match presence.map(|session| session.map(SessionId::new)) {
                    Ok(session) => Presence::Alive { session },
                    Err(None) => Presence::Connecting,
                    Err(Some(ago)) => {
                        let since = now.checked_sub(Duration::from_millis(ago));
                        Presence::Lost {
                            since: since.unwrap_or(now),
                            cause: cause.and_then(LostCause::from_code),
                        }
                    }
                };
                self.set(route, PRESENCE, presence);
            }
            Update::Metadata(None) => self.set(route, METADATA, MetadataState::Unsupported),
            Update::Metadata(Some(records)) if records.is_empty() => {
                parser.relearn_route(route);
                self.set(route, METADATA, MetadataState::Pending);
            }
            Update::Metadata(Some(records)) => {
                for record in records {
                    let applied = Packet::from_slice_prefix(&record)
                        .map_err(|error| error.to_string())
                        .and_then(|(packet, _)| {
                            let packet = packet.with_route(route);
                            parser
                                .push_packet(&packet)
                                .map_err(|error| error.to_string())
                        });
                    if let Err(error) = applied {
                        log::warn!("dropping a metadata record of {route}: {error}");
                    }
                }
                if let Some(snapshot) = parser.metadata(route) {
                    self.set(route, METADATA, MetadataState::Ready(snapshot));
                }
            }
            Update::Table(Ok((hash, session, entries)), description) => {
                if description.is_none() {
                    log::warn!("an older proxy gives no RPC description of {route}");
                }
                let description = description.map(Vec::from).unwrap_or_default();
                let session = session.map(SessionId::new);
                // The same table again keeps the settings read with it.
                let held = self.value(route, REGISTRY);
                if !held.is_some_and(|held| {
                    held.is_ok_and(|held| (held.hash, held.session) == (hash, session))
                }) {
                    let table = self.table_of(route, hash, session).unwrap_or_else(|| {
                        Arc::new(RpcRegistry::from_entries(
                            entries,
                            description,
                            hash,
                            session,
                        ))
                    });
                    self.set_registry(route, Ok(table));
                }
            }
            Update::Table(Err((CHANGED, _)), _) => {
                self.set_registry(route, Err(RpcRegistryError::TableChanged))
            }
            Update::Table(Err((code, message)), _) => {
                let error = match code {
                    TIMED_OUT => CallError::Timeout,
                    UNANSWERED => CallError::ResponseLost,
                    code => CallError::DeviceError(RpcErrorPayload {
                        error: RpcError::from(code),
                        extra: message.into(),
                    }),
                };
                self.set_registry(route, Err(RpcRegistryError::DeviceRpcError(error)));
            }
            Update::Settings(hash, version, values) => match self.value(route, REGISTRY) {
                Some(Ok(registry)) if registry.hash == hash => {
                    let values = values.into_iter().map(|(name, value)| (name, value.into()));
                    let settings = Settings::new(registry, version, values.collect());
                    self.set_settings(route, Arc::new(settings));
                }
                _ => log::warn!("dropping settings of {route} read with a table it does not hold"),
            },
            Update::Setting(name, seq, reply) => {
                self.record_change(route, name, seq, reply.into());
            }
            Update::Recorded(table, description) => {
                let description = description.map(Vec::from).unwrap_or_default();
                let table = table.map(|(hash, session, entries)| {
                    let session = session.map(SessionId::new);
                    RpcRegistry::from_entries(entries, description, hash, session)
                });
                self.name_table(route, table);
            }
            Update::Routes(routes) => {
                let routes = routes
                    .iter()
                    .filter_map(|hops| DeviceRoute::from_hops(hops).ok());
                self.list(route, routes);
            }
            Update::Lagged(missed) => self.lag(route, missed),
        }
    }
}

/// Ends each of `sinks`, saying why if `end` does.
pub(crate) fn end_sinks<T>(sinks: &mut Vec<Sink<Lane<T>>>, end: Option<End>) {
    for sink in sinks.drain(..) {
        if let Some(end) = end {
            sink.lane.end(end);
        }
    }
}

/// Drops each of `sinks` whose receiver is gone. Returns `true` if any was.
pub(crate) fn prune<L>(sinks: &mut Vec<Sink<L>>, cx: &mut Context<'_>) -> bool {
    let held = sinks.len();
    // A lifeline resolves only once its receiver is gone, and its sink is
    // dropped before it is polled again.
    sinks.retain_mut(|sink| Pin::new(&mut sink.alive).poll(cx).is_pending());
    sinks.len() < held
}

/// Waits until `prune` drops a receiver that is gone.
pub(crate) async fn pruned(mut prune: impl FnMut(&mut Context<'_>) -> bool) {
    poll_fn(|cx| match prune(cx) {
        true => Poll::Ready(()),
        false => Poll::Pending,
    })
    .await
}

fn in_scope(routes: &BTreeSet<DeviceRoute>, scope: Scope) -> Vec<DeviceRoute> {
    let routes = routes.iter().copied();
    routes.filter(|route| scope.covers(*route)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::rpc::{RpcRegistry, RpcValue};
    use crate::session::state::SettingValueError;
    use crate::session::subscription::RecvError;
    use std::time::Duration;

    fn change(seq: u32) -> SettingChange {
        SettingChange::new("test.amplitude".to_string(), Some(seq), vec![1], None)
    }

    /// The metadata words of an announced read and write `u8` and `i16`.
    const BYTE: u16 = 0xA310;
    const SHORT: u16 = 0xA321;

    /// A table with `hash` whose one entry `test.amplitude` has the type of
    /// `meta`, or no entry without.
    fn table_in(hash: u32, meta: Option<u16>) -> RpcRegistry {
        let entries = meta.map(|meta| ("test.amplitude".to_string(), meta));
        let entries = entries.into_iter().collect();
        RpcRegistry::from_entries(entries, Vec::new(), Some(hash), None)
    }

    /// A change decodes with the table named when it was recorded, after the
    /// store names a table that types its entry otherwise or lacks it, and a
    /// change recorded under no table does not decode.
    #[test]
    fn a_change_decodes_with_its_own_table_after_the_store_moves_on() {
        let mut store = Store::default();
        let route = DeviceRoute::root();
        let changes = store.follow(route, CHANGES);
        let reply = 0x1234i16.to_le_bytes();
        let tables = [Some(Some(BYTE)), Some(Some(SHORT)), Some(None), None];
        for (hash, meta) in (1..).zip(tables) {
            store.name_table(route, meta.map(|meta| table_in(hash, meta)));
            store.record_change(route, "test.amplitude".to_string(), None, reply.to_vec());
        }

        let [byte, short, lacking, unloaded] =
            std::array::from_fn(|_| changes.try_recv().unwrap().unwrap());
        assert_eq!(byte.value().unwrap(), RpcValue::U64(0x34));
        assert_eq!(short.value().unwrap(), RpcValue::I64(0x1234));
        assert!(matches!(lacking.value(), Err(SettingValueError::NoEntry)));
        assert!(matches!(unloaded.value(), Err(SettingValueError::NoTable)));
        assert_eq!(unloaded.reply, reply);
    }

    /// A receiver that follows a value already held gets it at once, and a
    /// receiver that has read nothing while it changed gets only the newest.
    #[test]
    fn a_slow_receiver_gets_the_newest_value() {
        let mut store = Store::default();
        let route = DeviceRoute::root();
        let slow = store.follow(route, PRESENCE);
        for _ in 0..1000 {
            store.set(route, PRESENCE, Presence::Connecting);
            let session = Some(crate::proto::SessionId::new(3));
            store.set(route, PRESENCE, Presence::Alive { session });
        }

        let alive = Presence::Alive {
            session: Some(crate::proto::SessionId::new(3)),
        };
        assert_eq!(slow.try_recv(), Ok(Some(alive)));
        assert_eq!(slow.try_recv(), Ok(None));
        let late = store.follow(route, PRESENCE);
        assert_eq!(late.try_recv(), Ok(Some(alive)));
    }

    fn table(hash: u32) -> Arc<RpcRegistry> {
        Arc::new(RpcRegistry::from_entries(
            Vec::new(),
            Vec::new(),
            Some(hash),
            None,
        ))
    }

    fn settings_of(table: &Arc<RpcRegistry>) -> Arc<Settings> {
        Arc::new(Settings::new(
            Arc::clone(table),
            Some(1),
            Default::default(),
        ))
    }

    /// A new table drops the settings read with the old one, and settings
    /// read with any table but the one held are never kept, so a receiver
    /// never gets settings paired with another table.
    #[test]
    fn the_store_holds_settings_only_for_its_current_table() {
        let mut store = Store::default();
        let route = DeviceRoute::root();
        let (old, new) = (table(1), table(2));
        store.set_registry(route, Ok(Arc::clone(&old)));
        store.set_settings(route, settings_of(&old));

        store.set_registry(route, Ok(Arc::clone(&new)));
        assert!(matches!(store.follow(route, SETTINGS).try_recv(), Ok(None)));
        store.set_settings(route, settings_of(&old));
        assert!(matches!(store.follow(route, SETTINGS).try_recv(), Ok(None)));
        store.set_settings(route, settings_of(&new));
        let held = store.follow(route, SETTINGS).try_recv().unwrap().unwrap();
        assert!(Arc::ptr_eq(held.rpc_registry(), &new));
    }

    /// A device no receiver follows any more leaves the store unless the store
    /// holds a value of it, so following routes where nothing is grows
    /// nothing.
    #[test]
    fn a_device_no_one_follows_that_holds_nothing_is_forgotten() {
        let mut store = Store::default();
        let (held, empty): (DeviceRoute, DeviceRoute) =
            ("/1".parse().unwrap(), "/2".parse().unwrap());
        store.set(held, PRESENCE, Presence::Connecting);
        drop([store.follow(held, PRESENCE), store.follow(empty, PRESENCE)]);

        let waker = futures_util::task::noop_waker();
        assert!(store.prune_gone(&mut Context::from_waker(&waker)));

        assert_eq!(store.devices.keys().copied().collect::<Vec<_>>(), [held]);
    }

    /// A device lost already keeps the moment it was lost and why when every
    /// device is made lost.
    #[test]
    fn a_device_lost_already_keeps_its_moment_and_its_cause() {
        let mut store = Store::default();
        let route = DeviceRoute::root();
        let since = std::time::Instant::now() - Duration::from_secs(60);
        let quiet = Presence::Lost {
            since,
            cause: Some(LostCause::Quiet),
        };
        store.set(route, PRESENCE, quiet);

        store.mark_lost();

        assert_eq!(store.value(route, PRESENCE), Some(quiet));
    }

    /// Every device made lost is lost at that moment on the paused clock, as
    /// the proxy was lost.
    #[tokio::test(start_paused = true)]
    async fn a_device_made_lost_is_dated_on_the_paused_clock() {
        let mut store = Store::default();
        let route = DeviceRoute::root();
        store.set(route, PRESENCE, Presence::Connecting);
        tokio::time::sleep(Duration::from_secs(60)).await;

        store.mark_lost();

        let since = tokio::time::Instant::now().into_std();
        let cause = Some(LostCause::ProxyLost);
        assert_eq!(
            store.value(route, PRESENCE),
            Some(Presence::Lost { since, cause })
        );
    }

    /// Setting changes are queued in full, and a receiver that overflows its
    /// queue is told how many it missed.
    #[test]
    fn a_setting_change_receiver_that_overflows_learns_it_lagged() {
        let mut store = Store::default();
        let route = DeviceRoute::root();
        let changes = store.follow(route, CHANGES);
        let sent = CHANGE_QUEUE_LEN as u32 + 10;
        for seq in 0..sent {
            store.set(route, CHANGES, change(seq));
        }
        for seq in 0..CHANGE_QUEUE_LEN as u32 {
            assert_eq!(
                changes.try_recv().unwrap().map(|change| change.seq),
                Some(Some(seq))
            );
        }

        store.set(route, CHANGES, change(sent));
        assert_eq!(changes.try_recv().err(), Some(RecvError::Lagged(10)));
        assert_eq!(
            changes.try_recv().unwrap().map(|change| change.seq),
            Some(Some(sent))
        );
    }

    /// A store that ends makes the devices it followed lost first, then ends
    /// every receiver, and each that follows later.
    #[test]
    fn an_ended_store_loses_its_devices_then_ends_every_receiver() {
        let mut store = Store::default();
        let route = DeviceRoute::root();
        let presence = store.follow(route, PRESENCE);

        store.mark_lost();
        store.end_all(Some(End::Stopped));

        assert!(matches!(
            presence.try_recv(),
            Ok(Some(Presence::Lost { .. }))
        ));
        assert_eq!(presence.try_recv(), Err(RecvError::Stopped));
        let late = store.follow(route, METADATA);
        assert_eq!(
            late.recv_timeout(Duration::from_secs(1)).err(),
            Some(RecvError::Stopped)
        );
    }

    /// A route list follows only once the routes of a subtree that holds its
    /// scope are known, and at once from then on.
    #[test]
    fn a_route_list_waits_until_its_subtree_is_listed() {
        let mut store = Store::default();
        let below: DeviceRoute = "/1".parse().unwrap();
        let routes = store.follow_routes(Scope::subtree(below));
        assert!(matches!(routes.try_recv(), Ok(None)));

        store.list(DeviceRoute::root(), ["/2".parse().unwrap()]);
        assert_eq!(routes.try_recv(), Ok(Some(Vec::new())));
        store.list(DeviceRoute::root(), [below]);
        assert_eq!(routes.try_recv(), Ok(Some(vec![below])));
        let late = store.follow_routes(Scope::subtree(below));
        assert_eq!(late.try_recv(), Ok(Some(vec![below])));
    }
}
