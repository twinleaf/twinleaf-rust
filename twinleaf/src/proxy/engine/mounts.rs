//! The clients' [`Mount`]s of one link, and what each client's watches
//! follow there.

use crate::chan::lock;
use crate::proto::{DeviceRoute, RouteError, SessionId};
use crate::proxy::outbox::{ClientError, Outbox};
use crate::session::{SettingChange, Update, Watch};
use crate::tio::packet::Packet;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Where a client sees a subtree of a link's device. It maps routes between
/// the two.
#[derive(Debug, Clone, Copy)]
pub(in crate::proxy) struct Place {
    /// The subtree of the link's device that the client sees.
    pub(in crate::proxy) source: DeviceRoute,
    /// Where the client sees the subtree.
    pub(in crate::proxy) prefix: DeviceRoute,
}

impl Place {
    /// Returns the route on the link of `route`, a route the client sees, or
    /// `None` if it is outside the subtree.
    ///
    /// # Errors
    ///
    /// Returns an error if the route on the link would be deeper than a
    /// route can be.
    pub(in crate::proxy) fn to_device(
        self,
        route: DeviceRoute,
    ) -> Option<Result<DeviceRoute, RouteError>> {
        route
            .starts_with(&self.prefix)
            .then(|| route.rerooted(&self.prefix, &self.source))
    }

    /// Returns the subtree on the link that the client sees at or below
    /// `route`, or `None` if it sees nothing of the link there. That is the
    /// route's own subtree for a route in the subtree, and the whole subtree
    /// for a route above the prefix.
    pub(in crate::proxy) fn subtree_at(self, route: DeviceRoute) -> Option<DeviceRoute> {
        match self.to_device(route) {
            Some(device) => device.ok(),
            None => self.prefix.starts_with(&route).then_some(self.source),
        }
    }
}

/// What one watch of a client follows through one of its mounts, its routes
/// given on the link. It follows nothing through a mount that shows none of it.
#[derive(Default)]
pub(in crate::proxy) struct Follow {
    /// The state of one device.
    pub(in crate::proxy) device: Option<Watch>,
    /// The routes heard in a subtree, and the list they go in.
    pub(in crate::proxy) routes: Option<(DeviceRoute, ListPart)>,
}

impl Follow {
    /// Whether the watch follows nothing of the link.
    pub(in crate::proxy) fn is_empty(&self) -> bool {
        self.device.is_none() && self.routes.is_none()
    }
}

/// The routes one watch lists, over every mount of the client that shows
/// some. Each mount sets its own part, and each change goes to the client as
/// the whole list, once every part is set.
struct List {
    /// The watch the list is for.
    id: u16,
    outbox: Arc<Outbox>,
    parts: Mutex<Vec<Option<Vec<DeviceRoute>>>>,
}

/// One mount's part of the routes a watch lists.
pub(in crate::proxy) struct ListPart {
    list: Arc<List>,
    part: usize,
}

impl ListPart {
    /// Returns the `parts` parts of the list of watch `id` of the client of
    /// `outbox`, none set yet.
    pub(in crate::proxy) fn of(id: u16, outbox: &Arc<Outbox>, parts: usize) -> Vec<ListPart> {
        let list = Arc::new(List {
            id,
            outbox: Arc::clone(outbox),
            parts: Mutex::new(vec![None; parts]),
        });
        let part = |part| ListPart {
            list: Arc::clone(&list),
            part,
        };
        (0..parts).map(part).collect()
    }

    /// Sets the part to `routes`, which the client sees.
    fn set(&self, routes: Vec<DeviceRoute>) {
        let mut parts = lock(&self.list.parts);
        parts[self.part] = Some(routes);
        if parts.iter().all(Option::is_some) {
            let all = parts.iter().flatten().flatten();
            let update =
                Update::Routes(all.map(|route| route.as_slice().to_vec().into()).collect());
            self.list.outbox.update(self.list.id, &update);
        }
    }
}

/// One client's mount of a subtree of the link, the client's [`Outbox`], and
/// what the client's watches follow through it.
pub(in crate::proxy) struct Mount {
    place: Place,
    outbox: Arc<Outbox>,
    /// What each watch follows here, by the id of its `proxy.watch`.
    watches: BTreeMap<u16, Fed>,
}

/// What one watch follows through a mount, and the identity of the table its
/// last announced setting was recorded under.
struct Fed {
    follow: Follow,
    named: Option<Identity>,
}

/// The hash and session of a table, or `None` for no table.
type Identity = Option<(Option<u32>, Option<SessionId>)>;

impl Mount {
    /// Returns the mount that the client of `outbox` sees at `place`.
    pub(in crate::proxy) fn new(place: Place, outbox: &Arc<Outbox>) -> Mount {
        Mount {
            place,
            outbox: Arc::clone(outbox),
            watches: BTreeMap::new(),
        }
    }

    /// Returns `packet` at the route the client sees, or `None` for a packet
    /// outside the mount or one whose route there would be deeper than a
    /// route can be. A link status whose route is above the subtree concerns
    /// the subtree's root.
    fn shown(&self, packet: &Packet) -> Option<Packet> {
        let (Place { source, prefix }, mut route) = (self.place, packet.route());
        if packet.link_status().is_some() && source.starts_with(&route) {
            route = source;
        }
        let Ok(shown) = route.rerooted(&source, &prefix) else {
            if let Ok(below) = source.relative_route(&route) {
                log::warn!("Dropping a packet whose route {below} exceeds the max depth");
            }
            return None;
        };
        Some(packet.with_route(shown))
    }

    /// Queues `packet` ahead of the client's stream, at the route the client
    /// sees, such as the answer to one of its requests.
    pub(super) fn urgent(&self, packet: &Packet) {
        if let Some(shown) = self.shown(packet) {
            self.outbox.urgent(shown);
        }
    }

    /// Puts `packet` on the client's stream if it falls in the mount, at the
    /// route the client sees.
    pub(super) fn stream(&self, packet: &Packet) {
        if let Some(shown) = self.shown(packet) {
            self.outbox.stream(shown);
        }
    }

    /// Has watch `id` follow what `follow` names, in place of what it
    /// followed here before, and queues `state`, the updates of the state its
    /// device has now, for it.
    pub(super) fn follow(&mut self, id: u16, follow: Follow, state: &[Update]) {
        self.watches.remove(&id);
        if !follow.is_empty() {
            let named = None;
            self.watches.insert(id, Fed { follow, named });
        }
        for update in state {
            self.outbox.update(id, update);
        }
    }

    /// Returns the device whose state each watch here follows.
    pub(super) fn devices(&self) -> impl Iterator<Item = Watch> + '_ {
        self.watches.values().filter_map(|fed| fed.follow.device)
    }

    /// Queues `update` for each watch that follows `watch`.
    pub(super) fn update(&self, watch: Watch, update: &Update) {
        for (id, fed) in &self.watches {
            if fed.follow.device == Some(watch) {
                self.outbox.update(*id, update);
            }
        }
    }

    /// Queues `change`, a setting the device at `route` announced, for each
    /// watch that follows the device, after the table it was recorded under
    /// unless that table is the one of the watch's setting before.
    pub(super) fn change(&mut self, route: DeviceRoute, change: &SettingChange) {
        let table = change.rpc_registry();
        let identity = table.map(|table| (table.hash, table.session));
        let watch = Watch {
            route,
            table: false,
        };
        for (id, fed) in &mut self.watches {
            if fed.follow.device != Some(watch) {
                continue;
            }
            if fed.named != Some(identity) {
                self.outbox.update(*id, &Update::recorded(table));
                fed.named = Some(identity);
            }
            self.outbox.update(*id, &Update::setting(change.clone()));
        }
    }

    /// Sends each watch that lists the routes of a subtree, and that `which`
    /// picks by its id and the subtree, those among `heard`, the routes heard
    /// on the link.
    pub(super) fn list(&self, which: impl Fn(u16, &DeviceRoute) -> bool, heard: &[DeviceRoute]) {
        let Place { source, prefix } = self.place;
        for (id, fed) in &self.watches {
            let Some((subtree, part)) = &fed.follow.routes else {
                continue;
            };
            if which(*id, subtree) {
                let below = heard.iter().filter(|heard| heard.starts_with(subtree));
                let shown = below.filter_map(|heard| heard.rerooted(&source, &prefix).ok());
                part.set(shown.collect());
            }
        }
    }

    /// Lets the client go for `error`.
    pub(super) fn end(&self, error: ClientError) {
        self.outbox.end(error);
    }
}
