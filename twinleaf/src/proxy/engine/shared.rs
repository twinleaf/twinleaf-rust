//! What the engine shares with its trackers, the clients' mounts, the
//! requests to the link's devices, and the table loads.

use super::mounts::Mount;
use super::settings::Ticket;
use crate::data::MetadataQuery;
use crate::proto::DeviceRoute;
use crate::rt::Supervisor;
use crate::session::rpc::{PendingReply, RpcRegistry, RpcRegistryError};
use crate::session::{RawCallResult, Update, Watch};
use crate::tio::packet::Packet;
use std::collections::BTreeMap;
use tokio_util::task::JoinMap;

/// A request to a device of the link, and who takes its outcome.
pub(in crate::proxy) struct Request {
    pub(in crate::proxy) packet: Packet,
    pub(in crate::proxy) asker: Asker,
}

/// Who asked one of the engine's requests.
pub(in crate::proxy) enum Asker {
    Metadata(MetadataQuery),
    /// A table load, which awaits the outcome.
    Table(crate::chan::Sender<RawCallResult>),
    /// The snapshot of the settings of the device at the route, by its number.
    Snapshot(DeviceRoute, u64, Ticket),
}

impl Request {
    /// Returns the call of `name` with `args` at `route` that `asker` asks, or
    /// `asker` if the call does not fit a packet.
    pub(super) fn new(
        route: DeviceRoute,
        name: &str,
        args: &[u8],
        asker: Asker,
    ) -> Result<Request, Asker> {
        match Packet::rpc_request(name, args, 0, route) {
            Ok(packet) => Ok(Request { packet, asker }),
            Err(_) => Err(asker),
        }
    }
}

/// What the engine shares with its trackers, which is where they put what
/// they learn of a device and how they ask it.
pub(super) struct Shared {
    /// The URL of the link, which each presence carries.
    pub(super) url: String,
    /// The clients the engine feeds, by the number of each client's port.
    pub(super) mounts: BTreeMap<u64, Mount>,
    /// What the engine and its table loads ask of the devices, until
    /// [`Engine::work`](super::Engine::work) hands it out.
    pub(super) asks: (crate::chan::Sender<Request>, crate::chan::Receiver<Request>),
    /// Runs the table loads.
    tasks: Supervisor,
    /// The table load of each device whose tracker is loading.
    pub(super) loads: JoinMap<DeviceRoute, Option<Result<RpcRegistry, RpcRegistryError>>>,
    /// The number of the last snapshot of settings started.
    pub(super) snapshots: u64,
}

impl Shared {
    /// Returns the shared state of the link to `url`, with no client yet.
    /// Table loads run on `tasks`.
    pub(super) fn new(url: &str, tasks: &Supervisor) -> Shared {
        Shared {
            url: url.to_string(),
            mounts: BTreeMap::new(),
            asks: crate::chan::unbounded(),
            tasks: tasks.clone(),
            loads: JoinMap::new(),
            snapshots: 0,
        }
    }

    /// Starts a load of the table of the device at `route`, in place of one
    /// under way.
    pub(super) fn load(&mut self, route: DeviceRoute) {
        let asks = self.asks.0.clone();
        let load = RpcRegistry::load_with(move |name, args| {
            let (resolve, reply) = crate::chan::bounded(1);
            match Request::new(route, name, args, Asker::Table(resolve)) {
                Ok(request) => {
                    let _ = asks.send(request);
                }
                Err(_) => log::warn!("the RPC name {name} does not fit a packet"),
            }
            PendingReply { reply }
        });
        let name = format_args!("RPC table of {route}");
        self.tasks.spawn_in_map(&mut self.loads, route, name, load);
    }

    /// Queues `update` for each watch that follows the device at `route`, its
    /// RPC table and settings with `table`, or the rest of its state.
    pub(super) fn update(&self, route: DeviceRoute, table: bool, update: &Update) {
        for mount in self.mounts.values() {
            mount.update(Watch { route, table }, update);
        }
    }

    /// Queues `answer`, the answer to a request of the client of `port`, for
    /// the client, if it is still there.
    pub(super) fn answer(&self, port: u64, answer: &Packet) {
        match self.mounts.get(&port) {
            Some(mount) => mount.urgent(answer),
            None => log::trace!("port {port} of {} left before its answer", self.url),
        }
    }
}
