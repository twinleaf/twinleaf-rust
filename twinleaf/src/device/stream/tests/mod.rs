mod history;
#[cfg(all(test, shuttle))]
mod shuttle;
mod state;

use super::*;
use crate::data::fixtures;
use crate::data::Change;
use crate::proto::rpc::Method;
use crate::proto::SampleNumber;
use crate::proto::SessionId as WireSessionId;
use crate::rt::Supervisor;
use crate::session::tests::packets::{announcement, description};
use crate::session::{decode, RecvError, Update};
use crate::session::{LostCause, MetadataState, Presence};
use crate::session::{Session, TestProxy};
use crate::session::{CHANGES, METADATA, PRESENCE, REGISTRY, SETTINGS};
use crate::tio::packet::Packet;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// The whole tree, as a root tree view covers it.
fn everything() -> Scope {
    Scope {
        route: DeviceRoute::root(),
        depth: DeviceRoute::MAX_HOPS,
    }
}

fn exactly(route: &str) -> Scope {
    Scope {
        route: route.parse().expect("a valid route"),
        depth: 0,
    }
}

/// The next request of the pump, which asks no one but the proxy, as its
/// method, id and arguments.
fn request(proxy: &TestProxy) -> (String, u16, Vec<u8>) {
    let packet = proxy.sent.try_recv().expect("the pump makes a request");
    let packet::Payload::ProxyTx(request) = packet.payload() else {
        panic!("the pump asked {}", packet.route());
    };
    let Method::ByName(name) = request.method else {
        panic!("a control request names its method");
    };
    let name = String::from_utf8_lossy(name).into_owned();
    (name, request.id.value(), request.args.to_vec())
}

/// The watch the pump requested next, as its id and what it follows.
fn watch_request(proxy: &TestProxy) -> (u16, Watch) {
    let (name, id, args) = request(proxy);
    assert_eq!(name, WATCH);
    (id, decode(&args).unwrap())
}

fn device(route: DeviceRoute) -> Watch {
    Watch {
        route,
        table: false,
    }
}

fn table(route: DeviceRoute) -> Watch {
    Watch { route, table: true }
}

/// Hands the pump `update` as the proxy's replies to watch `id`.
fn reply_update(proxy: &TestProxy, id: u16, update: &Update) {
    for part in crate::session::parts(id, update) {
        proxy.send(part);
    }
}

/// The update of the metadata of the device in `session`, as the proxy
/// sends it.
fn metadata_update(session: u32) -> Update {
    let records = description(DeviceRoute::root(), session).into_iter();
    Update::Metadata(Some(
        records
            .map(|packet| packet.as_bytes().to_vec().into())
            .collect(),
    ))
}

fn routes_update(routes: &[DeviceRoute]) -> Update {
    Update::Routes(
        routes
            .iter()
            .map(|route| route.as_slice().to_vec().into())
            .collect(),
    )
}

fn table_update(hash: u32) -> Update {
    let table = (Some(hash), None, vec![("test.gain".to_string(), 0xA742)]);
    Update::Table(Ok(table), None)
}

fn settings_update(hash: u32, version: u32) -> Update {
    let values = BTreeMap::from([("test.gain".to_string(), vec![2u8].into())]);
    Update::Settings(Some(hash), Some(version), values)
}

/// Runs `test` on a clock that moves only while nothing else does.
fn paused(test: impl std::future::Future<Output = ()>) {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build().unwrap();
    runtime.block_on(test);
}
