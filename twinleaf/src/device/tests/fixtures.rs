//! Test fixtures for `device`, layouts and a proxy served in this process and a connection
//! through it.

use crate::device::Connection;
use crate::proto::DeviceRoute;
use crate::proxy::Proxy;
use crate::session::{Layout, Mount, ProxyAddress, Purpose, Session};
use crate::sim::Served;
use crate::tio::tests::WAIT;
use std::io;

/// Opens `url` through `proxy`, as [`Connection::open`] does through the
/// proxy `TWINLEAF_PROXY` names.
pub(crate) fn open_through(proxy: &Proxy, url: &str) -> io::Result<Connection> {
    let proxy = ProxyAddress {
        url: proxy.endpoint(),
        ensure: None,
    };
    Session::open(&proxy, url, Purpose::Use, WAIT).map(Connection::over)
}

/// The layout that mounts each of `devices` at a prefix of its own, and
/// the prefixes.
pub(crate) fn each_at_its_own_prefix(devices: &[Served]) -> (Layout, Vec<DeviceRoute>) {
    let prefixes: Vec<DeviceRoute> = (1..=devices.len())
        .map(|place| format!("/{place}").parse().unwrap())
        .collect();
    let mounts = devices.iter().zip(&prefixes).map(|(device, prefix)| Mount {
        url: device.url.clone(),
        source: DeviceRoute::root(),
        prefix: *prefix,
    });
    let layout = Layout {
        mounts: mounts.collect(),
    };
    (layout, prefixes)
}
