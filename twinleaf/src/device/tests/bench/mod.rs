//! The app's API against layouts served in this process, through a proxy in this process.

mod connection;
#[cfg(feature = "json")]
mod description;

use super::fixtures::each_at_its_own_prefix;
use crate::device::Connection;
use crate::proto::DeviceRoute;
use crate::proxy::tests::fixtures::NAME;
use crate::proxy::tests::fixtures::{device, proxied, proxy};
use crate::proxy::{tests::fixtures::options, HostOptions, Proxy};
use crate::session::Layout;
use crate::sim::Served;
use crate::tio::tests::WAIT;
