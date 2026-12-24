//! What a test or a terminal sees a served layout do, and the packets it puts in.

use crate::proto::DeviceRoute;
use crate::tio::packet::Packet;
use std::net::SocketAddr;
use std::sync::Mutex;

/// Something a boot of a layout did or heard.
#[derive(Debug)]
pub enum Event<'a> {
    /// A device came up.
    Booted {
        /// Where it is.
        route: DeviceRoute,
        /// The session it came up in.
        session: u32,
        /// The hash of its table.
        hash: u32,
    },
    /// It took `peer` as its host.
    Connected(SocketAddr),
    /// It turned `peer` away while it served another.
    Refused(SocketAddr),
    /// Its host `peer` left, or was dropped.
    Ended(SocketAddr),
    /// Its host sent `packet`.
    Received(&'a Packet),
    /// The layout sent `packet`, whether or not a host was there to take it.
    Sent(&'a Packet),
    /// A device noted something for a person watching.
    Note(&'a str),
}

/// Watches a layout's boots, and hands it packets to take in.
pub trait Watch: Send + Sync {
    /// Sees what boot `boot` did.
    fn saw(&self, _boot: u32, _event: Event<'_>) {}

    /// The packets to put in now. A request is asked of the device at its route from within, its
    /// answer dropped, and any other packet goes to the host as the layout's.
    fn inject(&self) -> Vec<Packet> {
        Vec::new()
    }
}

impl Watch for () {}

/// The requests a layout's devices are asked from within, which no host sees.
#[derive(Debug, Default)]
pub struct Asks(Mutex<Vec<Packet>>);

impl Asks {
    /// Asks the device at `route` `name` with `args`, at the layout's next step.
    ///
    /// # Panics
    ///
    /// Panics if the request does not fit a packet.
    pub fn ask(&self, route: DeviceRoute, name: &str, args: &[u8]) {
        let request = Packet::rpc_request(name, args, 0, route).expect("a request fits");
        crate::chan::lock(&self.0).push(request);
    }
}

impl Watch for Asks {
    fn inject(&self) -> Vec<Packet> {
        std::mem::take(&mut *crate::chan::lock(&self.0))
    }
}
