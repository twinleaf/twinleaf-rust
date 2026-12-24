//! What the device of a scenario did across its boots, as the checker of `faults` reads it.

use crate::proto::rpc::Method;
use crate::proto::DeviceRoute;
use crate::sim::{Asks, Event, Watch};
use crate::tio::packet::{Packet, Payload};
use std::sync::Mutex;

/// The stream whose `session` column holds the session that took each sample.
pub(crate) const STATUS: u8 = 2;

/// Something a boot of the layout did, by the boot's index.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Did {
    /// The device at the root, or the hub child, came up in `session` with the table `hash`.
    Booted {
        child: bool,
        session: u32,
        hash: u32,
    },
    /// It accepted the connection it numbers next, from 0.
    Accepted,
    /// Its connection `connection` ended.
    Ended { connection: u32 },
    /// It was asked `name` with `args` on `connection`, at the root or the hub child.
    Asked {
        connection: u32,
        child: bool,
        name: String,
        args: Vec<u8>,
    },
}

/// What hears each thing a boot did.
type Log = Box<dyn Fn(u32, Did) + Send>;

/// What a scenario saw the layout do across its boots, and the requests it puts in.
#[derive(Default)]
pub(crate) struct Recorder {
    seen: Mutex<Seen>,
    asks: Asks,
    log: Mutex<Option<Log>>,
}

/// The counts and packets a [`Recorder`] keeps.
#[derive(Default)]
struct Seen {
    accepted: usize,
    served: u32,
}

impl Watch for Recorder {
    fn saw(&self, boot: u32, event: Event<'_>) {
        let did = {
            let mut seen = crate::chan::lock(&self.seen);
            match event {
                Event::Booted {
                    route,
                    session,
                    hash,
                } => Some(Did::Booted {
                    child: !route.is_empty(),
                    session,
                    hash,
                }),
                Event::Connected(_) => {
                    (seen.accepted, seen.served) = (seen.accepted + 1, seen.served + 1);
                    Some(Did::Accepted)
                }
                Event::Refused(_) => {
                    seen.accepted += 1;
                    None
                }
                Event::Ended(_) => Some(Did::Ended {
                    connection: seen.served - 1,
                }),
                Event::Received(packet) => {
                    let Payload::RpcRequest(request) = packet.payload() else {
                        return;
                    };
                    let name = match request.method {
                        Method::ByName(name) => String::from_utf8_lossy(name).into_owned(),
                        Method::ById(id) => format!("{id:?}"),
                    };
                    let (child, args) = (!packet.route().is_empty(), request.args.to_vec());
                    Some(Did::Asked {
                        connection: seen.served - 1,
                        child,
                        name,
                        args,
                    })
                }
                Event::Note(_) | Event::Sent(_) => None,
            }
        };
        if let Some(did) = did {
            if let Some(log) = crate::chan::lock(&self.log).as_ref() {
                log(boot, did);
            }
        }
    }

    fn inject(&self) -> Vec<Packet> {
        self.asks.inject()
    }
}

impl Recorder {
    /// Hands `log` each thing the layout does from now on.
    pub(crate) fn log(&self, log: impl Fn(u32, Did) + Send + 'static) {
        *crate::chan::lock(&self.log) = Some(Box::new(log));
    }

    /// How many connections it accepted, the refused ones too.
    pub(crate) fn accepted(&self) -> usize {
        crate::chan::lock(&self.seen).accepted
    }

    /// Asks the device at `route` `name` with `args` from within, where no host sees it.
    pub(crate) fn ask(&self, route: DeviceRoute, name: &str, args: &[u8]) {
        self.asks.ask(route, name, args);
    }
}
