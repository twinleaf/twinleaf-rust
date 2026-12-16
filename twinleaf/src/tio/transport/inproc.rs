//! Endpoints in this process that an `inproc://` URL names, each connection to one a pipe.

use super::task::ByteStream;
use std::collections::BTreeMap;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Mutex;
use tokio::io::DuplexStream;
use tokio::sync::mpsc;

/// How much each direction of a connection's pipe holds.
const PIPE: usize = 64 * 1024;

/// A connection to an endpoint, and the address it names its peer by.
type Connected = (DuplexStream, SocketAddr);

/// The endpoints that listen, by number, and the number the next endpoint or connection takes.
static LISTENING: Mutex<(BTreeMap<u16, mpsc::UnboundedSender<Connected>>, u16)> =
    Mutex::new((BTreeMap::new(), 0));

/// An endpoint that takes connections until it is dropped.
#[derive(Debug)]
pub struct Endpoint {
    number: u16,
    connections: mpsc::UnboundedReceiver<Connected>,
}

impl Default for Endpoint {
    fn default() -> Endpoint {
        let (taken, connections) = mpsc::unbounded_channel();
        let mut listening = crate::chan::lock(&LISTENING);
        listening.0.retain(|_, taken| !taken.is_closed());
        let number = (1..=u16::MAX)
            .map(|step| listening.1.wrapping_add(step))
            .find(|number| !listening.0.contains_key(number));
        let number = number.expect("an endpoint number free");
        listening.0.insert(number, taken);
        listening.1 = number;
        Endpoint {
            number,
            connections,
        }
    }
}

impl Endpoint {
    /// The URL that connects to it.
    pub fn url(&self) -> String {
        format!("inproc://{}", self.number)
    }

    /// Waits for the next connection. Never returns while there is none.
    pub async fn accept(&mut self) -> Connected {
        self.connections
            .recv()
            .await
            .expect("the endpoint holds its sender")
    }
}

impl ByteStream for DuplexStream {}

/// Connects to the endpoint numbered `number`, and returns the connection's end of the pipe.
///
/// # Errors
///
/// Returns [`io::ErrorKind::ConnectionRefused`] if no endpoint has that number.
pub(crate) fn connect(number: &str) -> io::Result<DuplexStream> {
    let mut listening = crate::chan::lock(&LISTENING);
    listening.1 = listening.1.wrapping_add(1);
    let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, listening.1));
    let endpoint = number
        .parse()
        .ok()
        .and_then(|number: u16| listening.0.get(&number));
    let refused = || {
        io::Error::new(
            io::ErrorKind::ConnectionRefused,
            format!("no endpoint inproc://{number}"),
        )
    };
    let (ours, theirs) = tokio::io::duplex(PIPE);
    endpoint
        .ok_or_else(refused)?
        .send((theirs, peer))
        .map_err(|_| refused())?;
    Ok(ours)
}
