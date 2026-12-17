//! A layout served to one host at a time on a TCP or UDP port, as a device on a network is.

use super::{Bench, Config, Event, Watch};
use crate::net::{TcpListener, TcpStream, UdpSocket};
use crate::proto::rpc::Method;
use crate::tio::packet::{Packet, Payload};
use crate::tio::transport::codec::{tcp, udp, Error};
use bytes::BytesMut;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::Instant;

/// How long a layout has run when it is served, so it acquires from the moment it is up.
const RUNNING: Duration = Duration::from_secs(2);

/// How long a UDP host goes unheard before another address may take its place.
const UNHEARD: Duration = Duration::from_secs(2);

/// The port a layout listens on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listen {
    /// A TCP port, which serves one connection at a time and closes each other at once.
    Tcp(SocketAddr),
    /// A UDP port, whose host is the address that spoke until another speaks after it went
    /// unheard for two seconds or a reply to it came back unreachable.
    Udp(SocketAddr),
    /// An endpoint in this process that an `inproc://` URL names, which serves as a TCP port does.
    #[cfg(not(turmoil))]
    Process,
}

impl Listen {
    /// Binds the port.
    ///
    /// # Errors
    ///
    /// Returns the error binding failed with.
    pub async fn bind(self) -> io::Result<Listener> {
        Ok(Listener(match self {
            Listen::Tcp(address) => Port::Stream {
                listener: Accept::Tcp(TcpListener::bind(address).await?),
                peer: None,
            },
            Listen::Udp(address) => Port::Udp {
                socket: UdpSocket::bind(address).await?,
                peer: None,
            },
            #[cfg(not(turmoil))]
            Listen::Process => Port::Stream {
                listener: Accept::Process(crate::tio::transport::Endpoint::default()),
                peer: None,
            },
        }))
    }
}

/// A bound port, which [`serve`] serves a layout on.
pub struct Listener(Port);

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Listener").field(&self.url()).finish()
    }
}

impl Listener {
    /// The URL a proxy opens it at.
    ///
    /// # Errors
    ///
    /// Returns the error reading its address failed with.
    pub fn url(&self) -> io::Result<String> {
        Ok(match &self.0 {
            Port::Stream {
                listener: Accept::Tcp(listener),
                ..
            } => format!("tcp://{}", listener.local_addr()?),
            #[cfg(not(turmoil))]
            Port::Stream {
                listener: Accept::Process(endpoint),
                ..
            } => endpoint.url(),
            Port::Udp { socket, .. } => format!("udp://{}", socket.local_addr()?),
        })
    }
}

/// Serves `bench` on `listener` until the task that runs it ends, at the pace of its beat. A reset
/// of the device at the root lets its host go, as the board's socket closes.
pub async fn serve(mut bench: Bench, Listener(mut port): Listener) {
    let born = Instant::now() - RUNNING;
    let mut beat = tokio::time::interval(bench.beat());
    let root = |bench: &Bench| {
        let devices = bench.devices();
        devices
            .iter()
            .find(|device| device.route.is_empty())
            .map(|device| device.session())
    };
    let mut session = root(&bench);
    loop {
        for packet in bench.watch.inject() {
            match packet.payload() {
                Payload::RpcRequest(request) => match request.method {
                    Method::ByName(name) => {
                        bench.ask(packet.route(), &String::from_utf8_lossy(name), request.args)
                    }
                    Method::ById(_) => {}
                },
                _ => bench.up.push(packet),
            }
        }
        if let Some(left) = port.send(std::mem::take(&mut bench.up)).await {
            bench.watch.saw(bench.boot, Event::Ended(left));
        }
        let reset = std::mem::replace(&mut session, root(&bench)) != session;
        if let Some(left) = reset.then(|| port.drop_peer()).flatten() {
            bench.watch.saw(bench.boot, Event::Ended(left));
        }
        let heard = tokio::select! {
            biased;
            heard = port.hear() => heard,
            _ = beat.tick() => Heard::Beat,
        };
        bench.now_ns = born.elapsed().as_nanos() as u64;
        let sent = match heard {
            Heard::Beat => {
                bench.tick();
                Vec::new()
            }
            Heard::Came {
                peer,
                replaced,
                sent,
            } => {
                if let Some(replaced) = replaced {
                    bench.watch.saw(bench.boot, Event::Ended(replaced));
                }
                bench.watch.saw(bench.boot, Event::Connected(peer));
                sent
            }
            Heard::Refused(peer) => {
                bench.watch.saw(bench.boot, Event::Refused(peer));
                Vec::new()
            }
            Heard::Sent(sent) => sent,
            Heard::Left(peer) => {
                bench.watch.saw(bench.boot, Event::Ended(peer));
                Vec::new()
            }
            Heard::Nothing => Vec::new(),
            Heard::Closed => return,
        };
        for packet in sent {
            match packet {
                Ok(packet) => {
                    bench.watch.saw(bench.boot, Event::Received(&packet));
                    bench.handle(&packet);
                }
                Err(error) => bench.watch.saw(
                    bench.boot,
                    Event::Note(&format!("ignored what does not decode, {error:?}")),
                ),
            }
        }
    }
}

/// What a port heard, or the beat.
enum Heard {
    /// The beat came round.
    Beat,
    /// `peer` is the host from now on, in place of `replaced`, and sent `sent` as it came.
    Came {
        peer: SocketAddr,
        replaced: Option<SocketAddr>,
        sent: Vec<Result<Packet, Error>>,
    },
    /// `peer` came while another was served, and was turned away.
    Refused(SocketAddr),
    /// The host sent these.
    Sent(Vec<Result<Packet, Error>>),
    /// The host `peer` left.
    Left(SocketAddr),
    /// Nothing that changes the layout.
    Nothing,
    /// The port takes no one more.
    Closed,
}

/// The port a layout is served on, with the host it serves there.
enum Port {
    Stream {
        listener: Accept,
        peer: Option<Stream>,
    },
    Udp {
        socket: UdpSocket,
        peer: Option<Datagrams>,
    },
}

/// What takes the connections of a port that serves one at a time.
enum Accept {
    Tcp(TcpListener),
    #[cfg(not(turmoil))]
    Process(crate::tio::transport::Endpoint),
}

impl Accept {
    /// Waits for the next connection, with its peer and what the peer has read of it.
    async fn accept(&mut self) -> io::Result<(Box<dyn Pipe>, SocketAddr, Unread)> {
        match self {
            Accept::Tcp(listener) => {
                let (stream, address) = listener.accept().await?;
                let unread = Unread::of(&stream);
                Ok((Box::new(stream), address, unread))
            }
            #[cfg(not(turmoil))]
            Accept::Process(endpoint) => {
                let (stream, address) = endpoint.accept().await;
                Ok((Box::new(stream), address, Unread))
            }
        }
    }
}

/// A connection a host is served on.
trait Pipe: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Pipe for T {}

/// A host on a connection, and what it sent that is not yet a whole packet.
struct Stream {
    stream: Box<dyn Pipe>,
    address: SocketAddr,
    read: BytesMut,
    codec: tcp::Codec,
    unread: Unread,
}

/// A UDP host.
struct Datagrams {
    address: SocketAddr,
    heard: Instant,
    /// Whether a reply to it came back unreachable since it last spoke.
    unreachable: bool,
}

impl Port {
    /// Waits for what the port hears next.
    async fn hear(&mut self) -> Heard {
        match self {
            Port::Stream {
                listener,
                peer: peer @ None,
            } => match listener.accept().await {
                Ok((stream, address, unread)) => {
                    let (read, codec) = (BytesMut::new(), tcp::Codec::default());
                    *peer = Some(Stream {
                        stream,
                        address,
                        read,
                        codec,
                        unread,
                    });
                    Heard::Came {
                        peer: address,
                        replaced: None,
                        sent: Vec::new(),
                    }
                }
                Err(_) => Heard::Closed,
            },
            Port::Stream {
                listener,
                peer: peer @ Some(_),
            } => {
                let host = peer.as_mut().expect("a host");
                let read = tokio::select! {
                    biased;
                    read = host.stream.read_buf(&mut host.read) => read.ok().filter(|&len| len > 0),
                    refused = listener.accept() => return match refused {
                        Ok((_, address, _)) => Heard::Refused(address),
                        Err(_) => Heard::Closed,
                    },
                    () = host.unread.given_up() => None,
                };
                if read.is_none() {
                    return Heard::Left(peer.take().expect("a host").address);
                }
                let mut sent = Vec::new();
                loop {
                    match host.codec.decode(&mut host.read) {
                        Ok(Some(packet)) => sent.push(Ok(packet)),
                        Ok(None) => return Heard::Sent(sent),
                        Err(error @ Error::LostFraming(_)) => {
                            sent.push(Err(error));
                            return Heard::Sent(sent);
                        }
                        Err(error @ (Error::Invalid(_) | Error::TrailingBytes)) => {
                            sent.push(Err(error))
                        }
                    }
                }
            }
            Port::Udp { socket, peer } => {
                let mut buf = [0u8; crate::proto::packet::Packet::MAX_SIZE];
                let unheard = peer.as_ref().map(|host| host.heard + UNHEARD);
                let got = tokio::select! {
                    got = socket.recv_from(&mut buf) => got,
                    () = crate::chan::sleep_until(unheard.unwrap_or_else(Instant::now)), if unheard.is_some() => {
                        return Heard::Left(peer.take().expect("a host").address);
                    }
                };
                let (len, from) = match got {
                    Ok(got) => got,
                    Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {
                        if let Some(host) = peer {
                            host.unreachable = true;
                        }
                        return Heard::Nothing;
                    }
                    Err(_) => return Heard::Closed,
                };
                let sent = vec![udp::decode(&buf[..len])];
                let now = Instant::now();
                match peer {
                    Some(host) if host.address == from => {
                        (host.heard, host.unreachable) = (now, false);
                        Heard::Sent(sent)
                    }
                    Some(host) if !host.unreachable && now < host.heard + UNHEARD => {
                        Heard::Refused(from)
                    }
                    Some(_) | None => {
                        let replaced = peer.replace(Datagrams {
                            address: from,
                            heard: now,
                            unreachable: false,
                        });
                        Heard::Came {
                            peer: from,
                            replaced: replaced.map(|host| host.address),
                            sent,
                        }
                    }
                }
            }
        }
    }

    /// Sends the host `packets`, or drops them while it serves none, and returns the host if it
    /// can take no more.
    async fn send(&mut self, packets: Vec<Packet>) -> Option<SocketAddr> {
        if packets.is_empty() {
            return None;
        }
        match self {
            Port::Stream {
                peer: Some(host), ..
            } => {
                let mut bytes = BytesMut::new();
                packets
                    .iter()
                    .for_each(|packet| host.codec.encode(packet, &mut bytes));
                match host.unread.write(&mut *host.stream, &bytes).await {
                    true => None,
                    false => self.drop_peer(),
                }
            }
            Port::Udp {
                socket,
                peer: Some(host),
            } => {
                for packet in &packets {
                    let _ = socket.send_to(udp::encode(packet), host.address).await;
                }
                None
            }
            Port::Stream { peer: None, .. } | Port::Udp { peer: None, .. } => None,
        }
    }

    /// Lets the host go, and returns it.
    fn drop_peer(&mut self) -> Option<SocketAddr> {
        match self {
            Port::Stream { peer, .. } => peer.take().map(|host| host.address),
            Port::Udp { peer, .. } => peer.take().map(|host| host.address),
        }
    }
}

/// How long what the device wrote may go unread before it drops its peer. The firmware drops a
/// peer that has not acknowledged what it sent for 20 s, and turmoil, which has no
/// acknowledgements, gives a write's room back once the peer reads it.
#[cfg(turmoil)]
const UNACKNOWLEDGED: Duration = Duration::from_secs(20);

/// What the peer of a connection has read of what the device wrote, under turmoil.
#[cfg(turmoil)]
struct Unread {
    ends: (SocketAddr, SocketAddr),
    written: u64,
    read: u64,
    since: Instant,
}

#[cfg(turmoil)]
impl Unread {
    fn of(stream: &TcpStream) -> Unread {
        let ends = (
            stream.local_addr().expect("an address"),
            stream.peer_addr().expect("a peer"),
        );
        Unread {
            ends,
            written: 0,
            read: 0,
            since: Instant::now(),
        }
    }

    /// Takes in what the peer has read since the device last looked.
    fn look(&mut self) {
        let read = crate::seam::turmoil::bytes_read(self.ends.1, self.ends.0);
        if read != self.read {
            (self.read, self.since) = (read, Instant::now());
        }
    }

    /// When the device drops its peer unless the peer reads first.
    fn deadline(&mut self) -> Instant {
        self.look();
        match self.written > self.read {
            true => self.since + UNACKNOWLEDGED,
            false => Instant::now() + UNACKNOWLEDGED,
        }
    }

    /// Whether the peer has left what the device wrote unread for [`UNACKNOWLEDGED`].
    fn over(&mut self) -> bool {
        self.look();
        self.written > self.read && self.since + UNACKNOWLEDGED <= Instant::now()
    }

    /// Writes `bytes`, and returns whether the connection lasts, as it does not once the write
    /// fails or the peer is [`over`](Self::over). A write that waits for room writes nothing, so
    /// one dropped at the deadline is made again in full.
    async fn write(&mut self, stream: &mut dyn Pipe, bytes: &[u8]) -> bool {
        self.look();
        if self.read >= self.written {
            self.since = Instant::now();
        }
        self.written += bytes.len() as u64;
        loop {
            let deadline = self.deadline();
            tokio::select! {
                written = stream.write_all(bytes) => return written.is_ok(),
                () = crate::chan::sleep_until(deadline) => if self.over() {
                    return false;
                },
            }
        }
    }

    /// Waits until the peer is [`over`](Self::over).
    async fn given_up(&mut self) {
        while !self.over() {
            crate::chan::sleep_until(self.deadline()).await;
        }
    }
}

/// A connection over the system's sockets, whose kernel drops a peer that stops acknowledging.
#[cfg(not(turmoil))]
struct Unread;

#[cfg(not(turmoil))]
impl Unread {
    fn of(_stream: &TcpStream) -> Unread {
        Unread
    }

    async fn write(&mut self, stream: &mut dyn Pipe, bytes: &[u8]) -> bool {
        stream.write_all(bytes).await.is_ok()
    }

    async fn given_up(&mut self) {
        std::future::pending().await
    }
}

/// A layout served from a thread of its own until dropped.
#[derive(Debug)]
pub struct Served {
    /// The URL a proxy opens it at.
    pub url: String,
    _stop: crate::chan::oneshot::Sender<()>,
}

impl Served {
    /// Serves `config`'s layout on `listen`, `watch` seeing what it does, from a thread at the
    /// priority of the threads that carry packets.
    ///
    /// # Errors
    ///
    /// Returns what is wrong with the layout, or why it could not be served.
    pub fn new(config: Config, listen: Listen, watch: Arc<dyn Watch>) -> Result<Served, String> {
        let (stop, stopped) = crate::chan::oneshot::channel();
        let (bound, url) = crate::chan::unbounded();
        std::thread::spawn(move || {
            crate::rt::raise_thread_priority();
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => return drop(bound.send(Err(error.to_string()))),
            };
            runtime.block_on(async move {
                let started = async {
                    let bench = Bench::new(&config, 0, watch)?;
                    let listener = listen.bind().await.map_err(|error| error.to_string())?;
                    Ok::<_, String>((
                        listener.url().map_err(|error| error.to_string())?,
                        bench,
                        listener,
                    ))
                };
                let (url, bench, listener) = match started.await {
                    Ok(started) => started,
                    Err(error) => return drop(bound.send(Err(error))),
                };
                let _ = bound.send(Ok(url));
                tokio::select! {
                    () = serve(bench, listener) => {}
                    _ = stopped => {}
                }
            });
        });
        let url = url
            .recv()
            .map_err(|_| "the serving thread ended".to_string())??;
        Ok(Served { url, _stop: stop })
    }
}

#[cfg(all(test, not(turmoil), not(shuttle)))]
mod tests {
    use super::*;
    use crate::proto::DeviceRoute;
    use std::net::Ipv4Addr;

    /// Marks the host of `port` as one a reply to came back unreachable, as Windows reports it.
    fn unreachable(port: &mut Port) {
        if let Port::Udp {
            peer: Some(host), ..
        } = port
        {
            host.unreachable = true;
        }
    }

    /// Another address is refused while the host is heard, and takes its place at once when a reply
    /// to the host came back unreachable. A host that speaks again after such a reply is still the
    /// host, and one unheard for two seconds is let go.
    #[tokio::test]
    async fn a_udp_port_serves_one_host_until_it_is_unreachable_or_unheard() {
        let listener = Listen::Udp((Ipv4Addr::LOCALHOST, 0).into())
            .bind()
            .await
            .expect("a free port");
        let at: SocketAddr = (listener.url().expect("an address")[6..])
            .parse()
            .expect("an address");
        let Listener(mut port) = listener;
        let first = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a socket");
        let second = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a socket");
        let (one, two) = (
            first.local_addr().expect("an address"),
            second.local_addr().expect("an address"),
        );
        let hello = Packet::heartbeat(DeviceRoute::root());
        let hello = udp::encode(&hello);

        first.send_to(hello, at).await.expect("a send");
        assert!(
            matches!(port.hear().await, Heard::Came { peer, replaced: None, .. } if peer == one)
        );
        second.send_to(hello, at).await.expect("a send");
        assert!(matches!(port.hear().await, Heard::Refused(peer) if peer == two));

        unreachable(&mut port);
        first.send_to(hello, at).await.expect("a send");
        assert!(matches!(port.hear().await, Heard::Sent(_)));
        second.send_to(hello, at).await.expect("a send");
        assert!(
            matches!(port.hear().await, Heard::Refused(peer) if peer == two),
            "the host spoke again"
        );

        unreachable(&mut port);
        second.send_to(hello, at).await.expect("a send");
        let replaced = matches!(port.hear().await, Heard::Came { peer, replaced: Some(was), .. } if peer == two && was == one);
        assert!(replaced);
        if let Port::Udp {
            peer: Some(host), ..
        } = &mut port
        {
            host.heard -= UNHEARD;
        }
        assert!(matches!(port.hear().await, Heard::Left(peer) if peer == two));
    }

    /// A host that closes its socket is unreachable once the layout has sent to it, as Windows
    /// reports on the next receive, so the socket the host opens in its place is served at once.
    #[cfg(windows)]
    #[test]
    fn a_host_that_closed_its_socket_is_replaced_by_its_next_at_once() {
        let listen = Listen::Udp((Ipv4Addr::LOCALHOST, 0).into());
        let served = Served::new(Config::default(), listen, Arc::new(())).expect("a layout served");
        let at: SocketAddr = served.url[6..].parse().expect("an address");
        let request =
            Packet::rpc_request("dev.name", &[], 9, DeviceRoute::root()).expect("a request fits");
        let answered = |host: &std::net::UdpSocket| {
            host.set_read_timeout(Some(Duration::from_millis(100)))
                .expect("a timeout");
            host.send_to(udp::encode(&request), at).expect("a send");
            let asked = std::time::Instant::now();
            let mut buf = [0u8; crate::proto::packet::Packet::MAX_SIZE];
            while asked.elapsed() < Duration::from_secs(1) {
                let heard = host
                    .recv(&mut buf)
                    .ok()
                    .and_then(|len| udp::decode(&buf[..len]).ok());
                if heard.is_some_and(|packet| matches!(packet.payload(), Payload::RpcReply(reply) if reply.req_id.value() == 9)) {
                    return true;
                }
            }
            false
        };
        let first = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a socket");
        assert!(answered(&first));
        drop(first);
        std::thread::sleep(Duration::from_millis(200));
        let second = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a socket");
        assert!(answered(&second), "the next socket waited");
    }
}
