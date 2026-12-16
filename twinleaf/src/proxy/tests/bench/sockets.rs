//! The tests of a proxy on the system's sockets.

use super::*;
use std::net::{Ipv4Addr, Ipv6Addr, TcpListener, TcpStream};

impl TestClient {
    /// A client over `stream`, which a test may also write to as it is.
    fn over(stream: TcpStream) -> TestClient {
        let (sender, rx) = crate::chan::bounded(transport::DEFAULT_RX_CHANNEL_SIZE);
        let port =
            transport::Port::from_tcp_stream(stream, sender, transport::DEFAULT_TX_CHANNEL_SIZE);
        TestClient {
            port: port.unwrap(),
            rx,
        }
    }
}

/// A second proxy on a port in use binds nothing, and says whether a
/// proxy or something else holds the port.
#[test]
fn a_second_proxy_on_a_port_in_use_binds_nothing_and_says_what_holds_it() {
    let first = Proxy::host(options()).unwrap();
    let endpoint = first.endpoint();
    let port = endpoint.rsplit(':').next().unwrap().parse().unwrap();

    let refused = Proxy::host(HostOptions { port, ..options() }).unwrap_err();

    assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(
        refused.to_string(),
        format!(
            "a Twinleaf proxy already runs at {endpoint}, hosted by {}",
            Introduction::of_this_process("a test")
        )
    );

    let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = other.local_addr().unwrap().port();
    let refused = Proxy::host(HostOptions { port, ..options() }).unwrap_err();

    assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(
        refused.to_string(),
        format!(
            "tcp://127.0.0.1:{port} is a proxy from an older build of twinleaf, or no proxy; \
             update tio, or stop it"
        )
    );
}

/// A client whose `localhost` resolves to `::1` first finds the proxy
/// too, until it stops.
#[test]
fn a_proxy_listens_on_both_loopback_addresses() {
    if TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_err() {
        eprintln!("skipped: this host cannot bind ::1");
        return;
    }
    let proxy = Proxy::host(options()).unwrap();
    let endpoint = proxy.endpoint();
    let port: u16 = endpoint.rsplit(':').next().unwrap().parse().unwrap();
    assert_eq!(endpoint, format!("tcp://127.0.0.1:{port}"));
    let hello = encode(&Introduction {
        pid: 4242,
        ..Introduction::of_this_process("caller")
    });

    for endpoint in [endpoint, format!("tcp://[::1]:{port}")] {
        let reply = call(&endpoint, "proxy.hello", &hello, WAIT).unwrap();
        let host = decode::<Introduction>(&reply).unwrap();
        assert_eq!(host, Introduction::of_this_process("a test"), "{endpoint}");
    }

    proxy.shutdown();
    let addresses: [SocketAddr; 2] = [
        (Ipv4Addr::LOCALHOST, port).into(),
        (Ipv6Addr::LOCALHOST, port).into(),
    ];
    for address in addresses {
        let connected = TcpStream::connect_timeout(&address, WAIT);
        assert!(connected.is_err(), "{address} still answers");
    }
}

/// A client still sending as the proxy stops hears the stop all the
/// same. Its connection closes only once what was queued for it is
/// written, however its own packets race the close.
#[test]
fn a_client_sending_as_the_proxy_stops_still_hears_the_stop() {
    use std::io::Write;

    let proxy = Proxy::host(options()).unwrap();
    let stream = TcpStream::connect(proxy.endpoint().trim_start_matches("tcp://")).unwrap();
    let mut raw = stream.try_clone().unwrap();
    let client = TestClient::over(stream);
    client.hello(4242, "sending");
    let beat = Packet::heartbeat(DeviceRoute::root());
    let sending = std::thread::spawn(move || while raw.write_all(beat.as_bytes()).is_ok() {});

    proxy.shutdown();

    client.expect_stopped();
    sending.join().unwrap();
}

/// A proxy hosted again on the port of one that just stopped binds it,
/// though the connections its clients closed still wait out their time
/// on the proxy's side.
#[test]
fn a_proxy_hosted_again_binds_the_port_its_stopped_clients_left() {
    let stopped = Proxy::host(options()).unwrap();
    let endpoint = stopped.endpoint();
    let clients: Vec<TestClient> = (0..4)
        .map(|n| {
            let client = TestClient::connect(&endpoint);
            client.hello(4242, &format!("client {n}"));
            client
        })
        .collect();
    stopped.shutdown();
    for client in &clients {
        client.expect_stopped();
    }
    drop(clients);

    let port = endpoint.rsplit(':').next().unwrap().parse().unwrap();
    let again = Proxy::host(HostOptions { port, ..options() });

    assert!(again.is_ok(), "{:?}", again.err());
}

/// Returns a handler that sends each connection it is given to the test,
/// as a blocking socket, and the receiver of those.
fn foreign_handler() -> (Foreign, std::sync::mpsc::Receiver<TcpStream>) {
    let (sender, handed) = std::sync::mpsc::channel();
    let foreign = Foreign::new(move |stream, _peer| {
        let stream = stream.into_std().unwrap();
        stream.set_nonblocking(false).unwrap();
        let _ = sender.send(stream);
    });
    (foreign, handed)
}

/// A proxy with a handler still serves a client, whose first byte is a
/// packet type, as it serves one without.
#[test]
fn a_proxy_with_a_handler_still_serves_a_client() {
    let (foreign, handed) = foreign_handler();
    let proxy = Proxy::host(HostOptions {
        foreign: Some(foreign),
        ..options()
    })
    .unwrap();
    let client = TestClient::connect(&proxy.endpoint());
    client.hello(4242, "client");
    assert!(handed.try_recv().is_err(), "the client went to the handler");
}

/// An HTTP request goes to the handler, with none of its bytes read.
#[test]
fn an_http_request_goes_to_the_handler_whole() {
    use std::io::{Read, Write};
    let (foreign, handed) = foreign_handler();
    let proxy = Proxy::host(HostOptions {
        foreign: Some(foreign),
        ..options()
    })
    .unwrap();
    let address = proxy.endpoint().trim_start_matches("tcp://").to_string();
    let mut browser = TcpStream::connect(address).unwrap();
    let request = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
    browser.write_all(request).unwrap();

    let mut served = handed
        .recv_timeout(WAIT)
        .expect("no connection reached the handler");
    let mut read = vec![0; request.len()];
    served.read_exact(&mut read).unwrap();
    assert_eq!(read, request);
    assert!(proxy.clients().is_empty(), "the request became a client");
}

/// A connection that sends nothing is served as a client after the first
/// byte's wait, and a client that connects meanwhile is served at once.
#[test]
fn a_quiet_connection_is_a_client_and_holds_up_no_other() {
    let (foreign, handed) = foreign_handler();
    let proxy = Proxy::host(HostOptions {
        foreign: Some(foreign),
        ..options()
    })
    .unwrap();
    let address = proxy.endpoint().trim_start_matches("tcp://").to_string();
    let started = Instant::now();
    let quiet = TcpStream::connect(address).unwrap();
    let quiet_peer = quiet.local_addr().unwrap();

    let client = TestClient::connect(&proxy.endpoint());
    client.hello(4242, "client");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the client waited behind the quiet connection"
    );

    let deadline = Instant::now() + WAIT;
    while !proxy.clients().iter().any(|info| info.peer == quiet_peer) {
        assert!(
            Instant::now() < deadline,
            "the quiet connection was not served"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        started.elapsed() >= Duration::from_secs(2),
        "it was served before its wait"
    );
    assert!(
        handed.try_recv().is_err(),
        "the quiet connection went to the handler"
    );
}
