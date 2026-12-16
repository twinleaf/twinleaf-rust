use crate::chan::{Receiver, RecvTimeoutError};
use std::{
    io::{Read, Write},
    net::TcpListener,
    time::{Duration, Instant},
};

use crate::rt;
use crate::tio::transport::task::Rules;
use crate::tio::transport::*;

/// A loopback connect waits for a handshake as long as any other, but a
/// port nothing listens on refuses it at once.
#[test]
fn a_refused_loopback_connect_fails_at_once() {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let started = Instant::now();
    let refused = rt::handle().block_on(tcp::connect(&[address])).map(drop);

    let took = started.elapsed();
    assert_eq!(
        refused.map_err(|error| error.kind()),
        Err(io::ErrorKind::ConnectionRefused)
    );
    assert!(took < Duration::from_secs(1), "it took {took:?}");
}

#[test]
fn dropping_idle_port_closes_transport() {
    let (port, mut peer, results) = tcp_port_reporting();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();

    // Confirm the task is receiving, with nothing queued to send.
    peer.write_all(Packet::heartbeat(proto::DeviceRoute::root()).as_bytes())
        .unwrap();
    assert!(results
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .is_ok());
    drop(port);

    // The peer stays connected and sends nothing else to wake the task.
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
}

/// Backpressure delays packets and never eats them. Every packet a caller
/// queued reaches the peer once the peer starts reading again.
#[test]
fn a_peer_that_stops_reading_loses_no_queued_packet() {
    let (port, mut peer, _results) = tcp_port_reporting();

    let packet = Packet::rpc_reply(0, &[0u8; 498], proto::DeviceRoute::root()).unwrap();
    let queued = 4000;
    for _ in 0..queued {
        port.try_send(packet.clone()).unwrap();
    }
    drop(port);

    let mut sunk = Vec::new();
    peer.read_to_end(&mut sunk).unwrap();
    assert_eq!(sunk.len(), queued * packet.as_bytes().len());
}

/// A UDP link to `localhost` reaches a device listening on IPv4 only,
/// although the name may resolve to `::1` first, as it does on Windows.
#[tokio::test]
async fn a_udp_link_to_localhost_reaches_an_ipv4_device() {
    let device = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let url = format!("udp://localhost:{}", device.local_addr().unwrap().port());
    let (send, _received) = crate::chan::unbounded();
    let _port = Port::open(&url, send, &Supervisor::current())
        .await
        .unwrap();

    let mut datagram = [0; 512];
    let heartbeat = device.recv_from(&mut datagram);
    tokio::time::timeout(Duration::from_secs(2), heartbeat)
        .await
        .expect("the link's heartbeat reaches the device")
        .unwrap();
}

/// Datagram framing rejects malformed and empty datagrams independently,
/// and sends each outgoing packet as exactly one datagram.
#[tokio::test]
async fn udp_framing_recovers_at_the_next_datagram() {
    let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let local = socket.local_addr().unwrap();
    let (send, received) = crate::chan::unbounded();
    let (port, task) = Port::with_task(
        TransportKind::Udp,
        None,
        Rules::NONE,
        send,
        DEFAULT_TX_CHANNEL_SIZE,
    );
    let port = port.start(
        &Supervisor::current(),
        "a UDP framing test",
        task.run_datagram(socket, peer.local_addr().unwrap()),
    );
    let packet = Packet::heartbeat_session(7, proto::DeviceRoute::root());
    let mut trailing = packet.as_bytes().to_vec();
    trailing.push(0);
    let stranger = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    stranger
        .send_to(
            Packet::heartbeat_session(999, proto::DeviceRoute::root()).as_bytes(),
            local,
        )
        .await
        .unwrap();
    peer.send_to(&trailing, local).await.unwrap();
    peer.send_to(&[], local).await.unwrap();
    peer.send_to(packet.as_bytes(), local).await.unwrap();
    let arrivals = async {
        assert!(matches!(
            received.recv_async().await.unwrap(),
            Ok(TransportEvent::RejectedFrame(
                packet::DecodeError::PacketTooBig
            ))
        ));
        assert!(matches!(
            received.recv_async().await.unwrap(),
            Ok(TransportEvent::RejectedFrame(
                packet::DecodeError::PacketTooSmall
            ))
        ));
        let Ok(TransportEvent::Packet(actual)) = received.recv_async().await.unwrap() else {
            panic!("the following datagram did not decode")
        };
        assert_eq!(actual.as_bytes(), packet.as_bytes());
    };
    tokio::time::timeout(Duration::from_secs(2), arrivals)
        .await
        .unwrap();
    port.try_send(packet.clone()).unwrap();
    let mut raw = [0; 1024];
    let size = tokio::time::timeout(Duration::from_secs(2), peer.recv(&mut raw))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "UDP send did not arrive, transport reported {:?}",
                received.try_recv()
            )
        })
        .unwrap();
    assert_eq!(&raw[..size], packet.as_bytes());
}

/// A task that sends to a full queue waits for room, and every packet
/// still reaches the peer in order.
#[test]
fn sending_to_a_full_queue_waits_for_room() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stream = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    let (rx, _results) = crate::chan::bounded(DEFAULT_RX_CHANNEL_SIZE);
    let port = Port::from_tcp_stream(stream, rx, 1).unwrap();

    let packets: Vec<Packet> = (0..2000)
        .map(|id| Packet::rpc_reply(id, &[0u8; 498], proto::DeviceRoute::root()).unwrap())
        .collect();
    let expected: Vec<u8> = packets.iter().flat_map(|p| p.as_bytes()).copied().collect();
    let reader = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        let mut sunk = Vec::new();
        peer.read_to_end(&mut sunk).unwrap();
        sunk
    });
    crate::chan::spawn_on(rt::handle(), async move {
        for packet in packets {
            port.send_async(packet).await.unwrap();
        }
    });

    assert!(reader.join().unwrap() == expected);
}

/// A TCP port, its peer, and the channel it delivers what it receives
/// to.
fn tcp_port_reporting() -> (Port, std::net::TcpStream, Receiver<ReceiveResult>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("tcp://{}", listener.local_addr().unwrap());
    let (received, results) = crate::chan::bounded(DEFAULT_RX_CHANNEL_SIZE);
    let port = Port::new_on(&url, received, &Supervisor::new()).unwrap();
    let (peer, _) = listener.accept().unwrap();
    (port, peer, results)
}

/// A name resolves to every address of the IP version its scheme allows,
/// and a connect goes on to the next address when one refuses.
#[test]
fn a_connect_tries_each_address_the_name_resolves_to() {
    let resolved = rt::handle().block_on(resolve(
        "localhost:99",
        AddrFamilyRestrict::V4,
        &Supervisor::new(),
    ));
    assert!(resolved
        .unwrap()
        .iter()
        .all(|found| found.is_ipv4() && found.port() == 99));
    let ip_v6 = rt::handle().block_on(resolve(
        "127.0.0.1",
        AddrFamilyRestrict::V6,
        &Supervisor::new(),
    ));
    assert_eq!(
        ip_v6.map_err(|error| error.kind()),
        Err(io::ErrorKind::NotFound)
    );

    let closed = TcpListener::bind("127.0.0.1:0").unwrap();
    let refusing = closed.local_addr().unwrap();
    drop(closed);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let answering = listener.local_addr().unwrap();
    let connected = rt::handle().block_on(tcp::connect(&[refusing, answering]));
    assert_eq!(connected.unwrap().peer_addr().unwrap(), answering);
}

/// A TCP port opened as a future connects without a blocking thread, and
/// delivers what its peer sends.
#[test]
fn a_tcp_port_opened_as_a_future_delivers_what_arrives() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("tcp://{}", listener.local_addr().unwrap());
    assert!(Port::opens_as_future(&url));
    let (received, results) = crate::chan::bounded(DEFAULT_RX_CHANNEL_SIZE);
    let tasks = Supervisor::new();
    let opening = tasks.run("a test open", {
        let tasks = tasks.clone();
        async move { Port::open(&url, received, &tasks).await }
    });
    let _port = opening.unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    let heartbeat = Packet::heartbeat(proto::DeviceRoute::root());

    peer.write_all(heartbeat.as_bytes()).unwrap();

    let arrived = results.recv_timeout(Duration::from_secs(2)).unwrap();
    let TransportEvent::Packet(arrived) = arrived.unwrap() else {
        panic!("expected a packet")
    };
    assert_eq!(arrived.as_bytes(), heartbeat.as_bytes());
}

/// A packet whose header parses but whose payload does not is skipped on
/// its own, and the packet after it still arrives.
#[test]
fn a_malformed_tcp_packet_is_skipped_and_the_next_arrives() {
    let (_port, mut peer, results) = tcp_port_reporting();
    let heartbeat = Packet::heartbeat(proto::DeviceRoute::root());

    // A PROXY_RX header announcing an empty payload, which has no kind byte.
    peer.write_all(&[proto::PacketType::PROXY_RX.value(), 0, 0, 0])
        .unwrap();
    peer.write_all(heartbeat.as_bytes()).unwrap();

    let wait = Duration::from_secs(2);
    assert!(matches!(
        results.recv_timeout(wait).unwrap(),
        Ok(TransportEvent::RejectedFrame(
            packet::DecodeError::PayloadTooShort
        ))
    ));
    let TransportEvent::Packet(next) = results.recv_timeout(wait).unwrap().unwrap() else {
        panic!("expected the next packet")
    };
    assert_eq!(next.as_bytes(), heartbeat.as_bytes());
}

/// A header that does not parse leaves no way to find the next packet, so
/// the error is reported once and the port closes.
#[test]
fn a_tcp_stream_that_loses_its_framing_closes() {
    let (_port, mut peer, results) = tcp_port_reporting();
    let wait = Duration::from_secs(2);
    peer.set_read_timeout(Some(wait)).unwrap();

    let mut wire = vec![0, 0, 0, 0];
    wire.extend_from_slice(Packet::heartbeat(proto::DeviceRoute::root()).as_bytes());
    peer.write_all(&wire).unwrap();
    assert!(matches!(
        results.recv_timeout(wait).unwrap(),
        Err(RecvError::LostFraming(
            packet::DecodeError::InvalidPacketType
        ))
    ));
    assert!(matches!(
        results.recv_timeout(wait),
        Err(RecvTimeoutError::Disconnected)
    ));
    // The port may close with the heartbeat still unread, which resets
    // the connection rather than ending it. Either way it is closed.
    match peer.read(&mut [0]) {
        Ok(0) => {}
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        other => panic!("the stream did not close: {other:?}"),
    }
}
