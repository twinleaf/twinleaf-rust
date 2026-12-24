use std::net::TcpListener;
use std::time::{Duration, Instant};

use crate::rt;
use crate::tio::transport::*;

/// A name resolves to every address of the IP version its scheme allows. A connect goes on to the
/// next address when one refuses, and a port nothing listens on refuses it at once.
#[test]
fn a_connect_tries_each_address_the_name_resolves_to() {
    let resolved = |name, family| {
        let found = rt::handle().block_on(resolve(name, family, &Supervisor::new()));
        found.map_err(|error| error.kind())
    };
    let found = resolved("localhost:99", AddrFamilyRestrict::V4).unwrap();
    let allowed = |found: &SocketAddr| found.is_ipv4() && found.port() == 99;
    assert!(found.iter().all(allowed), "{found:?}");
    let not_found = Err(io::ErrorKind::NotFound);
    assert_eq!(resolved("127.0.0.1", AddrFamilyRestrict::V6), not_found);

    let listen = || TcpListener::bind("127.0.0.1:0").unwrap();
    let (closed, listener) = (listen(), listen());
    let [refusing, answering] = [&closed, &listener].map(|at| at.local_addr().unwrap());
    drop(closed);
    let started = Instant::now();
    let connect = |addresses: &[SocketAddr]| rt::handle().block_on(tcp::connect(addresses));
    let refused = connect(&[refusing]).map(drop).map_err(|error| error.kind());
    assert_eq!(refused, Err(io::ErrorKind::ConnectionRefused));
    let connected = connect(&[refusing, answering]).unwrap();
    assert_eq!(connected.peer_addr().unwrap(), answering);
    assert!(started.elapsed() < Duration::from_secs(1));
}

/// A UDP link to `localhost` reaches a device listening on IPv4 only, although the name may resolve
/// to `::1` first, as it does on Windows. It hears that device alone, rejects a malformed and an
/// empty datagram each on its own, and sends each packet as one datagram.
#[tokio::test]
async fn a_udp_link_talks_with_its_device_a_datagram_a_packet() {
    let bind = || tokio::net::UdpSocket::bind("127.0.0.1:0");
    let (device, stranger) = (bind().await.unwrap(), bind().await.unwrap());
    let url = format!("udp://localhost:{}", device.local_addr().unwrap().port());
    let (send, received) = crate::chan::unbounded();
    let port = Port::open(&url, send, &Supervisor::current()).await;
    let port = port.unwrap();
    let packet = |session| Packet::heartbeat_session(session, proto::DeviceRoute::root());
    let trailing = [packet(7).as_bytes(), &[0]].concat();

    let talk = async {
        let mut datagram = [0; 1024];
        let (_, link) = device.recv_from(&mut datagram).await.unwrap();
        stranger
            .send_to(packet(999).as_bytes(), link)
            .await
            .unwrap();
        for sent in [&trailing, &[][..], packet(7).as_bytes()] {
            device.send_to(sent, link).await.unwrap();
        }
        let mut heard = Vec::new();
        while heard.len() < 3 {
            heard.push(match received.recv_async().await.unwrap() {
                Ok(TransportEvent::Packet(packet)) => Ok(packet.as_bytes().to_vec()),
                Ok(TransportEvent::RejectedFrame(error)) => Err(error),
                other => panic!("{other:?}"),
            });
        }
        let rejected = [
            packet::DecodeError::PacketTooBig,
            packet::DecodeError::PacketTooSmall,
        ];
        let [trailing, empty] = rejected.map(Err);
        assert_eq!(heard, [trailing, empty, Ok(packet(7).as_bytes().to_vec())]);
        port.try_send(packet(8)).unwrap();
        let mut size = 0;
        while datagram[..size] != *packet(8).as_bytes() {
            size = device.recv(&mut datagram).await.unwrap();
        }
    };
    let talked = tokio::time::timeout(Duration::from_secs(2), talk).await;
    talked.expect("what the link and its device send arrives");
}
