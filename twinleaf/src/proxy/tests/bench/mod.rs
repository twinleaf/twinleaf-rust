//! The tests of proxies and layouts served in this process, through the packets a client sends.

use super::fixtures::{device, options, proxy, NAME};
use crate::proto::rpc::RpcError;
use crate::proto::DeviceRoute;
use crate::proxy::*;
use crate::rt::Supervisor;
use crate::session::{decode, encode, Introduction};
use crate::sim::Served;
use crate::tio::packet::{LinkStatus, Packet, Payload, ProxyRx};
use crate::tio::tests::{wait_until, WAIT};
use crate::tio::transport::{self, Endpoint};
use std::time::Instant;

/// The tests that run over the system's sockets.
#[cfg(all(sockets, not(shuttle)))]
mod sockets;

/// A client speaking raw packets to a proxy.
struct TestClient {
    port: transport::Port,
    rx: crate::chan::Receiver<transport::ReceiveResult>,
}

impl TestClient {
    fn connect(endpoint: &str) -> TestClient {
        let (sender, rx) = crate::chan::bounded(transport::DEFAULT_RX_CHANNEL_SIZE);
        let port = transport::Port::new_on(endpoint, sender, &Supervisor::new());
        TestClient {
            port: port.unwrap(),
            rx,
        }
    }

    fn send(&self, pkt: Packet) {
        self.port.try_send(pkt).unwrap();
    }

    /// The first packet `pick` accepts, skipping any other.
    fn expect<T>(&self, mut pick: impl FnMut(&Packet) -> Option<T>) -> T {
        let deadline = Instant::now() + WAIT;
        loop {
            match self.rx.recv_deadline(deadline) {
                Ok(Ok(transport::TransportEvent::Packet(pkt))) => {
                    if let Some(found) = pick(&pkt) {
                        return found;
                    }
                }
                Ok(Ok(event)) => panic!("unexpected transport event: {event:?}"),
                Ok(Err(error)) => panic!("the client could not receive: {error}"),
                Err(crate::chan::RecvTimeoutError::Timeout) => {
                    panic!("nothing expected arrived within {WAIT:?}")
                }
                Err(crate::chan::RecvTimeoutError::Disconnected) => {
                    panic!("the proxy closed the connection")
                }
            }
        }
    }

    /// Wait for the client to hear that the proxy stopped, then for its
    /// connection to close.
    fn expect_stopped(&self) {
        self.expect(|pkt| {
            let Payload::ProxyRx(ProxyRx::Link(status)) = pkt.payload() else {
                return None;
            };
            assert_eq!(status, LinkStatus::Stopped);
            assert_eq!(pkt.route(), DeviceRoute::root());
            Some(())
        });
        self.expect_closed();
    }

    /// Wait for the proxy to close the connection, skipping whatever
    /// arrives first.
    fn expect_closed(&self) {
        let deadline = Instant::now() + WAIT;
        loop {
            match self.rx.recv_deadline(deadline) {
                Ok(_) => {}
                Err(crate::chan::RecvTimeoutError::Disconnected) => return,
                Err(crate::chan::RecvTimeoutError::Timeout) => {
                    panic!("the connection stayed open")
                }
            }
        }
    }

    /// Make a control request and wait for the proxy's answer.
    fn control(&self, method: &str, args: &[u8], id: u16) -> Result<Vec<u8>, (RpcError, String)> {
        self.send(Packet::proxy_request(method, args, id).unwrap());
        self.expect(|pkt| match pkt.payload() {
            Payload::ProxyRx(ProxyRx::Reply(reply)) if reply.req_id.value() == id => {
                Some(Ok(reply.value.to_vec()))
            }
            Payload::ProxyRx(ProxyRx::Error(error)) if error.req_id.value() == id => Some(Err((
                RpcError::from(error.code),
                String::from_utf8_lossy(error.message).into_owned(),
            ))),
            _ => None,
        })
    }

    fn hello(&self, pid: u32, name: &str) {
        let client = Introduction {
            pid,
            ..Introduction::of_this_process(name)
        };
        let reply = self.control("proxy.hello", &encode(&client), 1);
        decode::<Introduction>(&reply.unwrap()).unwrap();
    }

    fn open(&self, target: &str) -> Result<String, (RpcError, String)> {
        self.control("proxy.open", &encode(&target), 2)
            .map(|reply| decode::<String>(&reply).unwrap())
    }

    /// Ask the root device its name.
    fn dev_name(&self, id: u16) -> String {
        self.dev_name_at(DeviceRoute::root(), id)
    }

    /// Ask the device at `route` its name.
    fn dev_name_at(&self, route: DeviceRoute, id: u16) -> String {
        let request = Packet::rpc_request("dev.name", &[], id, route);
        self.send(request.unwrap());
        self.expect(|pkt| match pkt.payload() {
            Payload::RpcReply(reply) if reply.req_id.value() == id => {
                assert_eq!(pkt.route(), route, "the reply came from elsewhere");
                Some(String::from_utf8_lossy(reply.value).into_owned())
            }
            _ => None,
        })
    }
}

/// A client holds a background proxy's default for others to open with
/// `auto`, one holder at a time and bound to what it holds, until it leaves.
#[test]
fn a_held_default_serves_auto_until_its_holder_leaves() {
    let device = device();
    let prefix: DeviceRoute = "/3".parse().unwrap();
    let layout = Layout {
        mounts: vec![Mount {
            url: device.url.clone(),
            source: DeviceRoute::root(),
            prefix,
        }],
    };
    let proxy = Proxy::host_in_process(HostOptions {
        stoppable: true,
        ..options()
    })
    .unwrap();
    let holder = TestClient::connect(&proxy.endpoint());
    holder.hello(4242, "tio list");
    assert_eq!(
        holder.control("proxy.default", &encode(&layout), 2),
        Ok(encode(&layout.to_string()))
    );

    let client = TestClient::connect(&proxy.endpoint());
    client.hello(4243, "tio monitor");
    assert_eq!(client.open("auto"), Ok("default".to_string()));
    assert_eq!(client.dev_name_at(prefix, 7), NAME);
    let rival = TestClient::connect(&proxy.endpoint());
    rival.hello(4244, "rival");
    let refused = rival.control("proxy.default", &encode(&layout), 2);
    assert_eq!(refused.unwrap_err().0, RpcError::State);

    drop(holder);
    let deadline = Instant::now() + Duration::from_secs(5);
    let late = loop {
        let late = TestClient::connect(&proxy.endpoint());
        late.hello(4245, "late");
        match late.open("default") {
            Err((RpcError::Invalid, _)) => break late,
            outcome if Instant::now() >= deadline => {
                panic!("the default outlived its holder: {outcome:?}")
            }
            Ok(_) | Err(_) => std::thread::sleep(Duration::from_millis(50)),
        }
    };
    assert_eq!(
        late.control("proxy.default", &encode(&layout), 3),
        Ok(encode(&layout.to_string()))
    );
}

/// A proxy a terminal or an app hosts keeps its own default.
#[test]
fn a_hosted_proxy_refuses_to_lend_its_default() {
    let proxy = proxy(None);
    let client = TestClient::connect(&proxy.endpoint());
    client.hello(4242, "tio list");

    let layout = Layout::single("tcp://192.0.2.1");
    let (code, message) = client
        .control("proxy.default", &encode(&layout), 2)
        .unwrap_err();

    assert_eq!(code, RpcError::State);
    assert!(message.contains("a test"), "{message}");
}

/// Returns a proxy whose default is `device`, and a proxy whose default
/// mounts that proxy at `/2`.
fn proxy_behind_proxy(device: &Served) -> (Proxy, Proxy) {
    let upstream = proxy(Some(Layout::single(&device.url)));
    let mount = Mount {
        url: upstream.endpoint(),
        source: DeviceRoute::root(),
        prefix: "/2".parse().unwrap(),
    };
    let downstream = proxy(Some(Layout {
        mounts: vec![mount],
    }));
    (upstream, downstream)
}

/// A proxy that mounts another proxy says hello to it and opens its
/// `auto`, as a control client does, so the other proxy knows it by name.
/// A client of the first reaches the device behind the second.
#[test]
fn a_proxy_that_mounts_another_is_its_control_client() {
    let device = device();
    let (upstream, downstream) = proxy_behind_proxy(&device);
    let client = TestClient::connect(&downstream.endpoint());
    client.hello(4242, "two proxies away");
    client.open("default").unwrap();

    assert_eq!(client.dev_name_at("/2".parse().unwrap(), 7), NAME);
    let links: Vec<_> = upstream
        .clients()
        .into_iter()
        .filter(|client| client.name.as_deref() == Some("a proxy's link"))
        .collect();
    assert_eq!(links.len(), 1, "{:?}", upstream.clients());
    assert!(links[0].target.is_some());
}

/// A device lost behind a mounted proxy is heard at its mount as a link
/// status, not in the legacy form, and the link between the proxies stays
/// up.
#[test]
fn a_device_lost_behind_a_mounted_proxy_is_a_status_at_its_mount() {
    let device = device();
    let (upstream, downstream) = proxy_behind_proxy(&device);
    let client = TestClient::connect(&downstream.endpoint());
    client.hello(4242, "two proxies away");
    client.open("default").unwrap();
    assert_eq!(client.dev_name_at("/2".parse().unwrap(), 7), NAME);
    let linked = upstream.clients().len();

    drop(device);

    let lost = client.expect(|pkt| match pkt.payload() {
        Payload::ProxyRx(ProxyRx::Link(LinkStatus::SensorDisconnected)) => Some(pkt.route()),
        _ => None,
    });
    assert_eq!(lost, "/2".parse().unwrap());
    assert_eq!(upstream.clients().len(), linked, "the link was dropped");
}

/// A client mounts devices of its own choosing, each where it says, and
/// the table shows what it mounted. A layout whose prefixes overlap is
/// refused.
#[test]
fn a_client_mounts_the_layout_it_names() {
    let (first, second) = (device(), device());
    let proxy = proxy(None);
    let at = |prefix: &str| prefix.parse::<DeviceRoute>().unwrap();
    let layout = Layout {
        mounts: [(&first, "/1"), (&second, "/2")]
            .map(|(device, prefix)| Mount {
                url: device.url.clone(),
                source: DeviceRoute::root(),
                prefix: at(prefix),
            })
            .to_vec(),
    };
    let client = TestClient::connect(&proxy.endpoint());
    client.hello(4242, "mounting");

    let reply = client.control("proxy.mount", &encode(&layout), 2);

    assert_eq!(
        reply.map(|reply| decode::<String>(&reply).unwrap()),
        Ok(layout.to_string())
    );
    assert_eq!(client.dev_name_at(at("/1"), 7), NAME);
    assert_eq!(client.dev_name_at(at("/2"), 8), NAME);
    let targets: Vec<_> = proxy
        .clients()
        .into_iter()
        .map(|client| client.target)
        .collect();
    assert_eq!(targets, [Some(layout.to_string())]);

    let overlapping = Layout {
        mounts: vec![
            layout.mounts[0].clone(),
            Mount {
                prefix: at("/1/2"),
                ..layout.mounts[1].clone()
            },
        ],
    };
    let other = TestClient::connect(&proxy.endpoint());
    other.hello(4242, "overlapping");
    let refused = other.control("proxy.mount", &encode(&overlapping), 2);
    assert_eq!(refused.unwrap_err().0, RpcError::Invalid);
}

/// A link still waiting for its device to answer is no candidate for
/// `auto`, so it leaves the one that answered the only choice.
#[test]
fn auto_counts_only_the_links_that_answered() {
    let (device, silent) = (device(), Endpoint::default());
    let proxy = proxy(None);
    let answered = TestClient::connect(&proxy.endpoint());
    answered.hello(4242, "answered");
    answered.open(&device.url).unwrap();
    let waiting = TestClient::connect(&proxy.endpoint());
    waiting.hello(4243, "waiting");
    let open = Packet::proxy_request("proxy.open", &encode(&silent.url()), 2);
    waiting.send(open.unwrap());
    wait_until(WAIT, "the silent link opened", || {
        proxy.links.urls().len() == 2
    });

    let auto = TestClient::connect(&proxy.endpoint());
    auto.hello(4244, "auto");
    assert_eq!(auto.open("auto"), Ok(device.url.clone()));
    assert_eq!(auto.dev_name(7), NAME);
}

/// `auto` shares the link it chose as it is. A replug that moved the
/// device to another port leaves the link's URL naming another device, or
/// none, so the URL must not be looked up again.
#[test]
fn auto_shares_the_link_it_chose_though_its_url_no_longer_finds_it() {
    let device = device();
    let proxy = proxy(None);
    let opener = TestClient::connect(&proxy.endpoint());
    opener.hello(4242, "opener");
    opener.open(&device.url).unwrap();

    proxy.links.rekey(&device.url, "usb:moved");

    let auto = TestClient::connect(&proxy.endpoint());
    auto.hello(4243, "auto");
    assert_eq!(auto.open("auto"), Ok(device.url.clone()));
    assert_eq!(auto.dev_name(7), NAME);
    assert_eq!(proxy.links.urls(), [device.url.as_str()]);
    assert_eq!(proxy.links.users(), 2);
}

/// A client that hangs up while its open or probe waits for the device
/// is let go at once, rather than when the device would have had to
/// answer. Its task ends, and its use of the link with it.
#[test]
fn a_client_that_hangs_up_mid_wait_is_let_go() {
    let silent = Endpoint::default();
    let proxy = proxy(None);

    for method in ["proxy.open", "proxy.probe"] {
        let leaving = TestClient::connect(&proxy.endpoint());
        leaving.hello(4242, "leaving");
        let open = Packet::proxy_request(method, &encode(&silent.url()), 2);
        leaving.send(open.unwrap());
        wait_until(WAIT, &format!("{method} began to wait"), || {
            proxy.links.users() > 0
        });

        drop(leaving);

        let let_go = || proxy.clients().is_empty() && proxy.links.users() == 0;
        wait_until(
            Duration::from_millis(1500),
            &format!("{method} let the client go"),
            let_go,
        );
    }
}

/// A proxy refuses to open its own endpoint, as its link would be a client
/// of the proxy itself.
#[test]
fn a_proxy_refuses_to_mount_itself() {
    let proxy = proxy(None);
    let client = TestClient::connect(&proxy.endpoint());
    client.hello(4242, "itself");

    let (code, message) = client.open(&proxy.endpoint()).unwrap_err();

    assert_eq!(code, RpcError::Invalid);
    let endpoint = proxy.endpoint();
    assert_eq!(
        message,
        format!("{endpoint} is this proxy, which cannot mount itself")
    );
    assert!(proxy.links.urls().is_empty(), "a link to the proxy opened");
}

/// Whether `step` returns within the time a test waits, run on another
/// thread so that a proxy that never stops fails the test.
fn in_time(step: impl FnOnce() + Send + 'static) -> bool {
    let (done, finished) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        step();
        let _ = done.send(());
    });
    finished.recv_timeout(WAIT).is_ok()
}

/// A client's task that panics leaves the proxy serving the other
/// clients, the table without it, and the proxy able to stop.
#[test]
fn a_panic_in_a_client_task_wedges_nothing() {
    let device = device();
    let proxy = proxy(None);
    let first = TestClient::connect(&proxy.endpoint());
    first.hello(4242, "first");
    let panicking = TestClient::connect(&proxy.endpoint());
    panicking.hello(4243, "panicking");
    assert_eq!(panicking.open(&device.url), Ok(device.url.clone()));

    panicking.send(Packet::proxy_request("proxy.test.panic", &[], 3).unwrap());

    panicking.expect_closed();
    let second = TestClient::connect(&proxy.endpoint());
    second.hello(4244, "second");
    assert_eq!(second.open(&device.url), Ok(device.url.clone()));
    assert_eq!(second.dev_name(7), NAME);
    wait_until(WAIT, "the client that panicked left the list", || {
        proxy.clients().len() == 2
    });
    let names: Vec<_> = proxy
        .clients()
        .into_iter()
        .map(|client| client.name)
        .collect();
    assert_eq!(
        names,
        [Some("first".to_string()), Some("second".to_string())]
    );
    assert_eq!(proxy.links.users(), 1);

    assert!(in_time(move || proxy.shutdown()));
    first.expect_stopped();
    second.expect_stopped();
}

/// A panic in the registry of links stops the proxy. A client hears the
/// stop, waiters return, and the device is let go.
#[test]
fn a_panic_in_a_core_task_stops_the_proxy_cleanly() {
    let device = device();
    let proxy = proxy(None);
    let user = TestClient::connect(&proxy.endpoint());
    user.hello(4242, "user");
    assert_eq!(user.open(&device.url), Ok(device.url.clone()));
    let watcher = TestClient::connect(&proxy.endpoint());
    watcher.hello(4243, "watcher");
    let endpoint = proxy.endpoint();

    proxy.links.panic();

    watcher.expect_stopped();
    // Its link ended with the registry, before or after the stop.
    user.expect_closed();
    assert!(in_time(move || proxy.wait()));
    let hello = call(&endpoint, "proxy.hello", &[], WAIT);
    assert!(hello.is_err(), "the proxy still accepts clients");
    let again = super::fixtures::proxy(None);
    let reopened = TestClient::connect(&again.endpoint());
    reopened.hello(4244, "again");
    wait_until(WAIT, "the device was let go", || {
        reopened.open(&device.url).is_ok()
    });
    assert_eq!(reopened.dev_name(7), NAME);
}

/// A proxy that has shut down lists no client, and a second shutdown
/// does nothing.
#[test]
fn a_shutdown_proxy_lists_no_client_and_shuts_down_again_as_a_no_op() {
    let proxy = proxy(None);
    let client = TestClient::connect(&proxy.endpoint());
    client.hello(4242, "client");
    assert_eq!(proxy.clients().len(), 1);

    proxy.shutdown();

    assert!(proxy.clients().is_empty(), "a client stayed listed");
    proxy.shutdown();
    proxy.wait();
}

/// A client whose open still waits for its device when the proxy stops
/// hears the stop, and never that its open was refused, which would blame
/// its target.
#[test]
fn an_open_still_waiting_hears_the_stop_and_no_refusal() {
    let silent = Endpoint::default();
    let proxy = proxy(None);
    let waiting = TestClient::connect(&proxy.endpoint());
    waiting.hello(4242, "waiting");
    let open = Packet::proxy_request("proxy.open", &encode(&silent.url()), 2);
    waiting.send(open.unwrap());
    wait_until(WAIT, "the silent link opened", || {
        !proxy.links.urls().is_empty()
    });

    assert!(in_time(move || proxy.shutdown()));

    waiting.expect(|pkt| match pkt.payload() {
        Payload::ProxyRx(ProxyRx::Error(error)) => panic!(
            "the open was refused: {}",
            String::from_utf8_lossy(error.message)
        ),
        Payload::ProxyRx(ProxyRx::Link(status)) => {
            assert_eq!(status, LinkStatus::Stopped);
            assert_eq!(pkt.route(), DeviceRoute::root());
            Some(())
        }
        _ => None,
    });
    waiting.expect_closed();
}

/// A stop that the host refuses names the host, and a stop nothing
/// answers names the address.
#[test]
fn proxy_stop_is_accepted_only_when_the_host_is_stoppable() {
    let kept = proxy(None);
    let refused = stop(Some(&kept.endpoint())).unwrap_err();
    assert_eq!(
        refused.to_string(),
        format!(
            "the proxy at {} is hosted by a test and stops only with it",
            kept.endpoint()
        )
    );
    TestClient::connect(&kept.endpoint()).hello(4242, "after the refusal");

    let stoppable = Proxy::host_in_process(HostOptions {
        stoppable: true,
        ..options()
    })
    .unwrap();
    let watcher = TestClient::connect(&stoppable.endpoint());
    watcher.hello(4242, "watcher");

    stop(Some(&stoppable.endpoint())).unwrap();

    watcher.expect_stopped();
    let endpoint = stoppable.endpoint();
    assert!(in_time(move || stoppable.wait()));
    assert_eq!(
        stop(Some(&endpoint)).unwrap_err().to_string(),
        format!("no proxy is running at {endpoint}")
    );
}

#[test]
fn clients_lists_who_said_hello_and_what_they_opened() {
    let device = device();
    let proxy = proxy(None);
    let other = TestClient::connect(&proxy.endpoint());
    other.hello(4242, "other");
    other.open(&device.url).unwrap();
    let mine = TestClient::connect(&proxy.endpoint());
    mine.hello(std::process::id(), "mine");

    let clients = proxy.clients();

    let summary: Vec<_> = clients
        .iter()
        .map(|client| {
            (
                client.pid,
                client.name.as_deref(),
                client.version.as_deref(),
                client.target.as_deref(),
                client.own_process,
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            (
                Some(4242),
                Some("other"),
                Some(env!("CARGO_PKG_VERSION")),
                Some(device.url.as_str()),
                false
            ),
            (
                Some(std::process::id()),
                Some("mine"),
                Some(env!("CARGO_PKG_VERSION")),
                None,
                true
            ),
        ]
    );
    assert!(clients[0].id < clients[1].id);
    assert!(clients.iter().all(|client| client.peer.ip().is_loopback()));

    // A client leaves the table once its connection closes.
    drop(other);
    wait_until(WAIT, "the closed client left the list", || {
        proxy.clients().len() == 1
    });
    assert_eq!(proxy.clients()[0].name.as_deref(), Some("mine"));
}
