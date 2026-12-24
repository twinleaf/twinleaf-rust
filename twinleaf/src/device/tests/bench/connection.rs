//! A connection's devices and trees, through a proxy in this process.

use super::*;
use crate::device::tests::fixtures::open_through;
use crate::proto::RouteError;
use crate::session::rpc::{Outcome, Refusal, RpcValue};
use crate::session::tests::wait_for;
use crate::session::{LostCause, Mount, Presence, ProxyAddress, RecvError};
use std::time::{Duration, Instant};

/// A connection that holds a layout as a background proxy's default follows the tree it holds,
/// its routes heard and not ended, until it closes and gives the default back.
#[test]
fn a_held_default_follows_the_tree_it_holds() {
    let device = device();
    let proxy = Proxy::host_in_process(HostOptions {
        stoppable: true,
        ..options()
    })
    .unwrap();
    let address = ProxyAddress {
        url: proxy.endpoint(),
        ensure: None,
    };
    let held = Connection::hold_default_at(&address, &Layout::single(&device.url), WAIT).unwrap();
    let routes = held.tree(DeviceRoute::root()).routes_updates();
    assert_eq!(routes.recv_timeout(WAIT), Ok(vec![DeviceRoute::root()]));
    let user = Connection::open(&proxy.endpoint()).unwrap();
    assert_eq!(
        user.device(DeviceRoute::root())
            .get::<String>("dev.name")
            .unwrap(),
        NAME
    );
    assert!(matches!(
        routes.recv_timeout(std::time::Duration::from_millis(500)),
        Err(crate::session::RecvError::Timeout)
    ));
    held.close();
    proxy.shutdown();
}

/// Two devices, each at a prefix of its own behind a proxy of the
/// test's own, a connection to it, and the prefixes.
fn two_devices() -> (Vec<Served>, Proxy, Connection, Vec<DeviceRoute>) {
    let devices: Vec<Served> = (0..2).map(|_| device()).collect();
    let (layout, prefixes) = each_at_its_own_prefix(&devices);
    let proxy = proxy(Some(layout));
    let connection = Connection::open(&proxy.endpoint()).unwrap();
    (devices, proxy, connection, prefixes)
}

/// Waits until the proxy has loaded the table of each of `prefixes` and
/// read its settings, so no read of them is still to come. Holds no
/// receiver of a table once it returns.
fn settle(connection: &Connection, prefixes: &[DeviceRoute]) {
    for prefix in prefixes {
        connection.device(*prefix).settings().unwrap();
    }
}

/// The `test.status` each device of `prefixes` reads back.
fn statuses(connection: &Connection, prefixes: &[DeviceRoute]) -> Vec<u8> {
    let status = |prefix: &DeviceRoute| connection.device(*prefix).get("test.status").unwrap();
    prefixes.iter().map(status).collect()
}

/// A call every device takes goes to each of them, and each says what it
/// answered, in the order of the routes.
#[tokio::test]
async fn a_call_each_device_takes_reaches_every_device() {
    let (_devices, proxy, connection, prefixes) = two_devices();
    settle(&connection, &prefixes);
    let tree = connection.tree(DeviceRoute::root());
    let order = [prefixes[1], prefixes[0]];

    let results = tree
        .call_each("test.status", Some("3"), false, &order)
        .await;

    let routes: Vec<DeviceRoute> = results.iter().map(|(route, _)| *route).collect();
    assert_eq!(routes, order);
    for (_, outcome) in &results {
        assert!(
            matches!(outcome, Outcome::Ok(Some(RpcValue::U64(3)))),
            "{results:?}"
        );
    }
    assert_eq!(statuses(&connection, &prefixes), [3, 3]);
    drop(connection);
    drop(proxy);
}

/// The awaited table of a device is the one the blocking read returns.
#[tokio::test]
async fn a_tables_awaited_read_is_the_blocking_reads_table() {
    let (_devices, proxy, connection, prefixes) = two_devices();
    let device = connection.device(prefixes[0]);
    let awaited = device.rpc_registry_async().await.unwrap();
    assert!(awaited.find("test.status").is_some());
    let blocking = tokio::task::spawn_blocking(move || device.rpc_registry().unwrap());
    let names = |table: &crate::session::rpc::RpcRegistry| -> Vec<String> {
        table.iter().map(|desc| desc.full_name.clone()).collect()
    };
    assert_eq!(names(&awaited), names(&blocking.await.unwrap()));
    drop(connection);
    drop(proxy);
}

/// A client that follows no device's table, and has asked nothing of the
/// devices yet, gets its call made. The call waits for each table.
#[tokio::test]
async fn a_client_that_holds_no_table_gets_its_call_made() {
    let (_devices, proxy, connection, prefixes) = two_devices();
    let tree = connection.tree(DeviceRoute::root());

    let results = tree
        .call_each("test.status", Some("3"), false, &prefixes)
        .await;

    let routes: Vec<DeviceRoute> = results.iter().map(|(route, _)| *route).collect();
    assert_eq!(routes, prefixes);
    for (_, outcome) in &results {
        assert!(
            matches!(outcome, Outcome::Ok(Some(RpcValue::U64(3)))),
            "{results:?}"
        );
    }
    drop(connection);
    drop(proxy);
}

/// A device that cannot take a call stops it for every device. It says
/// why, the others are skipped, and nothing is made.
#[tokio::test]
async fn a_device_that_refuses_a_call_stops_it_for_every_device() {
    let (_devices, proxy, connection, prefixes) = two_devices();
    settle(&connection, &prefixes);
    let tree = connection.tree(prefixes[0]);

    let results = tree
        .call_each("test.status", Some("3"), false, &[prefixes[0], prefixes[1]])
        .await;
    assert!(
        matches!(&results[0], (route, Outcome::Skipped) if *route == prefixes[0]),
        "{results:?}"
    );
    assert!(
        matches!(
            &results[1],
            (route, Outcome::Refused(Refusal::OutsideView(RouteError::OutsideSubtree)))
                if *route == prefixes[1]
        ),
        "{results:?}"
    );

    let first = [prefixes[0]];
    let refused = tree
        .call_each("test.status", Some("300"), false, &first)
        .await;
    assert!(
        matches!(&refused[0].1, Outcome::Refused(Refusal::DoesNotFit(_))),
        "{refused:?}"
    );
    let unnamed = tree
        .call_each("test.nothing", Some("3"), false, &first)
        .await;
    assert!(
        matches!(&unnamed[..], [(route, Outcome::Refused(Refusal::NoSuchRpc))] if *route == prefixes[0]),
        "{unnamed:?}"
    );

    assert_eq!(statuses(&connection, &prefixes), [0, 0], "nothing is made");
    drop(connection);
    drop(proxy);
}

/// A route named twice in one call refuses the call for every device. Each
/// place it is named says so, the others are skipped, and nothing is made.
#[tokio::test]
async fn a_route_named_twice_stops_the_call_for_every_device() {
    let (_devices, proxy, connection, prefixes) = two_devices();
    settle(&connection, &prefixes);
    let tree = connection.tree(DeviceRoute::root());
    let routes = [prefixes[0], prefixes[1], prefixes[0]];

    let results = tree
        .call_each("test.status", Some("3"), false, &routes)
        .await;

    assert!(
        matches!(
            &results[..],
            [
                (_, Outcome::Refused(Refusal::NamedTwice)),
                (_, Outcome::Skipped),
                (_, Outcome::Refused(Refusal::NamedTwice)),
            ]
        ),
        "{results:?}"
    );
    let said: Vec<DeviceRoute> = results.iter().map(|(route, _)| *route).collect();
    assert_eq!(said, routes);
    assert_eq!(statuses(&connection, &prefixes), [0, 0], "nothing is made");
    drop(connection);
    drop(proxy);
}

/// A device lost once its table is known is sent the call all the same.
/// Its outcome is an error or unknown, and every other device takes it.
#[tokio::test]
async fn a_device_lost_after_its_table_loaded_fails_alone() {
    let (mut devices, proxy, connection, prefixes) = two_devices();
    settle(&connection, &prefixes);
    let lost = connection.device(prefixes[1]);
    let presence = lost.presence_updates();
    drop(devices.pop());
    let start = std::time::Instant::now();
    loop {
        let update = presence.recv_async().await.unwrap();
        if matches!(update, crate::session::Presence::Lost { .. }) {
            break;
        }
        assert!(start.elapsed() < WAIT, "the device was never lost");
    }
    let tree =
        (connection.tree(DeviceRoute::root())).with_timeout(std::time::Duration::from_millis(500));

    let results = tree
        .call_each("test.status", Some("3"), false, &prefixes)
        .await;

    assert!(
        matches!(&results[0], (route, Outcome::Ok(Some(RpcValue::U64(3)))) if *route == prefixes[0]),
        "{results:?}"
    );
    assert!(
        matches!(&results[1], (route, Outcome::Error(_) | Outcome::Unknown(_)) if *route == prefixes[1]),
        "{results:?}"
    );
    drop(connection);
    drop(proxy);
}

/// Closing one clone ends every subscription and view of the connection,
/// though they outlive the clone, and the proxy lets the client go. A
/// device of it is lost as the proxy was lost, whether it was heard
/// or not.
#[test]
fn a_close_ends_every_handle_on_the_connection() {
    let device = device();
    let proxy = proxy(None);
    let connection = open_through(&proxy, &device.url).unwrap();
    let view = connection.device(DeviceRoute::root());
    let unheard = connection.device("/9".parse().unwrap());
    let presence = view.presence_updates();
    assert_eq!(view.get::<String>("dev.name").unwrap(), NAME);

    connection.clone().close();
    drop(connection);

    let deadline = Instant::now() + WAIT;
    let ended = loop {
        match presence.recv_deadline(deadline) {
            Ok(_) | Err(RecvError::Lagged(_)) => {}
            Err(ended) => break ended,
        }
    };
    assert_eq!(ended, RecvError::Closed);
    assert!(view.get::<String>("dev.name").is_err());
    for gone in [view.presence(), unheard.presence()] {
        assert!(
            matches!(
                gone,
                Presence::Lost {
                    cause: Some(LostCause::ProxyLost),
                    ..
                }
            ),
            "{gone:?}"
        );
    }
    while !proxy.clients().is_empty() {
        assert!(
            Instant::now() < deadline,
            "the proxy kept the closed client"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The routes of a tree come from the proxy, each as the client sees it
/// through the mount that shows it.
#[test]
fn the_routes_through_a_mount_come_from_the_proxy() {
    let device = device();
    let proxy = proxy(None);
    let prefix: DeviceRoute = "/3".parse().unwrap();
    let mounted = Layout {
        mounts: vec![Mount {
            url: device.url.clone(),
            source: DeviceRoute::root(),
            prefix,
        }],
    };
    let address = ProxyAddress {
        url: proxy.endpoint(),
        ensure: None,
    };
    let connection = Connection::mount_at(&address, &mounted, WAIT).unwrap();

    let routes = connection.tree(DeviceRoute::root()).routes_updates();
    let heard = wait_for(&routes, |routes| !routes.is_empty());
    assert_eq!(heard, [prefix]);
    assert_eq!(connection.tree(prefix).routes(), [prefix]);
}

/// A proxy whose link is another proxy keeps the state of the device
/// behind it as of any device, for each of its clients, through the other proxy.
#[test]
fn clients_of_a_proxy_behind_a_proxy_share_its_state() {
    let (_device, upstream) = proxied();
    let downstream = proxy(None);
    for _ in 0..2 {
        let connection = open_through(&downstream, &upstream.endpoint()).unwrap();
        let view = connection.device(DeviceRoute::root());
        let metadata = view.metadata().expect("the proxy collects the metadata");
        assert_eq!(metadata.device().name(), NAME);
        let settings = view.settings().expect("the proxy reads the settings");
        assert_eq!(
            settings.get("test.amplitude"),
            Some(&1f64.to_le_bytes()[..])
        );
    }
}
