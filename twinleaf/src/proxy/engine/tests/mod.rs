mod settings_sim;

use super::*;
use crate::data::fixtures::segment_record;
use crate::data::DeviceMetadataSnapshot;
use crate::proto::data as wire;
use crate::proto::rpc as wire_rpc;
use crate::proto::rpc::RpcError;
use crate::proto::SessionId;
use crate::rt::Supervisor;
use crate::session::rpc::{CallError, RpcDescriptor, RpcRegistryError, RpcValue};
use crate::session::tests::packets::{announcement, broadcast, commit_part, description};
use crate::session::tests::packets::{device_reply, samples};
use crate::session::tests::wait_for;
use crate::session::Joined;
use crate::session::RegistryState;
use crate::session::TestProxy;
use crate::session::{Field, CHANGES, REGISTRY, SETTINGS};
use crate::session::{Receiver, RecvError, Scope};
use crate::tio::packet::{Payload, ProxyRx};
use crate::tio::transport::TransportEvent;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant as StdInstant;

/// Feeds a client the whole link, with watch 1 following the device at
/// the root, from the engine whose store is `store`.
fn client_of(store: &Arc<Mutex<Store>>, mounts: &Mounts) -> Arc<Outbox> {
    let (outbox, root) = (Arc::<Outbox>::default(), DeviceRoute::root());
    let mount = Mount::new(root, root, &outbox, store);
    mount.watch(
        1,
        Watch {
            route: root,
            table: false,
        },
    );
    mounts.add(mount);
    outbox
}

/// Takes what `outbox` holds, as a client's task does, pausing between
/// takes for a while that `seed` picks, until a packet `done` picks has
/// gone. Returns everything taken, in order.
fn take_until(outbox: &Outbox, seed: u64, done: impl Fn(&Packet) -> bool) -> Vec<Packet> {
    let deadline = StdInstant::now() + Duration::from_secs(20);
    let (mut taken, mut pause) = (Vec::new(), seed);
    loop {
        assert!(
            StdInstant::now() < deadline,
            "the last packet never went out"
        );
        let queued = outbox.take().packets;
        outbox.check();
        let finished = queued.iter().any(&done);
        taken.extend(queued);
        if finished {
            return taken;
        }
        pause = (pause * 7 + 3) % 11;
        std::thread::sleep(Duration::from_micros(pause * 200));
    }
}

/// A metadata update's place in what a client took, the id and start of
/// each segment it holds, and its device's session.
type Renewal = (usize, Vec<(u8, u32)>, u32);

/// Each update in `taken`, with its place there, as the client joins them.
fn joined(taken: &[Packet]) -> Vec<(usize, Update)> {
    let mut joined = Joined::default();
    let replies = taken
        .iter()
        .enumerate()
        .filter_map(|(place, packet)| match packet.payload() {
            Payload::ProxyRx(ProxyRx::Reply(reply)) => Some((place, reply.value)),
            _ => None,
        });
    replies
        .filter_map(|(place, value)| Some((place, joined.join(value)?)))
        .collect()
}

/// Each metadata update in `taken`, as the client joins them.
fn segment_updates(taken: &[Packet]) -> Vec<Renewal> {
    let mut updates = Vec::new();
    for (place, update) in joined(taken) {
        let Update::Metadata(Some(records)) = update else {
            continue;
        };
        let (mut segments, mut session) = (Vec::new(), 0);
        for record in records {
            let (record, _) = Packet::from_slice_prefix(&record).unwrap();
            let Payload::Metadata(record, _) = record.payload() else {
                continue;
            };
            match record.read() {
                Some(wire::Metadata::Segment(segment)) => {
                    segments.push((segment.segment_id.value(), segment.start_time))
                }
                Some(wire::Metadata::Device(device)) => session = device.session.value(),
                _ => {}
            }
        }
        updates.push((place, segments, session));
    }
    updates
}

/// Whatever the interleaving of segment records and samples, and however
/// the client's task takes from its outbox meanwhile, the client hears
/// each record ahead of every sample the device sent after it. A sample
/// that goes out goes out under the record it was sent under.
#[test]
fn a_client_hears_each_record_ahead_of_every_sample_sent_after_it() {
    let root = DeviceRoute::root();
    let done = route("/9");
    for seed in 1..=4u64 {
        let (store, mounts, proxy) = engine_with_mounts(&Supervisor::new());
        let outbox = client_of(&store, &mounts);
        let taking = Arc::clone(&outbox);
        let taker =
            std::thread::spawn(move || take_until(&taking, seed, |packet| packet.route() == done));
        describe(&proxy, root, 1);
        let mut random = seed;
        let mut next = move || {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            random >> 60
        };
        let (mut segment, mut start, mut first) = (0, 0, 0);
        let mut sent = HashMap::new();
        for _ in 0..3000 {
            match next() {
                0 => {
                    (segment, start) = (segment ^ 1, start + 1);
                    proxy.send(broadcast(record(segment, start), root));
                }
                1 => proxy.send(broadcast(record(segment, start), root)),
                _ => {
                    sent.insert(first, (segment, start));
                    proxy.send(Packet::samples(1, segment, first, &[0; 400], root).unwrap());
                    first += 100;
                }
            }
        }
        proxy.send(Packet::heartbeat(done));
        let taken = taker.join().unwrap();

        let updates = segment_updates(&taken);
        let mut held = HashMap::new();
        let mut updates = updates.into_iter().peekable();
        let mut decoded = 0;
        for (place, packet) in taken.iter().enumerate() {
            while let Some((_, segments, _)) = updates.next_if(|(at, ..)| *at <= place) {
                held.extend(segments);
            }
            let Payload::Samples(data) = packet.payload() else {
                continue;
            };
            let (segment, start) = sent[&data.first.value()];
            assert_eq!(
                held.get(&segment),
                Some(&start),
                "seed {seed}: sample {} went out under another record",
                data.first.value()
            );
            decoded += 1;
        }
        assert!(decoded > 0, "seed {seed}: no sample went out");
    }
}

/// A mount added while its link has lost the device hears so first, at
/// the root of its subtree, and then hears the device come back along
/// with the mount that was there.
#[test]
fn a_mount_added_while_its_device_is_lost_hears_so_first() {
    let root = DeviceRoute::root();
    let mounts = Mounts::new("tcp://device");
    let (early, late) = (Arc::<Outbox>::default(), Arc::<Outbox>::default());
    let store = Arc::default();
    mounts.add(Mount::new(root, root, &early, &store));
    mounts.feed(&Packet::heartbeat(root));
    mounts.feed(&Packet::link(LinkStatus::SensorDisconnected));

    mounts.add(Mount::new(route("/1"), route("/2"), &late, &store));
    mounts.feed(&Packet::link(LinkStatus::SensorReconnected));

    let heard = |outbox: &Outbox| -> Vec<_> {
        let taken = outbox.take().packets;
        taken
            .iter()
            .map(|pkt| (pkt.route(), pkt.link_status()))
            .collect()
    };
    let (lost, back) = (
        Some(LinkStatus::SensorDisconnected),
        Some(LinkStatus::SensorReconnected),
    );
    assert_eq!(heard(&early), [(root, None), (root, lost), (root, back)]);
    assert_eq!(heard(&late), [(route("/2"), lost), (route("/2"), back)]);
}

/// The segment record of `segment` that starts at `start`.
fn record(segment: u8, start: u32) -> wire::Metadata<'static> {
    wire::Metadata::Segment(wire::Segment {
        start_time: start,
        ..segment_record(segment)
    })
}

/// A heartbeat of the old session goes out ahead of the metadata of the
/// new one, and the samples the device sent after it go out after it,
/// so a client never meets a stale heartbeat behind newer metadata.
#[test]
fn an_old_sessions_heartbeat_goes_out_ahead_of_the_new_sessions_metadata() {
    let root = DeviceRoute::root();
    let (store, mounts, proxy) = engine_with_mounts(&Supervisor::new());
    let outbox = client_of(&store, &mounts);
    describe(&proxy, root, 1);
    proxy.send(Packet::heartbeat_session(1, root));
    proxy.send(Packet::heartbeat_session(2, root));
    describe(&proxy, root, 2);
    proxy.send(samples(5, root));

    let is_sample = |packet: &Packet| matches!(packet.payload(), Payload::Samples(_));
    let taken = take_until(&outbox, 0, is_sample);
    let beat = taken.iter().position(|packet| match packet.payload() {
        Payload::Heartbeat(beat) => beat.session().map(SessionId::value) == Some(1),
        _ => false,
    });
    let updates = segment_updates(&taken);
    let renewed = updates.iter().find(|(_, _, session)| *session == 2);
    let sample = taken.iter().position(is_sample);
    let renewed = renewed.map(|(place, ..)| *place);
    assert!(
        beat < renewed && renewed < sample,
        "{beat:?} {renewed:?} {sample:?}"
    );
    assert!(beat.is_some());
}

/// An engine whose port is a pair of channels, with its tasks on `tasks`.
/// Returns its store and the port's far end, which plays the link.
fn engine_on(tasks: &Supervisor) -> (Arc<Mutex<Store>>, TestProxy) {
    let (store, _, proxy) = engine_with_mounts(tasks);
    (store, proxy)
}

/// An engine as [`engine_on`] starts it, with the mounts it feeds.
fn engine_with_mounts(tasks: &Supervisor) -> (Arc<Mutex<Store>>, Arc<Mounts>, TestProxy) {
    let (port, proxy) = test_port(tasks);
    let store = Arc::new(Mutex::new(Store::new(true)));
    let mounts = Mounts::new("tcp://device");
    let serving = serve(Arc::clone(&store), Arc::clone(&mounts), port);
    tasks.spawn("proxy state", serving);
    (store, mounts, proxy)
}

/// An engine's port, and its far end, which tasks on `tasks` join to it.
/// It lets the port go once the far end drops, as the link's worker does.
fn test_port(tasks: &Supervisor) -> (Port, TestProxy) {
    let (hears, heard) = mpsc::unbounded_channel();
    let (sent, mut asked) = mpsc::channel(crate::proxy::worker::client_tx_channel_size());
    let (deliver, delivered) = crate::chan::unbounded();
    let (writes, written) = crate::chan::unbounded();
    tasks.spawn("the link's packets", async move {
        while let Ok(Ok(TransportEvent::Packet(packet))) = delivered.recv_async().await {
            let _ = hears.send(Heard::Packet(packet));
        }
    });
    tasks.spawn("the engine's calls", async move {
        while let Some(packet) = asked.recv().await {
            let _ = writes.send(packet);
        }
    });
    let proxy = TestProxy {
        sent: written,
        deliver,
    };
    (Port { heard, sent }, proxy)
}

fn engine() -> (Arc<Mutex<Store>>, TestProxy) {
    engine_on(&Supervisor::new())
}

fn follow<T: Clone>(store: &Mutex<Store>, route: DeviceRoute, field: Field<T>) -> Receiver<T> {
    lock(store).follow(route, field)
}

fn presence(store: &Mutex<Store>, route: DeviceRoute) -> Receiver<Presence> {
    follow(store, route, PRESENCE)
}

fn metadata(store: &Mutex<Store>, route: DeviceRoute) -> Receiver<MetadataState> {
    follow(store, route, METADATA)
}

fn route(text: &str) -> DeviceRoute {
    text.parse().expect("a valid route")
}

fn describe(proxy: &TestProxy, route: DeviceRoute, session: u32) {
    for packet in description(route, session) {
        proxy.send(packet);
    }
}

/// The route, args and id of the `dev.metadata` call the engine
/// submitted.
fn metadata_call(proxy: &TestProxy) -> (DeviceRoute, Vec<u8>, u16) {
    let (route, name, args, id) = proxy.call();
    assert_eq!(name, wire::METADATA_RPC_METHOD);
    (route, args, id)
}

/// Whether the session wrote anything within `within`.
fn wrote_within(proxy: &TestProxy, within: Duration) -> bool {
    proxy.sent.recv_timeout(within).is_ok()
}

/// The current segment of the one stream a snapshot describes.
fn current_segment(snapshot: &DeviceMetadataSnapshot) -> u8 {
    snapshot
        .stream(crate::proto::StreamId::new(1))
        .expect("the described stream")
        .segment()
        .segment_id()
        .value()
}

fn snapshot(state: &MetadataState) -> Option<&DeviceMetadataSnapshot> {
    match state {
        MetadataState::Ready(snapshot) => Some(snapshot),
        MetadataState::Pending | MetadataState::Unsupported => None,
    }
}

fn lost(presence: &Presence) -> bool {
    matches!(presence, Presence::Lost { .. })
}

fn alive(presence: &Presence) -> bool {
    matches!(presence, Presence::Alive { .. })
}

#[test]
fn metadata_discovery_completes_over_independent_calls() {
    let (store, proxy) = engine();
    let child = route("/1");
    let _followed = [
        metadata(&store, DeviceRoute::root()),
        metadata(&store, child),
    ];
    proxy.send(samples(0, DeviceRoute::root()));
    proxy.send(samples(0, child));

    // Both routes bootstrap at once, and answering them out of order
    // must still reach the right parser state.
    let first = metadata_call(&proxy);
    let second = metadata_call(&proxy);
    assert_ne!(first.0, second.0, "one query per route");
    assert!(first.1.is_empty() && second.1.is_empty(), "both bootstrap");
    proxy.reply(second.2, &device_reply(), second.0);
    proxy.reply(first.2, &device_reply(), first.0);

    let wanted: Vec<Vec<u8>> = (0..2).map(|_| metadata_call(&proxy).1).collect();
    assert!(
        wanted
            .iter()
            .all(|args| *args == wire::MetadataSelector::stream(1).encode()),
        "each reply reached its own route, which now wants only its stream"
    );
}

/// A segment UPDATE replaces the current segment of a route that never
/// stopped being complete, so completeness alone would miss the change.
#[test]
fn a_live_segment_rollover_republishes_metadata_and_replays_the_latest() {
    let root = DeviceRoute::root();
    let (store, proxy) = engine();
    let followed = metadata(&store, root);
    describe(&proxy, root, 1);
    wait_for(&followed, |state| {
        snapshot(state).is_some_and(|snapshot| current_segment(snapshot) == 0)
    });

    proxy.send(broadcast(wire::Metadata::Segment(segment_record(1)), root));
    wait_for(&followed, |state| {
        snapshot(state).is_some_and(|snapshot| current_segment(snapshot) == 1)
    });

    let late = metadata(&store, root);
    let first = late
        .recv_timeout(Duration::from_secs(5))
        .expect("the state");
    assert_eq!(snapshot(&first).map(current_segment), Some(1));
}

/// A session change makes the route rediscover. Receivers are told what
/// it found instead of keeping what the old session said.
#[test]
fn a_new_session_republishes_metadata_once_the_route_rediscovers() {
    let root = DeviceRoute::root();
    let (store, proxy) = engine();
    let followed = metadata(&store, root);
    describe(&proxy, root, 1);
    wait_for(&followed, |state| {
        snapshot(state).is_some_and(|snapshot| snapshot.device().session().value() == 1)
    });

    proxy.send(Packet::heartbeat_session(2, root));
    describe(&proxy, root, 2);
    wait_for(&followed, |state| {
        snapshot(state).is_some_and(|snapshot| snapshot.device().session().value() == 2)
    });
}

#[test]
fn a_route_without_dev_metadata_is_asked_once() {
    let (store, proxy) = engine();
    let followed = metadata(&store, DeviceRoute::root());
    proxy.send(samples(0, DeviceRoute::root()));

    let (route, _, id) = metadata_call(&proxy);
    proxy.refuse(id, wire_rpc::RpcError::NotFound, route);

    wait_for(&followed, |state| {
        matches!(state, MetadataState::Unsupported)
    });
    assert!(
        !wrote_within(&proxy, Duration::from_millis(500)),
        "discovery does not re-arm for a route with no dev.metadata"
    );
}

/// A refusal answering a query the reset already overtook belongs to the
/// session that ended, and must not condemn the route discovering now.
#[test]
fn a_refusal_from_before_a_reset_does_not_condemn_the_route() {
    let root = DeviceRoute::root();
    let (store, proxy) = engine();
    let followed = presence(&store, root);
    let routes = lock(&store).follow_routes(Scope::subtree(root));
    proxy.send(samples(0, root));
    let (stale_route, _, stale) = metadata_call(&proxy);

    proxy.send(Packet::link(LinkStatus::SensorDisconnected));
    wait_for(&followed, lost);
    proxy.refuse(stale, wire_rpc::RpcError::NotFound, stale_route);

    // The refusal reaches the engine ahead of the packet sent after it.
    let child = route("/1");
    proxy.send(samples(0, child));
    wait_for(&routes, |routes| routes.contains(&child));
    let late = metadata(&store, root);
    assert!(
        matches!(
            late.recv_timeout(Duration::from_secs(5)),
            Ok(MetadataState::Pending)
        ),
        "the stale refusal condemned a route that had moved on"
    );
}

/// A link's status reaches the devices it serves. Another device's
/// heartbeat is not their business.
#[test]
fn a_device_follows_its_link_but_not_another_routes_heartbeat() {
    let (root, child) = (DeviceRoute::root(), route("/1"));
    let (store, proxy) = engine();
    let (other, device) = (presence(&store, root), presence(&store, child));
    proxy.send(Packet::heartbeat(child));
    wait_for(&device, alive);

    proxy.send(Packet::heartbeat(root));
    wait_for(&other, alive);
    assert_eq!(
        device.recv_timeout(Duration::from_millis(200)),
        Err(RecvError::Timeout),
        "the device heard another route's heartbeat"
    );

    proxy.send(Packet::link(LinkStatus::SensorDisconnected));
    let next = device.recv_timeout(Duration::from_secs(5));
    assert!(next.as_ref().is_ok_and(lost), "got {next:?}");
}

/// A status carries a fabricated route, since `FailedToConnect` means
/// nothing is there, so it must never mint a device. An upstream proxy
/// older than `PROXY_RX` sends it as a legacy status, at the root.
#[test]
fn a_status_packet_discovers_no_route() {
    let (store, proxy) = engine();
    let routes = lock(&store).follow_routes(Scope::subtree(DeviceRoute::root()));
    assert_eq!(routes.recv(), Ok(Vec::new()));
    let child = route("/1");
    proxy.send(Packet::legacy_status(LinkStatus::FailedToConnect));
    proxy.send(Packet::link(LinkStatus::FailedToConnect).with_route(route("/2")));
    proxy.send(Packet::heartbeat(child));

    let heard = wait_for(&routes, |routes| !routes.is_empty());
    assert_eq!(heard, [child], "only the heartbeat's route exists");
}

/// Behind `tio proxy --mount`, a status arrives on its mount's prefix, so
/// one sensor bouncing redescribes its own subtree and no one else's.
#[test]
fn a_mounts_disconnect_resets_only_its_own_subtree() {
    let (steady, bounced) = (route("/1"), route("/2"));
    let (store, proxy) = engine();
    let (steady_metadata, bounced_metadata) = (metadata(&store, steady), metadata(&store, bounced));
    let (steady_presence, bounced_presence) = (presence(&store, steady), presence(&store, bounced));
    describe(&proxy, steady, 1);
    describe(&proxy, bounced, 1);
    wait_for(&steady_metadata, |state| snapshot(state).is_some());
    wait_for(&bounced_metadata, |state| snapshot(state).is_some());
    wait_for(&steady_presence, alive);
    wait_for(&bounced_presence, alive);

    proxy.send(Packet::link(LinkStatus::SensorDisconnected).with_route(bounced));
    wait_for(&bounced_metadata, |state| {
        matches!(state, MetadataState::Pending)
    });
    wait_for(&bounced_presence, lost);

    describe(&proxy, steady, 1);
    describe(&proxy, bounced, 1);
    wait_for(&bounced_metadata, |state| snapshot(state).is_some());
    assert!(
        matches!(steady_metadata.try_recv(), Ok(None)),
        "the steady mount was reset too"
    );

    proxy.send(Packet::link(LinkStatus::SensorReconnected).with_route(bounced));
    wait_for(&bounced_presence, |presence| {
        *presence == Presence::Connecting
    });
    assert!(
        matches!(steady_presence.try_recv(), Ok(None)),
        "the steady mount reconnected too"
    );
}

/// An upstream proxy announces a mount's status as a link packet, and
/// one that predates `PROXY_RX` announces it as a legacy status. The
/// engine takes either the same way.
#[test]
fn a_link_packet_is_the_same_status_as_a_legacy_one() {
    let mount = route("/2");
    let (store, proxy) = engine();
    let followed = presence(&store, mount);
    let heard = |status: Packet| {
        proxy.send(Packet::heartbeat(mount));
        wait_for(&followed, alive);
        proxy.send(status.with_route(mount));
        followed
            .recv_timeout(Duration::from_secs(5))
            .expect("the engine publishes")
    };

    let legacy = heard(Packet::legacy_status(LinkStatus::SensorDisconnected));
    let link = heard(Packet::link(LinkStatus::SensorDisconnected));

    assert!(
        lost(&legacy),
        "the legacy status lost the mount, got {legacy:?}"
    );
    assert!(lost(&link), "the link status lost the mount, got {link:?}");
}

/// A packet of a type the proxy takes no meaning from reaches a client as it came, but for its
/// route, and never as the proxy's own.
#[test]
fn a_packet_of_no_known_type_reaches_a_client_untouched_but_for_its_route() {
    let (store, mounts, proxy) = engine_with_mounts(&Supervisor::new());
    let (outbox, prefix) = (Arc::<Outbox>::default(), route("/3"));
    mounts.add(Mount::new(DeviceRoute::root(), prefix, &outbox, &store));
    let (user, _) = Packet::from_slice_prefix(&[64, 0, 3, 0, 4, 0xAA, 0xBB]).unwrap();

    proxy.send(user.clone());

    let taken = take_until(&outbox, 1, |packet| packet.ptype() == user.ptype());
    assert_eq!(
        taken.last().unwrap().as_bytes(),
        user.with_route(prefix).as_bytes()
    );
}

/// The affected subtree contains the device, not the other way around. A
/// device below a mount follows that mount's status, and a device on
/// another mount does not.
#[test]
fn a_device_below_the_affected_subtree_follows_its_status() {
    let (pinned, other) = (route("/1/0"), route("/2"));
    let (store, proxy) = engine();
    let (below, elsewhere) = (presence(&store, pinned), presence(&store, other));
    proxy.send(Packet::heartbeat(pinned));
    proxy.send(Packet::heartbeat(other));
    wait_for(&below, alive);
    wait_for(&elsewhere, alive);

    proxy.send(Packet::link(LinkStatus::SensorReconnected).with_route(route("/1")));

    wait_for(&below, |presence| *presence == Presence::Connecting);
    assert_eq!(
        elsewhere.recv_timeout(Duration::from_millis(200)),
        Err(RecvError::Timeout),
        "another mount's status is not this device's business"
    );
}

/// Link state is a level, not an edge, so a receiver that joins during an
/// outage learns what it did not watch happen.
#[test]
fn a_late_receiver_starts_from_the_link_state_it_did_not_watch() {
    let mount = route("/2");
    let (store, proxy) = engine();
    let early = presence(&store, mount);
    proxy.send(samples(0, mount));
    proxy.send(Packet::link(LinkStatus::SensorDisconnected).with_route(mount));
    wait_for(&early, lost);

    let late = presence(&store, mount);
    let first = late
        .recv_timeout(Duration::from_secs(5))
        .expect("the state");
    assert!(lost(&first), "the late receiver starts from {first:?}");
    let routes = lock(&store).follow_routes(Scope::subtree(DeviceRoute::root()));
    assert_eq!(routes.recv_timeout(Duration::from_secs(5)), Ok(vec![mount]));
}

/// A device not heard yet, that a receiver follows, is lost with its
/// link.
#[test]
fn a_followed_device_not_yet_heard_is_lost_with_its_link() {
    let (store, proxy) = engine();
    let unheard = presence(&store, route("/1"));
    proxy.send(Packet::heartbeat(DeviceRoute::root()));
    proxy.send(Packet::link(LinkStatus::SensorDisconnected));

    wait_for(&unheard, lost);
}

#[test]
fn a_route_no_receiver_follows_is_not_asked_for_metadata() {
    let (store, proxy) = engine();
    let (root, elsewhere) = (DeviceRoute::root(), route("/2"));
    let _device = metadata(&store, route("/1"));
    describe(&proxy, root, 1);
    proxy.send(samples(0, root));
    proxy.send(samples(0, elsewhere));

    assert!(
        !wrote_within(&proxy, Duration::from_millis(500)),
        "a route no receiver follows is never asked for metadata"
    );

    let _followed = presence(&store, elsewhere);
    let (route, args, _) = metadata_call(&proxy);
    assert_eq!(route, elsewhere);
    assert!(args.is_empty(), "the newly followed route bootstraps");
}

#[test]
fn overlapping_receivers_share_one_discovery() {
    let (store, proxy) = engine();
    let child = route("/1");
    let _followed = [
        metadata(&store, DeviceRoute::root()),
        metadata(&store, child),
        metadata(&store, child),
    ];
    let _present = presence(&store, child);
    proxy.send(samples(0, DeviceRoute::root()));
    proxy.send(samples(0, child));

    let first = metadata_call(&proxy);
    let second = metadata_call(&proxy);
    assert_ne!(
        first.0, second.0,
        "one bootstrap per route, not per receiver"
    );
    assert!(
        !wrote_within(&proxy, Duration::from_millis(500)),
        "the second receiver started no second discovery"
    );
}

/// A device is connecting until it is heard, alive with the session its
/// heartbeat reports, lost when its link is, and connecting again when
/// the link reconnects. A late receiver starts from the presence now.
#[test]
fn presence_follows_packets_heartbeats_and_link_statuses() {
    let (store, proxy) = engine();
    let root = DeviceRoute::root();
    let followed = presence(&store, root);
    assert_eq!(followed.recv(), Ok(Presence::Connecting));
    proxy.send(Packet::heartbeat_session(7, root));
    assert_eq!(
        followed.recv_timeout(Duration::from_secs(5)),
        Ok(Presence::Alive {
            session: Some(crate::proto::SessionId::new(7))
        })
    );

    proxy.send(Packet::link(LinkStatus::SensorDisconnected));
    assert!(matches!(followed.recv(), Ok(Presence::Lost { .. })));

    proxy.send(Packet::link(LinkStatus::SensorReconnected));
    assert_eq!(followed.recv(), Ok(Presence::Connecting));
    assert_eq!(presence(&store, root).recv(), Ok(Presence::Connecting));
}

/// A device under a hub that goes quiet while the hub keeps sending is
/// lost once it has been silent for [`QUIET`], and alive again once it
/// speaks.
#[tokio::test(start_paused = true)]
async fn a_device_silent_while_its_hub_speaks_is_lost() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let (hub, device) = (DeviceRoute::root(), route("/1"));
    let followed = presence(&store, device);
    proxy.send(Packet::heartbeat(device));
    while !followed.recv_async().await.as_ref().is_ok_and(alive) {}
    let heard = Instant::now();

    let beating = async {
        loop {
            proxy.send(Packet::heartbeat(hub));
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::select! {
        () = beating => unreachable!(),
        now = followed.recv_async() => assert!(now.as_ref().is_ok_and(lost), "{now:?}"),
    }
    assert!(heard.elapsed() >= QUIET, "lost after {:?}", heard.elapsed());

    proxy.send(Packet::heartbeat(device));
    while !followed.recv_async().await.as_ref().is_ok_and(alive) {}
}

/// A device silent for [`QUIET`] is lost then on the paused clock, the
/// moment its presence gives is that one, and how long ago the proxy
/// says it was lost follows the paused clock after.
#[tokio::test(start_paused = true)]
async fn a_quiet_loss_and_its_moment_follow_the_paused_clock() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let device = route("/1");
    let followed = presence(&store, device);
    proxy.send(Packet::heartbeat(device));
    while !followed.recv_async().await.as_ref().is_ok_and(alive) {}
    let heard = Instant::now();

    let now = followed.recv_async().await;
    let Ok(Presence::Lost { since, cause }) = now else {
        panic!("the device was not lost, got {now:?}");
    };
    assert_eq!(heard.elapsed(), QUIET);
    assert_eq!(since, (heard + QUIET).into_std());
    tokio::time::sleep(Duration::from_secs(60)).await;
    let lost = Update::presence(Presence::Lost { since, cause }, None);
    let quiet = LostCause::Quiet.code();
    assert_eq!(lost, Update::Presence(Err(Some(60_000)), quiet, None));
}

/// A device lost for its silence has that as the cause in its lost
/// presence, and keeps it when its link then disconnects, which is the
/// cause of the loss of the root.
#[tokio::test(start_paused = true)]
async fn a_lost_device_keeps_the_cause_of_its_loss() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let (root, device) = (DeviceRoute::root(), route("/1"));
    let followed = presence(&store, root);
    let quiet = presence(&store, device);
    proxy.send(Packet::heartbeat(root));
    proxy.send(Packet::heartbeat(device));
    while !followed.recv_async().await.as_ref().is_ok_and(alive) {}

    // The device at /1 goes silent while the root keeps sending.
    while !quiet.recv_async().await.as_ref().is_ok_and(alive) {}
    let beating = async {
        loop {
            proxy.send(Packet::heartbeat(root));
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    let silent = tokio::select! {
        () = beating => unreachable!(),
        now = quiet.recv_async() => now,
    };
    assert_eq!(cause_of(&silent), Some(LostCause::Quiet), "{silent:?}");

    proxy.send(Packet::link(LinkStatus::SensorDisconnected));
    let now = followed.recv_async().await;
    assert_eq!(cause_of(&now), Some(LostCause::Disconnected), "{now:?}");
    assert_eq!(
        lock(&store).value(device, PRESENCE),
        silent.ok(),
        "a device already lost keeps its loss and the cause of it"
    );
}

/// Each status that loses a device, and a silence of [`QUIET`], gives its
/// cause in the lost presence itself.
#[tokio::test(start_paused = true)]
async fn each_loss_carries_its_cause_in_the_lost_presence() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let root = DeviceRoute::root();
    let followed = presence(&store, root);
    proxy.send(Packet::heartbeat(root));
    while !followed.recv_async().await.as_ref().is_ok_and(alive) {}
    let now = followed.recv_async().await;
    assert_eq!(cause_of(&now), Some(LostCause::Quiet), "{now:?}");
    let statuses = [
        (LinkStatus::SensorDisconnected, LostCause::Disconnected),
        (LinkStatus::FailedToConnect, LostCause::FailedToConnect),
        (LinkStatus::FailedToReconnect, LostCause::FailedToReconnect),
        (LinkStatus::Stopped, LostCause::Stopped),
    ];
    for (status, cause) in statuses {
        proxy.send(Packet::heartbeat(root));
        while !followed.recv_async().await.as_ref().is_ok_and(alive) {}
        proxy.send(Packet::link(status));
        let now = followed.recv_async().await;
        assert_eq!(cause_of(&now), Some(cause), "{now:?}");
    }
}

/// The cause a lost presence carries, or `None` for any other.
fn cause_of(presence: &Result<Presence, RecvError>) -> Option<LostCause> {
    match presence {
        Ok(Presence::Lost { cause, .. }) => *cause,
        _ => None,
    }
}

/// A device's metadata is pending until it is complete, and pending
/// again once its link drops it.
#[test]
fn metadata_is_ready_once_complete_and_pending_after_a_disconnect() {
    let (store, proxy) = engine();
    let root = DeviceRoute::root();
    let followed = metadata(&store, root);
    describe(&proxy, root, 1);
    let ready = wait_for(&followed, |state| snapshot(state).is_some());
    assert_eq!(snapshot(&ready).unwrap().device().name(), "d");

    proxy.send(Packet::link(LinkStatus::SensorDisconnected));
    assert!(matches!(
        followed.recv_timeout(Duration::from_secs(5)),
        Ok(MetadataState::Pending)
    ));
}

/// A route list holds every route heard within its scope, sorted, and
/// only those.
#[test]
fn a_route_list_holds_the_routes_heard_within_its_scope() {
    let (store, proxy) = engine();
    let routes = lock(&store).follow_routes(Scope::subtree(route("/1")));
    assert_eq!(routes.recv(), Ok(Vec::new()));

    for heard in ["/1/2", "/2", "/1/0"] {
        proxy.send(Packet::heartbeat(route(heard)));
    }
    let heard = wait_for(&routes, |heard| heard.len() == 2);
    assert_eq!(heard, [route("/1/0"), route("/1/2")]);
    let all = lock(&store).follow_routes(Scope::subtree(DeviceRoute::root()));
    assert_eq!(all.recv().map(|all| all.len()), Ok(3));
}

/// Setting changes arrive one by one, in the order announced, to the
/// receivers of the device that announced them and no other's.
#[test]
fn setting_changes_arrive_in_order_at_their_own_device() {
    let (store, proxy) = engine();
    let (device, other) = (route("/1"), DeviceRoute::root());
    let changes = lock(&store).follow(device, CHANGES);
    let elsewhere = lock(&store).follow(other, CHANGES);

    proxy.send(announcement("test.amplitude", Some(9), &[1], device));
    proxy.send(announcement("rpc.hash", None, &7u32.to_le_bytes(), device));
    let first = changes.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(
        (first.name.as_str(), first.seq, first.reply),
        ("test.amplitude", Some(9), vec![1])
    );
    let hash = changes.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!((hash.name.as_str(), hash.seq), ("rpc.hash", None));
    assert_eq!(
        elsewhere.recv_timeout(Duration::from_millis(200)).err(),
        Some(RecvError::Timeout),
        "another device's announcement is not this device's change"
    );
}

/// The name, hash and session of the table [`answer_table`] serves.
const TABLE_DEVICE: &str = "state-test-device";
const TABLE_HASH: u32 = 0x5747_e001;

/// Answers the calls the session writes as a device with an announced
/// setting and `settings.version` would, until no call comes for a
/// while. Returns how many times the table was loaded.
fn answer_table(proxy: &TestProxy) -> std::thread::JoinHandle<usize> {
    answer_tables(proxy, Arc::new(AtomicU32::new(TABLE_HASH)))
}

/// Answers as [`answer_table`] does, as a device whose table has the
/// hash that `hash` holds at each call. A table with an odd hash lists
/// the announced setting, and one with an even hash hides it. The device
/// reports the hash as its session too.
fn answer_tables(proxy: &TestProxy, hash: Arc<AtomicU32>) -> std::thread::JoinHandle<usize> {
    let (sent, deliver) = (proxy.sent.clone(), proxy.deliver.clone());
    std::thread::spawn(move || {
        let proxy = TestProxy { sent, deliver };
        let mut loads = 0;
        while let Ok(packet) = proxy.sent.recv_timeout(Duration::from_secs(2)) {
            let asked = answer(&proxy, &packet, hash.load(Ordering::SeqCst));
            loads += usize::from(asked.as_deref() == Some("dev.name"));
        }
        loads
    })
}

/// Answers `packet` as the device of [`answer_tables`] does, with the
/// table of hash `hash`. Returns the name of the RPC it calls, if it is
/// a call by name.
fn answer(proxy: &TestProxy, packet: &Packet, hash: u32) -> Option<String> {
    let listed = [("test.amplitude", 0xA310u16), ("settings.version", 0x8140)];
    let table = &listed[usize::from(hash.is_multiple_of(2))..];
    let packet::Payload::RpcRequest(request) = packet.payload() else {
        return None;
    };
    let wire_rpc::Method::ByName(name) = request.method else {
        return None;
    };
    let (id, route) = (request.id.value(), packet.route());
    let name = std::str::from_utf8(name).expect("a UTF-8 name");
    let reply = match name {
        "dev.name" => TABLE_DEVICE.as_bytes().to_vec(),
        "rpc.hash" => hash.to_le_bytes().to_vec(),
        "dev.session" => hash.to_le_bytes().to_vec(),
        "rpc.listinfo" if request.args.is_empty() => (table.len() as u16).to_le_bytes().to_vec(),
        "rpc.listinfo" => {
            let index = u16::from_le_bytes([request.args[0], request.args[1]]);
            let (name, meta) = table[usize::from(index)];
            let mut reply = meta.to_le_bytes().to_vec();
            reply.extend_from_slice(name.as_bytes());
            reply
        }
        "settings.version" => 5u32.to_le_bytes().to_vec(),
        "test.amplitude" => vec![1],
        _ => {
            proxy.refuse(id, wire_rpc::RpcError::NotFound, route);
            return Some(name.to_string());
        }
    };
    proxy.reply(id, &reply, route);
    Some(name.to_string())
}

/// A change the device announces after an `rpc.hash` that names another
/// table carries no table until that table loads, and the new table
/// after. A change recorded before keeps the old table, and decodes with
/// it while the store holds a new one that lacks its entry.
#[tokio::test(start_paused = true)]
async fn a_change_after_a_new_table_carries_the_new_table() {
    const SWITCHED: u32 = 0x5747_e101;
    let (store, proxy) = engine_on(&Supervisor::current());
    let root = DeviceRoute::root();
    proxy.send(Packet::heartbeat(root));
    let (tables, changes) = (
        follow(&store, root, REGISTRY),
        follow(&store, root, CHANGES),
    );
    let old = answer_until_loaded(&proxy, &tables, SWITCHED).await;
    answer_until_idle(&proxy, SWITCHED).await;

    proxy.send(announcement("test.amplitude", Some(6), &[2], root));
    let before = changes.recv_async().await.unwrap();
    let announced = (SWITCHED + 1).to_le_bytes();
    proxy.send(announcement("rpc.hash", Some(7), &announced, root));
    proxy.send(announcement("test.amplitude", Some(8), &[3], root));
    let new = answer_until_loaded(&proxy, &tables, SWITCHED + 1).await;
    proxy.send(announcement("test.amplitude", Some(9), &[4], root));
    let mut carried = Vec::new();
    for _ in 0..3 {
        let change = changes.recv_async().await.unwrap();
        carried.push(change.rpc_registry().map(Arc::as_ptr));
    }

    assert_eq!(new.hash, Some(SWITCHED + 1));
    assert!(Arc::ptr_eq(before.rpc_registry().unwrap(), &old));
    assert_eq!(carried, [None, None, Some(Arc::as_ptr(&new))]);
    assert_eq!(before.value().unwrap(), RpcValue::U64(2));
}

/// A device heard again after its link reconnects reports no session
/// until its next heartbeat, so a setting it announces before then
/// carries no table, while the store still holds the table read in its
/// session.
#[tokio::test(start_paused = true)]
async fn a_change_before_the_first_heartbeat_after_a_reconnect_carries_no_table() {
    let (store, proxy) = engine_on(&Supervisor::current());
    let root = DeviceRoute::root();
    proxy.send(Packet::heartbeat(root));
    let (tables, changes) = (
        follow(&store, root, REGISTRY),
        follow(&store, root, CHANGES),
    );
    let table = answer_until_loaded(&proxy, &tables, TABLE_HASH).await;
    answer_until_idle(&proxy, TABLE_HASH).await;

    proxy.send(announcement("test.amplitude", Some(6), &[2], root));
    let before = changes.recv_async().await.unwrap();
    proxy.send(Packet::link(LinkStatus::SensorReconnected));
    proxy.send(announcement("test.amplitude", Some(7), &[3], root));
    let after = changes.recv_async().await.unwrap();

    assert!(Arc::ptr_eq(before.rpc_registry().unwrap(), &table));
    assert!(after.rpc_registry().is_none());
}

/// A heartbeat of a new session with no link loss is a reconnect, as is a
/// first session other than the one the table in force was read in. The
/// epoch moves once and the table loads again.
#[test]
fn a_new_session_moves_the_epoch_and_loads_the_table_again() {
    const BOOTED: u32 = 0x5747_e301;
    let root = DeviceRoute::root();
    for first in [
        Packet::heartbeat_session(BOOTED, root),
        Packet::heartbeat(root),
    ] {
        let (store, proxy) = engine();
        let hash = Arc::new(AtomicU32::new(BOOTED));
        let answering = answer_tables(&proxy, Arc::clone(&hash));
        let tables = follow(&store, root, REGISTRY);
        proxy.send(first);
        let wait = Duration::from_secs(5);
        tables.recv_timeout(wait).unwrap().expect("the table loads");
        let epoch = lock(&store).epoch(root);

        hash.store(BOOTED + 2, Ordering::SeqCst);
        proxy.send(Packet::heartbeat_session(BOOTED + 2, root));
        let new = tables.recv_timeout(wait).unwrap().expect("it loads again");

        assert_eq!(lock(&store).epoch(root), epoch + 1);
        assert_eq!(new.session, Some(SessionId::new(BOOTED + 2)));
        drop(tables);
        answering.join().expect("the device answers");
    }
}

/// A table read in another session than the one the engine holds is a
/// restart too, and the table loads again.
#[tokio::test(start_paused = true)]
async fn a_table_read_in_another_session_than_the_engine_holds_loads_again() {
    const BOOTED: u32 = 0x5747_e401;
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let root = DeviceRoute::root();
    let tables = follow(&store, root, REGISTRY);
    proxy.send(Packet::heartbeat_session(BOOTED + 2, root));
    let stale = answer_until_loaded(&proxy, &tables, BOOTED).await;
    let reloading = answer_until_loaded(&proxy, &tables, BOOTED + 2);
    let new = tokio::time::timeout(QUIET, reloading)
        .await
        .expect("the table loads again");

    assert_eq!(stale.session, Some(SessionId::new(BOOTED)));
    assert_eq!(new.session, Some(SessionId::new(BOOTED + 2)));
    assert_eq!(lock(&store).epoch(root), 1);
}

/// A table whose load was in flight when the link reconnected is held
/// once it lands, but is not in force, so a change recorded then carries
/// no table. The load the reconnect calls for puts its table in force.
#[test]
fn a_table_loaded_across_a_reconnect_is_not_in_force() {
    let (store, proxy) = engine();
    let root = DeviceRoute::root();
    proxy.send(Packet::heartbeat(root));
    let (tables, changes) = (
        follow(&store, root, REGISTRY),
        follow(&store, root, CHANGES),
    );
    let wait = Duration::from_secs(5);
    let deadline = StdInstant::now() + wait;
    let name_of = |packet: &Packet| match packet.payload() {
        packet::Payload::RpcRequest(request) => match request.method {
            wire_rpc::Method::ByName(name) => name.to_vec(),
            wire_rpc::Method::ById(_) => Vec::new(),
        },
        _ => Vec::new(),
    };

    // The load is in flight once the engine asks the device's name.
    let mut asked = Vec::new();
    while asked
        .last()
        .is_none_or(|packet| name_of(packet) != b"dev.name")
    {
        asked.push(proxy.sent.recv_timeout(wait).expect("the engine loads"));
    }
    proxy.send(Packet::link(LinkStatus::SensorReconnected));
    for packet in &asked {
        answer(&proxy, packet, TABLE_HASH);
    }
    let landed = loop {
        assert!(StdInstant::now() < deadline, "the load never landed");
        if let Ok(Some(loaded)) = tables.try_recv() {
            break loaded.expect("the table loads");
        }
        if let Ok(packet) = proxy.sent.recv_timeout(Duration::from_millis(20)) {
            answer(&proxy, &packet, TABLE_HASH);
        }
    };
    proxy.send(announcement("test.amplitude", Some(6), &[2], root));
    let across = changes.recv_timeout(wait).unwrap();

    let answering = answer_table(&proxy);
    let reloaded = tables
        .recv_timeout(wait)
        .unwrap()
        .expect("the table loads again");
    proxy.send(announcement("test.amplitude", Some(7), &[3], root));
    let after = changes.recv_timeout(wait).unwrap();

    assert!(across.rpc_registry().is_none());
    assert!(!Arc::ptr_eq(&landed, &reloaded));
    assert!(Arc::ptr_eq(after.rpc_registry().unwrap(), &reloaded));
    drop((tables, changes));
    answering.join().expect("the device answers");
}

/// A device heard again after it went quiet has reconnected, though its
/// link reported nothing, as a port of a hub that is plugged in again
/// does. A change it announces before its table loads again carries no
/// table, even as its heartbeats report no session, and the table the
/// reconnect calls for is in force once it loads.
#[tokio::test(start_paused = true)]
async fn a_device_heard_again_after_going_quiet_loads_its_table_again() {
    const QUIETED: u32 = 0x5747_e201;
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let device = route("/1");
    let (tables, changes, followed) = (
        follow(&store, device, REGISTRY),
        follow(&store, device, CHANGES),
        presence(&store, device),
    );
    proxy.send(Packet::heartbeat(device));
    let old = answer_until_loaded(&proxy, &tables, QUIETED).await;
    answer_until_idle(&proxy, QUIETED).await;
    proxy.send(announcement("test.amplitude", Some(6), &[2], device));
    let before = changes.recv_async().await.unwrap();

    let quiet = Instant::now();
    while !followed.recv_async().await.as_ref().is_ok_and(lost) {}
    assert!(quiet.elapsed() >= QUIET, "lost after {:?}", quiet.elapsed());
    proxy.send(Packet::heartbeat(device));
    proxy.send(announcement("test.amplitude", Some(7), &[3], device));
    let after_quiet = changes.recv_async().await.unwrap();
    assert!(
        after_quiet.rpc_registry().is_none(),
        "the table read before the device went quiet is in force"
    );
    let reloading = answer_until_loaded(&proxy, &tables, QUIETED);
    let new = tokio::time::timeout(QUIET, reloading)
        .await
        .expect("the table loads again");
    answer_until_idle(&proxy, QUIETED).await;
    proxy.send(announcement("test.amplitude", Some(8), &[4], device));
    let after_reload = changes.recv_async().await.unwrap();

    assert!(Arc::ptr_eq(before.rpc_registry().unwrap(), &old));
    assert!(!Arc::ptr_eq(&old, &new));
    assert!(Arc::ptr_eq(after_reload.rpc_registry().unwrap(), &new));
}

/// Answers each call the session writes as the device of
/// [`answer_tables`] with the table of hash `hash` does, until a table
/// lands in `tables`. Returns the table.
async fn answer_until_loaded(
    proxy: &TestProxy,
    tables: &Receiver<RegistryState>,
    hash: u32,
) -> Arc<RpcRegistry> {
    loop {
        tokio::select! {
            biased;
            table = tables.recv_async() => return table.unwrap().expect("the table loads"),
            packet = proxy.sent.recv_async() => {
                answer(proxy, &packet.unwrap(), hash);
            }
        }
    }
}

/// Answers each call the session writes as [`answer_until_loaded`]
/// does, until none comes for a while.
async fn answer_until_idle(proxy: &TestProxy, hash: u32) {
    let idle = Duration::from_millis(100);
    while let Ok(packet) = tokio::time::timeout(idle, proxy.sent.recv_async()).await {
        answer(proxy, &packet.unwrap(), hash);
    }
}

/// The table is loaded once for every receiver, the settings are read
/// and then kept by each announcement, and a new table hash loads the
/// table again, which drops the settings read with the old one.
#[test]
fn the_table_and_settings_load_once_and_follow_announcements() {
    let (store, proxy) = engine();
    let root = DeviceRoute::root();
    let answering = answer_table(&proxy);
    proxy.send(Packet::heartbeat(root));
    let settings = follow(&store, root, SETTINGS);
    let wait = Duration::from_secs(5);

    let first = settings.recv_timeout(wait).expect("the settings are read");
    assert_eq!(first.version(), Some(5));
    assert_eq!(first.get("test.amplitude"), Some(&[1u8][..]));
    assert_eq!(first.get("settings.version"), None);
    let registry = follow(&store, root, REGISTRY)
        .recv_timeout(wait)
        .expect("the table is shared")
        .expect("the table loaded");
    assert_eq!(registry.hash, Some(TABLE_HASH));

    proxy.send(announcement("test.amplitude", Some(6), &[2], root));
    let next = settings
        .recv_timeout(wait)
        .expect("the announcement is kept");
    assert_eq!(
        (next.version(), next.get("test.amplitude")),
        (Some(6), Some(&[2u8][..]))
    );

    let tables = follow(&store, root, REGISTRY);
    tables.recv_timeout(wait).unwrap().unwrap();
    proxy.send(announcement(
        "rpc.hash",
        Some(7),
        &(TABLE_HASH + 1).to_le_bytes(),
        root,
    ));
    tables
        .recv_timeout(wait)
        .expect("the table loads again")
        .unwrap();
    let stale = follow(&store, root, SETTINGS);
    if let Ok(Some(read)) = stale.try_recv() {
        assert_eq!(
            read.version(),
            Some(5),
            "settings of the old table were kept"
        );
    }
    let reread = settings
        .recv_timeout(wait)
        .expect("the settings are read again");
    assert_eq!(reread.version(), Some(5));
    drop((settings, stale, tables));
    assert_eq!(answering.join().expect("the device answers"), 2);
}

/// A table watch hears each table ahead of the settings read with it, and
/// no settings read with another table than the one it heard last.
#[test]
fn a_table_watch_hears_each_table_ahead_of_the_settings_read_with_it() {
    let (store, mounts, proxy) = engine_with_mounts(&Supervisor::new());
    let root = DeviceRoute::root();
    let outbox = Arc::<Outbox>::default();
    let mount = Mount::new(root, root, &outbox, &store);
    mount.watch(
        2,
        Watch {
            route: root,
            table: true,
        },
    );
    mounts.add(mount);
    let hash = Arc::new(AtomicU32::new(TABLE_HASH));
    let answering = answer_tables(&proxy, Arc::clone(&hash));
    proxy.send(Packet::heartbeat(root));
    let settings = follow(&store, root, SETTINGS);
    settings
        .recv_timeout(Duration::from_secs(5))
        .expect("the settings are read");
    let next = TABLE_HASH + 2;
    hash.store(next, Ordering::SeqCst);
    proxy.send(announcement("rpc.hash", Some(6), &next.to_le_bytes(), root));

    let deadline = StdInstant::now() + Duration::from_secs(10);
    let mut taken = Vec::new();
    let mut heard = loop {
        taken.extend(outbox.take().packets);
        let heard: Vec<_> = joined(&taken)
            .into_iter()
            .filter_map(|(_, update)| match update {
                Update::Table(Ok((hash, _, _)), _) => Some(("table", hash)),
                Update::Settings(hash, _, _) => Some(("settings", hash)),
                _ => None,
            })
            .collect();
        if heard.last() == Some(&("settings", Some(next))) {
            break heard;
        }
        assert!(
            StdInstant::now() < deadline,
            "the new settings never came, {heard:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    heard.dedup();
    let (old, new) = (Some(TABLE_HASH), Some(next));
    assert_eq!(
        heard,
        [
            ("table", old),
            ("settings", old),
            ("table", new),
            ("settings", new)
        ]
    );
    drop(settings);
    assert_eq!(answering.join().expect("the device answers"), 2);
}

/// A device watch names the table each announced setting was recorded
/// under ahead of the first setting recorded under it, and names no table
/// ahead of a setting recorded while none was in force. A table loaded
/// again with the hash and session of the one named is not named again.
#[test]
fn a_watch_names_each_table_ahead_of_the_settings_recorded_under_it() {
    let store = Arc::new(Mutex::new(Store::new(true)));
    let (mounts, outbox) = (Mounts::new("tcp://device"), Arc::<Outbox>::default());
    let route = DeviceRoute::root();
    let mount = Mount::new(route, route, &outbox, &store);
    mount.watch(
        1,
        Watch {
            route,
            table: false,
        },
    );
    mounts.add(mount);
    let table = |hash| {
        Arc::new(RpcRegistry::from_entries(
            Vec::new(),
            Vec::new(),
            Some(hash),
            None,
        ))
    };
    let (old, new) = (table(1), table(2));
    let record = |seq| {
        let name = "test.amplitude".to_string();
        let change = lock(&store).record_change(route, name, Some(seq), vec![1]);
        mounts.change(route, &change);
        change
    };

    let before = record(0);
    lock(&store).set_registry(route, Ok(Arc::clone(&old)));
    let (first, second) = (record(1), record(2));
    lock(&store).set_registry(route, Ok(Arc::clone(&new)));
    let after = record(3);
    lock(&store).set_registry(route, Ok(table(2)));
    let reloaded = record(4);

    let taken: Vec<Packet> = outbox.take().packets.into();
    let announced = joined(&taken).into_iter().map(|(_, update)| update);
    let announced: Vec<_> = announced
        .filter(|update| !matches!(update, Update::Metadata(_)))
        .collect();
    assert_eq!(
        announced,
        [
            Update::recorded(None),
            Update::setting(before),
            Update::recorded(Some(&old)),
            Update::setting(first),
            Update::setting(second),
            Update::recorded(Some(&new)),
            Update::setting(after),
            Update::setting(reloaded),
        ]
    );
}

/// A device that marks where its commits end has its settings move once, at a commit's end, and
/// a commit its link cuts short is never shown.
#[test]
fn settings_move_by_whole_commits_and_never_by_one_cut_short() {
    let (store, proxy) = engine();
    let root = DeviceRoute::root();
    answer_table(&proxy);
    proxy.send(Packet::heartbeat(root));
    let settings = follow(&store, root, SETTINGS);
    let first = settings
        .recv_timeout(Duration::from_secs(5))
        .expect("the settings are read");
    assert_eq!(first.version(), Some(5));
    let quiet = Duration::from_millis(300);
    proxy.send(commit_part("test.amplitude", 6, 2, false));
    assert!(
        settings.recv_timeout(quiet).is_err(),
        "half a commit was shown"
    );
    proxy.send(commit_part("test.other", 7, 9, true));
    let whole = settings
        .recv_timeout(Duration::from_secs(5))
        .expect("the commit is shown");
    assert_eq!(
        (whole.version(), whole.get("test.amplitude")),
        (Some(7), Some(&[2u8][..]))
    );

    proxy.send(commit_part("test.amplitude", 8, 3, false));
    proxy.send(Packet::link(LinkStatus::SensorDisconnected));
    proxy.send(Packet::link(LinkStatus::SensorReconnected));
    proxy.send(Packet::heartbeat(DeviceRoute::root()));
    let reread = std::iter::from_fn(|| settings.recv_timeout(Duration::from_secs(5)).ok())
        .inspect(|read| assert_ne!(read.get("test.amplitude"), Some(&[3u8][..]), "a cut commit"))
        .find(|read| read.version() == Some(5));
    assert!(reread.is_some(), "the settings are read again");
}

/// A tracker keeps its device's table while a receiver follows it and
/// for the linger after, so a receiver that follows again soon finds it
/// at once. Then the tracker stops and the table is dropped, so a device
/// no one asks is never walked again and no one is handed a table no
/// one keeps current.
#[tokio::test(start_paused = true)]
async fn a_table_no_receiver_follows_is_dropped_after_its_linger() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let root = DeviceRoute::root();
    proxy.send(Packet::heartbeat(root));
    let registry = follow(&store, root, REGISTRY);
    answer_until_loaded(&proxy, &registry, TABLE_HASH).await;
    answer_until_idle(&proxy, TABLE_HASH).await;
    drop(registry);
    let again = follow(&store, root, REGISTRY);
    assert!(
        matches!(again.try_recv(), Ok(Some(Ok(_)))),
        "the table lingers"
    );
    drop(again);

    tokio::time::sleep(LINGER / 2).await;
    assert!(
        lock(&store).value(root, REGISTRY).is_some(),
        "the table was dropped before its linger ended"
    );
    tokio::time::sleep(LINGER).await;
    assert!(
        lock(&store).value(root, REGISTRY).is_none(),
        "the table outlived its tracker"
    );
    proxy.send(Packet::link(LinkStatus::SensorReconnected));
    let asked = tokio::time::timeout(RELOAD_DELAY * 2, proxy.sent.recv_async()).await;
    assert!(asked.is_err(), "a stopped tracker loaded the table again");
}

/// A table that failed to load is loaded again after [`RELOAD_DELAY`]
/// only once its device is heard, so a tracker never asks a device that
/// is not there again and again. The device stays alive over the wait
/// on samples, which its tracker is not told.
#[tokio::test(start_paused = true)]
async fn a_table_that_failed_loads_again_only_once_its_device_is_heard() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let device = route("/9");
    let registry = follow(&store, device, REGISTRY);
    proxy.send(Packet::heartbeat(device));
    let idle = Duration::from_millis(500);
    while let Ok(packet) = tokio::time::timeout(idle, proxy.sent.recv_async()).await {
        let packet = packet.unwrap();
        if let packet::Payload::RpcRequest(request) = packet.payload() {
            proxy.refuse(
                request.id.value(),
                wire_rpc::RpcError::NotFound,
                packet.route(),
            );
        }
    }
    let failed = registry.recv_async().await.expect("the failure");
    assert!(failed.is_err(), "{failed:?}");

    let sampling = async {
        loop {
            proxy.send(samples(0, device));
            tokio::time::sleep(QUIET / 2).await;
        }
    };
    tokio::select! {
        () = sampling => unreachable!(),
        asked = tokio::time::timeout(RELOAD_DELAY * 2, proxy.sent.recv_async()) => {
            assert!(asked.is_err(), "a device not heard since was asked again");
        }
    }
    proxy.send(Packet::heartbeat(device));
    let asked = proxy.sent.recv_async().await.unwrap();
    assert_eq!(asked.route(), device);
}

/// A table whose load the proxy gave up on after it sent a call fails as
/// a lost answer, not as the device's refusal.
#[tokio::test(start_paused = true)]
async fn a_table_load_the_proxy_gave_up_on_fails_as_a_lost_answer() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let device = route("/9");
    let registry = follow(&store, device, REGISTRY);
    proxy.send(Packet::heartbeat(device));
    let idle = Duration::from_millis(500);
    while let Ok(packet) = tokio::time::timeout(idle, proxy.sent.recv_async()).await {
        let packet = packet.unwrap();
        if let packet::Payload::RpcRequest(request) = packet.payload() {
            let id = request.id.value();
            proxy.send(Packet::rpc_error(id, RpcError::Timeout, packet.route()));
        }
    }
    let failed = registry.recv_async().await.expect("the failure");
    let Err(RpcRegistryError::DeviceRpcError(CallError::DeviceError(refusal))) = failed else {
        panic!("{failed:?}");
    };
    assert_eq!(refusal.error, RpcError::Timeout);
}

/// A settings snapshot in which the proxy gives up on a read fails, and
/// holds no values in place of a snapshot with one missing. The next
/// change the device announces takes the snapshot again, whole.
#[tokio::test(start_paused = true)]
async fn a_snapshot_the_proxy_gave_up_on_fails_and_is_taken_again() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let device = route("/1");
    let settings = follow(&store, device, SETTINGS);
    proxy.send(Packet::heartbeat(device));
    let mut given_up = false;
    let first = loop {
        tokio::select! {
            biased;
            read = settings.recv_async() => break read.unwrap(),
            packet = proxy.sent.recv_async() => {
                let packet = packet.unwrap();
                let asks_amplitude = matches!(
                    packet.payload(),
                    packet::Payload::RpcRequest(request)
                        if request.method == wire_rpc::Method::ByName(b"test.amplitude")
                );
                match packet.payload() {
                    packet::Payload::RpcRequest(request) if asks_amplitude && !given_up => {
                        given_up = true;
                        let id = request.id.value();
                        proxy.send(Packet::rpc_error(id, RpcError::Timeout, packet.route()));
                    }
                    _ => {
                        answer(&proxy, &packet, TABLE_HASH);
                    }
                }
            }
        }
    };
    assert!(given_up);
    assert_eq!(first.version(), None, "a snapshot with a value lost stood");
    assert_eq!(first.get("test.amplitude"), None);

    proxy.send(announcement("test.amplitude", Some(6), &[2], device));
    let again = loop {
        tokio::select! {
            biased;
            read = settings.recv_async() => break read.unwrap(),
            packet = proxy.sent.recv_async() => {
                answer(&proxy, &packet.unwrap(), TABLE_HASH);
            }
        }
    };
    assert_eq!(again.version(), Some(5));
    assert_eq!(again.get("test.amplitude"), Some(&[1u8][..]));
}

/// A table followed of a device not heard starts no tracker, so a watch
/// of a route where nothing is asks nothing, until the device is heard.
#[test]
fn a_table_of_a_device_not_heard_is_not_loaded_until_it_is() {
    let (store, proxy) = engine();
    let device = route("/9");
    let _registry = follow(&store, device, REGISTRY);
    assert!(
        !wrote_within(&proxy, Duration::from_millis(500)),
        "a tracker asked"
    );

    proxy.send(Packet::heartbeat(device));
    let (asked, ..) = proxy.call();
    assert_eq!(asked, device);
}

/// A device a reconnect of its link left connecting is lost once it has
/// been silent for [`QUIET`], rather than connecting for ever.
#[tokio::test(start_paused = true)]
async fn a_device_left_connecting_by_a_reconnect_is_lost_when_silent() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let device = route("/1");
    let followed = presence(&store, device);
    proxy.send(Packet::heartbeat(device));
    while !followed.recv_async().await.as_ref().is_ok_and(alive) {}

    proxy.send(Packet::link(LinkStatus::SensorReconnected));
    assert_eq!(followed.recv_async().await, Ok(Presence::Connecting));
    let reconnected = Instant::now();
    let now = tokio::time::timeout(QUIET * 2, followed.recv_async()).await;
    assert!(
        now.as_ref().is_ok_and(|now| now.as_ref().is_ok_and(lost)),
        "{now:?}"
    );
    assert!(
        reconnected.elapsed() >= QUIET,
        "lost after {:?}",
        reconnected.elapsed()
    );
}

/// A device whose link fails to reconnect is lost at the moment of the
/// status on the paused clock.
#[tokio::test(start_paused = true)]
async fn a_loss_by_status_is_dated_on_the_paused_clock() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let device = route("/1");
    let followed = presence(&store, device);
    proxy.send(Packet::heartbeat(device));
    while !followed.recv_async().await.as_ref().is_ok_and(alive) {}
    tokio::time::sleep(QUIET / 3).await;

    proxy.send(Packet::link(LinkStatus::FailedToReconnect).with_route(device));
    let failed = Instant::now();
    let now = followed.recv_async().await;
    let Ok(Presence::Lost { since, .. }) = now else {
        panic!("the device was not lost, got {now:?}");
    };
    assert_eq!(since, failed.into_std());
}

/// The engine follows every packet its link sends, however many, so a
/// status after a flood of samples still reaches the receivers.
#[test]
fn the_engine_loses_none_of_its_input() {
    let (store, proxy) = engine();
    let root = DeviceRoute::root();
    let followed = presence(&store, root);
    let changes = lock(&store).follow(root, CHANGES);
    for first in 0..20_000 {
        proxy.send(samples(first, root));
    }
    for seq in 0..100 {
        proxy.send(announcement("test.amplitude", Some(seq), &[1], root));
    }
    proxy.send(Packet::link(LinkStatus::SensorDisconnected));

    let seqs: Vec<_> = (0..100)
        .map(|_| changes.recv_timeout(Duration::from_secs(5)).unwrap().seq)
        .collect();
    assert_eq!(seqs, (0..100).map(Some).collect::<Vec<_>>());
    wait_for(&followed, lost);
}

/// A route whose metadata query failed is asked again when its backoff
/// ends on the clock the engine sleeps on, and not before.
#[tokio::test(start_paused = true)]
async fn a_failed_metadata_query_is_asked_again_when_its_backoff_ends() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let _followed = metadata(&store, DeviceRoute::root());
    tokio::time::sleep(Duration::from_millis(1)).await;
    proxy.send(samples(0, DeviceRoute::root()));

    let asked = proxy.sent.recv_async().await.unwrap();
    let packet::Payload::RpcRequest(request) = asked.payload() else {
        panic!("expected a metadata query, got {:?}", asked.payload());
    };
    proxy.refuse(request.id.value(), wire_rpc::RpcError::Busy, asked.route());
    let refused = Instant::now();

    let again = proxy.sent.recv_async().await.unwrap();
    assert_eq!(again.route(), asked.route());
    assert_eq!(refused.elapsed(), super::metadata::RETRY_FIRST);
}

/// After a bootstrap reply that describes the whole device, a new session
/// makes the route bootstrap again, and that query goes out at once.
#[tokio::test(start_paused = true)]
async fn a_relearns_bootstrap_query_is_sent_at_once() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let root = DeviceRoute::root();
    let followed = metadata(&store, root);
    tokio::time::sleep(Duration::from_millis(1)).await;
    proxy.send(samples(0, root));

    let asked = proxy.sent.recv_async().await.unwrap();
    let packet::Payload::RpcRequest(request) = asked.payload() else {
        panic!("expected a metadata query, got {:?}", asked.payload());
    };
    assert!(request.args.is_empty(), "a bootstrap query");
    let (route, id) = (asked.route(), request.id.value());
    let mut whole = vec![0u8; wire::MAX_METADATA_REPLY_SIZE];
    let mut len = 0;
    for record in crate::data::fixtures::metadata_records(1) {
        len += record.write_reply_frame(&mut whole[len..]).unwrap();
    }
    proxy.reply(id, &whole[..len], route);
    while !followed
        .recv_async()
        .await
        .as_ref()
        .is_ok_and(|state| snapshot(state).is_some())
    {}

    proxy.send(Packet::heartbeat_session(2, root));
    let relearned = Instant::now();
    let asked = tokio::time::timeout(super::metadata::RETRY_FIRST / 2, proxy.sent.recv_async())
        .await
        .expect("the bootstrap query goes out at once")
        .unwrap();
    let packet::Payload::RpcRequest(request) = asked.payload() else {
        panic!("expected a metadata query, got {:?}", asked.payload());
    };
    assert!(request.args.is_empty(), "a bootstrap query");
    assert_eq!(relearned.elapsed(), Duration::ZERO);
}

/// A device that answers every metadata query with a reply that fills
/// nothing is asked again on the delay a failed query waits, which
/// doubles, and not at once.
#[tokio::test(start_paused = true)]
async fn a_reply_that_fills_nothing_is_asked_again_on_a_backoff() {
    let tasks = Supervisor::current();
    let (store, proxy) = engine_on(&tasks);
    let root = DeviceRoute::root();
    let _followed = metadata(&store, root);
    tokio::time::sleep(Duration::from_millis(1)).await;
    proxy.send(samples(0, root));

    let until = Instant::now() + Duration::from_secs(10);
    let mut beat = tokio::time::interval(Duration::from_secs(1));
    let mut calls = 0;
    while calls < 1000 {
        tokio::select! {
            () = crate::chan::sleep_until(until) => break,
            _ = beat.tick() => proxy.send(Packet::heartbeat(root)),
            asked = proxy.sent.recv_async() => {
                let asked = asked.unwrap();
                if let packet::Payload::RpcRequest(request) = asked.payload() {
                    calls += 1;
                    proxy.reply(request.id.value(), &[], asked.route());
                }
            }
        }
    }
    assert!(
        (3..=8).contains(&calls),
        "{calls} dev.metadata calls in 10 s"
    );
}

/// A route whose metadata query is backing off and that the engine
/// stops asking, as its device is lost or no receiver follows it, sets
/// no wake for the retry, so the engine sleeps past the moment it was
/// due. Asked again, it is asked at once as its backoff has passed, and
/// its next failure doubles the delay as the schedule says.
#[tokio::test(start_paused = true)]
async fn a_retry_the_engine_will_not_make_sets_no_wake() {
    for unfollowed in [false, true] {
        let tasks = Supervisor::current();
        let (port, proxy) = test_port(&tasks);
        let store = Arc::new(Mutex::new(Store::new(true)));
        let mounts = Mounts::new("tcp://device");
        let mut engine = Engine::new(&store, &mounts, port);
        let device = route("/1");
        let mut followed = Some(presence(&store, device));
        engine.take(&Packet::heartbeat(device));
        engine.discover();
        refuse_busy(&proxy, &mut engine, device).await;
        let retry = Instant::now() + super::metadata::RETRY_FIRST;
        assert_eq!(engine.next_wake(), Some(retry));

        if unfollowed {
            followed = None;
            pruned(|cx| lock(&store).prune_gone(cx)).await;
            engine.follow_demand();
        } else {
            engine.apply_status(device, LinkStatus::FailedToReconnect);
        }
        crate::chan::sleep_until(retry + Duration::from_millis(1)).await;
        let wake = engine.next_wake();
        assert!(
            wake.is_none_or(|wake| wake > Instant::now()),
            "unfollowed {unfollowed}, the engine wakes at once for a retry it will not make"
        );

        if followed.is_none() {
            followed = Some(presence(&store, device));
            engine.follow_demand();
        }
        engine.take(&Packet::heartbeat(device));
        engine.discover();
        let asked_at = Instant::now();
        refuse_busy(&proxy, &mut engine, device).await;
        assert_eq!(
            asked_at,
            Instant::now(),
            "unfollowed {unfollowed}, asked late"
        );
        let doubled = asked_at + super::metadata::RETRY_FIRST * 2;
        assert_eq!(engine.next_wake(), Some(doubled), "unfollowed {unfollowed}");
        drop(followed);
    }
}

/// Refuses the one `dev.metadata` call to `device` that the engine has
/// sent as busy, and has the engine take the refusal.
async fn refuse_busy(proxy: &TestProxy, engine: &mut Engine, device: DeviceRoute) {
    let asking = tokio::time::timeout(Duration::from_secs(1), proxy.sent.recv_async());
    let asked = asking.await.expect("the engine asks").unwrap();
    let packet::Payload::RpcRequest(request) = asked.payload() else {
        panic!("expected a metadata query, got {:?}", asked.payload());
    };
    assert_eq!(asked.route(), device);
    proxy.refuse(request.id.value(), wire_rpc::RpcError::Busy, device);
    let refusal = engine.inlet.recv().await.expect("the refusal");
    engine.take_inlet(refusal);
}

/// A status supersedes the presence of every device in the subtree it
/// covers, so a mount's loss never outlives the reconnect of the whole
/// link that ended it.
#[test]
fn a_broader_status_supersedes_the_narrower_state_it_covers() {
    let mount = route("/2");
    let (store, proxy) = engine();
    let early = presence(&store, mount);
    proxy.send(samples(0, mount));
    wait_for(&early, alive);
    proxy.send(Packet::link(LinkStatus::SensorDisconnected).with_route(mount));
    wait_for(&early, lost);

    proxy.send(Packet::link(LinkStatus::SensorReconnected));
    wait_for(&early, |presence| *presence == Presence::Connecting);
    let below = lock(&store).value(route("/2/1"), PRESENCE);
    assert!(
        below.is_none_or(|below| below == Presence::Connecting),
        "{below:?}"
    );
}

/// Every receiver ends once the engine does, with its link, rather than
/// waiting on state no one will send. The status saying why the link
/// failed may be the last packet the link sends, and it still counts.
#[test]
fn the_receivers_end_with_the_engine() {
    let (store, proxy) = engine();
    let followed = presence(&store, DeviceRoute::root());
    proxy.send(Packet::heartbeat(DeviceRoute::root()));
    proxy.send(Packet::link(LinkStatus::FailedToReconnect));
    drop(proxy);

    let deadline = StdInstant::now() + Duration::from_secs(5);
    let mut heard = false;
    let ended = loop {
        match followed.recv_deadline(deadline) {
            Ok(now) => heard |= lost(&now),
            Err(ended) => break ended,
        }
    };
    assert!(heard, "the link's last status was not taken");
    assert_eq!(ended, RecvError::Disconnected);

    let late = presence(&store, DeviceRoute::root());
    let ended = loop {
        if let Err(ended) = late.recv_timeout(Duration::from_secs(5)) {
            break ended;
        }
    };
    assert_eq!(ended, RecvError::Disconnected);
}

/// The table that lists `listed`, by name and meta.
fn registry(listed: &[(&str, u16)]) -> RpcRegistry {
    let listed = (listed.iter()).map(|&(name, meta)| RpcDescriptor::from_meta(meta, name.into()));
    RpcRegistry::new(listed.collect())
}

/// An engine following the settings of the device at the root, whose table lists `listed`, shown
/// at `settled` if given, with the mount and outbox of a client watching it and the engine's asks.
fn following(
    listed: &[(&str, u16)],
    settled: Option<settings::Settled>,
) -> (Engine, Arc<Mount>, Arc<Outbox>, mpsc::Receiver<Packet>) {
    let route = DeviceRoute::root();
    let (_, heard) = mpsc::unbounded_channel();
    let (sent, asked) = mpsc::channel(crate::proxy::worker::client_tx_channel_size());
    let store = Arc::new(Mutex::new(Store::new(true)));
    let mounts = Mounts::new("tcp://device");
    let mut engine = Engine::new(&store, &mounts, Port { heard, sent });
    let outbox = Arc::<Outbox>::default();
    let mount = Mount::new(route, route, &outbox, &store);
    mount.watch(1, Watch { route, table: true });
    mounts.add(Arc::clone(&mount));
    let registry = Arc::new(registry(listed));
    let epoch = lock(&store).epoch(route);
    lock(&store).set_loaded(route, Ok(Arc::clone(&registry)), epoch);
    let mut cache = SettingsCache::new(&registry);
    let shown = settled.map(|settled| cache.settle(settled)).is_some();
    let state = Tracking::Loaded {
        registry,
        cache,
        snapshot: None,
    };
    let tracker = Tracker {
        unwatched: None,
        state,
        held: VecDeque::new(),
        newest: None,
        shown: false,
        replies: VecDeque::new(),
    };
    engine.trackers.insert(route, tracker);
    if shown {
        engine.publish(route);
    }
    (engine, mount, outbox, asked)
}

/// A cached entry, another and the count, the table [`following`] lists for the held reply tests.
const LISTED: [(&str, u16); 3] = [
    ("test.amplitude", 0xA310),
    ("test.status", 0xA110),
    ("settings.version", 0x8140),
];

/// The heartbeat of session 1 once the settings reach `settings`.
fn beat(settings: u32) -> Heard {
    let (session, mut raw) = (crate::proto::SessionId::new(1), [0; 16]);
    let len = (crate::proto::heartbeat::Heartbeat::Session {
        session,
        settings: Some(settings),
    })
    .write(&mut raw)
    .unwrap();
    Heard::Packet(Packet::from_slice_prefix(&raw[..len]).unwrap().0)
}

/// The reply `value` to the call `id` of `mount`'s client by `test.amplitude`.
fn answered(mount: &Arc<Mount>, id: u16, value: u8) -> Heard {
    let answer = Packet::rpc_reply(id, &[value], DeviceRoute::root()).unwrap();
    let name = Some("test.amplitude".to_string());
    Heard::Answer(Arc::clone(mount), answer, name)
}

/// The settings updates and answers `outbox` holds, in the order its client takes them.
fn heard(outbox: &Outbox) -> Vec<String> {
    let taken: Vec<Packet> = outbox.take().packets.into();
    let updates = joined(&taken)
        .into_iter()
        .filter_map(|(place, update)| match update {
            Update::Settings(_, version, _) => Some((place, format!("settings {version:?}"))),
            _ => None,
        });
    let answers = (taken.iter().enumerate()).filter_map(|(place, packet)| match packet.payload() {
        Payload::RpcReply(reply) => Some((
            place,
            format!("reply {} {:?}", reply.req_id.value(), reply.value),
        )),
        Payload::RpcError(error) => Some((
            place,
            format!("error {} {}", error.req_id.value(), error.code),
        )),
        _ => None,
    });
    let mut heard: Vec<_> = updates.chain(answers).collect();
    heard.sort();
    heard.into_iter().map(|(_, heard)| heard).collect()
}

/// What [`heard`] says of the call `id` failing as an unknown outcome.
fn timeout(id: u16) -> String {
    format!("error {id} {}", RpcError::Timeout.value())
}

/// Answers each read of the snapshot under way until it ends, the count at `counter` or refused,
/// `test.amplitude` at `amplitude` and anything else at 6.
fn resync(
    engine: &mut Engine,
    asked: &mut mpsc::Receiver<Packet>,
    counter: Option<u32>,
    amplitude: u8,
) {
    let root = DeviceRoute::root();
    while engine.snapshot_of(root).is_some() {
        let asked = asked.try_recv().expect("a resync read");
        let Payload::RpcRequest(request) = asked.payload() else {
            panic!("the resync reads, got {:?}", asked.payload());
        };
        let wire_rpc::Method::ByName(name) = request.method else {
            panic!("the resync reads by name");
        };
        let id = request.id.value();
        let answer = match (name, counter) {
            (b"settings.version", Some(counter)) => {
                Packet::rpc_reply(id, &counter.to_le_bytes(), root)
            }
            (b"settings.version", None) => Ok(Packet::rpc_error(id, RpcError::NotFound, root)),
            (b"test.amplitude", Some(_) | None) => Packet::rpc_reply(id, &[amplitude], root),
            (_, Some(_) | None) => Packet::rpc_reply(id, &[6], root),
        };
        engine.take_heard(Heard::Packet(answer.unwrap()));
    }
}

/// A reply that comes while its device's settings do not cover the device's latest number goes
/// once they do, a commit's end included, after them and carrying their value of the entry it
/// called, or fails at its deadline on the engine's clock as an unknown outcome. The reads that
/// resync and an error are not held.
#[tokio::test(start_paused = true)]
async fn a_held_reply_goes_once_the_settings_cover_it_with_their_value_or_fails_at_its_deadline() {
    let root = DeviceRoute::root();
    let settled = (5, BTreeMap::from([("test.amplitude".to_string(), vec![1])]));
    let (mut engine, mount, outbox, mut asked) = following(&LISTED, Some(settled));

    engine.take_heard(beat(5));
    engine.take_heard(answered(&mount, 40, 1));
    assert_eq!(heard(&outbox), ["settings Some(5)", "reply 40 [1]"]);
    engine.take_heard(beat(7));
    engine.take_heard(answered(&mount, 41, 3));
    let refused = Packet::rpc_error(42, RpcError::NotFound, root);
    engine.take_heard(Heard::Answer(Arc::clone(&mount), refused, None));
    let error = format!("error 42 {}", RpcError::NotFound.value());
    assert_eq!(heard(&outbox), [error]);
    resync(&mut engine, &mut asked, Some(7), 2);
    assert_eq!(heard(&outbox), ["settings Some(7)", "reply 41 [2]"]);

    engine.take_heard(Heard::Packet(commit_part("test.amplitude", 8, 4, false)));
    engine.take_heard(answered(&mount, 43, 9));
    assert_eq!(heard(&outbox), Vec::<String>::new());
    engine.take_heard(Heard::Packet(commit_part("test.status", 9, 6, true)));
    assert_eq!(heard(&outbox), ["settings Some(9)", "reply 43 [4]"]);

    engine.take_heard(Heard::Packet(commit_part("test.amplitude", 10, 5, false)));
    engine.take_heard(answered(&mount, 44, 5));
    let late = Duration::from_secs(1);
    tokio::time::advance(late).await;
    engine.take_heard(Heard::Packet(Packet::heartbeat(root)));
    let (_inlet, inlet) = mpsc::unbounded_channel();
    engine.inlet = inlet;
    crate::chan::spawn(engine.run());
    let tick = Duration::from_millis(1);
    tokio::time::sleep(DEFAULT_RPC_TIMEOUT - late - tick).await;
    assert_eq!(heard(&outbox), Vec::<String>::new());
    tokio::time::sleep(2 * tick).await;
    assert_eq!(heard(&outbox), [timeout(44)]);
}

/// A reply held as its device reconnects fails, and one that comes while the table loads again
/// waits for the settings read since, or goes as it came once the load fails or the cache stops
/// caching, and fails once no watch has followed the table for its linger. A reply before any
/// settings are shown goes at once.
#[tokio::test(start_paused = true)]
async fn a_held_reply_waits_for_the_settings_of_its_link_and_fails_with_its_tracker() {
    let root = DeviceRoute::root();
    let (mut engine, mount, outbox, mut asked) = following(&LISTED, None);
    let relinked = |engine: &mut Engine| {
        engine.take_heard(Heard::Packet(Packet::link(LinkStatus::SensorDisconnected)));
        engine.take_heard(Heard::Packet(Packet::heartbeat(root)));
    };

    engine.take_heard(beat(5));
    engine.take_heard(answered(&mount, 40, 1));
    assert_eq!(heard(&outbox), ["reply 40 [1]"]);
    resync(&mut engine, &mut asked, Some(5), 1);
    assert_eq!(heard(&outbox), ["settings Some(5)"]);

    engine.take_heard(Heard::Packet(commit_part("test.amplitude", 6, 3, false)));
    engine.take_heard(answered(&mount, 41, 3));
    relinked(&mut engine);
    engine.take_heard(answered(&mount, 42, 3));
    assert_eq!(heard(&outbox), [timeout(41)]);
    engine.loaded(root, Ok(registry(&LISTED)));
    resync(&mut engine, &mut asked, Some(1), 7);
    assert_eq!(heard(&outbox), ["settings Some(1)", "reply 42 [7]"]);

    engine.take_heard(beat(3));
    engine.take_heard(answered(&mount, 43, 2));
    resync(&mut engine, &mut asked, None, 2);
    assert_eq!(heard(&outbox), ["settings None"]);
    engine.take_heard(Heard::Packet(Packet::heartbeat_session(1, root)));
    assert_eq!(heard(&outbox), ["reply 43 [2]"]);

    relinked(&mut engine);
    engine.take_heard(answered(&mount, 44, 4));
    engine.loaded(root, Err(RpcRegistryError::TableChanged));
    assert_eq!(heard(&outbox), ["reply 44 [4]"]);

    let hash = announcement("rpc.hash", Some(4), &7u32.to_le_bytes(), root);
    engine.take_heard(Heard::Packet(hash));
    engine.take_heard(answered(&mount, 45, 5));
    mount.unwatch(1);
    engine.follow_demand();
    tokio::time::advance(LINGER).await;
    engine.expire();
    assert_eq!(heard(&outbox), [timeout(45)]);
}
