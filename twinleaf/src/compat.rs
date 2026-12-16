//! What the host owes C firmware and the tools already in the field.

use crate::device::tests::fixtures::open_through;
use crate::proto::packet::PacketType;
use crate::proto::rpc::{RpcError, RpcMeta, RpcMetaFlags};
use crate::proto::DeviceRoute;
use crate::proxy::Proxy;
use crate::session::tests::wait_for;
use crate::sim::tests::{bench, layout, root, route, Drive};
use crate::sim::{Bench, Config, Listen, Profile};
use crate::tio::packet::tests::received;
use crate::tio::packet::{LinkStatus, Packet, Payload};
use bytes::Bytes;
use std::time::Duration;
use twinleaf_device::sim::simulated::PASSWORD;

/// The legacy form knows no stop, so it says that reconnecting failed.
#[test]
fn a_legacy_stop_encodes_as_failed_to_reconnect() {
    let packet = Packet::legacy_status(LinkStatus::Stopped);

    assert_eq!(packet.as_bytes(), [64, 0, 1, 0, 2]);
}

/// Only the `PROXY_RX` form carries a stop, so a 4 in a type 64 packet is
/// some other `USER` packet and must not end its subtree's session.
#[test]
fn a_legacy_status_never_reads_as_stopped() {
    let packet = Packet::from_wire(Bytes::from_static(&[64, 0, 1, 0, 4])).unwrap();

    assert_eq!(packet.link_status(), Some(LinkStatus::Unknown(4)));
}

#[test]
fn a_legacy_status_decodes_as_it_was_sent() {
    let packet = received(&Packet::legacy_status(LinkStatus::SensorReconnected));

    assert!(matches!(
        packet.payload(),
        Payload::LegacyStatus(LinkStatus::SensorReconnected)
    ));
    assert!(matches!(
        received(&Packet::legacy_status(LinkStatus::Stopped)).payload(),
        Payload::LegacyStatus(LinkStatus::FailedToReconnect)
    ));
}

/// Both forms announce the same status, which the legacy form can only
/// differ on for a stop.
#[test]
fn both_forms_announce_the_same_link_status() {
    for status in [
        LinkStatus::SensorDisconnected,
        LinkStatus::SensorReconnected,
        LinkStatus::FailedToReconnect,
        LinkStatus::FailedToConnect,
        LinkStatus::Unknown(9),
    ] {
        let link = received(&Packet::link(status));
        let legacy = received(&Packet::legacy_status(status));

        assert_eq!(link.ptype(), PacketType::PROXY_RX);
        assert_eq!(legacy.ptype(), PacketType::PROXY_STATUS);
        assert_eq!(link.link_status(), Some(status));
        assert_eq!(legacy.link_status(), link.link_status());
    }
    assert_eq!(
        Packet::link(LinkStatus::Stopped).link_status(),
        Some(LinkStatus::Stopped)
    );
}

/// A device that numbers nothing lists no `settings.version`, so a client
/// gets its table and metadata, and its settings end empty and stay so.
#[test]
fn a_device_that_numbers_nothing_ends_with_no_settings() {
    let c = Config {
        profile: Profile::C,
        ..Config::quiet(1)
    };
    let (_device, proxy) = Proxy::serving(c, Listen::Process).unwrap();
    let view = open_through(&proxy, "auto")
        .unwrap()
        .device(DeviceRoute::root());
    let settings = view.settings_updates();
    let table = view.rpc_registry().expect("the proxy loads the table");
    assert!(table.find("settings.version").is_none());
    let metadata = view.metadata().expect("the proxy collects the metadata");
    assert!(!metadata.device().declares_protocol());
    wait_for(&settings, |settings| settings.iter().next().is_none());
    assert!(settings.recv_timeout(Duration::from_secs(1)).is_err());
}

/// A hub of the C profile forwards to a child it no longer hears and says nothing of what goes
/// unanswered, where the hub of `twinleaf-device` drops the port and times out what it held.
#[test]
fn a_c_hub_forwards_to_a_child_it_does_not_hear_and_never_times_out() {
    let heard = |profile| {
        let mut bench = bench(Config {
            profile,
            ..layout("/,/0")
        });
        (1..=41).for_each(|_| {
            assert_eq!(
                bench.call(route("/0"), "dev.name", &[]),
                Ok(b"tio-test".to_vec())
            )
        });
        bench.ask(route("/0"), "test.silence", &[1]);
        let session = bench.devices()[1].session();
        let from = bench.up.len();
        for id in 1..=41 {
            bench.handle(&Packet::rpc_request("dev.name", &[], id, route("/0")).unwrap());
            bench.now_ns += 1_000_000;
            bench.tick();
        }
        bench.run(10);
        bench.handle(&Packet::rpc_request("dev.reboot", &[], 42, route("/0")).unwrap());
        bench.run(1);
        let mut errors: Vec<_> = (bench.up[from..].iter())
            .filter_map(|packet| match packet.payload() {
                Payload::RpcError(error) => {
                    Some((RpcError::from(error.code), error.req_id.value()))
                }
                _ => None,
            })
            .collect();
        errors.sort_by_key(|&(_, id)| id);
        (errors, bench.devices()[1].session() != session)
    };
    assert_eq!(heard(Profile::C), (vec![(RpcError::NoBufs, 41)], true));
    let held = (1..=32)
        .map(|id| (RpcError::Timeout, id))
        .chain((33..=41).map(|id| (RpcError::NoBufs, id)));
    assert_eq!(heard(Profile::Current), (held.collect(), false));
}

/// Only a hub of the C profile answers the hub entries of C firmware, each of its type and access.
#[test]
fn only_a_c_hub_answers_the_hub_entries_of_c_firmware() {
    let saved = RpcMetaFlags::READABLE
        .union(RpcMetaFlags::WRITABLE)
        .union(RpcMetaFlags::PERSISTENT);
    let entries = [
        (
            "dev.hub.count",
            RpcMeta::fixed_uint(1, RpcMetaFlags::READABLE),
            vec![3],
        ),
        (
            "dev.hub.rate.max",
            RpcMeta::fixed_uint(4, saved),
            2_000_000u32.to_le_bytes().to_vec(),
        ),
        (
            "dev.hub.rate.default",
            RpcMeta::fixed_uint(4, saved.union(RpcMetaFlags::PRIVILEGED)),
            115_200u32.to_le_bytes().to_vec(),
        ),
    ];
    let answers = |profile, at| {
        let mut bench = bench(Config {
            profile,
            ..layout("/,/0,/2")
        });
        bench
            .call(route(at), "dev.priv", PASSWORD.as_bytes())
            .unwrap();
        let info = |bench: &mut Bench, name: &str| {
            bench
                .call(route(at), "rpc.info", name.as_bytes())
                .map(|meta| RpcMeta::from_bits(u16::from_le_bytes(meta.try_into().unwrap())))
        };
        (entries.iter())
            .map(|(name, _, _)| (info(&mut bench, name), bench.call(route(at), name, &[])))
            .collect::<Vec<_>>()
    };
    let listed: Vec<_> = (entries.iter())
        .map(|(_, meta, value)| (Ok(*meta), Ok(value.clone())))
        .collect();
    assert_eq!(answers(Profile::C, "/"), listed);
    for (profile, at) in [(Profile::C, "/0"), (Profile::Current, "/")] {
        assert!(
            answers(profile, at)
                .iter()
                .all(|answer| matches!(answer, (Err(_), Err(RpcError::NotFound)))),
            "{at}"
        );
    }
    let mut c = bench(Config {
        profile: Profile::C,
        ..layout("/,/0")
    });
    let rate = 921_600u32.to_le_bytes();
    assert_eq!(c.call(root(), "dev.hub.rate.max", &rate), Ok(rate.to_vec()));
    assert_eq!(c.call(root(), "dev.hub.rate.max", &[]), Ok(rate.to_vec()));
}
