//! The description a client reads of a device, through a proxy in this process.

use super::*;
use crate::session::rpc::{
    cache, RpcEnd, RpcInfo, RpcKind, RpcRange, RpcRelation, RpcTarget, Sentences,
};
use crate::sim::SimDevice;
use twinleaf_device::sim::simulated::PASSWORD;

/// Through a proxy, a client's table states each fact the board declares, its groups, roles,
/// units, ranges, relations, confirms, choices, an output and edges. A locked client is listed
/// no privileged entry and reads an edge from one as hidden, named in the table an unlock brings.
/// With the board's sentences file in its folder, a public entry has its sentence in each table,
/// and a privileged one from an unlock until the next lock.
#[test]
fn a_client_reads_every_fact_the_board_declares_locked_and_unlocked() {
    let folder = cache::Scratch::new();
    let board = SimDevice::new(&Default::default(), DeviceRoute::root(), 0, 0);
    folder.put_sentences(&Sentences::write_for(board.sim.device()).unwrap());
    let (_served, proxy) = proxied();
    let connection = Connection::open(&proxy.endpoint()).unwrap();
    let device = connection.device(DeviceRoute::root());
    let tables = device.rpc_registry_updates();
    let mut next = || {
        let table = tables.recv_timeout(WAIT);
        table.expect("a table in time").expect("a table that loads")
    };
    let locked = next();
    device.raw_rpc("dev.priv", PASSWORD.as_bytes()).unwrap();
    let unlocked = std::iter::repeat_with(&mut next)
        .find(|table| table.hash != locked.hash)
        .unwrap();
    device.raw_rpc("dev.priv.lock", &[]).unwrap();
    let relocked = std::iter::repeat_with(&mut next)
        .find(|table| table.hash == locked.hash)
        .unwrap();
    drop(connection);
    drop(proxy);

    let about = |name| {
        [&locked, &unlocked, &relocked].map(|table| {
            let about = table.find(name).map(|desc| RpcInfo::new(table, desc).about);
            assert_eq!(about.flatten().as_deref(), table.sentences().of_entry(name));
            table.sentences().of_entry(name).unwrap_or_default()
        })
    };
    assert_eq!(about("load.current"), ["The current through it."; 3]);
    let gap = "The clocks between the pulses, for developers.";
    assert_eq!(about("shot.gap"), ["", gap, ""]);

    let entry = |name: &str| RpcTarget::Entry(name.to_string());
    let end = |name: &str| RpcEnd::Entry(name.to_string());
    for table in [&locked, &unlocked] {
        let find = |name: &str| table.find(name).unwrap();
        let groups = table.groups();
        assert_eq!(
            groups.iter().map(|group| &group.name).collect::<Vec<_>>(),
            ["load", "ramp", "shot", "therm"]
        );
        assert_eq!(groups[2].reason, Some(entry("shot.conflict")));
        assert_eq!(
            groups[0].entries,
            ["load.current", "load.resistance", "load.power"]
        );
        let current = find("load.current");
        assert_eq!(
            (current.kind, current.unit.as_str(), current.group),
            (RpcKind::Request, "mA", Some(0))
        );
        assert_eq!(
            current.range,
            Some(RpcRange::Float {
                size: 4,
                min: 0.0,
                max: 100.0,
                step: Some(0.5)
            })
        );
        let limits = find("ramp.limits");
        assert!(!limits.marks.choice);
        assert_eq!(limits.names, ["at the least", "at the most"]);
        let power = find("load.power");
        assert_eq!(
            (power.kind, power.unit.as_str(), &power.relation),
            (
                RpcKind::View,
                "mW",
                &RpcRelation::ViewOf(entry("load.current"))
            )
        );
        let confirms = |name| {
            let marks = find(name).marks;
            (marks.confirm_true, marks.confirm_false, marks.choice)
        };
        assert_eq!(confirms("ramp.enable"), (true, false, false));
        let level = find("ramp.level");
        assert_eq!(
            (level.unit.as_str(), &level.relation, level.range),
            (
                "V",
                &RpcRelation::OwnedBy(entry("ramp.enable")),
                Some(RpcRange::Uint {
                    size: 4,
                    min: 0,
                    max: 10,
                    step: None
                })
            )
        );
        assert_eq!(
            (&find("ramp.most").relation, &find("ramp.least").relation),
            (
                &RpcRelation::UpperLimitOf(entry("ramp.level")),
                &RpcRelation::LowerLimitOf(entry("ramp.level"))
            )
        );
        assert_eq!(confirms("ramp.pace"), (false, false, true));
        assert_eq!(find("ramp.pace").names, ["still", "slow", "fast"]);
        assert_eq!(
            (find("shot.conflict").kind, find("shot.rate").unit.as_str()),
            (RpcKind::Reason, "Hz")
        );
        let rate = find("timer.rate");
        assert_eq!(
            (find("ramp.turns").kind, rate.kind, rate.unit.as_str()),
            (RpcKind::Report, RpcKind::Report, "Hz")
        );
        assert_eq!(table.outputs(), ["ramp.sweep", "therm.control"]);
        let columns: Vec<_> = (table.columns().iter())
            .map(|column| {
                (
                    column.stream,
                    column.column,
                    column.choice,
                    column.names.join(" "),
                )
            })
            .collect();
        assert_eq!(
            columns,
            [
                (2, 3, true, "inactive heating locked".to_owned()),
                (2, 4, false, "sensor".to_owned())
            ]
        );
        let sweep = RpcEnd::Output("ramp.sweep".to_string());
        assert!(table.edges().contains(&(end("ramp.pace"), sweep)));
    }
    let hidden: Vec<&str> = unlocked
        .iter()
        .map(|desc| desc.full_name.as_str())
        .filter(|name| locked.find(name).is_none())
        .collect();
    assert_eq!(
        hidden,
        [
            "dev.priv.lock",
            "dev.priv.password",
            "shot.gap",
            "sim.devices"
        ]
    );
    let start = end("shot.second.start");
    assert!(locked.edges().contains(&(RpcEnd::Hidden, start.clone())));
    assert!(unlocked.edges().contains(&(end("shot.gap"), start)));
    assert!(unlocked
        .edges()
        .contains(&(end("load.resistance"), end("load.power"))));
}
