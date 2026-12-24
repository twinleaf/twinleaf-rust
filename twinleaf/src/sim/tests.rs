//! The board a layout's devices run, driven in process on a bench's clock.

use crate::data::{Change, PacketParser};
use crate::proto::capture::{CaptureMetadata, Selector, Status};
use crate::proto::contract::{self, Observed, Sender};
use crate::proto::rpc::RpcError;
use crate::proto::update::{
    PackageHeader, FLAG_DEVELOPMENT, FORMAT_VERSION, HEADER_SIZE, IMAGE_CHUNK_ENVELOPE,
    IMAGE_CHUNK_SIZE,
};
use crate::proto::{DeviceRoute, SampleNumber};
use crate::sim::{Bench, Config, UploadKind};
use crate::tio::packet::{Packet, Payload};
use proptest::prelude::*;
use proptest::sample::{select, Index};
use std::collections::{BTreeMap, BTreeSet};
use std::f64::consts::TAU;
use std::sync::Arc;
use twinleaf_device::rpc::{Access, Kind};
use twinleaf_device::sim::simulated::*;
use twinleaf_device::sim::tree::missing_parent;

pub(crate) fn root() -> DeviceRoute {
    DeviceRoute::root()
}

pub(crate) fn route(text: &str) -> DeviceRoute {
    text.parse().unwrap()
}

/// A device that samples at 10 Hz with no drops.
fn slow() -> Config {
    Config {
        samplerate: 10,
        no_drop: true,
        ..Config::default()
    }
}

/// A layout of a device at each of `routes`.
pub(crate) fn layout(routes: &str) -> Config {
    Config {
        layout: routes.split(',').map(route).collect(),
        ..Config::default()
    }
}

/// `config`'s layout on a bench.
pub(crate) fn bench(config: Config) -> Bench {
    Bench::new(&config, 0, Arc::new(())).expect("a layout")
}

pub(crate) trait Drive {
    /// Runs the bench for so many tenths of a second of its clock.
    fn advance(&mut self, tenths: u64);
    /// Runs the bench for `seconds` of its clock.
    fn run(&mut self, seconds: u64) {
        self.advance(10 * seconds);
    }
}

impl Drive for Bench {
    fn advance(&mut self, tenths: u64) {
        for _ in 0..tenths {
            self.now_ns += 100_000_000;
            self.tick();
        }
    }
}

/// The routes `up` came from, of the packets `which` picks.
fn routes(up: &[Packet], which: impl Fn(&Packet) -> bool) -> BTreeSet<DeviceRoute> {
    let picked = up.iter().filter(|packet| which(packet));
    picked.map(Packet::route).collect()
}

/// What breaks the contract in `up`.
fn broken(up: &[Packet]) -> Vec<contract::Violation> {
    let sent = up.iter().map(|packet| Observed {
        arrival_ns: 0,
        route: packet.route(),
        sender: Sender::Device,
        packet: packet.framing(),
    });
    contract::check(&sent.collect::<Vec<_>>())
}

/// What a step of the test below may ask of a device.
const ASKS: [(&str, &str); 6] = [
    ("dev.stop", ""),
    ("dev.start", ""),
    ("dev.restart", ""),
    ("dev.reboot", ""),
    ("test.drop", ""),
    ("test.drop", "rollover"),
];

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Whatever its devices are asked, a layout speaks for its own routes alone. Each device beats
    /// and answers at its route, samples while it acquires and keeps the contract. A host loses
    /// the samples `test.drop` took and no other, and time goes on but across a reboot.
    #[test]
    fn a_layout_is_a_device_at_each_of_its_routes(
        placed in select(vec!["/", "/,/0,/0/2", "/1,/1/0,/3", "/0/0,/0/1"]),
        steps in prop::collection::vec((any::<Index>(), select(&ASKS[..])), 1..7),
    ) {
        // Each segment holds ten samples of each stream.
        let layout = layout(placed).layout;
        let config = Config { segment_seconds: 1, aux_rate: 10, layout, ..slow() };
        let placed: BTreeSet<DeviceRoute> = config.layout.iter().copied().collect();
        let mut sampling = placed.clone();
        // The samples dropped at each route, apart for those after a whole segment.
        let mut dropped = BTreeMap::new();
        let mut bench = bench(config.clone());
        prop_assert_eq!(routes(&bench.up, |_| true), placed.clone());
        // A step takes 7.3 s, so none of six asks for a drop just as a segment ends.
        bench.advance(63);

        for (which, (name, arg)) in steps {
            let asked = *which.get(&config.layout);
            let from = bench.up.len();
            for at in [asked, route("/0/7")] {
                bench.handle(&Packet::rpc_request(name, arg.as_bytes(), 1, at).unwrap());
            }
            match name {
                "dev.stop" => drop(sampling.remove(&asked)),
                "test.drop" if sampling.contains(&asked) => {
                    *dropped.entry((asked, !arg.is_empty())).or_insert(0) += 1;
                }
                "test.drop" => {}
                _ => drop(sampling.insert(asked)),
            }
            bench.advance(63);
            prop_assert_eq!(broken(&bench.up[from..]), []);
            let from = bench.up.len();
            bench.run(1);
            let sent = &bench.up[from..];
            let beat = routes(sent, |packet| matches!(packet.payload(), Payload::Heartbeat(_)));
            let sampled = routes(sent, |packet| matches!(packet.payload(), Payload::Samples(_)));
            prop_assert_eq!((beat, &sampled), (placed.clone(), &sampling));
        }

        // A hub refuses what it asked a port with nothing on it.
        let refused = |packet: &Packet| matches!(packet.payload(), Payload::RpcError(_));
        prop_assert_eq!(routes(&bench.up, |packet| !refused(packet)), placed.clone());
        let devices = bench.devices();
        let serials: BTreeSet<_> = devices.iter().map(|device| device.serial()).collect();
        let sessions: BTreeSet<_> = devices.iter().map(|device| device.session()).collect();
        prop_assert_eq!([serials.len(), sessions.len()], [placed.len(); 2]);
        prop_assert_eq!(devices[0].serial(), DEVICE_SERIAL);

        let mut parser = PacketParser::new(false);
        for packet in &bench.up {
            parser.push_packet(packet).unwrap();
        }
        let (mut lost, mut ended) = (BTreeMap::new(), BTreeMap::new());
        for batch in parser.finish() {
            let (stream, times) = (batch.stream_key(), batch.timestamps());
            let boundary = batch.boundary();
            let change = boundary.and_then(|boundary| boundary.change.as_ref());
            let rebooted = matches!(change, Some(Change::SessionChanged { .. }));
            let before = ended.insert(stream, times[times.len() - 1]);
            prop_assert!(rebooted || before.is_none_or(|before| before < times[0]));
            if let Some(loss) = boundary.and_then(|boundary| boundary.loss.as_ref()) {
                let whole = loss.expected.map(SampleNumber::value) == Some(10);
                let at = (stream.route, whole);
                *lost.entry((at, stream.stream_id.value())).or_insert(0) += loss.samples;
            }
        }
        let each = |(at, count)| [1, 2, 3].map(|stream| ((at, stream), count));
        let dropped = dropped.into_iter().flat_map(each);
        prop_assert_eq!(lost, dropped.collect::<BTreeMap<_, _>>());
    }
}

/// Triggers both captures of a shot at one instant and reads them once their delay has passed, the
/// counts of its FID and the radians of its phase.
fn shot(bench: &mut Bench) -> (Vec<i16>, Vec<f32>) {
    let rpcs = ["fid.capture", "phase.capture"];
    let select = |bench: &mut Bench, rpc, selector: Selector| {
        let answer = bench.call(root(), rpc, &selector.arg().unwrap());
        answer.unwrap()
    };
    let states = |bench: &mut Bench| rpcs.map(|rpc| select(bench, rpc, Selector::Status)[0]);
    let [_, before] = states(bench);
    select(bench, rpcs[0], Selector::Trigger);
    let one = [Status::Capturing.code(), before];
    assert_eq!(states(bench), one, "each has a buffer of its own");
    select(bench, rpcs[1], Selector::Trigger);
    bench.now_ns += FID_DELAY_NS - 1;
    assert_eq!(states(bench), [Status::Capturing.code(); 2]);
    bench.now_ns += 1;
    assert_eq!(states(bench), [Status::Done.code(); 2]);
    let [fid, phase] = rpcs.map(|rpc| {
        let metadata = select(bench, rpc, Selector::Metadata);
        let metadata = CaptureMetadata::parse(&metadata).unwrap();
        assert_eq!((metadata.x_offset, metadata.x_stride), (0.0, 0.5e-6));
        let blocks = metadata.data_size.div_ceil(metadata.block_size.into()) as u16;
        let blocks = (0..blocks).flat_map(|block| select(bench, rpc, Selector::Block(block)));
        blocks.collect::<Vec<u8>>()
    });
    let (fid, phase) = (fid.as_chunks().0, phase.as_chunks().0);
    (
        fid.iter().map(|count| i16::from_le_bytes(*count)).collect(),
        phase
            .iter()
            .map(|angle| f32::from_le_bytes(*angle))
            .collect(),
    )
}

/// An FID is the decay its entries set as a converter of 16 bits across 2.5 V reads it, and the
/// phase captured with it is the decay's, a line. A later shot precesses at another frequency
/// within a few parts in a thousand. Noise adds to both, and to the phase the more the decay has
/// gone.
#[test]
fn a_shot_is_its_decay_as_its_converter_reads_it() {
    let at = |index: usize| index as f64 / 2e6;
    let count = |volts: f64| volts * 32768.0 / 2.5;
    let mut quiet = bench(Config {
        fid_noise: 0.0,
        ..slow()
    });
    let mut offsets = Vec::new();
    for (volts, t2, hertz) in [
        (1.0, 250e-6, 175_000.0),
        (10.0, 250e-6, 175_000.0),
        (0.5, 1.0, 1000.0),
    ] {
        for (name, value) in [("amplitude", volts), ("t2", t2), ("frequency", hertz)] {
            let set = quiet.call(root(), &format!("fid.{name}"), &f64::to_le_bytes(value));
            set.unwrap();
        }
        let (counts, angles) = shot(&mut quiet);
        assert_eq!((counts.len(), angles.len()), (1500, 1500));
        let precession = f64::from(angles[1499]) / (TAU * at(1499));
        for (index, (counts, angle)) in counts.into_iter().zip(angles).enumerate() {
            let phase = TAU * precession * at(index);
            let decayed = volts * (-at(index) / t2).exp() * phase.sin();
            let read = count(decayed).clamp(-32768.0, 32767.0);
            assert!(
                (f64::from(counts) - read).abs() < 8.0,
                "{counts} at {index} not {read}"
            );
            assert!(
                (f64::from(angle) - phase).abs() < 1e-3,
                "{angle} at {index} not {phase}"
            );
        }
        offsets.push(precession / hertz - 1.0);
        quiet.run(1);
    }
    assert!(offsets[0].abs() < 1e-6, "{offsets:?}");
    for pair in offsets.windows(2) {
        assert!(
            (1e-5..1e-2).contains(&(pair[1] - pair[0]).abs()),
            "{offsets:?}"
        );
    }

    let (counts, angles) = shot(&mut bench(slow()));
    let rms = |which: std::ops::Range<usize>, off: &dyn Fn(usize) -> f64| {
        let samples = which.len() as f64;
        (which.map(|index| off(index).powi(2)).sum::<f64>() / samples).sqrt()
    };
    let phase = |index: usize| TAU * 175_000.0 * at(index);
    let volts = |index: usize| (-at(index) / 250e-6).exp() * phase(index).sin();
    let fid = rms(0..1500, &|index| {
        f64::from(counts[index]) / count(1.0) - volts(index)
    });
    assert!((0.009..0.011).contains(&fid), "{fid}");
    let angle = |index: usize| f64::from(angles[index]) - phase(index);
    let (early, late) = (rms(0..150, &angle), rms(1350..1500, &angle));
    assert!(
        (0.008..0.016).contains(&early) && (0.12..0.3).contains(&late),
        "{early} {late}"
    );
}

/// Enabled, a ramp steps its level each second from its least to its most and back, counts its
/// turns and refuses a host's write, while the device beside it stands. A reboot leaves it at rest
/// at its default.
#[test]
fn an_enabled_ramp_sweeps_the_level_of_its_own_device() {
    let mut bench = bench(Config {
        layout: layout("/,/0").layout,
        ..slow()
    });
    let ramp = |bench: &mut Bench, at: &str| {
        ["ramp.level", "ramp.turns"].map(|name| bench.call(route(at), name, &[]).unwrap()[0])
    };
    let set = |bench: &mut Bench, name, value: &[u8]| bench.call(root(), name, value);
    let five = 5u32.to_le_bytes();
    set(&mut bench, "ramp.enable", &[1]).unwrap();
    let swept = [2, 3, 4, 5, 6, 7, 8, 7, 6, 5, 4, 3, 2, 3].map(|level| {
        bench.run(1);
        (ramp(&mut bench, "/")[0], level)
    });
    assert!(swept.iter().all(|(level, due)| level == due), "{swept:?}");
    assert_eq!(
        [ramp(&mut bench, "/")[1], ramp(&mut bench, "/0")[1]],
        [2, 0]
    );
    assert_eq!(ramp(&mut bench, "/0")[0], 2);
    assert_eq!(
        set(&mut bench, "ramp.level", &five),
        Err(RpcError::ReadOnly)
    );
    set(&mut bench, "ramp.enable", &[0]).unwrap();
    set(&mut bench, "ramp.level", &five).unwrap();
    bench.run(2);
    assert_eq!(ramp(&mut bench, "/"), [5, 0]);
    set(&mut bench, "ramp.enable", &[1]).unwrap();
    bench.run(8);
    assert_eq!(ramp(&mut bench, "/")[1], 1);
    set(&mut bench, "ramp.pace", &[2]).unwrap();
    bench.advance(1);
    bench.handle(&Packet::rpc_request("dev.reboot", &[], 1, root()).unwrap());
    bench.run(3);
    assert_eq!(ramp(&mut bench, "/"), [2, 0]);
}

/// The thermostat's loop refuses a host's drive, warms the plant toward its setpoint and says it is
/// heating, then locked. By hand the heater takes a drive up to its most, and the loop goes on from
/// it with no step. An unplugged sensor stops the heater in every mode, reads as not a number and
/// is a fault. A decimated status row holds the least state and every fault of its samples.
#[test]
fn a_thermostat_drives_its_heater_and_says_how_it_stands() {
    let mut bench = bench(slow());
    let set = |bench: &mut Bench, name: &str, value: f32| {
        bench.call(root(), &format!("therm.{name}"), &value.to_le_bytes())
    };
    let flag = |bench: &mut Bench, name: &str, on: bool| {
        let set = bench.call(root(), &format!("therm.{name}"), &[on.into()]);
        set.unwrap();
    };
    let read = |bench: &mut Bench, name: &str| {
        let value = bench.call(root(), &format!("therm.{name}"), &[]).unwrap();
        f32::from_le_bytes(value.try_into().unwrap())
    };
    // The rows of a second, and the state and the faults of its last.
    let status = |bench: &mut Bench| {
        bench.up.clear();
        bench.run(1);
        let rows = bench.up.iter().filter_map(|packet| match packet.payload() {
            Payload::Samples(rows) if rows.stream_id.value() == 2 => Some(rows.data.to_vec()),
            _ => None,
        });
        let rows = rows.collect::<Vec<_>>().concat();
        (rows.len() / 8, [rows[rows.len() - 2], rows[rows.len() - 1]])
    };
    bench.run(6);
    assert_eq!(status(&mut bench), (10, [0, 0]));

    flag(&mut bench, "control.enable", true);
    assert_eq!(status(&mut bench), (10, [1, 0]));
    assert_eq!(
        set(&mut bench, "heater.power", 100.0),
        Err(RpcError::ReadOnly)
    );
    flag(&mut bench, "control.manual", true);
    set(&mut bench, "heater.power", 5000.0).unwrap();
    assert_eq!(read(&mut bench, "heater.power"), 1000.0);
    set(&mut bench, "heater.power.max", 300.0).unwrap();
    assert_eq!(read(&mut bench, "heater.power"), 300.0);
    set(&mut bench, "heater.power", 200.0).unwrap();
    flag(&mut bench, "control.manual", false);
    bench.advance(1);
    assert!((read(&mut bench, "heater.power") - 200.0).abs() < 10.0);
    let short = 40.0 - read(&mut bench, "temperature");
    bench.run(60);
    let temperature = read(&mut bench, "temperature");
    assert!(40.0 - temperature < short / 2.0);
    set(&mut bench, "control.setpoint", temperature).unwrap();
    assert_eq!(status(&mut bench), (10, [2, 0]));

    let ten = 10u32.to_le_bytes();
    bench.call(root(), "status.data.decimation", &ten).unwrap();
    bench.run(2);
    flag(&mut bench, "sensor.unplugged", true);
    bench.advance(2);
    flag(&mut bench, "sensor.unplugged", false);
    assert_eq!(status(&mut bench), (1, [0, 1]));
    flag(&mut bench, "sensor.unplugged", true);
    flag(&mut bench, "control.manual", true);
    assert_eq!(
        set(&mut bench, "heater.power", 100.0),
        Err(RpcError::ReadOnly)
    );
    assert_eq!(status(&mut bench), (1, [0, 1]));
    assert_eq!(read(&mut bench, "heater.power"), 0.0);
    assert!(read(&mut bench, "temperature").is_nan());
}

/// The board refuses a number that is not finite wherever a host may write one, with the heater
/// driven by hand so that its write has no other reason to be refused. A wave and a decay also
/// refuse a number below zero, and a decay a time of zero.
#[test]
fn the_board_refuses_every_number_it_cannot_use() {
    let mut bench = bench(slow());
    bench.call(root(), "therm.control.manual", &[1]).unwrap();
    let table = bench.devices()[0].sim.device().table();
    let mut writes = vec![
        ("fid.t2", 0f64.to_le_bytes().to_vec()),
        ("test.drop", b"later".to_vec()),
    ];
    for spec in table
        .iter()
        .filter(|spec| spec.access.contains(Access::WRITE))
    {
        let not_finite = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        match spec.kind {
            Kind::Float(4) => {
                writes.extend(not_finite.map(|v| (spec.name, (v as f32).to_le_bytes().to_vec())));
            }
            Kind::Float(8) => {
                writes.extend(not_finite.map(|v| (spec.name, v.to_le_bytes().to_vec())));
                writes.push((spec.name, (-1f64).to_le_bytes().to_vec()));
            }
            _ => {}
        }
    }
    writes.retain(|(name, value)| {
        let refused = bench.call(root(), name, value);
        !matches!(refused, Err(RpcError::Invalid | RpcError::Range))
    });
    assert_eq!(writes, []);
}

#[test]
fn a_device_reports_a_development_build_unless_given_one() {
    let desc = bench(Config::default()).call(root(), "dev.desc", &[]);
    let desc = String::from_utf8(desc.unwrap()).unwrap();
    assert_eq!(
        desc,
        "Twinleaf tio-test R1 ((null)) [2026-06-08/000001-DEV]"
    );
}

/// An upload counts the bytes of the image it takes, in chunks that carry an envelope or behind the
/// header of a signed package, and none once an upgrade has rebooted into it.
#[test]
fn an_upload_counts_the_bytes_of_its_image() {
    let mut header = [0; HEADER_SIZE];
    PackageHeader {
        magic: PACKAGE.magic.as_bytes(),
        format: FORMAT_VERSION,
        header_size: HEADER_SIZE as u16,
        board_id: PACKAGE.board_id.as_bytes(),
        hw_rev: PACKAGE.hw_rev.value(),
        flags: FLAG_DEVELOPMENT,
        image_len: 256,
        signature: &[0; 64],
    }
    .write(&mut header);
    let image = [0; IMAGE_CHUNK_SIZE];
    for (upload, chunks, took) in [
        (
            UploadKind::Image,
            [&[][..], &image],
            IMAGE_CHUNK_SIZE - IMAGE_CHUNK_ENVELOPE,
        ),
        (UploadKind::Signed, [&header, &image[..4 + 256]], 256),
    ] {
        let mut bench = bench(Config { upload, ..slow() });
        let mut call = |name, arg: &[u8]| bench.call(root(), name, arg).unwrap();
        for chunk in chunks {
            call("dev.firmware.upload", chunk);
        }
        assert_eq!(
            call("dev.firmware.upload", &[]),
            (took as u32).to_le_bytes()
        );
        call("dev.firmware.upgrade", &[]);
        assert_eq!(call("dev.firmware.upload", &[]), [0; 4]);
    }
}

/// A layout that gives a route twice is refused, and so is one that routes through a port of a
/// device with nothing on it. A route whose parent the layout leaves out names the nearest one.
#[test]
fn a_layout_reaches_no_route_through_an_empty_port() {
    for refused in ["/0,/1,/0", "/,/2/0"] {
        let refused = Bench::new(&layout(refused), 0, Arc::new(()));
        assert!(refused.is_err());
    }
    let missing =
        |routes: &str, of| missing_parent(&layout(routes).layout.into_iter().collect(), &route(of));
    assert_eq!(missing("/0/0,/0/1", "/0/0"), Some(route("/0")));
    assert_eq!(missing("/0", "/0"), Some(root()));
}
