//! The board a layout's devices run, driven in process on a bench's clock.

use crate::data::{Boundary, Change, PacketParser};
use crate::proto::capture::{CaptureMetadata, Selector, Status};
use crate::proto::data::DataType;
use crate::proto::rpc::RpcError;
use crate::proto::update::{
    PackageHeader, FLAG_DEVELOPMENT, FORMAT_VERSION, HEADER_SIZE, IMAGE_CHUNK_ENVELOPE,
    IMAGE_CHUNK_SIZE, PACKAGE_OFFSET_SIZE,
};
use crate::proto::DeviceRoute;
use crate::sim::{Bench, Config, UploadKind};
use crate::tio::packet::{Packet, Payload};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use twinleaf_device::declare::Subject;
use twinleaf_device::device::PRIVILEGED;
use twinleaf_device::rpc::{Access, Kind, RpcSpec};
use twinleaf_device::sim::simulated::*;
use twinleaf_device::sim::tree::missing_parent;

/// How far the board tests' clock moves each tick.
const TICK_NS: u64 = 100_000_000;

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

/// `config`'s layout on a bench.
pub(crate) fn bench(config: Config) -> Bench {
    Bench::new(&config, 0, Arc::new(())).expect("a layout")
}

/// Each stream's batches in `up`, as their first timestamp, their last, and their boundary.
fn batches(up: &[Packet]) -> BTreeMap<u8, Vec<(f64, f64, Option<Boundary>)>> {
    let mut parser = PacketParser::new(false);
    let mut batches: BTreeMap<u8, Vec<_>> = BTreeMap::new();
    for packet in up {
        parser.push_packet(packet).unwrap();
        while let Some(batch) = parser.pop_batch() {
            let times = batch.timestamps();
            let batched = (times[0], times[times.len() - 1], batch.boundary().cloned());
            batches
                .entry(batch.stream_key().stream_id.value())
                .or_default()
                .push(batched);
        }
    }
    batches
}

/// The first sample of each run of samples of `stream` in `up`, with how many it holds, each
/// sample of `width` bytes, by segment.
fn numbers(up: &[Packet], stream: u8, width: usize) -> BTreeMap<u8, Vec<u32>> {
    let mut numbers: BTreeMap<u8, Vec<u32>> = BTreeMap::new();
    for packet in up {
        if let Payload::Samples(samples) = packet.payload() {
            if samples.stream_id.value() == stream {
                let (first, count) = (samples.first.value(), (samples.data.len() / width) as u32);
                numbers
                    .entry(samples.segment_id.value())
                    .or_default()
                    .extend(first..first + count);
            }
        }
    }
    numbers
}

/// One capture as a host reads it, its values calibrated.
pub(crate) struct Read {
    name: String,
    units: String,
    x: (String, String),
    data_type: DataType,
    x_offset: f32,
    x_stride: f32,
    y_calibration: f32,
    raw: Vec<u8>,
    values: Vec<f64>,
}

/// What the board tests ask of the device at the root of a bench.
pub(crate) trait Drive {
    /// Runs the bench for `seconds` of its clock.
    fn run(&mut self, seconds: u64);
    /// Runs the bench for `ticks` of [`TICK_NS`] each.
    fn advance(&mut self, ticks: u64);
    /// Asks for `name` with no argument, whether it answers or not.
    fn tell(&mut self, name: &str);
    /// Calls capture `rpc` with `selector`.
    fn select(&mut self, rpc: &str, selector: Selector) -> Result<Vec<u8>, RpcError>;
    /// Triggers capture `rpc` now, and reads it once its delay has passed.
    fn capture(&mut self, rpc: &str) -> Read;
    /// Reads the capture `rpc` was triggered for, which is busy until one repetition has passed.
    fn read(&mut self, rpc: &str) -> Read;
    /// Reads the capture `rpc` has done.
    fn collect(&mut self, rpc: &str) -> Read;
}

impl Drive for Bench {
    fn run(&mut self, seconds: u64) {
        self.advance(seconds * 1_000_000_000 / TICK_NS);
    }

    fn advance(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.now_ns += TICK_NS;
            self.tick();
        }
    }

    fn tell(&mut self, name: &str) {
        self.handle(&Packet::rpc_request(name, &[], 1, root()).unwrap());
    }

    fn select(&mut self, rpc: &str, selector: Selector) -> Result<Vec<u8>, RpcError> {
        let arg = selector.arg().expect("the selector has an argument");
        self.call(root(), rpc, &arg)
    }

    fn capture(&mut self, rpc: &str) -> Read {
        self.select(rpc, Selector::Trigger).unwrap();
        self.read(rpc)
    }

    fn read(&mut self, rpc: &str) -> Read {
        assert_eq!(
            self.select(rpc, Selector::Status),
            Ok(vec![Status::Capturing.code()]),
            "{rpc} is capturing"
        );
        assert_eq!(self.select(rpc, Selector::Block(0)), Err(RpcError::Busy));
        assert_eq!(self.select(rpc, Selector::Trigger), Err(RpcError::Busy));
        self.now_ns += FID_DELAY_NS;
        self.collect(rpc)
    }

    fn collect(&mut self, rpc: &str) -> Read {
        assert_eq!(
            self.select(rpc, Selector::Status),
            Ok(vec![Status::Done.code()]),
            "{rpc} is done"
        );
        let reply = self.select(rpc, Selector::Metadata).unwrap();
        let meta = CaptureMetadata::parse(&reply).unwrap();
        let blocks = (meta.data_size as usize).div_ceil(usize::from(meta.block_size));
        let raw: Vec<u8> = (0..blocks)
            .flat_map(|block| self.select(rpc, Selector::Block(block as u16)).unwrap())
            .collect();
        assert_eq!(raw.len(), meta.data_size as usize);
        assert_eq!(
            self.select(rpc, Selector::Block(blocks as u16)),
            Err(RpcError::Invalid),
            "no block past the last"
        );
        let scale = f64::from(meta.y_calibration);
        let values: Vec<f64> = match meta.data_type {
            DataType::I16 => counts_of(&raw)
                .map(|counts| f64::from(counts) * scale)
                .collect(),
            DataType::F32 => (raw.as_chunks::<4>().0.iter())
                .map(|bytes| f64::from(f32::from_le_bytes(*bytes)) * scale)
                .collect(),
            other => panic!("{rpc} is of {other:?}"),
        };
        assert_eq!(values.len(), meta.length as usize);
        Read {
            name: meta.name.to_string(),
            units: meta.units.to_string(),
            x: (meta.x_name.to_string(), meta.x_units.to_string()),
            data_type: meta.data_type,
            x_offset: meta.x_offset,
            x_stride: meta.x_stride,
            y_calibration: meta.y_calibration,
            raw,
            values,
        }
    }
}

/// The counts a capture of a 16 bit ADC holds.
fn counts_of(raw: &[u8]) -> impl Iterator<Item = i16> + '_ {
    raw.as_chunks::<2>()
        .0
        .iter()
        .map(|bytes| i16::from_le_bytes(*bytes))
}

/// The root mean square of `values`.
fn rms(values: &[f64]) -> f64 {
    (values.iter().map(|value| value * value).sum::<f64>() / values.len() as f64).sqrt()
}

/// The precession frequency a noiseless phase capture read, from its
/// last sample.
fn frequency_of(phase: &Read) -> f64 {
    let last = phase.values.len() - 1;
    phase.values[last] / (std::f64::consts::TAU * last as f64 / FID_SAMPLE_RATE)
}

/// An FID capture is 1500 samples of a 16 bit ADC, 750 us at 2 MS/s
/// from the start of the shot, calibrated to volts. It is busy for one
/// repetition after its trigger, and its envelope falls as T2 says.
#[test]
fn an_fid_capture_is_one_shot_as_its_adc_reads_it_out() {
    let mut bench = bench(slow());
    assert_eq!(
        bench.select("fid.capture", Selector::Status),
        Ok(vec![Status::Idle.code()]),
        "idle"
    );
    let fid = bench.capture("fid.capture");

    assert_eq!((fid.name.as_str(), fid.units.as_str()), ("FID", "V"));
    assert_eq!(fid.x, ("Time".to_string(), "s".to_string()));
    assert_eq!(fid.data_type, DataType::I16);
    assert_eq!(fid.values.len(), 1500);
    assert_eq!((fid.x_offset, fid.x_stride), (0.0, 0.5e-6));
    assert_eq!(fid.y_calibration, (2.5 / 32768.0) as f32);
    // A sine of 1 V whose envelope falls to 1/e each 250 us: its first
    // tenth averages 0.61 V rms and its last 0.041 V, over 0.01 V of noise.
    let (early, late) = (rms(&fid.values[..150]), rms(&fid.values[1350..]));
    assert!((0.55..0.67).contains(&early), "{early}");
    assert!((0.03..0.055).contains(&late), "{late}");
}

/// With no noise each sample of an FID is its formula in counts, and a
/// phase capture taken at the same instant is that formula's phase. A
/// shot taken later precesses at another frequency, within a few parts
/// in a thousand of `fid.frequency`.
#[test]
fn a_shot_is_its_formula_and_the_next_precesses_at_another_frequency() {
    let mut bench = bench(Config {
        fid_noise: 0.0,
        ..slow()
    });
    let mut frequencies = Vec::new();
    for shot in 0..3 {
        bench.select("fid.capture", Selector::Trigger).unwrap();
        bench.select("phase.capture", Selector::Trigger).unwrap();
        let fid = bench.read("fid.capture");
        let phase = bench.collect("phase.capture");
        let frequency = frequency_of(&phase);
        for (index, counts) in counts_of(&fid.raw).enumerate() {
            let t = index as f64 / FID_SAMPLE_RATE;
            let volts = (-t / 250e-6).exp() * (std::f64::consts::TAU * frequency * t).sin();
            let expected = volts / FID_VOLTS_PER_COUNT;
            let counts = f64::from(counts);
            // The phase is an `f32`, so the frequency read from it is
            // off by parts in ten million, a few counts at the end.
            assert!(
                (counts - expected).abs() < 8.0,
                "shot {shot} sample {index}: {counts} for {expected}"
            );
        }
        assert!(
            (frequency / 175_000.0 - 1.0).abs() < 6e-3,
            "shot {shot} precesses at {frequency} Hz"
        );
        frequencies.push(frequency);
        bench.run(1);
    }
    assert!((frequencies[0] - 175_000.0).abs() < 0.1, "{frequencies:?}");
    assert!(
        (frequencies[1] - frequencies[0]).abs() > 1.0,
        "{frequencies:?}"
    );
    assert!(
        (frequencies[2] - frequencies[1]).abs() > 1.0,
        "{frequencies:?}"
    );
}

/// A phase capture is the shot's unwrapped phase in radians, on the
/// FID's own x, a line whose noise grows as the envelope falls.
#[test]
fn a_phase_capture_is_a_line_that_grows_noisier_as_the_shot_decays() {
    let mut bench = bench(slow());
    let phase = bench.capture("phase.capture");

    assert_eq!(phase.name, "Unwrapped phase");
    assert_eq!(phase.units, "rad");
    assert_eq!(phase.x, ("Time".to_string(), "s".to_string()));
    assert_eq!(phase.data_type, DataType::F32);
    assert_eq!(phase.values.len(), 1500);
    assert_eq!((phase.x_offset, phase.x_stride), (0.0, 0.5e-6));
    let residual = |range: std::ops::Range<usize>| {
        let off: Vec<f64> = range
            .map(|index| {
                let t = index as f64 / FID_SAMPLE_RATE;
                phase.values[index] - std::f64::consts::TAU * 175_000.0 * t
            })
            .collect();
        rms(&off)
    };
    // 0.01 V of noise on an envelope of 1 V at first and 0.05 V at last.
    let (early, late) = (residual(0..150), residual(1350..1500));
    assert!((0.008..0.016).contains(&early), "{early}");
    assert!((0.12..0.3).contains(&late), "{late}");
}

/// A shot larger than the converter's range reads as the range's ends.
#[test]
fn an_fid_past_the_converters_range_reads_as_its_ends() {
    let mut bench = bench(Config {
        fid_amplitude: 10.0,
        fid_noise: 0.0,
        ..slow()
    });
    let fid = bench.capture("fid.capture");
    let counts: Vec<i16> = counts_of(&fid.raw).collect();
    assert_eq!(counts.iter().max(), Some(&i16::MAX));
    assert_eq!(counts.iter().min(), Some(&i16::MIN));
}

/// The decay's entries set the next shot, and refuse what no decay has.
#[test]
fn the_fid_entries_set_the_next_shot() {
    let mut bench = bench(Config {
        fid_noise: 0.0,
        ..slow()
    });
    assert_eq!(
        bench.call(root(), "fid.t2", &0f64.to_le_bytes()),
        Err(RpcError::Range)
    );
    assert_eq!(
        bench.call(root(), "fid.amplitude", &(-1f64).to_le_bytes()),
        Err(RpcError::Range)
    );
    bench
        .call(root(), "fid.amplitude", &0.5f64.to_le_bytes())
        .unwrap();
    bench.call(root(), "fid.t2", &1f64.to_le_bytes()).unwrap();
    bench
        .call(root(), "fid.frequency", &1000f64.to_le_bytes())
        .unwrap();
    let fid = bench.capture("fid.capture");
    // Half a volt that barely decays, three quarters of a 1 kHz cycle.
    let peak = fid.values.iter().cloned().fold(f64::MIN, f64::max);
    assert!((peak - 0.5).abs() < 1e-3, "{peak}");
    assert!(
        (fid.values[1499] + 0.5).abs() < 2e-3,
        "{}",
        fid.values[1499]
    );
}

/// A capture of one RPC leaves the others as they were.
#[test]
fn each_capture_has_a_buffer_of_its_own() {
    let mut bench = bench(slow());
    bench.capture("fid.capture");
    let idle = Ok(vec![Status::Idle.code()]);
    assert_eq!(bench.select("phase.capture", Selector::Status), idle);
    assert_eq!(bench.select("test.capture", Selector::Status), idle);
    bench.select("test.capture", Selector::Trigger).unwrap();
    assert_eq!(
        bench.select("fid.capture", Selector::Status),
        Ok(vec![Status::Done.code()])
    );
    assert_eq!(
        bench
            .select("fid.capture", Selector::Block(0))
            .map(|block| block.len()),
        Ok(256)
    );
}

/// A restart, by one `dev.restart` or by `dev.stop` and then `dev.start`,
/// reaches a host that heard a pass of the carousel as a restart of every
/// stream with no loss, and the new acquisition's samples come after the last
/// of the one before.
#[test]
fn a_restart_reaches_a_host_with_no_loss_and_goes_on_in_time() {
    for asks in [&["dev.restart"][..], &["dev.stop", "dev.start"]] {
        let mut bench = bench(slow());
        bench.run(6);
        for name in asks {
            bench.tell(name);
            bench.run(1);
        }
        bench.run(2);
        let batches = batches(&bench.up);
        assert_eq!(batches.len(), 3, "{asks:?}");
        for (stream, batches) in &batches {
            let boundaries: Vec<_> = batches
                .iter()
                .enumerate()
                .filter_map(|(at, (_, _, boundary))| Some((at, boundary.clone()?)))
                .collect();
            let [(0, initial), (at, restart)] = &boundaries[..] else {
                panic!("{asks:?} stream {stream} reports {boundaries:?}");
            };
            assert_eq!(initial.change, Some(Change::Initial));
            assert!(
                matches!(restart.change, Some(Change::Restarted { .. })),
                "{asks:?} stream {stream} reports {restart:?}"
            );
            assert_eq!(restart.loss, None, "{asks:?} stream {stream}");
            assert!(
                batches[*at].0 > batches[at - 1].1,
                "{asks:?} stream {stream} goes back in time"
            );
        }
    }
}

/// Enabled, a device's ramp steps its level each second from the least to the most and back
/// and refuses a host's write of it, while a device beside it stays where its host left it. A
/// reboot leaves the level at its default, whatever the task signalled just before it.
#[test]
fn an_enabled_ramp_sweeps_the_level_of_its_own_device() {
    let (mut swept, mut still) = (bench(slow()), bench(slow()));
    let level = |bench: &mut Bench| bench.call(root(), "ramp.level", &[]).unwrap()[0];
    let turns = |bench: &mut Bench| bench.call(root(), "ramp.turns", &[]).unwrap()[0];
    swept.call(root(), "ramp.enable", &[1]).unwrap();
    let levels = (0..14).map(|_| {
        swept.run(1);
        still.run(1);
        level(&mut swept)
    });
    assert_eq!(
        levels.collect::<Vec<_>>(),
        [2, 3, 4, 5, 6, 7, 8, 7, 6, 5, 4, 3, 2, 3]
    );
    let five = 5u32.to_le_bytes();
    assert_eq!(
        swept.call(root(), "ramp.level", &five),
        Err(RpcError::ReadOnly)
    );
    assert_eq!(level(&mut still), 2);
    assert_eq!((turns(&mut swept), turns(&mut still)), (2, 0));
    swept.call(root(), "ramp.enable", &[0]).unwrap();
    assert_eq!(swept.call(root(), "ramp.level", &five), Ok(five.to_vec()));
    swept.run(2);
    assert_eq!(level(&mut swept), 5);
    swept.call(root(), "ramp.enable", &[1]).unwrap();
    swept.run(8);
    assert_eq!(turns(&mut swept), 1);
    swept.call(root(), "ramp.pace", &[2]).unwrap();
    swept.advance(1);
    swept.tell("dev.reboot");
    swept.run(3);
    assert_eq!((level(&mut swept), turns(&mut swept)), (2, 0));
}

/// The heater takes a host's drive only in manual, pegged at its most, and a lower most pegs it
/// again in the commit that lowers it. From manual the loop goes on from the drive held, with no
/// step, and warms the plant toward its setpoint.
#[test]
fn a_heater_driven_by_hand_is_pegged_and_its_loop_takes_over_without_a_step() {
    let mut bench = bench(slow());
    let number = |bench: &mut Bench, name| {
        f32::from_le_bytes(bench.call(root(), name, &[]).unwrap().try_into().unwrap())
    };
    let set = |bench: &mut Bench, name, value: f32| bench.call(root(), name, &value.to_le_bytes());
    bench.call(root(), "therm.control.enable", &[1]).unwrap();
    let refused = set(&mut bench, "therm.heater.power", 100.0);
    assert_eq!(refused, Err(RpcError::ReadOnly));
    bench.call(root(), "therm.control.manual", &[1]).unwrap();
    let pegged = set(&mut bench, "therm.heater.power", 5000.0);
    assert_eq!(pegged, Ok(1000f32.to_le_bytes().to_vec()));
    let from = bench.up.len();
    set(&mut bench, "therm.heater.power.max", 300.0).unwrap();
    let announced = (bench.up[from..].iter())
        .take_while(|packet| !matches!(packet.payload(), Payload::RpcReply(_)))
        .filter_map(|packet| {
            let Payload::Setting(setting) = packet.payload() else {
                return None;
            };
            Some((setting.name_str()?, setting.reply.to_vec()))
        })
        .collect::<Vec<_>>();
    assert!(announced.contains(&("therm.heater.power", 300f32.to_le_bytes().to_vec())));
    set(&mut bench, "therm.heater.power", 200.0).unwrap();
    bench.call(root(), "therm.control.manual", &[0]).unwrap();
    bench.advance(1);
    assert!((number(&mut bench, "therm.heater.power") - 200.0).abs() < 10.0);
    let short = |bench: &mut Bench| 40.0 - number(bench, "therm.temperature");
    let before = short(&mut bench);
    bench.run(60);
    assert!(short(&mut bench) < before / 2.0);
}

/// The status stream carries the thermostat's state, inactive while off, heating in auto and
/// locked once near its setpoint, and a fault bit for an unplugged sensor, which stops the heater
/// in every mode and reads as not a number. Decimated, a row holds the least state and every fault
/// of the samples it stands for.
#[test]
fn the_status_stream_follows_the_thermostat_and_its_sensor() {
    let mut bench = bench(slow());
    let number = |bench: &mut Bench, name| {
        f32::from_le_bytes(bench.call(root(), name, &[]).unwrap().try_into().unwrap())
    };
    let status = |bench: &mut Bench| {
        bench.up.clear();
        bench.run(1);
        let samples: Vec<_> = (bench.up.iter())
            .filter_map(|packet| match packet.payload() {
                Payload::Samples(samples) if samples.stream_id.value() == 2 => Some(
                    samples
                        .data
                        .chunks(8)
                        .map(|row| [row[6], row[7]])
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            })
            .flatten()
            .collect();
        (samples.len(), *samples.last().expect("a status sample"))
    };
    bench.run(6);
    assert_eq!(status(&mut bench), (10, [0, 0]));
    bench.call(root(), "therm.control.enable", &[1]).unwrap();
    assert_eq!(status(&mut bench), (10, [1, 0]));
    let temperature = number(&mut bench, "therm.temperature");
    (bench.call(root(), "therm.control.setpoint", &temperature.to_le_bytes())).unwrap();
    assert_eq!(status(&mut bench), (10, [2, 0]));
    (bench.call(root(), "status.data.decimation", &10u32.to_le_bytes())).unwrap();
    bench.run(2);
    bench.call(root(), "therm.sensor.unplugged", &[1]).unwrap();
    bench.advance(2);
    bench.call(root(), "therm.sensor.unplugged", &[0]).unwrap();
    assert_eq!(status(&mut bench), (1, [0, 1]));
    bench.call(root(), "therm.sensor.unplugged", &[1]).unwrap();
    bench.call(root(), "therm.control.manual", &[1]).unwrap();
    let refused = bench.call(root(), "therm.heater.power", &100f32.to_le_bytes());
    assert_eq!(
        (
            status(&mut bench),
            refused,
            number(&mut bench, "therm.heater.power"),
            number(&mut bench, "therm.temperature").is_nan()
        ),
        ((1, [0, 1]), Err(RpcError::ReadOnly), 0.0, true)
    );
}

/// Each number a host may write to the board is refused unless it is finite, with the heater
/// driven by hand so that its write has no other reason to be refused.
#[test]
fn the_board_refuses_every_number_that_is_not_finite() {
    let mut bench = bench(slow());
    bench.call(root(), "therm.control.manual", &[1]).unwrap();
    let table = bench.devices()[0].sim.device().table();
    let accepted: Vec<_> = (table.iter())
        .filter(|spec| spec.access.contains(Access::WRITE))
        .flat_map(|spec| [f64::NAN, f64::INFINITY, f64::NEG_INFINITY].map(|value| (spec, value)))
        .filter_map(|(spec, value)| match spec.kind {
            Kind::Float(4) => Some((spec.name, (value as f32).to_le_bytes().to_vec())),
            Kind::Float(8) => Some((spec.name, value.to_le_bytes().to_vec())),
            Kind::Float(_) | Kind::Any | Kind::Void | Kind::Uint(_) | Kind::Int(_) => None,
            Kind::String | Kind::Bool | Kind::Bytes(_) => None,
        })
        .map(|(name, value)| (name, bench.call(root(), name, &value)))
        .filter(|(_, answer)| !matches!(answer, Err(RpcError::Invalid | RpcError::Range)))
        .collect();
    assert_eq!(accepted, []);
}

/// A first pulse too long for its shot is kept and held, the last plan still read, and the
/// conflict names the clauses that collide until a write that fits clears it.
#[test]
fn a_pulse_too_long_for_its_shot_is_held_on_the_clauses_that_collide() {
    let mut bench = bench(slow());
    let conflict =
        |bench: &mut Bench| String::from_utf8(bench.call(root(), "shot.conflict", &[]).unwrap());
    let rest = |bench: &mut Bench| bench.call(root(), "shot.rest", &[]).unwrap();
    assert_eq!(rest(&mut bench), 38i32.to_le_bytes());
    let long = 90i32.to_le_bytes();
    assert_eq!(bench.call(root(), "shot.first", &long), Ok(long.to_vec()));
    assert_eq!(conflict(&mut bench).unwrap(), PRIVILEGED);
    assert_eq!(rest(&mut bench), 38i32.to_le_bytes());
    bench.call(root(), "dev.priv", PASSWORD.as_bytes()).unwrap();
    assert_eq!(
        conflict(&mut bench).unwrap(),
        "first.for + second.within_shot + second.for + second.from exceed the shot"
    );
    bench
        .call(root(), "shot.first", &50i32.to_le_bytes())
        .unwrap();
    assert_eq!(conflict(&mut bench).unwrap(), "");
    assert_eq!(rest(&mut bench), 28i32.to_le_bytes());
}

/// A layout of a device at each of `routes`.
pub(crate) fn layout(routes: &str) -> Config {
    Config {
        layout: routes.split(',').map(route).collect(),
        ..Config::default()
    }
}

/// The routes `up` came from, of the packets `which` picks.
fn routes(up: &[Packet], which: impl Fn(&Packet) -> bool) -> BTreeSet<DeviceRoute> {
    up.iter()
        .filter(|packet| which(packet))
        .map(Packet::route)
        .collect()
}

/// Whether anything in `up` answers the request `id`.
fn answered(up: &[Packet], id: u16) -> bool {
    up.iter().any(|packet| match packet.payload() {
        Payload::RpcReply(reply) => reply.req_id.value() == id,
        Payload::RpcError(error) => error.req_id.value() == id,
        _ => false,
    })
}

/// Each device of a layout tells its host it is there as it boots, at its own route, and nothing
/// speaks for a route the layout leaves out.
#[test]
fn a_layout_boots_a_device_at_each_route() {
    let bench = bench(layout("/1,/1/0,/3"));
    assert_eq!(
        routes(&bench.up, |_| true),
        ["/1", "/1/0", "/3"].map(route).into()
    );
}

/// Every device of a layout keeps sending heartbeats, each at its route.
#[test]
fn every_device_of_a_layout_beats_at_its_route() {
    let mut bench = bench(layout("/,/0,/0/2"));
    bench.up.clear();
    bench.advance(5);
    let beating = routes(&bench.up, |packet| {
        matches!(packet.payload(), Payload::Heartbeat(_))
    });
    assert_eq!(beating, ["/", "/0", "/0/2"].map(route).into());
}

/// An RPC is answered by the device at its route, through the hubs above it, and an RPC to a
/// route with no device goes unanswered.
#[test]
fn an_rpc_is_answered_only_by_the_device_at_its_route() {
    let mut bench = bench(layout("/1,/1/0"));
    assert_eq!(
        bench.call(route("/1/0"), "dev.name", &[]),
        Ok(b"tio-test".to_vec())
    );
    assert_eq!(
        bench.call(route("/1/0"), "dev.serial", &[]),
        Ok(b"SIM0002".to_vec())
    );
    for unanswered in [root(), route("/1/1")] {
        let from = bench.up.len();
        bench.handle(&Packet::rpc_request("dev.name", &[], 8, unanswered).unwrap());
        bench.advance(1);
        assert!(!answered(&bench.up[from..], 8), "{unanswered}");
    }
}

/// A setting takes a value its rule allows, and refuses one it does not.
#[test]
fn a_setting_refuses_a_value_out_of_range() {
    let mut bench = bench(Config::default());
    assert_eq!(
        bench.call(root(), "test.amplitude", &2.5f64.to_le_bytes()),
        Ok(2.5f64.to_le_bytes().to_vec())
    );
    assert_eq!(
        bench.call(root(), "test.amplitude", &(-1f64).to_le_bytes()),
        Err(RpcError::Range)
    );
    assert_eq!(bench.devices()[0].board().amplitude(), 2.5);
}

/// `test.drop` with no argument, which the `d` key of `tio simulate` asks, leaves one gap in each
/// stream's sample numbers.
#[test]
fn a_dropped_sample_leaves_a_gap() {
    let mut bench = bench(Config {
        no_drop: true,
        ..Config::default()
    });
    while bench.devices()[0].started_ns().is_none() {
        bench.now_ns += 1_000_000;
        bench.tick();
    }
    let started = bench.devices()[0].started_ns().unwrap();
    bench.up.clear();
    bench.now_ns = started + 10_000_000;
    bench.tick();
    bench.call(root(), "test.drop", &[]).unwrap();
    bench.now_ns = started + 20_000_000;
    bench.tick();
    let sampled: Vec<u32> = numbers(&bench.up, 1, 16).into_values().flatten().collect();
    assert_eq!(
        sampled,
        (0..20).filter(|&number| number != 10).collect::<Vec<_>>()
    );
}

/// `dev.stop` stops the samples, and `dev.start` begins them again.
#[test]
fn a_stopped_device_sends_no_samples() {
    let mut bench = bench(Config::default());
    let samples = |up: &[Packet]| {
        up.iter()
            .filter(|packet| matches!(packet.payload(), Payload::Samples(_)))
            .count()
    };
    bench.now_ns = 3_000_000_000;
    bench.tick();
    bench.call(root(), "dev.stop", &[]).unwrap();
    bench.up.clear();
    bench.now_ns = 3_050_000_000;
    bench.tick();
    assert_eq!(samples(&bench.up), 0);
    bench.call(root(), "dev.start", &[]).unwrap();
    bench.up.clear();
    bench.now_ns = 5_100_000_000;
    bench.tick();
    assert!(samples(&bench.up) > 0);
}

/// `test.drop rollover` drops the first sample of the next segment, so the outgoing segment ends
/// whole and the new one begins at sample 1. Any other argument is invalid.
#[test]
fn a_drop_at_rollover_takes_the_first_sample_of_the_next_segment() {
    let mut bench = bench(Config {
        no_drop: true,
        segment_seconds: 1,
        ..Config::default()
    });
    assert_eq!(
        bench.call(root(), "test.drop", b"later"),
        Err(RpcError::Invalid)
    );
    // The device acquires from its second edge, 2.01 s in. A tick at 3.2 s ends one segment and
    // starts the next.
    bench.up.clear();
    bench.now_ns = 2_100_000_000;
    bench.tick();
    bench.call(root(), "test.drop", b"rollover").unwrap();
    bench.now_ns = 3_200_000_000;
    bench.tick();
    // The main clock's sine stream and the aux stream, each sample 16 bytes, at 1000 and 25
    // samples a segment.
    for (stream, per_segment) in [(1, 1000), (3, 25)] {
        let numbers = numbers(&bench.up, stream, 16);
        let (outgoing, next) = (&numbers[&0], &numbers[&1]);
        assert_eq!(
            *outgoing,
            (0..per_segment).collect::<Vec<_>>(),
            "stream {stream}"
        );
        assert_eq!(next.first(), Some(&1), "stream {stream}: {next:?}");
        assert!(next.windows(2).all(|pair| pair[1] == pair[0] + 1));
    }
}

/// A device reports the build its configuration names, a development build by default.
#[test]
fn a_device_reports_the_build_it_was_given() {
    let desc = |config: Config| {
        String::from_utf8(bench(config).call(root(), "dev.desc", &[]).unwrap()).unwrap()
    };
    assert_eq!(
        desc(Config::default()),
        "Twinleaf tio-test R1 ((null)) [2026-06-08/000001-DEV]"
    );
    let built = Config {
        build: "2026-01-10/aaaaaa".to_string(),
        ..Config::default()
    };
    assert_eq!(
        desc(built),
        "Twinleaf tio-test R1 ((null)) [2026-01-10/aaaaaa]"
    );
}

/// An upload counts the image bytes of each chunk, and an upgrade reboots into a new build.
#[test]
fn an_upgrade_reboots_into_a_new_build() {
    let mut bench = bench(Config::default());
    let session = bench.devices()[0].session();
    bench
        .call(root(), "dev.firmware.upload", &[0; IMAGE_CHUNK_SIZE])
        .unwrap();
    let image_bytes = (IMAGE_CHUNK_SIZE - IMAGE_CHUNK_ENVELOPE) as u32;
    assert_eq!(
        bench.call(root(), "dev.firmware.upload", &[]),
        Ok(image_bytes.to_le_bytes().to_vec())
    );
    bench.call(root(), "dev.firmware.upgrade", &[]).unwrap();
    assert_ne!(bench.devices()[0].session(), session);
    let desc = bench.call(root(), "dev.desc", &[]).unwrap();
    assert!(String::from_utf8(desc)
        .unwrap()
        .ends_with("[2026-06-08/000002]"));
    assert_eq!(
        bench.call(root(), "dev.firmware.abort", &[]),
        Err(RpcError::NotFound),
        "a device that takes images does not answer dev.firmware.abort"
    );
}

/// The header of a signed package for the simulator, around an image of `len` bytes.
fn package_header(len: u32) -> Vec<u8> {
    let mut header = [0; HEADER_SIZE];
    PackageHeader {
        magic: PACKAGE.magic.as_bytes(),
        format: FORMAT_VERSION,
        header_size: HEADER_SIZE as u16,
        board_id: PACKAGE.board_id.as_bytes(),
        hw_rev: PACKAGE.hw_rev.value(),
        flags: FLAG_DEVELOPMENT,
        image_len: len,
        signature: &[0; 64],
    }
    .write(&mut header);
    header.to_vec()
}

/// A device that takes signed packages takes one as a device built on `twinleaf-device` does,
/// and refuses a chunk out of place.
#[test]
fn a_signed_upload_takes_a_package_and_reboots_into_it() {
    let mut bench = bench(Config {
        upload: UploadKind::Signed,
        ..Config::default()
    });
    let session = bench.devices()[0].session();
    let upload = |bench: &mut Bench, args: &[u8]| bench.call(root(), "dev.firmware.upload", args);
    let chunk = |offset: u32, len: usize| {
        let mut chunk = offset.to_le_bytes().to_vec();
        chunk.resize(PACKAGE_OFFSET_SIZE + len, 0xa5);
        chunk
    };
    assert_eq!(
        upload(&mut bench, &[0; HEADER_SIZE]),
        Err(RpcError::Invalid),
        "an image chunk is no package header"
    );
    upload(&mut bench, &package_header(300)).unwrap();
    upload(&mut bench, &chunk(0, 256)).unwrap();
    assert_eq!(
        upload(&mut bench, &chunk(0, 44)),
        Err(RpcError::Range),
        "a chunk already written"
    );
    upload(&mut bench, &chunk(256, 44)).unwrap();
    assert_eq!(upload(&mut bench, &[]), Ok(300u32.to_le_bytes().to_vec()));
    bench.call(root(), "dev.firmware.upgrade", &[]).unwrap();
    assert_ne!(bench.devices()[0].session(), session);
    assert_eq!(upload(&mut bench, &[]), Ok(0u32.to_le_bytes().to_vec()));
}

/// The devices of a layout tell themselves apart by serial and session.
#[test]
fn the_devices_of_a_layout_have_their_own_serials_and_sessions() {
    let bench = bench(layout("/,/0,/1"));
    let devices = bench.devices();
    assert_eq!(
        devices
            .iter()
            .map(|device| device.serial())
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    assert_eq!(
        devices
            .iter()
            .map(|device| device.session())
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    assert_eq!(devices[0].serial(), DEVICE_SERIAL);
}

/// A layout that gives a route twice is refused, and so is one that routes through a port of a
/// device with nothing on it, which a hub reaches nothing through.
#[test]
fn a_route_given_twice_or_through_an_empty_port_is_refused() {
    for refused in ["/0,/1,/0", "/,/2/0"] {
        assert!(
            Bench::new(&layout(refused), 0, Arc::new(())).is_err(),
            "{refused}"
        );
    }
}

/// A route whose parent the layout leaves out names that parent, the nearest one missing, and is
/// reached through it.
#[test]
fn a_layout_names_the_parents_it_leaves_out() {
    let routes: BTreeSet<DeviceRoute> = ["/0/0", "/0/1"].map(route).into();
    assert_eq!(missing_parent(&routes, &route("/0/0")), Some(route("/0")));
    assert_eq!(
        missing_parent(&[route("/0")].into(), &route("/0")),
        Some(root())
    );
    let mut bench = bench(layout("/0/0,/0/1"));
    assert_eq!(
        bench.call(route("/0/1"), "dev.name", &[]),
        Ok(b"tio-test".to_vec())
    );
}

/// The board's sentences are those of what a locked session is listed, under each table's hash.
#[test]
fn a_boards_sentences_leave_developer_settings_out() {
    let said = sentences(&Config::default()).unwrap();
    let power = "The power it takes. A write moves the current.";
    assert!(said.settings.contains(&("load.power", power)));
    assert!(said.settings.iter().all(|(name, _)| *name != "shot.gap"));
    assert!(said
        .groups
        .contains(&("load", "A load driven at a current.")));
    assert_ne!(said.tables[0], said.tables[1]);
    let table = [
        RpcSpec::action("a.go"),
        RpcSpec::action("b.go").privileged(),
    ];
    let told = |sentence| {
        public_sentences([0; 2], &table, |visit| {
            visit(Subject::Group("b"), "Hidden.");
            visit(Subject::Entry("a.go"), sentence);
        })
    };
    assert!(told("Goes.").is_ok_and(|said| said.groups.is_empty()));
    assert_eq!(told("Goes before b.go.").err(), Some("a.go"));
}
