#[cfg(test)]
mod tests {
    use crate::SimulateCli;
    use twinleaf_device::sim::simulated::*;
    use twinleaf_device::sim::tree::Queue;
    use clap::Parser;
    use std::collections::BTreeMap;
    use twinleaf::data::{Boundary, Change, PacketParser};
    use twinleaf::proto::capture::{CaptureMetadata, Selector, Status};
    use twinleaf::proto::data::DataType;
    use twinleaf::proto::rpc::RpcError;
    use twinleaf::proto::DeviceRoute;
    use twinleaf::proto::description::{Description, End, Kind, Range, Relation, Target};
    use twinleaf::tio::packet::{Packet, Payload};
    use twinleaf_device::device::PRIVILEGED;

    const TICK_NS: u64 = 100_000_000;

    /// One simulated device, driven in process on a clock of the test's own,
    /// and a parser that reads what it sends.
    struct Driven {
        sim: SimDevice,
        now_ns: u64,
        parser: PacketParser,
        /// Each stream's batches, as their first timestamp, their last, and
        /// their boundary.
        batches: BTreeMap<u8, Vec<(f64, f64, Option<Boundary>)>>,
    }

    /// One capture as a host reads it, its values calibrated.
    struct Read {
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

    impl Driven {
        fn new() -> Driven {
            Driven::with(&[])
        }

        /// The device `args` start, besides a sample rate of 10 Hz and no drops.
        fn with(args: &[&str]) -> Driven {
            let fixed = ["tio-simulate", "--samplerate", "10", "--no-drop"];
            let cli = SimulateCli::parse_from(fixed.iter().chain(args));
            let mut driven = Driven {
                sim: SimDevice::new(&cli.config(1), DeviceRoute::root(), 0, 0),
                now_ns: 0,
                parser: PacketParser::new(false),
                batches: BTreeMap::new(),
            };
            let mut out = Queue::default();
            driven.sim.connected(0, &mut out);
            driven.parse(out);
            driven
        }

        fn parse(&mut self, out: Queue) {
            for raw in out.0 {
                let (packet, _) = Packet::from_slice_prefix(&raw).unwrap();
                self.parser.push_packet(&packet).unwrap();
                while let Some(batch) = self.parser.pop_batch() {
                    let times = batch.timestamps();
                    self.batches
                        .entry(batch.stream_key().stream_id.value())
                        .or_default()
                        .push((times[0], times[times.len() - 1], batch.boundary().cloned()));
                }
            }
        }

        /// Runs the device for `seconds` of its clock.
        fn run(&mut self, seconds: u64) {
            self.tick(seconds * 1_000_000_000 / TICK_NS);
        }

        /// Runs the device for `ticks` of [`TICK_NS`] each.
        fn tick(&mut self, ticks: u64) {
            for _ in 0..ticks {
                self.now_ns += TICK_NS;
                let mut out = Queue::default();
                self.sim.tick(self.now_ns, &mut out);
                self.parse(out);
            }
        }

        /// Asks for `name` with no argument.
        fn ask(&mut self, name: &str) {
            let request = Packet::rpc_request(name, &[], 1, DeviceRoute::root()).unwrap();
            let mut out = Queue::default();
            self.sim.handle(request.as_bytes(), self.now_ns, &mut out);
            self.parse(out);
        }

        /// Calls `name` with `args` and returns its reply or its error.
        fn call(&mut self, name: &str, args: &[u8]) -> Result<Vec<u8>, RpcError> {
            let request = Packet::rpc_request(name, args, 7, DeviceRoute::root()).unwrap();
            let mut out = Queue::default();
            self.sim.handle(request.as_bytes(), self.now_ns, &mut out);
            let answered = out.0.iter().find_map(|raw| {
                let (packet, _) = Packet::from_slice_prefix(raw).unwrap();
                match packet.payload() {
                    Payload::RpcReply(reply) => Some(Ok(reply.value.to_vec())),
                    Payload::RpcError(error) => Some(Err(RpcError::from(error.code))),
                    _ => None,
                }
            });
            self.parse(out);
            answered.expect("an RPC is answered")
        }

        /// Calls capture `rpc` with `selector`.
        fn select(&mut self, rpc: &str, selector: Selector) -> Result<Vec<u8>, RpcError> {
            let arg = selector.arg().expect("the selector has an argument");
            self.call(rpc, &arg)
        }

        /// Triggers capture `rpc` now, and reads it once its delay has
        /// passed on the device's clock.
        fn capture(&mut self, rpc: &str) -> Read {
            self.select(rpc, Selector::Trigger).unwrap();
            self.read(rpc)
        }

        /// Reads the capture `rpc` was triggered for, which is busy until
        /// one repetition has passed.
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

        /// Reads the capture `rpc` has done.
        fn collect(&mut self, rpc: &str) -> Read {
            assert_eq!(
                self.select(rpc, Selector::Status),
                Ok(vec![Status::Done.code()]),
                "{rpc} is done"
            );
            let reply = self.select(rpc, Selector::Metadata).unwrap();
            let meta = CaptureMetadata::parse(&reply).unwrap();
            let mut raw = Vec::new();
            let blocks = (meta.data_size as usize).div_ceil(usize::from(meta.block_size));
            for block in 0..blocks {
                raw.extend(self.select(rpc, Selector::Block(block as u16)).unwrap());
            }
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
                DataType::F32 => raw
                    .as_chunks::<4>()
                    .0
                    .iter()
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
        let mut driven = Driven::new();
        assert_eq!(
            driven.select("fid.capture", Selector::Status),
            Ok(vec![Status::Idle.code()]),
            "idle"
        );
        let fid = driven.capture("fid.capture");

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
        let mut driven = Driven::with(&["--fid-noise", "0"]);
        let mut frequencies = Vec::new();
        for shot in 0..3 {
            driven.select("fid.capture", Selector::Trigger).unwrap();
            driven.select("phase.capture", Selector::Trigger).unwrap();
            let fid = driven.read("fid.capture");
            let phase = driven.collect("phase.capture");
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
            driven.run(1);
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
        let mut driven = Driven::new();
        let phase = driven.capture("phase.capture");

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
        let mut driven = Driven::with(&["--fid-amplitude", "10", "--fid-noise", "0"]);
        let fid = driven.capture("fid.capture");
        let counts: Vec<i16> = counts_of(&fid.raw).collect();
        assert_eq!(counts.iter().max(), Some(&i16::MAX));
        assert_eq!(counts.iter().min(), Some(&i16::MIN));
    }

    /// The decay's entries set the next shot, and refuse what no decay has.
    #[test]
    fn the_fid_entries_set_the_next_shot() {
        let mut driven = Driven::with(&["--fid-noise", "0"]);
        assert_eq!(
            driven.call("fid.t2", &0f64.to_le_bytes()),
            Err(RpcError::Range)
        );
        assert_eq!(
            driven.call("fid.amplitude", &(-1f64).to_le_bytes()),
            Err(RpcError::Range)
        );
        driven.call("fid.amplitude", &0.5f64.to_le_bytes()).unwrap();
        driven.call("fid.t2", &1f64.to_le_bytes()).unwrap();
        driven
            .call("fid.frequency", &1000f64.to_le_bytes())
            .unwrap();
        let fid = driven.capture("fid.capture");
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
        let mut driven = Driven::new();
        driven.capture("fid.capture");
        let idle = Ok(vec![Status::Idle.code()]);
        assert_eq!(driven.select("phase.capture", Selector::Status), idle);
        assert_eq!(driven.select("test.capture", Selector::Status), idle);
        driven.select("test.capture", Selector::Trigger).unwrap();
        assert_eq!(
            driven.select("fid.capture", Selector::Status),
            Ok(vec![Status::Done.code()])
        );
        assert_eq!(
            driven
                .select("fid.capture", Selector::Block(0))
                .map(|block| block.len()),
            Ok(256)
        );
    }

    /// A restart, by one `dev.restart` or by `dev.stop` and then `dev.start`,
    /// reaches a host as a restart of every stream with no loss, and the new
    /// acquisition's samples come after the last of the one before.
    #[test]
    fn a_restart_reaches_a_host_with_no_loss_and_goes_on_in_time() {
        for asks in [&["dev.restart"][..], &["dev.stop", "dev.start"]] {
            let mut driven = Driven::new();
            driven.run(3);
            for name in asks {
                driven.ask(name);
                driven.run(1);
            }
            driven.run(2);
            assert_eq!(driven.batches.len(), 3, "{asks:?}");
            for (stream, batches) in &driven.batches {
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

    /// What `driven`'s session reads of `rpc.description`, block by block, and each name it is
    /// listed, in id order.
    fn described(driven: &mut Driven) -> (Vec<u8>, Vec<String>) {
        let blocks = std::iter::successors(Some(Vec::new()), |read: &Vec<u8>| {
            let offset = (read.len() as u32).to_le_bytes();
            let block = driven.call("rpc.description", &offset).unwrap();
            (!block.is_empty()).then(|| [&read[..], &block[..]].concat())
        });
        let bytes = blocks.last().unwrap();
        let count = driven.call("rpc.list", &[]).unwrap().try_into().unwrap();
        let listed = (0..u16::from_le_bytes(count))
            .map(|at| driven.call("rpc.list", &at.to_le_bytes()).unwrap())
            .map(|name| String::from_utf8(name).unwrap())
            .collect();
        (bytes, listed)
    }

    /// Every edge `read` holds, each end by the name `listed` or the outputs give it.
    fn edges(read: &Description<'_>, listed: &[String]) -> Vec<(String, String)> {
        let outputs: Vec<&str> = read.outputs().collect();
        let name = |end| match end {
            End::Entry(id) => listed[usize::from(id)].clone(),
            End::Output(at) => outputs[usize::from(at)].to_owned(),
            End::Hidden => "hidden".to_owned(),
        };
        read.edges()
            .map(|edge| (name(edge.from), name(edge.to)))
            .collect()
    }

    /// The description a host reads by offset decodes and names each fact the board declares, its
    /// groups, roles, units, ranges, relations, confirms, choices, an output and edges. A locked
    /// session is listed no privileged entry, and reads an edge from one as hidden.
    #[test]
    fn the_description_names_every_fact_the_board_declares() {
        let mut driven = Driven::new();
        let (locked_bytes, locked) = described(&mut driven);
        driven.call("dev.priv", PASSWORD.as_bytes()).unwrap();
        let (bytes, listed) = described(&mut driven);
        let read = Description::parse(&bytes).unwrap();
        let id = |name: &str| listed.iter().position(|listed| listed == name).unwrap();
        let entry = |name: &str| read.entries().nth(id(name)).unwrap();
        let target = |name: &str| Target::Entry(id(name) as u16);
        let pair = |from: &str, to: &str| (from.to_owned(), to.to_owned());

        let groups: Vec<_> = read.groups().collect();
        assert_eq!(
            groups.iter().map(|group| group.name).collect::<Vec<_>>(),
            ["load", "ramp", "shot"]
        );
        assert_eq!(groups[2].reason, Some(target("shot.conflict")));
        let current = entry("load.current");
        assert_eq!(
            (current.kind, current.unit, current.group, current.range),
            (
                Kind::Request,
                "mA",
                Some(0),
                Some(Range::Float {
                    size: 4,
                    min: 0.0,
                    max: 100.0,
                    step: None
                })
            )
        );
        let power = entry("load.power");
        assert_eq!(
            (power.kind, power.unit, power.relation),
            (Kind::View, "mW", Relation::ViewOf(target("load.current")))
        );
        let confirms = |name| {
            let marks = entry(name).marks;
            (marks.confirm_true, marks.confirm_false, marks.choice)
        };
        assert_eq!(confirms("ramp.enable"), (true, false, false));
        let level = entry("ramp.level");
        assert_eq!(
            (level.unit, level.relation, level.range),
            (
                "V",
                Relation::OwnedBy(target("ramp.enable")),
                Some(Range::Uint {
                    size: 4,
                    min: 0,
                    max: 10,
                    step: None
                })
            )
        );
        assert_eq!(
            (entry("ramp.most").relation, entry("ramp.least").relation),
            (
                Relation::UpperLimitOf(target("ramp.level")),
                Relation::LowerLimitOf(target("ramp.level"))
            )
        );
        assert_eq!(confirms("ramp.pace"), (false, false, true));
        assert!(entry("ramp.pace")
            .names
            .iter()
            .eq(["still", "slow", "fast"]));
        assert_eq!(
            (entry("shot.conflict").kind, entry("shot.rate").unit),
            (Kind::Reason, "Hz")
        );
        assert_eq!(
            (entry("ramp.turns").kind, entry("timer.rate").kind),
            (Kind::Report, Kind::Report)
        );
        assert!(read.outputs().eq(["ramp.sweep"]));
        let unlocked = edges(&read, &listed);
        [
            pair("load.resistance", "load.power"),
            pair("ramp.pace", "ramp.sweep"),
            pair("shot.gap", "shot.second.start"),
        ]
        .iter()
        .for_each(|edge| assert!(unlocked.contains(edge), "{edge:?} of {unlocked:?}"));

        let hidden: Vec<&String> = listed
            .iter()
            .filter(|name| !locked.contains(name))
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
        let read = Description::parse(&locked_bytes).unwrap();
        assert!(edges(&read, &locked).contains(&pair("hidden", "shot.second.start")));
    }

    /// Through a proxy, a client's table states each fact the board declares, with a privileged
    /// entry hidden while locked and named in the table that follows an unlock.
    #[test]
    fn a_client_reads_every_fact_the_board_declares_locked_and_unlocked() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use std::time::Duration;
        use twinleaf::device::rpc::{RpcEnd, RpcKind, RpcRange, RpcRelation, RpcTarget};
        use twinleaf::proxy::{HostOptions, Layout, Mount, Proxy};
        use twinleaf::{Connection, DeviceRoute};

        let stop = Arc::new(AtomicBool::new(false));
        let mounts = vec![Mount {
            url: super::super::serve(&[], stop.clone()),
            source: DeviceRoute::root(),
            prefix: DeviceRoute::root(),
        }];
        let proxy = Proxy::host(HostOptions {
            port: 0,
            name: "a test".to_string(),
            default: Some(Layout { mounts }),
            ..HostOptions::default()
        })
        .unwrap();
        let connection = Connection::open(&proxy.endpoint()).unwrap();
        let device = connection.device(DeviceRoute::root());
        let tables = device.rpc_registry_updates();
        let mut next = || {
            let table = tables.recv_timeout(Duration::from_secs(30));
            table.expect("a table in time").expect("a table that loads")
        };
        let locked = next();
        device.raw_rpc("dev.priv", PASSWORD.as_bytes()).unwrap();
        let unlocked = std::iter::repeat_with(&mut next)
            .find(|table| table.hash != locked.hash)
            .unwrap();
        stop.store(true, Ordering::Relaxed);
        proxy.shutdown();

        let entry = |name: &str| RpcTarget::Entry(name.to_string());
        let end = |name: &str| RpcEnd::Entry(name.to_string());
        for table in [&locked, &unlocked] {
            let find = |name: &str| table.find(name).unwrap();
            let groups = table.groups();
            assert_eq!(
                groups.iter().map(|group| &group.name).collect::<Vec<_>>(),
                ["load", "ramp", "shot"]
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
                    step: None
                })
            );
            let power = find("load.power");
            assert_eq!(
                (power.kind, power.unit.as_str(), &power.relation),
                (
                    RpcKind::View,
                    "mW",
                    &RpcRelation::ViewOf(entry("load.current"))
                )
            );
            assert!(find("ramp.enable").marks.confirm_true);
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
            let pace = find("ramp.pace");
            assert!(pace.marks.choice);
            assert_eq!(pace.names, ["still", "slow", "fast"]);
            assert_eq!(
                (find("shot.conflict").kind, find("shot.rate").unit.as_str()),
                (RpcKind::Reason, "Hz")
            );
            let rate = find("timer.rate");
            assert_eq!(
                (find("ramp.turns").kind, rate.kind, rate.unit.as_str()),
                (RpcKind::Report, RpcKind::Report, "Hz")
            );
            assert_eq!(table.outputs(), ["ramp.sweep"]);
            assert!(table.columns().is_empty());
            let sweep = RpcEnd::Output("ramp.sweep".to_string());
            assert!(table.edges().contains(&(end("ramp.pace"), sweep)));
        }
        let hidden = ["shot.gap", "sim.devices"];
        assert!(hidden.iter().all(|name| locked.find(name).is_none()));
        assert!(hidden.iter().all(|name| unlocked.find(name).is_some()));
        let start = end("shot.second.start");
        assert!(locked.edges().contains(&(RpcEnd::Hidden, start.clone())));
        assert!(unlocked.edges().contains(&(end("shot.gap"), start)));
    }

    /// Enabled, a device's ramp steps its level each second from the least to the most and back
    /// and refuses a host's write of it, while a device beside it stays where its host left it. A
    /// reboot leaves the level at its default, whatever the task signalled just before it.
    #[test]
    fn an_enabled_ramp_sweeps_the_level_of_its_own_device() {
        let (mut swept, mut still) = (Driven::new(), Driven::new());
        let level = |driven: &mut Driven| driven.call("ramp.level", &[]).unwrap()[0];
        let turns = |driven: &mut Driven| driven.call("ramp.turns", &[]).unwrap()[0];
        swept.call("ramp.enable", &[1]).unwrap();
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
        assert_eq!(swept.call("ramp.level", &five), Err(RpcError::ReadOnly));
        assert_eq!(level(&mut still), 2);
        assert_eq!((turns(&mut swept), turns(&mut still)), (2, 0));
        swept.call("ramp.enable", &[0]).unwrap();
        assert_eq!(swept.call("ramp.level", &five), Ok(five.to_vec()));
        swept.run(2);
        assert_eq!(level(&mut swept), 5);
        swept.call("ramp.enable", &[1]).unwrap();
        swept.run(8);
        assert_eq!(turns(&mut swept), 1);
        swept.call("ramp.pace", &[2]).unwrap();
        swept.tick(1);
        let mut out = Queue::default();
        swept.sim.reboot(swept.now_ns, &mut out);
        swept.parse(out);
        swept.run(3);
        assert_eq!((level(&mut swept), turns(&mut swept)), (2, 0));
    }

    /// A first pulse too long for its shot is kept and held, the last plan still read, and the
    /// conflict names the clauses that collide until a write that fits clears it.
    #[test]
    fn a_pulse_too_long_for_its_shot_is_held_on_the_clauses_that_collide() {
        let mut driven = Driven::new();
        let conflict =
            |driven: &mut Driven| String::from_utf8(driven.call("shot.conflict", &[]).unwrap());
        let rest = |driven: &mut Driven| driven.call("shot.rest", &[]).unwrap();
        assert_eq!(rest(&mut driven), 38i32.to_le_bytes());
        let long = 90i32.to_le_bytes();
        assert_eq!(driven.call("shot.first", &long), Ok(long.to_vec()));
        assert_eq!(conflict(&mut driven).unwrap(), PRIVILEGED);
        assert_eq!(rest(&mut driven), 38i32.to_le_bytes());
        driven.call("dev.priv", PASSWORD.as_bytes()).unwrap();
        assert_eq!(
            conflict(&mut driven).unwrap(),
            "first.for + second.within_shot + second.for + second.from exceed the shot"
        );
        driven.call("shot.first", &50i32.to_le_bytes()).unwrap();
        assert_eq!(conflict(&mut driven).unwrap(), "");
        assert_eq!(rest(&mut driven), 28i32.to_le_bytes());
    }
}
