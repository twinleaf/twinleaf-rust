//! One simulated device. The `twinleaf-device` machine answers its packets
//! and streams its samples, and the board around it supplies the rest. That
//! is the waveforms, the capture buffers, the stored configuration and the
//! firmware slot, all in memory.
//!
//! It serves three captures. `test.capture` is the sine as it streams.
//! `fid.capture` is one shot of a free induction decay magnetometer as its
//! ADC reads it out, and `phase.capture` is the unwrapped phase of such a
//! shot. The precession frequency both read wanders slowly about
//! `fid.frequency`, so each shot differs from the last, and two shots taken
//! at the same instant precess alike.

use std::boxed::Box;
use std::format;
use std::num::NonZeroU32;
use std::string::{String, ToString};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::vec;
use std::vec::Vec;

use twinleaf_proto::capture::{CaptureMetadata, Selector, Status, METADATA_VERSION};
use twinleaf_proto::data::{DataType, FIRST_STREAM_ID};
use twinleaf_proto::log::LogLevel;
use twinleaf_proto::packet::{Packet, PacketType, PacketView, Payload};
use twinleaf_proto::rpc::{self as wire, Method, RpcError, RpcMetaFlags};
use twinleaf_proto::update::IMAGE_CHUNK_ENVELOPE;
use twinleaf_proto::{
    BoardId, DeviceRoute, FirmwareMagic, HwRev, RpcRequestId, SessionId, StreamId,
};

use super::board::{Board, Decay, Ramping, DEVICES};
use super::{Call, Link, Profile, Sim, Slot};
use crate::data::{filter, ColumnDef, DataStream, Params, StreamDef};
use crate::declare::{Counted, Subject};
use crate::device::{Identity, Restart, SyncRequest};
use crate::rpc::{Access, Capture, Kind, Named, Reply, RpcSpec, STANDARD};
use crate::storage::update::{Package, Upload};
use crate::Sink;

/// The description before the build, which `--build` gives in brackets.
const DEVICE_DESC: &str = "Twinleaf tio-test R1 ((null))";
/// The description a firmware upgrade leaves, so a re-read shows a new build.
const UPGRADED_DESC: &str = "Twinleaf tio-test R1 ((null)) [2026-06-08/000002]";
/// The serial of the first device of a layout.
pub const DEVICE_SERIAL: &str = "SIM0001";
const DEVICE_FIRMWARE: &str = "twinleaf-rust-test";
/// What `dev.priv` takes.
pub const PASSWORD: &str = "tio-test";

/// Segments each stream keeps, the most a ring holds.
const SEGMENTS: usize = 7;
/// The aux stream's rate in `tio simulate`.
pub const AUX_SAMPLE_RATE: u32 = 25;
/// Cycles a second of the aux waves.
pub const AUX_WAVE_FREQUENCY: f64 = 0.25;
/// The signal level the status stream carries.
pub const SIGNAL_LEVEL: u8 = 234;
const SAMPLE_DROP_INTERVAL_SECONDS: f64 = 60.0;
const SAMPLE_DROP_JITTER_SECONDS: f64 = 30.0;
const LOG_MESSAGE_MIN_INTERVAL_NS: u64 = 1_500_000_000;
const LOG_MESSAGE_JITTER_NS: u64 = 4_000_000_000;
/// How long after its trigger `test.capture` is ready.
pub const CAPTURE_DELAY_NS: u64 = 500_000_000;
const CAPTURE_BLOCK_SIZE: u16 = 256;
/// The fewest samples `test.capture` takes.
pub const CAPTURE_SAMPLES_MIN: usize = 800;
/// The most samples `test.capture` takes.
pub const CAPTURE_SAMPLES_MAX: usize = 1200;
/// Samples a second the ADC behind `fid.capture` takes.
pub const FID_SAMPLE_RATE: f64 = 2_000_000.0;
/// Shots a second the magnetometer takes.
pub const FID_REPETITION_RATE: f64 = 1_000.0;
/// The part of each repetition the ADC measures. The rest pumps.
pub const FID_MEASURED: f64 = 0.75;
/// Samples of one shot, 750 us at 2 MS/s.
pub const FID_SAMPLES: usize = (FID_SAMPLE_RATE / FID_REPETITION_RATE * FID_MEASURED) as usize;
/// Volts one count of the ADC is, 16 bits across 2.5 V either side of zero.
pub const FID_VOLTS_PER_COUNT: f64 = 2.5 / 32768.0;
/// How long after its trigger a shot is ready, one repetition. A device
/// waits for its next shot to begin and then measures it, which takes no
/// longer.
pub const FID_DELAY_NS: u64 = (1e9 / FID_REPETITION_RATE) as u64;
/// How far the precession frequency wanders from `fid.frequency`, as a
/// part of it, one standard deviation.
const FID_WANDER: f64 = 1e-3;
/// How long the wander takes to forget where it was, in seconds.
const FID_WANDER_SECONDS: f64 = 1.0;

/// What a signed package for the simulator names.
pub const PACKAGE: Package = Package {
    magic: FirmwareMagic::new(*b"TIOTEST\0"),
    board_id: BoardId::from_ascii("tio-test"),
    hw_rev: HwRev::new(1),
    development: true,
    image_max: 1 << 20,
};

static SINE: StreamDef = StreamDef {
    name: "sine",
    columns: &[
        ColumnDef {
            name: "sine",
            units: "V",
            data_type: DataType::F64,
            description: "Noisy sine wave",
            names: Named::None,
        },
        ColumnDef {
            name: "cosine",
            units: "V",
            data_type: DataType::F64,
            description: "Noisy quadrature wave",
            names: Named::None,
        },
    ],
};

static STATUS: StreamDef = StreamDef {
    name: "status",
    columns: &[
        ColumnDef {
            name: "status",
            units: "",
            data_type: DataType::U8,
            description: "Mirrors the test.status RPC",
            names: Named::None,
        },
        ColumnDef {
            name: "signal_level",
            units: "",
            data_type: DataType::U8,
            description: "Fixed simulated signal level",
            names: Named::None,
        },
        ColumnDef {
            name: "session",
            units: "",
            data_type: DataType::U32,
            description: "The session that took the sample",
            names: Named::None,
        },
        ColumnDef {
            name: "state",
            units: "",
            data_type: DataType::U8,
            description: "Where the thermostat stands",
            names: Named::Choice(&["inactive", "heating", "locked"]),
        },
        ColumnDef {
            name: "faults",
            units: "",
            data_type: DataType::U8,
            description: "What the thermostat finds wrong, a bit each",
            names: Named::Bits(&["sensor"]),
        },
    ],
};

static AUX: StreamDef = StreamDef {
    name: "aux",
    columns: &[
        ColumnDef {
            name: "triangle",
            units: "arb",
            data_type: DataType::F64,
            description: "Triangle wave",
            names: Named::None,
        },
        ColumnDef {
            name: "sawtooth",
            units: "arb",
            data_type: DataType::F64,
            description: "Sawtooth wave",
            names: Named::None,
        },
    ],
};

/// The streams the board declares, in the order of their ids.
pub const STREAMS: &[&StreamDef] = &[&SINE, &STATUS, &AUX];

impl super::Board<SEGMENTS> for Board {
    fn streams(&self) -> Vec<DataStream<SEGMENTS>> {
        let rates = [self.samplerate(), self.samplerate(), self.aux_rate()];
        (FIRST_STREAM_ID..)
            .zip(STREAMS)
            .zip(rates)
            .map(|((id, def), rate)| {
                let params = Params {
                    rate: NonZeroU32::new(rate).expect("a sample rate is never zero"),
                    decimation: NonZeroU32::MIN,
                    enabled: true,
                };
                let filter = Box::leak(Box::new(filter::None));
                DataStream::new(StreamId::new(id), def, filter, params)
                    .expect("a sample fits a packet")
            })
            .collect()
    }
}

/// The table a simulated device with `ports` hub ports answers. The standard table comes first,
/// then the board's entries, then the captures, [`TESTS`] and a C hub's [`C_HUB`], which no entry
/// answers and so come back to the board as calls.
fn table(config: &Config, ports: u8) -> &'static [RpcSpec] {
    let mut specs: Vec<RpcSpec> = (STANDARD.iter().cloned())
        .map(|spec| match config.profile.lacks(spec.name) {
            true => spec.privileged(),
            false => spec,
        })
        .collect();
    crate::declare::Board::specs(
        &mut Board::new(config, Arc::default(), Arc::default()),
        &mut |spec| specs.push(spec),
    );
    for shape in &SHAPES {
        specs.push(
            RpcSpec::std(shape.rpc, Access::READ)
                .with_extra_meta((RpcMetaFlags::READABLE | RpcMetaFlags::CAPTURE).bits()),
        );
    }
    specs.extend(TESTS.map(|name| RpcSpec::std(name, Access::WRITE)));
    if config.profile == Profile::C && ports > 0 {
        specs.extend(C_HUB);
    }
    // Each device makes its table once and keeps it for the whole run.
    Box::leak(specs.into_boxed_slice())
}

/// What the source of a simulated device's board says of what a locked session is listed, which
/// tells of no developer entry.
pub struct Sentences {
    /// The `rpc.hash` of the locked table and of the unlocked one.
    pub tables: [u32; 2],
    /// Each group's name and sentence, in the board's order.
    pub groups: Vec<(&'static str, &'static str)>,
    /// Each entry's full name and sentence, in the board's order.
    pub settings: Vec<(&'static str, &'static str)>,
}

/// The sentences of the device at the root of `config`'s layout, or the name of the public entry
/// or group whose sentence holds a developer entry's full name.
pub fn sentences(config: &Config) -> Result<Sentences, &'static str> {
    let device = SimDevice::new(config, DeviceRoute::root(), 0, 0);
    let device = device.sim.device();
    let tables = [false, true].map(|unlocked| device.hash_as(unlocked));
    let said = <Board as Counted>::sentences;
    public_sentences(tables, device.table(), said)
}

/// What `said` hands of `table`'s public entries and of the groups that hold one.
pub fn public_sentences(
    tables: [u32; 2],
    table: &[RpcSpec],
    said: impl FnOnce(&mut dyn FnMut(Subject, &'static str)),
) -> Result<Sentences, &'static str> {
    let (developer, public): (Vec<&RpcSpec>, Vec<&RpcSpec>) =
        (table.iter()).partition(|spec| spec.access.is_privileged());
    let mut sentences = Sentences {
        tables,
        groups: Vec::new(),
        settings: Vec::new(),
    };
    let mut naming = None;
    said(&mut |about, sentence| {
        let (name, kept) = match about {
            Subject::Group(group) => {
                let held = public.iter().any(|spec| {
                    let rest = spec.name.strip_prefix(group);
                    rest.is_some_and(|rest| rest.starts_with('.'))
                });
                (group, held.then_some(&mut sentences.groups))
            }
            Subject::Entry(name) => {
                let held = public.iter().any(|spec| spec.name == name);
                (name, held.then_some(&mut sentences.settings))
            }
        };
        if let Some(kept) = kept {
            kept.push((name, sentence));
            if developer.iter().any(|spec| sentence.contains(spec.name)) {
                naming = naming.or(Some(name));
            }
        }
    });
    naming.map_or(Ok(sentences), Err)
}

/// The entries a test reaches the board's faults through, each answered in [`SimDevice::answer`].
const TESTS: [&str; 5] = [
    "test.drop",
    "test.echo",
    "test.silence",
    "test.metadata.withhold",
    "test.burst",
];

/// The entries a hub of the C profile answers, its port count and the rates of serial ports in bps.
const C_HUB: [RpcSpec; 3] = [
    RpcSpec::prop("dev.hub.count", Kind::Uint(1), Access::READ),
    RpcSpec::prop(
        "dev.hub.rate.max",
        Kind::Uint(4),
        Access::RW.union(Access::PERSISTENT),
    ),
    RpcSpec::prop(
        "dev.hub.rate.default",
        Kind::Uint(4),
        Access::RW.union(Access::PERSISTENT).privileged(),
    ),
];

/// The id of a request a device makes of itself, whose answer it drops.
const WITHIN: RpcRequestId = RpcRequestId::new(0xF000);

/// What one capture RPC serves, whatever a capture of it holds.
struct Shape {
    rpc: &'static str,
    name: &'static str,
    units: &'static str,
    data_type: DataType,
    /// What takes a raw element to `units`.
    y_calibration: f32,
    /// How long after its trigger a capture is ready.
    delay_ns: u64,
    /// Whether the terminal hears of each capture. A capture a host repeats
    /// many times a second says nothing.
    logged: bool,
}

/// The captures, `test.capture` first.
static SHAPES: [Shape; 3] = [
    Shape {
        rpc: "test.capture",
        name: "Test Signal",
        units: "V",
        data_type: DataType::F32,
        y_calibration: 1.0,
        delay_ns: CAPTURE_DELAY_NS,
        logged: true,
    },
    Shape {
        rpc: "fid.capture",
        name: "FID",
        units: "V",
        data_type: DataType::I16,
        y_calibration: FID_VOLTS_PER_COUNT as f32,
        delay_ns: FID_DELAY_NS,
        logged: false,
    },
    Shape {
        rpc: "phase.capture",
        name: "Unwrapped phase",
        units: "rad",
        data_type: DataType::F32,
        y_calibration: 1.0,
        delay_ns: FID_DELAY_NS,
        logged: false,
    },
];
const TEST_CAPTURE: usize = 0;
const FID_CAPTURE: usize = 1;
const PHASE_CAPTURE: usize = 2;

/// The buffer one capture RPC serves.
struct Captured {
    shape: &'static Shape,
    status: Status,
    data: Vec<u8>,
    length: u32,
    x_offset: f32,
    x_stride: f32,
    /// When a capture in progress is ready.
    ready_ns: Option<u64>,
}

impl Captured {
    fn idle(shape: &'static Shape) -> Self {
        Self {
            shape,
            status: Status::Idle,
            data: Vec::new(),
            length: 0,
            x_offset: 0.0,
            x_stride: 0.0,
            ready_ns: None,
        }
    }

    fn served(&self) -> Capture<'_> {
        Capture {
            status: self.status,
            data: &self.data,
            metadata: CaptureMetadata {
                version: METADATA_VERSION,
                data_type: self.shape.data_type,
                data_size: self.data.len() as u32,
                block_size: CAPTURE_BLOCK_SIZE,
                length: self.length,
                y_calibration: self.shape.y_calibration,
                x_offset: self.x_offset,
                x_stride: self.x_stride,
                name: self.shape.name,
                units: self.shape.units,
                x_name: "Time",
                x_units: "s",
            },
        }
    }
}

/// Where one sample clock is in the acquisition.
struct Clock {
    rate: u32,
    /// Samples taken or dropped since the acquisition started.
    taken: u64,
    /// The sample a random drop skips next.
    drop_at: u64,
    /// The sample the next segment starts at.
    rollover_at: u64,
}

impl Clock {
    fn stopped(rate: u32) -> Self {
        Self {
            rate,
            taken: 0,
            drop_at: u64::MAX,
            rollover_at: u64::MAX,
        }
    }

    /// Samples due `elapsed_ns` into the acquisition.
    fn due(&self, elapsed_ns: u64) -> u64 {
        (u128::from(elapsed_ns) * u128::from(self.rate) / 1_000_000_000) as u64
    }
}

/// How far the precession frequency is from `fid.frequency`, as a part of
/// it, and when it was last moved.
struct Wander {
    offset: f64,
    at_ns: u64,
}

/// Which firmware a simulated device takes, as a real device of that kind does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadKind {
    /// Images whose chunks carry their own envelope.
    Image,
    /// Signed packages for board `tio-test`.
    Signed,
}

/// What a simulated device comes up with.
#[derive(Clone, Debug)]
pub struct Config {
    /// Samples a second of the sine and status streams.
    pub samplerate: u32,
    /// Samples a second of the aux stream.
    pub aux_rate: u32,
    /// The sine's frequency, in Hz.
    pub frequency: f64,
    /// The sine's amplitude, in V.
    pub amplitude: f64,
    /// White noise on the sine, in V/sqrt(Hz).
    pub noise: f64,
    /// The precession frequency of `fid.capture`, in Hz.
    pub fid_frequency: f64,
    /// The decay time T2 of `fid.capture`, in seconds.
    pub fid_t2: f64,
    /// The amplitude of `fid.capture`, in V.
    pub fid_amplitude: f64,
    /// The noise in each sample of `fid.capture`, in V.
    pub fid_noise: f64,
    /// Seconds each segment lasts.
    pub segment_seconds: u32,
    /// Whether random sample drops are off.
    pub no_drop: bool,
    /// The firmware it takes.
    pub upload: UploadKind,
    /// Its `dev.name`.
    pub name: String,
    /// The build its `dev.desc` gives, as DATE/BUILD.
    pub build: String,
    /// What its sessions, noise and drops follow, so one seed runs alike.
    pub seed: u64,
    /// The firmware it behaves as. An entry it lacks is privileged, so a locked session never
    /// sees it, as the standard table answers by position.
    pub profile: Profile,
    /// The routes of its devices, one at each.
    pub layout: Vec<DeviceRoute>,
    /// Whether it samples only what a test reads, the status stream of the device at the root.
    pub quiet: bool,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            samplerate: 1000,
            aux_rate: AUX_SAMPLE_RATE,
            frequency: 10.0,
            amplitude: 1.0,
            noise: 0.01,
            fid_frequency: 175_000.0,
            fid_t2: 250e-6,
            fid_amplitude: 1.0,
            fid_noise: 0.01,
            segment_seconds: 10,
            no_drop: false,
            upload: UploadKind::Image,
            name: "tio-test".to_string(),
            build: "2026-06-08/000001-DEV".to_string(),
            seed: 1,
            profile: Profile::Current,
            layout: vec![DeviceRoute::root()],
            quiet: false,
        }
    }
}

impl Config {
    /// A layout a test reads little of, with slow streams of which only the root's status is
    /// sampled, one segment and no random drops.
    pub fn quiet(seed: u64) -> Config {
        Config {
            samplerate: 1,
            aux_rate: 1,
            frequency: 0.1,
            noise: 0.0,
            segment_seconds: u32::MAX,
            no_drop: true,
            seed,
            quiet: true,
            ..Config::default()
        }
    }
}

/// One simulated device, its board's waveforms and capture buffers around a [`Sim`] on one port.
pub struct SimDevice {
    /// Its route in the layout.
    pub route: DeviceRoute,
    /// The machine it runs.
    pub sim: Sim<Board, SEGMENTS>,
    /// What happened that someone watching is told, oldest first.
    pub notes: Vec<String>,
    segment_seconds: u32,
    no_drop: bool,
    /// When the acquisition the clocks follow started, while one runs.
    started_ns: Option<u64>,
    main: Clock,
    aux: Clock,
    rng: GaussianRng,
    /// Each capture RPC's buffer, in the order of [`SHAPES`].
    captures: [Captured; 3],
    wander: Wander,
    next_log_ns: u64,
    next_log_level: usize,
    ramping: Ramping,
    /// Which of its three streams it samples.
    sampled: [bool; 3],
    /// Whether it sends nothing, until it reboots.
    silent: bool,
    /// Whether it neither sends its metadata nor answers `dev.metadata`.
    withholding: bool,
    /// Its hub ports, counted to the highest its layout plugs a device into.
    ports: u8,
    /// The `dev.hub.rate.max` and `dev.hub.rate.default` a hub of the C profile holds, kept
    /// across reboots as though saved.
    rates: [u32; 2],
}

impl SimDevice {
    /// The device at `route`, `index` in its layout, come up at `now_ns`.
    /// `index` gives it a serial, a session and noise apart from the other
    /// devices.
    pub fn new(config: &Config, route: DeviceRoute, index: usize, now_ns: u64) -> Self {
        let ports = (config.layout.iter())
            .filter_map(|child| {
                child
                    .as_slice()
                    .split_last()
                    .filter(|(_, above)| *above == route.as_slice())
            })
            .map(|(&hop, _)| hop.saturating_add(1))
            .max()
            .unwrap_or(0);
        let mut rng = GaussianRng::new((config.seed ^ (index as u64).rotate_left(48)) | 1);
        DEVICES.fetch_add(1, Ordering::Relaxed);
        let serial = match index {
            0 => DEVICE_SERIAL.to_string(),
            _ => format!("SIM{:04}", index + 1),
        };
        let desc = format!("{DEVICE_DESC} [{}]", config.build);
        let identity = Identity::new(&config.name, &desc, &serial, DEVICE_FIRMWARE)
            .expect("the simulator's identity fits");
        let mut sim = Sim::new(
            identity,
            next_session(&mut rng),
            table(config, ports),
            {
                let config = config.clone();
                move || Board::new(&config, Arc::default(), Arc::default())
            },
            PASSWORD,
            now_ns,
            [match route.is_empty() {
                true => Link::Tcp,
                false => Link::Uart,
            }],
        );
        sim.slot = Some(match config.upload {
            UploadKind::Image => Slot::Image {
                envelope: IMAGE_CHUNK_ENVELOPE,
                uploaded: 0,
            },
            UploadKind::Signed => Slot::Signed(PACKAGE, Upload::new()),
        });
        sim.upgraded = Identity::new(&config.name, UPGRADED_DESC, &serial, DEVICE_FIRMWARE);
        sim.profile = config.profile;
        let next_log_ns = now_ns + next_log_delay_ns(&mut rng);
        let mut device = Self {
            route,
            sim,
            notes: Vec::new(),
            segment_seconds: config.segment_seconds,
            no_drop: config.no_drop,
            started_ns: None,
            main: Clock::stopped(config.samplerate),
            aux: Clock::stopped(config.aux_rate),
            rng,
            captures: SHAPES.each_ref().map(Captured::idle),
            wander: Wander {
                offset: 0.0,
                at_ns: now_ns,
            },
            next_log_ns,
            next_log_level: 0,
            ramping: Ramping::default(),
            sampled: [
                !config.quiet,
                !config.quiet || route.is_empty(),
                !config.quiet,
            ],
            silent: false,
            withholding: false,
            ports,
            rates: [2_000_000, 115_200],
        };
        // Firmware waits `dev.autostart` seconds before it acquires; the
        // simulator acquires from boot.
        let _ = device.sim.acquire(SyncRequest::Start, now_ns);
        device.follow();
        device
    }

    /// Its serial.
    pub fn serial(&self) -> &str {
        &self.sim.device().identity.serial
    }

    /// The session it is in.
    pub fn session(&self) -> SessionId {
        self.sim.device().session
    }

    /// When the acquisition the clocks follow started, while one runs.
    pub fn started_ns(&self) -> Option<u64> {
        self.started_ns
    }

    /// Its board's entries.
    pub fn board(&self) -> &Board {
        self.sim.device().settings()
    }

    /// Answers a packet addressed to this device, and the board answers what no entry does.
    pub fn handle(&mut self, packet: &[u8], now_ns: u64, out: &mut impl Sink) {
        if self.withholding
            && PacketView::parse_prefix(packet).is_ok_and(|(view, _)| {
                matches!(view.payload(), Ok(Payload::RpcRequest(request)) if request.method == Method::ByName(b"dev.metadata"))
            })
        {
            return;
        }
        self.sim.send(0, packet);
        self.drain(now_ns, out);
        self.follow();
    }

    /// Sends the host what the port holds as the board's task runs, the board answering what no
    /// entry does, and comes up as the board does once the board resets.
    fn drain(&mut self, now_ns: u64, out: &mut impl Sink) {
        let mut session = self.session();
        loop {
            while let Some(call) = self.sim.run(now_ns) {
                self.answer(call, now_ns);
            }
            if core::mem::replace(&mut session, self.session()) != session {
                self.booted(now_ns);
                self.follow();
                continue;
            }
            let Some(packet) = self.sim.collect(0) else {
                return;
            };
            let (view, _) = PacketView::parse_prefix(&packet).expect("a sent packet");
            let answers_within = match view.payload() {
                Ok(Payload::RpcReply(reply)) => reply.req_id == WITHIN,
                Ok(Payload::RpcError(error)) => error.req_id == WITHIN,
                _ => false,
            };
            let withheld = self.withholding && view.header.ptype == PacketType::METADATA;
            if !(self.silent || withheld || answers_within) {
                out.send(&packet);
            }
        }
    }

    /// Answers `call`, which no entry answers.
    fn answer(&mut self, call: Call, now_ns: u64) {
        let capture = SHAPES.iter().position(|shape| shape.rpc == call.name);
        let answered = match (capture, call.name) {
            (Some(which), _) => self.capture_rpc(which, &call.args, now_ns),
            (None, "test.drop") => self.drop_rpc(&call.args),
            (None, "test.echo") => {
                Ok([&self.session().value().to_le_bytes()[..], &call.args].concat())
            }
            (None, "test.silence") => flag(&call.args).map(|on| {
                self.silent = on;
                Vec::new()
            }),
            (None, "test.metadata.withhold") => flag(&call.args).map(|on| {
                self.withholding = on;
                Vec::new()
            }),
            (None, "test.burst") => count(&call.args).map(|writes| {
                (0..writes).for_each(|value| {
                    self.sim
                        .send(0, &within("test.status", &[(value % 255) as u8 + 1]))
                });
                Vec::new()
            }),
            (None, "dev.hub.count") => Ok(vec![self.ports]),
            (None, "dev.hub.rate.max") => rate(&mut self.rates[0], &call.args),
            (None, "dev.hub.rate.default") => rate(&mut self.rates[1], &call.args),
            (None, _) => Err(RpcError::NotFound),
        };
        self.sim
            .answer(&call, answered.as_deref().map_err(|&error| error));
    }

    /// Asks itself `name` with `args`, as a test reaching in does, and drops the answer.
    pub fn ask(&mut self, name: &str, args: &[u8], now_ns: u64, out: &mut impl Sink) {
        self.handle(&within(name, args), now_ns, out);
    }

    /// Puts the clocks at sample zero of an acquisition that started since they last looked.
    fn follow(&mut self) {
        if self.sim.started() != self.started_ns {
            self.started_ns = self.sim.started();
            self.main = self.started(self.main.rate);
            self.aux = self.started(self.aux.rate);
        }
    }

    /// Answers capture `which` for the selector `args` encodes.
    fn capture_rpc(&mut self, which: usize, args: &[u8], now_ns: u64) -> Result<Vec<u8>, RpcError> {
        self.update_captures(now_ns);
        let selector = Selector::parse(args)?;
        let mut reply = Reply::new();
        self.captures[which].served().reply(selector, &mut reply)?;
        if selector == Selector::Trigger {
            self.begin_capture(which, now_ns);
        }
        Ok(reply.to_vec())
    }

    /// Takes capture `which` as the board stands, ready after its delay.
    fn begin_capture(&mut self, which: usize, now_ns: u64) {
        let shape = &SHAPES[which];
        let (data, length, x_offset, x_stride) = match which {
            TEST_CAPTURE => self.sine_capture(),
            FID_CAPTURE => {
                let frequency = self.precession(now_ns);
                let decay = self.sim.device().settings().decay();
                let data = fid_shot(frequency, decay, &mut self.rng);
                (data, FID_SAMPLES, 0.0, 1.0 / FID_SAMPLE_RATE)
            }
            PHASE_CAPTURE => {
                let frequency = self.precession(now_ns);
                let decay = self.sim.device().settings().decay();
                let data = phase_shot(frequency, decay, &mut self.rng);
                (data, FID_SAMPLES, 0.0, 1.0 / FID_SAMPLE_RATE)
            }
            _ => unreachable!("a capture is one of SHAPES"),
        };
        if shape.logged {
            self.notes.push(format!(
                "{}: {} triggered ({length} samples); data available in ~{:.1}s",
                self.route,
                shape.rpc,
                shape.delay_ns as f64 / 1e9
            ));
        }
        self.captures[which] = Captured {
            shape,
            status: Status::Capturing,
            data,
            length: length as u32,
            x_offset: x_offset as f32,
            x_stride: x_stride as f32,
            ready_ns: Some(now_ns + shape.delay_ns),
        };
    }

    /// The sine as it streams from the sample the main clock is at, as
    /// `f32`, with its count, the time of its first sample and the time
    /// between two.
    fn sine_capture(&mut self) -> (Vec<u8>, usize, f64, f64) {
        let span = CAPTURE_SAMPLES_MAX - CAPTURE_SAMPLES_MIN + 1;
        let count = CAPTURE_SAMPLES_MIN + (self.rng.next_u64() as usize % span);
        let rate = f64::from(self.main.rate);
        let board = self.sim.device().settings();
        let (amplitude, frequency) = (board.amplitude(), board.frequency());
        let noise_sigma = board.noise() * (rate / 2.0).sqrt();
        let start = self.main.taken;
        let mut data = Vec::with_capacity(count * std::mem::size_of::<f32>());
        for offset in 0..count as u64 {
            let t = (start + offset) as f64 / rate;
            let phase = std::f64::consts::TAU * frequency * t;
            let value = amplitude * phase.sin() + noise_sigma * self.rng.next_gaussian();
            data.extend((value as f32).to_le_bytes());
        }
        (data, count, start as f64 / rate, 1.0 / rate)
    }

    /// The precession frequency at `now_ns`, in Hz. It wanders about
    /// `fid.frequency` by [`FID_WANDER`] of it, and forgets where it was over
    /// [`FID_WANDER_SECONDS`]. Asked twice at one instant it answers the same.
    fn precession(&mut self, now_ns: u64) -> f64 {
        let elapsed = now_ns.saturating_sub(self.wander.at_ns) as f64 / 1e9;
        if elapsed > 0.0 {
            let kept = (-elapsed / FID_WANDER_SECONDS).exp();
            let moved = FID_WANDER * (1.0 - kept * kept).sqrt() * self.rng.next_gaussian();
            self.wander.offset = self.wander.offset * kept + moved;
            self.wander.at_ns = now_ns;
        }
        self.sim.device().settings().fid_frequency() * (1.0 + self.wander.offset)
    }

    /// Ends each capture whose delay has passed.
    fn update_captures(&mut self, now_ns: u64) {
        for capture in &mut self.captures {
            if capture.ready_ns.is_some_and(|at| now_ns >= at) {
                capture.ready_ns = None;
                capture.status = Status::Done;
                if capture.shape.logged {
                    self.notes.push(format!(
                        "{}: {} done ({} bytes)",
                        self.route,
                        capture.shape.rpc,
                        capture.data.len()
                    ));
                }
            }
        }
    }

    /// A clock at sample zero, with its first drop and rollover.
    fn started(&mut self, rate: u32) -> Clock {
        Clock {
            rate,
            taken: 0,
            drop_at: self.next_drop_after(0, rate),
            rollover_at: u64::from(rate) * u64::from(self.segment_seconds),
        }
    }

    /// Power-cycles into a new session. The board's entries go back to their
    /// defaults and then to what is stored, and the acquisition starts afresh.
    pub fn reboot(&mut self, now_ns: u64, out: &mut impl Sink) {
        let session = SessionId::new(self.sim.device().session.value().wrapping_add(1));
        self.sim.reboot(session, Restart::Power, now_ns);
        self.booted(now_ns);
        self.follow();
        self.drain(now_ns, out);
    }

    /// Comes up as the board does, with an idle capture and an acquisition from boot, and a host
    /// on TCP opens its link again.
    fn booted(&mut self, now_ns: u64) {
        self.captures = SHAPES.each_ref().map(Captured::idle);
        self.ramping = Ramping::default();
        self.silent = false;
        let _ = self.sim.acquire(SyncRequest::Start, now_ns);
        self.notes.push(format!(
            "{}: rebooted; new session id {}",
            self.route,
            self.sim.device().session.value()
        ));
        if self.route.is_empty() {
            self.sim.connect(0, now_ns);
        }
    }

    /// Drops the next sample of each clock, as a random drop does.
    pub fn drop_samples_now(&mut self) {
        self.main.drop_at = self.main.taken;
        self.aux.drop_at = self.aux.taken;
    }

    /// Answers `test.drop`. With no argument it drops the next sample of each
    /// clock, as the `d` key does. With `rollover` it drops the first sample
    /// of each clock's next segment.
    fn drop_rpc(&mut self, args: &[u8]) -> Result<Vec<u8>, RpcError> {
        match args {
            b"" => self.drop_samples_now(),
            b"rollover" => {
                self.main.drop_at = self.main.rollover_at;
                self.aux.drop_at = self.aux.rollover_at;
            }
            _ => return Err(RpcError::Invalid),
        }
        Ok(Vec::new())
    }

    /// Sends the heartbeat, log message and samples due at `now_ns`. A configuration left unsaved long
    /// enough is stored, as firmware's autosave does.
    pub fn tick(&mut self, now_ns: u64, out: &mut impl Sink) {
        self.ramping.run(self.sim.device().settings(), now_ns);
        self.sim.device().settings().warm(now_ns);
        self.sim.tick(now_ns);
        self.follow();
        let decimation = self.sim.device().settings().status_decimation();
        let current = *self.sim.streams[1].current().params();
        if current.decimation != decimation {
            self.sim.retune(
                1,
                Params {
                    decimation,
                    ..current
                },
            );
        }
        self.update_captures(now_ns);
        self.log_if_due(now_ns);
        if let Some(started_ns) = self.started_ns {
            let elapsed_ns = now_ns.saturating_sub(started_ns);
            let (main_due, aux_due) = (self.main.due(elapsed_ns), self.aux.due(elapsed_ns));
            while self.main.taken < main_due {
                self.sample_main();
                self.drain(now_ns, out);
            }
            while self.aux.taken < aux_due {
                self.sample_aux();
                self.drain(now_ns, out);
            }
            self.sim.flush();
        }
        self.drain(now_ns, out);
    }

    /// Takes the next sine and status sample.
    fn sample_main(&mut self) {
        if self.main.taken == self.main.rollover_at {
            self.main.rollover_at += u64::from(self.main.rate) * u64::from(self.segment_seconds);
            self.sim.rollover(0);
            self.sim.rollover(1);
        }
        if self.main.taken == self.main.drop_at {
            self.notes.push(format!(
                "{}: dropped sample {} of streams 1 and 2",
                self.route, self.main.taken
            ));
            self.sim.skip(0, 1);
            self.sim.skip(1, 1);
            self.main.taken += 1;
            self.main.drop_at = self.next_drop_after(self.main.taken, self.main.rate);
            return;
        }
        let rate = f64::from(self.main.rate);
        let board = self.sim.device().settings();
        let (amplitude, frequency) = (board.amplitude(), board.frequency());
        let noise_sigma = board.noise() * (rate / 2.0).sqrt();
        let status = board.status();
        let [state, faults] = board.thermostat();
        let phase = std::f64::consts::TAU * frequency * (self.main.taken as f64 / rate);
        let sine = amplitude * phase.sin() + noise_sigma * self.rng.next_gaussian();
        let cosine = amplitude * phase.cos() + noise_sigma * self.rng.next_gaussian();
        let mut sample = [0u8; 16];
        sample[..8].copy_from_slice(&sine.to_le_bytes());
        sample[8..].copy_from_slice(&cosine.to_le_bytes());
        let [a, b, c, d] = self.session().value().to_le_bytes();
        self.push(0, &sample);
        self.push(1, &[status, SIGNAL_LEVEL, a, b, c, d, state, faults]);
        self.main.taken += 1;
    }

    /// Takes the next aux sample.
    fn sample_aux(&mut self) {
        if self.aux.taken == self.aux.rollover_at {
            self.aux.rollover_at += u64::from(self.aux.rate) * u64::from(self.segment_seconds);
            self.sim.rollover(2);
        }
        if self.aux.taken == self.aux.drop_at {
            self.notes.push(format!(
                "{}: dropped sample {} of stream 3",
                self.route, self.aux.taken
            ));
            self.sim.skip(2, 1);
            self.aux.taken += 1;
            self.aux.drop_at = self.next_drop_after(self.aux.taken, self.aux.rate);
            return;
        }
        let cycles = AUX_WAVE_FREQUENCY * self.aux.taken as f64 / f64::from(self.aux.rate);
        let phase = cycles.fract();
        let triangle = 1.0 - 4.0 * (phase - 0.5).abs();
        let sawtooth = 2.0 * phase - 1.0;
        let mut sample = [0u8; 16];
        sample[..8].copy_from_slice(&triangle.to_le_bytes());
        sample[8..].copy_from_slice(&sawtooth.to_le_bytes());
        self.push(2, &sample);
        self.aux.taken += 1;
    }

    /// Pushes `sample` onto `stream`, if it samples that stream.
    fn push(&mut self, stream: usize, sample: &[u8]) {
        if self.sampled[stream] {
            self.sim.push(stream, sample);
        }
    }

    fn next_drop_after(&mut self, current: u64, rate: u32) -> u64 {
        if self.no_drop {
            return u64::MAX;
        }
        let min_seconds = SAMPLE_DROP_INTERVAL_SECONDS - SAMPLE_DROP_JITTER_SECONDS;
        let seconds = min_seconds + self.rng.next_unit() * SAMPLE_DROP_JITTER_SECONDS * 2.0;
        let interval = (seconds * f64::from(rate)).round().max(1.0) as u64;
        current.saturating_add(interval)
    }

    /// Sends a log message once one is due, cycling through the levels. One
    /// beneath `dev.loglevel` goes unsent, as firmware leaves it.
    fn log_if_due(&mut self, now_ns: u64) {
        if now_ns < self.next_log_ns {
            return;
        }
        let levels = [
            LogLevel::CRITICAL,
            LogLevel::ERROR,
            LogLevel::WARNING,
            LogLevel::INFO,
            LogLevel::DEBUG,
        ];
        let level = levels[self.next_log_level % levels.len()];
        self.next_log_level = self.next_log_level.wrapping_add(1);
        let lucky = (self.rng.next_u64() % 10_000) as u32;
        let templates = [
            "lucky number {lucky} nudged the simulated flux loop",
            "telemetry monitor reported lucky number {lucky}",
            "calibration check landed on lucky number {lucky}",
            "simulated event counter reached lucky number {lucky}",
            "operator marker recorded lucky number {lucky}",
            "background diagnostic index settled at lucky number {lucky}",
        ];
        let template = templates[(self.rng.next_u64() % templates.len() as u64) as usize];
        let message = template.replace("{lucky}", &lucky.to_string());
        self.sim.log(level, lucky, &message);
        self.next_log_ns = now_ns + next_log_delay_ns(&mut self.rng);
    }
}

/// A request with the id [`WITHIN`].
fn within(name: &str, args: &[u8]) -> Vec<u8> {
    let mut buf = [0u8; Packet::MAX_SIZE];
    let len = wire::write_request(&mut buf, WITHIN, Method::ByName(name.as_bytes()), args)
        .expect("a request fits");
    buf[..len].to_vec()
}

/// The flag `args` set, one byte of 0 or 1.
fn flag(args: &[u8]) -> Result<bool, RpcError> {
    match args {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => Err(RpcError::Invalid),
    }
}

/// The rate `held`, set first to the one `args` give if they give one.
fn rate(held: &mut u32, args: &[u8]) -> Result<Vec<u8>, RpcError> {
    if !args.is_empty() {
        *held = count(args)?;
    }
    Ok(held.to_le_bytes().to_vec())
}

/// The count `args` give, a little endian `u32`.
fn count(args: &[u8]) -> Result<u32, RpcError> {
    args.try_into()
        .map(u32::from_le_bytes)
        .map_err(|_| RpcError::Invalid)
}

/// One shot of a free induction decay as a 16 bit ADC reads it out at
/// [`FID_SAMPLE_RATE`], in counts of [`FID_VOLTS_PER_COUNT`]. Sample `i` is
/// `amplitude * exp(-t / t2) * sin(2 pi frequency t)` and noise, at
/// `t = i / FID_SAMPLE_RATE`, and a value past the converter's range reads as
/// its end.
fn fid_shot(frequency: f64, decay: Decay, rng: &mut GaussianRng) -> Vec<u8> {
    let mut data = Vec::with_capacity(FID_SAMPLES * std::mem::size_of::<i16>());
    for index in 0..FID_SAMPLES {
        let t = index as f64 / FID_SAMPLE_RATE;
        let phase = std::f64::consts::TAU * frequency * t;
        let volts = decay.envelope(t) * phase.sin() + decay.noise * rng.next_gaussian();
        let counts = (volts / FID_VOLTS_PER_COUNT).round();
        let counts = counts.clamp(f64::from(i16::MIN), f64::from(i16::MAX)) as i16;
        data.extend(counts.to_le_bytes());
    }
    data
}

/// The unwrapped phase of a shot of [`fid_shot`]'s kind, in radians as
/// `f32`. Sample `i` is `2 pi frequency t` and the noise the shot's own noise
/// leaves in its phase, which grows as the envelope falls and is at most a
/// half turn.
fn phase_shot(frequency: f64, decay: Decay, rng: &mut GaussianRng) -> Vec<u8> {
    let mut data = Vec::with_capacity(FID_SAMPLES * std::mem::size_of::<f32>());
    for index in 0..FID_SAMPLES {
        let t = index as f64 / FID_SAMPLE_RATE;
        let phase = std::f64::consts::TAU * frequency * t;
        let sigma = match decay.noise / decay.envelope(t) {
            sigma if sigma < std::f64::consts::PI => sigma,
            _ => std::f64::consts::PI,
        };
        let noise = match decay.noise > 0.0 {
            true => sigma * rng.next_gaussian(),
            false => 0.0,
        };
        data.extend(((phase + noise) as f32).to_le_bytes());
    }
    data
}

fn next_session(rng: &mut GaussianRng) -> SessionId {
    SessionId::new(
        (rng.next_u64() as u32)
            .wrapping_mul(1_664_525)
            .wrapping_add(1_013_904_223),
    )
}

fn next_log_delay_ns(rng: &mut GaussianRng) -> u64 {
    LOG_MESSAGE_MIN_INTERVAL_NS + (LOG_MESSAGE_JITTER_NS as f64 * rng.next_unit()) as u64
}

struct GaussianRng {
    state: u64,
    cached: Option<f64>,
}

impl GaussianRng {
    fn new(seed: u64) -> Self {
        Self {
            state: seed,
            cached: None,
        }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn next_unit(&mut self) -> f64 {
        let raw = self.next_u64() >> 11;
        ((raw as f64) + 1.0) / ((1u64 << 53) as f64 + 1.0)
    }

    fn next_gaussian(&mut self) -> f64 {
        if let Some(value) = self.cached.take() {
            return value;
        }

        let u1 = self.next_unit();
        let u2 = self.next_unit();
        let radius = (-2.0 * u1.ln()).sqrt();
        let phase = std::f64::consts::TAU * u2;
        self.cached = Some(radius * phase.sin());
        radius * phase.cos()
    }
}
