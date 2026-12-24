//! The parser between simulated devices and a client. The devices stream, change and restart, the
//! wire loses what they send, and the client asks for what is missing, in random steps. The model
//! is what each device sent and which of its records the parser has heard.

use super::parser::{PacketOutcome, PacketParser};
use crate::decodes;
use crate::fixtures::{self, checked, packet};
use crate::model::continuity::{Boundary, Change, Generations, LossSite};
use crate::model::sample::{ColumnData, RowSource, SampleBatch};
use crate::model::schema::{record_parses, DeviceMetadataSnapshot, DeviceRecord};
use crate::model::schema::{MetadataQuery, Record, SegmentRecord, StreamSchema};
use crate::proto::data::{self as wire, DataType, MetadataReply, MetadataSelector, SegmentFlags};
use crate::proto::heartbeat::Heartbeat;
use crate::proto::packet::{write_routing, Checked, Packet, Payload};
use crate::proto::proxy::{LinkStatus, ProxyRx};
use crate::proto::rpc::{write_request, Method};
use crate::proto::sync::Epoch;
use crate::proto::{DeviceRoute, RpcRequestId, SampleNumber, SessionId, StreamId};
use proptest::prelude::*;
use proptest::test_runner::{TestError, TestRunner};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::fmt::Debug;
use std::num::NonZeroU32;
use std::sync::Arc;
use twinleaf_device::data::{filter, ColumnDef, DataStream, Params, StreamDef, Timeref};
use twinleaf_device::device::{Identity, Restart, SyncRequest};
use twinleaf_device::rpc::{Named, STANDARD};
use twinleaf_device::sim::{self, Link, Profile, Sim};

const TRUE: &str = "a row out is one its device sent, with its number, time, values and records";
const ORDER: &str = "a batch holds the rows due next of its stream, all of one generation, and \
                     comes after those of the generations before";
const HEARD: &str = "rows wait only for a record that describes them and was not heard";
const REFUSED: &str = "a stream with a column of an unknown type is refused, and no other";
const CHANGED: &str = "a boundary stands where a run ends and names the change, or the rows that \
                       its device had time for and where the parser was told they went";
const STAMPED: &str = "generations move at a break and when a device is forgotten, never else";
const LACKING: &str = "a query asks for all that is missing and fits it, and for nothing else";
const ONCE: &str = "a query is outstanding until it completes, and completes once";
const REVISED: &str = "metadata is what the device sent, and handed out once a revision";
const SETTLED: &str = "once every query is answered, nothing is missing and every row comes out";
const CHEAP: &str = "rows check no metadata record";
const SAME: &str = "a copy of the parser scans the rows that the parser decodes";
const LAWS: [&str; 12] = [
    TRUE, ORDER, HEARD, REFUSED, CHANGED, STAMPED, LACKING, ONCE, REVISED, SETTLED, CHEAP, SAME,
];
/// The steps, each with how often it is drawn of the sum of them all.
const STEPS: &str = "run 20 skip 4 rollover 9 lap 5 retune 6 acquire 10 follow 7 reboot 6 link 7 \
    hear 24 lose 8 ask 12 answer 16 reset 1 relearn 1 flush 2 settle 2";
/// What the runs reach besides, the changes as a boundary prints them.
const REACHED: &str = "(Initial (SessionChanged (TimeRefSessionChanged (TimeBackward (RateChanged \
    (Restarted (SegmentRollover Device Proxy Receiver Link ring-came-round numbered-back stale \
    unpopulated forgotten outdated full-batch";

const SECOND: u64 = 1_000_000_000;
/// How often the devices run.
const TICK: u64 = SECOND / 10;
/// Segments a stream's ring holds.
const RING: usize = 3;
const ALL: usize = usize::MAX;

thread_local! {
    /// The layout a board boots with.
    static LAYOUT: Cell<usize> = const { Cell::new(0) };
    /// The laws judged, the steps taken and what else the runs reached.
    static MET: RefCell<BTreeSet<String>> = const { RefCell::new(BTreeSet::new()) };
}

fn met(what: &str) {
    MET.with_borrow_mut(|met| met.contains(what) || met.insert(what.into()));
}

/// Judges by `law` that what the parser `said` is what `is`.
fn law<T: PartialEq + Debug>(law: &str, said: T, is: T) {
    assert!(said == is, "{law}: {said:?} for {is:?}");
    met(law);
}

twinleaf_device::settings! {
    /// A board that carries the streams of a layout.
    struct Carrier {}
}

impl sim::Board<RING> for Carrier {
    /// Streams of a column of every type that decodes, of one column, of more than one query asks
    /// for, and with one of a type that does not decode.
    fn streams(&self) -> Vec<DataStream<RING>> {
        let types = (0..=255).map(DataType::new);
        let every: Vec<_> = types.filter(|data_type| decodes(*data_type)).collect();
        let (one, wide) = (vec![DataType::U32], vec![DataType::U16; 20]);
        let odd = vec![DataType::U32, DataType::I24];
        let layout = match LAYOUT.get() {
            0 => vec![every, one],
            1 => vec![one, odd, every],
            _ => vec![wide, one],
        };
        (1..).zip(layout).map(stream).collect()
    }
}

fn stream((id, types): (u8, Vec<DataType>)) -> DataStream<RING> {
    let column = |data_type| ColumnDef {
        name: "n",
        units: "nT",
        data_type,
        description: "a count",
        names: Named::None,
    };
    let columns = types.into_iter().map(column).collect::<Vec<_>>().leak();
    let def = Box::leak(Box::new(StreamDef { name: "s", columns }));
    let filter = Box::leak(Box::new(filter::None));
    let stream = DataStream::new(StreamId::new(id), def, filter, params(10, 1, true));
    let bytes = (1 + usize::from(id)) * def.sample_size();
    stream.expect("a sample fits a packet").batched(bytes)
}

fn params(rate: u32, decimation: u32, enabled: bool) -> Params {
    Params {
        rate: NonZeroU32::new(rate).unwrap(),
        decimation: NonZeroU32::new(decimation).unwrap(),
        enabled,
    }
}

fn identity(serial: usize, firmware: usize) -> Identity {
    let (serial, firmware) = (format!("S{serial}"), format!("F{firmware}"));
    Identity::new("dev", "a device", &serial, &firmware).unwrap()
}

/// The place of stream `id` among its device's.
fn place(id: StreamId) -> usize {
    usize::from(id.value()) - 1
}

/// The number of a row, its time in microseconds and its values.
type Told = (u32, i64, Vec<ColumnData>);
type Records = (Arc<StreamSchema>, SegmentRecord);

fn micros(seconds: f64) -> i64 {
    (seconds * 1e6).round() as i64
}

/// The rows of a batch.
fn told(batch: &SampleBatch) -> Vec<Told> {
    let row = |at: usize| {
        let (number, time) = (batch.sample_numbers()[at], batch.timestamps()[at]);
        let values = batch.columns().iter().map(|column| column.get(at));
        (number.value(), micros(time), values.collect())
    };
    (0..batch.len()).map(row).collect()
}

/// Rows as their device sent them. The place of their stream, its schema, the record of their
/// segment in its ring, the number of the first and the bytes of them all.
struct Rows {
    at: usize,
    schema: Arc<StreamSchema>,
    segment: SegmentRecord,
    first: u32,
    bytes: Vec<u8>,
}

impl Rows {
    fn size(&self) -> usize {
        self.schema.stream().sample_size().into()
    }

    /// The number after the last.
    fn end(&self) -> u32 {
        self.first + (self.bytes.len() / self.size()) as u32
    }

    /// How long a row takes, in seconds.
    fn period(&self) -> f64 {
        self.segment.get().period().unwrap()
    }

    /// When row `number` begins, in seconds of the time reference.
    fn begin(&self, number: u32) -> f64 {
        f64::from(self.segment.get().start_time()) + f64::from(number) * self.period()
    }

    fn told(&self) -> Vec<Told> {
        let row = |(number, bytes): (u32, &[u8])| {
            let mut at = 0;
            let values = self.schema.columns().map(|column| {
                let value = ColumnData::from_le_bytes(&bytes[at..], column.data_type());
                at += column.data_type().size();
                value
            });
            (number, micros(self.begin(number + 1)), values.collect())
        };
        let rows = (self.first..).zip(self.bytes.chunks(self.size()));
        rows.map(row).collect()
    }
}

/// One stream of a device, and what the parser knows of it.
#[derive(Default)]
struct Lane {
    /// The schemas the stream had, the one it has the last.
    schemas: Vec<Arc<StreamSchema>>,
    /// The schema its stream record is of, and how many column records came in their turn.
    schema: Option<Arc<StreamSchema>>,
    columns: usize,
    /// The slot of the ring that rows are expected in, and its record if the parser holds one.
    slot: u8,
    held: Option<SegmentRecord>,
    /// The last rows out, and the device session they came out in.
    last: Option<(Rows, SessionId)>,
    since: Since,
    runs: u32,
    /// Rows due in batches, with what stands before them, their generations and their records.
    due: VecDeque<(Vec<Told>, Option<Boundary>, Generations, Records)>,
}

/// What the parser was told since the last rows of a stream.
#[derive(Default)]
struct Since {
    /// Whether the records were dropped.
    relearned: bool,
    /// Whether a record told of a stop or a start.
    started: bool,
    /// Where rows were lost.
    site: LossSite,
}

impl Lane {
    /// What stands between the last rows out and the `next` of `device`.
    fn boundary(&self, next: &Rows, device: &DeviceRecord) -> Option<Boundary> {
        let of = |change| Some(fixtures::boundary(Some(change), None));
        let Some((last, session)) = &self.last else {
            return of(Change::Initial);
        };
        let (was, is, device) = (last.segment.get(), next.segment.get(), device.get());
        let gap = next.begin(next.first) - last.begin(last.end());
        let period = next.period();
        let started = self.since.started || is.flags().contains(SegmentFlags::START);
        let (old_id, new_id) = (was.segment_id(), is.segment_id());
        let same = was.is_same_segment(&is);
        if !device.declares_protocol() && *session != device.session() {
            let (old, new) = (*session, device.session());
            of(Change::SessionChanged { old, new })
        } else if last.schema != next.schema {
            of(Change::Initial)
        } else if was.time_reference() != is.time_reference() {
            let (old, new) = (was.timeref_session(), is.timeref_session());
            of(Change::TimeRefSessionChanged { old, new })
        } else if last.period() != period {
            let (old_rate, new_rate) = (was.rate_hz()?, is.rate_hz()?);
            of(Change::RateChanged { old_rate, new_rate })
        } else if gap < -period / 2.0 {
            let gap_seconds = -gap;
            of(Change::TimeBackward { gap_seconds })
        } else if !same && (self.since.relearned || device.declares_protocol() && started) {
            of(Change::Restarted { old_id, new_id })
        } else {
            let rolled = (!same).then_some(Change::SegmentRollover { old_id, new_id });
            let (lost, expected) = ((gap / period + 0.01) as u64, SampleNumber::new(last.end()));
            use LossSite::{Link, Proxy, Receiver};
            let at = |site| lost * u64::from(self.since.site == site);
            let loss = fixtures::loss(lost, Some(expected), 0, at(Receiver), at(Link), at(Proxy));
            let loss = (lost > 0).then_some(loss);
            (!same || lost > 0).then(|| fixtures::boundary(rolled, loss))
        }
    }
}

/// What a packet on the wire carries, which is rows, anything else its device sent, or what a
/// proxy tells, which is not lost.
enum Cargo {
    Rows(Rows),
    Word,
    Marker,
}
/// The device a packet is of, its bytes and what it carries.
type Sent = (usize, Vec<u8>, Cargo);

/// A device, and what the parser knows of it.
struct Device {
    at: usize,
    route: DeviceRoute,
    sim: Sim<Carrier, RING>,
    layout: usize,
    serial: usize,
    /// Samples it took.
    count: u32,
    /// Whether its link is down.
    dark: bool,

    lanes: [Lane; 3],
    known: Known,
}

/// What the parser knows of a device besides its streams.
#[derive(Default)]
struct Known {
    /// The record heard last, and whether the parser holds it.
    record: Option<DeviceRecord>,
    held: bool,
    /// Whether the device said that its record is of an older session.
    outdated: bool,
    generation: u32,
    /// How often its metadata was asked for anew, and when it was last asked.
    turns: u32,
    asked: Option<u32>,
    /// The revision and the packets of the metadata handed out last, none once it changed.
    handed: Option<(Option<u32>, Vec<Vec<u8>>)>,
}

impl Known {
    /// The device's record if the parser holds it.
    fn device(&self) -> Option<&DeviceRecord> {
        self.record.as_ref().filter(|_| self.held)
    }

    /// The metadata handed out last is not what the parser holds, even if it holds the same again.
    fn changed(&mut self) {
        self.handed.iter_mut().for_each(|(_, held)| held.clear());
    }
}

impl Device {
    fn new(at: usize, hops: &[u8], layout: usize, profile: Profile) -> Self {
        LAYOUT.set(layout);
        let (who, id, uart) = (identity(at, 0), SessionId::new(at as u32), Link::Uart);
        let mut sim = Sim::new(who, id, STANDARD, Carrier::new, "", SECOND, [uart]);
        sim.profile = profile;
        let mut device = Self {
            at,
            route: DeviceRoute::from_hops(hops).unwrap(),
            sim,
            layout,
            serial: at,
            count: 0,
            dark: false,
            lanes: Default::default(),
            known: Known::default(),
        };
        device.booted();
        device
    }

    /// Its streams are new.
    fn booted(&mut self) {
        for (lane, stream) in self.lanes.iter_mut().zip(&self.sim.streams) {
            let columns: Vec<_> = (0..).map_while(|index| stream.column(index)).collect();
            let (device, segment) = (fixtures::device(), fixtures::segment(stream.id().value()));
            let said = fixtures::metadata(self.route, device, stream.record(), segment, &columns);
            lane.schemas.push(said.schema().clone());
        }
    }

    /// Runs the device to `now`, what it sends going onto `wire`.
    fn run(&mut self, now: u64, wire: &mut VecDeque<Sent>) {
        self.sim.tick(now);
        for at in 0..self.sim.streams.len() {
            let stream = &self.sim.streams[at];
            let ticks = u64::from(10 / stream.current().params().rate);
            let due = |start: u64| ((now - start) / TICK).is_multiple_of(ticks);
            if self.sim.started().is_some_and(due) {
                self.count += 1;
                let byte = |at: usize| (self.count >> (6 * (at % 4))) + at as u32;
                let bytes = (0..stream.def().sample_size()).map(byte);
                // Bytes this low make no float that differs from itself.
                let bytes: Vec<_> = bytes.map(|byte| byte as u8 & 0x3F).collect();
                self.sim.push(at, &bytes);
            }
        }
        self.collect(now, wire);
    }

    /// Puts what the device sends onto `wire`. Returns the last answer to a request.
    fn collect(&mut self, now: u64, wire: &mut VecDeque<Sent>) -> Option<Vec<u8>> {
        let mut answer = None;
        loop {
            assert!(self.sim.run(now).is_none(), "the table answers a request");
            let Some(mut bytes) = self.sim.collect(0) else {
                return answer;
            };
            let mut cargo = Cargo::Word;
            match checked(&bytes).payload() {
                Payload::RpcReply(reply) => answer = Some(reply.value.to_vec()),
                Payload::Samples(data) => {
                    let at = place(data.stream_id);
                    let segment = self.sim.streams[at].segment(data.segment_id.value());
                    cargo = Cargo::Rows(Rows {
                        at,
                        schema: self.lanes[at].schemas.last().unwrap().clone(),
                        segment: SegmentRecord::encode(segment.unwrap()).unwrap(),
                        first: data.first.value(),
                        bytes: data.data.to_vec(),
                    });
                }
                _ => {}
            }
            let len = bytes.len();
            bytes.resize(Packet::MAX_SIZE, 0);
            let len = write_routing(&mut bytes, len, self.route).unwrap();
            bytes.truncate(len);
            if !self.dark {
                wire.push_back((self.at, bytes, cargo));
            }
        }
    }

    /// The parser is told that rows of the device were lost at `site`.
    fn blame(&mut self, site: LossSite) {
        let since = self.lanes.iter_mut().map(|lane| &mut lane.since);
        since.for_each(|since| since.site = since.site.max(site));
    }

    /// The parser drops the device's records to learn them again.
    fn relearn(&mut self) {
        self.known.held = false;
        self.known.turns += 1;
        for lane in &mut self.lanes {
            (lane.schema, lane.columns, lane.held) = (None, 0, None);
            lane.since.relearned = true;
        }
    }

    /// The parser forgets the device, and its streams start over.
    fn forget(&mut self) {
        self.relearn();
        self.known.record = None;
        self.known.generation += 1;
        self.lanes.iter_mut().for_each(|lane| lane.last = None);
    }

    /// The parser hears the device's own record. Returns whether it is of another device than the
    /// one before, which the parser then forgets.
    fn named(&mut self, new: DeviceRecord) -> bool {
        let mut other = false;
        if let Some(old) = self.known.record.clone() {
            let (old, new) = (old.get(), new.get());
            let session = old.session() != new.session() && !new.declares_protocol();
            other = old.serial() != new.serial() || !session && old.firmware() != new.firmware();
            if other {
                met("forgotten");
                self.forget();
            } else if session && self.known.held {
                self.relearn();
            }
        }
        (self.known.record, self.known.held, self.known.outdated) = (Some(new), true, false);
        other
    }

    /// The parser hears `record`, as a broadcast or in a reply, which is to its first query of the
    /// device or not. Returns whether it forgot the device.
    fn hear(&mut self, record: Record, reply: Option<bool>) -> bool {
        match record {
            Record::Device(record) => return self.named(record),
            Record::Stream(record) => {
                let record = record.get();
                let lane = &mut self.lanes[place(record.stream_id())];
                let of = |schema: &&Arc<_>| StreamSchema::stream(schema).bytes() == record.bytes();
                lane.schema = lane.schemas.iter().find(of).cloned();
            }
            Record::Column(record) => {
                let lane = &mut self.lanes[place(record.get().stream_id())];
                lane.columns += usize::from(record.get().index().index() == lane.columns);
            }
            Record::Segment(record) => {
                let (segment, flags) = (record.get(), record.get().flags());
                let lane = &mut self.lanes[place(segment.stream_id())];
                let (slot, full) = (segment.segment_id().value(), segment.is_populated());
                // A broadcast tells the segment in use, and a reply can be older than what is held.
                let (news, unknown) = (full && reply.is_none(), lane.held.is_none());
                let empty = |held: &SegmentRecord| !held.get().is_populated();
                let fills = unknown || full && lane.held.as_ref().is_some_and(empty);
                let moves = unknown && reply != Some(false);
                if !(news || [moves, fills][usize::from(slot == lane.slot)]) {
                    return false;
                }
                if full {
                    let last = lane.last.as_ref().map(|(last, _)| last.segment.get());
                    let new = last.is_some_and(|last| !last.is_same_segment(&segment));
                    let stopped = reply.is_none() && !flags.contains(SegmentFlags::ACTIVE);
                    lane.since.started |= stopped || new && flags.contains(SegmentFlags::START);
                } else {
                    met("unpopulated");
                }
                if lane.held.as_ref() != Some(&record) {
                    // A reply can come before older broadcasts, which then tell of a segment again.
                    self.known.changed();
                }
                (lane.slot, lane.held) = (slot, Some(record));
            }
        }
        false
    }

    /// The selectors of the records that the parser lacks besides the device's own.
    fn lacks(&self) -> BTreeSet<[u8; 3]> {
        let mut lacks = BTreeSet::new();
        let device = self.known.device().filter(|_| !self.known.outdated);
        let streams = device.map_or(0, |device| device.get().n_streams());
        for (id, lane) in (1..=streams).zip(&self.lanes) {
            if let Some(schema) = &lane.schema {
                let columns = lane.columns as u8..schema.columns().len() as u8;
                lacks.extend(columns.map(|index| MetadataSelector::column(id, index).encode()));
            } else {
                lacks.insert(MetadataSelector::stream(id).encode());
            }
            if lane.held.is_none() {
                lacks.insert(MetadataSelector::segment(id, lane.slot).encode());
            }
        }
        lacks
    }
}

struct World {
    now: u64,
    ignore_session: bool,
    /// The rows that complete a batch.
    target: usize,
    /// Boots of all devices.
    boots: usize,
    devices: Vec<Device>,
    wire: VecDeque<Sent>,
    /// Queries taken, with the device each is for and the answer it gave.
    asked: Vec<(usize, MetadataQuery, Option<Vec<u8>>)>,
    parser: PacketParser,
    global: u32,
    /// The generation of all devices that the last batch came out in.
    popped: u32,
    settled: bool,
}

impl World {
    fn new([layout, profiles, batch, session]: [u16; 4]) -> Self {
        let hops: [&[u8]; 3] = [&[1], &[1, 2], &[3]];
        let device = |(at, hops): (usize, &[u8])| {
            let profile = [Profile::Current, Profile::C][usize::from(profiles >> at & 1)];
            Device::new(at, hops, usize::from(layout >> (4 * at)) % 3, profile)
        };
        let (target, ignore_session) = ([1, 5, 9][usize::from(batch % 3)], session % 3 == 0);
        let mut world = Self {
            now: SECOND,
            ignore_session,
            target,
            boots: 3,
            devices: hops.into_iter().enumerate().map(device).collect(),
            wire: VecDeque::new(),
            asked: Vec::new(),
            parser: PacketParser::new(ignore_session).with_batch_rows(target),
            global: 0,
            popped: 0,
            settled: false,
        };
        for device in &world.devices {
            let beat = packet::heartbeat(device.route);
            world.parser.push_packet(checked(&beat)).unwrap();
        }
        world
    }

    /// Takes the step that `which` draws, of a device and one of its streams that `at` draws, as
    /// `much` and `more` say, and tells it if `loud`.
    fn step(&mut self, [which, at, much, more]: [u16; 4], loud: bool) {
        let words: Vec<_> = STEPS.split_whitespace().collect();
        let often = |step: &[&'static str]| vec![step[0]; step[1].parse().unwrap()];
        let steps: Vec<_> = words.chunks(2).flat_map(often).collect();
        let step = steps[usize::from(which) % steps.len()];
        let (count, now) = (usize::from(much), self.now);
        let (at, stream) = (usize::from(at % 3), usize::from(at >> 8));
        if loud {
            eprintln!("{step} device {at} stream {stream}, {much} {more}");
        }
        met(step);
        let device = &mut self.devices[at];
        let stream = stream % device.sim.streams.len();
        let bit = |at: u16| more >> at & 1 == 1;
        match step {
            "run" => self.run(1 + count % 40),
            "skip" if device.sim.started().is_some() => {
                device.sim.skip(stream, 1 + u32::from(much % 12));
            }
            "rollover" => {
                if bit(0) {
                    self.late(at, stream, bit(1));
                } else {
                    device.sim.rollover(stream);
                }
            }
            "lap" => self.lap(at, stream),
            "retune" => {
                let (rate, decimation) = ([1, 2, 5, 10][count % 4], 1 + u32::from(more % 4));
                let params = params(rate, decimation, more >> 4 & 3 > 0);
                device.sim.retune(stream, params);
            }
            "acquire" => {
                use SyncRequest::{Restart, Start, Stop};
                let request = [Restart, Stop, Start, Start][usize::from(more % 4)];
                // A device refuses to start twice.
                _ = device.sim.acquire(request, now);
                if bit(2) {
                    // The first segment is told of and its rows are lost.
                    self.run(30);
                    self.lose(ALL, LossSite::Proxy, false);
                    self.devices[at].sim.rollover(stream);
                    self.run(11);
                }
            }
            "follow" => {
                // No clock, one of another epoch, session or serial, or one that mostly went back.
                // It moves by more than a run takes, so no two segments start at the same second.
                let epoch = [Epoch::UNIX, Epoch::ZERO][usize::from(more % 8 == 1)];
                let session = SessionId::new(7 + u32::from(more % 8 == 2));
                let serial = if more % 8 == 3 { "other" } else { "clock" };
                let start = 1000 * (4000 + u32::from(much % 50) - 3 * (now / SECOND) as u32);
                let clock = Timeref::new(epoch, start, session, serial);
                device.sim.reference = clock.filter(|_| more % 8 > 0);
                if bit(4) {
                    _ = device.sim.acquire(SyncRequest::Restart, now);
                }
                self.run(40);
            }
            "reboot" => self.reboot(at, bit(0), more % 5 == 0, more % 5 == 1, count % 3),
            "link" => {
                use LinkStatus::{FailedToConnect, SensorDisconnected, SensorReconnected, Stopped};
                let down = [SensorDisconnected, FailedToConnect, Stopped];
                let status = down.get(count % 7).copied();
                self.link(at, status.unwrap_or(SensorReconnected), bit(0));
            }
            "hear" => self.hear(4 + count % 96),
            "lose" => {
                let sites = [LossSite::Device, LossSite::Proxy, LossSite::Receiver];
                let count = 1 + count % self.wire.len().max(1);
                self.lose(count, sites[usize::from(more % 3)], bit(3));
            }
            "ask" => self.ask(at, false),
            "answer" if !self.asked.is_empty() => {
                let which = count % self.asked.len();
                self.answer(which, more % 6, usize::from(more >> 3) % 9);
            }
            "reset" => {
                self.parser.reset_subtree(device.route);
                self.global += 1;
                for device in self.subtree(at) {
                    device.forget();
                    device.known.handed = None;
                }
            }
            "relearn" => {
                device.relearn();
                device.known.handed = None;
                self.parser.relearn_route(device.route);
            }
            "flush" => self.parser.flush(),
            "settle" => self.settle(),
            _ => {}
        }
        self.pop();
        (0..3).for_each(|at| self.revised(at));
    }

    fn run(&mut self, ticks: usize) {
        for _ in 0..ticks {
            self.now += TICK;
            let devices = self.devices.iter_mut();
            devices.for_each(|device| device.run(self.now, &mut self.wire));
        }
    }

    /// Rows of device `at` come out, if it streams.
    fn flow(&mut self, at: usize) {
        for _ in 0..2 {
            self.learn(at);
            self.run(11);
            self.hear(ALL);
        }
    }

    /// The records of a new segment of a stream are lost and asked for. The segment closes before
    /// the device answers if `closed`, and otherwise before the answer comes.
    fn late(&mut self, at: usize, stream: usize, closed: bool) {
        self.flow(at);
        self.devices[at].sim.rollover(stream);
        self.run(11);
        self.lose(ALL, LossSite::Device, true);
        self.ask(at, closed);
        if !closed {
            _ = self.devices[at].sim.acquire(SyncRequest::Stop, self.now);
            self.run(1);
            self.hear(ALL);
        }
        self.whole(at);
        _ = self.devices[at].sim.acquire(SyncRequest::Start, self.now);
    }

    /// A stream goes once round its ring. What is sent until it has is lost, and the records after
    /// that with it.
    fn lap(&mut self, at: usize, stream: usize) {
        self.flow(at);
        // The record of the last rows' segment comes again.
        self.run(11);
        self.lose(ALL, LossSite::Proxy, false);
        self.hear(ALL);
        for turn in 1..=RING {
            self.devices[at].sim.rollover(stream);
            // The rows left of the segment before are sent first.
            for (ticks, records) in [(1, false), (10, turn == RING)] {
                self.run(ticks);
                self.lose(ALL, LossSite::Device, records);
            }
        }
        self.hear(ALL);
    }

    /// Device `at` boots again, as one of another serial or firmware or neither. If the loss of
    /// its link is `told` it has another layout too, and if not the parser hears of its session
    /// before anything else is lost.
    fn reboot(&mut self, at: usize, told: bool, serial: bool, firmware: bool, layout: usize) {
        let told = told || self.devices[at].dark;
        self.hear(ALL);
        if told {
            self.link(at, LinkStatus::SensorDisconnected, false);
            self.link(at, LinkStatus::SensorReconnected, false);
        }
        self.boots += 1;
        let device = &mut self.devices[at];
        if told {
            device.layout = layout;
        }
        LAYOUT.set(device.layout);
        if serial {
            device.serial = self.boots;
        }
        if serial || firmware {
            device.sim.upgraded = Some(identity(device.serial, self.boots));
        }
        let session = SessionId::new(self.boots as u32);
        device.sim.reboot(session, Restart::Power, self.now);
        device.booted();
        let tells = serial || firmware || device.sim.profile == Profile::C;
        // The answers it gave before are lost.
        let asked = self.asked.iter_mut().filter(|(asked, ..)| *asked == at);
        asked.for_each(|(_, _, reply)| *reply = None);
        let heard = |record: &DeviceRecord| record.get().session() == session;
        while tells && !told && !self.devices[at].known.record.as_ref().is_some_and(heard) {
            self.run(1);
            self.hear(ALL);
        }
        if !tells && !told {
            // The heartbeat that opens the session is heard, and the record after it is lost.
            self.run(1);
            let beat = self.wire.iter().position(|(from, ..)| *from == at);
            self.hear(beat.map_or(0, |beat| beat + 1));
            self.lose(ALL, LossSite::Device, false);
            self.ask(at, false);
        }
    }

    /// Device `at` and those behind it.
    fn subtree(&mut self, at: usize) -> impl Iterator<Item = &mut Device> {
        let route = self.devices[at].route;
        let devices = self.devices.iter_mut();
        devices.filter(move |device| device.route.starts_with(&route))
    }

    /// The link to device `at` and those behind it has `status`, which a proxy tells, in the legacy
    /// form or not, after what they sent.
    fn link(&mut self, at: usize, status: LinkStatus, legacy: bool) {
        let dark = status.forgets_device();
        self.subtree(at).for_each(|device| device.dark = dark);
        // The legacy form has no code for a proxy that stopped.
        let legacy = legacy && status != LinkStatus::Stopped;
        let form = [packet::link, packet::legacy_status][usize::from(legacy)];
        let bytes = form(status, self.devices[at].route);
        self.wire.push_back((at, bytes, Cargo::Marker));
    }

    /// The wire loses what it may of its next `count` packets. A proxy loses rows and tells of
    /// them, or in `part` of those of the first stream alone. Elsewhere all are lost, or in `part`
    /// all but the rows.
    fn lose(&mut self, count: usize, site: LossSite, part: bool) {
        let proxy = site == LossSite::Proxy;
        for (nth, (at, bytes, cargo)) in std::mem::take(&mut self.wire).into_iter().enumerate() {
            match cargo {
                Cargo::Rows(rows) if nth < count && proxy && (!part || rows.at == 0) => {
                    let bytes = packet::dropped(rows.at as u8 + 1, 1, self.devices[at].route);
                    self.wire.push_back((at, bytes, Cargo::Marker));
                }
                Cargo::Rows(_) if nth < count && (proxy || !part) => {}
                Cargo::Word if nth < count && !proxy => {}
                cargo => self.wire.push_back((at, bytes, cargo)),
            }
        }
        if site == LossSite::Receiver {
            self.parser.note_dropped_packets();
            self.devices
                .iter_mut()
                .for_each(|device| device.blame(site));
        }
    }

    /// The parser hears the next `count` packets.
    fn hear(&mut self, count: usize) {
        for _ in 0..count.min(self.wire.len()) {
            let (at, bytes, cargo) = self.wire.pop_front().unwrap();
            match cargo {
                Cargo::Rows(rows) => self.rows(at, rows, checked(&bytes)),
                _ => self.word(at, checked(&bytes)),
            }
        }
    }

    fn word(&mut self, at: usize, packet: Checked<'_>) {
        let payload = packet.payload();
        let forgets = payload
            .link_status()
            .is_some_and(LinkStatus::forgets_device);
        let outcome = self.parser.push_packet(packet).unwrap();
        assert_eq!(outcome == PacketOutcome::Reset, forgets, "{outcome:?}");
        for device in self.subtree(at).filter(|_| forgets) {
            device.relearn();
            device.known.handed = None;
            device.blame(LossSite::Link);
        }
        let device = &mut self.devices[at];
        match payload {
            Payload::Heartbeat(Heartbeat::Session { session, .. }) if !self.ignore_session => {
                let known = &mut device.known;
                let held = known.device().map(|device| device.get());
                match held.map(|held| (held.session(), held.declares_protocol())) {
                    Some((held, declares)) if held != session && declares => {
                        met("outdated");
                        known.outdated = true
                    }
                    Some((held, _)) if held != session => device.relearn(),
                    _ => {}
                }
            }
            Payload::Metadata(record, _) => {
                let record = Record::new(record.kind(), record.bytes()).unwrap();
                self.global += u32::from(device.hear(record, None));
            }
            Payload::ProxyRx(ProxyRx::Dropped { stream_id, .. }) => {
                let since = &mut device.lanes[usize::from(stream_id) - 1].since;
                since.site = since.site.max(LossSite::Proxy);
            }
            _ => {}
        }
    }

    fn rows(&mut self, at: usize, mut rows: Rows, packet: Checked<'_>) {
        let Device { known, lanes, .. } = &mut self.devices[at];
        let lane = &mut lanes[rows.at];
        let last = lane.last.as_ref().map(|(last, _)| last);
        let held = lane.held.as_ref().filter(|held| held.get().is_populated());
        let same = |held: &SegmentRecord| held.get().is_same_segment(&rows.segment.get());
        let id = rows.segment.get().segment_id().value();
        let slot = |held: &SegmentRecord| held.get().segment_id().value() == id;
        if let Some(held) = held.filter(|held| slot(held) && !same(held)) {
            // Rows of a later lap of the ring whose records were all lost read as rows of the
            // segment before it in the slot unless their numbers went back, so the wire loses them.
            let last = last.filter(|last| last.segment.get().is_same_segment(&held.get()));
            if lane.since.relearned || last.is_none_or(|last| rows.first >= last.end()) {
                return;
            }
            met("numbered-back");
        }
        let named = known.held && lane.schema.is_some();
        let described = named && lane.columns == rows.schema.columns().len();
        let holds = held.is_some_and(same);
        let decoded = |column: wire::ColumnView<'_>| decodes(column.data_type());
        let odd = !rows.schema.columns().all(decoded);

        let mut copy = PacketParser::replay_from(&self.parser.checkpoint());
        let revision = self.parser.metadata_revision(packet.route());
        let parses = record_parses();
        let scanned = copy.scan_packet(packet).unwrap();
        let outcome = self.parser.push_packet(packet).unwrap();
        law(CHEAP, record_parses(), parses);
        let refused = outcome == PacketOutcome::Unsupported;
        let waits = outcome == PacketOutcome::WaitingForMetadata;
        law(REFUSED, refused, described && odd);
        law(HEARD, waits, !described || !odd && !holds);
        law(SETTLED, waits && self.settled, false);
        let count = scanned.as_ref().map_or(0, |scanned| scanned.len());
        law(SAME, count, outcome.row_count());
        let Some(scanned) = scanned else {
            if named && !holds && (lane.slot != id || lane.held.is_some()) {
                // The rows name their slot, whose record is then missing.
                (lane.slot, lane.held) = (id, None);
                let now = self.parser.metadata_revision(packet.route());
                law(REVISED, now == revision, false);
                known.changed();
            }
            return;
        };

        let record = known.record.as_ref().expect("the device is known");
        let said = format!("{:.6?}", scanned.boundary());
        let boundary = lane.boundary(&rows, record);
        law(CHANGED, &said, &format!("{:.6?}", boundary.as_ref()));
        let words = REACHED.split_whitespace();
        words.filter(|word| said.contains(word)).for_each(met);
        if said.contains("Loss") {
            met(&format!("{:?}", lane.since.site));
        }
        if said.contains("Rollover") && last.is_some_and(|last| slot(&last.segment)) {
            met("ring-came-round");
        }
        // Only a rollover that lost no rows goes on the run.
        let whole = said.contains("Rollover") && !said.contains("Loss");
        let breaks = boundary.is_some() && !whole;
        lane.runs += u32::from(breaks);
        // The first run of a stream is no break of its device.
        let moves = u32::from(breaks && last.is_some());
        (known.generation, self.global) = (known.generation + moves, self.global + moves);
        let generations = Generations {
            stream: lane.runs,
            device: known.generation,
            global: self.global,
        };
        law(STAMPED, scanned.generations(), generations);
        // A record heard since may say that the segment closed.
        if let Some(held) = held.filter(|held| same(held)) {
            rows.segment = held.clone();
        }
        let (low, high) = scanned.sample_number_bounds();
        law(TRUE, low.value()..high.value() + 1, rows.first..rows.end());
        law(TRUE, scanned.device(), record);
        let records = (rows.schema.clone(), rows.segment.clone());
        let boundary = scanned.boundary().cloned();
        let due = (rows.told(), boundary, generations, records);
        lane.due.push_back(due);

        lane.last = Some((rows, record.get().session()));
        lane.since = Since::default();
        self.pop();
    }

    /// Every batch the parser completed holds the rows due next of its stream.
    fn pop(&mut self) {
        while let Some(batch) = self.parser.pop_batch() {
            let (key, said) = (batch.stream_key(), batch.metadata());
            let mut devices = self.devices.iter_mut();
            let device = devices.find(|device| device.route == key.route).unwrap();
            let lane = &mut device.lanes[place(key.stream_id)];
            let mut due = Vec::new();
            while due.len() < batch.len() {
                let next = lane.due.pop_front().expect("rows out are due");
                let (rows, boundary, generations, (schema, segment)) = next;
                let first = batch.boundary().filter(|_| due.is_empty());
                law(ORDER, first, boundary.as_ref());
                law(ORDER, batch.generations(), generations);
                law(TRUE, said.schema(), &schema);
                law(TRUE, said.segment_record(), &segment);
                due.extend(rows);
            }
            law(TRUE, told(&batch), due);
            let popped = std::mem::replace(&mut self.popped, batch.generations().global);
            law(ORDER, popped <= self.popped, true);
            if self.target > 1 && batch.len() >= self.target {
                met("full-batch");
            }
        }
    }

    /// The client takes the query of device `at` and sends it, and the streams roll over before the
    /// device reads it if `closed`.
    fn ask(&mut self, at: usize, closed: bool) {
        self.hear(ALL);
        let device = &mut self.devices[at];
        let (route, known) = (device.route, &device.known);
        let mut queries = self.parser.take_metadata_queries_for(route);
        let outstanding = known.asked == Some(known.turns);
        let Some(query) = queries.pop() else {
            let whole = self.parser.metadata(route).is_some() && !known.outdated;
            return law(LACKING, outstanding || whole, true);
        };
        law(ONCE, (outstanding, queries.len()), (false, 0));
        law(ONCE, query.generation(), known.turns);
        let selectors = query.selectors.iter();
        let asked: BTreeSet<_> = selectors.map(|selector| selector.encode()).collect();
        let (lacks, most) = (device.lacks(), wire::MAX_METADATA_SELECTORS);
        law(LACKING, query.selectors.len(), asked.len().min(most));
        law(LACKING, asked.is_empty(), !known.held || known.outdated);
        law(LACKING, asked.is_subset(&lacks), true);
        // A stream that nothing was heard of is asked for by its stream record alone.
        let segment = u8::from(wire::MetadataType::Segment);
        let stream = |lacked: &[u8; 3]| MetadataSelector::stream(lacked[1]).encode();
        let alone = |lacked: &[u8; 3]| lacked[0] == segment && asked.contains(&stream(lacked));
        let whole = lacks.difference(&asked).all(alone);
        law(LACKING, whole || asked.len() == most, true);

        let mut request = [0; Packet::MAX_SIZE];
        let method = Method::ByName(wire::METADATA_RPC_METHOD.as_bytes());
        let id = RpcRequestId::new(1);
        let len = write_request(&mut request, id, method, &query.args()).unwrap();
        device.known.asked = Some(known.turns);
        if closed {
            let streams = 0..device.sim.streams.len();
            streams.for_each(|at| device.sim.rollover(at));
            self.run(11);
        }
        let device = &mut self.devices[at];
        device.sim.send(0, &request[..len]);
        let reply = device.collect(self.now, &mut self.wire);
        let reply = reply.filter(|_| !device.dark);
        self.asked.push((at, query, reply));
    }

    /// The client asks device `at` for what is missing and has it answered whole.
    fn learn(&mut self, at: usize) {
        self.ask(at, false);
        self.whole(at);
    }

    /// The last query of device `at` is answered whole.
    fn whole(&mut self, at: usize) {
        let last = self.asked.iter().rposition(|(asked, ..)| *asked == at);
        last.into_iter().for_each(|last| self.answer(last, 0, 0));
    }

    /// A query taken before is answered whole if `how` is 0. At 1 the answer may come again, at 2
    /// none comes and the client gives up, at 3 only its first `count` records come, and at 4 its
    /// last record is cut short, which spoils it all.
    fn answer(&mut self, which: usize, how: u16, count: usize) {
        let (at, query, reply) = self.asked[which].clone();
        if how != 1 {
            self.asked.remove(which);
        }
        let known = &mut self.devices[at].known;
        let fresh = query.generation() == known.turns;
        known.turns += u32::from(fresh);
        met(if fresh { "fresh" } else { "stale" });
        let Some(mut reply) = reply.filter(|_| how != 2) else {
            return law(ONCE, self.parser.fail_metadata_query(query), fresh);
        };
        if how == 3 {
            let records = MetadataReply::parse(&reply).unwrap().take(count);
            let head = wire::METADATA_REPLY_FRAME_HEADER;
            reply.truncate(records.map(|(_, record)| head + record.len()).sum());
        } else if how == 4 {
            reply.pop();
        }
        let first = query.selectors.is_empty();
        self.parser.apply_metadata_reply(query, &reply);
        let records = MetadataReply::parse(&reply).filter(|_| fresh);
        for (kind, record) in records.into_iter().flatten() {
            let record = Record::new(kind, record).unwrap();
            self.global += u32::from(self.devices[at].hear(record, Some(first)));
        }
    }

    /// The parser hands out the metadata of device `at`, if it has a revision to hand out.
    fn revised(&mut self, at: usize) {
        let device = &mut self.devices[at];
        let (route, known) = (device.route, &mut device.known);
        let turns = self.parser.metadata_generation(route);
        law(ONCE, turns, Some(known.turns));
        let packets = |held: &DeviceMetadataSnapshot| held.metadata_packets(route).unwrap();
        let revision = self.parser.metadata_revision(route);
        let revised = self.parser.revised_metadata(route);
        let revised = revised.map(|(first, held)| (first, packets(&held)));
        let Some(held) = self.parser.metadata(route) else {
            return law(REVISED, revised, None);
        };
        let now = packets(&held);
        let old = known.handed.replace((revision, now.clone()));
        let first = old.is_none();
        let moved = old.is_none_or(|(old, held)| {
            law(REVISED, old != revision, held != now);
            old != revision
        });
        law(REVISED, revised, moved.then_some((first, now)));
        law(REVISED, self.parser.revised_metadata(route).is_none(), true);
        let record = known.record.as_ref().map(|record| record.get().bytes());
        law(REVISED, Some(held.device().bytes()), record);
        for (lane, (_, said)) in device.lanes.iter().zip(held.streams()) {
            law(REVISED, Some(said.schema()), lane.schema.as_ref());
            law(REVISED, Some(said.segment_record()), lane.held.as_ref());
        }
    }

    /// Every link is up, every device streams and every query is answered.
    fn settle(&mut self) {
        (0..self.asked.len()).for_each(|_| self.answer(0, 2, 0));
        for at in 0..3 {
            self.link(at, LinkStatus::SensorReconnected, false);
            let sim = &mut self.devices[at].sim;
            if sim.started().is_none() {
                // One that lost its clock as it took it stages each start too late without it.
                sim.reference = Timeref::new(Epoch::UNIX, 4000, SessionId::new(7), "clock");
                _ = sim.acquire(SyncRequest::Start, self.now);
            }
        }
        // A query names the slot rows came in last, which a device that booted since refuses, and
        // all else with it, until it streams.
        let mut waits = 0..20;
        let streams = |device: &Device| device.sim.started().is_some();
        while !self.devices.iter().all(streams) && waits.next().is_some() {
            self.run(10);
        }
        // Enough for the records after a refusal, and for more columns than one query asks for.
        for _ in 0..8 {
            self.run(8);
            (0..3).for_each(|at| self.learn(at));
        }
        self.settled = true;
        self.run(12);
        (0..3).for_each(|at| self.ask(at, false));
        law(SETTLED, self.asked.len(), 0);
        self.settled = false;
        self.parser.flush();
        self.pop();
        let mut lanes = self.devices.iter().flat_map(|device| &device.lanes);
        law(SETTLED, lanes.all(|lane| lane.due.is_empty()), true);
    }
}

/// Takes the steps that `draws` draw and settles, telling each step if `loud`.
fn run(draws: &[[u16; 4]], loud: bool) {
    let mut world = World::new(draws[0]);
    for draw in &draws[1..] {
        world.step(*draw, loud);
    }
    world.settle();
}

/// Every law holds after every step, and the runs meet each law and each kind of step.
#[test]
fn a_parser_tells_what_its_devices_sent_and_asks_for_the_rest() {
    let config = ProptestConfig {
        cases: 256,
        max_shrink_time: 8_000,
        source_file: Some(file!()),
        ..ProptestConfig::default()
    };
    let draws = proptest::collection::vec(any::<[u16; 4]>(), 1..60);
    let result = TestRunner::new(config).run(&draws, |draws| {
        run(&draws, false);
        Ok(())
    });
    if let Err(TestError::Fail(why, draws)) = &result {
        eprintln!("{why}, after:");
        run(draws, true);
    }
    result.unwrap();
    let steps = STEPS.split_whitespace().step_by(2);
    let all = steps.chain(REACHED.split_whitespace()).chain(LAWS);
    let unmet: Vec<_> = MET.with_borrow(|met| all.filter(|what| !met.contains(*what)).collect());
    assert!(unmet.is_empty(), "no run met {unmet:?}");
}

/// The parser hears the records of `reply`, as a reply or each as a broadcast.
fn tell(parser: &mut PacketParser, reply: &[u8], broadcast: bool) {
    let route = DeviceRoute::root();
    if !broadcast {
        let query = parser.take_metadata_queries_for(route).pop();
        return parser.apply_metadata_reply(query.expect("a record is missing"), reply);
    }
    for (kind, record) in MetadataReply::parse(reply).unwrap() {
        parser.learn(route, Record::new(kind, record).unwrap());
    }
}

/// Samples that contradict the records of their stream are an error, however they are read, and
/// those that take the last numbers or leave room between them are not.
#[test]
fn samples_that_contradict_their_records_are_refused_as_what_they_are() {
    const LAST: u32 = (1 << 24) - 1;
    // What the parser says, the segments, columns and bytes of a sample that the stream record
    // tells, the rate, and the segment, the first number and the bytes of the samples.
    let cases = [
        ("Rows(1)", [1, 1], 4, 10, [0, LAST, 4]),
        ("Rows(2)", [1, 1], 6, 10, [0, 0, 12]),
        ("WaitingForMetadata", [2, 1], 4, 10, [1, 0, 4]),
        ("ZeroSegmentCount", [0, 1], 4, 10, [0, 0, 4]),
        ("SegmentOutOfRange", [1, 1], 4, 10, [1, 0, 4]),
        ("ColumnCount", [1, 1], 8, 10, [0, 0, 8]),
        ("ColumnsExceedSample", [1, 1], 3, 10, [0, 0, 3]),
        ("ZeroSampleSize", [1, 0], 0, 10, [0, 0, 4]),
        ("MisalignedPayload", [1, 1], 4, 10, [0, 0, 6]),
        ("SampleNumberOverflow", [1, 1], 4, 10, [0, LAST, 8]),
        ("InvalidRate", [1, 1], 4, 0, [0, 0, 4]),
    ];
    for (says, [segments, columns], size, rate, [slot, first, len]) in cases {
        let (mut stream, mut segment) = (fixtures::stream(1), fixtures::segment(1));
        (stream.n_segments, stream.n_columns, stream.sample_size) = (segments, columns, size);
        segment.sampling_rate = rate;
        // The case of a wrong count has a column more than the stream record tells.
        let columns = 0..columns + u8::from(says == "ColumnCount");
        let column = |at| wire::Metadata::Column(fixtures::column(1, at, DataType::F32));
        let mut records = vec![wire::Metadata::Device(fixtures::device())];
        records.extend(columns.map(column));
        records.push(wire::Metadata::Segment(segment));
        records.push(wire::Metadata::Stream(stream));
        let mut parser = PacketParser::new(true);
        tell(&mut parser, &fixtures::metadata_reply(&records), false);
        let (route, mut copy) = (
            DeviceRoute::root(),
            PacketParser::replay_from(&parser.checkpoint()),
        );
        let samples = packet::samples(1, slot as u8, first, &vec![0; len as usize], route);
        let outcome = parser.push_packet(checked(&samples));
        let said = format!("{outcome:?}");
        assert!(said.contains(says), "{said} for {says}");
        let outcome = outcome.map(|outcome| outcome.row_count());
        let scanned = copy.scan_packet(checked(&samples));
        let scanned = scanned.map(|rows| rows.map_or(0, |rows| rows.len()));
        assert_eq!(format!("{scanned:?}"), format!("{outcome:?}"));
    }
}

/// A record other than the one held in its place is of another device, so the parser starts over.
#[test]
fn a_record_that_contradicts_the_one_held_starts_its_device_over() {
    let mut wider = fixtures::stream(1);
    wider.n_columns = 2;
    let other = wire::Metadata::Column(fixtures::column(1, 0, DataType::U32));
    for record in [wire::Metadata::Stream(wider), other] {
        let mut parser = fixtures::parser_at(10);
        let samples = packet::samples(1, 0, 0, &[0; 4], DeviceRoute::root());
        let hear = |parser: &mut PacketParser| parser.push_packet(checked(&samples)).unwrap();
        assert_eq!(hear(&mut parser), PacketOutcome::Rows(1));
        tell(&mut parser, &fixtures::metadata_reply(&[record]), true);
        assert_eq!(hear(&mut parser), PacketOutcome::WaitingForMetadata);
        fixtures::describe(&mut parser, 10);
        assert_eq!(hear(&mut parser), PacketOutcome::Rows(1));
        let last = parser.finish().pop().unwrap();
        let initial = fixtures::boundary(Some(Change::Initial), None);
        assert_eq!(last.boundary(), Some(&initial));
        let generations = format!("{:?}", last.generations());
        assert!(
            generations.contains("stream: 2, device: 1, global: 1"),
            "{generations}"
        );
    }
}

thread_local! {
    /// The warnings this thread logged.
    static WARNINGS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

struct Capture;

impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if record.level() <= log::Level::Warn {
            WARNINGS.with_borrow_mut(|warnings| warnings.push(record.args().to_string()));
        }
    }

    fn flush(&self) {}
}

/// A record that is dropped, or kept with a U+FFFD that was sent or stands for a byte that is not
/// UTF-8, is a warning that names it and what is known to be wrong with it, once.
#[test]
fn a_record_dropped_or_repaired_is_named_in_the_log_once() {
    log::set_logger(&Capture).expect("no other test sets a logger");
    log::set_max_level(log::LevelFilter::Debug);
    let frame = |record| fixtures::metadata_reply(&[record]);
    // Text with a byte that UTF-8 never holds alone.
    let column = |stream, units| {
        let mut column = fixtures::column(stream, 0, DataType::F32);
        column.units = units;
        let bytes = frame(wire::Metadata::Column(column)).into_iter();
        let bad = |byte| if byte == b'~' { 0xB0 } else { byte };
        bytes.map(bad).collect()
    };
    let device = frame(wire::Metadata::Device(fixtures::device()));
    let mut rest = frame(wire::Metadata::Stream(fixtures::stream(1)));
    rest.extend(frame(wire::Metadata::Segment(fixtures::segment(1))));
    let above = frame(wire::Metadata::Segment(fixtures::segment(3)));
    let unparsed = vec![wire::MetadataType::Column.into(), 7, 7, 0, 0, 0x42, 0, 0, 0];
    let cases: [(Vec<u8>, &str); 5] = [
        (column(1, "~C"), "Column|stream 1 column 0|U+FFFD"),
        (column(1, "\u{FFFD}C"), "U+FFFD in its units"),
        (column(3, "~C"), "dropped|Column|stream 3|counts"),
        (above, "dropped|Segment|stream 3"),
        (unparsed, "dropped|Column|does not parse"),
    ];
    for (bytes, says) in cases {
        let mut parser = PacketParser::new(true);
        tell(&mut parser, &device, false);
        WARNINGS.take();
        (0..2).for_each(|_| tell(&mut parser, &bytes, false));
        let warnings = WARNINGS.take();
        let named = says.split('|').all(|part| warnings[0].contains(part));
        assert!(named && warnings.len() == 1, "{warnings:?} for {says}");
        assert!(!warnings[0].contains("not UTF-8"), "{warnings:?}");
        let kept = !says.contains("dropped");
        if kept {
            tell(&mut parser, &bytes, true);
        }
        tell(&mut parser, &rest, true);
        let held = parser.metadata(DeviceRoute::root());
        let units = held.map(|held| {
            let (_, said) = held.streams().next().unwrap();
            let column = said.schema().columns().next().unwrap();
            column.units().to_string()
        });
        assert_eq!(units, kept.then(|| "\u{FFFD}C".into()));
        assert_eq!(WARNINGS.take().len(), 0, "a broadcast of the same");
    }
}
