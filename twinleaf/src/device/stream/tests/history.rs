//! What two devices make, and what each reader of their stream gets of it.
//!
//! The test plays the devices and the proxy between them and the pump. It
//! keeps a plain list of the batches each device made that can be decoded,
//! and a [`Made`] says what came between a batch and the one before it. From
//! those alone [`due`] says what a reader that got some of them is told, and
//! every reader of the pump and every recording read back is held to it.
//!
//! A device switches segments as `twinleaf_device`'s segment ring does, at
//! the next whole second of its undecimated clock, and drops the group of
//! inputs the switch leaves incomplete. A segment's record goes out ahead of
//! its first packet or right after it, and then the rows of that packet are
//! lost, as rows decode only with the record of their own segment. A device
//! that declares a protocol revision stops and starts, and its records say
//! so. What a device sends while its link is down reaches no one, and it
//! describes itself again once the link is back.

use super::*;
use crate::data::{Boundary, LogFile};
use crate::device::record::{Recorder, Step as Recorded};
use crate::proto::data as wire;
use crate::proto::SegmentId;
use crate::session::tests::packets::broadcast;
use proptest::prelude::*;
use std::collections::BTreeSet;
use std::path::PathBuf;
use tempfile::NamedTempFile;

/// The segments in a device's ring, the fewest a `twinleaf_device` ring holds.
const SEGMENTS: u8 = 3;
/// The rates a device samples at in Hz, each with its decimation.
const RATES: [(u32, u32); 8] = [
    (1, 1),
    (2, 1),
    (10, 1),
    (1, 2),
    (1, 3),
    (2, 3),
    (4, 3),
    (10, 3),
];
/// When a device starts, in seconds of its clock.
const START: u32 = 1000;
/// The device at each route, and those that take its place in turn.
const SERIALS: [&str; 3] = ["SN123", "SN456", "SN789"];
/// The room in the pump's inlet, enough for all but an overflow.
const ROOM: u32 = 24;

/// A step by its name, the device it is on, and numbers that say how much.
type Step = (&'static str, usize, u32, u32);
/// The steps, each as likely as it is listed.
const STEPS: &str = "samples samples samples samples samples samples drop drop roll roll roll \
    pass pass pass rate timeref reboot stop stop start start start start outage outage outage replace count \
    overflow socket relearn beat read read read follow record";

/// The steps and cases some run has met.
static MET: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// What opened a segment. Each but a rollover stands for the rows lost
/// before it, and each stands for those listed before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Opened {
    Rollover,
    Restart,
    Rate,
    TimeRef,
    Session,
    Replaced,
}

/// Where rows were lost. The last listed of those told is blamed for all.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum Site {
    #[default]
    Device,
    Proxy,
    Receiver,
    Link,
}

/// A segment a device opened.
#[derive(Clone, Copy, Debug)]
struct Segment {
    serial: usize,
    session: u32,
    timeref: u32,
    id: u8,
    start: u32,
    rate: (u32, u32),
    /// Whether a start opened it, and not a switch.
    starts: bool,
}

/// A batch a device made that can be decoded, and what came before it.
#[derive(Debug)]
struct Made {
    segment: usize,
    first: u32,
    rows: u32,
    opened: Option<Opened>,
    /// The rows lost since the batch before.
    lost: u64,
    /// Where the pump was told they were lost, and where a recording was.
    sites: [Site; 2],
    /// The numbers of the runs of its stream and its device.
    runs: OnceLock<[u32; 2]>,
}

/// What came since the last batch a device made that can be decoded.
#[derive(Default)]
struct Since {
    lost: u64,
    /// The inputs left over in the segments that ended.
    spare: u32,
    opened: Option<Opened>,
    /// Whether the device's records were dropped to be learned again.
    relearned: bool,
    sites: [Site; 2],
}

struct Device {
    route: DeviceRoute,
    /// Whether it declares a protocol revision.
    declares: bool,
    running: bool,
    segments: Vec<Segment>,
    /// The segment whose record it sent last.
    described: Option<usize>,
    /// Whether its segment's record follows the segment's first packet.
    late: bool,
    /// The number of its next row.
    next: u32,
    since: Since,
    made: Vec<Made>,
    out: Vec<Packet>,
}

impl Device {
    fn now(&self) -> Segment {
        self.segments[self.segments.len() - 1]
    }

    /// Whether its next row is of the segment of the last batch it made.
    fn goes_on(&self) -> bool {
        let last = self.made.last().map(|made| made.segment + 1);
        self.running && last == Some(self.segments.len())
    }

    /// Sends the record of the current segment, after the others if `whole`.
    fn describe(&mut self, whole: bool) {
        let now = self.now();
        let flags = [
            (self.declares && self.running, wire::SegmentFlags::ACTIVE),
            (self.declares && now.starts, wire::SegmentFlags::START),
        ];
        let flags = flags.into_iter().filter(|(set, _)| *set);
        let records = [
            wire::Metadata::Device(wire::Device {
                session: WireSessionId::new(now.session),
                serial: SERIALS[now.serial],
                protocol: self.declares.into(),
                ..fixtures::device()
            }),
            wire::Metadata::Stream(wire::Stream {
                n_segments: SEGMENTS,
                ..fixtures::stream(1)
            }),
            wire::Metadata::Column(fixtures::column(1, 0, wire::DataType::U32)),
            wire::Metadata::Segment(wire::Segment {
                flags: flags.fold(wire::SegmentFlags::VALID, |flags, (_, flag)| flags | flag),
                segment_id: SegmentId::new(now.id),
                start_time: now.start,
                sampling_rate: now.rate.0,
                decimation: now.rate.1,
                timeref_session: WireSessionId::new(now.timeref),
                ..fixtures::segment(1)
            }),
        ];
        let records = &records[if whole { 0 } else { 3 }..];
        (self.out).extend(records.iter().map(|record| broadcast(*record, self.route)));
        self.described = Some(self.segments.len() - 1);
        self.late = false;
    }

    /// Takes `count` rows and sends them in packets of at most `most`. Each
    /// value says its batch and its place in it.
    fn take(&mut self, count: u32, most: u32) {
        for taken in (0..count).step_by(most.max(1) as usize) {
            let rows = most.min(count - taken);
            let batch = (self.made.len() as u32) << 8;
            let values: Vec<u8> = (batch..batch + rows).flat_map(u32::to_le_bytes).collect();
            let packet = Packet::samples(1, self.now().id, self.next, &values, self.route);
            self.out.push(packet.expect("a few rows fit a packet"));
            if self.described == Some(self.segments.len() - 1) {
                self.make(rows);
            } else {
                self.since.lost += u64::from(rows);
            }
            self.next += rows;
            if self.late {
                self.describe(false);
            }
        }
    }

    /// Lists the batch of the next `rows` rows. Rows in another segment than
    /// the batch before, with the records learned again between them, may be
    /// of a restart no one saw.
    fn make(&mut self, rows: u32) {
        let (since, segment) = (std::mem::take(&mut self.since), self.segments.len() - 1);
        let moved = (self.made.last()).is_some_and(|last| last.segment != segment);
        let unseen = (since.relearned && moved).then_some(Opened::Restart);
        let opened = match self.made.is_empty() {
            true => Some(Opened::Replaced),
            false => since.opened.max(unseen),
        };
        // Any change but a rollover stands for the rows lost before it.
        let lost = match opened > Some(Opened::Rollover) {
            true => 0,
            false => since.lost + u64::from(since.spare / self.now().rate.1),
        };
        self.made.push(Made {
            segment,
            first: self.next,
            rows,
            opened,
            lost,
            sites: since.sites,
            runs: OnceLock::new(),
        });
    }

    /// Goes past `rows` rows no one gets, if it is running.
    fn lose(&mut self, rows: u32) {
        let rows = if self.running { rows } else { 0 };
        self.next += rows;
        self.since.lost += u64::from(rows);
    }

    fn blame(&mut self, site: Site) {
        let [live, recorded] = &mut self.since.sites;
        *live = site.max(*live);
        // A recorder's tap marks no gap in the pump's inlet.
        *recorded = [site, Site::Device][usize::from(site == Site::Receiver)].max(*recorded);
    }

    /// Returns when the segment can end, at the first whole second at or after
    /// the end of its last row and `within` more inputs, in seconds from its
    /// start, and the rows left in it.
    fn end(&self, within: u32) -> (u32, u32) {
        let (rate, decimation) = self.now().rate;
        let seconds = (self.next * decimation + within % decimation).div_ceil(rate);
        (seconds, seconds * rate / decimation - self.next)
    }

    /// Opens a segment `seconds` into the current one, changed by `with`. The
    /// record of the current one goes out first, if it is late.
    fn open(&mut self, opened: Opened, seconds: u32, with: impl FnOnce(&mut Segment)) {
        if self.late {
            self.describe(false);
        }
        let now = self.now();
        let mut segment = Segment {
            id: (now.id + 1) % SEGMENTS,
            start: now.start + seconds,
            starts: !matches!(opened, Opened::Rollover | Opened::Rate | Opened::TimeRef),
            ..now
        };
        with(&mut segment);
        self.since.spare += seconds * now.rate.0 % now.rate.1;
        self.since.opened = self.since.opened.max(Some(opened));
        self.segments.push(segment);
        self.next = 0;
    }

    /// Sends the record of a segment it opened, or leaves it for later. The
    /// parser has no other sign that the slot described last moved on, so the
    /// record of a segment there is not late.
    fn announce(&mut self, late: bool) {
        let slot = self.described.map(|at| self.segments[at].id);
        self.late = late && slot != Some(self.now().id);
        if !self.late {
            self.describe(false);
        }
    }

    /// Its link was down while it went past `lost` rows and may have opened a
    /// segment, and is back.
    fn relink(&mut self, lost: u32, opens: bool) {
        self.late = false;
        self.lose(lost);
        let (seconds, rows) = self.end(0);
        if opens && !self.running {
            self.open(Opened::Restart, seconds, |_| {});
            self.running = true;
        } else if opens && self.next > 0 {
            self.lose(rows);
            self.open(Opened::Rollover, seconds, |_| {});
        }
        self.since.relearned = true;
        self.blame(Site::Link);
        self.describe(true);
    }

    /// Fills its segment with `rows` rows, or loses them.
    fn fill(&mut self, rows: u32, loses: bool) {
        match loses {
            true => self.lose(rows),
            false => self.take(rows, rows),
        }
    }

    /// Takes a step of its own. Returns `false` if it cannot take it now. A
    /// segment holds a row or a lost one before a step ends it. The rate of the
    /// last batch is not one to go to, as a rate that is back with the other
    /// unseen tells as rows lost at that rate.
    fn step(&mut self, step: &str, x: u32, y: u32) -> bool {
        let (now, ends) = (self.now(), self.running && self.next > 0);
        let ((seconds, rows), (whole, _)) = (self.end(x), self.end(0));
        let was = (self.made.last()).map(|made| self.segments[made.segment].rate);
        match step {
            "samples" if self.running => self.take(x % 6 + 1, y % 3 + 1),
            "drop" if self.running => self.lose(x % 3 + 1),
            "roll" if ends => {
                self.fill(rows, y & 16 > 0);
                self.open(Opened::Rollover, seconds, |_| {});
                self.announce(y & 1 > 0);
            }
            "rate" if ends && ![Some(now.rate), was].contains(&Some(RATES[y as usize % 8])) => {
                self.fill(rows, y & 16 > 0);
                let rate = RATES[y as usize % 8];
                self.open(Opened::Rate, seconds, |new| new.rate = rate);
                self.describe(false);
            }
            "timeref" if ends => {
                self.fill(rows, y & 16 > 0);
                self.open(Opened::TimeRef, seconds, |new| {
                    (new.start, new.timeref) = (new.start + y % 10 - 7, new.timeref + 1);
                });
                self.describe(false);
            }
            "reboot" if self.next > 0 => {
                // One that declares no revision keeps no time across it.
                let (opened, start) = match self.declares {
                    true => (Opened::Restart, now.start + whole + 10),
                    false => (Opened::Session, START),
                };
                self.open(opened, 0, |new| {
                    (new.id, new.session, new.start) = (0, now.session + 1, start);
                });
                self.running = true;
                (self.out).push(Packet::heartbeat_session(now.session + 1, self.route));
                self.describe(true);
            }
            "stop" if ends && self.declares => {
                self.take(y % 3, 3);
                self.running = false;
                // A segment that published nothing never sends its record.
                if !std::mem::take(&mut self.late) {
                    self.describe(false);
                }
            }
            "start" if !self.running => {
                self.open(Opened::Restart, whole + x % 3, |_| {});
                self.running = true;
                self.announce(y & 1 > 0);
            }
            // Segments that give no rows go by, each opened by a start or a
            // switch, and each with its record sent or not.
            "pass" if ends => {
                for bits in (0..=y % 3).map(|at| x >> (2 * at)) {
                    let late = bits >> 1 & 1;
                    if bits & 1 == 0 || !self.step("stop", 0, 0) {
                        self.step("roll", 0, 16 + late);
                    }
                    self.step("start", 0, late);
                    self.step("drop", 0, 0);
                }
            }
            "beat" => (self.out).push(Packet::heartbeat_session(now.session, self.route)),
            _ => return false,
        }
        true
    }
}

/// What a reader is told next to the batch `made[at]` of `device`, when it
/// got `last` before it and every batch from `from` until it went by.
fn due(
    device: &Device,
    last: Option<usize>,
    from: usize,
    at: usize,
    recorded: usize,
) -> Option<Boundary> {
    let (passed, now) = (&device.made[from..=at], &device.made[at]);
    let was = last.map(|last| &device.made[last]);
    let [old, new] = [was.unwrap_or(now), now].map(|made| device.segments[made.segment]);
    let [old_id, new_id] = [old, new].map(|of| SegmentId::new(of.id));
    let opened = passed.iter().filter_map(|made| made.opened).max();
    let change = match opened {
        _ if was.is_none() => Some(Change::Initial),
        None => None,
        Some(Opened::Rollover) => Some(Change::SegmentRollover { old_id, new_id }),
        Some(Opened::Restart) => Some(Change::Restarted { old_id, new_id }),
        Some(Opened::Rate) => {
            let hz = |of: Segment| f64::from(of.rate.0) / f64::from(of.rate.1);
            let (old_rate, new_rate) = (hz(old), hz(new));
            Some(Change::RateChanged { old_rate, new_rate })
        }
        Some(Opened::TimeRef) => Some(Change::TimeRefSessionChanged {
            old: WireSessionId::new(old.timeref),
            new: WireSessionId::new(new.timeref),
        }),
        Some(Opened::Session) => Some(Change::SessionChanged {
            old: WireSessionId::new(old.session),
            new: WireSessionId::new(new.session),
        }),
        Some(Opened::Replaced) => Some(Change::Initial),
    };
    let missed = device.made[from..at].iter();
    let missed: u64 = missed.map(|made| u64::from(made.rows)).sum();
    let lost = |site| -> u64 {
        let there = passed.iter().filter(|made| made.sites[recorded] == site);
        there.map(|made| made.lost).sum()
    };
    let [proxy, receiver, link] = [Site::Proxy, Site::Receiver, Site::Link].map(lost);
    let all = missed + lost(Site::Device) + proxy + receiver + link;
    // A reader starts at its first batch, and lost what it missed before it.
    let loss = (all > 0 && (was.is_some() || at > from)).then(|| {
        let goes_on = change.is_none() || opened == Some(Opened::Rollover);
        let expected = was.filter(|_| goes_on).map(|was| was.first + was.rows);
        let (expected, missed_batches) = (expected.map(SampleNumber::new), (at - from) as u64);
        fixtures::loss(
            all,
            expected,
            missed_batches,
            missed + receiver,
            link,
            proxy,
        )
    });
    if last.is_some() {
        let mut met = lock(&MET);
        met.insert(format!("{opened:?} after misses {}", at > from));
        if loss.is_some() {
            met.insert(format!("loss at {:?}", now.sites[recorded]));
        }
    }
    (change.is_some() || loss.is_some()).then(|| fixtures::boundary(change, loss))
}

/// What a reader of the pump or of a recording got of what the devices made.
struct Got {
    scope: Scope,
    /// 1 for a reader of a recording.
    recorded: usize,
    /// The batch it got last of each device, and the one it is due next.
    last: [Option<usize>; 2],
    next: [usize; 2],
    /// The batches that went by it, and those the gaps it was told of count.
    missed: usize,
    gaps: u64,
}

impl Got {
    fn new(scope: Scope, recorded: usize, devices: &[Device; 2]) -> Got {
        Got {
            scope,
            recorded,
            last: [None; 2],
            next: devices.each_ref().map(|device| device.made.len()),
            missed: 0,
            gaps: 0,
        }
    }

    /// The batches that went by it, with those made since its last.
    fn passed(&self, devices: &[Device; 2]) -> u64 {
        let covered = devices.iter().zip(self.next);
        let covered = covered.filter(|(device, _)| self.scope.covers(device.route));
        let since = covered.map(|(device, next)| device.made.len() - next);
        (self.missed + since.sum::<usize>()) as u64
    }

    /// Takes up to `count` batches of `items`.
    fn read(&mut self, items: &Receiver<SampleBatch>, count: usize, devices: &[Device; 2]) {
        for _ in 0..count {
            match items.try_recv() {
                Ok(Some(batch)) => self.check(&batch, devices),
                Ok(None) => return,
                Err(RecvError::Lagged(missed)) => self.gaps += missed,
                Err(ended) => panic!("the reader ended, as {ended}"),
            }
        }
    }

    /// Checks that `batch` is one its device made, whole and at its time,
    /// with what came between it and the last batch got.
    fn check(&mut self, batch: &SampleBatch, devices: &[Device; 2]) {
        let of = (devices.iter()).position(|device| device.route == batch.route());
        let of = of.expect("a batch of one of the devices");
        assert!(self.scope.covers(batch.route()));
        let (device, values) = (&devices[of], batch.columns()[0].to_f64());
        let (last, from, at) = (self.last[of], self.next[of], values[0] as usize >> 8);
        assert!(
            from <= at && at < device.made.len(),
            "{at} came after {last:?}"
        );
        let made = &device.made[at];
        let segment = &device.segments[made.segment];
        let period = f64::from(segment.rate.1) / f64::from(segment.rate.0);
        let rows = (0..made.rows).map(|row| {
            let (value, number) = (f64::from((at as u32) << 8 | row), made.first + row);
            let time = f64::from(segment.start) + period * f64::from(number + 1);
            (value, (time, SampleNumber::new(number)))
        });
        let times =
            (batch.timestamps().iter().copied()).zip(batch.sample_numbers().iter().copied());
        assert!(
            values.iter().copied().zip(times).eq(rows),
            "batch {at} is whole"
        );
        let named = batch.metadata().device();
        let (session, serial) = (named.session().value(), named.serial());
        assert_eq!(
            (session, serial),
            (segment.session, SERIALS[segment.serial])
        );

        let due = due(device, last, from, at, self.recorded);
        assert_eq!(batch.boundary(), due.as_ref(), "batch {at} after {last:?}");
        self.missed += at - from;
        assert!(
            self.gaps >= self.missed as u64,
            "a gap goes ahead of a batch"
        );
        (self.last[of], self.next[of]) = (Some(at), at + 1);
        if self.recorded == 0 {
            // Every reader gets the run numbers the parser gave, new ones
            // where the batches do not go on.
            let runs = batch.generations();
            let runs = [runs.stream, runs.device];
            assert_eq!(*made.runs.get_or_init(|| runs), runs);
            let before = at.checked_sub(1).and_then(|at| device.made[at].runs.get());
            let breaks = made.opened > Some(Opened::Rollover) || made.lost > 0;
            let moved = before.map(|before| [0, 1].map(|of| before[of] != runs[of]));
            assert!(
                moved.is_none_or(|moved| moved == [breaks; 2]),
                "{moved:?} at {at}"
            );
        }
    }
}

/// The devices, the proxy, the pump, and those that take from it. The proxy
/// tells the pump of a device's metadata ahead of the packet that changed it.
struct World {
    devices: [Device; 2],
    /// What the proxy learned of the devices.
    hub: PacketParser,
    inlet: Lane<Received>,
    proxy: TestProxy,
    /// Every watch the pump asked for, the last of each being live.
    watches: BTreeMap<u16, Watch>,
    stream: Arc<Stream>,
    presence: Receiver<Presence>,
    /// What each raw tap is due, one of everything and one of the child.
    wire: Vec<Packet>,
    taps: [Receiver<Packet>; 2],
    /// A reader that keeps up, one with little room, and one that comes late.
    readers: [(Receiver<SampleBatch>, Got); 3],
    recordings: Vec<(Recorder<NamedTempFile>, PathBuf, Got)>,
}

impl World {
    fn new(devices: [(bool, usize); 2], scope: Scope, room: usize) -> World {
        let device = |route: &str, (declares, rate): (bool, usize)| Device {
            route: route.parse().unwrap(),
            declares,
            running: true,
            segments: vec![Segment {
                serial: 0,
                session: 1,
                timeref: 7,
                id: 0,
                start: START,
                rate: RATES[rate],
                starts: true,
            }],
            described: None,
            late: false,
            next: 0,
            since: Since::default(),
            made: Vec::new(),
            out: Vec::new(),
        };
        let devices = [device("/", devices[0]), device("/1", devices[1])];
        let (session, proxy) = Session::test_pair_on(&Supervisor::current());
        let (inlet, received) = Lane::new(ROOM as usize);
        let (taps, tapped) = mpsc::unbounded_channel();
        let (root, store) = (Handle::root(session), Arc::default());
        let pump = Pump::new(&root, received, Arc::clone(&store), tapped);
        crate::chan::spawn(pump.run());
        let pump = OnceLock::from(taps);
        let stream = Arc::new(Stream { root, store, pump });
        let (sink, small) = Sink::batches(room, scope);
        let _ = stream.pump().send(Tap::Batches(sink));
        let readers = [stream.batches(scope), small, stream.batches(scope)];
        World {
            readers: readers.map(|items| (items, Got::new(scope, 0, &devices))),
            hub: PacketParser::new(false),
            inlet,
            proxy,
            watches: BTreeMap::new(),
            presence: stream.state(devices[1].route, PRESENCE),
            wire: Vec::new(),
            taps: [stream.packets(everything()), stream.packets(exactly("/1"))],
            recordings: Vec::new(),
            stream,
            devices,
        }
    }

    /// Sends `update` to the watch `of` the pump holds, if it holds one.
    fn update(&mut self, of: Watch, update: &Update) {
        let live = self.watches.iter().rfind(|(_, watch)| **watch == of);
        let parts = live.map(|(id, _)| crate::session::parts(*id, update));
        for part in parts.into_iter().flatten() {
            self.inlet.send_always(Received::Packet(part));
        }
    }

    /// Hands the pump `packet` of a device, after what it changed of the
    /// proxy's word of its metadata.
    fn relay(&mut self, packet: Packet) {
        let route = packet.route();
        if packet.link_status().is_some() {
            self.hub.reset_subtree(route);
            for below in [0, 1].map(|of| self.devices[of].route) {
                if below.starts_with(&route) {
                    self.update(device(below), &Update::Metadata(Some(Vec::new())));
                }
            }
        } else if !packet.is_data() {
            self.hub.push_packet(&packet).expect("a packet of a device");
            if let Some((_, snapshot)) = self.hub.revised_metadata(route) {
                let update = Update::metadata(&MetadataState::Ready(snapshot));
                self.update(device(route), &update.unwrap());
            }
        }
        self.wire.push(packet.clone());
        self.inlet.push(Received::Packet(packet));
    }

    /// Runs the pump until it waits, answering each watch it asks for with
    /// what the proxy holds.
    async fn settle(&mut self) {
        loop {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if self.proxy.sent.is_empty() {
                return;
            }
            let (id, watch) = watch_request(&self.proxy);
            let again = self.watches.insert(id, watch);
            assert_eq!(again, None, "each watch has an id of its own");
            if watch.table {
                continue;
            }
            let routes = self.devices.each_ref().map(|device| device.route);
            self.update(watch, &Update::Presence(Ok(None), None, None));
            self.update(watch, &routes_update(&routes));
            self.describe(watch.route);
        }
    }

    /// Sends the metadata the proxy holds of the device at `route`, if any.
    fn describe(&mut self, route: DeviceRoute) {
        if let Some(snapshot) = self.hub.metadata(route) {
            let update = Update::metadata(&MetadataState::Ready(snapshot));
            self.update(device(route), &update.unwrap());
        }
    }

    async fn take(&mut self, (step, of, x, y): Step) {
        let scope = self.readers[0].1.scope;
        let device = &mut self.devices[of];
        let mut taken = true;
        match step {
            // The status of a link the readers do not cover reaches no parser.
            "outage" | "replace" if scope.covers(device.route) => {
                let lost = Packet::link(LinkStatus::SensorDisconnected);
                self.relay(lost.with_route(self.devices[of].route));
                let device = &mut self.devices[of];
                let now = device.now();
                if step == "outage" {
                    device.relink(x % 3, y & 1 > 0);
                } else if device.next > 0 && now.serial + 1 < SERIALS.len() {
                    device.late = false;
                    device.open(Opened::Replaced, 0, |new| {
                        (new.id, new.serial, new.start) = (0, now.serial + 1, START);
                    });
                    device.running = true;
                    device.describe(true);
                } else {
                    device.relink(0, false);
                }
                for below in &mut self.devices[of + 1..] {
                    below.relink(0, false);
                }
            }
            // The proxy counts what it dropped of one stream, maybe another.
            "count" => {
                let stream = 1 + (y % 3 / 2) as u8;
                device.lose(x % 3 + 1);
                let count = Packet::dropped(stream, x % 3 + 1).with_route(device.route);
                device.out.push(count);
                if stream == 1 {
                    device.blame(Site::Proxy);
                }
            }
            // The inlet has room for the first packets of these, and the gap
            // of the others waits for the next packet.
            "overflow" if device.running && !device.late => {
                device.take(ROOM, 1);
                let (now, next, route) = (device.now(), device.next, device.route);
                device.lose(x % 3 + 1);
                (std::mem::take(&mut device.out).into_iter()).for_each(|packet| self.relay(packet));
                for number in next..=next + x % 3 {
                    let packet = Packet::samples(1, now.id, number, &[0; 4], route);
                    self.inlet.push(Received::Packet(packet.unwrap()));
                }
                (self.devices.iter_mut()).for_each(|device| device.blame(Site::Receiver));
                self.settle().await;
                self.relay(Packet::heartbeat(route));
            }
            "socket" => {
                for device in &mut self.devices {
                    device.lose(x % 3);
                    device.since.relearned = true;
                    device.blame(Site::Link);
                }
                self.inlet.send_always(Received::SocketLost);
                self.wire.push(Packet::link(LinkStatus::SensorDisconnected));
                tokio::time::sleep(Duration::from_millis(1)).await;
                let cause = Some(LostCause::ProxyLost);
                let presence = self.presence.try_recv().unwrap().unwrap();
                assert!(matches!(presence, Presence::Lost { cause: why, .. } if why == cause));
            }
            // The proxy learns one device again, and no other. A recording
            // is not told, so the next rows are of the segment of the last.
            "relearn" if device.goes_on() => {
                let route = device.route;
                self.update(super::device(route), &Update::Metadata(Some(Vec::new())));
                self.describe(route);
                self.devices[of].take(1, 1);
            }
            "read" => self.read(1, x as usize % 4 + 1),
            "follow" => {
                let scope = [scope, exactly("/1")][x as usize % 2];
                let got = Got::new(scope, 0, &self.devices);
                self.readers[2] = (self.stream.batches(scope), got);
            }
            "record" if self.recordings.len() < 2 => {
                let file = NamedTempFile::new().unwrap();
                let path = file.path().to_path_buf();
                let recorder = Recorder::of(self.stream.recorded(everything()), file);
                let got = Got::new(everything(), 1, &self.devices);
                self.recordings.push((recorder, path, got));
            }
            _ => taken = device.step(step, x, y),
        }
        if taken {
            lock(&MET).insert(step.to_string());
        }
        for of in [0, 1] {
            let out = std::mem::take(&mut self.devices[of].out);
            out.into_iter().for_each(|packet| self.relay(packet));
        }
        self.settle().await;
        self.check();
    }

    /// Reads up to `count` batches as the reader `at` does.
    fn read(&mut self, at: usize, count: usize) {
        let (items, got) = &mut self.readers[at];
        got.read(items, count, &self.devices);
    }

    /// Holds the taps, and the readers with room for it, to all that came.
    fn check(&mut self) {
        let wire = std::mem::take(&mut self.wire);
        let bytes = |packet: &Packet| packet.as_bytes().to_vec();
        for (tap, all) in self.taps.iter().zip([true, false]) {
            let heard = std::iter::from_fn(|| tap.try_recv().unwrap());
            let due = wire.iter().filter(|packet| {
                all || packet.route() == self.devices[1].route || packet.link_status().is_some()
            });
            assert!(heard.map(|packet| bytes(&packet)).eq(due.map(bytes)));
        }
        for at in [0, 2] {
            self.read(at, usize::MAX);
            let got = &self.readers[at].1;
            assert_eq!((got.passed(&self.devices), got.gaps), (0, 0));
        }
        for (recorder, ..) in &mut self.recordings {
            let step = recorder.step(Some(Instant::now()));
            assert_eq!(step.unwrap(), Recorded::Deadline);
        }
        while self.presence.try_recv().unwrap().is_some() {}
    }

    /// Holds the reader with little room to be told what it still lacks once
    /// it caught up, and each recording read back to be whole.
    async fn end(mut self) {
        self.read(1, usize::MAX);
        self.take(("beat", 1, 0, 0)).await;
        self.read(1, usize::MAX);
        let got = &self.readers[1].1;
        assert_eq!(got.gaps, got.passed(&self.devices));

        for (recorder, path, got) in &mut self.recordings {
            assert_eq!(recorder.bytes_written(), path.metadata().unwrap().len());
            let kept = self.devices.iter().zip(got.next);
            let kept = kept.flat_map(|(device, from)| device.made[from..].iter().skip(1));
            assert_eq!(
                recorder.samples_lost(),
                kept.map(|made| made.lost).sum::<u64>()
            );
            let log = LogFile::open(path).unwrap();
            for batch in log.scan(false).batches(1) {
                got.check(&batch.expect("a recording decodes"), &self.devices);
            }
            assert_eq!(got.passed(&self.devices), 0, "a recording holds every row");
        }
    }
}

/// Whatever the devices make and lose, each reader gets it as they made it.
/// It is told of every change and of every row lost, once and in its place,
/// and where the row was lost. Some run meets each step and case.
#[test]
fn a_reader_gets_what_the_devices_made() {
    let step = prop::sample::select(STEPS.split(' ').collect::<Vec<_>>());
    let steps = prop::collection::vec((step, 0..2usize, 0..64u32, 0..64u32), 1..60);
    let device = (any::<bool>(), 0..RATES.len());
    let case = ([device.clone(), device], any::<bool>(), 1..=3usize, steps);
    proptest!(|((devices, wide, room, steps) in case)| paused(async {
        let scope = if wide { everything() } else { exactly("/1") };
        let mut world = World::new(devices, scope, room);
        // Rows sent before the devices are described never decode.
        for device in &mut world.devices {
            device.take(1, 1);
            device.describe(true);
        }
        world.take(("record", 0, 0, 0)).await;
        for step in steps {
            world.take(step).await;
        }
        world.end().await;
    }));
    let met = lock(&MET);
    assert_eq!(met.len(), 37, "only these were met: {met:#?}");
}
