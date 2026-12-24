//! What a device stores across saves, resets, loads, autosaves and boots of either of two
//! firmwares: what the flash holds and what each boot restores is what the device's laws say.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;

use twinleaf_proto::log::LogLevel;
use twinleaf_proto::packet::{PacketView, Payload};
use twinleaf_proto::rpc::{Method, RpcError};
use twinleaf_proto::SessionId;

use super::conf;
use crate::data::DataStream;
use crate::device::tests::{asking, identity, table, BOOT, PASSWORD};
use crate::device::{Entries, Restart, AUTOSAVE_INTERVAL, IMAGE_MAX};
use crate::rpc::{put, Access, Kind, Reply, Role, RpcSpec, Scalar};
use crate::sim::steps::{drawn, seeds, Taken};
use crate::sim::{self, Link, Sim};

crate::plan! {
    /// A part inside a stored total, and a gain no boot keeps.
    pub struct Pair as "pair" hold {
        /// The whole.
        request total: u32 = 10, 0..=100, persistent;
        /// The part.
        request part: u32 = 4, 0..=100, persistent;
        /// A gain no boot keeps.
        request gain: u32 = 1, 0..=100;
        room = total.checked_sub(part).ok_or(PAIR)?;
        /// What the part leaves.
        view left as "room": u32 = room;
        /// The part, doubled; a write moves the part.
        view twice as "twice": u32 = 2 * part, put part = |twice| twice / 2;
        /// Puts the part back.
        action rewind resets part;
    }
}

crate::plan! {
    /// [`Pair`] under a stricter rule.
    pub struct Tight as "pair" hold {
        /// The whole.
        request total: u32 = 10, 0..=100, persistent;
        /// The part.
        request part: u32 = 4, 0..=100, persistent;
        /// A gain no boot keeps.
        request gain: u32 = 1, 0..=100;
        room = total.checked_sub(2 * part).ok_or(TIGHT)?;
        /// What twice the part leaves.
        view left as "room": u32 = room;
        /// The part, doubled; a write moves the part.
        view twice as "twice": u32 = 2 * part, put part = |twice| twice / 2;
        /// Puts the part back.
        action rewind resets part;
    }
}

crate::plan! {
    /// A stored offset, refused past fifty.
    pub struct Trim as "trim" refuse {
        const most: u32 = 50;
        /// The offset.
        request offset: u32 = 0, 0..=100, persistent;
        rest = most.checked_sub(offset).ok_or(TRIM)?;
        /// What the offset leaves.
        view left as "rest": u32 = rest;
    }
}

crate::plan! {
    /// [`Trim`] refused past twenty.
    pub struct Narrow as "trim" refuse {
        const most: u32 = 20;
        /// The offset.
        request offset: u32 = 0, 0..=100, persistent;
        rest = most.checked_sub(offset).ok_or(NARROW)?;
        /// What the offset leaves.
        view left as "rest": u32 = rest;
    }
}

crate::plan! {
    /// A level only the looser firmware knows.
    pub struct Extra {
        /// The level.
        request level as "extra.level": u32 = 0, persistent;
    }
}

/// What each rule refuses with.
const PAIR: &str = "the part exceeds the total";
const TIGHT: &str = "twice the part exceeds the total";
const TRIM: &str = "the offset exceeds fifty";
const NARROW: &str = "the offset exceeds twenty";

/// A stored value as wide as an image entry takes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Blob([u8; 250]);

impl Scalar for Blob {
    const KIND: Kind = Kind::Bytes(250);

    fn decode(args: &[u8]) -> Result<Self, RpcError> {
        args.try_into().map(Self).map_err(|_| RpcError::ArgsSize)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        put(out, &self.0)
    }
}

crate::plan! {
    /// Blobs a save of has no room for.
    pub struct Bulk as "bulk" refuse {
        /// The first.
        request a: Blob = Blob([0; 250]), persistent;
        /// The second.
        request b: Blob = Blob([0; 250]), persistent;
        /// The third.
        request c: Blob = Blob([0; 250]), persistent;
        /// The fourth.
        request d: Blob = Blob([0; 250]), persistent;
    }
}

crate::settings! {
    /// The firmware that knows `extra.level`, under the looser rules.
    pub struct Loose {
        /// The pair.
        pair: Pair = Pair::new(),
        /// The offset.
        trim: Trim = Trim::new(),
        /// A level only this firmware knows.
        extra: Extra = Extra::new(),
        /// The blobs.
        bulk: Bulk = Bulk::new(),
    }
}

crate::settings! {
    /// The firmware that lacks `extra.level`, under the stricter rules.
    pub struct Strict {
        /// The pair.
        pair: Tight = Tight::new(),
        /// The offset.
        trim: Narrow = Narrow::new(),
        /// The blobs.
        bulk: Bulk = Bulk::new(),
    }
}

/// Values by name, as a device reads them back or an image stores them.
type Values = BTreeMap<String, Vec<u8>>;

/// The standard settings every save stores.
const STANDARD_STORED: [&str; 3] = [
    "dev.autostart",
    "sync.delay",
    "dev.metadata.broadcast.period",
];

/// The blobs of [`Bulk`].
const BULK: [&str; 4] = ["bulk.a", "bulk.b", "bulk.c", "bulk.d"];

/// The group `name` is stored with: the standard settings, a plan's prefix, or itself alone.
fn leaf(name: &str) -> &str {
    match STANDARD_STORED.contains(&name) {
        true => "standard",
        false => ["pair", "trim", "bulk"]
            .into_iter()
            .find(|group| {
                name.strip_prefix(group)
                    .is_some_and(|rest| rest.starts_with('.'))
            })
            .unwrap_or(name),
    }
}

/// Whether `table` stores `name` when it moves.
fn persistent(table: &[RpcSpec], name: &str) -> bool {
    table
        .iter()
        .any(|spec| spec.name == name && spec.access.contains(Access::PERSISTENT))
}

impl sim::Board<4> for Loose {
    fn streams(&self) -> Vec<DataStream<4>> {
        Vec::new()
    }
}

impl sim::Board<4> for Strict {
    fn streams(&self) -> Vec<DataStream<4>> {
        Vec::new()
    }
}

/// A board of either firmware, as the steps drive it.
trait Booted {
    /// Every packet its host hears once it has sent each of `asks`, the clock moving on from `now`
    /// while the flash works.
    fn run(&mut self, asks: &[Vec<u8>], now: &mut u64) -> Vec<Vec<u8>>;
    /// What its flash holds, and how many images it has stored.
    fn flash(&self) -> (Option<Entries>, usize);
    /// Whether its flash refuses the next image a save hands it.
    fn refusing(&mut self) -> &mut bool;
    /// When its device next wakes.
    fn deadline(&self) -> u64;
}

impl<B: sim::Board<4>> Booted for Sim<B, 4> {
    fn run(&mut self, asks: &[Vec<u8>], now: &mut u64) -> Vec<Vec<u8>> {
        asks.iter().for_each(|packet| self.send(0, packet));
        let mut heard = Vec::new();
        loop {
            assert_eq!(self.run(*now), None, "an entry answers every request here");
            match self.collect(0) {
                Some(packet) => heard.push(packet),
                None if self.busy() => *now += 1,
                None => return heard,
            }
        }
    }

    fn flash(&self) -> (Option<Entries>, usize) {
        (self.stored.clone(), self.writes)
    }

    fn refusing(&mut self) -> &mut bool {
        &mut self.refusing
    }

    fn deadline(&self) -> u64 {
        let (due, device) = (self.device().autosave_due(), self.device());
        due.map_or(device.deadline(), |due| due.min(device.deadline()))
    }
}

/// Which firmware a device boots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Firm {
    Loose,
    Strict,
}

impl Firm {
    fn table(self) -> &'static [RpcSpec] {
        static TABLES: OnceLock<[&[RpcSpec]; 2]> = OnceLock::new();
        TABLES.get_or_init(|| [table(Loose::new()), table(Strict::new())])[self as usize]
    }

    /// Its board powered on at `now`, its flash holding `stored`.
    fn boot(self, stored: Option<Entries>, now: u64) -> Box<dyn Booted> {
        fn booted<B: sim::Board<4>>(
            fresh: fn() -> B,
            table: &'static [RpcSpec],
            stored: Option<Entries>,
            now: u64,
        ) -> Box<dyn Booted> {
            let (session, links) = (SessionId::new(1), [Link::Uart]);
            let mut sim = Sim::new(identity(), session, table, fresh, PASSWORD, now, links);
            sim.stored = stored;
            sim.reboot(session, Restart::Power, now);
            Box::new(sim)
        }
        match self {
            Self::Loose => booted(Loose::new, self.table(), stored, now),
            Self::Strict => booted(Strict::new, self.table(), stored, now),
        }
    }

    /// What a boot starts from, before it restores anything.
    fn defaults(self) -> &'static Values {
        static DEFAULTS: [OnceLock<Values>; 2] = [const { OnceLock::new() }; 2];
        DEFAULTS[self as usize].get_or_init(|| World::boot(self, None, BOOT).running)
    }

    /// `values` as a restore of `stored` leaves them, each group whose rule refuses them at its
    /// defaults, and each such group with what its rule refuses.
    fn restored(
        self,
        mut values: Values,
        stored: &Values,
    ) -> (Values, Vec<(&'static str, &'static str)>) {
        for (name, value) in &mut values {
            *value = stored.get(name).unwrap_or(value).clone();
        }
        let [total, part, offset] = ["pair.total", "pair.part", "trim.offset"]
            .map(|name| u32::from_le_bytes(values[name][..].try_into().unwrap()));
        let rules = match self {
            Self::Loose => [("pair", part > total, PAIR), ("trim", offset > 50, TRIM)],
            Self::Strict => [
                ("pair", 2 * part > total, TIGHT),
                ("trim", offset > 20, NARROW),
            ],
        };
        let broken: Vec<_> = (rules.into_iter())
            .filter_map(|(group, breaks, why)| breaks.then_some((group, why)))
            .collect();
        (values.iter_mut())
            .filter(|(name, _)| broken.iter().any(|&(group, _)| group == leaf(name)))
            .for_each(|(name, value)| value.clone_from(&self.defaults()[name]));
        (values, broken)
    }
}

/// A request, or the view a write moves one through, as a host names it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Name {
    Total,
    Part,
    Gain,
    Twice,
    Offset,
    Level,
    Autostart,
    Delay,
}

impl Name {
    /// Its entry's name.
    fn rpc(self) -> &'static str {
        match self {
            Self::Total => "pair.total",
            Self::Part => "pair.part",
            Self::Gain => "pair.gain",
            Self::Twice => "pair.twice",
            Self::Offset => "trim.offset",
            Self::Level => "extra.level",
            Self::Autostart => "dev.autostart",
            Self::Delay => "sync.delay",
        }
    }

    /// `value` as its RPC takes it.
    fn args(self, value: u32) -> Vec<u8> {
        match self {
            Self::Autostart => vec![value as u8],
            Self::Delay => (value as f32).to_le_bytes().to_vec(),
            Self::Total | Self::Part | Self::Gain | Self::Twice | Self::Offset | Self::Level => {
                value.to_le_bytes().to_vec()
            }
        }
    }
}

/// What a host, the flash or the clock does next.
#[derive(Debug, Clone)]
enum Step {
    /// A host writes this value to an entry.
    Write(Name, u32),
    /// A host fills every blob with this byte.
    Bulk(u8),
    /// A host puts the pair's part back.
    Rewind,
    /// `dev.conf.save`.
    Save,
    /// `dev.conf.reset`.
    Reset,
    /// `dev.conf.load`.
    Load,
    /// The clock moves this many nanoseconds on.
    Wait(u64),
    /// The flash refuses the next image it is handed.
    Refuse,
    /// The device boots again as this firmware.
    Reboot(Firm),
}

/// A combination of stored and running states at which a law of storage is at risk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    /// A boot of the stricter firmware whose rule refuses a stored value.
    StricterBoot,
    /// A boot of the firmware that knows a name only it stored, after a save by the other.
    NameSurvives,
    /// A save while a write the flash refused is owed.
    SaveWhileRefused,
    /// An autosave again after the flash refused one.
    RefusedAgain,
    /// A boot after a reset forgot what was stored.
    BootAfterReset,
    /// A write to a group the last restore repaired.
    RepairedWrite,
    /// A load whose rule refuses what it restores.
    RepairedLoad,
    /// An autosave too large for its image.
    TooLarge,
}

/// A device running either firmware as its host sees it, and what the steps it took owe.
struct World {
    device: Box<dyn Booted>,
    firm: Firm,
    now: u64,
    /// Every request and stored standard setting, as its host last read them.
    running: Values,
    /// What it warned of since the last step.
    warned: Vec<String>,
    /// The groups a persistent change moved since boot.
    moved: BTreeSet<String>,
    /// When the save it owes falls due.
    due: Option<u64>,
    /// A save the flash refused is owed.
    retrying: bool,
    /// A reset forgot what was stored, since the last save or boot.
    forgot: bool,
    /// A save by the firmware that lacks a name the flash stores, since the last boot of the other.
    lacked: bool,
    /// The groups the last restore repaired.
    repaired: Vec<&'static str>,
    reached: Vec<Target>,
    steps: Taken<Step>,
}

impl World {
    fn boot(firm: Firm, stored: Option<Entries>, now: u64) -> Self {
        let mut world = Self {
            device: firm.boot(stored, now),
            firm,
            now,
            running: Values::new(),
            warned: Vec::new(),
            moved: BTreeSet::new(),
            due: None,
            retrying: false,
            forgot: false,
            lacked: false,
            repaired: Vec::new(),
            reached: Vec::new(),
            steps: Taken(Vec::new()),
        };
        world.running = world.requests();
        world
    }

    fn reach(&mut self, target: Target, when: bool) {
        if when {
            self.reached.push(target);
        }
    }

    /// The entries the flash holds, none until it stores an image, and how many it has stored.
    fn flash(&self) -> (Values, usize) {
        let (flash, writes) = self.device.flash();
        let entries = conf::entries(flash.as_deref().unwrap_or_default())
            .map(|entry| entry.expect("a stored image reads"))
            .map(|entry| {
                (
                    String::from_utf8_lossy(entry.name).into(),
                    entry.value.into(),
                )
            });
        (entries.collect(), writes)
    }

    /// What the host is answered as it asks each of `names` with `args` at once, by the time the
    /// device waits with its flash idle.
    fn ask(&mut self, names: &[&str], args: &[u8]) -> Vec<Result<Vec<u8>, RpcError>> {
        let ask = |name: &&str| asking(Method::ByName(name.as_bytes()), args, &[]);
        let asks: Vec<_> = names.iter().map(ask).collect();
        let mut answered = Vec::new();
        for packet in self.device.run(&asks, &mut self.now) {
            let (view, _) = PacketView::parse_prefix(&packet).unwrap();
            match view.payload().unwrap() {
                Payload::RpcReply(reply) => answered.push(Ok(reply.value.to_vec())),
                Payload::RpcError(error) => answered.push(Err(error.error())),
                Payload::Log(log) if log.level == LogLevel::WARNING => {
                    (self.warned).push(String::from_utf8(log.message.to_vec()).unwrap())
                }
                _ => {}
            }
        }
        answered
    }

    /// Every request and stored standard setting, as the host reads it now.
    fn requests(&mut self) -> Values {
        let names: Vec<&str> = (self.firm.table().iter())
            .filter(|spec| spec.access.contains(Access::READ))
            .filter(|spec| {
                spec.access.contains(Access::PERSISTENT) || spec.facts.role == Role::Request
            })
            .map(|spec| spec.name)
            .collect();
        let values = self
            .ask(&names, &[])
            .into_iter()
            .map(|value| value.unwrap());
        names.into_iter().map(String::from).zip(values).collect()
    }

    /// The host asks each of `names` with `args`, which owes a save a period on of each group a
    /// persistent request of moves.
    fn write(&mut self, names: &[&str], args: &[u8]) {
        self.ask(names, args);
        let running = self.requests();
        let mut moved = running.clone();
        moved.retain(|name, value| self.running[name] != *value);
        let repaired = moved.keys().any(|name| self.repaired.contains(&leaf(name)));
        self.reach(Target::RepairedWrite, repaired);
        moved.retain(|name, _| persistent(self.firm.table(), name));
        if !moved.is_empty() {
            self.due = Some(self.now + AUTOSAVE_INTERVAL);
        }
        (self.moved).extend(moved.keys().map(|name| leaf(name).to_owned()));
        self.running = running;
    }

    /// A restore of `flash` over `from`: each stored value the rules accept, each group they refuse
    /// at its defaults, and what the device warns of.
    fn restore(&mut self, from: Values, flash: &Values) -> Option<&'static str> {
        let (running, broken) = self.firm.restored(from, flash);
        self.running = running;
        self.repaired = broken.iter().map(|&(group, _)| group).collect();
        let why = broken.first().map(|&(_, why)| why);
        why.filter(|_| !flash.is_empty())
    }

    /// Takes `step`, holding the device to every law of storage.
    fn take(&mut self, step: Step) {
        self.steps.0.push(step.clone());
        let (mut flash, mut writes) = self.flash();
        let mut image = self.running.clone();
        image.retain(|name, _| {
            let moved = self.moved.contains(leaf(name)) && persistent(self.firm.table(), name);
            moved || leaf(name) == "standard"
        });
        let size = |(name, value): (&String, &Vec<u8>)| 2 + name.len() + value.len();
        let fits = image.iter().map(size).sum::<usize>() <= IMAGE_MAX;
        let refused = *self.device.refusing();
        let (mut saves, mut warns) = (false, None);
        match step {
            Step::Write(name, value) => self.write(&[name.rpc()], &name.args(value)),
            Step::Bulk(byte) => self.write(&BULK, &[byte; 250]),
            Step::Rewind => self.write(&["pair.rewind"], &[]),
            Step::Save => {
                self.reach(Target::SaveWhileRefused, self.retrying);
                saves = fits;
                let taken = self.ask(&["dev.conf.save"], &[])[0].is_ok();
                assert_eq!(taken, fits && !refused, "a save is answered as it went");
            }
            Step::Reset => {
                assert_eq!(self.ask(&["dev.conf.reset"], &[]), [Ok(vec![])]);
                (self.forgot, self.lacked) = (!flash.is_empty(), false);
                flash.clear();
            }
            Step::Load => {
                let taken = self.ask(&["dev.conf.load"], &[])[0].is_ok();
                assert_eq!(taken, !flash.is_empty(), "a load takes what is stored");
                warns = self.restore(self.running.clone(), &flash);
                self.reach(Target::RepairedLoad, warns.is_some());
            }
            Step::Wait(ns) => {
                self.now += ns;
                let due = self.due.is_some_and(|due| due <= self.now);
                saves = due && fits;
                self.reach(Target::TooLarge, due && !fits);
                self.reach(Target::RefusedAgain, saves && !refused && self.retrying);
                if due {
                    self.due = Some(self.now + AUTOSAVE_INTERVAL);
                }
                self.ask(&[], &[]);
                warns = (saves && refused).then_some("the configuration did not autosave");
            }
            Step::Refuse => *self.device.refusing() = true,
            Step::Reboot(firm) => {
                self.reach(Target::NameSurvives, firm == Firm::Loose && self.lacked);
                self.reach(Target::BootAfterReset, self.forgot);
                *self = Self {
                    lacked: self.lacked && firm == Firm::Strict,
                    reached: core::mem::take(&mut self.reached),
                    steps: core::mem::replace(&mut self.steps, Taken(Vec::new())),
                    ..Self::boot(firm, self.device.flash().0, self.now)
                };
                warns = self.restore(firm.defaults().clone(), &flash);
                self.reach(
                    Target::StricterBoot,
                    firm == Firm::Strict && warns.is_some(),
                );
                writes = 0;
            }
        }
        if saves && refused {
            (self.due, self.retrying) = (Some(self.now + AUTOSAVE_INTERVAL), true);
        } else if saves {
            flash.extend(image);
            writes += 1;
            self.lacked |= self.firm == Firm::Strict && flash.contains_key("extra.level");
            (self.due, self.retrying, self.forgot) = (None, false, false);
        }
        assert_eq!(
            self.requests(),
            self.running,
            "a restore takes each stored value the rule accepts and resets each group it refuses, \
             and only a write or a restore moves a request"
        );
        assert_eq!(
            self.flash(),
            (flash, writes),
            "a save, asked or once a period ends, stores each group a persistent change moved since \
             boot, whole, and keeps every other entry"
        );
        assert_eq!(
            core::mem::take(&mut self.warned),
            Vec::from_iter(warns),
            "a restore says why it reset a group and an autosave that it failed, and nothing else warns"
        );
        assert!(
            self.due.is_none_or(|due| self.device.deadline() <= due),
            "a device wakes by the save it owes"
        );
    }

    /// The step `seed` draws, toward the targets the world is near.
    fn pick(&mut self, seed: u128) -> Step {
        let near = |when: bool, weight: u32| if when { weight } else { 1 };
        let loose = self.firm == Firm::Loose;
        let stored = self.flash().0;
        let strict = Firm::Strict.defaults().clone();
        let breaks = !Firm::Strict.restored(strict, &stored).1.is_empty();
        let wide = self.moved.contains("bulk");
        let level = stored.contains_key("extra.level");
        let lacking = !loose && level && !self.lacked;
        let refusing = *self.device.refusing();
        let due = self.due.map(|due| due.saturating_sub(self.now));
        let names = prop::sample::select(
            &[
                Name::Total,
                Name::Part,
                Name::Gain,
                Name::Twice,
                Name::Offset,
                Name::Level,
                Name::Autostart,
                Name::Delay,
            ][..],
        );
        let repaired = prop::sample::select(&[Name::Part, Name::Offset, Name::Total][..]);
        let firms = || prop::sample::select(&[Firm::Loose, Firm::Strict][..]);
        let steps = prop_oneof![
            8 => (names, 0..=12u32).prop_map(|(name, value)| Step::Write(name, value)),
            near(loose && !breaks, 3) => (21..=50u32).prop_map(|value| Step::Write(Name::Offset, value)),
            near(loose && !breaks, 3) => (6..=12u32).prop_map(|value| Step::Write(Name::Part, value)),
            near(!self.repaired.is_empty(), 6) => (repaired, 0..=12u32).prop_map(|(name, value)| Step::Write(name, value)),
            2 => Just(Step::Rewind),
            near(loose && !level, 3) => (1..=12u32).prop_map(|value| Step::Write(Name::Level, value)),
            near(!wide, 3) => (1..=3u8).prop_map(Step::Bulk),
            near(loose && stored.get("extra.level") != self.running.get("extra.level"), 6) => Just(Step::Save),
            near(loose && level, 3) => Just(Step::Reboot(Firm::Strict)),
            2 => Just(Step::Save),
            near(self.retrying, 6) => Just(Step::Save),
            near(lacking, 8) => Just(Step::Save),
            near(!stored.is_empty(), 2) => Just(Step::Reset),
            1 => Just(Step::Load),
            3 => (0..2 * AUTOSAVE_INTERVAL).prop_map(Step::Wait),
            near(due.is_some(), 6 + 8 * u32::from(wide)) => Just(Step::Wait(due.unwrap_or(0))),
            near(due.is_some() && !refusing, 6) => Just(Step::Refuse),
            near(self.retrying, 12) => (0..AUTOSAVE_INTERVAL).prop_map(Step::Wait),
            1 => firms().prop_map(Step::Reboot),
            near(loose && breaks, 6) => Just(Step::Reboot(Firm::Strict)),
            near(self.lacked, 10) => Just(Step::Reboot(Firm::Loose)),
            near(self.forgot, 6) => firms().prop_map(Step::Reboot),
        ];
        drawn(steps, seed)
    }
}

/// The targets reached by the steps `seeds` draw, each keeping the laws of storage.
fn run(seeds: Vec<u128>) -> Vec<Target> {
    let mut world = World::boot(Firm::Loose, None, BOOT);
    for seed in seeds {
        let step = world.pick(seed);
        world.take(step);
    }
    world.reached
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    /// What the flash holds and what each boot restores keep their laws across every step.
    #[test]
    fn storage_keeps_its_laws_across_saves_and_boots(seeds in seeds()) {
        run(seeds);
    }
}

/// Each target is reached in a tenth of a fixed sample of runs or more.
#[test]
fn every_target_is_reached() {
    let mut runner = TestRunner::deterministic();
    let runs: Vec<Vec<Target>> = (0..200)
        .map(|_| run(seeds().new_tree(&mut runner).unwrap().current()))
        .collect();
    for target in [
        Target::StricterBoot,
        Target::NameSurvives,
        Target::SaveWhileRefused,
        Target::RefusedAgain,
        Target::BootAfterReset,
        Target::RepairedWrite,
        Target::RepairedLoad,
        Target::TooLarge,
    ] {
        let reached = runs.iter().filter(|run| run.contains(&target)).count();
        assert!(reached >= 20, "{target:?} is reached in {reached} runs");
    }
}
