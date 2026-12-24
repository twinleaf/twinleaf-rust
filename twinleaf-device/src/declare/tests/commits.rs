//! The bench under random steps, on a table listed as its shares flow and on one listed against
//! them: what each step moves, announces, hands the tasks, owes and answers is what [`Model`] says.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::vec::Vec;

use proptest::prelude::*;
use twinleaf_proto::rpc::RpcError;

use super::{serving, Backward, Bench, Forward, Held};
use crate::declare::Board;
use crate::device::tests::steps::{choices, near, reached, weighted, Choice, Taken, Targets};
use crate::device::tests::{image, Harness, Heard, BOOT, PASSWORD};
use crate::device::{Reason, Refusal, Restart, AUTOSAVE_INTERVAL, PRIVILEGED};
use crate::rpc::{Access, Kind, Method, Reply, Role, RpcSpec, STANDARD};

/// `number` as an entry of `kind` holds it, nothing for a kind that is no number.
fn encoded(kind: Kind, number: f64) -> Vec<u8> {
    match kind {
        Kind::Float(_) => (number as f32).to_le_bytes().to_vec(),
        Kind::Uint(size) => (number as u64).to_le_bytes()[..usize::from(size)].to_vec(),
        Kind::Bool => vec![number as u8],
        _ => Vec::new(),
    }
}

/// The number an entry of `kind` takes `bytes` for, if they are as many as it holds.
pub(super) fn decoded(kind: Kind, bytes: &[u8]) -> Option<f64> {
    let whole = (bytes.iter().rev()).fold(0, |whole: u64, &byte| whole << 8 | u64::from(byte));
    let fits = !bytes.is_empty() && encoded(kind, 0.0).len() == bytes.len();
    fits.then(|| match kind {
        Kind::Float(_) => f32::from_bits(whole as u32).into(),
        Kind::Bool => f64::from(whole != 0),
        _ => whole as f64,
    })
}

/// Numbers by name: each request as a host reads it, each view, share and output as it runs, and
/// each entry of a report as last sampled.
type Numbers = BTreeMap<&'static str, f64>;

/// Names in the bench.
type Names = &'static [&'static str];

/// The bench's groups in the order their shares flow, each with whether it holds what its rule
/// refuses, the groups whose shares it reads, and what its tasks run.
const GROUPS: [(&str, bool, Names, Names); 10] = [
    ("pool", true, &[], &[]),
    ("draw", true, &["pool"], &[]),
    (
        "guarded",
        true,
        &["pool", "draw"],
        &["guarded.guard", "guarded.spent"],
    ),
    ("nudged", false, &[], &["nudged.run"]),
    ("supply", false, &[], &["supply.supplied"]),
    ("demand", false, &["supply"], &["demand.run"]),
    ("limits", false, &[], &[]),
    ("checked", false, &[], &[]),
    ("raised", false, &[], &["raised.run"]),
    ("bound", false, &[], &["bound.run"]),
];

/// The entries of the bench's report that each commit which hands a task something samples.
const CONSEQUENCES: Names = &["pegged.level", "pegged.doubled", "pegged.reads"];

/// What `part` leaves of `total`, or that it exceeds it for `why`, which reads a developer's
/// request if `privileged`.
fn left(total: f64, part: f64, privileged: bool, why: Reason) -> Result<f64, Refusal> {
    let refusal = Refusal {
        privileged,
        ..why.into()
    };
    (part <= total).then_some(total - part).ok_or(refusal)
}

/// What follows from the requests of `group` and the shares it reads in `n`, the requests its
/// bounds move among it, or why its rule refuses them.
fn planned(group: &str, n: &Numbers) -> Result<Vec<(&'static str, f64)>, Refusal> {
    Ok(match group {
        "pool" => vec![("pool.pooled", n["pool.total"])],
        "draw" => {
            let why = "the part exceeds the pool".into();
            let room = left(n["pool.pooled"], n["draw.part"], false, why)?;
            vec![("draw.room", room), ("draw.drawn", room)]
        }
        "guarded" => {
            let why = Reason::of(["guarded.margin", "guarded.part"], "exceed the total");
            let (margin, drawn) = (n["guarded.margin"], n["draw.drawn"]);
            let taken = n["guarded.part"] + margin;
            let room = left(n["guarded.total"], taken, true, why)?;
            vec![
                ("guarded.margin.half", (margin / 2.0).floor()),
                ("guarded.room", room.min(drawn)),
                ("guarded.drew", (n["pool.pooled"] - drawn).max(0.0)),
                ("guarded.guard", room),
                ("guarded.spent", taken),
            ]
        }
        "nudged" => {
            let (total, part) = (n["nudged.total"], n["nudged.part"]);
            let room = left(total, part, true, "the part exceeds nudged.total".into())?;
            let ratio = f64::from(part as f32 / total as f32);
            vec![
                ("nudged.room", room),
                ("nudged.ratio", ratio),
                ("nudged.run", ratio),
            ]
        }
        "supply" => vec![("supply.supplied", n["supply.total"])],
        "demand" => {
            let why = "the part exceeds the supply".into();
            let room = left(n["supply.supplied"], n["demand.part"], false, why)?;
            vec![("demand.run", room)]
        }
        "limits" => {
            let most = n["limits.most"].min(n["limits.top"]);
            let level = n["limits.level"].max(n["limits.least"]).min(most);
            vec![
                ("limits.most", most),
                ("limits.level", level),
                ("limits.room", most - level),
            ]
        }
        "raised" => {
            let level = n["raised.level"];
            let under = level.max(n["raised.least"]);
            left(n["raised.most"], under, false, "raised.most".into())?;
            vec![("raised.run", level)]
        }
        "bound" => vec![("bound.run", n["bound.most"])],
        _ => Vec::new(),
    })
}

/// The bench as its laws say it runs.
#[derive(Clone)]
struct Model {
    /// The entries the bench adds to the standard ones.
    table: &'static [RpcSpec],
    /// What each request holds at first, and once an action resets it.
    defaults: Numbers,
    shown: Numbers,
    /// The requests each group last planned.
    ran: Numbers,
    /// Why each group that holds one does.
    conflicts: BTreeMap<&'static str, Refusal>,
    held: Held,
    unlocked: bool,
    /// What the last step handed the tasks.
    handed: Vec<(&'static str, f64)>,
    /// Why the last load put each group back at its defaults that it did.
    repaired: Vec<Refusal>,
}

impl Model {
    fn spec(&self, name: &str) -> &'static RpcSpec {
        let mut table = self.table.iter();
        table.find(|spec| spec.name == name).expect("an entry")
    }

    /// The requests of `group` in table order.
    fn asks(&self, group: &'static str) -> impl Iterator<Item = &'static RpcSpec> {
        self.table.iter().filter(move |spec| {
            let named = spec.name.split_once('.');
            spec.facts.role == Role::Request && named.is_some_and(|(of, _)| of == group)
        })
    }

    /// Whether the session is listed `spec`.
    fn hears(&self, spec: &RpcSpec) -> bool {
        self.unlocked || !spec.access.is_privileged()
    }

    /// `why` as the session reads it.
    fn said(&self, why: Refusal) -> Vec<u8> {
        match why.privileged && !self.unlocked {
            true => PRIVILEGED.into(),
            false => why.why.pieces().collect::<String>().into(),
        }
    }

    /// What the session reads of `spec`, if it is an entry that reads.
    fn bytes(&self, spec: &RpcSpec) -> Option<Vec<u8>> {
        if let Some(group) = spec.name.strip_suffix(".conflict") {
            let why = self.conflicts.get(group);
            return Some(why.map_or(Vec::new(), |&why| self.said(why)));
        }
        let number = self.shown.get(spec.name);
        number.map(|&number| encoded(spec.kind, number))
    }

    /// Each entry the session reads anew since `was`, with what it reads: the ones a step moved, and
    /// every privileged one an unlock shows.
    fn announced(&self, was: &Self) -> Vec<(&'static str, Vec<u8>)> {
        let unlocks = self.unlocked && !was.unlocked;
        let heard = self.table.iter().filter(|spec| self.hears(spec));
        let told = heard.filter_map(|spec| {
            let (value, before) = (self.bytes(spec)?, was.bytes(spec)?);
            let told = value != before || unlocks && spec.access.is_privileged();
            told.then_some((spec.name, value))
        });
        told.collect()
    }

    /// Reads what the bench holds once for each entry of `names`.
    fn sample(&mut self, names: &[&'static str]) {
        self.held.reads += 1;
        let Held { level, reads, .. } = self.held;
        self.shown.extend(names.iter().map(|&name| match name {
            "pegged.doubled" => (name, f64::from(2 * level)),
            "pegged.reads" => (name, reads.into()),
            _ => (name, level.into()),
        }));
    }

    /// Plans `group` on its requests, or, if its rule refuses them, on those it last ran, keeping
    /// what runs if it refuses those too.
    fn settle(&mut self, group: &'static str) -> Option<Refusal> {
        match planned(group, &self.shown) {
            Ok(planned) => {
                self.shown.extend(planned);
                let ran = (self.asks(group)).map(|spec| (spec.name, self.shown[spec.name]));
                self.ran.extend(ran);
                None
            }
            Err(refused) => {
                let mut last = self.shown.clone();
                last.extend(&self.ran);
                self.shown.extend(planned(group, &last).unwrap_or_default());
                Some(refused)
            }
        }
    }

    /// Puts the requests of `group` back at their defaults.
    fn reset(&mut self, group: &'static str) {
        let back = (self.asks(group)).map(|spec| (spec.name, self.defaults[spec.name]));
        self.shown.extend(back);
    }

    /// Plans every group in turn, one that refuses what a load restored back at its defaults, and
    /// hands the tasks of each that runs anew what it runs, or says why a group refuses.
    fn plan(&mut self, restoring: bool) -> Result<(), Refusal> {
        let (mut moved, mut blocked) = (Vec::new(), None);
        for (group, holds, after, runs) in GROUPS {
            let ran = self.ran.clone();
            let mut refused = self.settle(group);
            if let Some(why) = refused.filter(|_| restoring) {
                self.repaired.push(why);
                self.reset(group);
                refused = self.settle(group);
            }
            self.conflicts.remove(group);
            match refused {
                Some(why) if holds => drop(self.conflicts.insert(group, why)),
                Some(why) => blocked = blocked.or(Some(why)),
                None => {}
            }
            let upstream = after.iter().any(|group| moved.contains(group));
            if restoring || upstream || ran != self.ran {
                moved.push(group);
                let handed = runs.iter().map(|&run| (run, self.shown[run]));
                self.handed.extend(handed);
            }
        }
        let (spare, other) = (self.shown["draw.drawn"], self.shown["supply.supplied"]);
        let both = self.ran["draw.part"] + other;
        let beside = [
            ("pool.spare", spare),
            ("draw.other", other),
            ("draw.both", both),
        ];
        self.shown.extend(beside);
        if moved.contains(&"bound") {
            self.held.most = self.shown["bound.run"] as u32;
            self.held.level = self.held.level.min(self.held.most);
        }
        if !self.handed.is_empty() {
            self.sample(CONSEQUENCES);
        }
        blocked.map_or(Ok(()), Err)
    }

    /// The request that a write of `args` to `spec` moves, and what it gives it.
    fn written(&self, spec: &RpcSpec, args: &[u8]) -> Result<(&'static str, f64), RpcError> {
        let value = decoded(spec.kind, args).ok_or(RpcError::ArgsSize)?;
        let (name, value) = match spec.name {
            "guarded.margin.half" => ("guarded.margin", 2.0 * value),
            "limits.room" => ("limits.level", (self.shown["limits.most"] - value).max(0.0)),
            "checked.rate" if value <= 0.0 => return Err(RpcError::Invalid),
            "checked.step" => ("checked.step", value - value % 10.0),
            name => (name, value),
        };
        let range = self.spec(name).facts.range;
        match range.is_some_and(|range| !range.holds_float(value)) {
            true => Err(RpcError::Range),
            false if self.shown[name] == value => Ok((name, self.shown[name])),
            false => Ok((name, value)),
        }
    }

    /// Answers a host that asks `name` with `args`.
    fn ask(&mut self, name: &'static str, args: &[u8]) -> Result<Vec<u8>, Refusal> {
        let spec = self.spec(name);
        let written = spec.access.granted().contains(Access::WRITE);
        let mut next = self.clone();
        match (spec.method, args) {
            _ if !self.hears(spec) => return Err(RpcError::NotFound.into()),
            (Method::Action, [_, ..]) => return Err(RpcError::ArgsSize.into()),
            (Method::Action, []) => {
                let back = ("guarded.margin", self.defaults["guarded.margin"]);
                match name {
                    "guarded.rewind" => next.shown.extend([back]),
                    _ => next.reset("guarded"),
                }
                next.plan(false)?;
            }
            (_, []) if name.starts_with("pegged.") => next.sample(&[name]),
            (_, []) => {}
            _ if !written => return Err(RpcError::ReadOnly.into()),
            _ if name == "pegged.level" => {
                let (_, level) = self.written(spec, args)?;
                left(self.held.most.into(), level, true, "bound.most".into())?;
                next.held.level = level.max(2.0) as u32;
                next.sample(CONSEQUENCES);
            }
            _ => {
                next.shown.extend([self.written(spec, args)?]);
                next.plan(false)?;
            }
        }
        *self = next;
        Ok(self.bytes(spec).unwrap_or_default())
    }

    /// Takes what `stored` holds of each request the device stores, up to the first of a group it
    /// cannot take, then at a boot the level that boot raises, and says whether it took them all.
    /// It moves nothing if a group refuses its defaults too.
    fn load(&mut self, stored: Stored, restart: Option<Restart>) -> Result<(), RpcError> {
        let (mut next, mut outcome) = (self.clone(), Ok(()));
        for (group, ..) in GROUPS {
            let kept = (self.asks(group)).filter(|spec| spec.access.contains(Access::PERSISTENT));
            let mut found = kept.filter_map(|spec| {
                let &(_, value) = stored.iter().find(|(name, _)| *name == spec.name)?;
                Some(self.written(spec, &encoded(spec.kind, value)))
            });
            let taken = found.try_for_each(|value| value.map(|value| next.shown.extend([value])));
            outcome = outcome.and(taken.map_err(|_| RpcError::Load));
        }
        if let Some(Restart::Power | Restart::Software | Restart::Other) = restart {
            let level = self.spec("raised.level");
            let raised = self.written(
                level,
                &encoded(level.kind, next.shown["raised.least"] + 1.0),
            );
            outcome = outcome.and(raised.map(|raised| next.shown.extend([raised])));
        }
        match next.plan(true) {
            Ok(()) => *self = next,
            Err(_) => self.repaired = next.repaired,
        }
        outcome
    }
}

/// What the flash stores of the bench, by name.
type Stored = &'static [(&'static str, f64)];

/// What happens to the bench next.
#[derive(Debug, Clone)]
enum Step {
    /// A host asks this entry with these argument bytes, a read with none.
    Ask(&'static str, Vec<u8>),
    /// A host unlocks the session.
    Unlock,
    /// A host locks it.
    Lock,
    /// The flash hands over what it stores, at a boot after a restart or for a `dev.conf.load`.
    Load(Stored, Option<Restart>),
    /// The bench's task moves the level it holds.
    Move(u32),
}

/// What a load may bring, by what the bench makes of it.
const IMAGES: [Stored; 8] = [
    // The supply is not stored, so the demand passes it, and may do so at its default.
    &[("demand.part", 40.0), ("supply.total", 50.0)],
    // The pool holds less than the draw's default.
    &[("pool.total", 3.0), ("guarded.total", 50.0)],
    // A rule that reads a developer's request refuses it.
    &[("guarded.total", 1.0), ("demand.part", 2.0)],
    // The check rounds what passes the range into it.
    &[("nudged.part", 12.0), ("checked.step", 107.0)],
    // The check refuses the first, so the group takes neither.
    &[("checked.rate", -1.0), ("checked.step", 50.0)],
    // A boot raises the level to four, then past the most, then past its range.
    &[("raised.least", 3.0), ("raised.level", 6.0)],
    &[("raised.least", 5.0), ("raised.most", 5.0)],
    &[("raised.least", 7.0), ("raised.most", 9.0)],
];

/// A device serving the bench on a table `B`, the model it is held to, and the steps it took.
struct World<B: Board> {
    device: Harness<B>,
    bench: Arc<Bench>,
    model: Model,
    taken: Taken<Step>,
    /// The number of its last announcement.
    version: u32,
    /// When its next step is, an hour after the last, so that a commit which reads more than it is
    /// asked for announces `dev.lifetime`.
    clock: u64,
}

impl<B: Board> World<B> {
    /// The bench at its defaults, its session locked.
    fn new(made: fn(Arc<Bench>) -> B) -> Self {
        let bench = Arc::default();
        let mut device = serving(&bench, made);
        let version = device.ask("settings.version", &[]).value().try_into();
        device.heard();
        let table = device.device.table();
        let requests = (STANDARD.len()..table.len()).filter_map(|at| {
            let (spec, mut value) = (&table[at], Reply::new());
            device.device.value(at, &mut value).ok()?;
            let ours = spec.facts.role == Role::Request;
            ours.then_some((spec.name, decoded(spec.kind, &value)?))
        });
        let defaults: Numbers = requests.collect();
        let mut model = Model {
            table: &table[STANDARD.len()..],
            shown: defaults.clone(),
            ran: defaults.clone(),
            defaults,
            conflicts: BTreeMap::new(),
            held: Held::default(),
            unlocked: false,
            handed: Vec::new(),
            repaired: Vec::new(),
        };
        let lines = [("line0.rate", 0.0), ("line1.rate", 1.0)];
        model.shown.extend(lines);
        model.sample(&[CONSEQUENCES, &["pegged.lazy"]].concat());
        assert_eq!(model.plan(false), Ok(()), "the bench plans its defaults");
        Self {
            device,
            bench,
            model,
            taken: Taken(Vec::new()),
            version: u32::from_le_bytes(version.unwrap()),
            clock: BOOT,
        }
    }

    /// The step `choice` picks, drawn toward the targets the state is near.
    fn pick(&self, [which, what, much, more]: Choice) -> Step {
        let now = &self.model;
        let (locked, unlocked) = (!now.unlocked, now.unlocked);
        let holds = |group| now.conflicts.contains_key(group);
        let readable = now.table.len() - 1;
        let any = now.table[usize::from(what) % readable].name;
        let small = f64::from(much % 12);
        let write = |name, value| Step::Ask(name, encoded(now.spec(name).kind, value));
        let raw = vec![much as u8 % 12; usize::from(more) % 6];
        let restarts = [None, Some(Restart::Fault), Some(Restart::Watchdog)];
        let power = Some(Restart::Power);
        let restart = *(restarts.get(usize::from(more) % 6)).unwrap_or(&power);
        let load = |image: usize| Step::Load(IMAGES[image], restart);
        let scarce = now.shown["supply.total"] < 4.0;
        let little = now.shown["demand.part"] < 3.0;
        let empty = unlocked && now.shown["nudged.part"] == 0.0;
        let steps = [
            (10, write(any, small)),
            (3, Step::Ask(any, Vec::new())),
            (1, Step::Ask(any, raw)),
            (near(locked, 4), Step::Unlock),
            (near(unlocked, 2), Step::Lock),
            (4, load(usize::from(what) % IMAGES.len())),
            (near(scarce, 12), load(0)),
            (2, Step::Move(u32::from(much % 12))),
            (near(holds("guarded"), 6), write("guarded.total", 50.0)),
            (near(locked, 3), write("guarded.total", 1.0)),
            (near(holds("draw"), 6), write("pool.total", 1.0 + small)),
            (near(locked, 3), write("nudged.part", 11.0)),
            (near(unlocked, 3), write("nudged.part", 0.0)),
            (near(empty, 5), write("nudged.total", 0.0)),
            (near(little, 5), write("supply.total", 1.0 + small / 3.0)),
            (2, write("demand.part", small / 4.0)),
            (2, write("limits.top", small / 2.0)),
            (near(unlocked, 3), write("bound.most", small / 2.0)),
            (2, write("pegged.level", small)),
            (1, write("checked.offset", -0.0)),
        ];
        weighted(&steps, which)
    }

    /// Takes `step`, on the device and in the model, and what the model answers it.
    fn take(&mut self, step: &Step) -> Result<Vec<u8>, Refusal> {
        let (device, model, clock) = (&mut self.device, &mut self.model, self.clock);
        match step {
            Step::Ask(name, args) => {
                device.ask_at(name, args, clock);
                model.ask(name, args)
            }
            Step::Unlock => {
                device.ask_at("dev.priv", PASSWORD.as_bytes(), clock);
                model.unlocked = true;
                Ok(Vec::new())
            }
            Step::Lock => {
                device.ask_at("dev.priv.lock", &[], clock);
                match core::mem::take(&mut model.unlocked) {
                    true => Ok(Vec::new()),
                    false => Err(RpcError::NotFound.into()),
                }
            }
            Step::Load(stored, restart) => {
                let value = |&(name, value)| (name, encoded(model.spec(name).kind, value));
                let values: Vec<_> = stored.iter().map(value).collect();
                let entries: Vec<_> = values.iter().map(|(name, at)| (*name, &at[..])).collect();
                let refused = device.load(*restart, Ok(&image(&entries)));
                let answer = model.load(stored, *restart);
                assert_eq!(refused, answer.err(), "{step:?}");
                answer.map(|()| Vec::new()).map_err(Refusal::from)
            }
            Step::Move(level) => {
                self.bench.held.lock().unwrap().level = *level;
                model.held.level = *level;
                Ok(Vec::new())
            }
        }
    }

    /// Takes the step `choice` picks, which does what the model says of it, and the states at
    /// which a law is at risk, each with whether the step reached it.
    fn step(&mut self, choice: Choice) -> Targets<12> {
        let step = self.pick(choice);
        self.taken.0.push(step.clone());
        self.clock += 3_600_000_000_000;
        self.model.handed.clear();
        self.model.repaired.clear();
        let was = self.model.clone();
        let answer = self.take(&step);
        let now = &self.model;

        let ends = self.device.lanes.events.ends();
        let [mut asker, heard] = self.device.heard();
        match step {
            Step::Ask(..) | Step::Unlock | Step::Lock => {
                let answer = answer.clone().map_err(|why| (why.error, now.said(why)));
                let last = asker.pop();
                assert_eq!(last, Some(Heard::Answered(answer)), "{step:?} is answered");
            }
            Step::Load(..) => {
                let (_, said) = self.device.logged.pop().expect("a load says what it did");
                let mut repaired = now.repaired.iter().map(|&why| now.said(why));
                let named = repaired.any(|why| why.starts_with(said.as_bytes()));
                let back = answer.is_ok() && !now.repaired.is_empty();
                assert_eq!(named, back, "{step:?} says why a group is back, not {said}");
            }
            Step::Move(_) => {}
        }
        assert_eq!(asker, heard, "every port hears the same of {step:?}");

        let hash = self.device.device.hash().to_le_bytes().to_vec();
        let hash = (now.unlocked != was.unlocked).then_some(("rpc.hash", hash));
        let announced: Vec<Heard> = (hash.into_iter().chain(now.announced(&was)))
            .zip(self.version + 1..)
            .map(|((name, value), at)| Heard::Announced(name.to_owned(), value, at))
            .collect();
        assert_eq!(
            heard, announced,
            "{step:?} announces the rpc.hash it moves, then each entry it moves once at the value \
             it leaves, in table order and numbered in turn"
        );
        self.version += heard.len() as u32;
        let last: Vec<bool> = (1..=heard.len()).map(|at| at == heard.len()).collect();
        assert_eq!(ends, last, "the last announcement of {step:?} ends it");

        let mut handed = core::mem::take(&mut *self.bench.handed.lock().unwrap());
        let demanded = self.bench.demanded.lock().unwrap().take();
        handed.extend(demanded.map(|room| ("demand.run", room.into())));
        let [handed, planned] = [&handed, &now.handed].map(|handed| {
            let bits = handed.iter().map(|(name, value)| (*name, value.to_bits()));
            let mut bits: Vec<_> = bits.collect();
            bits.sort();
            bits
        });
        assert_eq!(
            handed, planned,
            "{step:?} hands each plan it moves over once"
        );
        let loaded = matches!(step, Step::Load(..));
        let owed = (self.device.device).autosave(self.clock + AUTOSAVE_INTERVAL);
        let mut stored = now
            .table
            .iter()
            .filter(|spec| spec.access.contains(Access::PERSISTENT));
        let moved = stored.any(|spec| now.bytes(spec) != was.bytes(spec));
        assert_eq!(
            owed.is_some(),
            moved && !loaded,
            "{step:?} owes a save of what it moves"
        );
        for (at, spec) in (STANDARD.len()..).zip(now.table) {
            let mut value = Reply::new();
            let read = self.device.device.value(at, &mut value).ok();
            let read = read.map(|()| value.to_vec());
            assert_eq!(read, now.bytes(spec), "{} after {step:?}", spec.name);
        }

        let asked = |name: &str| matches!(&step, Step::Ask(asked, _) if *asked == name);
        let ruled = answer.err().filter(|refusal| refusal.why != Reason::NONE);
        let holds = |group| now.conflicts.contains_key(group);
        let cleared = was.conflicts.len() > now.conflicts.len();
        let [level, raised] =
            ["limits.level", "raised.level"].map(|name| now.shown[name] != was.shown[name]);
        let hidden = |refusal: &Refusal| refusal.privileged && !now.unlocked;
        let past = |refusal: &Refusal| refusal.why == "raised.most".into();
        [
            ("a write clears a hold", cleared && !loaded),
            (
                "a refusal reads a hidden request",
                ruled.as_ref().is_some_and(hidden),
            ),
            (
                "a conflict reads a hidden request",
                holds("guarded") && !now.unlocked,
            ),
            (
                "a group holds what its rule refuses, and what it last ran",
                holds("draw") && now.ran["draw.part"] > now.shown["pool.total"],
            ),
            (
                "a commit runs beside an output that is no number",
                !loaded && was.shown["nudged.run"].is_nan() && !now.handed.is_empty(),
            ),
            (
                "a group refuses a share",
                ruled.is_some() && asked("supply.total"),
            ),
            (
                "a bound moves a request two below it",
                asked("limits.top") && level,
            ),
            (
                "a lower most pegs a level",
                asked("bound.most") && was.held.level > now.held.level,
            ),
            (
                "a repair reads a hidden request",
                now.repaired.iter().any(hidden),
            ),
            (
                "a group refuses its defaults",
                loaded && now.handed.is_empty(),
            ),
            (
                "a boot raises a level",
                loaded && raised && now.repaired.is_empty(),
            ),
            (
                "a boot raises a level past the most",
                now.repaired.iter().any(past),
            ),
        ]
    }
}

/// The bench on the table `made` takes the steps `choices` pick, and the targets each reached.
fn run<B: Board>(made: fn(Arc<Bench>) -> B, choices: Vec<Choice>) -> Vec<Targets<12>> {
    let mut world = World::new(made);
    let steps = choices.into_iter().map(|choice| world.step(choice));
    steps.collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Every step does what the model says of it, with the groups listed in the order their shares
    /// flow and with each listed before the one whose share it reads.
    #[test]
    fn every_step_does_what_the_laws_of_a_commit_say(choices in choices(40)) {
        run(Forward::new, choices.clone());
        run(Backward::new, choices);
    }
}

/// Each target is reached in a tenth of the runs or more.
#[test]
fn every_target_is_reached() {
    let reached = reached(40, |choices| run(Forward::new, choices));
    assert!(
        reached.iter().all(|&(_, runs)| runs >= 20),
        "runs of 200 per target: {reached:?}"
    );
}
