//! A bench that declares every kind of group and report, what a host is told of it, and
//! [`commits`], which runs it.

use std::sync::{Arc, Mutex};
use std::vec::Vec;

use twinleaf_proto::description::{Description, End, Range, Relation, Target};
use twinleaf_proto::rpc::RpcError;

use super::{Board, Counted, Readout, Sample, Value};
use crate::device::tests::{described, harnessed, identity, opened, table, Harness, PASSWORD};
use crate::device::{Reason, Refusal, Restart};
use crate::rpc::{Access, Kind, Publish, Reply, RpcSpec, STANDARD};

mod commits;

use commits::decoded;

/// What the tasks of a bench were handed, and the level one of them holds.
#[derive(Default)]
struct Bench {
    /// The name of each output handed over and its value, in order.
    handed: Mutex<Vec<(&'static str, f64)>>,
    /// The cell the task that runs `demand.run` waits on.
    demanded: Mutex<Option<u32>>,
    held: Mutex<Held>,
}

/// A level under a most, and how often a report read them.
#[derive(Clone, Copy, Debug)]
struct Held {
    level: u32,
    most: u32,
    reads: u32,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            level: 0,
            most: 10,
            reads: 0,
        }
    }
}

impl Bench {
    /// What it holds, read once more.
    fn read(&self) -> Held {
        let mut held = self.held.lock().unwrap();
        held.reads += 1;
        *held
    }

    /// Holds `level`, raised to two, unless it passes the most, a developer's.
    fn hold(&self, level: u32) -> Result<(), Refusal> {
        let mut held = self.held.lock().unwrap();
        let passes = Refusal {
            privileged: true,
            ..Refusal::new(RpcError::Range, "bound.most")
        };
        held.level = (level <= held.most).then_some(level.max(2)).ok_or(passes)?;
        Ok(())
    }

    /// The task that runs the output `name`.
    fn task(&self, name: &'static str) -> Task<'_> {
        Task(self, name)
    }
}

/// The task of a bench that runs the output of this name.
struct Task<'a>(&'a Bench, &'static str);

impl<T: Into<f64>> Publish<T> for Task<'_> {
    fn publish(&self, value: T) {
        let handed = (self.1, value.into());
        self.0.handed.lock().unwrap().push(handed);
    }
}

/// The task that runs the most of the level, and pegs the level at it.
impl Publish<u32> for Bench {
    fn publish(&self, most: u32) {
        self.task("bound.run").publish(most);
        let mut held = self.held.lock().unwrap();
        (held.most, held.level) = (most, held.level.min(most));
    }
}

crate::plan! {
    /// A stored total shared with the parts drawn from it, beside what they leave.
    struct Pool as "pool" hold {
        view const drawn = Draw::drawn;
        request total: u32 = 10, 1..=100, persistent;
        view spare: u32 = drawn.room;
        share pooled: u32 = total;
    }
}

/// What [`Draw`] leaves of the pool.
#[derive(Clone, Copy)]
struct Drawn {
    room: u32,
}

crate::plan! {
    /// A part of what [`Pool`] shares, shown beside what [`Supply`] does.
    struct Draw as "draw" hold {
        const pooled = Pool::pooled;
        view const supplied = Supply::supplied;
        request part: u32 = 4;
        room = pooled.checked_sub(part).ok_or("the part exceeds the pool")?;
        view left as "room": u32 = room;
        view other: u32 = supplied;
        view both: u32 = part + other;
        share drawn: Drawn { room };
    }
}

crate::plan! {
    /// A part and a developer's margin inside a stored total, leaving at most what the draw does.
    struct Guarded(bench: Arc<Bench>) as "guarded" hold {
        const unit: u32 = 2;
        const pooled = Pool::pooled;
        const drawn = Draw::drawn;
        request lock: bool [confirm always] = false, privileged;
        request total: u32 ["ms", step 5] = 10, 1..=100, persistent;
        request part: u32 = 4, 0..=8;
        request margin: u32 = 2, 0..=8, privileged;
        taken = part + margin;
        room = total
            .checked_sub(taken)
            .ok_or(Reason::of(["guarded.margin", "guarded.part"], "exceed the total"))?;
        view half as "margin.half": u32 = margin / unit, put margin = |half| half * unit;
        view left as "room": u32 ["ms"] = room.min(drawn.room);
        view drew: u32 = pooled.saturating_sub(drawn.room);
        output guard: u32 = room => bench.task("guarded.guard");
        output spent: u32 = taken => bench.task("guarded.spent");
        action rewind resets margin;
        action restore;
    }
}

crate::plan! {
    /// A stored part, refused past a developer's total, and its share of the total, which is no
    /// number when both are zero.
    struct Nudged(bench: Arc<Bench>) as "nudged" refuse {
        request total: u16 [bits("low", "high")] = 10, privileged;
        request part: u16 = 4, 0..=100, persistent;
        ratio = f32::from(part) / f32::from(total);
        view left as "room": u16 = total.checked_sub(part).ok_or("the part exceeds nudged.total")?;
        view share as "ratio": f32 = ratio;
        output run: f32 = ratio => bench.task("nudged.run");
    }
}

crate::plan! {
    /// A total a task runs, shared with the group that refuses a demand past it.
    struct Supply(bench: Arc<Bench>) as "supply" refuse {
        request total: u32 = 10, 1..=100;
        share supplied: u32 = total => bench.task("supply.supplied");
    }
}

crate::plan! {
    /// A stored demand, refused past what [`Supply`] shares.
    struct Demand(bench: Arc<Bench>) as "demand" refuse {
        const supplied = Supply::supplied;
        request part: u32 = 4, 0..=100, persistent;
        room = supplied.checked_sub(part).ok_or("the part exceeds the supply")?;
        output run: u32 = room => bench.demanded;
    }
}

crate::plan! {
    /// A level between a least and a most, which lies under a top, refused past the most.
    struct Limits as "limits" refuse {
        request most: u32 ["V", caps level] = 8, 0..=10;
        request top: u32 [caps most] = 10, 0..=10;
        request least: u32 [floors level] = 0, 0..=10;
        request level: u32 = 5, 0..=10;
        room = most.checked_sub(level).ok_or("the level passes the most")?;
        view left as "room": u32 = room, put level = |left| most.saturating_sub(left);
    }
}

/// A rate above zero, refused otherwise.
fn positive(rate: f32) -> Result<f32, RpcError> {
    (rate > 0.0).then_some(rate).ok_or(RpcError::Invalid)
}

/// A step rounded down to tens.
fn tens(step: u16) -> Result<u16, RpcError> {
    Ok(step / 10 * 10)
}

crate::plan! {
    /// Requests whose checks refuse or round what is written, before their ranges hold it.
    struct Checked as "checked" refuse {
        request rate: f32 = 1.0, checked(positive), persistent;
        request step: u16 [choice("still", "slow")] = 20, 10..=100, checked(tens), persistent;
        request flag: bool [confirm true] = true;
        request offset: f32 [confirm false] = 0.0;
    }
}

crate::plan! {
    /// A level a boot raises past a stored least, unless a watchdog or a fault reset the device,
    /// neither above a stored most.
    struct Raised(bench: Arc<Bench>) as "raised" refuse {
        request least: u32 = 2, persistent;
        request most: u32 = 5, persistent;
        request level: u32 = 0, 0..=7;
        boot level = |restart| match restart {
            Restart::Watchdog | Restart::Fault => level,
            Restart::Power | Restart::Software | Restart::Other => least + 1,
        };
        under = (least <= most && level <= most).then_some(level).ok_or("raised.most")?;
        output run: u32 = under => bench.task("raised.run");
    }
}

crate::plan! {
    /// The most the bench holds its level under.
    struct Bound(bench: Arc<Bench>) as "bound" refuse {
        request most: u32 = 10, privileged;
        output run: u32 = most => bench;
    }
}

crate::report! {
    /// The level the bench holds, which a host sets by hand.
    struct Pegged(bench: Arc<Bench>) as "pegged" {
        let held = bench.read();
        level: u32 ["V", confirm always, owned by "bound.most"] = held.level => |level| bench.hold(level),
        doubled: u32 [0..=20, step 2, derived] = 2 * held.level,
        reads: u32 [bits("odd"), derived] = held.reads,
        /// The level, sampled only as it is read.
        lazy: u32 [choice("low", "high")] = held.level,
    }
}

crate::report! {
    /// Each port's line.
    struct Lines as "line" [0, 1] {
        rate: u32 ["Hz"] = |port| port as u32,
    }
}

/// An entry that moves at every sample and cannot be read.
struct Unreadable;

impl Value for Unreadable {
    fn write(&self, _: &mut Reply) -> Result<(), RpcError> {
        Err(RpcError::Undefined)
    }
}

impl Readout for Unreadable {
    fn read(&self, visit: &mut dyn FnMut(RpcSpec, &dyn Value)) {
        let spec = RpcSpec::prop("unreadable", Kind::Uint(4), Access::READ);
        visit(spec.announced(), self)
    }

    fn sample(&mut self, _: Sample<'_>, moved: &mut dyn FnMut(&'static str)) {
        moved("unreadable")
    }
}

impl Counted for Unreadable {
    const ENTRIES: usize = 1;
}

crate::settings! {
    /// The bench's groups in the order their shares flow.
    struct Forward(bench: Arc<Bench>) {
        pool: Pool = Pool::default(),
        draw: Draw = Draw::new(),
        guarded: Guarded = Guarded::new(bench.clone()),
        nudged: Nudged = Nudged::new(bench.clone()),
        supply: Supply = Supply::new(bench.clone()),
        demand: Demand = Demand::new(bench.clone()),
        limits: Limits = Limits::new(),
        checked: Checked = Checked::new(),
        raised: Raised = Raised::new(bench.clone()),
        bound: Bound = Bound::new(bench.clone()),
        pegged: Pegged = Pegged::new(bench),
        lines: Lines = Lines::new(),
        unreadable: Unreadable = Unreadable,
    }
}

crate::settings! {
    /// The bench's groups and reports against the order their values flow.
    struct Backward(bench: Arc<Bench>) {
        pegged: Pegged = Pegged::new(bench.clone()),
        bound: Bound = Bound::new(bench.clone()),
        checked: Checked = Checked::new(),
        raised: Raised = Raised::new(bench.clone()),
        limits: Limits = Limits::new(),
        demand: Demand = Demand::new(bench.clone()),
        supply: Supply = Supply::new(bench.clone()),
        nudged: Nudged = Nudged::new(bench.clone()),
        guarded: Guarded = Guarded::new(bench),
        draw: Draw = Draw::new(),
        pool: Pool = Pool::new(),
        lines: Lines = Lines::new(),
        unreadable: Unreadable = Unreadable,
    }
}

/// A device serving the board `made` of `bench`, its session locked.
fn serving<B: Board>(bench: &Arc<Bench>, made: fn(Arc<Bench>) -> B) -> Harness<B> {
    let table = table(made(Arc::default()));
    harnessed(opened(identity(), table, made(bench.clone()), PASSWORD))
}

/// The bench's groups, each with the entry that says why it holds, then each entry as an unlocked
/// host is told of it, what it holds at first and `<` what moves it, then each output with the same.
const DESCRIBED: &str = "\
pool says pool.conflict
draw says draw.conflict
guarded says guarded.conflict
nudged
supply
demand
limits
checked
raised
bound
pool.total Request in pool written stored 1..=100 = 10
pool.spare View in pool = 6 < draw.drawn
pool.conflict Reason in pool
draw.part Request in draw written = 4
draw.room View in draw = 6 < draw.part pool.pooled
draw.other View in draw = 10 < supply.supplied
draw.both View in draw = 14 < draw.part draw.other
draw.conflict Reason in draw
guarded.total Request in guarded written stored ms 1..=100 step 5 = 10
guarded.part Request in guarded written 0..=8 = 4
guarded.room View in guarded ms = 4 < guarded.total guarded.part guarded.margin draw.drawn
guarded.drew View in guarded = 4 < pool.pooled draw.drawn
guarded.restore Action in guarded written
guarded.conflict Reason in guarded
nudged.part Request in nudged written stored 0..=100 = 4
nudged.room View in nudged = 6 < nudged.total nudged.part
nudged.ratio View in nudged = 0.4 < nudged.total nudged.part
supply.total Request in supply written 1..=100 = 10
demand.part Request in demand written stored 0..=100 = 4
limits.most Request in limits written V 0..=10 caps limits.level = 8
limits.top Request in limits written 0..=10 caps limits.most = 10
limits.least Request in limits written 0..=10 floors limits.level = 0
limits.level Request in limits written 0..=10 = 5
limits.room View in limits written view of limits.level = 3 < limits.most limits.level
checked.rate Request in checked written stored = 1
checked.step Request in checked written stored 10..=100 choice still|slow = 20
checked.flag Request in checked written confirm true = 1
checked.offset Request in checked written confirm false = 0
raised.least Request in raised written stored = 2
raised.most Request in raised written stored = 5
raised.level Request in raised written 0..=7 = 0
pegged.level Request written V confirm always owned by bound.most = 0
pegged.doubled Report 0..=20 step 2 = 0
pegged.reads Report bits odd = 1
pegged.lazy Report choice low|high = 0
line0.rate Report Hz = 0
line1.rate Report Hz = 1
unreadable Unstated
guarded.lock Request in guarded written privileged confirm always = 0
guarded.margin Request in guarded written privileged 0..=8 = 2
guarded.margin.half View in guarded written privileged view of guarded.margin = 1 < guarded.margin
guarded.rewind Action in guarded written privileged
nudged.total Request in nudged written privileged bits low|high = 10
bound.most Request in bound written privileged = 10
pool.pooled < pool.total
draw.drawn < draw.part pool.pooled
guarded.guard < guarded.total guarded.part guarded.margin
guarded.spent < guarded.part guarded.margin
nudged.run < nudged.total nudged.part
supply.supplied < supply.total
demand.run < demand.part supply.supplied
raised.run < raised.least raised.most raised.level
bound.run < bound.most";

/// The bench describes each entry's role, unit, range, step, marks, names and relation as it
/// declares them, in the group that declares them, and an edge from each request and share that a
/// view or an output reads, itself or through its nodes.
#[test]
fn the_bench_is_described_as_it_is_declared() {
    let mut device = serving(&Arc::default(), Forward::new);
    device.ask("dev.priv", PASSWORD.as_bytes());
    let (bytes, listing) = (described(&mut device), device.listing());
    let read = Description::parse(&bytes).unwrap();
    let outputs: Vec<&str> = read.outputs().collect();
    let entry = |target| match target {
        Target::Entry(id) => listing[usize::from(id)].as_str(),
        Target::Hidden => "hidden",
    };
    let end = |end| match end {
        End::Entry(id) => entry(Target::Entry(id)),
        End::Hidden => entry(Target::Hidden),
        End::Output(at) => outputs[usize::from(at)],
    };
    let moved_by = |to: &str| {
        let edges = read.edges().filter(|edge| end(edge.to) == to);
        let from: String = edges.map(|edge| format!(" {}", end(edge.from))).collect();
        (!from.is_empty()).then(|| format!(" <{from}"))
    };
    let groups: Vec<_> = read.groups().collect();
    let held = groups.iter().map(|group| match group.reason {
        Some(reason) => format!("{} says {}", group.name, entry(reason)),
        None => group.name.to_owned(),
    });
    let mut told: Vec<String> = held.collect();
    let ours = |name: &str| STANDARD.iter().all(|spec| spec.name != name);
    let table = device.device.table();
    for (name, fact) in (listing.iter().zip(read.entries())).filter(|(name, _)| ours(name)) {
        let at = table.iter().position(|spec| spec.name == name).unwrap();
        let (access, mut value) = (table[at].access, Reply::new());
        let holds = device.device.value(at, &mut value).ok();
        let number = holds.and_then(|()| decoded(table[at].kind, &value));
        let relation = match fact.relation {
            Relation::None => None,
            Relation::ViewOf(of) => Some(("view of", of)),
            Relation::UpperLimitOf(of) => Some(("caps", of)),
            Relation::LowerLimitOf(of) => Some(("floors", of)),
            Relation::OwnedBy(of) => Some(("owned by", of)),
        };
        let range = fact.range.map(|range| match range {
            Range::Uint { min, max, step, .. } => step.map_or_else(
                || format!(" {min}..={max}"),
                |step| format!(" {min}..={max} step {step}"),
            ),
            Range::Int { .. } | Range::Float { .. } => panic!("{name} is no unsigned number"),
        });
        let names: Vec<&str> = fact.names.iter().collect();
        let named = if fact.marks.choice { "choice" } else { "bits" };
        let confirm = match (fact.marks.confirm_true, fact.marks.confirm_false) {
            (true, true) => Some("always"),
            (true, false) => Some("true"),
            (false, true) => Some("false"),
            (false, false) => None,
        };
        let facts = [
            fact.group
                .map(|at| format!(" in {}", groups[usize::from(at)].name)),
            (access.granted().contains(Access::WRITE)).then(|| " written".to_owned()),
            (access.contains(Access::PERSISTENT)).then(|| " stored".to_owned()),
            (access.is_privileged()).then(|| " privileged".to_owned()),
            (!fact.unit.is_empty()).then(|| format!(" {}", fact.unit)),
            range,
            (!names.is_empty()).then(|| format!(" {named} {}", names.join("|"))),
            confirm.map(|which| format!(" confirm {which}")),
            relation.map(|(how, of)| format!(" {how} {}", entry(of))),
            number.map(|number| format!(" = {}", number as f32)),
            moved_by(name),
        ];
        let facts: String = facts.into_iter().flatten().collect();
        told.push(format!("{name} {:?}{facts}", fact.kind));
    }
    let moved = |to: &&str| format!("{to}{}", moved_by(to).unwrap_or_default());
    told.extend(outputs.iter().map(moved));
    assert_eq!(told.join("\n"), DESCRIBED);
}

/// A reason joins its names once each, and marks the ones it leaves out.
#[test]
fn a_reason_joins_its_names_once_each_and_marks_those_it_leaves_out() {
    let text = |reason: Reason| reason.pieces().collect::<String>();
    assert_eq!(text(Reason::NONE), "");
    assert_eq!(
        text("the part exceeds the total".into()),
        "the part exceeds the total"
    );
    assert_eq!(
        text(Reason::of(["a.x", "b.y", "a.x"], "conflict")),
        "a.x + b.y conflict"
    );
    assert_eq!(
        text(Reason::of(["a", "b", "c", "d", "e", "f", "g"], "conflict")),
        "a + b + c + d + e + \u{2026} conflict"
    );
}
