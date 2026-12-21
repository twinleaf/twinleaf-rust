//! One commit from any source, on a table of every kind of group in either order: what each step
//! moves, announces, hands its tasks and answers is what the device's laws say of it.

use core::fmt::Debug;
use core::marker::PhantomData;

use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest_state_machine::{prop_state_machine, ReferenceStateMachine, StateMachineTest};
use twinleaf_proto::rpc::RpcError;

use super::{cell, taken, Draw, Drawn, Pool, Pooled};
use crate::declare::{entry, Board, Found, Reached};
use crate::device::tests::{harnessed, identity, opened, table, Harness, Heard, BOOT, PASSWORD};
use crate::device::{Reason, Refusal};
use crate::device::{AUTOSAVE_INTERVAL, PRIVILEGED};
use crate::rpc::{Access, Method, Publish, Relation, Reply, RpcSpec};

/// A task that keeps, on this thread, each value it is handed.
pub(super) struct Kept;

impl<T: Send + 'static> Publish<T> for Kept {
    fn publish(&self, value: T) {
        cell::<Vec<T>>()
            .lock()
            .unwrap()
            .get_or_insert_default()
            .push(value);
    }
}

/// Every value the task of `T` was handed since it was last asked.
pub(super) fn handed<T: Send + 'static>() -> Vec<T> {
    taken::<Vec<T>>().unwrap_or_default()
}

/// What [`Guarded`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Guard {
    /// What the part and margin leave.
    room: u32,
}

/// What [`Nudged`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Nudge {
    /// What the part leaves.
    room: u16,
}

crate::plan! {
    /// A part and a privileged margin a task moves inside a stored total a privileged lock owns,
    /// leaving at most what [`Draw`] leaves.
    pub struct Guarded as "guarded" hold {
        const drawn = Draw::drawn;
        /// Whether a task holds the total, for developers.
        request lock: bool = false, privileged;
        /// The whole.
        request total: u32 [owned by "guarded.lock"] = 10, 1..=100, persistent;
        /// The part.
        request part: u32 = 4, 0..=8;
        /// What is held back, for developers.
        request margin: u32 = 2, 0..=8, privileged;
        input cell::<u32>() => margin;
        room = total
            .checked_sub(part + margin)
            .ok_or("guarded.margin and the part exceed the total")?;
        /// The margin in halves; a write moves it.
        view half as "margin.half": u32 = margin / 2, put margin = |half| half * 2;
        /// What is left, at most what the draw leaves.
        view left as "room": u32 = room.min(drawn.room);
        /// What the task runs.
        output guard: Guard { room } => &Kept;
        /// Puts the margin back.
        action rewind resets margin;
        /// Puts the total back.
        action restore resets total;
    }
}

crate::plan! {
    /// A stored part a task moves, refused past a privileged total, and their ratio.
    pub struct Nudged as "nudged" refuse {
        /// The whole, for developers.
        request total: u16 = 10, privileged;
        /// The part.
        request part: u16 = 4, 0..=100, persistent;
        input cell::<u16>() => part;
        room = total.checked_sub(part).ok_or("the part exceeds nudged.total")?;
        /// What the part leaves.
        view left as "room": u16 = room;
        /// The part as a share of the total, no number when both are zero.
        view ratio as "ratio": f32 = f32::from(part) / f32::from(total);
        /// What the part's task runs.
        output nudge: Nudge { room } => &Kept;
    }
}

/// What [`Supply`] shares.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Supplied {
    /// The whole.
    total: u32,
}

crate::plan! {
    /// A supply, shared with the group that refuses a demand past it.
    pub struct Supply as "supply" refuse {
        /// The whole.
        request total: u32 = 10, 1..=100;
        /// The total, as the demand reads it.
        share supplied: Supplied { total };
    }
}

crate::plan! {
    /// A demand, refused past what [`Supply`] shares.
    pub struct Demand as "demand" refuse {
        const supplied = Supply::supplied;
        /// The part.
        request part: u32 = 4, 0..=100;
        room = supplied.total.checked_sub(part).ok_or("the part exceeds the supply")?;
        /// What the part leaves.
        view left as "room": u32 = room;
    }
}

crate::settings! {
    /// The bench's groups in the order their shares flow.
    pub struct Forward {
        /// The pool.
        pool: Pool = Pool::new(),
        /// The part drawn from it.
        draw: Draw = Draw::new(),
        /// The guarded part, which reads what the draw leaves.
        guarded: Guarded = Guarded::new(),
        /// The refusing part.
        nudged: Nudged = Nudged::new(),
        /// The supply.
        supply: Supply = Supply::new(),
        /// The demand refused past it.
        demand: Demand = Demand::new(),
    }
}

crate::settings! {
    /// The bench's groups against the order their shares flow.
    pub struct Backward {
        /// The demand refused past the supply.
        demand: Demand = Demand::new(),
        /// The supply.
        supply: Supply = Supply::new(),
        /// The refusing part.
        nudged: Nudged = Nudged::new(),
        /// The guarded part, which reads what the draw leaves.
        guarded: Guarded = Guarded::new(),
        /// The part drawn from the pool.
        draw: Draw = Draw::new(),
        /// The pool.
        pool: Pool = Pool::new(),
    }
}

/// A table of the bench's groups in one order.
trait Table: Board + Default {
    /// Whether a group is listed before one whose share it reads.
    const READER_FIRST: bool;
}

impl Table for Forward {
    const READER_FIRST: bool = false;
}

impl Table for Backward {
    const READER_FIRST: bool = true;
}

/// A request, or the view a write moves one through, as a host names it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Name {
    Lock,
    Total,
    Part,
    Margin,
    Half,
    NudgedTotal,
    NudgedPart,
    Pool,
    Draw,
    Supply,
    Demand,
}

impl Name {
    /// Its entry's name.
    fn rpc(self) -> &'static str {
        match self {
            Self::Lock => "guarded.lock",
            Self::Total => "guarded.total",
            Self::Part => "guarded.part",
            Self::Margin => "guarded.margin",
            Self::Half => "guarded.margin.half",
            Self::NudgedTotal => "nudged.total",
            Self::NudgedPart => "nudged.part",
            Self::Pool => "pool.total",
            Self::Draw => "draw.part",
            Self::Supply => "supply.total",
            Self::Demand => "demand.part",
        }
    }

    /// `value` as its RPC takes it.
    fn args(self, value: u32) -> Vec<u8> {
        match self {
            Self::Lock => vec![value as u8],
            Self::NudgedTotal | Self::NudgedPart => (value as u16).to_le_bytes().to_vec(),
            Self::Total
            | Self::Part
            | Self::Margin
            | Self::Half
            | Self::Pool
            | Self::Draw
            | Self::Supply
            | Self::Demand => value.to_le_bytes().to_vec(),
        }
    }
}

/// A request a task moves.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Task {
    Margin,
    Part,
}

impl Task {
    /// The request.
    fn name(self) -> Name {
        match self {
            Self::Margin => Name::Margin,
            Self::Part => Name::NudgedPart,
        }
    }
}

/// A request an action puts back at its default.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Reset {
    Margin,
    Total,
}

impl Reset {
    /// The action's name.
    fn rpc(self) -> &'static str {
        match self {
            Self::Margin => "guarded.rewind",
            Self::Total => "guarded.restore",
        }
    }

    /// The request, and its default.
    fn request(self) -> (Name, u32) {
        let defaults = Guarding::default();
        match self {
            Self::Margin => (Name::Margin, defaults.margin),
            Self::Total => (Name::Total, defaults.total),
        }
    }
}

/// What a host asks or a task signals next.
#[derive(Debug, Clone)]
enum Step {
    /// A host writes this value to an entry.
    Write(Name, u32),
    /// A host reads an entry.
    Read(&'static str),
    /// A task signals its request this value, which the next request takes.
    Signal(Task, u32),
    /// A host puts a request back at its default.
    Reset(Reset),
    /// A host unlocks the session.
    Unlock,
    /// A host locks it.
    Lock,
}

/// What a host asked of the guarded group.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Guarding {
    lock: bool,
    total: u32,
    part: u32,
    margin: u32,
}

impl Default for Guarding {
    fn default() -> Self {
        Self {
            lock: false,
            total: 10,
            part: 4,
            margin: 2,
        }
    }
}

impl Guarding {
    /// What its plan leaves, or why it holds.
    fn room(&self) -> Result<u32, Reason> {
        let room = self.total.checked_sub(self.part + self.margin);
        room.ok_or("guarded.margin and the part exceed the total".into())
    }
}

/// What a host asked of the refusing group.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Refusing {
    total: u16,
    part: u16,
}

impl Default for Refusing {
    fn default() -> Self {
        Self { total: 10, part: 4 }
    }
}

impl Refusing {
    /// What its plan leaves, or why it refuses.
    fn room(&self) -> Result<u16, Reason> {
        let room = self.total.checked_sub(self.part);
        room.ok_or("the part exceeds nudged.total".into())
    }

    /// Its ratio view.
    fn ratio(&self) -> f32 {
        f32::from(self.part) / f32::from(self.total)
    }
}

/// The pool and the part drawn from it, which holds while the part exceeds the pool.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Drawing {
    pool: u32,
    part: u32,
}

impl Default for Drawing {
    fn default() -> Self {
        Self { pool: 10, part: 4 }
    }
}

impl Drawing {
    fn held(&self) -> bool {
        self.part > self.pool
    }

    /// What the draw's plan leaves, or why it holds.
    fn room(&self) -> Result<u32, Reason> {
        let room = self.pool.checked_sub(self.part);
        room.ok_or("the part exceeds the pool".into())
    }
}

/// The supply and the demand refused past it.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Chaining {
    supply: u32,
    demand: u32,
}

impl Default for Chaining {
    fn default() -> Self {
        Self {
            supply: 10,
            demand: 4,
        }
    }
}

impl Chaining {
    /// What the demand's plan leaves, or why it refuses.
    fn room(&self) -> Result<u32, Reason> {
        let room = self.supply.checked_sub(self.demand);
        room.ok_or("the part exceeds the supply".into())
    }
}

/// Whether the session is unlocked, and whether a privileged value moved while it was locked.
#[derive(Debug, Clone, Default)]
struct Session {
    unlocked: bool,
    moved: bool,
}

/// A combination of group and session states at which a law of a commit is at risk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    /// A write clears a hold.
    ClearedHold,
    /// A task's input makes the guarded group hold.
    HeldInput,
    /// A write the refusing rule breaks.
    RefusedWrite,
    /// A task's input the refusing rule breaks.
    RefusedInput,
    /// A refusal that names a privileged request, while locked.
    LockedRefusal,
    /// A write past a request's range.
    PastRange,
    /// A write of a share a group listed before it reads.
    ReaderFirst,
    /// A write while locked holds the group whose conflict names a privileged request.
    LockedConflict,
    /// An unlock after a privileged value moved while locked.
    UnlockAfterMove,
    /// A write of a request while its owner is on.
    OwnedWrite,
    /// A view that is no number.
    NoNumber,
    /// A write of a share a refusing group reads, which its rule breaks.
    RefusedShare,
}

/// A bench as the steps leave it: each group's requests, the session, and the targets reached.
#[derive(Debug, Clone, Default)]
struct Bench {
    guarding: Guarding,
    drawing: Drawing,
    chain: Chaining,
    refusing: Refusing,
    session: Session,
    reached: Vec<Target>,
}

impl Bench {
    fn reach(&mut self, target: Target, when: bool) {
        if when {
            self.reached.push(target);
        }
    }

    /// Whether each holding group holds.
    fn held(&self) -> [bool; 2] {
        [self.guarding.room().is_err(), self.drawing.held()]
    }
}

/// The steps a bench of table `B` takes next, drawn toward the targets its state is near.
struct Benches<B>(PhantomData<B>);

impl<B: Table> ReferenceStateMachine for Benches<B> {
    type State = Bench;
    type Transition = Step;

    fn init_state() -> BoxedStrategy<Bench> {
        Just(Bench::default()).boxed()
    }

    fn transitions(bench: &Bench) -> BoxedStrategy<Step> {
        let near = |when: bool, weight: u32| if when { weight } else { 1 };
        let Bench {
            guarding,
            drawing,
            refusing,
            session,
            ..
        } = bench;
        let defaults = Guarding::default();
        let held = guarding.room().is_err();
        let moved = guarding.margin != defaults.margin;
        let read = prop::sample::select(
            &[
                "guarded.lock",
                "guarded.total",
                "guarded.margin",
                "guarded.margin.half",
                "guarded.room",
                "guarded.conflict",
                "nudged.total",
                "nudged.part",
                "nudged.room",
                "nudged.ratio",
                "pool.conflict",
                "draw.room",
                "draw.conflict",
            ][..],
        );
        let names = prop::sample::select(
            &[
                Name::Total,
                Name::Part,
                Name::Margin,
                Name::Half,
                Name::NudgedTotal,
                Name::NudgedPart,
                Name::Pool,
                Name::Draw,
                Name::Supply,
                Name::Demand,
            ][..],
        );
        prop_oneof![
            8 => (names.clone(), 0..12u32).prop_map(|(name, value)| Step::Write(name, value)),
            near(!held, 3) => (1..6u32).prop_map(|value| Step::Write(Name::Total, value)),
            near(held || guarding.lock, 6) => (6..=100u32).prop_map(|value| Step::Write(Name::Total, value)),
            near(drawing.held(), 6) => (4..=100u32).prop_map(|value| Step::Write(Name::Pool, value)),
            near(session.unlocked, 3) => (0..2u32).prop_map(|value| Step::Write(Name::Lock, value)),
            near(session.unlocked && refusing.part == 0, 4) => Just(Step::Write(Name::NudgedTotal, 0)),
            near(session.unlocked, 2) => Just(Step::Write(Name::NudgedPart, 0)),
            near(!held, 4) => (0..12u32).prop_map(|value| Step::Signal(Task::Margin, value)),
            3 => (0..14u32).prop_map(|value| Step::Signal(Task::Part, value)),
            near(session.unlocked && moved, 4) => Just(Step::Reset(Reset::Margin)),
            near(guarding.lock || guarding.total != defaults.total, 3) => Just(Step::Reset(Reset::Total)),
            near(session.unlocked && !moved, 4) => (3..=8u32).prop_map(|value| Step::Write(Name::Margin, value)),
            near(!session.unlocked, 3 + 6 * u32::from(session.moved)) => Just(Step::Unlock),
            near(session.unlocked && moved, 4) => Just(Step::Lock),
            2 => read.prop_map(Step::Read),
            3 => (0..6u32).prop_map(|value| Step::Write(Name::Supply, value)),
        ]
        .boxed()
    }

    fn apply(mut bench: Bench, step: &Step) -> Bench {
        let held = bench.held();
        let unlocked = bench.session.unlocked;
        match *step {
            Step::Write(Name::Lock, value) => {
                if unlocked {
                    bench.guarding.lock = value == 1;
                }
            }
            Step::Write(Name::Total, value) => {
                let lock = bench.guarding.lock;
                bench.reach(Target::OwnedWrite, lock);
                match (lock, (1..=100).contains(&value)) {
                    (false, true) => bench.guarding.total = value,
                    (false, false) => bench.reach(Target::PastRange, true),
                    (true, true) | (true, false) => {}
                }
            }
            Step::Write(Name::Part, value) => match value <= 8 {
                true => bench.guarding.part = value,
                false => bench.reach(Target::PastRange, true),
            },
            Step::Write(Name::Margin, value) => match (unlocked, value <= 8) {
                (true, true) => bench.guarding.margin = value,
                (true, false) => bench.reach(Target::PastRange, true),
                (false, true) | (false, false) => {}
            },
            Step::Write(Name::Half, value) => match (unlocked, value * 2 <= 8) {
                (true, true) => bench.guarding.margin = value * 2,
                (true, false) => bench.reach(Target::PastRange, true),
                (false, true) | (false, false) => {}
            },
            Step::Write(Name::NudgedTotal, value) => {
                let mut asked = bench.refusing;
                asked.total = value as u16;
                match (unlocked, asked.room().is_ok()) {
                    (true, true) => bench.refusing = asked,
                    (true, false) => bench.reach(Target::RefusedWrite, true),
                    (false, true) | (false, false) => {}
                }
            }
            Step::Write(Name::NudgedPart, value) => {
                let mut asked = bench.refusing;
                asked.part = value as u16;
                match (value <= 100, asked.room().is_ok()) {
                    (true, true) => bench.refusing = asked,
                    (true, false) => {
                        bench.reach(Target::RefusedWrite, true);
                        bench.reach(Target::LockedRefusal, !unlocked);
                    }
                    (false, true) | (false, false) => bench.reach(Target::PastRange, true),
                }
            }
            Step::Write(Name::Pool, value) => match (1..=100).contains(&value) {
                true => {
                    let moved = bench.drawing.pool != value;
                    bench.reach(Target::ReaderFirst, B::READER_FIRST && moved);
                    bench.drawing.pool = value;
                }
                false => bench.reach(Target::PastRange, true),
            },
            Step::Write(Name::Draw, value) => bench.drawing.part = value,
            Step::Write(Name::Supply, value) => {
                match ((1..=100).contains(&value), bench.chain.demand <= value) {
                    (true, true) => bench.chain.supply = value,
                    (true, false) => bench.reach(Target::RefusedShare, true),
                    (false, true) | (false, false) => bench.reach(Target::PastRange, true),
                }
            }
            Step::Write(Name::Demand, value) => match (value <= 100, value <= bench.chain.supply) {
                (true, true) => bench.chain.demand = value,
                (true, false) => bench.reach(Target::RefusedWrite, true),
                (false, true) | (false, false) => bench.reach(Target::PastRange, true),
            },
            Step::Read(_) => {}
            Step::Signal(Task::Margin, value) => {
                if value <= 8 {
                    bench.session.moved |= !unlocked && bench.guarding.margin != value;
                    bench.guarding.margin = value;
                }
            }
            Step::Signal(Task::Part, value) => {
                let mut asked = bench.refusing;
                asked.part = value as u16;
                match (value <= 100, asked.room().is_ok()) {
                    (true, true) => bench.refusing = asked,
                    (true, false) => {
                        bench.reach(Target::RefusedInput, true);
                        bench.reach(Target::LockedRefusal, !unlocked);
                    }
                    (false, true) | (false, false) => {}
                }
            }
            Step::Reset(Reset::Margin) => {
                if unlocked {
                    bench.guarding.margin = Guarding::default().margin;
                }
            }
            Step::Reset(Reset::Total) => {
                let lock = bench.guarding.lock;
                bench.reach(Target::OwnedWrite, lock);
                if !lock {
                    bench.guarding.total = Guarding::default().total;
                }
            }
            Step::Unlock => {
                bench.reach(Target::UnlockAfterMove, !unlocked && bench.session.moved);
                bench.session = Session {
                    unlocked: true,
                    moved: false,
                };
            }
            Step::Lock => bench.session.unlocked = false,
        }
        let now = bench.held();
        let written = matches!(step, Step::Write(..));
        let guarded = matches!(step, Step::Write(Name::Total | Name::Part, _));
        let cleared = held.iter().zip(now).any(|(&was, now)| was && !now);
        bench.reach(Target::ClearedHold, written && cleared);
        bench.reach(
            Target::HeldInput,
            matches!(step, Step::Signal(Task::Margin, _)) && !held[0] && now[0],
        );
        bench.reach(
            Target::LockedConflict,
            guarded && !bench.session.unlocked && now[0],
        );
        bench.reach(
            Target::NoNumber,
            bench.refusing.total == 0 && bench.refusing.part == 0,
        );
        bench
    }
}

/// Whether a session, `unlocked` or not, hears the entry `spec` declares.
fn heard(spec: &RpcSpec, unlocked: bool) -> bool {
    unlocked || !spec.access.is_privileged()
}

/// The name of every privileged entry of `table`.
fn privileged(table: &[RpcSpec]) -> Vec<&'static str> {
    table
        .iter()
        .filter(|spec| spec.access.is_privileged())
        .map(|spec| spec.name)
        .collect()
}

/// Whether `said` names one of the `privileged`.
fn leaks(said: &[u8], privileged: &[&str]) -> bool {
    privileged.iter().any(|name| {
        said.windows(name.len())
            .any(|window| window == name.as_bytes())
    })
}

/// `why` as a reply or a log carries it.
fn text(why: Reason) -> Vec<u8> {
    why.pieces().collect::<String>().into_bytes()
}

/// An entry as an unlocked host reads it.
#[derive(Debug, PartialEq)]
struct Value {
    spec: RpcSpec,
    bytes: Vec<u8>,
}

/// What a host asked of each group, as the device holds it.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Asked {
    guarding: Guarding,
    refusing: Refusing,
    drawing: Drawing,
    chain: Chaining,
}

/// What runs, by the laws: the requests each group last planned, and what the draw leaves, which
/// it keeps while neither its requests nor those it last ran plan.
#[derive(Debug, Clone, Copy)]
struct Runs {
    ran: Asked,
    drawn: u32,
}

impl Default for Runs {
    fn default() -> Self {
        let ran = Asked::default();
        let drawn = ran.drawing.room().expect("the defaults plan");
        Self { ran, drawn }
    }
}

impl Runs {
    /// What runs once a commit leaves `asked`: a holding group runs what plans of it, or what ran.
    fn after(self, asked: Asked) -> Self {
        let pool = asked.drawing.pool;
        let part = [asked.drawing.part, self.ran.drawing.part]
            .into_iter()
            .find(|&part| part <= pool);
        let guarding = match asked.guarding.room() {
            Ok(_) => asked.guarding,
            Err(_) => self.ran.guarding,
        };
        Self {
            ran: Asked {
                guarding,
                drawing: Drawing {
                    pool,
                    part: part.unwrap_or(self.ran.drawing.part),
                },
                ..asked
            },
            drawn: part.map_or(self.drawn, |part| pool - part),
        }
    }
}

/// One group as its laws read it: whether its rule takes its requests, the plan of what last
/// ran, what it shows and why it holds, and what its task was handed if it has one.
struct Ran<V, O> {
    asked: Result<(), Reason>,
    ran: (V, O),
    shown: V,
    conflict: Option<Vec<u8>>,
    handed: Option<Vec<O>>,
}

impl<V: Debug + PartialEq, O: Debug + PartialEq + Copy> Ran<V, O> {
    /// It shows the plan it runs, says why it holds, and its task took that plan once if the
    /// step moved what it runs, which a step that did not left as it was.
    fn keeps(&self, before: &Self, published: bool, said: impl Fn(Vec<u8>) -> Vec<u8>) {
        assert_eq!(self.shown, self.ran.0, "a group shows the plan it runs");
        match (&self.asked, &self.conflict) {
            (Ok(()), Some(conflict)) => {
                assert_eq!(
                    conflict,
                    &Vec::<u8>::new(),
                    "a group that plans holds nothing"
                )
            }
            (Ok(()), None) => {}
            (Err(why), Some(conflict)) => {
                assert_eq!(conflict, &said(text(*why)), "a held group says why")
            }
            (Err(why), None) => panic!("a refusing group always plans, not {why:?}"),
        }
        if !published {
            assert_eq!(
                self.ran, before.ran,
                "a group whose inputs stayed runs what it ran"
            );
        }
        if let Some(handed) = &self.handed {
            assert_eq!(
                handed,
                &Vec::from_iter(published.then_some(self.ran.1)),
                "a task takes the plan once in a commit that moves what it runs"
            );
        }
    }
}

/// What a step may move: the session's `rpc.hash`, every entry of the bench, and each group as
/// its laws read it.
struct Reading {
    hash: u32,
    entries: Vec<Value>,
    guarded: Ran<(u32, u32), Guard>,
    nudged: Ran<(u16, u32), Nudge>,
    pool: Ran<(), Pooled>,
    draw: Ran<u32, Drawn>,
    asked: Asked,
    ran: Asked,
}

impl Reading {
    fn entry(&self, name: &str) -> &Value {
        self.entries
            .iter()
            .find(|value| value.spec.name == name)
            .expect("the bench lists every name a step does")
    }
}

/// What a step's answer is, by its laws.
#[derive(Debug)]
enum Answer {
    /// Nothing.
    Empty,
    /// What the entry holds after it.
    Reads(&'static str),
    /// The number of the last announcement.
    Version,
    /// This error, and this reason after it.
    Refused(RpcError, Vec<u8>),
}

/// What the laws promise of a step from the state before it: its answer, what it logs, and the
/// value a request it writes holds after it.
struct Promise {
    answer: Answer,
    logged: Vec<Vec<u8>>,
    kept: Option<(&'static str, Vec<u8>)>,
}

impl Promise {
    /// Refused with `error` and `why`, moving and logging nothing.
    fn refused(error: RpcError, why: Reason) -> Self {
        Self {
            answer: Answer::Refused(error, text(why)),
            logged: Vec::new(),
            kept: None,
        }
    }
}

/// A device serving a bench of table `B`, whether its session is unlocked, and the number of
/// its last announcement.
struct World<B: Table> {
    device: Harness<B>,
    unlocked: bool,
    version: u32,
    runs: Runs,
}

impl<B: Table> World<B> {
    /// A bench at its defaults, locked, on cells no earlier bench left anything in.
    fn new() -> Self {
        let _ = (taken::<u32>(), taken::<u16>());
        let _ = (handed::<Guard>(), handed::<Nudge>());
        let mut device = harnessed(opened(
            identity(),
            table(B::default()),
            B::default(),
            PASSWORD,
        ));
        let version = device.ask("settings.version", &[]).value().try_into();
        device.heard();
        Self {
            device,
            unlocked: false,
            version: u32::from_le_bytes(version.unwrap()),
            runs: Runs::default(),
        }
    }

    fn read(&mut self) -> Reading {
        let mut listed = Vec::new();
        (self.device.device.settings_mut()).specs(&mut |spec| match spec.method {
            Method::Action => {}
            Method::Prop | Method::Std => listed.push(spec),
        });
        let table = self.device.device.table();
        let entries: Vec<Value> = listed
            .into_iter()
            .map(|spec| {
                let at = table
                    .iter()
                    .position(|listed| listed.name == spec.name)
                    .unwrap();
                let mut bytes = Reply::new();
                self.device
                    .device
                    .value(at, &mut bytes)
                    .expect("an entry reads");
                Value {
                    spec,
                    bytes: bytes.to_vec(),
                }
            })
            .collect();
        let bytes = |name: &str| {
            &entries
                .iter()
                .find(|value| value.spec.name == name)
                .unwrap()
                .bytes
        };
        let number = |name: &str| {
            bytes(name)
                .iter()
                .rev()
                .fold(0u32, |number, &byte| number << 8 | u32::from(byte))
        };
        let conflict = |name: &str| Some(bytes(name).clone());
        let asked = Asked {
            guarding: Guarding {
                lock: number("guarded.lock") == 1,
                total: number("guarded.total"),
                part: number("guarded.part"),
                margin: number("guarded.margin"),
            },
            refusing: Refusing {
                total: number("nudged.total") as u16,
                part: number("nudged.part") as u16,
            },
            drawing: Drawing {
                pool: number("pool.total"),
                part: number("draw.part"),
            },
            chain: Chaining {
                supply: number("supply.total"),
                demand: number("demand.part"),
            },
        };
        self.runs = self.runs.after(asked);
        let Runs { ran, drawn } = self.runs;
        let room = ran.guarding.room().expect("a group runs a plan");
        let left = ran.refusing.room().expect("a group runs a plan");
        Reading {
            hash: self.device.device.hash(),
            guarded: Ran {
                asked: asked.guarding.room().map(drop),
                ran: ((ran.guarding.margin / 2, room.min(drawn)), Guard { room }),
                shown: (number("guarded.margin.half"), number("guarded.room")),
                conflict: conflict("guarded.conflict"),
                handed: Some(handed()),
            },
            nudged: Ran {
                asked: asked.refusing.room().map(drop),
                ran: ((left, ran.refusing.ratio().to_bits()), Nudge { room: left }),
                shown: (number("nudged.room") as u16, number("nudged.ratio")),
                conflict: None,
                handed: Some(handed()),
            },
            pool: Ran {
                asked: Ok(()),
                ran: (
                    (),
                    Pooled {
                        total: ran.drawing.pool,
                    },
                ),
                shown: (),
                conflict: conflict("pool.conflict"),
                handed: None,
            },
            draw: Ran {
                asked: asked.drawing.room().map(drop),
                ran: (drawn, Drawn { room: drawn }),
                shown: number("draw.room"),
                conflict: conflict("draw.conflict"),
                handed: None,
            },
            asked,
            ran,
            entries,
        }
    }

    /// The request a write of `value` to `name` moves, what it gives it, and what the facts and
    /// the refusing rule refuse of that from `before`: a value past the request's range, or the rule's reason.
    fn staged(
        &mut self,
        before: &Reading,
        name: Name,
        value: u32,
    ) -> (&'static str, Vec<u8>, Option<Refusal>) {
        let args = name.args(value);
        let mut staged = None;
        let board = self.device.device.settings_mut();
        (0..).map_while(B::place).for_each(|place| {
            entry(board, place, &mut |spec, found| match found {
                Found::Field(parts, field) if spec.name == name.rpc() => {
                    let mut put = Reply::new();
                    let Ok(Reached::Written(request)) = parts.reach(field, &args, &mut put) else {
                        panic!("a step writes through a request or a view");
                    };
                    staged = Some((request, put.to_vec()));
                }
                Found::Field(..) | Found::Value(_) => {}
            })
        });
        let (request, staged) = staged.expect("the bench lists every name a step writes");
        let table = self.device.device.table();
        let request = table
            .iter()
            .find(|spec| spec.name == request)
            .unwrap()
            .clone();
        let number = staged
            .iter()
            .rev()
            .fold(0, |number, &byte| number << 8 | i64::from(byte));
        let past = request
            .facts
            .range
            .is_some_and(|range| !range.holds_int(number));
        let range = past.then(|| Refusal::from(RpcError::Range));
        let Asked {
            refusing, chain, ..
        } = before.asked;
        let rule = match name {
            Name::NudgedTotal => Refusing {
                total: value as u16,
                ..refusing
            }
            .room()
            .err(),
            Name::NudgedPart => Refusing {
                part: value as u16,
                ..refusing
            }
            .room()
            .err(),
            Name::Supply => Chaining {
                supply: value,
                ..chain
            }
            .room()
            .err(),
            Name::Demand => Chaining {
                demand: value,
                ..chain
            }
            .room()
            .err(),
            Name::Lock
            | Name::Total
            | Name::Part
            | Name::Margin
            | Name::Half
            | Name::Pool
            | Name::Draw => None,
        };
        (request.name, staged, range.or(rule.map(Refusal::from)))
    }

    /// What the laws promise of a write of `value` to `name` from `before`, answered with
    /// `answer` once it is taken.
    fn written(&mut self, before: &Reading, name: Name, value: u32, answer: Answer) -> Promise {
        let (request, staged, refusal) = self.staged(before, name, value);
        let owner = match before.entry(request).spec.facts.relation {
            Relation::OwnedBy(owner) => Some(before.entry(owner)),
            Relation::None
            | Relation::ViewOf(_)
            | Relation::UpperLimitOf(_)
            | Relation::LowerLimitOf(_) => None,
        };
        if !heard(&before.entry(name.rpc()).spec, self.unlocked) {
            return Promise::refused(RpcError::NotFound, Reason::NONE);
        }
        if let Some(owner) = owner.filter(|owner| owner.bytes == [1]) {
            return Promise::refused(RpcError::ReadOnly, owner.spec.name.into());
        }
        match refusal {
            Some(refusal) => Promise::refused(refusal.error, refusal.why),
            None => Promise {
                answer,
                logged: Vec::new(),
                kept: Some((request, staged)),
            },
        }
    }

    /// What the laws promise of `step` from `before`, the state it starts from.
    fn promise(&mut self, before: &Reading, step: &Step) -> Promise {
        let unlocked = self.unlocked;
        match *step {
            Step::Write(name, value) => {
                self.written(before, name, value, Answer::Reads(name.rpc()))
            }
            Step::Reset(reset) => {
                let (name, value) = reset.request();
                self.written(before, name, value, Answer::Empty)
            }
            Step::Signal(task, value) => {
                let (request, staged, refusal) = self.staged(before, task.name(), value);
                let entry = before.entry(request);
                let (logged, kept) = match refusal.map(|refusal| refusal.why) {
                    Some(Reason::NONE) => (vec![text(entry.spec.name.into())], &entry.bytes),
                    Some(why) => (vec![text(why)], &entry.bytes),
                    None => (Vec::new(), &staged),
                };
                Promise {
                    answer: Answer::Version,
                    logged,
                    kept: Some((request, kept.clone())),
                }
            }
            Step::Read(name) => match heard(&before.entry(name).spec, unlocked) {
                true => Promise {
                    answer: Answer::Reads(name),
                    logged: Vec::new(),
                    kept: None,
                },
                false => Promise::refused(RpcError::NotFound, Reason::NONE),
            },
            Step::Lock if !unlocked => Promise::refused(RpcError::NotFound, Reason::NONE),
            Step::Unlock | Step::Lock => Promise {
                answer: Answer::Empty,
                logged: Vec::new(),
                kept: None,
            },
        }
    }

    /// Take `step`.
    fn take(&mut self, step: &Step) {
        let (name, args) = match *step {
            Step::Write(name, value) => (name.rpc(), name.args(value)),
            Step::Read(name) => (name, Vec::new()),
            Step::Signal(Task::Margin, value) => {
                cell::<u32>().lock().unwrap().replace(value);
                ("settings.version", Vec::new())
            }
            Step::Signal(Task::Part, value) => {
                cell::<u16>().lock().unwrap().replace(value as u16);
                ("settings.version", Vec::new())
            }
            Step::Reset(reset) => (reset.rpc(), Vec::new()),
            Step::Unlock => {
                self.unlocked = true;
                ("dev.priv", PASSWORD.as_bytes().to_vec())
            }
            Step::Lock => {
                self.unlocked = false;
                ("dev.priv.lock", Vec::new())
            }
        };
        self.device.ask(name, &args);
    }
}

/// The laws one commit keeps on a bench of table `B`.
struct Commits<B>(PhantomData<B>);

impl<B: Table> StateMachineTest for Commits<B> {
    type SystemUnderTest = World<B>;
    type Reference = Benches<B>;

    fn init_test(_: &Bench) -> World<B> {
        World::new()
    }

    fn apply(mut world: World<B>, _: &Bench, step: Step) -> World<B> {
        let (before, unlocked) = (world.read(), world.unlocked);
        let promise = world.promise(&before, &step);
        world.take(&step);
        let [asker, listener] = world.device.heard();
        let after = world.read();
        let owed = world.device.tick(BOOT + AUTOSAVE_INTERVAL).is_some();
        let (locked, unlocking) = (!world.unlocked, !unlocked && world.unlocked);
        let privileged = privileged(world.device.device.table());
        let said = |said: Vec<u8>| match locked && leaks(&said, &privileged) {
            true => PRIVILEGED.as_bytes().to_vec(),
            false => said,
        };
        let Some((Heard::Answered(answered), everywhere)) = asker.split_last() else {
            panic!("{step:?} is answered last");
        };
        assert_eq!(
            everywhere, listener,
            "every port hears what {step:?} announces and logs, in one order"
        );
        let reached: Vec<&Heard> = asker
            .iter()
            .filter(|heard| match heard {
                Heard::Announced(name, value, _) => {
                    privileged.contains(&name.as_str()) || leaks(value, &privileged)
                }
                Heard::Logged(said) | Heard::Answered(Ok(said) | Err((_, said))) => {
                    leaks(said, &privileged)
                }
            })
            .filter(|_| locked)
            .collect();
        assert_eq!(
            reached,
            Vec::<&Heard>::new(),
            "a locked port hears nothing privileged of {step:?}"
        );
        let (announced, numbers): (Vec<_>, Vec<_>) = everywhere
            .iter()
            .filter_map(|heard| match heard {
                Heard::Announced(name, value, number) => {
                    Some(((name.clone(), value.clone()), *number))
                }
                Heard::Logged(_) | Heard::Answered(_) => None,
            })
            .unzip();
        let logged: Vec<Vec<u8>> = everywhere
            .iter()
            .filter_map(|heard| match heard {
                Heard::Logged(said) => Some(said.clone()),
                Heard::Announced(..) | Heard::Answered(_) => None,
            })
            .collect();
        let pairs = || after.entries.iter().zip(&before.entries);
        let moved = |which: fn(&Value) -> bool| {
            pairs().any(|(now, was)| which(now) && now.bytes != was.bytes)
        };
        let hashed = (after.hash != before.hash)
            .then(|| ("rpc.hash".to_owned(), after.hash.to_le_bytes().to_vec()));
        let (hash, rest) = announced.split_at(usize::from(hashed.is_some()));
        assert_eq!(
            hash,
            Vec::from_iter(hashed),
            "{step:?} announces the rpc.hash it moves first"
        );
        let mut announced = rest.to_vec();
        let mut expected: Vec<(String, Vec<u8>)> = pairs()
            .filter(|(now, was)| {
                heard(&now.spec, world.unlocked)
                    && (now.bytes != was.bytes || unlocking && now.spec.access.is_privileged())
            })
            .map(|(now, _)| (now.spec.name.to_owned(), now.bytes.clone()))
            .collect();
        announced.sort();
        expected.sort();
        assert_eq!(
            announced, expected,
            "{step:?} announces what it moved, once"
        );
        let count = numbers.len() as u32;
        assert!(
            numbers
                .into_iter()
                .eq(world.version + 1..=world.version + count),
            "{step:?} numbers its announcements in turn"
        );
        world.version += count;
        let (was, now) = (before.ran, after.ran);
        let pool = was.drawing.pool != now.drawing.pool;
        let draw = pool || was.drawing.part != now.drawing.part;
        after
            .guarded
            .keeps(&before.guarded, draw || was.guarding != now.guarding, said);
        after
            .nudged
            .keeps(&before.nudged, was.refusing != now.refusing, said);
        after.pool.keeps(&before.pool, pool, said);
        after.draw.keeps(&before.draw, draw, said);
        assert_eq!(
            owed,
            moved(|value| value.spec.access.contains(Access::PERSISTENT)),
            "{step:?} owes a save if it moved a stored request"
        );
        let answer = match promise.answer {
            Answer::Empty => Ok(Vec::new()),
            Answer::Reads(name) => Ok(after.entry(name).bytes.clone()),
            Answer::Version => Ok(world.version.to_le_bytes().to_vec()),
            Answer::Refused(error, why) => {
                assert_eq!(
                    after.entries, before.entries,
                    "{step:?} is refused and moves nothing"
                );
                Err((error, said(why)))
            }
        };
        assert_eq!(answered, &answer, "{step:?} answers as its laws say");
        assert_eq!(
            logged,
            Vec::from_iter(promise.logged.into_iter().map(said)),
            "{step:?} logs as its laws say"
        );
        if let Some((request, value)) = &promise.kept {
            assert_eq!(
                &after.entry(request).bytes,
                value,
                "{step:?} leaves {request} as its laws say"
            );
        }
        world
    }
}

prop_state_machine! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Every commit keeps its laws with groups listed in the order their shares flow.
    #[test]
    fn a_commit_keeps_its_laws_on_a_table_listed_as_its_shares_flow(sequential 1..40 => Commits<Forward>);

    /// And with every group listed before the one whose share it reads.
    #[test]
    fn a_commit_keeps_its_laws_on_a_table_listed_against_its_shares(sequential 1..40 => Commits<Backward>);
}

/// How many of a fixed sample of runs of `Benches<B>` reach each of `targets`.
fn reached<B: Table>(targets: &[Target]) -> Vec<(Target, usize)> {
    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let cases = Benches::<B>::sequential_strategy(1..40);
    let runs: Vec<Vec<Target>> = (0..200)
        .map(|_| {
            let (bench, steps, _) = cases.new_tree(&mut runner).unwrap().current();
            steps.iter().fold(bench, Benches::<B>::apply).reached
        })
        .collect();
    targets
        .iter()
        .map(|&target| {
            (
                target,
                runs.iter().filter(|run| run.contains(&target)).count(),
            )
        })
        .collect()
}

/// Each target is reached in a tenth of the runs or more, by the tables that can reach it.
#[test]
fn every_target_is_reached() {
    let every = [
        Target::ClearedHold,
        Target::HeldInput,
        Target::RefusedWrite,
        Target::RefusedInput,
        Target::LockedRefusal,
        Target::PastRange,
        Target::LockedConflict,
        Target::UnlockAfterMove,
        Target::OwnedWrite,
        Target::NoNumber,
        Target::RefusedShare,
    ];
    let reached = [
        reached::<Forward>(&every),
        reached::<Backward>(&[&every[..], &[Target::ReaderFirst]].concat()),
    ]
    .concat();
    assert!(
        reached.iter().all(|&(_, runs)| runs >= 20),
        "runs of 200 per target: {reached:?}"
    );
}
