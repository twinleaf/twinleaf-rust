//! One commit from any source, on a table of every kind of group in either order: what each step
//! moves, announces, hands its tasks and answers is what the device's laws say of it.

use core::fmt::Debug;
use core::marker::PhantomData;

use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest_state_machine::{prop_state_machine, ReferenceStateMachine, StateMachineTest};
use twinleaf_proto::packet::PacketType;
use twinleaf_proto::rpc::RpcError;
use twinleaf_proto::settings::Setting as Announcement;

use super::{cell, logs, taken, Draw, Drawn, Pool, Pooled};
use crate::device::tests::{harnessed, identity, opened, table, Harness, BOOT, PASSWORD};
use crate::device::{Entry, Group, Reason, Refusal};
use crate::device::{AUTOSAVE_INTERVAL, PRIVILEGED};
use crate::rpc::{Access, Publish, Relation, Reply, RpcSpec};

/// A task that keeps, on this thread, each value it is handed.
struct Kept;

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
fn handed<T: Send + 'static>() -> Vec<T> {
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
        const drawn as "draw.drawn": Drawn =
            cell::<Drawn>().lock().unwrap().unwrap_or(Drawn { room: 6 });
        /// Whether a task holds the total, for developers.
        request lock: bool = false, privileged;
        /// The whole.
        request total: u32 [owned by "guarded.lock"] = 10, 1..=100, persistent;
        /// The part.
        request part: u32 = 4, 0..=8;
        /// What is held back, for developers.
        request margin: u32 = 2, 0..=8, privileged;
        input cell::<u32>() => margin;
        room (total, part, margin) = total
            .checked_sub(part + margin)
            .ok_or("guarded.margin and the part exceed the total")?;
        /// The margin in halves; a write moves it.
        view half as "margin.half": u32 (margin) = margin / 2, put margin () = |half| half * 2;
        /// What is left, at most what the draw leaves.
        view left as "room": u32 (room; drawn) = room.min(drawn.room);
        /// What the task runs.
        output guard: Guard (room) => &Kept;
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
        room (total, part) = total.checked_sub(part).ok_or("the part exceeds nudged.total")?;
        /// What the part leaves.
        view left as "room": u16 (room) = room;
        /// The part as a share of the total, no number when both are zero.
        view ratio as "ratio": f32 (part, total) = f32::from(part) / f32::from(total);
        /// What the part's task runs.
        output nudge: Nudge (room) => &Kept;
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
    }
}

crate::settings! {
    /// The bench's groups against the order their shares flow.
    pub struct Backward {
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
trait Table: Group + Default + 'static {
    /// Whether a group is listed before one whose share it reads.
    const READER_FIRST: bool;

    /// Its groups.
    fn parts(&self) -> (&Guarded, &Nudged, &Pool, &Draw);
}

impl Table for Forward {
    const READER_FIRST: bool = false;

    fn parts(&self) -> (&Guarded, &Nudged, &Pool, &Draw) {
        (&self.guarded, &self.nudged, &self.pool, &self.draw)
    }
}

impl Table for Backward {
    const READER_FIRST: bool = true;

    fn parts(&self) -> (&Guarded, &Nudged, &Pool, &Draw) {
        (&self.guarded, &self.nudged, &self.pool, &self.draw)
    }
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
        }
    }

    /// `value` as its RPC takes it.
    fn args(self, value: u32) -> Vec<u8> {
        match self {
            Self::Lock => vec![value as u8],
            Self::NudgedTotal | Self::NudgedPart => (value as u16).to_le_bytes().to_vec(),
            Self::Total | Self::Part | Self::Margin | Self::Half | Self::Pool | Self::Draw => {
                value.to_le_bytes().to_vec()
            }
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
    Read(Name),
    /// A task signals its request this value, which the next request takes.
    Signal(Task, u32),
    /// A host puts a request back at its default.
    Reset(Reset),
    /// A host unlocks the session.
    Unlock,
    /// A host locks it.
    Lock,
}

/// The guarded group's requests: it holds while the part and margin exceed the total, and the
/// lock owns the total.
#[derive(Debug, Clone)]
struct Guarding {
    lock: bool,
    total: u32,
    part: u32,
    margin: u32,
}

impl Default for Guarding {
    fn default() -> Self {
        let requests = Guarded::new().requests();
        Self {
            lock: requests.lock,
            total: requests.total,
            part: requests.part,
            margin: requests.margin,
        }
    }
}

impl Guarding {
    fn held(&self) -> bool {
        self.part + self.margin > self.total
    }
}

/// The pool and the part drawn from it, which holds while the part exceeds the pool.
#[derive(Debug, Clone)]
struct Drawing {
    pool: u32,
    part: u32,
}

impl Default for Drawing {
    fn default() -> Self {
        Self {
            pool: Pool::new().requests().total,
            part: Draw::new().requests().part,
        }
    }
}

impl Drawing {
    fn held(&self) -> bool {
        self.part > self.pool
    }
}

/// The refusing group's requests, which refuse a part past the total.
#[derive(Debug, Clone)]
struct Refusing {
    total: u16,
    part: u16,
}

impl Default for Refusing {
    fn default() -> Self {
        let requests = Nudged::new().requests();
        Self {
            total: requests.total,
            part: requests.part,
        }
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
}

/// A bench as the steps leave it: each group's requests, the session, and the targets reached.
#[derive(Debug, Clone, Default)]
struct Bench {
    guarding: Guarding,
    drawing: Drawing,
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
        [self.guarding.held(), self.drawing.held()]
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
        let moved = guarding.margin != Guarding::default().margin;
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
            ][..],
        );
        prop_oneof![
            8 => (names.clone(), 0..12u32).prop_map(|(name, value)| Step::Write(name, value)),
            near(!guarding.held(), 3) => (1..6u32).prop_map(|value| Step::Write(Name::Total, value)),
            near(guarding.held() || guarding.lock, 6) => (6..=100u32).prop_map(|value| Step::Write(Name::Total, value)),
            near(drawing.held(), 6) => (4..=100u32).prop_map(|value| Step::Write(Name::Pool, value)),
            near(session.unlocked, 3) => (0..2u32).prop_map(|value| Step::Write(Name::Lock, value)),
            near(session.unlocked && refusing.part == 0, 4) => Just(Step::Write(Name::NudgedTotal, 0)),
            near(session.unlocked, 2) => Just(Step::Write(Name::NudgedPart, 0)),
            3 => (0..12u32).prop_map(|value| Step::Signal(Task::Margin, value)),
            3 => (0..14u32).prop_map(|value| Step::Signal(Task::Part, value)),
            near(session.unlocked && moved, 4) => Just(Step::Reset(Reset::Margin)),
            near(guarding.lock || guarding.total != Guarding::default().total, 3) => Just(Step::Reset(Reset::Total)),
            near(session.unlocked && !moved, 4) => (3..=8u32).prop_map(|value| Step::Write(Name::Margin, value)),
            near(!session.unlocked, 3 + 6 * u32::from(session.moved)) => Just(Step::Unlock),
            near(session.unlocked && moved, 4) => Just(Step::Lock),
            2 => names.prop_map(Step::Read),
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
                match (unlocked, bench.refusing.part <= value as u16) {
                    (true, true) => bench.refusing.total = value as u16,
                    (true, false) => bench.reach(Target::RefusedWrite, true),
                    (false, true) | (false, false) => {}
                }
            }
            Step::Write(Name::NudgedPart, value) => {
                match (value <= 100, value as u16 <= bench.refusing.total) {
                    (true, true) => bench.refusing.part = value as u16,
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
            Step::Read(_) => {}
            Step::Signal(Task::Margin, value) => {
                if value <= 8 {
                    bench.session.moved |= !unlocked && bench.guarding.margin != value;
                    bench.guarding.margin = value;
                }
            }
            Step::Signal(Task::Part, value) => {
                match (value <= 100, value as u16 <= bench.refusing.total) {
                    (true, true) => bench.refusing.part = value as u16,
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

/// The entry `spec` declares as a session, `unlocked` or not, reads its name.
fn named(spec: &RpcSpec, unlocked: bool) -> Reason {
    match heard(spec, unlocked) {
        true => spec.name.into(),
        false => PRIVILEGED.into(),
    }
}

/// Why `refusal` refuses, as a session, `unlocked` or not, reads it.
fn shown(refusal: Refusal, unlocked: bool) -> Reason {
    match refusal.privileged && !unlocked {
        true => PRIVILEGED.into(),
        false => refusal.why,
    }
}

/// `why` as a reply or a log carries it.
fn text(why: Reason) -> Vec<u8> {
    why.pieces().collect::<String>().into_bytes()
}

/// An entry as an unlocked host reads it, and whether it is a request.
#[derive(Debug, PartialEq)]
struct Value {
    spec: RpcSpec,
    request: bool,
    bytes: Vec<u8>,
}

/// One group as its laws read it: the plan of its requests, the views and outputs it holds,
/// its conflict if it holds writes, and what its task was handed if it has one.
struct Ran<V, O> {
    planned: Result<(V, O), Refusal>,
    held: (V, O),
    conflict: Option<Reason>,
    handed: Option<Vec<O>>,
}

impl<V: Debug + PartialEq, O: Debug + PartialEq + Copy> Ran<V, O> {
    /// It holds its plan, or what it held before and says why; its task took the plan once if
    /// the step published, and nothing otherwise.
    fn keeps(&self, before: &Self, published: bool, unlocked: bool) {
        match (&self.planned, self.conflict) {
            (Ok(plan), Some(conflict)) => assert_eq!(
                (&self.held, conflict),
                (plan, Reason::NONE),
                "a group holds its plan"
            ),
            (Ok(plan), None) => assert_eq!(&self.held, plan, "a refusing group holds its plan"),
            (Err(refusal), Some(conflict)) => assert_eq!(
                (&self.held, conflict),
                (&before.held, shown(*refusal, unlocked)),
                "a held group keeps its last plan and says why"
            ),
            (Err(refusal), None) => panic!("a refusing group always plans, not {refusal:?}"),
        }
        let planned = self.planned.as_ref().ok().filter(|_| published);
        if let Some(handed) = &self.handed {
            assert_eq!(
                handed,
                &Vec::from_iter(planned.map(|&(_, output)| output)),
                "a task takes the plan once in a commit that publishes"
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

/// What a host heard of a step on its own lane: the announcements and their numbers, whether
/// they and the logs all came ahead of the answer, and the answer.
struct Asked {
    announced: Vec<(String, Vec<u8>)>,
    numbers: Vec<u32>,
    first: bool,
    answer: Result<Vec<u8>, (RpcError, Vec<u8>)>,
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
}

impl<B: Table> World<B> {
    /// A bench at its defaults, locked, on cells no earlier bench left anything in.
    fn new() -> Self {
        let _ = (
            taken::<Pooled>(),
            taken::<Drawn>(),
            taken::<u32>(),
            taken::<u16>(),
        );
        let _ = (handed::<Guard>(), handed::<Nudge>());
        let mut device = harnessed(opened(
            identity(),
            table(B::default()),
            B::default(),
            PASSWORD,
        ));
        let version = device.ask("settings.version", &[]).value().try_into();
        logs(&mut device);
        Self {
            device,
            unlocked: false,
            version: u32::from_le_bytes(version.unwrap()),
        }
    }

    fn read(&mut self) -> Reading {
        let mut entries = Vec::new();
        self.device.device.settings_mut().entries(&mut |entry| {
            let (spec, mut bytes) = (entry.spec(), Reply::new());
            let request = match entry {
                Entry::Setting(cell) => cell
                    .rpc(&[], &mut bytes)
                    .map(|_| spec.access.granted().contains(Access::WRITE)),
                Entry::View(view) => view.read(&mut bytes).map(|()| false),
                Entry::Diagnostic(_) | Entry::Action(_) => return,
            };
            entries.push(Value {
                spec,
                request: request.expect("an entry reads"),
                bytes: bytes.to_vec(),
            });
        });
        let (guarded, nudged, pool, draw) = self.device.device.settings().parts();
        Reading {
            hash: self.device.device.hash(),
            entries,
            guarded: Ran {
                planned: Guarded::plan(&guarded.requests())
                    .map(|plan| ((plan.half, plan.left), plan.guard)),
                held: ((guarded.half.get(), guarded.left.get()), guarded.guard),
                conflict: Some(guarded.conflict.get()),
                handed: Some(handed()),
            },
            nudged: Ran {
                planned: Nudged::plan(&nudged.requests())
                    .map(|plan| ((plan.left, plan.ratio.to_bits()), plan.nudge)),
                held: (
                    (nudged.left.get(), nudged.ratio.get().to_bits()),
                    nudged.nudge,
                ),
                conflict: None,
                handed: Some(handed()),
            },
            pool: Ran {
                planned: Pool::plan(&pool.requests()).map(|plan| ((), plan.pooled)),
                held: ((), pool.pooled),
                conflict: Some(pool.conflict.get()),
                handed: None,
            },
            draw: Ran {
                planned: Draw::plan(&draw.requests()).map(|plan| (plan.left, plan.drawn)),
                held: (draw.left.get(), draw.drawn),
                conflict: Some(draw.conflict.get()),
                handed: None,
            },
        }
    }

    /// The request a write of `value` to `name` moves, what it gives it, and what the facts and
    /// the refusing rule refuse of that: a value past the request's range, or the rule's reason.
    fn staged(&mut self, name: Name, value: u32) -> (&'static str, Vec<u8>, Option<Refusal>) {
        let args = name.args(value);
        let mut staged = None;
        self.device
            .device
            .settings_mut()
            .entries(&mut |entry| match entry {
                Entry::Setting(cell) if cell.name() == name.rpc() => {
                    staged = Some((cell.spec(), args.clone()))
                }
                Entry::View(view) if view.spec().name == name.rpc() => {
                    let mut put = Reply::new();
                    let _ = view.put(&args, &mut put);
                    staged = Some((view.request().spec(), put.to_vec()));
                }
                Entry::Setting(_) | Entry::View(_) | Entry::Diagnostic(_) | Entry::Action(_) => {}
            });
        let (request, staged) = staged.expect("the bench lists every name a step writes");
        let number = staged
            .iter()
            .rev()
            .fold(0, |number, &byte| number << 8 | i64::from(byte));
        let past = request
            .facts
            .range
            .is_some_and(|range| !range.holds_int(number));
        let range = past.then(|| Refusal::from(RpcError::Range));
        let mut requests = self.device.device.settings().parts().1.requests();
        match name {
            Name::NudgedTotal => requests.total = value as u16,
            Name::NudgedPart => requests.part = value as u16,
            Name::Lock
            | Name::Total
            | Name::Part
            | Name::Margin
            | Name::Half
            | Name::Pool
            | Name::Draw => return (request.name, staged, range),
        }
        (
            request.name,
            staged,
            range.or(Nudged::plan(&requests).err()),
        )
    }

    /// What the laws promise of a write of `value` to `name` from `before`, answered with
    /// `answer` once it is taken.
    fn written(&mut self, before: &Reading, name: Name, value: u32, answer: Answer) -> Promise {
        let (request, staged, refusal) = self.staged(name, value);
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
            return Promise::refused(RpcError::ReadOnly, named(&owner.spec, self.unlocked));
        }
        match refusal {
            Some(refusal) => Promise::refused(refusal.error, shown(refusal, self.unlocked)),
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
                let (request, staged, refusal) = self.staged(task.name(), value);
                let entry = before.entry(request);
                let (logged, kept) = match refusal.map(|refusal| shown(refusal, unlocked)) {
                    Some(Reason::NONE) => (vec![text(named(&entry.spec, unlocked))], &entry.bytes),
                    Some(why) => (vec![text(why)], &entry.bytes),
                    None => (Vec::new(), &staged),
                };
                Promise {
                    answer: Answer::Version,
                    logged,
                    kept: Some((request, kept.clone())),
                }
            }
            Step::Read(name) => match heard(&before.entry(name.rpc()).spec, unlocked) {
                true => Promise {
                    answer: Answer::Reads(name.rpc()),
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

    /// Take `step`, and what the asking host heard.
    fn take(&mut self, step: &Step) -> Asked {
        let (name, args) = match *step {
            Step::Write(name, value) => (name.rpc(), name.args(value)),
            Step::Read(name) => (name.rpc(), Vec::new()),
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
        let sent = self.device.ask(name, &args);
        let views = sent.views();
        let settings = views
            .iter()
            .filter(|view| view.header.ptype == PacketType::SETTING);
        Asked {
            announced: sent.announced(),
            numbers: settings
                .map(|view| Announcement::parse(view.payload).unwrap().seq.unwrap())
                .collect(),
            first: views
                .iter()
                .rev()
                .skip(1)
                .all(|view| [PacketType::SETTING, PacketType::LOG].contains(&view.header.ptype)),
            answer: sent
                .answer()
                .map(<[u8]>::to_vec)
                .map_err(|error| (error, sent.why())),
        }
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
        let asked = world.take(&step);
        let after = world.read();
        let everywhere = world.device.lanes.events.announced();
        let logged = logs(&mut world.device);
        let owed = world.device.tick(BOOT + AUTOSAVE_INTERVAL).is_some();
        let unlocking = !unlocked && world.unlocked;
        let pairs = || after.entries.iter().zip(&before.entries);
        let moved = |which: fn(&Value) -> bool| {
            pairs().any(|(now, was)| which(now) && now.bytes != was.bytes)
        };
        let hashed = (after.hash != before.hash)
            .then(|| ("rpc.hash".to_owned(), after.hash.to_le_bytes().to_vec()));
        let (hash, rest) = asked.announced.split_at(usize::from(hashed.is_some()));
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
        assert!(asked.first, "{step:?} announces ahead of its answer");
        let count = asked.numbers.len() as u32;
        assert!(
            asked
                .numbers
                .iter()
                .copied()
                .eq(world.version + 1..=world.version + count),
            "{step:?} numbers its announcements in turn"
        );
        world.version += count;
        assert_eq!(
            everywhere, asked.announced,
            "every port hears what {step:?} announces"
        );
        let published = moved(|value| value.request);
        after
            .guarded
            .keeps(&before.guarded, published, world.unlocked);
        after
            .nudged
            .keeps(&before.nudged, published, world.unlocked);
        after.pool.keeps(&before.pool, published, world.unlocked);
        after.draw.keeps(&before.draw, published, world.unlocked);
        assert_eq!(
            owed,
            moved(|value| value.spec.access.contains(Access::PERSISTENT)),
            "{step:?} owes a save if it moved a stored request"
        );
        let answer = match promise.answer {
            Answer::Empty => Ok(Vec::new()),
            Answer::Reads(name) => Ok(after.entry(name).bytes.clone()),
            Answer::Version => Ok(world.version.to_le_bytes().to_vec()),
            Answer::Refused(error, ref why) => {
                assert_eq!(
                    after.entries, before.entries,
                    "{step:?} is refused and moves nothing"
                );
                Err((error, why.clone()))
            }
        };
        assert_eq!(asked.answer, answer, "{step:?} answers as its laws say");
        assert_eq!(logged, promise.logged, "{step:?} logs as its laws say");
        if let Some((request, value)) = &promise.kept {
            assert_eq!(
                &after.entry(request).bytes,
                value,
                "{step:?} leaves {request} as its laws say"
            );
        }
        if !world.unlocked {
            let privileged: Vec<&str> = after
                .entries
                .iter()
                .filter(|value| value.spec.access.is_privileged())
                .map(|value| value.spec.name)
                .collect();
            let replied = match &asked.answer {
                Ok(value) => value,
                Err((_, why)) => why,
            };
            let said = asked
                .announced
                .iter()
                .map(|(_, value)| value)
                .chain(&logged)
                .chain([replied])
                .chain(
                    after
                        .entries
                        .iter()
                        .filter(|value| heard(&value.spec, false))
                        .map(|value| &value.bytes),
                );
            let leaks = said
                .flat_map(|said| {
                    privileged.iter().filter(move |name| {
                        said.windows(name.len())
                            .any(|window| window == name.as_bytes())
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(
                leaks,
                Vec::<&&str>::new(),
                "a locked session hears no privileged name of {step:?}"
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
