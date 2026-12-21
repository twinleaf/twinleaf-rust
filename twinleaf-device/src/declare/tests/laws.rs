//! What a commit promises a host and the tasks, on groups that read each other's shares listed
//! against the order the values flow.

use core::any::TypeId;
use core::cell::Cell;
use core::sync::atomic::{AtomicU32, Ordering};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use twinleaf_proto::rpc::Method;

use super::commits::{handed, Forward, Kept};
use super::{cell, read, serving, taken, Drawn, Pool};
use crate::declare::{Board, Process, Readout, Sample, Value};
use crate::device::tests::{asking, image, Harness, Heard, BOOT, PASSWORD, POWERED};
use crate::device::{Input, Load, Refusal, Restart, PRIVILEGED};
use crate::rpc::{Access, Kind, Publish, Reply, RpcSpec};
use twinleaf_proto::rpc::RpcError;

thread_local! {
    /// How many plans each task was handed on this thread, by the type it runs.
    static RUNS: RefCell<HashMap<TypeId, u32>> = RefCell::new(HashMap::new());
    /// The samples of a commit's consequences taken on this thread.
    static SNAPSHOTS: Cell<u32> = const { Cell::new(0) };
    /// What [`ticking`] counts, a step each time it is sampled.
    static TICKS: Cell<u32> = const { Cell::new(0) };
    /// What [`Applying`] last applied.
    static APPLIED: Cell<u32> = const { Cell::new(0) };
    /// The level [`Pegging`] holds, and the most it takes.
    static PEGGED: Cell<(u32, u32)> = const { Cell::new((0, 10)) };
}

/// A task that counts each plan it is handed, by the type it runs.
struct Runs;

impl<T: 'static> Publish<T> for Runs {
    fn publish(&self, _: T) {
        RUNS.with_borrow_mut(|runs| *runs.entry(TypeId::of::<T>()).or_default() += 1);
    }
}

/// How many plans the task of `T` was handed on this thread.
fn runs<T: 'static>() -> u32 {
    RUNS.with_borrow(|runs| runs.get(&TypeId::of::<T>()).copied().unwrap_or(0))
}

/// A readout of nothing that counts the samples of a commit's consequences it is in.
struct Paced;

impl Readout for Paced {
    fn read(&self, _: &mut dyn FnMut(RpcSpec, &dyn Value)) {}

    fn sample(&mut self, which: Sample<'_>, _: &mut dyn FnMut(&'static str)) {
        if which == Sample::Consequences {
            SNAPSHOTS.set(SNAPSHOTS.get() + 1);
        }
    }
}

impl crate::declare::Counted for Paced {
    const ENTRIES: usize = 0;
}

/// A value one group plans and the groups after it read.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Carried {
    /// The value.
    value: u32,
}

/// What [`Head`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Began {
    /// The value.
    value: u32,
}

/// What [`Link`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Passed {
    /// The value.
    value: u32,
}

/// What [`Tail`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ended {
    /// The value.
    value: u32,
}

crate::plan! {
    /// The source of the value the others read.
    pub struct Head as "head" hold {
        /// The value.
        request level: u32 = 1;
        value = level;
        /// The value, for the groups after it.
        share out: Carried { value };
        /// What its task runs.
        output run: Began { value } => &Runs;
    }
}

crate::plan! {
    /// A group that scales what [`Head`] shares and shares it on.
    pub struct Link as "link" hold {
        const head = Head::out;
        /// The scale.
        request gain: u32 = 2;
        value = head.value * gain;
        /// The scaled value.
        view scaled as "scaled": u32 = value;
        /// The scaled value, for the group after it.
        share out: Carried { value };
        /// What its task runs.
        output run: Passed { value } => &Runs;
    }
}

crate::plan! {
    /// A group that reads [`Head`] both directly and through [`Link`].
    pub struct Tail as "tail" hold {
        const head = Head::out;
        const link = Link::out;
        /// An offset.
        request offset: u32 = 0;
        value = head.value + link.value + offset;
        /// What it sees.
        view seen as "seen": u32 = value;
        /// What its task runs.
        output run: Ended { value } => &Runs;
    }
}

crate::settings! {
    /// The three groups listed against the order their values flow, and a level a host sets.
    pub struct Against {
        /// The reader of both.
        tail: Tail = Tail::new(),
        /// The relay.
        link: Link = Link::new(),
        /// The source.
        head: Head = Head::new(),
        /// A level a host sets by hand.
        pegged: Pegged = Pegged::new(),
        /// What counts the samples of a commit's consequences.
        paced: Paced = Paced,
    }
}

/// What [`Ratio`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Quotient {
    /// The quotient, no number when both are zero.
    value: f32,
}

crate::plan! {
    /// A quotient a task runs.
    pub struct Ratio as "ratio" refuse {
        /// The numerator.
        request num: f32 = 0.0;
        /// The denominator.
        request den: f32 = 1.0;
        value = num / den;
        /// What its task runs.
        output run: Quotient { value } => &Runs;
    }
}

crate::plan! {
    /// A level no other group reads.
    pub struct Moved as "moved" hold {
        /// The level.
        request level: u32 = 0;
    }
}

/// Entries by name, each with its value as a number.
type Named = Vec<(String, u32)>;

/// One commit of writing `value` to `name`: what it announced, as numbers, and the samples of its
/// consequences it took.
fn committed<S: Board>(device: &mut Harness<S>, name: &str, value: &[u8]) -> (Named, u32) {
    let asked = asking(Method::ByName(name.as_bytes()), value, &[]);
    SNAPSHOTS.set(0);
    let announced = device.send(&asked, BOOT).announced();
    let numbers = announced
        .into_iter()
        .map(|(name, bytes)| (name, u32::from_le_bytes(bytes.try_into().unwrap())))
        .collect();
    (numbers, SNAPSHOTS.get())
}

/// Writes that move the values at their source, in the middle and at the end, and one a process
/// takes.
const WRITES: [(&str, u32); 4] = [
    ("head.level", 3),
    ("link.gain", 3),
    ("tail.offset", 1),
    ("pegged.level", 6),
];

/// Each of [`WRITES`] in turn on [`Against`]: what it announced, the samples of its consequences
/// it took, and what each entry it announced reads once it settled.
fn scripted() -> Vec<(Named, u32, Named)> {
    let mut device = serving(Against::new);
    WRITES
        .iter()
        .map(|&(name, value)| {
            let (announced, samples) = committed(&mut device, name, &value.to_le_bytes());
            let settled = announced
                .iter()
                .map(|(name, _)| {
                    (
                        name.clone(),
                        u32::from_le_bytes(read(&mut device, name).try_into().unwrap()),
                    )
                })
                .collect();
            (announced, samples, settled)
        })
        .collect()
}

#[test]
fn a_commit_announces_each_entry_at_most_once() {
    let names: Vec<Vec<String>> = scripted()
        .into_iter()
        .map(|(announced, _, _)| announced.into_iter().map(|(name, _)| name).collect())
        .collect();
    let once: Vec<Vec<&String>> = names
        .iter()
        .map(|names| {
            names
                .iter()
                .enumerate()
                .filter(|&(at, name)| !names[..at].contains(name))
                .map(|(_, name)| name)
                .collect()
        })
        .collect();
    assert_eq!(
        names
            .iter()
            .map(|names| names.iter().collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        once
    );
}

#[test]
fn a_commit_announces_only_what_it_settles_on() {
    let (announced, settled): (Vec<_>, Vec<_>) = scripted()
        .into_iter()
        .map(|(announced, _, settled)| (announced, settled))
        .unzip();
    assert_eq!(announced, settled);
}

#[test]
fn a_commit_that_publishes_samples_its_consequences_once() {
    let samples: Vec<u32> = scripted().iter().map(|&(_, samples, _)| samples).collect();
    assert_eq!(samples, [1; WRITES.len()]);
}

#[test]
fn a_group_publishes_only_when_one_of_its_inputs_moved() {
    let mut device = serving(Against::new);
    let before = (runs::<Began>(), runs::<Passed>(), runs::<Ended>());
    committed(&mut device, "tail.offset", &1u32.to_le_bytes());
    let after = (runs::<Began>(), runs::<Passed>(), runs::<Ended>());
    assert_eq!(after, (before.0, before.1, before.2 + 1));
}

crate::settings! {
    /// A quotient beside a level no plan of it reads.
    pub struct Beside {
        /// The quotient.
        ratio: Ratio = Ratio::new(),
        /// The level.
        moved: Moved = Moved::new(),
    }
}

#[test]
fn an_output_that_is_no_number_settles() {
    let mut device = serving(Beside::new);
    let before = runs::<Quotient>();
    committed(&mut device, "ratio.den", &0f32.to_le_bytes());
    committed(&mut device, "moved.level", &1u32.to_le_bytes());
    assert_eq!(runs::<Quotient>(), before + 1);
}

crate::plan! {
    /// A request a task runs.
    pub struct Asked {
        /// The request.
        request asked as "echoed.asked": u32 = 0;
        value = asked;
        /// What its task runs.
        output run: Carried { value } => &Runs;
    }
}

/// A value whose read always fails, as a host sees it.
struct Unreadable;

impl Value for Unreadable {
    fn write(&self, _: &mut Reply) -> Result<(), RpcError> {
        Err(RpcError::Undefined)
    }
}

/// An echo of the request, listed last, which moves at every sample and no host can read.
struct Echo;

impl Readout for Echo {
    fn read(&self, visit: &mut dyn FnMut(RpcSpec, &dyn Value)) {
        visit(
            RpcSpec::prop("echoed.echo", Kind::Uint(4), Access::READ).announced(),
            &Unreadable,
        )
    }

    fn sample(&mut self, _: Sample<'_>, moved: &mut dyn FnMut(&'static str)) {
        moved("echoed.echo")
    }
}

impl crate::declare::Counted for Echo {
    const ENTRIES: usize = 1;
}

crate::settings! {
    /// A request, and an echo of it listed last that no host can read.
    pub struct Echoed {
        /// The request.
        asked: Asked = Asked::new(),
        /// Its echo.
        echo: Echo = Echo,
    }
}

#[test]
fn a_commit_ends_even_when_its_last_entry_cannot_be_read() {
    let mut device = serving(Echoed::new);
    let asked = asking(Method::ByName(b"echoed.asked"), &1u32.to_le_bytes(), &[]);
    assert_eq!(device.send(&asked, BOOT).ends(), [true]);
}

crate::plan! {
    /// A part of what [`Pool`] shares, which a task runs, held while it exceeds the pool.
    pub struct Spent as "spent" hold {
        const pooled = Pool::pooled;
        /// The part.
        request part: u32 = 4;
        room = pooled.total.checked_sub(part).ok_or("the part exceeds the pool")?;
        /// What the task runs.
        output run: Drawn { room } => cell::<Drawn>();
    }
}

crate::settings! {
    /// A pool and the held part spent from it.
    pub struct Spending {
        /// The pool.
        pool: Pool = Pool::new(),
        /// The part.
        spent: Spent = Spent::new(),
    }
}

#[test]
fn a_held_group_keeps_an_upstream_write_and_runs_its_last_plan_until_a_write_clears_it() {
    let mut device = serving(Spending::new);
    taken::<Drawn>();
    assert_eq!(
        device.ask("pool.total", &2u32.to_le_bytes()).value(),
        2u32.to_le_bytes()
    );
    assert_eq!(taken::<Drawn>(), Some(Drawn { room: 6 }));
    assert_eq!(
        read(&mut device, "spent.conflict"),
        b"the part exceeds the pool"
    );
    device.ask("spent.part", &1u32.to_le_bytes());
    assert_eq!(taken::<Drawn>(), Some(Drawn { room: 1 }));
    assert_eq!(read(&mut device, "spent.conflict"), b"");
}

/// The count one step past the last, as a source that moves at every sample reads.
fn ticking() -> u32 {
    TICKS.set(TICKS.get() + 1);
    TICKS.get()
}

/// A value that never moves.
fn still() -> u32 {
    7
}

/// Set the count [`ticking`] steps from.
fn tick(count: u32) -> Result<(), Refusal> {
    TICKS.set(count);
    Ok(())
}

crate::report! {
    /// A count that moves at every sample, beside a value that never does.
    pub struct Ticking as "ticking" {
        /// The count.
        count: u32 = ticking,
        /// The value.
        still: u32 = still,
    }
}

crate::report! {
    /// The count a host sets, twice it and three times it, which move between any two reads.
    pub struct Drifted as "drift" {
        let count = ticking();
        /// The count.
        once: u32 = count => tick,
        /// Twice it.
        twice: u32 = 2 * count => |twice: u32| tick(twice / 2),
        /// Three times it.
        thrice: u32 [derived] = 3 * count,
    }
}

crate::settings! {
    /// A request beside a count that moves at every sample, a value that never does, and
    /// multiples of the count a host sets.
    pub struct Sampled {
        /// The request.
        asked: Asked = Asked::new(),
        /// The count and the value.
        ticking: Ticking = Ticking::new(),
        /// The multiples.
        drift: Drifted = Drifted::new(),
    }
}

#[test]
fn a_read_announces_the_one_sample_it_replies() {
    let mut device = serving(Sampled::new);
    let before = TICKS.get();
    let read = device.ask("ticking.count", &[]);
    assert_eq!(TICKS.get(), before + 1);
    assert_eq!(read.value(), (before + 1).to_le_bytes());
    assert_eq!(
        read.announced(),
        [("ticking.count".to_owned(), read.value().to_vec())]
    );
}

#[test]
fn a_read_announces_only_its_own_moved_entry_as_the_clock_runs() {
    let mut device = serving(Sampled::new);
    let hour = 3_600_000_000_000;
    let heard: Vec<Vec<String>> = (1..=3)
        .flat_map(|hours| {
            ["ticking.still", "echoed.asked", "ticking.count"].map(|name| (hours, name))
        })
        .map(|(hours, name)| {
            let read = device.ask_at(name, &[], BOOT + hours * hour);
            read.announced().into_iter().map(|(name, _)| name).collect()
        })
        .collect();
    let once = [vec![], vec![], vec!["ticking.count".to_owned()]];
    assert_eq!(heard, [once.clone(), once.clone(), once].concat());
}

#[test]
fn each_commit_announces_a_report_at_one_read_of_its_source() {
    let mut device = serving(Sampled::new);
    let drifted: Vec<Vec<u32>> = [("drift.once", 4), ("drift.twice", 10), ("echoed.asked", 1)]
        .into_iter()
        .map(|(name, value)| {
            let (announced, _) = committed(&mut device, name, &u32::to_le_bytes(value));
            (announced.into_iter())
                .filter(|(name, _)| name.starts_with("drift."))
                .map(|(_, value)| value)
                .collect()
        })
        .collect();
    let coherent = drifted
        .iter()
        .map(|drift| [1, 2, 3].map(|times| times * drift[0]));
    assert_eq!(drifted, coherent.map(Vec::from).collect::<Vec<_>>());
}

/// A task that applies twice the value it is handed.
struct Applying;

impl Publish<Carried> for Applying {
    fn publish(&self, carried: Carried) {
        APPLIED.set(2 * carried.value);
    }
}

/// What [`Applying`] last applied.
fn applied() -> u32 {
    APPLIED.get()
}

crate::plan! {
    /// A level its task applies.
    pub struct Applied as "gain" refuse {
        /// The level.
        request level: u32 = 1;
        value = level;
        /// What its task applies.
        output run: Carried { value } => &Applying;
    }
}

crate::report! {
    /// What the task applies, derived from what it runs, and the same read only when asked.
    pub struct Applies as "applied" {
        /// What it applies, which a commit that publishes samples.
        now: u32 [derived] = applied,
        /// The same, sampled only as it is read.
        read: u32 = applied,
    }
}

crate::settings! {
    /// A level and what its task applies.
    pub struct Gained {
        /// The level.
        gain: Applied = Applied::new(),
        /// What it applies.
        applies: Applies = Applies::new(),
    }
}

#[test]
fn a_commit_announces_each_derived_entry_its_outputs_moved() {
    let mut device = serving(Gained::new);
    let (announced, _) = committed(&mut device, "gain.level", &3u32.to_le_bytes());
    assert_eq!(
        announced,
        [("gain.level".to_owned(), 3), ("applied.now".to_owned(), 6)]
    );
    assert_eq!(read(&mut device, "applied.now"), applied().to_le_bytes());
}

/// What [`Ceiling`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ceiled {
    /// What the head's value leaves under the most.
    room: u32,
}

crate::plan! {
    /// A most [`Head`]'s value is refused past.
    pub struct Ceiling as "ceiling" refuse {
        const head = Head::out;
        /// The most.
        request most: u32 = 5, persistent;
        room = most.checked_sub(head.value).ok_or("the head passes the most")?;
        /// What its task runs.
        output run: Ceiled { room } => &Kept;
    }
}

crate::settings! {
    /// A head, and the most that refuses its value.
    pub struct Capped {
        /// The head.
        head: Head = Head::new(),
        /// The most.
        ceiling: Ceiling = Ceiling::new(),
    }
}

#[test]
fn a_commit_refused_downstream_publishes_nothing() {
    let mut device = serving(Capped::new);
    let (began, _) = (runs::<Began>(), handed::<Ceiled>());
    let refused = device.ask("head.level", &9u32.to_le_bytes());
    assert_eq!(
        (refused.error(), refused.announced()),
        (RpcError::Range, vec![])
    );
    assert_eq!((runs::<Began>(), handed::<Ceiled>()), (began, vec![]));
}

#[test]
fn a_restore_one_group_refuses_publishes_its_defaults_once() {
    let mut device = serving(Capped::new);
    handed::<Ceiled>();
    let refused = image(&[("ceiling.most", &0u32.to_le_bytes())]);
    device.drive(Input::Loaded(POWERED, Ok(&refused)), BOOT);
    assert_eq!(handed::<Ceiled>(), [Ceiled { room: 4 }]);
}

#[test]
fn a_boot_and_a_load_restore_only_the_persistent_requests_an_image_stores() {
    let mut device = serving(Capped::new);
    let (three, seven) = (3u32.to_le_bytes(), 7u32.to_le_bytes());
    let stored = image(&[("head.level", &three), ("ceiling.most", &seven)]);
    let restored = |device: &mut Harness<Capped>, load| {
        device.drive(Input::Loaded(load, Ok(&stored)), BOOT);
        ["head.level", "ceiling.most"].map(|name| read(device, name))
    };
    let held = |level: u32| [level, 7].map(|value| value.to_le_bytes().to_vec());
    assert_eq!(restored(&mut device, POWERED), held(1));
    device.ask("head.level", &2u32.to_le_bytes());
    assert_eq!(restored(&mut device, Load::Asked(None)), held(2));
}

/// What [`Bounding`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bound {
    /// The most the level takes.
    most: u32,
}

/// A level a host sets by hand, at two or more and no more than the most, a developer's, which a
/// lower most pegs at itself.
struct Pegging;

impl Process<u32> for Pegging {
    fn set(&self, level: u32) -> Result<(), Refusal> {
        let (_, most) = PEGGED.get();
        let passes = Refusal {
            privileged: true,
            ..Refusal::new(RpcError::Range, "bound.most")
        };
        let applied = (level <= most).then_some(level.max(2)).ok_or(passes)?;
        PEGGED.set((applied, most));
        Ok(())
    }
}

impl Publish<Bound> for Pegging {
    fn publish(&self, Bound { most }: Bound) {
        PEGGED.set((PEGGED.get().0.min(most), most));
    }
}

crate::plan! {
    /// The most of a level a host sets by hand.
    pub struct Bounding as "bound" refuse {
        /// The most.
        request most: u32 = 10, privileged;
        /// What its task runs.
        output run: Bound { most } => &Pegging;
    }
}

crate::report! {
    /// A level a host sets by hand, and twice it.
    pub struct Pegged as "pegged" {
        let pegged = PEGGED.get();
        /// The level.
        level: u32 = pegged.0 => Pegging,
        /// Twice it.
        doubled: u32 [derived] = 2 * pegged.0,
    }
}

crate::settings! {
    /// A most, and the level under it.
    pub struct Hand {
        /// The most.
        bound: Bounding = Bounding::new(),
        /// The level.
        pegged: Pegged = Pegged::new(),
    }
}

/// What a host hears of writing `value` to `name`, each announcement numbered zero.
fn heard(device: &mut Harness<Hand>, name: &str, value: u32) -> Vec<Heard> {
    (device.ask(name, &value.to_le_bytes()).heard().into_iter())
        .map(|heard| match heard {
            Heard::Announced(name, value, _) => Heard::Announced(name, value, 0),
            Heard::Logged(_) | Heard::Answered(_) => heard,
        })
        .collect()
}

#[test]
fn a_refused_process_write_answers_its_reason_as_the_session_reads_it_and_moves_nothing() {
    let mut device = serving(Hand::new);
    heard(&mut device, "pegged.level", 6);
    let unlocked = heard(&mut device, "pegged.level", 11);
    device.ask("dev.priv.lock", &[]);
    let locked = heard(&mut device, "pegged.level", 11);
    let refused = |why: &str| vec![Heard::Answered(Err((RpcError::Range, why.into())))];
    assert_eq!(
        (locked, unlocked),
        (refused(PRIVILEGED), refused("bound.most"))
    );
    assert_eq!(PEGGED.get(), (6, 10));
    assert_eq!(read(&mut device, "pegged.level"), 6u32.to_le_bytes());
}

#[test]
fn an_accepted_process_write_is_announced_with_what_it_applied_before_its_reply() {
    let mut device = serving(Hand::new);
    assert_eq!(
        heard(&mut device, "pegged.level", 1),
        [
            Heard::Announced("pegged.level".to_owned(), 2u32.to_le_bytes().to_vec(), 0),
            Heard::Announced("pegged.doubled".to_owned(), 4u32.to_le_bytes().to_vec(), 0),
            Heard::Answered(Ok(2u32.to_le_bytes().to_vec())),
        ]
    );
}

#[test]
fn a_most_lowered_under_a_level_set_by_hand_announces_where_its_source_pegs_it() {
    let mut device = serving(Hand::new);
    heard(&mut device, "pegged.level", 8);
    let (announced, _) = committed(&mut device, "bound.most", &5u32.to_le_bytes());
    assert_eq!(
        announced,
        [
            ("bound.most".to_owned(), 5),
            ("pegged.level".to_owned(), 5),
            ("pegged.doubled".to_owned(), 10),
        ]
    );
    assert_eq!(PEGGED.get(), (5, 5));
}

#[test]
fn unlocking_and_relocking_keep_a_held_conflict() {
    let mut device = serving(Forward::new);
    device.ask("guarded.margin", &8u32.to_le_bytes());
    let turns = [
        ("dev.priv.lock", &[][..]),
        ("dev.priv", PASSWORD.as_bytes()),
        ("dev.priv.lock", &[]),
    ];
    let conflicts: Vec<Vec<u8>> = core::iter::once(read(&mut device, "guarded.conflict"))
        .chain(turns.map(|(name, args)| {
            device.ask(name, args);
            read(&mut device, "guarded.conflict")
        }))
        .collect();
    let (why, hidden) = (
        b"guarded.margin and the part exceed the total".to_vec(),
        PRIVILEGED.as_bytes().to_vec(),
    );
    assert_eq!(conflicts, [why.clone(), hidden.clone(), why, hidden]);
}

/// A level its own task climbs.
#[derive(Default)]
pub struct Climbing(AtomicU32);

crate::report! {
    /// The level a task climbs.
    pub struct Climbed(climbing: Arc<Climbing>) as "climbed" {
        /// The level.
        level: u32 = &climbing.0,
    }
}

crate::settings! {
    /// The level a task climbs, alone.
    pub struct Climber {
        /// The level.
        climbed: Climbed = Climbed::new(Arc::default()),
    }
}

#[test]
fn a_source_its_own_task_writes_moves_with_the_device_never_polled() {
    let mut device = serving(Climber::new);
    let climbing = device.device.settings().climbed.climbing.clone();
    std::thread::scope(|scope| {
        scope.spawn(|| (1..=1000).for_each(|level| climbing.0.store(level, Ordering::Relaxed)));
    });
    let reads: Vec<_> = (0..2)
        .map(|_| device.ask("climbed.level", &[]).announced())
        .collect();
    let climbed = ("climbed.level".to_owned(), 1000u32.to_le_bytes().to_vec());
    assert_eq!(reads, [vec![climbed], vec![]]);
}

/// What [`Starting`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Started {
    /// Whether it runs.
    enable: bool,
}

crate::plan! {
    /// A task a host enables, which a boot enables while `autostart` is set unless a watchdog or a
    /// fault reset the device.
    pub struct Starting as "start" refuse {
        /// Whether a boot enables the task.
        request autostart: bool = false, persistent;
        /// Whether the task runs.
        request enable: bool = false;
        boot enable = |restart| autostart && !matches!(restart, Restart::Watchdog | Restart::Fault);
        /// What its task runs.
        output run: Started { enable } => &Kept;
    }
}

crate::settings! {
    /// A task a boot may enable.
    pub struct Autostarting {
        /// The task.
        start: Starting = Starting::new(),
    }
}

#[test]
fn a_boot_rule_runs_once_at_boot_on_its_cause_and_never_on_a_load() {
    let stored = image(&[("start.autostart", &[1])]);
    let booted = |restart| {
        let mut device = serving(Autostarting::new);
        handed::<Started>();
        device.drive(Input::Loaded(Load::Boot(restart), Ok(&stored)), BOOT);
        (
            handed::<Started>(),
            read(&mut device, "start.enable"),
            device,
        )
    };
    let held: Vec<_> = [Restart::Watchdog, Restart::Fault]
        .map(booted)
        .map(|(handed, enable, _)| (handed, enable))
        .into();
    let (powered, after_power, mut device) = booted(Restart::Power);
    let on = |enable| vec![Started { enable }];
    assert_eq!((powered, after_power), (on(true), vec![1]));
    assert_eq!(held, vec![(on(false), vec![0]); 2]);
    device.ask("start.enable", &[0]);
    device.drive(Input::Loaded(Load::Asked(None), Ok(&stored)), BOOT);
    assert_eq!(read(&mut device, "start.enable"), [0]);
}

/// What [`Raising`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Raised {
    /// The level.
    level: u32,
}

crate::plan! {
    /// A level a boot raises past its least, which neither passes the most.
    pub struct Raising as "raise" refuse {
        /// The least.
        request least: u32 = 2, persistent;
        /// The most.
        request most: u32 = 5, persistent;
        /// The level.
        request level: u32 = 0;
        boot level = |restart| least + 1;
        under = (least <= most && level <= most).then_some(level).ok_or("raise.most")?;
        /// What its task runs.
        output run: Raised { level: under } => &Kept;
    }
}

crate::settings! {
    /// A level a boot raises.
    pub struct Raiser {
        /// The level.
        raise: Raising = Raising::new(),
    }
}

#[test]
fn a_boot_the_group_refuses_brings_up_its_defaults_which_its_rule_never_moves() {
    let booted = |stored: &[(&str, &[u8])]| {
        let mut device = serving(Raiser::new);
        handed::<Raised>();
        device.drive(Input::Loaded(POWERED, Ok(&image(stored))), BOOT);
        let read = ["raise.least", "raise.most", "raise.level"].map(|name| read(&mut device, name));
        (
            handed::<Raised>(),
            read.map(|value| u32::from_le_bytes(value.try_into().unwrap())),
        )
    };
    let (three, five, seven) = (3u32.to_le_bytes(), 5u32.to_le_bytes(), 7u32.to_le_bytes());
    let defaults = (vec![Raised { level: 0 }], [2, 5, 0]);
    let raised = (vec![Raised { level: 4 }], [3, 5, 4]);
    assert_eq!(booted(&[("raise.least", &three)]), raised);
    assert_eq!(booted(&[("raise.least", &seven)]), defaults);
    assert_eq!(
        booted(&[("raise.least", &five), ("raise.most", &five)]),
        defaults
    );
}
