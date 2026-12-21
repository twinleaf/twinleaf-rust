//! What a commit promises a host and the tasks, on groups that read each other's shares listed
//! against the order the values flow.

use core::any::TypeId;
use core::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;

use twinleaf_proto::rpc::Method;

use super::commits::{handed, Kept};
use super::{cell, read, serving, taken, Drawn, Pool};
use crate::declare::{Board, Readout, Sample, Value};
use crate::device::tests::{asking, image, Harness, BOOT};
use crate::device::Input;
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
    /// The three groups listed against the order their values flow.
    pub struct Against {
        /// The reader of both.
        tail: Tail = Tail::new(),
        /// The relay.
        link: Link = Link::new(),
        /// The source.
        head: Head = Head::new(),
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
    /// A level a task moves.
    pub struct Moved as "moved" hold {
        /// The level.
        request level: u32 = 0;
        input cell::<u32>() => level;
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

/// Writes that move the values at their source, in the middle and at the end.
const WRITES: [(&str, u32); 3] = [("head.level", 3), ("link.gain", 3), ("tail.offset", 1)];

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

crate::report! {
    /// A count that moves at every sample, beside a value that never does.
    pub struct Ticking as "ticking" {
        /// The count.
        count: u32 = ticking,
        /// The value.
        still: u32 = still,
    }
}

crate::settings! {
    /// A request beside a count that moves at every sample and a value that never does.
    pub struct Sampled {
        /// The request.
        asked: Asked = Asked::new(),
        /// The count and the value.
        ticking: Ticking = Ticking::new(),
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
        request most: u32 = 5;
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
    device.drive(Input::Loaded(None, Ok(&refused)), BOOT);
    assert_eq!(handed::<Ceiled>(), [Ceiled { room: 4 }]);
}
