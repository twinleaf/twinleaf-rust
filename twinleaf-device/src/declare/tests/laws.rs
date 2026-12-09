//! What a commit promises a host and the tasks, on groups that read each other's shares listed
//! against the order the values flow.

use core::any::TypeId;
use core::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;

use twinleaf_proto::rpc::Method;

use super::{cell, read, serving, taken, Drawn, Pool};
use crate::declare::{Board, Readout, Value};
use crate::device::tests::{asking, Harness, BOOT};
use crate::rpc::{Access, Kind, Publish, Reply, RpcSpec};
use twinleaf_proto::rpc::RpcError;

thread_local! {
    /// How many plans each task was handed on this thread, by the type it runs.
    static RUNS: RefCell<HashMap<TypeId, u32>> = RefCell::new(HashMap::new());
    /// The refresh passes since the table's entries were last visited, and the most between two visits.
    static PASSES: Cell<(u32, u32)> = const { Cell::new((0, 0)) };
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

/// A readout of nothing that counts the most refresh passes between two visits of the table,
/// which a write's commit makes before it stages and after it settles.
struct Paced;

impl Readout for Paced {
    fn read(&self, _: &mut dyn FnMut(RpcSpec, &dyn Value)) {
        PASSES.set((0, PASSES.get().0.max(PASSES.get().1)));
    }

    fn refresh(&mut self, _: &mut dyn FnMut(&'static str)) {
        PASSES.set((PASSES.get().0 + 1, PASSES.get().1));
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
        /// What counts its refresh passes.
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

/// One commit of writing `value` to `name`: what it announced, as numbers, and the passes it took.
fn committed<S: Board>(device: &mut Harness<S>, name: &str, value: &[u8]) -> (Named, u32) {
    let asked = asking(Method::ByName(name.as_bytes()), value, &[]);
    PASSES.set((0, 0));
    let announced = device.send(&asked, BOOT).announced();
    let numbers = announced
        .into_iter()
        .map(|(name, bytes)| (name, u32::from_le_bytes(bytes.try_into().unwrap())))
        .collect();
    (numbers, PASSES.get().0.max(PASSES.get().1))
}

/// Writes that move the values at their source, in the middle and at the end.
const WRITES: [(&str, u32); 3] = [("head.level", 3), ("link.gain", 3), ("tail.offset", 1)];

/// Each of [`WRITES`] in turn on [`Against`]: what it announced, the passes it took, and what each
/// entry it announced reads once it settled.
fn scripted() -> Vec<(Named, u32, Named)> {
    let mut device = serving(Against::new);
    WRITES
        .iter()
        .map(|&(name, value)| {
            let (announced, passes) = committed(&mut device, name, &value.to_le_bytes());
            let settled = announced
                .iter()
                .map(|(name, _)| {
                    (
                        name.clone(),
                        u32::from_le_bytes(read(&mut device, name).try_into().unwrap()),
                    )
                })
                .collect();
            (announced, passes, settled)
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
fn deriving_takes_one_refresh_pass() {
    let passes: Vec<u32> = scripted().iter().map(|&(_, passes, _)| passes).collect();
    assert_eq!(passes, [1; WRITES.len()]);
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
    /// A request.
    pub struct Asked {
        /// The request.
        request asked as "echoed.asked": u32 = 0;
    }
}

/// A value whose read always fails, as a host sees it.
struct Unreadable;

impl Value for Unreadable {
    fn write(&self, _: &mut Reply) -> Result<(), RpcError> {
        Err(RpcError::Undefined)
    }
}

/// An echo of the request, listed last, which moves at every commit and no host can read.
struct Echo;

impl Readout for Echo {
    fn read(&self, visit: &mut dyn FnMut(RpcSpec, &dyn Value)) {
        visit(
            RpcSpec::prop("echoed.echo", Kind::Uint(4), Access::READ).announced(),
            &Unreadable,
        )
    }

    fn refresh(&mut self, moved: &mut dyn FnMut(&'static str)) {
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
