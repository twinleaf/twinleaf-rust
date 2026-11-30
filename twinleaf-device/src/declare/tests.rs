//! A budget declared with `plan!`: a total, the parts that must fit in it, and what they leave.

use core::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Mutex;
use std::vec::Vec;

use proptest::prelude::*;
use twinleaf_proto::rpc::RpcError;

use super::Counted;
use crate::device::tests::{harnessed, identity, opened, table, Harness, BOOT, PASSWORD};
use crate::device::{Entries, Group, Input};
use crate::rpc::{Persisted, Setting};
use crate::storage::conf;

/// This thread's cell of `T`, which a test running beside it never sees.
fn cell<T: Send + 'static>() -> &'static Mutex<Option<T>> {
    thread_local! {
        static CELLS: RefCell<HashMap<TypeId, &'static (dyn Any + Send + Sync)>> =
            RefCell::new(HashMap::new());
    }
    CELLS.with(|cells| {
        let made: &'static (dyn Any + Send + Sync) = *cells
            .borrow_mut()
            .entry(TypeId::of::<T>())
            .or_insert_with(|| Box::leak(Box::new(Mutex::new(None::<T>))));
        made.downcast_ref().expect("a cell is keyed by its type")
    })
}

/// What the cell of `T` last took, taken.
fn taken<T: Send + 'static>() -> Option<T> {
    cell::<T>().lock().unwrap().take()
}

/// How many entries `group` visits.
fn visited(group: &mut impl Group) -> usize {
    let mut count = 0;
    group.entries(&mut |_| count += 1);
    count
}

/// How a task runs the budget.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Split {
    /// Both parts and the fixed one.
    parts: u32,
    /// What is held back.
    margins: u32,
    /// What is left.
    rest: u32,
    /// How many whole blocks the rest holds.
    blocks: u32,
}

/// The share a second task follows.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tracked {
    /// The first part's share of the total.
    share: f32,
    /// The total.
    total: u32,
}

crate::plan! {
    /// A total, the parts that must fit in it, and what they leave.
    pub struct Budget as "budget" hold {
        const unit: u32 = 10;
        const fixed: u32 = 3;

        /// The whole.
        request total: u32 = 100, 10..=1000, persistent;
        /// The first part.
        request first: u32 = 20, 0..=1000, persistent;
        /// The second part.
        request second: u32 = 30, 0..=1000, persistent;
        /// What is held back ahead of the rest.
        request head: u32 = 5, 0..=100, privileged;
        /// What is held back after it.
        request tail: u32 = 0, 0..=100, privileged;

        parts (first, second; fixed) = first + second + fixed;
        margins (head, tail) = head + tail;
        rest (total, parts, margins) = total
            .checked_sub(parts + margins)
            .filter(|&kept| kept > 0)
            .ok_or("the parts and margins exceed the total")?;
        blocks (rest; unit) = rest / unit;

        /// The first part as a share of the total; a write moves the first part.
        view share as "first.share": f32 (first, total) = first as f32 / total as f32,
            put first (total) = |share| (share * total as f32).round() as u32;
        /// What the parts leave.
        view left as "rest": u32 (rest) = rest;

        /// The split a task runs.
        output split: Split (parts, margins, rest, blocks) => cell::<Split>();
        /// The share a second task follows.
        output tracked: Tracked (share, total) => cell::<Tracked>();
    }
}

crate::plan! {
    /// A part that must fit its total, refused when it does not.
    pub struct Capped as "capped" refuse {
        /// The whole.
        request total: u32 = 10;
        /// The part.
        request part: u32 = 4;
        room (total, part) = total.checked_sub(part).ok_or("the part exceeds the total")?;
        /// What the part leaves.
        view left as "room": u32 (room) = room;
    }
}

/// The total one group shares with another.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pooled {
    /// The whole.
    total: u32,
}

/// What a part leaves, as its task runs it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Drawn {
    /// What is left.
    room: u32,
}

crate::plan! {
    /// A total, shared with the group that draws a part from it.
    pub struct Pool as "pool" hold {
        /// The whole.
        request total: u32 = 10, 1..=100;
        /// The total, as the other group reads it.
        share pooled: Pooled (total) => cell::<Pooled>();
    }
}

crate::plan! {
    /// A part drawn from the total [`Pool`] shares.
    pub struct Draw as "draw" hold {
        const pooled: Pooled = cell::<Pooled>().lock().unwrap().unwrap_or(Pooled { total: 0 });
        /// The part.
        request part: u32 = 4;
        room (part; pooled) = pooled.total.checked_sub(part).ok_or("the part exceeds the pool")?;
        /// What the part leaves.
        view left as "room": u32 (room) = room;
        /// What the part's task runs.
        output drawn: Drawn (room) => cell::<Drawn>();
    }
}

crate::settings! {
    /// A group that plans on what the one before it shares.
    pub struct Pair {
        /// The total.
        pool: Pool = Pool::new(),
        /// The part drawn from it.
        draw: Draw = Draw::new(),
    }
}

/// What [`Moved`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Shifted {
    /// What the part leaves.
    room: u32,
}

crate::plan! {
    /// A part a task moves, inside its total.
    pub struct Moved as "moved" hold {
        /// The whole.
        request total: u32 = 10;
        /// The part.
        request part: u32 = 4, 0..=8;
        input cell::<u32>() => part;
        room (total, part) = total.checked_sub(part).ok_or("the part exceeds the total")?;
        /// What the part leaves.
        view left as "room": u32 (room) = room;
        /// What the part's task runs.
        output shifted: Shifted (room) => cell::<Shifted>();
    }
}

/// A device serving the group `new` makes, unlocked so the margins are reachable.
fn serving<S: Group>(new: fn() -> S) -> Harness<S> {
    let mut device = harnessed(opened(identity(), table(new()), new(), PASSWORD));
    device.ask("dev.priv", PASSWORD.as_bytes());
    device
}

/// What `name` reads back.
fn read<S: Group>(device: &mut Harness<S>, name: &str) -> Vec<u8> {
    device.ask(name, &[]).value().to_vec()
}

/// What writing `value` to `name` announced, in order.
fn wrote<S: Group>(device: &mut Harness<S>, name: &str, value: &[u8]) -> Vec<(String, Vec<u8>)> {
    device.ask(name, value).announced()
}

#[test]
fn the_default_budget_plans_its_parts_and_what_they_leave() {
    let plan = Budget::plan(&Budget::new().requests()).unwrap();
    assert_eq!(
        plan.split,
        Split {
            parts: 20 + 30 + 3,
            margins: 5,
            rest: 42,
            blocks: 4,
        }
    );
    assert_eq!(
        plan.tracked,
        Tracked {
            share: 0.2,
            total: 100
        }
    );
    assert_eq!((plan.share, plan.left), (0.2, 42));
}

#[test]
fn a_budget_lists_its_requests_views_and_conflict_and_counts_them() {
    let mut names = Vec::new();
    Budget::new().entries(&mut |entry| names.push(entry.spec().name));
    assert_eq!(
        names,
        [
            "budget.total",
            "budget.first",
            "budget.second",
            "budget.head",
            "budget.tail",
            "budget.first.share",
            "budget.rest",
            "budget.conflict",
        ]
    );
    assert_eq!(Budget::ENTRIES, visited(&mut Budget::new()));
    assert_eq!(Capped::ENTRIES, visited(&mut Capped::new()));
}

#[test]
fn an_infeasible_budget_is_held_and_reported_while_the_last_plan_runs() {
    let mut device = serving(Budget::new);
    device.ask("budget.total", &200u32.to_le_bytes());
    assert_eq!(taken::<Split>().unwrap().rest, 200 - 53 - 5);

    let held = device.ask("budget.second", &190u32.to_le_bytes());
    assert_eq!(held.value(), 190u32.to_le_bytes());
    assert_eq!(
        held.announced(),
        [
            ("budget.second".to_owned(), 190u32.to_le_bytes().to_vec()),
            (
                "budget.conflict".to_owned(),
                b"the parts and margins exceed the total".to_vec()
            ),
        ]
    );
    assert_eq!(read(&mut device, "budget.second"), 190u32.to_le_bytes());
    assert_eq!(read(&mut device, "budget.rest"), 142u32.to_le_bytes());
    assert_eq!(taken::<Split>(), None, "nothing is handed to the task");
    let mut requests = Budget::new().requests();
    (requests.total, requests.second) = (200, 190);
    assert_eq!(
        Budget::plan(&requests).unwrap_err().why,
        "the parts and margins exceed the total"
    );

    assert_eq!(
        wrote(&mut device, "budget.second", &100u32.to_le_bytes()),
        [
            ("budget.second".to_owned(), 100u32.to_le_bytes().to_vec()),
            ("budget.rest".to_owned(), 72u32.to_le_bytes().to_vec()),
            ("budget.conflict".to_owned(), Vec::new()),
        ]
    );
    assert_eq!(taken::<Split>().unwrap().parts, 20 + 100 + 3);
}

#[test]
fn a_share_write_moves_the_first_part_at_the_current_total() {
    let mut device = serving(Budget::new);
    let written = device.ask("budget.first.share", &0.5f32.to_le_bytes());
    assert_eq!(written.value(), 0.5f32.to_le_bytes());
    assert_eq!(read(&mut device, "budget.first"), 50u32.to_le_bytes());
    assert_eq!(taken::<Split>().unwrap().parts, 50 + 30 + 3);
}

#[test]
fn a_restored_budget_that_plans_nothing_is_back_at_its_defaults() {
    let mut image = Entries::new();
    let mut total = Setting::new("budget.total", 40u32).persistent();
    let mut second = Setting::new("budget.second", 60u32).persistent();
    conf::encode([&mut total as &mut dyn Persisted, &mut second], &mut image).unwrap();
    let mut device = serving(Budget::new);
    taken::<Split>();
    device.drive(Input::Loaded(None, Ok(&image)), BOOT);
    assert_eq!(read(&mut device, "budget.total"), 100u32.to_le_bytes());
    assert_eq!(read(&mut device, "budget.second"), 30u32.to_le_bytes());
    assert_eq!(read(&mut device, "budget.conflict"), b"");
    assert_eq!(taken::<Split>().unwrap().rest, 42);
}

#[test]
fn a_group_plans_on_what_an_earlier_one_shares_in_the_same_write() {
    let mut device = serving(Pair::new);
    taken::<Drawn>();
    device.ask("pool.total", &20u32.to_le_bytes());
    assert_eq!(taken::<Drawn>(), Some(Drawn { room: 16 }));
    assert_eq!(read(&mut device, "draw.room"), 16u32.to_le_bytes());

    let held = device.ask("pool.total", &3u32.to_le_bytes());
    assert_eq!(held.value(), 3u32.to_le_bytes());
    assert_eq!(
        taken::<Drawn>(),
        None,
        "the part's task keeps its last plan"
    );
    assert_eq!(
        read(&mut device, "draw.conflict"),
        b"the part exceeds the pool"
    );
    assert_eq!(read(&mut device, "draw.room"), 16u32.to_le_bytes());
}

#[test]
fn a_refusing_plan_takes_back_the_write_that_breaks_it() {
    let mut device = serving(Capped::new);
    assert_eq!(
        device.ask("capped.part", &12u32.to_le_bytes()).error(),
        RpcError::Range
    );
    assert_eq!(read(&mut device, "capped.part"), 4u32.to_le_bytes());
    assert_eq!(read(&mut device, "capped.room"), 6u32.to_le_bytes());
}

#[test]
fn a_request_a_task_moves_is_announced_and_its_plan_published() {
    let mut device = serving(Moved::new);
    taken::<Shifted>();
    cell::<u32>().lock().unwrap().replace(3);
    let read_back = device.ask("moved.room", &[]);
    assert_eq!(read_back.value(), 7u32.to_le_bytes());
    assert_eq!(
        read_back.announced(),
        [
            ("moved.part".to_owned(), 3u32.to_le_bytes().to_vec()),
            ("moved.room".to_owned(), 7u32.to_le_bytes().to_vec()),
        ]
    );
    assert_eq!(taken::<Shifted>(), Some(Shifted { room: 7 }));
    cell::<u32>().lock().unwrap().replace(9);
    assert_eq!(read(&mut device, "moved.part"), 3u32.to_le_bytes());
    assert_eq!(
        taken::<Shifted>(),
        None,
        "a value the request refuses moves nothing"
    );
}

proptest! {
    /// The same last writes in any order leave the same requests and conflict, and the same
    /// views and split whenever those requests plan.
    #[test]
    fn a_budget_depends_only_on_its_last_requests(
        total in 10u32..=1000,
        first in 0u32..=200,
        second in 0u32..=200,
        head in 0u32..=20,
        tail in 0u32..=20,
        order in Just([0, 1, 2, 3, 4]).prop_shuffle(),
    ) {
        let writes = [
            ("budget.total", total),
            ("budget.first", first),
            ("budget.second", second),
            ("budget.head", head),
            ("budget.tail", tail),
        ];
        let mut requests = Budget::new().requests();
        (requests.total, requests.first, requests.second) = (total, first, second);
        (requests.head, requests.tail) = (head, tail);
        let planned = Budget::plan(&requests);
        let mut device = serving(Budget::new);
        taken::<Split>();
        order.iter().for_each(|&at| {
            device.ask(writes[at].0, &writes[at].1.to_le_bytes());
        });
        let read_back: Vec<Vec<u8>> = writes.iter().map(|(name, _)| read(&mut device, name)).collect();
        prop_assert_eq!(read_back, writes.map(|(_, value)| value.to_le_bytes().to_vec()));
        let conflict = read(&mut device, "budget.conflict");
        prop_assert_eq!(conflict, planned.map_or_else(|refusal| refusal.why, |_| "").as_bytes());
        if let Ok(plan) = planned {
            prop_assert_eq!(read(&mut device, "budget.first.share"), plan.share.to_le_bytes());
            prop_assert_eq!(read(&mut device, "budget.rest"), plan.left.to_le_bytes());
            prop_assert_eq!(taken::<Split>(), Some(plan.split));
        }
    }
}
