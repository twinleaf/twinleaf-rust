//! A budget declared with `plan!`: a total, the parts that must fit in it, and what they leave.

use core::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;
use std::vec::Vec;

use proptest::prelude::*;
use twinleaf_proto::rpc::RpcError;

use twinleaf_proto::description::{Description, End, Range, Relation, Target};

use super::Counted;
use crate::device::tests::{described, harnessed, id_of, identity, opened, table};
use crate::device::tests::{Harness, BOOT, PASSWORD};
use crate::device::{Entries, Group, Input, Reason, AUTOSAVE_INTERVAL, PRIVILEGED};
use crate::rpc::{Persisted, Role, Setting};
use crate::storage::conf;
use crate::timeline::clock::{self, Clocks};
use twinleaf_proto::log::LogMessage;
use twinleaf_proto::packet::PacketType;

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

/// A task that counts, on this thread, each time it is handed a plan.
struct Handed;

thread_local! {
    static HANDED: core::cell::Cell<u32> = const { core::cell::Cell::new(0) };
}

impl<T> crate::rpc::Publish<T> for Handed {
    fn publish(&self, _: T) {
        HANDED.set(HANDED.get() + 1);
    }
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
        request total: u32 ["ms"] = 100, 10..=1000, persistent;
        /// The first part.
        request first: u32 ["ms"] = 20, 0..=1000, persistent;
        /// The second part.
        request second: u32 ["ms"] = 30, 0..=1000, persistent;
        /// What is held back ahead of the rest.
        request head: u32 ["ms"] = 5, 0..=100, privileged;
        /// What is held back after it.
        request tail: u32 ["ms"] = 0, 0..=100, privileged;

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
        view left as "rest": u32 ["ms"] (rest) = rest;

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
        const pooled as "pool.pooled": Pooled =
            cell::<Pooled>().lock().unwrap().unwrap_or(Pooled { total: 0 });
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
        /// The same, to a task that counts it.
        output handed: Shifted (room) => &Handed;
    }
}

crate::plan! {
    /// A part a task moves inside its total, through cells each group is made with.
    pub struct Held(moved: Mutex<Option<u32>>, runs: Mutex<Option<Shifted>>) as "held" hold {
        /// The whole.
        request total: u32 = 10;
        /// The part.
        request part: u32 = 4, 0..=8;
        input moved => part;
        room (total, part) = total.checked_sub(part).ok_or("the part exceeds the total")?;
        /// What the part's task runs.
        output shifted: Shifted (room) => runs;
    }
}

/// What [`Nudged`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Nudge {
    /// What the part leaves.
    room: u16,
}

crate::plan! {
    /// A stored part a task moves, refused when it exceeds its total.
    pub struct Nudged as "nudged" refuse {
        /// The whole.
        request total: u16 = 10;
        /// The part.
        request part: u16 = 4, 0..=100, persistent;
        input cell::<u16>() => part;
        room (total, part) = total.checked_sub(part).ok_or("the part exceeds the total")?;
        /// What the part leaves.
        view left as "room": u16 (room) = room;
        /// What the part's task runs.
        output handed: Nudge (room) => &Handed;
    }
}

crate::plan! {
    /// A privileged margin a task moves, inside a public total.
    pub struct Guarded as "guarded" hold {
        /// The whole.
        request total: u32 = 10;
        /// What is held back, for developers.
        request margin: u32 = 2, 0..=8, privileged;
        input cell::<u32>() => margin;
        room (total, margin) = total.checked_sub(margin).ok_or("guarded.margin exceeds the total")?;
        /// The margin in halves; a write moves it.
        view half as "margin.half": u32 (margin) = margin / 2, put margin () = |half| half * 2;
        /// What the margin leaves, as its task runs it.
        output drawn: Drawn (room) => cell::<Drawn>();
    }
}

crate::plan! {
    /// A privileged margin inside a public total, refused when it does not fit through a node
    /// named as the total, and a privileged lock that holds the total.
    pub struct Fenced as "fenced" refuse {
        /// Whether a task holds the total, for developers.
        request lock: bool = false, privileged;
        /// The whole.
        request total: u32 [owned by "fenced.lock"] = 10;
        /// What is held back, for developers.
        request margin: u32 = 2, privileged;
        total (total, margin) = total.checked_sub(margin).ok_or("fenced.margin exceeds the total")?;
        room (total) = total;
        /// What the margin leaves, as its task runs it.
        output drawn: Drawn (room) => cell::<Drawn>();
    }
}

/// A device serving [`Guarded`], locked.
fn guarded() -> Harness<Guarded> {
    harnessed(opened(
        identity(),
        table(Guarded::new()),
        Guarded::new(),
        PASSWORD,
    ))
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
        "the parts and margins exceed the total".into()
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
    assert_eq!(HANDED.get(), 1, "the commit publishes once");
    cell::<u32>().lock().unwrap().replace(9);
    assert_eq!(read(&mut device, "moved.part"), 3u32.to_le_bytes());
    assert_eq!(
        taken::<Shifted>(),
        None,
        "a value the request refuses moves nothing"
    );
    assert_eq!(HANDED.get(), 1);
}

/// Of two devices of one plan, the one whose cell a task signals moves and is handed its plan,
/// and the other neither moves nor is handed anything.
#[test]
fn a_group_takes_and_publishes_through_the_cells_it_was_made_with() {
    let held = || Held::new(Mutex::new(None), Mutex::new(None));
    let (mut signalled, mut other) = (serving(held), serving(held));
    let handed = |device: &Harness<Held>| device.device.settings().runs.lock().unwrap().take();
    signalled.device.settings().moved.lock().unwrap().replace(3);
    assert_eq!(read(&mut other, "held.part"), 4u32.to_le_bytes());
    assert_eq!(read(&mut signalled, "held.part"), 3u32.to_le_bytes());
    assert_eq!(
        (handed(&signalled), handed(&other)),
        (Some(Shifted { room: 7 }), None)
    );
}

crate::report! {
    /// The turns a task has counted, in a cell each report is made with.
    pub struct Turns(counted: AtomicU32) as "count" {
        /// How many it has counted.
        turns: u32 = counted,
    }
}

/// Of two devices of one report, the one whose cell a task moves announces what it now holds,
/// and the other reads what it was made with.
#[test]
fn a_report_reads_the_cell_it_was_made_with() {
    let turns = || Turns::new(AtomicU32::new(1));
    let (mut moved, mut other) = (serving(turns), serving(turns));
    moved.device.settings().counted.store(5, Ordering::Relaxed);
    assert_eq!(read(&mut other, "count.turns"), 1u32.to_le_bytes());
    let read_back = moved.ask("count.turns", &[]);
    assert_eq!(read_back.value(), 5u32.to_le_bytes());
    assert_eq!(
        read_back.announced(),
        [("count.turns".to_owned(), 5u32.to_le_bytes().to_vec())]
    );
}

crate::report! {
    /// A task's state, each field stating what its value is.
    pub struct Stated(counted: AtomicU32) as "stated" {
        /// How far it has gone.
        length: u32 ["mm"] = counted,
        /// What it is doing.
        phase as "doing": u32 [choice("rest", "run")] = counted,
        /// How many it has counted.
        turns: u32 = counted,
    }
}

crate::report! {
    /// Each port's line.
    pub struct Lines as "line" [0, 1] {
        /// Its rate.
        rate: u32 ["Hz"] = |port| port as u32,
    }
}

/// The mode a board is in.
fn mode() -> u8 {
    1
}

crate::report! {
    /// A mode read from a function.
    pub struct Mode as "mode" {
        /// Which it is in.
        now: u8 [choice("off", "on")] = mode,
    }
}

/// The unit and the value names, a space between them, that `device` describes of `name`.
fn stated<S: Group>(device: &mut Harness<S>, name: &str) -> (String, String) {
    let bytes = described(device);
    let read = Description::parse(&bytes).unwrap();
    let listing = device.listing();
    let at = listing.iter().position(|listed| listed == name).unwrap();
    let entry = read.entries().nth(at).unwrap();
    let names = entry.names.iter().collect::<Vec<_>>().join(" ");
    (entry.unit.to_owned(), names)
}

/// A report's field describes the unit and the value names it states, in each form of a report.
#[test]
fn a_report_describes_the_unit_and_names_its_fields_state() {
    let of = |unit: &str, names: &str| (unit.to_owned(), names.to_owned());
    let mut made = serving(|| Stated::new(AtomicU32::new(1)));
    assert_eq!(stated(&mut made, "stated.length"), of("mm", ""));
    assert_eq!(stated(&mut made, "stated.doing"), of("", "rest run"));
    assert_eq!(stated(&mut made, "stated.turns"), of("", ""));
    assert_eq!(stated(&mut serving(Lines::new), "line1.rate"), of("Hz", ""));
    assert_eq!(
        stated(&mut serving(Mode::new), "mode.now"),
        of("", "off on")
    );
}

/// Every message `device` logged where every port hears it, forgotten once read.
fn logs<S: Group>(device: &mut Harness<S>) -> Vec<Vec<u8>> {
    let logged = device
        .lanes
        .events
        .views()
        .iter()
        .filter(|view| view.header.ptype == PacketType::LOG)
        .map(|view| LogMessage::parse(view.payload).unwrap().message.to_vec())
        .collect();
    device.lanes.events = Default::default();
    logged
}

#[test]
fn a_task_input_a_refusing_rule_breaks_is_taken_back_and_logged_once() {
    let mut device = serving(Nudged::new);
    logs(&mut device);
    let handed = HANDED.get();
    cell::<u16>().lock().unwrap().replace(12);
    let read_back = device.ask("nudged.part", &[]);
    assert_eq!(read_back.value(), 4u16.to_le_bytes());
    assert_eq!(read_back.announced(), []);
    assert_eq!(read(&mut device, "nudged.room"), 6u16.to_le_bytes());
    assert_eq!(logs(&mut device), [b"the part exceeds the total".to_vec()]);
    assert_eq!(HANDED.get(), handed, "nothing is published");
}

#[test]
fn a_stored_request_a_task_moves_owes_the_save_a_write_of_it_does() {
    let saves = |moved: fn(&mut Harness<Nudged>)| {
        let mut device = serving(Nudged::new);
        moved(&mut device);
        let early = device.tick(BOOT + AUTOSAVE_INTERVAL - 1);
        (early, device.tick(BOOT + AUTOSAVE_INTERVAL))
    };
    let by_task = saves(|device| {
        cell::<u16>().lock().unwrap().replace(6);
        device.ask("nudged.room", &[]);
    });
    let by_host = saves(|device| {
        device.ask("nudged.part", &6u16.to_le_bytes());
    });
    assert!(by_task.1.is_some(), "the task's move is saved");
    assert_eq!(by_task, by_host);
}

#[test]
fn a_task_input_a_holding_plan_cannot_run_is_kept_and_held_once() {
    let mut device = serving(Moved::new);
    device.ask("moved.total", &6u32.to_le_bytes());
    taken::<Shifted>();
    let handed = HANDED.get();
    cell::<u32>().lock().unwrap().replace(8);
    let read_back = device.ask("moved.part", &[]);
    assert_eq!(read_back.value(), 8u32.to_le_bytes());
    assert_eq!(
        read_back.announced(),
        [
            ("moved.part".to_owned(), 8u32.to_le_bytes().to_vec()),
            (
                "moved.conflict".to_owned(),
                b"the part exceeds the total".to_vec()
            ),
        ]
    );
    assert_eq!(read(&mut device, "moved.room"), 2u32.to_le_bytes());
    assert_eq!(taken::<Shifted>(), None, "the task keeps its last plan");
    assert_eq!(HANDED.get(), handed);
    assert_eq!(logs(&mut device), Vec::<Vec<u8>>::new());
}

crate::plan! {
    /// A ratio of two requests, no number when both are zero.
    pub struct Ratio as "ratio" hold {
        /// The numerator.
        request num: u32 = 1;
        /// The denominator.
        request den: u32 = 1;
        /// Their ratio.
        view ratio as "value": f32 (num, den) = num as f32 / den as f32;
    }
}

#[test]
fn a_view_that_is_no_number_settles_and_is_announced_once() {
    let mut device = serving(Ratio::new);
    device.ask("ratio.num", &0u32.to_le_bytes());
    let announced = names(wrote(&mut device, "ratio.den", &0u32.to_le_bytes()));
    assert_eq!(announced, ["ratio.den", "ratio.value"]);
    let value = read(&mut device, "ratio.value");
    assert!(f32::from_le_bytes(value.try_into().unwrap()).is_nan());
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
        let why = planned.map_or_else(|refusal| refusal.why, |_| Reason::NONE);
        prop_assert_eq!(conflict, why.pieces().collect::<String>().into_bytes());
        if let Ok(plan) = planned {
            prop_assert_eq!(read(&mut device, "budget.first.share"), plan.share.to_le_bytes());
            prop_assert_eq!(read(&mut device, "budget.rest"), plan.left.to_le_bytes());
            prop_assert_eq!(taken::<Split>(), Some(plan.split));
        }
    }
}

crate::plan! {
    /// A level a task moves while it is enabled, between two bounds a host sets.
    pub struct Limits as "limits" refuse {
        /// Whether the task moves the level.
        request enable: bool [confirm always] = false;
        /// The level.
        request level: u32 ["V", owned by "limits.enable"] = 0, 0..=10;
        /// The most the level takes.
        request most: u32 ["V", caps level] = 8, 0..=10;
        /// The least it takes.
        request least: u32 ["V", floors level] = 0, 0..=10;
        /// How fast it moves.
        request pace: u8 [choice("still", "slow", "fast")] = 0, 0..=2;
        /// Whether its output is live.
        request live: bool [confirm true] = false;
        input cell::<u32>() => level;
    }
}

/// Every edge `device` describes, each end by the name it is listed or the output it names.
fn edges<S: Group>(device: &mut Harness<S>) -> Vec<(String, String)> {
    let (bytes, listing) = (described(device), device.listing());
    let read = Description::parse(&bytes).unwrap();
    let outputs: Vec<&str> = read.outputs().collect();
    let name = |end| match end {
        End::Entry(id) => listing[usize::from(id)].clone(),
        End::Output(at) => outputs[usize::from(at)].to_owned(),
        End::Hidden => "hidden".to_owned(),
    };
    read.edges()
        .map(|edge| (name(edge.from), name(edge.to)))
        .collect()
}

/// A budget describes its group, each entry's role, unit and range, the request its writable
/// view moves, and an edge from every request a view or output reads through its nodes.
#[test]
fn a_budget_describes_its_facts_and_the_edges_its_inputs_make() {
    let mut device = serving(Budget::new);
    let first = id_of(&mut device, "budget.first");
    let bytes = described(&mut device);
    let read = Description::parse(&bytes).unwrap();
    assert_eq!(
        read.groups().map(|group| group.name).collect::<Vec<_>>(),
        ["budget"]
    );
    assert_eq!(
        read.groups().next().unwrap().reason,
        Some(Target::Entry(id_of(&mut device, "budget.conflict")))
    );
    let listing = device.listing();
    let entry = |name: &str| {
        let at = listing.iter().position(|listed| listed == name).unwrap();
        read.entries().nth(at).unwrap()
    };
    let total_entry = entry("budget.total");
    assert_eq!(
        (total_entry.kind, total_entry.unit, total_entry.group),
        (Role::Request, "ms", Some(0))
    );
    assert_eq!(
        total_entry.range,
        Some(Range::Uint {
            size: 4,
            min: 10,
            max: 1000,
            step: None
        })
    );
    let share = entry("budget.first.share");
    assert_eq!(
        (share.kind, share.relation),
        (Role::View, Relation::ViewOf(Target::Entry(first)))
    );
    assert_eq!(entry("budget.rest").unit, "ms");
    assert_eq!(entry("budget.conflict").kind, Role::Reason);
    assert!(read.outputs().eq(["budget.split", "budget.tracked"]));

    let parts = ["total", "first", "second", "head", "tail"];
    let from = |names: &[&str], to: &str| {
        names
            .iter()
            .map(|name| (format!("budget.{name}"), to.to_owned()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        edges(&mut device),
        [
            from(&["total", "first"], "budget.first.share"),
            from(&parts, "budget.rest"),
            from(&parts, "budget.split"),
            from(&["total", "first.share"], "budget.tracked"),
        ]
        .concat()
    );
}

/// What one group shares is an output its edges reach, and the group that reads it draws
/// edges from that output.
#[test]
fn a_share_another_group_reads_joins_their_edges() {
    let mut device = serving(Pair::new);
    let pair = |from: &str, to: &str| (from.to_owned(), to.to_owned());
    assert_eq!(
        edges(&mut device),
        [
            pair("pool.total", "pool.pooled"),
            pair("draw.part", "draw.room"),
            pair("pool.pooled", "draw.room"),
            pair("draw.part", "draw.drawn"),
            pair("pool.pooled", "draw.drawn"),
        ]
    );
}

/// A request's marks, choice names and relations to the requests it bounds or that own it.
#[test]
fn a_request_describes_its_marks_names_and_relations() {
    let mut device = serving(Limits::new);
    let (enable, level) = (
        id_of(&mut device, "limits.enable"),
        id_of(&mut device, "limits.level"),
    );
    let bytes = described(&mut device);
    let read = Description::parse(&bytes).unwrap();
    let listing = device.listing();
    let entry = |name: &str| {
        let at = listing.iter().position(|listed| listed == name).unwrap();
        read.entries().nth(at).unwrap()
    };
    let marks = |name| {
        let marks = entry(name).marks;
        (marks.confirm_true, marks.confirm_false, marks.choice)
    };
    assert_eq!(marks("limits.enable"), (true, true, false));
    assert_eq!(marks("limits.live"), (true, false, false));
    assert_eq!(marks("limits.pace"), (false, false, true));
    assert!(entry("limits.pace")
        .names
        .iter()
        .eq(["still", "slow", "fast"]));
    assert_eq!(
        (entry("limits.level").unit, entry("limits.level").relation),
        ("V", Relation::OwnedBy(Target::Entry(enable)))
    );
    assert_eq!(
        entry("limits.most").relation,
        Relation::UpperLimitOf(Target::Entry(level))
    );
    assert_eq!(
        entry("limits.least").relation,
        Relation::LowerLimitOf(Target::Entry(level))
    );
}

/// While its owner is true a host's write to the level is refused naming the owner and a read
/// gives what the task last moved it to; once the owner is false a host's write stands.
#[test]
fn a_request_its_owner_holds_refuses_a_host_write() {
    let mut device = serving(Limits::new);
    device.ask("limits.level", &5u32.to_le_bytes());
    assert_eq!(read(&mut device, "limits.level"), 5u32.to_le_bytes());

    device.ask("limits.enable", &[1]);
    cell::<u32>().lock().unwrap().replace(7);
    let refused = device.ask("limits.level", &3u32.to_le_bytes());
    assert_eq!(
        (refused.error(), refused.why()),
        (RpcError::ReadOnly, b"limits.enable".to_vec())
    );
    assert_eq!(read(&mut device, "limits.level"), 7u32.to_le_bytes());

    device.ask("limits.enable", &[0]);
    assert_eq!(
        device.ask("limits.level", &3u32.to_le_bytes()).value(),
        3u32.to_le_bytes()
    );
    assert_eq!(read(&mut device, "limits.level"), 3u32.to_le_bytes());
}

/// `value` as `name` announces it.
fn announced(name: &str, value: u32) -> (String, Vec<u8>) {
    (name.to_owned(), value.to_le_bytes().to_vec())
}

proptest! {
    /// A write of the level in its range is held between its floor and cap, the cap winning,
    /// replied and announced once as held, and a write outside its range is refused.
    #[test]
    fn a_write_of_a_bounded_request_is_held_within_its_bounds(
        most in 0u32..=10,
        least in 0u32..=10,
        level in 0u32..=12,
    ) {
        let mut device = serving(Limits::new);
        device.ask("limits.most", &most.to_le_bytes());
        device.ask("limits.least", &least.to_le_bytes());
        let held = read(&mut device, "limits.level");
        let wrote = device.ask("limits.level", &level.to_le_bytes());
        match level {
            0..=10 => {
                let clamped = level.max(least).min(most);
                prop_assert_eq!(wrote.value(), clamped.to_le_bytes());
                let moved = (held != clamped.to_le_bytes())
                    .then(|| announced("limits.level", clamped));
                prop_assert_eq!(wrote.announced(), Vec::from_iter(moved));
            }
            _ => {
                prop_assert_eq!(wrote.error(), RpcError::Range);
                prop_assert_eq!(wrote.announced(), []);
            }
        }
    }

    /// A cap moved below the level, or a floor moved above it, moves the level to it in the
    /// same commit, announced after the bound, and moving the bound back leaves the level.
    #[test]
    fn a_bound_moved_past_its_request_moves_the_request(
        level in 0u32..=8,
        bound in 0u32..=10,
        cap in any::<bool>(),
    ) {
        let mut device = serving(Limits::new);
        device.ask("limits.level", &level.to_le_bytes());
        let defaults = Limits::new().requests();
        let (name, was, back, moved) = match cap {
            true => ("limits.most", defaults.most, 10, level.min(bound)),
            false => ("limits.least", defaults.least, 0, level.max(bound).min(defaults.most)),
        };
        let expected = [
            (bound != was).then(|| announced(name, bound)),
            (moved != level).then(|| announced("limits.level", moved)),
        ];
        prop_assert_eq!(
            device.ask(name, &bound.to_le_bytes()).announced(),
            Vec::from_iter(expected.into_iter().flatten())
        );
        let restored = (back != bound).then(|| announced(name, back));
        prop_assert_eq!(
            device.ask(name, &back.to_le_bytes()).announced(),
            Vec::from_iter(restored)
        );
        prop_assert_eq!(read(&mut device, "limits.level"), moved.to_le_bytes());
    }
}

/// What a task signals the level is held within its cap as a host's write is, announced once.
#[test]
fn a_task_input_is_held_within_its_bounds() {
    let mut device = serving(Limits::new);
    cell::<u32>().lock().unwrap().replace(9);
    let read_back = device.ask("limits.level", &[]);
    assert_eq!(read_back.value(), 8u32.to_le_bytes());
    assert_eq!(read_back.announced(), [announced("limits.level", 8)]);
}

crate::plan! {
    /// A level under a most under a top, refused when the level passes the most.
    pub struct Chained as "chained" refuse {
        /// The most the most takes.
        request top: u32 [caps most] = 10, 0..=10;
        /// The most the level takes.
        request most: u32 [caps level] = 8, 0..=10;
        /// The level.
        request level: u32 = 5, 0..=10;
        room (most, level) = most.checked_sub(level).ok_or("the level passes the most")?;
        /// What the level leaves under the most.
        view left as "room": u32 (room) = room;
        /// The level doubled. A write moves the level.
        view twice: u32 (level) = level * 2, put level () = |twice| twice / 2;
    }
}

proptest! {
    /// A refusing rule judges the requests as a bound written down a chain leaves them, so the
    /// write stands and each request it passes moves to it, announced in order.
    #[test]
    fn a_rule_judges_the_requests_a_bound_leaves(value in 0u32..=10, top in any::<bool>()) {
        let mut device = serving(Chained::new);
        let name = if top { "chained.top" } else { "chained.most" };
        let held = [
            ("chained.top", if top { value } else { 10 }),
            ("chained.most", if top { value.min(8) } else { value }),
            ("chained.level", value.min(5)),
        ];
        let (most, level) = (held[1].1, held[2].1);
        let views = [("chained.room", most - level), ("chained.twice", 2 * level)];
        let expected: Vec<_> = held
            .into_iter()
            .chain(views)
            .zip([10, 8, 5, 3, 10])
            .filter(|((_, now), was)| now != was)
            .map(|((name, now), _)| announced(name, now))
            .collect();
        let wrote = device.ask(name, &value.to_le_bytes());
        prop_assert_eq!(wrote.value(), value.to_le_bytes());
        prop_assert_eq!(wrote.announced(), expected);
    }
}

/// A write through a view moves its request held within its bounds, announced once, and replies
/// the view of what the request holds.
#[test]
fn a_write_through_a_view_holds_its_request_within_its_bounds() {
    let mut device = serving(Chained::new);
    let wrote = device.ask("chained.twice", &18u32.to_le_bytes());
    assert_eq!(wrote.value(), 16u32.to_le_bytes());
    assert_eq!(
        wrote
            .announced()
            .into_iter()
            .filter(|(name, _)| name == "chained.level")
            .collect::<Vec<_>>(),
        [announced("chained.level", 8)]
    );
}

/// What [`Source`] shares.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Level {
    /// The whole.
    total: u32,
}

/// What [`Relay`] shares, planned on [`Level`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Relayed {
    /// The level, scaled.
    scaled: u32,
}

/// What [`Sink`] runs, planned on [`Relayed`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Seen {
    /// The relayed value as the sink sees it.
    seen: u32,
}

/// What [`NearSink`] runs, planned on [`Level`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Near {
    /// The level as the near sink sees it.
    near: u32,
}

crate::plan! {
    /// The head of a chain, which a host writes or a task moves.
    pub struct Source as "source" hold {
        /// The whole.
        request total: u32 = 10, 1..=100;
        input cell::<u32>() => total;
        /// The whole, for the next group.
        share level: Level (total) => cell::<Level>();
    }
}

crate::plan! {
    /// A group no host writes that plans on [`Source`] and shares what it plans.
    pub struct Relay as "relay" hold {
        const level as "source.level": Level =
            cell::<Level>().lock().unwrap().unwrap_or(Level { total: 0 });
        /// The scale.
        request gain: u32 = 2;
        scaled (gain; level) = level.total * gain;
        /// The scaled level.
        view relayed as "scaled": u32 (scaled) = scaled;
        /// The scaled level, for the next group.
        share relayed_out: Relayed (scaled) => cell::<Relayed>();
    }
}

crate::plan! {
    /// The end of a chain, two groups from the host's write.
    pub struct Sink as "sink" hold {
        const relayed as "relay.relayed_out": Relayed =
            cell::<Relayed>().lock().unwrap().unwrap_or(Relayed { scaled: 0 });
        /// An offset.
        request offset: u32 = 0;
        seen (offset; relayed) = relayed.scaled + offset;
        /// What the sink sees.
        view seen_view as "seen": u32 (seen) = seen;
        /// What the sink's task runs.
        output seen_out: Seen (seen) => cell::<Seen>();
    }
}

crate::plan! {
    /// A group one hop from the host's write.
    pub struct NearSink as "near" hold {
        const level as "source.level": Level =
            cell::<Level>().lock().unwrap().unwrap_or(Level { total: 0 });
        /// An offset.
        request offset: u32 = 0;
        near (offset; level) = level.total + offset;
        /// What the near sink sees.
        view near_view as "seen": u32 (near) = near;
        /// What its task runs.
        output near_out: Near (near) => cell::<Near>();
    }
}

crate::settings! {
    /// A chain in the order its shares flow.
    pub struct Ordered {
        /// The head.
        source: Source = Source::new(),
        /// The middle.
        relay: Relay = Relay::new(),
        /// The end.
        sink: Sink = Sink::new(),
    }
}

crate::settings! {
    /// A group listed before the one whose share it reads.
    pub struct NearFirst {
        /// The reader.
        near: NearSink = NearSink::new(),
        /// The head.
        source: Source = Source::new(),
    }
}

crate::settings! {
    /// A chain listed against the order its shares flow.
    pub struct Reversed {
        /// The end.
        sink: Sink = Sink::new(),
        /// The middle.
        relay: Relay = Relay::new(),
        /// The head.
        source: Source = Source::new(),
    }
}

/// The names `sent` announced.
fn names(announced: Vec<(String, Vec<u8>)>) -> Vec<String> {
    announced.into_iter().map(|(name, _)| name).collect()
}

#[test]
fn a_write_settles_a_chain_listed_in_the_order_it_shares() {
    let mut device = serving(Ordered::new);
    taken::<Seen>();
    let announced = names(wrote(&mut device, "source.total", &20u32.to_le_bytes()));
    assert_eq!(announced, ["source.total", "relay.scaled", "sink.seen"]);
    assert_eq!(taken::<Seen>(), Some(Seen { seen: 40 }));
    assert_eq!(
        names(device.ask("source.total", &[]).announced()),
        Vec::<String>::new()
    );
}

#[test]
fn a_write_settles_a_group_listed_before_the_share_it_reads() {
    let mut device = serving(NearFirst::new);
    taken::<Near>();
    let announced = names(wrote(&mut device, "source.total", &20u32.to_le_bytes()));
    assert_eq!(
        announced,
        ["source.total", "near.seen"],
        "the write announces its consequence"
    );
    assert_eq!(taken::<Near>(), Some(Near { near: 20 }));
    let later = names(device.ask("source.total", &[]).announced());
    assert_eq!(
        later,
        Vec::<String>::new(),
        "a read with no write announces nothing"
    );
}

#[test]
fn a_write_settles_a_chain_listed_against_the_order_it_shares() {
    let mut device = serving(Reversed::new);
    taken::<Seen>();
    let announced = names(wrote(&mut device, "source.total", &20u32.to_le_bytes()));
    assert_eq!(announced, ["source.total", "relay.scaled", "sink.seen"]);
    assert_eq!(
        taken::<Seen>(),
        Some(Seen { seen: 40 }),
        "the task runs the plan the write made"
    );
    let later = names(device.ask("source.total", &[]).announced());
    assert_eq!(
        later,
        Vec::<String>::new(),
        "a read with no write announces nothing"
    );
}

#[test]
fn a_request_a_task_moves_settles_the_group_that_reads_its_share() {
    let mut device = serving(NearFirst::new);
    taken::<Near>();
    cell::<u32>().lock().unwrap().replace(20);
    let read_back = device.ask("near.seen", &[]);
    assert_eq!(read_back.value(), 20u32.to_le_bytes());
    assert_eq!(names(read_back.announced()), ["source.total", "near.seen"]);
    assert_eq!(taken::<Near>(), Some(Near { near: 20 }));
}

proptest! {
    /// The same writes leave the same views and output, each announcing the same entries,
    /// whichever order the chain's groups are listed in.
    #[test]
    fn a_chain_settles_the_same_in_any_table_order(
        total in 1u32..=100,
        gain in 0u32..=5,
        offset in 0u32..=50,
    ) {
        type Settled = (Vec<BTreeSet<String>>, Vec<Vec<u8>>, Option<Seen>);
        fn settled<S: Group>(new: fn() -> S, writes: &[(&str, u32)]) -> Settled {
            let mut device = serving(new);
            taken::<Seen>();
            let announced = writes
                .iter()
                .map(|&(name, value)| {
                    names(wrote(&mut device, name, &value.to_le_bytes())).into_iter().collect()
                })
                .collect();
            let views = ["relay.scaled", "sink.seen"].map(|name| read(&mut device, name));
            (announced, views.to_vec(), taken::<Seen>())
        }
        let writes = [("source.total", total), ("relay.gain", gain), ("sink.offset", offset)];
        prop_assert_eq!(settled(Ordered::new, &writes), settled(Reversed::new, &writes));
    }
}

crate::plan! {
    /// A group that plans on what [`Echo`] shares and shares it plus a step.
    pub struct Call as "call" hold {
        const relayed as "echo.relayed": Relayed =
            cell::<Relayed>().lock().unwrap().unwrap_or(Relayed { scaled: 0 });
        /// What it adds.
        request step: u32 = 1;
        total (step; relayed) = relayed.scaled + step;
        /// The echo plus the step, for the echo.
        share level: Level (total) => cell::<Level>();
    }
}

crate::plan! {
    /// A group that plans on what [`Call`] shares and shares it back.
    pub struct Echo as "echo" hold {
        const level as "call.level": Level =
            cell::<Level>().lock().unwrap().unwrap_or(Level { total: 0 });
        scaled (; level) = level.total;
        /// The call's level.
        view echoed as "level": u32 (scaled) = scaled;
        /// The call's level, for the call.
        share relayed: Relayed (scaled) => cell::<Relayed>();
    }
}

crate::settings! {
    /// Two groups that share into each other.
    pub struct Cycle {
        /// The one that adds.
        call: Call = Call::new(),
        /// The one that answers.
        echo: Echo = Echo::new(),
    }
}

#[test]
#[should_panic(expected = "cycle")]
fn groups_that_share_into_each_other_never_settle() {
    serving(Cycle::new);
}

crate::timeline! {
    /// Two segments a host sizes, inside a rest another group sizes, and what is left after them.
    pub struct Shot (first: Clocks, second: Clocks, rest: Clocks) {
        first:  from start + Clocks(1), lasting first;
        rest:   ends end, lasting rest;
        second: within first, after Clocks(1), before rest, lasting second;
        tail:   from second.end, to end, fills;
    }
}

/// What [`Timed`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Planned {
    /// The solved shot.
    schedule: Shot,
}

/// The rest's length [`Tailed`] shares.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tail {
    /// The length.
    rest: Clocks,
}

crate::plan! {
    /// The length of a shot's rest, for the group that times it.
    pub struct Tailed as "tail" hold {
        /// The rest's length, in clocks.
        request rest as "length": Clocks = Clocks(5);
        /// The length, as the shot reads it.
        share tail: Tail (rest) => cell::<Tail>();
    }
}

crate::plan! {
    /// A shot each period: two segments a host sizes, inside a rest [`Tailed`] sizes.
    pub struct Timed as "shot" hold {
        const tail as "tail.tail": Tail =
            cell::<Tail>().lock().unwrap().unwrap_or(Tail { rest: Clocks(0) });
        /// Shots per second.
        request rate: u32 ["Hz"] = 1000, 1..=20000;
        /// The first segment's length, in clocks.
        request first: Clocks = Clocks(6);
        /// The second segment's length, in clocks.
        request second: Clocks = Clocks(4);
        period (rate) = clock::exact(Clocks(20_000), rate).map_err(|_| "period.exact")?;
        schedule (period, first, second; tail) = Shot::solve(period, first, second, tail.rest)?;
        /// When the second segment starts, in clocks.
        view second_start as "second.start": i32 (schedule) = schedule.second.start.0;
        /// When the rest starts, in clocks.
        view rest_start as "rest.start": i32 (schedule) = schedule.rest.start.0;
        /// The schedule the task runs.
        output planned: Planned (schedule) => cell::<Planned>();
        /// The same, to a task that counts it.
        output handed: Planned (schedule) => &Handed;
    }
}

crate::settings! {
    /// The rest's group listed before the shot that reads it.
    pub struct TailFirst {
        /// The rest's length.
        tail: Tailed = Tailed::new(),
        /// The shot.
        shot: Timed = Timed::new(),
    }
}

crate::settings! {
    /// The shot listed before the rest's group it reads.
    pub struct ShotFirst {
        /// The shot.
        shot: Timed = Timed::new(),
        /// The rest's length.
        tail: Tailed = Tailed::new(),
    }
}

#[test]
fn a_timeline_node_solves_its_shot_into_views_and_a_schedule() {
    let mut device = serving(TailFirst::new);
    assert_eq!(read(&mut device, "shot.second.start"), 2i32.to_le_bytes());
    assert_eq!(read(&mut device, "shot.rest.start"), 15i32.to_le_bytes());
    let announced = names(wrote(&mut device, "shot.rate", &500u32.to_le_bytes()));
    assert_eq!(announced, ["shot.rate", "shot.rest.start"]);
    let rest = taken::<Planned>().map(|planned| planned.schedule.rest);
    assert_eq!(
        rest.map(|rest| (rest.start, rest.end)),
        Some((Clocks(35), Clocks(40)))
    );
    device.ask("shot.rate", &3000u32.to_le_bytes());
    assert_eq!(read(&mut device, "shot.conflict"), b"period.exact");
    let pair = |from: &str, to: &str| (from.to_owned(), to.to_owned());
    assert!(edges(&mut device).contains(&pair("tail.tail", "shot.planned")));
}

#[test]
fn an_infeasible_shot_is_held_on_the_clause_it_breaks_until_a_write_fixes_it() {
    let mut device = serving(TailFirst::new);
    device.ask("shot.first", &16u32.to_le_bytes());
    let last = taken::<Planned>();
    HANDED.set(0);

    let held = device.ask("shot.second", &14u32.to_le_bytes());
    assert_eq!(held.value(), 14u32.to_le_bytes());
    assert_eq!(
        held.announced(),
        [
            ("shot.second".to_owned(), 14u32.to_le_bytes().to_vec()),
            (
                "shot.conflict".to_owned(),
                b"first.from + rest.ends + rest.for + second.before + second.for + second.after \
                  exceed the shot"
                    .to_vec()
            ),
        ]
    );
    assert_eq!((taken::<Planned>(), HANDED.get()), (None, 0));
    assert_eq!(read(&mut device, "shot.second.start"), 2i32.to_le_bytes());

    assert_eq!(
        wrote(&mut device, "shot.second", &13u32.to_le_bytes()),
        [
            ("shot.second".to_owned(), 13u32.to_le_bytes().to_vec()),
            ("shot.conflict".to_owned(), Vec::new()),
        ]
    );
    let fixed = taken::<Planned>().map(|planned| planned.schedule);
    assert_eq!(fixed.map(|shot| shot.second.length()), Some(Clocks(13)));
    assert_ne!(fixed, last.map(|planned| planned.schedule));
    assert_eq!(HANDED.get(), 1);
}

#[test]
fn a_shared_length_settles_the_shot_in_the_same_write_in_either_table_order() {
    fn settled<S: Group>(new: fn() -> S) -> (Vec<String>, Option<Planned>) {
        cell::<Tail>().lock().unwrap().take();
        let mut device = serving(new);
        taken::<Planned>();
        let announced = names(wrote(&mut device, "tail.length", &8u32.to_le_bytes()));
        (announced, taken::<Planned>())
    }
    let (announced, planned) = settled(TailFirst::new);
    assert_eq!(announced, ["tail.length", "shot.rest.start"]);
    assert_eq!(
        planned.map(|planned| planned.schedule.rest.start),
        Some(Clocks(12))
    );
    let (reversed, replanned) = settled(ShotFirst::new);
    assert_eq!(
        (reversed.into_iter().collect::<BTreeSet<_>>(), replanned),
        (announced.into_iter().collect(), planned)
    );
}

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

/// A locked session hears none of what a task moves of a privileged request or its view, and
/// an unlock announces their values once after its `rpc.hash`, ahead of its reply.
#[test]
fn a_locked_session_hears_a_privileged_request_a_task_moves_only_once_unlocked() {
    let mut device = guarded();
    cell::<u32>().lock().unwrap().replace(6);
    assert_eq!(
        wrote(&mut device, "guarded.total", &12u32.to_le_bytes()),
        [("guarded.total".to_owned(), 12u32.to_le_bytes().to_vec())]
    );
    assert_eq!(taken::<Drawn>(), Some(Drawn { room: 6 }));

    let unlocked = device.ask("dev.priv", PASSWORD.as_bytes());
    assert_eq!(
        unlocked.announced()[1..],
        [
            ("guarded.margin".to_owned(), 6u32.to_le_bytes().to_vec()),
            (
                "guarded.margin.half".to_owned(),
                3u32.to_le_bytes().to_vec()
            ),
        ]
    );
    assert_eq!(unlocked.value(), b"", "the reply comes after");
}

/// A locked session's log of a task's value a privileged request refuses names nothing, and an
/// unlocked one's names the request.
#[test]
fn a_locked_session_logs_a_privileged_refusal_without_its_name() {
    let mut device = guarded();
    logs(&mut device);
    cell::<u32>().lock().unwrap().replace(9);
    device.ask("guarded.total", &[]);
    assert_eq!(logs(&mut device), [PRIVILEGED.as_bytes().to_vec()]);

    device.ask("dev.priv", PASSWORD.as_bytes());
    cell::<u32>().lock().unwrap().replace(9);
    device.ask("guarded.total", &[]);
    assert_eq!(logs(&mut device), [b"guarded.margin".to_vec()]);
}

/// A locked session reads a conflict, a refusal or a repair that depends on a privileged request
/// as one naming nothing, and an unlock announces the conflict in full after its `rpc.hash`,
/// ahead of its reply.
#[test]
fn a_locked_session_reads_a_privileged_conflict_without_its_names() {
    let mut device = guarded();
    let held = device.ask("guarded.total", &1u32.to_le_bytes());
    assert_eq!(
        held.announced()[1],
        (
            "guarded.conflict".to_owned(),
            PRIVILEGED.as_bytes().to_vec()
        )
    );
    assert_eq!(read(&mut device, "guarded.conflict"), PRIVILEGED.as_bytes());

    let unlocked = device.ask("dev.priv", PASSWORD.as_bytes());
    assert_eq!(
        unlocked.announced()[1..],
        [
            ("guarded.margin".to_owned(), 2u32.to_le_bytes().to_vec()),
            (
                "guarded.margin.half".to_owned(),
                1u32.to_le_bytes().to_vec()
            ),
            (
                "guarded.conflict".to_owned(),
                b"guarded.margin exceeds the total".to_vec()
            ),
        ]
    );
    assert_eq!(unlocked.value(), b"", "the reply comes after");
    let locked = device.ask("dev.priv.lock", &[]);
    assert_eq!(
        locked.announced()[1..],
        [(
            "guarded.conflict".to_owned(),
            PRIVILEGED.as_bytes().to_vec()
        )]
    );

    let mut image = Entries::new();
    let mut total = Setting::new("guarded.total", 1u32);
    conf::encode([&mut total as &mut dyn Persisted], &mut image).unwrap();
    device.drive(Input::Loaded(None, Ok(&image)), BOOT);
    assert_eq!(device.logged.pop().map(|(_, why)| why), Some(PRIVILEGED));

    let mut fenced = harnessed(opened(
        identity(),
        table(Fenced::new()),
        Fenced::new(),
        PASSWORD,
    ));
    assert_eq!(
        fenced.ask("fenced.total", &1u32.to_le_bytes()).why(),
        PRIVILEGED.as_bytes()
    );
    fenced.ask("dev.priv", PASSWORD.as_bytes());
    assert_eq!(
        fenced.ask("fenced.total", &1u32.to_le_bytes()).why(),
        b"fenced.margin exceeds the total"
    );
    fenced.ask("fenced.lock", &[1]);
    assert_eq!(
        fenced.ask("fenced.total", &5u32.to_le_bytes()).why(),
        b"fenced.lock"
    );
    fenced.ask("dev.priv.lock", &[]);
    assert_eq!(
        fenced.ask("fenced.total", &5u32.to_le_bytes()).why(),
        PRIVILEGED.as_bytes()
    );
}
