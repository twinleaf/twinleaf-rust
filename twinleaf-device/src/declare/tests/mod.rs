//! A budget declared with `plan!`: a total, the parts that must fit in it, and what they leave.

use core::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;
use std::vec::Vec;

use proptest::prelude::*;
use twinleaf_proto::rpc::RpcError;

use twinleaf_proto::description::{Description, End, Range, Relation, Target};

use super::Counted;
use crate::device::tests::{described, harnessed, id_of, identity, opened, table};
use crate::device::tests::{Harness, BOOT, PASSWORD};
use crate::device::{Entries, Group, Input, Reason, PRIVILEGED};
use crate::rpc::{Persisted, Role, Setting};
use crate::storage::conf;
use crate::timeline::clock::{self, Clocks, Period};

mod commits;
mod laws;

use commits::Guarded;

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

thread_local! {
    /// What each share's cell last kept on this thread, by its address.
    static KEPT: RefCell<HashMap<usize, Box<dyn Any>>> = RefCell::new(HashMap::new());
}

/// A share's cell, its own on each thread, which forgets what it kept for each device served.
pub struct Latest<T>(T);

impl<T: Copy + 'static> Latest<T> {
    /// `initial` until a share keeps a value.
    pub const fn new(initial: T) -> Self {
        Self(initial)
    }

    /// What this thread last kept.
    pub fn get(&self) -> T {
        KEPT.with_borrow(|kept| {
            kept.get(&(self as *const Self as usize))
                .and_then(|value| value.downcast_ref().copied())
        })
        .unwrap_or(self.0)
    }
}

impl<T: Copy + Sync + 'static> crate::rpc::Publish<T> for Latest<T> {
    fn publish(&self, value: T) {
        KEPT.with_borrow_mut(|kept| kept.insert(self as *const Self as usize, Box::new(value)));
    }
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
        share (first, total) = first as f32 / total as f32;

        /// The first part as a share of the total; a write moves the first part.
        view fraction as "first.share": f32 (share) = share,
            put first (total) = |fraction| (fraction * total as f32).round() as u32;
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
    cell Latest;
    /// A total, shared with the group that draws a part from it.
    pub struct Pool as "pool" hold {
        /// The whole.
        request total: u32 = 10, 1..=100;
        /// The total, as the other group reads it.
        share pooled: Pooled (total);
    }
}

crate::plan! {
    cell Latest;
    /// A part drawn from the total [`Pool`] shares.
    pub struct Draw as "draw" hold {
        const pooled = Pool::pooled;
        /// The part.
        request part: u32 = 4;
        room (part; pooled) = pooled.total.checked_sub(part).ok_or("the part exceeds the pool")?;
        /// What the part leaves.
        view left as "room": u32 (room) = room;
        /// What the part leaves, for the group that reads it.
        share drawn: Drawn (room);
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

/// What [`Held`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Shifted {
    /// What the part leaves.
    room: u32,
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

/// A device serving the group `new` makes, unlocked so the margins are reachable.
fn serving<S: Group>(new: fn() -> S) -> Harness<S> {
    KEPT.with_borrow_mut(HashMap::clear);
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
    assert_eq!((plan.fraction, plan.left), (0.2, 42));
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
        /// Puts the level back.
        action rewind resets level;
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
            from(&["total", "first"], "budget.tracked"),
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
    let rewind = entry("limits.rewind");
    assert_eq!((rewind.kind, rewind.group), (Role::Action, Some(0)));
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
    /// same commit, announced in table order, and moving the bound back leaves the level.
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
            (moved != level).then(|| announced("limits.level", moved)),
            (bound != was).then(|| announced(name, bound)),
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

/// What [`Call`] shares.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Level {
    /// The whole.
    total: u32,
}

/// What [`Echo`] shares, planned on [`Level`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Relayed {
    /// The level, scaled.
    scaled: u32,
}

/// The names `sent` announced.
fn names(announced: Vec<(String, Vec<u8>)>) -> Vec<String> {
    announced.into_iter().map(|(name, _)| name).collect()
}

crate::plan! {
    cell Latest;
    /// A group that plans on what [`Echo`] shares and shares it plus a step.
    pub struct Call as "call" hold {
        const relayed = Echo::relayed;
        /// What it adds.
        request step: u32 = 1;
        total (step; relayed) = relayed.scaled + step;
        /// The echo plus the step, for the echo.
        share level: Level (total);
    }
}

crate::plan! {
    cell Latest;
    /// A group that plans on what [`Call`] shares and shares it back.
    pub struct Echo as "echo" hold {
        const level = Call::level;
        scaled (; level) = level.total;
        /// The call's level.
        view echoed as "level": u32 (scaled) = scaled;
        /// The call's level, for the call.
        share relayed: Relayed (scaled);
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

crate::plan! {
    cell Latest;
    /// A group that shares what it asks and shows what [`Grant`] plans on it.
    pub struct Want as "want" hold {
        view const level = Grant::level;
        /// What it asks.
        request scaled: u32 = 2;
        /// What it was given.
        view given: u32 (level) = level.total;
        /// What it asks, for the grant.
        share relayed: Relayed (scaled);
    }
}

crate::plan! {
    cell Latest;
    /// A second group that shares what it asks and shows what [`Grant`] plans on it.
    pub struct Also as "also" hold {
        view const level = Grant::level;
        /// What it asks.
        request scaled: u32 = 2;
        /// What it was given.
        view given: u32 (level) = level.total;
        /// What it asks, for the grant.
        share relayed: Relayed (scaled);
    }
}

crate::plan! {
    cell Latest;
    /// A group that plans on what [`Want`] and [`Also`] share and shares what it gives.
    pub struct Grant as "grant" hold {
        const relayed = Want::relayed;
        const also = Also::relayed;
        /// What it adds.
        request step: u32 = 1;
        total (step; relayed, also) = relayed.scaled + also.scaled + step;
        /// What it gives.
        share level: Level (total);
    }
}

crate::settings! {
    /// Two groups shown what the one after them plans on their shares.
    pub struct Granted {
        /// The one that asks.
        want: Want = Want::new(),
        /// The other that asks.
        also: Also = Also::new(),
        /// The one that gives.
        grant: Grant = Grant::new(),
    }
}

#[test]
fn a_view_shows_what_another_group_plans_on_its_own_groups_share() {
    let mut device = serving(Granted::new);
    assert_eq!(read(&mut device, "want.given"), 5u32.to_le_bytes());
    wrote(&mut device, "want.scaled", &5u32.to_le_bytes());
    assert_eq!(read(&mut device, "also.given"), 8u32.to_le_bytes());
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
    cell Latest;
    /// The length of a shot's rest, for the group that times it.
    pub struct Tailed as "tail" hold {
        /// The rest's length, in clocks.
        request rest as "length": Clocks = Clocks(5);
        /// The length, as the shot reads it.
        share tail: Tail (rest);
    }
}

crate::plan! {
    /// A shot each period: two segments a host sizes, inside a rest [`Tailed`] sizes.
    pub struct Timed as "shot" hold {
        const tail = Tailed::tail;
        /// Shots per second.
        request rate: u32 ["Hz"] = 1000, 1..=20000;
        /// The first segment's length, in clocks.
        request first: Clocks = Clocks(6);
        /// The second segment's length, in clocks.
        request second: Clocks = Clocks(4);
        period (rate) = clock::exact(Period::root(Clocks(20_000)), rate).map_err(|_| "period.exact")?;
        schedule (period, first, second; tail) = Shot::solve(period, first, second, tail.rest)?;
        /// When the second segment starts, in clocks.
        view second_start as "second.start": i32 (schedule) = schedule.second.start().0;
        /// When the rest starts, in clocks.
        view rest_start as "rest.start": i32 (schedule) = schedule.rest.start().0;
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

#[test]
fn a_timeline_node_solves_its_shot_into_views_and_a_schedule() {
    let mut device = serving(TailFirst::new);
    assert_eq!(read(&mut device, "shot.second.start"), 2i32.to_le_bytes());
    assert_eq!(read(&mut device, "shot.rest.start"), 15i32.to_le_bytes());
    let announced = names(wrote(&mut device, "shot.rate", &500u32.to_le_bytes()));
    assert_eq!(announced, ["shot.rate", "shot.rest.start"]);
    let rest = taken::<Planned>().map(|planned| planned.schedule.rest);
    assert_eq!(
        rest.map(|rest| (rest.start(), rest.end())),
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

/// A locked session's log of a restore that repairs a group whose rule reads a privileged request
/// names nothing.
#[test]
fn a_locked_session_logs_a_privileged_repair_without_its_names() {
    let mut device = harnessed(opened(
        identity(),
        table(Guarded::new()),
        Guarded::new(),
        PASSWORD,
    ));
    let mut image = Entries::new();
    let mut total = Setting::new("guarded.total", 1u32);
    conf::encode([&mut total as &mut dyn Persisted], &mut image).unwrap();
    device.drive(Input::Loaded(None, Ok(&image)), BOOT);
    assert_eq!(device.logged.pop().map(|(_, why)| why), Some(PRIVILEGED));
}

/// A total, shared with a task and with the group that refuses it past a most.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Fed {
    /// The whole.
    total: u32,
}

/// A level a task holds back until it sees the total move.
struct Withheld(u32);

/// A task that signals the level it held back once the total it is handed moves.
struct Relay;

impl crate::rpc::Publish<Fed> for Relay {
    fn publish(&self, fed: Fed) {
        let moved = cell::<Fed>()
            .lock()
            .unwrap()
            .replace(fed)
            .is_some_and(|was| was != fed);
        let _ = moved
            .then(taken::<Withheld>)
            .flatten()
            .map(|Withheld(level)| cell::<u32>().lock().unwrap().replace(level));
    }
}

crate::plan! {
    cell Latest;
    /// A total its task sees while the commit that writes it runs.
    pub struct Feed as "feed" refuse {
        /// The whole.
        request total: u32 = 4, 0..=10;
        /// The total, as the task sees it.
        share relayed: Fed (total) => &Relay;
        /// The total, as the cap reads it.
        share fed: Fed (total);
    }
}

crate::plan! {
    /// A level a task signals.
    pub struct Follow as "follow" refuse {
        /// The level.
        request level: u32 = 0, 0..=10;
        input cell::<u32>() => level;
    }
}

crate::plan! {
    cell Latest;
    /// A most the total is refused past.
    pub struct Cap as "cap" refuse {
        const fed = Feed::fed;
        /// The most.
        request most: u32 = 6, 0..=10;
        room (most; fed) = most.checked_sub(fed.total).ok_or("the total passes the most")?;
        /// What the total leaves.
        view left as "room": u32 (room) = room;
    }
}

crate::settings! {
    /// A total, a level its task signals while a write of it runs, and the cap that refuses it.
    pub struct Midway {
        /// The total.
        feed: Feed = Feed::new(),
        /// The level.
        follow: Follow = Follow::new(),
        /// The cap.
        cap: Cap = Cap::new(),
    }
}

/// A level a task signals while a host's write the rule refuses runs is announced by that commit.
#[test]
fn a_signal_taken_during_a_refused_write_is_announced() {
    let mut device = serving(Midway::new);
    cell::<Withheld>().lock().unwrap().replace(Withheld(7));
    let refused = device.ask("feed.total", &8u32.to_le_bytes());
    let (error, heard) = (refused.error(), refused.announced());
    assert_eq!(error, RpcError::Range);
    assert_eq!(
        read(&mut device, "follow.level"),
        7u32.to_le_bytes(),
        "{heard:?}"
    );
    assert!(heard.contains(&announced("follow.level", 7)), "{heard:?}");
    assert_eq!(read(&mut device, "follow.level"), 7u32.to_le_bytes());
}
