//! What a board states of an entry beyond its name, type and access, and the
//! description a device writes of its table from that.
//!
//! The facts are constants of a build: an entry holds one reference to a
//! [`Facts`] record and a group one to a [`GroupFacts`] record, and nothing a
//! device moves is among them. A value that changes while the device runs is
//! an entry of its own, which states how it stands to the entry it bounds or
//! owns through a [`Relation`].
//!
//! [`describe`] walks a table and writes its description in the layout of
//! [`twinleaf_proto::description`], for the session that asked: the records
//! of the entries it is listed, in listed order, each link a listed id.

use twinleaf_proto::data::FIRST_STREAM_ID;
use twinleaf_proto::description::{self as wire, Counts, Marks, Names, Sink, Target, Writer};

use crate::data::{named_columns, StreamDef};
use crate::rpc::{listed, Kind, RpcSpec};

/// What an entry is, as a board states it.
pub use twinleaf_proto::description::Kind as Role;

/// How many groups deep a group's parents are followed.
const DEPTH: usize = 8;

/// How many of the groups a board visits a description can hold.
const GROUPS: usize = u64::BITS as usize;

/// The values an entry takes, which its writes are checked against.
#[derive(Clone, Copy, Debug)]
pub enum Range {
    /// Whole numbers from `min` to `max`.
    Int {
        /// The least value.
        min: i64,
        /// The greatest value.
        max: i64,
        /// The distance between values, where the board states one.
        step: Option<i64>,
    },
    /// Numbers from `min` to `max`.
    Float {
        /// The least value.
        min: f64,
        /// The greatest value.
        max: f64,
        /// The distance between values, where the board states one.
        step: Option<f64>,
    },
}

impl Range {
    /// Whole numbers from `min` to `max`, with no step stated.
    pub const fn int(min: i64, max: i64) -> Self {
        Self::Int {
            min,
            max,
            step: None,
        }
    }

    /// Numbers from `min` to `max`, with no step stated.
    pub const fn float(min: f64, max: f64) -> Self {
        Self::Float {
            min,
            max,
            step: None,
        }
    }

    /// The same range, its values `step` apart. A step is a hint for a host's slider and number
    /// field, and no value between two steps is refused.
    ///
    /// # Panics
    ///
    /// For a step not above zero or wider than the range, which in a const is a compile error.
    pub const fn step(self, step: f64) -> Self {
        const WRONG: &str = "a step is above zero and no wider than its range";
        match self {
            Self::Int { min, max, .. } => {
                let step = step as i64;
                assert!(step > 0 && step <= max.saturating_sub(min), "{}", WRONG);
                Self::Int {
                    min,
                    max,
                    step: Some(step),
                }
            }
            Self::Float { min, max, .. } => {
                assert!(step > 0.0 && step <= max - min, "{}", WRONG);
                Self::Float {
                    min,
                    max,
                    step: Some(step),
                }
            }
        }
    }

    /// Whether it holds the whole number `value`.
    pub fn holds_int(&self, value: i64) -> bool {
        match *self {
            Self::Int { min, max, .. } => (min..=max).contains(&value),
            Self::Float { min, max, .. } => (min..=max).contains(&(value as f64)),
        }
    }

    /// Whether it holds `value`, which no range does of a NaN.
    pub fn holds_float(&self, value: f64) -> bool {
        match *self {
            Self::Int { min, max, .. } => (min as f64..=max as f64).contains(&value),
            Self::Float { min, max, .. } => (min..=max).contains(&value),
        }
    }

    /// The range as a description writes it for a value of `kind`, or `None`
    /// for a kind that is no number.
    fn written(&self, kind: Kind) -> Option<wire::Range> {
        let size = match kind {
            Kind::Uint(size) | Kind::Int(size) | Kind::Float(size) => u8::try_from(size).ok()?,
            Kind::Any | Kind::Void | Kind::String | Kind::Bool | Kind::Bytes(_) => return None,
        };
        // A bound below zero is zero to an unsigned value, and a bound that
        // is no whole number is cut to one for an integer.
        let unsigned = |value: i64| value.max(0) as u64;
        Some(match (kind, *self) {
            (Kind::Uint(_), Self::Int { min, max, step }) => wire::Range::Uint {
                size,
                min: unsigned(min),
                max: unsigned(max),
                step: step.map(unsigned),
            },
            (Kind::Uint(_), Self::Float { min, max, step }) => wire::Range::Uint {
                size,
                min: min as u64,
                max: max as u64,
                step: step.map(|step| step as u64),
            },
            (Kind::Int(_), Self::Int { min, max, step }) => wire::Range::Int {
                size,
                min,
                max,
                step,
            },
            (Kind::Int(_), Self::Float { min, max, step }) => wire::Range::Int {
                size,
                min: min as i64,
                max: max as i64,
                step: step.map(|step| step as i64),
            },
            (_, Self::Int { min, max, step }) => wire::Range::Float {
                size,
                min: min as f64,
                max: max as f64,
                step: step.map(|step| step as f64),
            },
            (_, Self::Float { min, max, step }) => wire::Range::Float {
                size,
                min,
                max,
                step,
            },
        })
    }
}

/// Two ranges are one when their numbers have the same bits.
impl PartialEq for Range {
    fn eq(&self, other: &Self) -> bool {
        let bits = |step: Option<f64>| step.map(f64::to_bits);
        match (*self, *other) {
            (
                Self::Int { min, max, step },
                Self::Int {
                    min: other_min,
                    max: other_max,
                    step: other_step,
                },
            ) => (min, max, step) == (other_min, other_max, other_step),
            (
                Self::Float { min, max, step },
                Self::Float {
                    min: other_min,
                    max: other_max,
                    step: other_step,
                },
            ) => {
                (min.to_bits(), max.to_bits(), bits(step))
                    == (other_min.to_bits(), other_max.to_bits(), bits(other_step))
            }
            _ => false,
        }
    }
}

impl Eq for Range {}

/// How an entry stands to one other entry, named as the table names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Relation {
    /// It stands alone.
    None,
    /// It is another form of that entry, and a write to it moves that entry.
    ViewOf(&'static str),
    /// That entry takes no value above it.
    UpperLimitOf(&'static str),
    /// That entry takes no value below it.
    LowerLimitOf(&'static str),
    /// The device moves it itself while that entry is true, and refuses a write to it then.
    OwnedBy(&'static str),
}

/// Which writes of an entry a host asks a person about first. An action, and
/// a value that is no boolean, is asked about under any but [`Confirm::Never`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Confirm {
    /// None.
    Never,
    /// A write of true.
    True,
    /// A write of false.
    False,
    /// Every write.
    Always,
}

/// The names a board gives the values of an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Named {
    /// None.
    None,
    /// The value is the position of one name.
    Choice(&'static [&'static str]),
    /// Each name is that of one bit of the value, from bit zero.
    Bits(&'static [&'static str]),
}

impl Named {
    /// `names` for the bits of a value of `kind`, from bit zero.
    ///
    /// # Panics
    ///
    /// For a kind that is no unsigned integer or has fewer bits than there are names, which in
    /// a const is a compile error.
    pub const fn bits(kind: Kind, names: &'static [&'static str]) -> Self {
        let Kind::Uint(size) = kind else {
            panic!("bits are named for an unsigned integer");
        };
        assert!(
            names.len() <= size as usize * 8,
            "more bit names than the value has bits"
        );
        Self::Bits(names)
    }
}

/// The streams a board declares, whose named columns its description holds.
pub trait Columns {
    /// Each of them in the order of their ids from the first, none unless the board declares them.
    const STREAMS: &'static [&'static StreamDef] = &[];
}

/// What a board states of one entry, constant for the build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Facts {
    /// What the entry is.
    pub role: Role,
    /// The unit of its value, empty for none.
    pub unit: &'static str,
    /// The values it takes, which a setting checks each write against.
    pub range: Option<&'static Range>,
    /// How it stands to one other entry.
    pub relation: Relation,
    /// Which of its writes a host asks a person about first.
    pub confirm: Confirm,
    /// The names of its values.
    pub names: Named,
    /// The group it lies in.
    pub group: Option<&'static GroupFacts>,
}

impl Facts {
    /// The facts of an entry whose board states none.
    pub const UNSTATED: Self = Self::new(Role::Unstated);

    /// An entry that is a `role`, with nothing more stated.
    pub const fn new(role: Role) -> Self {
        Self {
            role,
            unit: "",
            range: None,
            relation: Relation::None,
            confirm: Confirm::Never,
            names: Named::None,
            group: None,
        }
    }

    /// The same facts, its value in `unit`.
    pub const fn unit(self, unit: &'static str) -> Self {
        Self { unit, ..self }
    }

    /// The same facts, its value within `range`.
    pub const fn range(self, range: &'static Range) -> Self {
        Self {
            range: Some(range),
            ..self
        }
    }

    /// The same facts, standing to another entry as `relation` says.
    pub const fn relation(self, relation: Relation) -> Self {
        Self { relation, ..self }
    }

    /// The same facts, a host asking first as `confirm` says.
    pub const fn confirm(self, confirm: Confirm) -> Self {
        Self { confirm, ..self }
    }

    /// The same facts, its values named by `names`.
    ///
    /// # Panics
    ///
    /// For facts that name values already, which in a const is a compile error.
    pub const fn names(self, names: Named) -> Self {
        assert!(
            matches!(self.names, Named::None),
            "an entry names a choice or bits, once"
        );
        Self { names, ..self }
    }

    /// The same facts, the entry lying in `group`.
    pub const fn group(self, group: &'static GroupFacts) -> Self {
        Self {
            group: Some(group),
            ..self
        }
    }
}

/// What an edge ends at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// The entry of this name.
    Entry(&'static str),
    /// The output of this name, one of those a group states.
    Output(&'static str),
}

/// A dependency a group states: a change to `from` changes `to`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Edge {
    /// What changes first: an entry, or the output of another group it reads.
    pub from: End,
    /// What changes with it.
    pub to: End,
}

/// What a board states of one group of entries, constant for the build.
#[derive(Debug, PartialEq, Eq)]
pub struct GroupFacts {
    /// Its name.
    pub name: &'static str,
    /// The group it lies in.
    pub parent: Option<&'static GroupFacts>,
    /// The dependencies it states. None stated is not to say it has none.
    pub edges: &'static [Edge],
    /// The names of what its edges end at that is no entry.
    pub outputs: &'static [&'static str],
}

impl GroupFacts {
    /// A group called `name`, in no other, stating no dependency.
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            parent: None,
            edges: &[],
            outputs: &[],
        }
    }

    /// The same group, lying in `parent`.
    pub const fn within(self, parent: &'static GroupFacts) -> Self {
        Self {
            parent: Some(parent),
            ..self
        }
    }

    /// The same group, stating `edges`, which may end at `outputs`.
    pub const fn edges(self, edges: &'static [Edge], outputs: &'static [&'static str]) -> Self {
        Self {
            edges,
            outputs,
            ..self
        }
    }
}

/// What visits every group a board states, each parent ahead of its children,
/// in the same order at every call.
pub type Groups<'a> = &'a dyn Fn(&mut dyn FnMut(&'static GroupFacts));

/// Where `target` comes among the groups visited.
fn position(groups: Groups<'_>, target: &GroupFacts) -> Option<usize> {
    let (mut at, mut found) = (0, None);
    groups(&mut |group| {
        if found.is_none() && core::ptr::eq(group, target) {
            found = Some(at);
        }
        at += 1;
    });
    found.filter(|&at| at < GROUPS)
}

/// A table as one session is listed it, and the groups its board states.
struct Walk<'a> {
    table: &'a [RpcSpec],
    unlocked: bool,
    groups: Groups<'a>,
    /// A bit for each group visited that holds an entry the session is
    /// listed, itself or through a child.
    shown: u64,
}

impl<'a> Walk<'a> {
    fn new(table: &'a [RpcSpec], unlocked: bool, groups: Groups<'a>) -> Self {
        let mut shown = 0;
        for (_, spec) in listed(table, unlocked) {
            for group in core::iter::successors(spec.facts.group, |group| group.parent).take(DEPTH)
            {
                if let Some(at) = position(groups, group) {
                    shown |= 1 << at;
                }
            }
        }
        Self {
            table,
            unlocked,
            groups,
            shown,
        }
    }

    /// The place of `group` among the groups the description holds.
    fn group(&self, group: &GroupFacts) -> Option<u8> {
        let at = position(self.groups, group)?;
        let before = self.shown & ((1 << at) - 1);
        (self.shown & (1 << at) != 0).then_some(before.count_ones() as u8)
    }

    /// What a link to the entry called `name` reads, or `None` when the
    /// table has no such entry.
    fn target(&self, name: &str) -> Option<Target> {
        match listed(self.table, self.unlocked).position(|(_, spec)| spec.name == name) {
            Some(id) => u16::try_from(id).ok().map(Target::Entry),
            None => self
                .table
                .iter()
                .any(|spec| spec.name == name)
                .then_some(Target::Hidden),
        }
    }

    /// The entry that says why `group` holds a write.
    fn reason(&self, group: &GroupFacts) -> Option<Target> {
        let of = |spec: &&RpcSpec| {
            let lies_in = |held: &GroupFacts| core::ptr::eq(held, group);
            spec.facts.role == Role::Reason && spec.facts.group.is_some_and(lies_in)
        };
        self.target(self.table.iter().find(of)?.name)
    }

    /// Where the output called `name` comes among every group's outputs.
    fn output(&self, name: &str) -> Option<u8> {
        let (mut at, mut found) = (0usize, None);
        (self.groups)(&mut |group| {
            for output in group.outputs {
                if found.is_none() && *output == name {
                    found = Some(at);
                }
                at += 1;
            }
        });
        found.and_then(|at| u8::try_from(at).ok())
    }

    fn end(&self, end: End) -> Option<wire::End> {
        match end {
            End::Entry(name) => self.target(name).map(|target| match target {
                Target::Entry(id) => wire::End::Entry(id),
                Target::Hidden => wire::End::Hidden,
            }),
            End::Output(name) => self.output(name).map(wire::End::Output),
        }
    }

    /// Every edge whose two ends the table or the outputs hold, at most
    /// `limit` of them.
    fn edges(&self, limit: u16, visit: &mut dyn FnMut(wire::Edge)) {
        let mut left = limit;
        (self.groups)(&mut |group| {
            for edge in group.edges {
                let ends = self.end(edge.from).zip(self.end(edge.to));
                if let (Some((from, to)), true) = (ends, left > 0) {
                    left -= 1;
                    visit(wire::Edge { from, to });
                }
            }
        });
    }

    fn outputs(&self, visit: &mut dyn FnMut(&'static str)) {
        let mut left = u8::MAX;
        (self.groups)(&mut |group| {
            for output in group.outputs.iter().copied() {
                if left > 0 {
                    left -= 1;
                    visit(output);
                }
            }
        });
    }

    fn entry(&self, spec: &RpcSpec) -> wire::Entry<'static> {
        let facts = spec.facts;
        let to = |name: &'static str, relation: fn(Target) -> wire::Relation| {
            self.target(name).map_or(wire::Relation::None, relation)
        };
        let (choice, names) = wired(facts.names);
        wire::Entry {
            group: facts.group.and_then(|group| self.group(group)),
            kind: facts.role,
            marks: Marks {
                confirm_true: matches!(facts.confirm, Confirm::True | Confirm::Always),
                confirm_false: matches!(facts.confirm, Confirm::False | Confirm::Always),
                choice,
            },
            relation: match facts.relation {
                Relation::None => wire::Relation::None,
                Relation::ViewOf(name) => to(name, wire::Relation::ViewOf),
                Relation::UpperLimitOf(name) => to(name, wire::Relation::UpperLimitOf),
                Relation::LowerLimitOf(name) => to(name, wire::Relation::LowerLimitOf),
                Relation::OwnedBy(name) => to(name, wire::Relation::OwnedBy),
            },
            unit: facts.unit,
            range: facts.range.and_then(|range| range.written(spec.kind)),
            names,
        }
    }
}

/// Whether `names` name a choice, and the names a description writes.
fn wired(names: Named) -> (bool, Names<'static>) {
    match names {
        Named::None => (false, Names::NONE),
        Named::Choice(names) => (true, Names::of(names)),
        Named::Bits(names) => (false, Names::of(names)),
    }
}

/// Write the description of `table` as a session sees it, locked or
/// `unlocked`, into `sink`, and the columns `C` names of the streams it declares.
///
/// It holds a record for each entry the session is listed and none for any
/// other. A link or an edge end that names an entry the session is not listed
/// reads as hidden. A group shows with the entries of it the session is
/// listed, and a group with none does not show. Every edge is written,
/// whichever entries it joins, but one that names an entry or an output the
/// table and the groups do not hold. The first 64 groups `groups` visits
/// are described, and parents are followed eight groups deep. A board that
/// names no column builds no code that writes one.
pub fn describe<C: Columns>(
    table: &[RpcSpec],
    unlocked: bool,
    groups: Groups<'_>,
    sink: &mut impl Sink,
) {
    let walk = Walk::new(table, unlocked, groups);
    let (mut edges, mut outputs) = (0u16, 0u8);
    walk.edges(u16::MAX, &mut |_| edges += 1);
    walk.outputs(&mut |_| outputs += 1);
    let entries = listed(table, unlocked).count().min(usize::from(u16::MAX));
    let mut writer = Writer::new(
        sink,
        Counts {
            groups: walk.shown.count_ones() as u8,
            outputs,
            entries: entries as u16,
            edges,
            columns: const { named_columns(C::STREAMS) } as u16,
        },
    );
    let mut visited = 0;
    groups(&mut |group| {
        // A group visited again is the one already written.
        let first = position(groups, group) == Some(visited);
        visited += 1;
        if let (true, Some(at)) = (first, walk.group(group)) {
            let parent = group.parent.and_then(|parent| walk.group(parent));
            writer.group(&wire::Group {
                parent: parent.filter(|&parent| parent < at),
                reason: walk.reason(group),
                name: group.name,
            });
        }
    });
    for (_, spec) in listed(table, unlocked).take(entries) {
        writer.entry(&walk.entry(spec));
    }
    walk.edges(edges, &mut |edge| writer.edge(edge));
    walk.outputs(&mut |output| writer.output(output));
    if const { named_columns(C::STREAMS) > 0 } {
        (FIRST_STREAM_ID..)
            .zip(C::STREAMS)
            .flat_map(|(stream, def)| (0..).zip(def.columns).map(move |at| (stream, at)))
            .filter(|(_, (_, column))| column.names != Named::None)
            .for_each(|(stream, (column, def))| {
                let (choice, names) = wired(def.names);
                writer.column(&wire::Column {
                    stream,
                    column,
                    choice,
                    names,
                });
            });
    }
    writer.finish();
}
