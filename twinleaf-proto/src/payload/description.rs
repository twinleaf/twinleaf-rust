//! The description a device gives of its RPC table.
//!
//! A device answers `rpc.description` with bytes that say what its table
//! entries mean. The bytes open with [`VERSION`] and five counts. Then come
//! the groups, one record for each entry in listed order, the edges, the names
//! of the outputs some edges end at, and the stream columns whose values have
//! names. [`Writer`] writes the sections in that order and [`Description`]
//! reads them.
//!
//! ```text
//! head    version u8, groups u8, outputs u8, entries u16, edges u16, columns u16
//! group   parent u8, reason u16, name
//! entry   group u8, kind and marks u8, relation and presence u8, unit,
//!         then where present: link u16, number u8, minimum, maximum, step, names
//! edge    from u16, to u16
//! output  name
//! column  stream u8, column u8, marks u8, names
//! ```
//!
//! Words are little endian. A name or a unit is one length byte and that many
//! bytes of UTF-8. A list of names is one count byte and that many names. A
//! minimum, a maximum and a step are each as wide as the number byte says,
//! which is the low byte of an `rpc.info` word for an integer or a float.
//!
//! An entry is named by its listed id, its position in the table the session
//! that asked is listed. An id is below `0x8000`. `0xFFFE` stands for an entry
//! the session is not listed, and `0xFFFF` for none. An edge end of `0x8000`
//! and up names an output by its position among the outputs. A group is named
//! by its position among the groups, and `0xFF` stands for none.

use crate::rpc::RpcValueType;

/// Version of the layout this module reads and writes. A reader that does
/// not know the version a description opens with reads nothing of it.
pub const VERSION: u8 = 1;

/// The most bytes a name or a unit holds, and the most names a list holds.
pub const MAX_TEXT: usize = u8::MAX as usize;

const NO_GROUP: u8 = 0xFF;
const NO_ENTRY: u16 = 0xFFFF;
const HIDDEN: u16 = 0xFFFE;
const OUTPUT: u16 = 0x8000;

const KIND: u8 = 0x07;
const CONFIRM_TRUE: u8 = 0x08;
const CONFIRM_FALSE: u8 = 0x10;
const CHOICE: u8 = 0x20;

const RELATION: u8 = 0x07;
const HAS_RANGE: u8 = 0x08;
const HAS_STEP: u8 = 0x10;
const HAS_NAMES: u8 = 0x20;

const COLUMN_CHOICE: u8 = 0x01;

/// Where the bytes of a description go as they are written.
pub trait Sink {
    /// Takes the next bytes of the description.
    fn put(&mut self, bytes: &[u8]);
}

/// A sink that keeps one window of a description. It drops the bytes ahead
/// of an offset and keeps what follows until its room is full, so a device
/// serves one block of a description without holding the rest.
#[derive(Debug)]
pub struct Window<'a> {
    skip: usize,
    room: &'a mut [u8],
    kept: usize,
}

impl<'a> Window<'a> {
    /// A window that keeps the bytes from `offset` on that fit `room`.
    pub fn new(offset: usize, room: &'a mut [u8]) -> Self {
        Self {
            skip: offset,
            room,
            kept: 0,
        }
    }

    /// How many bytes the window kept, which lie at the start of its room.
    pub const fn kept(&self) -> usize {
        self.kept
    }
}

impl Sink for Window<'_> {
    fn put(&mut self, bytes: &[u8]) {
        let skipped = self.skip.min(bytes.len());
        self.skip -= skipped;
        let bytes = &bytes[skipped..];
        let taken = bytes.len().min(self.room.len() - self.kept);
        self.room[self.kept..self.kept + taken].copy_from_slice(&bytes[..taken]);
        self.kept += taken;
    }
}

/// A sink that counts the bytes of a description and keeps none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Length(pub usize);

impl Sink for Length {
    fn put(&mut self, bytes: &[u8]) {
        self.0 += bytes.len();
    }
}

/// How many records each section of a description holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// Groups.
    pub groups: u8,
    /// Named outputs.
    pub outputs: u8,
    /// Entries, one for each entry the session is listed.
    pub entries: u16,
    /// Edges.
    pub edges: u16,
    /// Stream columns whose values have names.
    pub columns: u16,
}

/// An entry another record points at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// The entry with this listed id.
    Entry(u16),
    /// An entry the session is not listed.
    Hidden,
}

impl Target {
    fn word(self) -> u16 {
        match self {
            Self::Entry(id) => id,
            Self::Hidden => HIDDEN,
        }
    }

    fn from_word(word: u16) -> Option<Self> {
        match word {
            HIDDEN => Some(Self::Hidden),
            id if id < OUTPUT => Some(Self::Entry(id)),
            _ => None,
        }
    }
}

/// A set of entries a device treats as one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Group<'a> {
    /// The group it lies in, which comes before it among the groups.
    pub parent: Option<u8>,
    /// The entry that says why the group holds a write.
    pub reason: Option<Target>,
    /// Its name.
    pub name: &'a str,
}

/// What an entry is, as its device states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    /// The device states none.
    Unstated = 0,
    /// A value a host asks for.
    Request = 1,
    /// A value the device computes from requests.
    View = 2,
    /// State the device moves.
    Report = 3,
    /// Something the device does.
    Action = 4,
    /// The reason its group holds a write, empty while it holds none.
    Reason = 5,
}

impl Kind {
    const fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            0 => Self::Unstated,
            1 => Self::Request,
            2 => Self::View,
            3 => Self::Report,
            4 => Self::Action,
            5 => Self::Reason,
            _ => return None,
        })
    }
}

/// How an entry stands to one other entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relation {
    /// It stands alone.
    None,
    /// It is another form of the target. A write to it moves the target.
    ViewOf(Target),
    /// The target takes no value above it.
    UpperLimitOf(Target),
    /// The target takes no value below it.
    LowerLimitOf(Target),
    /// The device moves it itself while the target is true, and refuses a
    /// write to it then.
    OwnedBy(Target),
}

impl Relation {
    const fn code(self) -> u8 {
        match self {
            Self::None => 0,
            Self::ViewOf(_) => 1,
            Self::UpperLimitOf(_) => 2,
            Self::LowerLimitOf(_) => 3,
            Self::OwnedBy(_) => 4,
        }
    }

    const fn target(self) -> Option<Target> {
        match self {
            Self::None => None,
            Self::ViewOf(target)
            | Self::UpperLimitOf(target)
            | Self::LowerLimitOf(target)
            | Self::OwnedBy(target) => Some(target),
        }
    }
}

/// Yes or no facts about an entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Marks {
    /// A host asks a person before it writes true, or before it runs an
    /// action or writes a value that is not a boolean.
    pub confirm_true: bool,
    /// A host asks a person before it writes false, or before it runs an
    /// action or writes a value that is not a boolean.
    pub confirm_false: bool,
    /// The value is the position of one of the entry's names. Without the
    /// mark, each name is that of one bit of the value, from bit zero.
    pub choice: bool,
}

/// The values an entry takes, in the entry's own number type.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Range {
    /// An unsigned integer of `size` bytes.
    Uint {
        /// Bytes each value is written in, 1, 2, 4 or 8.
        size: u8,
        /// The least value.
        min: u64,
        /// The greatest value.
        max: u64,
        /// The distance between values, where the device states one.
        step: Option<u64>,
    },
    /// A signed integer of `size` bytes.
    Int {
        /// Bytes each value is written in, 1, 2, 4 or 8.
        size: u8,
        /// The least value.
        min: i64,
        /// The greatest value.
        max: i64,
        /// The distance between values, where the device states one.
        step: Option<i64>,
    },
    /// A float of `size` bytes.
    Float {
        /// Bytes each value is written in, 4 or 8.
        size: u8,
        /// The least value.
        min: f64,
        /// The greatest value.
        max: f64,
        /// The distance between values, where the device states one.
        step: Option<f64>,
    },
}

impl Range {
    /// The number byte that says how its values are written, or `None` for
    /// a size no number has.
    fn number(&self) -> Option<u8> {
        let kind = match *self {
            Self::Uint { size, .. } => RpcValueType::Int {
                signed: false,
                size,
            },
            Self::Int { size, .. } => RpcValueType::Int { signed: true, size },
            Self::Float { size, .. } => RpcValueType::Float { size },
        };
        let byte = kind.low_byte();
        (RpcValueType::from_low_byte(byte) == Some(kind)).then_some(byte)
    }

    fn has_step(&self) -> bool {
        match self {
            Self::Uint { step, .. } => step.is_some(),
            Self::Int { step, .. } => step.is_some(),
            Self::Float { step, .. } => step.is_some(),
        }
    }

    fn write(&self, number: u8, sink: &mut impl Sink) {
        sink.put(&[number]);
        match *self {
            Self::Uint {
                size,
                min,
                max,
                step,
            } => {
                for value in [Some(min), Some(max), step].into_iter().flatten() {
                    sink.put(&value.to_le_bytes()[..usize::from(size)]);
                }
            }
            Self::Int {
                size,
                min,
                max,
                step,
            } => {
                for value in [Some(min), Some(max), step].into_iter().flatten() {
                    sink.put(&value.to_le_bytes()[..usize::from(size)]);
                }
            }
            Self::Float {
                size,
                min,
                max,
                step,
            } => {
                for value in [Some(min), Some(max), step].into_iter().flatten() {
                    match size {
                        4 => sink.put(&(value as f32).to_le_bytes()),
                        _ => sink.put(&value.to_le_bytes()),
                    }
                }
            }
        }
    }

    fn read(cursor: &mut Cursor<'_>, stepped: bool) -> Option<Self> {
        let kind = RpcValueType::from_low_byte(cursor.byte()?)?;
        let step = |cursor: &mut Cursor<'_>, size: u8| match stepped {
            true => cursor.wide(size).map(Some),
            false => Some(None),
        };
        Some(match kind {
            RpcValueType::Int {
                signed: false,
                size,
            } => Self::Uint {
                size,
                min: cursor.wide(size)?,
                max: cursor.wide(size)?,
                step: step(cursor, size)?,
            },
            RpcValueType::Int { signed: true, size } => {
                let signed = |value: u64| {
                    let unused = 64 - 8 * u32::from(size);
                    ((value << unused) as i64) >> unused
                };
                Self::Int {
                    size,
                    min: signed(cursor.wide(size)?),
                    max: signed(cursor.wide(size)?),
                    step: step(cursor, size)?.map(signed),
                }
            }
            RpcValueType::Float { size } => {
                let float = |value: u64| match size {
                    4 => f64::from(f32::from_bits(value as u32)),
                    _ => f64::from_bits(value),
                };
                Self::Float {
                    size,
                    min: float(cursor.wide(size)?),
                    max: float(cursor.wide(size)?),
                    step: step(cursor, size)?.map(float),
                }
            }
            _ => return None,
        })
    }
}

/// A list of names, the same whether it was given to write or was read.
#[derive(Clone, Copy)]
pub struct Names<'a>(Held<'a>);

#[derive(Clone, Copy)]
enum Held<'a> {
    List(&'a [&'a str]),
    Read { count: u8, bytes: &'a [u8] },
}

impl<'a> Names<'a> {
    /// No names.
    pub const NONE: Self = Self(Held::List(&[]));

    /// The names of `list`, of which a description holds the first
    /// [`MAX_TEXT`].
    pub const fn of(list: &'a [&'a str]) -> Self {
        Self(Held::List(list))
    }

    /// How many names it holds.
    pub fn len(&self) -> usize {
        match self.0 {
            Held::List(list) => list.len().min(MAX_TEXT),
            Held::Read { count, .. } => usize::from(count),
        }
    }

    /// Whether it holds no name.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The names in order, each as a description holds it.
    pub fn iter(&self) -> impl Iterator<Item = &'a str> + 'a {
        let held = self.0;
        let mut cursor = match held {
            Held::List(_) => Cursor(&[]),
            Held::Read { bytes, .. } => Cursor(bytes),
        };
        (0..self.len()).map_while(move |index| match held {
            Held::List(list) => Some(cut(list[index])),
            Held::Read { .. } => cursor.text(),
        })
    }

    fn write(&self, sink: &mut impl Sink) {
        sink.put(&[self.len() as u8]);
        for name in self.iter() {
            text(sink, name);
        }
    }

    fn read(cursor: &mut Cursor<'a>) -> Option<Self> {
        let count = cursor.byte()?;
        let bytes = cursor.0;
        for _ in 0..count {
            cursor.text()?;
        }
        let bytes = &bytes[..bytes.len() - cursor.0.len()];
        Some(Self(Held::Read { count, bytes }))
    }
}

impl PartialEq for Names<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl core::fmt::Debug for Names<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// What a device states of one table entry.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Entry<'a> {
    /// The group it lies in.
    pub group: Option<u8>,
    /// What it is.
    pub kind: Kind,
    /// Its yes or no facts.
    pub marks: Marks,
    /// How it stands to one other entry.
    pub relation: Relation,
    /// The unit of its value, empty for none.
    pub unit: &'a str,
    /// The values it takes, where the device states them.
    pub range: Option<Range>,
    /// The names of its values or of its bits, as [`Marks::choice`] says.
    pub names: Names<'a>,
}

/// One end of an edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// The entry with this listed id.
    Entry(u16),
    /// An entry the session is not listed.
    Hidden,
    /// The output at this position among the named outputs.
    Output(u8),
}

impl End {
    fn word(self) -> u16 {
        match self {
            Self::Entry(id) => id,
            Self::Hidden => HIDDEN,
            Self::Output(index) => OUTPUT | u16::from(index),
        }
    }

    fn from_word(word: u16) -> Option<Self> {
        match word {
            HIDDEN => Some(Self::Hidden),
            id if id < OUTPUT => Some(Self::Entry(id)),
            output if output - OUTPUT <= u16::from(u8::MAX) => {
                Some(Self::Output((output - OUTPUT) as u8))
            }
            _ => None,
        }
    }
}

/// A dependency. A change to `from` changes `to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Edge {
    /// What changes first.
    pub from: End,
    /// What changes with it.
    pub to: End,
}

/// The names of the values of one stream column.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Column<'a> {
    /// The stream's id.
    pub stream: u8,
    /// The column's position in its stream.
    pub column: u8,
    /// Whether the value is the position of one name. Without it, each name
    /// is that of one bit of the value, from bit zero.
    pub choice: bool,
    /// The names.
    pub names: Names<'a>,
}

/// Writes a description, section by section, into a [`Sink`].
///
/// The caller writes exactly the records the [`Counts`] it gave promise,
/// in the order of the sections. A debug build panics on any other use.
#[derive(Debug)]
pub struct Writer<'s, S: Sink> {
    sink: &'s mut S,
    left: Counts,
}

impl<'s, S: Sink> Writer<'s, S> {
    /// Opens a description of `counts` records with its head.
    pub fn new(sink: &'s mut S, counts: Counts) -> Self {
        sink.put(&[VERSION, counts.groups, counts.outputs]);
        sink.put(&counts.entries.to_le_bytes());
        sink.put(&counts.edges.to_le_bytes());
        sink.put(&counts.columns.to_le_bytes());
        Self { sink, left: counts }
    }

    /// Writes the next group.
    pub fn group(&mut self, group: &Group<'_>) {
        debug_assert!(self.left.groups > 0, "more groups than counted");
        self.left.groups = self.left.groups.saturating_sub(1);
        self.sink.put(&[group.parent.unwrap_or(NO_GROUP)]);
        let reason = group.reason.map_or(NO_ENTRY, Target::word);
        self.sink.put(&reason.to_le_bytes());
        text(self.sink, group.name);
    }

    /// Writes the next entry, after the last group.
    pub fn entry(&mut self, entry: &Entry<'_>) {
        debug_assert!(self.left.groups == 0, "an entry ahead of a group");
        debug_assert!(self.left.entries > 0, "more entries than counted");
        self.left.entries = self.left.entries.saturating_sub(1);
        let range = entry.range.and_then(|range| Some((range.number()?, range)));
        let marks = entry.marks;
        let kind = entry.kind as u8
            | if marks.confirm_true { CONFIRM_TRUE } else { 0 }
            | if marks.confirm_false {
                CONFIRM_FALSE
            } else {
                0
            }
            | if marks.choice { CHOICE } else { 0 };
        let relation = entry.relation.code()
            | if range.is_some() { HAS_RANGE } else { 0 }
            | if range.is_some_and(|(_, range)| range.has_step()) {
                HAS_STEP
            } else {
                0
            }
            | if entry.names.is_empty() { 0 } else { HAS_NAMES };
        self.sink
            .put(&[entry.group.unwrap_or(NO_GROUP), kind, relation]);
        text(self.sink, entry.unit);
        if let Some(target) = entry.relation.target() {
            self.sink.put(&target.word().to_le_bytes());
        }
        if let Some((number, range)) = range {
            range.write(number, self.sink);
        }
        if !entry.names.is_empty() {
            entry.names.write(self.sink);
        }
    }

    /// Writes the next edge, after the last entry.
    pub fn edge(&mut self, edge: Edge) {
        debug_assert!(self.left.entries == 0, "an edge ahead of an entry");
        debug_assert!(self.left.edges > 0, "more edges than counted");
        self.left.edges = self.left.edges.saturating_sub(1);
        self.sink.put(&edge.from.word().to_le_bytes());
        self.sink.put(&edge.to.word().to_le_bytes());
    }

    /// Writes the next output's name, after the last edge.
    pub fn output(&mut self, name: &str) {
        debug_assert!(self.left.edges == 0, "an output ahead of an edge");
        debug_assert!(self.left.outputs > 0, "more outputs than counted");
        self.left.outputs = self.left.outputs.saturating_sub(1);
        text(self.sink, name);
    }

    /// Writes the next stream column, after the last output.
    pub fn column(&mut self, column: &Column<'_>) {
        debug_assert!(self.left.outputs == 0, "a column ahead of an output");
        debug_assert!(self.left.columns > 0, "more columns than counted");
        self.left.columns = self.left.columns.saturating_sub(1);
        let marks = if column.choice { COLUMN_CHOICE } else { 0 };
        self.sink.put(&[column.stream, column.column, marks]);
        column.names.write(self.sink);
    }

    /// Ends the description.
    pub fn finish(self) {
        debug_assert!(self.left == Counts::default(), "fewer records than counted");
    }
}

/// The longest prefix of `text` that fits a length byte and ends on a
/// character boundary.
fn cut(text: &str) -> &str {
    let mut end = text.len().min(MAX_TEXT);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Writes `value` behind its length byte.
fn text(sink: &mut impl Sink, value: &str) {
    let value = cut(value);
    sink.put(&[value.len() as u8]);
    sink.put(value.as_bytes());
}

/// Why a description was not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Unreadable {
    /// It opens with a layout version this build does not know.
    #[error("description layout version {0} is not known")]
    Version(u8),
    /// It is cut short, runs long, holds text that is not UTF-8, or names
    /// a group, an entry or an output it does not hold.
    #[error("description is malformed")]
    Malformed,
}

/// The bytes left of a description being read.
#[derive(Clone, Copy)]
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(taken)
    }

    fn byte(&mut self) -> Option<u8> {
        self.take(1).map(|bytes| bytes[0])
    }

    fn word(&mut self) -> Option<u16> {
        let bytes = self.take(2)?;
        Some(u16::from_le_bytes([bytes[0], bytes[1]]))
    }

    /// A little endian number of `size` bytes, at most eight.
    fn wide(&mut self, size: u8) -> Option<u64> {
        let mut wide = [0; 8];
        let bytes = self.take(usize::from(size))?;
        wide.get_mut(..bytes.len())?.copy_from_slice(bytes);
        Some(u64::from_le_bytes(wide))
    }

    fn text(&mut self) -> Option<&'a str> {
        let len = self.byte()?;
        core::str::from_utf8(self.take(usize::from(len))?).ok()
    }
}

fn read_group<'a>(cursor: &mut Cursor<'a>) -> Option<Group<'a>> {
    let parent = cursor.byte()?;
    let reason = cursor.word()?;
    Some(Group {
        parent: (parent != NO_GROUP).then_some(parent),
        reason: match reason {
            NO_ENTRY => None,
            word => Some(Target::from_word(word)?),
        },
        name: cursor.text()?,
    })
}

fn read_entry<'a>(cursor: &mut Cursor<'a>) -> Option<Entry<'a>> {
    let group = cursor.byte()?;
    let kind = cursor.byte()?;
    let relation = cursor.byte()?;
    if kind & !(KIND | CONFIRM_TRUE | CONFIRM_FALSE | CHOICE) != 0
        || relation & !(RELATION | HAS_RANGE | HAS_STEP | HAS_NAMES) != 0
        || relation & (HAS_RANGE | HAS_STEP) == HAS_STEP
    {
        return None;
    }
    let unit = cursor.text()?;
    let mut target = || Target::from_word(cursor.word()?);
    let relation_to = match relation & RELATION {
        0 => Relation::None,
        1 => Relation::ViewOf(target()?),
        2 => Relation::UpperLimitOf(target()?),
        3 => Relation::LowerLimitOf(target()?),
        4 => Relation::OwnedBy(target()?),
        _ => return None,
    };
    let range = match relation & HAS_RANGE != 0 {
        true => Some(Range::read(cursor, relation & HAS_STEP != 0)?),
        false => None,
    };
    let names = match relation & HAS_NAMES != 0 {
        true => Names::read(cursor).filter(|names| !names.is_empty())?,
        false => Names::NONE,
    };
    Some(Entry {
        group: (group != NO_GROUP).then_some(group),
        kind: Kind::from_code(kind & KIND)?,
        marks: Marks {
            confirm_true: kind & CONFIRM_TRUE != 0,
            confirm_false: kind & CONFIRM_FALSE != 0,
            choice: kind & CHOICE != 0,
        },
        relation: relation_to,
        unit,
        range,
        names,
    })
}

fn read_edge(cursor: &mut Cursor<'_>) -> Option<Edge> {
    Some(Edge {
        from: End::from_word(cursor.word()?)?,
        to: End::from_word(cursor.word()?)?,
    })
}

fn read_column<'a>(cursor: &mut Cursor<'a>) -> Option<Column<'a>> {
    let stream = cursor.byte()?;
    let column = cursor.byte()?;
    let marks = cursor.byte()?;
    if marks & !COLUMN_CHOICE != 0 {
        return None;
    }
    Some(Column {
        stream,
        column,
        choice: marks & COLUMN_CHOICE != 0,
        names: Names::read(cursor)?,
    })
}

/// The records of one section, read one after another.
fn records<'a, T: 'a>(
    section: &'a [u8],
    count: usize,
    read: fn(&mut Cursor<'a>) -> Option<T>,
) -> impl Iterator<Item = T> + 'a {
    let mut cursor = Cursor(section);
    (0..count).map_while(move |_| read(&mut cursor))
}

/// A description as read. Every group, entry and output a record names is
/// one the description holds.
#[derive(Debug, Clone, Copy)]
pub struct Description<'a> {
    counts: Counts,
    groups: &'a [u8],
    entries: &'a [u8],
    edges: &'a [u8],
    outputs: &'a [u8],
    columns: &'a [u8],
}

impl<'a> Description<'a> {
    /// Reads a whole description.
    ///
    /// # Errors
    ///
    /// Returns [`Unreadable::Version`] for a layout version other than
    /// [`VERSION`], and [`Unreadable::Malformed`] for bytes that are not one
    /// whole description of that version.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, Unreadable> {
        match bytes.first() {
            Some(&VERSION) => Self::read(bytes).ok_or(Unreadable::Malformed),
            Some(&version) => Err(Unreadable::Version(version)),
            None => Err(Unreadable::Malformed),
        }
    }

    fn read(bytes: &'a [u8]) -> Option<Self> {
        let mut cursor = Cursor(bytes);
        cursor.byte()?;
        let counts = Counts {
            groups: cursor.byte()?,
            outputs: cursor.byte()?,
            entries: cursor.word()?,
            edges: cursor.word()?,
            columns: cursor.word()?,
        };
        let entry = |target: Option<Target>| match target {
            Some(Target::Entry(id)) => id < counts.entries,
            Some(Target::Hidden) | None => true,
        };
        let end = |end: End| match end {
            End::Entry(id) => id < counts.entries,
            End::Output(index) => index < counts.outputs,
            End::Hidden => true,
        };
        // Reads `count` records, checks each, and returns the bytes they fill.
        let mut section =
            |count: usize, check: &mut dyn FnMut(&mut Cursor<'a>, usize) -> Option<bool>| {
                let start = cursor.0;
                for index in 0..count {
                    if !check(&mut cursor, index)? {
                        return None;
                    }
                }
                Some(&start[..start.len() - cursor.0.len()])
            };
        let groups = section(usize::from(counts.groups), &mut |cursor, index| {
            let group = read_group(cursor)?;
            Some(
                group
                    .parent
                    .is_none_or(|parent| usize::from(parent) < index)
                    && entry(group.reason),
            )
        })?;
        let entries = section(usize::from(counts.entries), &mut |cursor, _| {
            let read = read_entry(cursor)?;
            Some(
                read.group.is_none_or(|group| group < counts.groups)
                    && entry(read.relation.target()),
            )
        })?;
        let edges = section(usize::from(counts.edges), &mut |cursor, _| {
            let edge = read_edge(cursor)?;
            Some(end(edge.from) && end(edge.to))
        })?;
        let outputs = section(usize::from(counts.outputs), &mut |cursor, _| {
            cursor.text().map(|_| true)
        })?;
        let columns = section(usize::from(counts.columns), &mut |cursor, _| {
            read_column(cursor).map(|_| true)
        })?;
        cursor.0.is_empty().then_some(Self {
            counts,
            groups,
            entries,
            edges,
            outputs,
            columns,
        })
    }

    /// How many records each section holds.
    pub const fn counts(&self) -> Counts {
        self.counts
    }

    /// The groups, each at the position records name it by.
    pub fn groups(&self) -> impl Iterator<Item = Group<'a>> + 'a {
        records(self.groups, usize::from(self.counts.groups), read_group)
    }

    /// The entries, each at its listed id.
    pub fn entries(&self) -> impl Iterator<Item = Entry<'a>> + 'a {
        records(self.entries, usize::from(self.counts.entries), read_entry)
    }

    /// The edges. A description with none states no dependencies, which is
    /// not to say its entries have none.
    pub fn edges(&self) -> impl Iterator<Item = Edge> + 'a {
        records(self.edges, usize::from(self.counts.edges), read_edge)
    }

    /// The names of the outputs, each at the position an edge names it by.
    pub fn outputs(&self) -> impl Iterator<Item = &'a str> + 'a {
        records(self.outputs, usize::from(self.counts.outputs), Cursor::text)
    }

    /// The stream columns whose values have names.
    pub fn columns(&self) -> impl Iterator<Item = Column<'a>> + 'a {
        records(self.columns, usize::from(self.counts.columns), read_column)
    }
}

#[cfg(test)]
mod tests {
    //! Properties of the description layout.
    //!
    //! # Observations
    //!
    //! The bytes [`Writer`] hands its sink, what [`Window`] keeps of them,
    //! and what [`Description::parse`] returns and its sections yield.
    //!
    //! # Sources
    //!
    //! The module doc, which lays the sections out, and the docs of
    //! [`Window`], [`Description`] and [`Unreadable`].
    //!
    //! # Model
    //!
    //! [`Model`] holds a description with owned text, and [`Model::wire`]
    //! lays it out byte by byte with no writer of the code. Every group,
    //! entry and output a record of a drawn model names is one it holds, and
    //! every number fits the size its range gives.
    //!
    //! # Laws
    //!
    //! - D1, model based layout. Written through [`Writer`], a model is
    //!   [`Model::wire`]. It rules out a swapped field, a big endian word, a
    //!   presence bit that disagrees with what follows, and a section out of
    //!   order.
    //! - D2, round trip. [`Model::wire`] parses, its counts are the model's,
    //!   and what its sections yield writes back to the same bytes. It rules
    //!   out a reader that drops or changes a field.
    //! - D3, windows. Windows laid end to end over the same description, of
    //!   any one room, keep its bytes in order, each kept byte once, and
    //!   [`Length`] counts them. Source, the doc of [`Window`].
    //! - D4, completeness. Cut short at any byte, or with one byte more, a
    //!   description is [`Unreadable::Malformed`]. With another first byte
    //!   it is [`Unreadable::Version`] of that byte. Source, the doc of
    //!   [`Unreadable`].
    //! - D5, no dangling name. A description whose last entry names a group
    //!   or an entry it does not hold, or whose last edge names an output it
    //!   does not hold, is [`Unreadable::Malformed`]. Source, the doc of
    //!   [`Description`].
    //! - D6, implicit oracle. `parse` returns for any bytes.
    //!
    //! # Generator obligations
    //!
    //! Models of no record at all and of a few of each, text from [`text`]
    //! up to the longest a length byte measures, every kind, relation and
    //! mark, hidden targets, ranges of every number size with and without a
    //! step, floats that are infinities and NaNs, and rooms from one byte.

    use super::*;
    use crate::payload::strategy::{bytes_to, text};
    use proptest::prelude::*;
    use proptest::sample::Index;

    #[derive(Debug, Clone)]
    struct GroupModel {
        parent: Option<u8>,
        reason: Option<Target>,
        name: String,
    }

    #[derive(Debug, Clone)]
    struct EntryModel {
        group: Option<u8>,
        kind: u8,
        marks: [bool; 3],
        relation: u8,
        target: Target,
        unit: String,
        range: Option<Range>,
        names: Vec<String>,
    }

    #[derive(Debug, Clone)]
    struct ColumnModel {
        stream: u8,
        column: u8,
        choice: bool,
        names: Vec<String>,
    }

    /// A description with owned text.
    #[derive(Debug, Clone, Default)]
    struct Model {
        groups: Vec<GroupModel>,
        entries: Vec<EntryModel>,
        edges: Vec<[End; 2]>,
        outputs: Vec<String>,
        columns: Vec<ColumnModel>,
    }

    fn put_text(wire: &mut Vec<u8>, text: &str) {
        wire.push(text.len() as u8);
        wire.extend(text.as_bytes());
    }

    fn put_names(wire: &mut Vec<u8>, names: &[String]) {
        wire.push(names.len() as u8);
        names.iter().for_each(|name| put_text(wire, name));
    }

    fn target_word(target: Target) -> u16 {
        match target {
            Target::Entry(id) => id,
            Target::Hidden => 0xFFFE,
        }
    }

    fn end_word(end: End) -> u16 {
        match end {
            End::Entry(id) => id,
            End::Hidden => 0xFFFE,
            End::Output(index) => 0x8000 + u16::from(index),
        }
    }

    /// The number byte of `range`, and its minimum, maximum and step as the
    /// bytes each is written in.
    fn range_bytes(range: Range) -> (u8, Vec<Vec<u8>>) {
        match range {
            Range::Uint {
                size,
                min,
                max,
                step,
            } => (
                size << 4,
                [Some(min), Some(max), step]
                    .into_iter()
                    .flatten()
                    .map(|value| value.to_le_bytes()[..usize::from(size)].to_vec())
                    .collect(),
            ),
            Range::Int {
                size,
                min,
                max,
                step,
            } => (
                size << 4 | 1,
                [Some(min), Some(max), step]
                    .into_iter()
                    .flatten()
                    .map(|value| value.to_le_bytes()[..usize::from(size)].to_vec())
                    .collect(),
            ),
            Range::Float {
                size,
                min,
                max,
                step,
            } => (
                size << 4 | 2,
                [Some(min), Some(max), step]
                    .into_iter()
                    .flatten()
                    .map(|value| match size {
                        4 => (value as f32).to_le_bytes().to_vec(),
                        _ => value.to_le_bytes().to_vec(),
                    })
                    .collect(),
            ),
        }
    }

    impl Model {
        /// The bytes of the description, as the module doc lays them out.
        fn wire(&self) -> Vec<u8> {
            let mut wire = vec![1, self.groups.len() as u8, self.outputs.len() as u8];
            wire.extend((self.entries.len() as u16).to_le_bytes());
            wire.extend((self.edges.len() as u16).to_le_bytes());
            wire.extend((self.columns.len() as u16).to_le_bytes());
            for group in &self.groups {
                wire.push(group.parent.unwrap_or(0xFF));
                wire.extend(group.reason.map_or(0xFFFF, target_word).to_le_bytes());
                put_text(&mut wire, &group.name);
            }
            for entry in &self.entries {
                let [confirm_true, confirm_false, choice] = entry.marks.map(u8::from);
                let range = entry.range.map(range_bytes);
                let stepped = range.as_ref().is_some_and(|(_, values)| values.len() == 3);
                wire.push(entry.group.unwrap_or(0xFF));
                wire.push(entry.kind | confirm_true << 3 | confirm_false << 4 | choice << 5);
                wire.push(
                    entry.relation
                        | u8::from(range.is_some()) << 3
                        | u8::from(stepped) << 4
                        | u8::from(!entry.names.is_empty()) << 5,
                );
                put_text(&mut wire, &entry.unit);
                if entry.relation != 0 {
                    wire.extend(target_word(entry.target).to_le_bytes());
                }
                if let Some((number, values)) = range {
                    wire.push(number);
                    wire.extend(values.concat());
                }
                if !entry.names.is_empty() {
                    put_names(&mut wire, &entry.names);
                }
            }
            for [from, to] in &self.edges {
                wire.extend(end_word(*from).to_le_bytes());
                wire.extend(end_word(*to).to_le_bytes());
            }
            for name in &self.outputs {
                put_text(&mut wire, name);
            }
            for column in &self.columns {
                wire.extend([column.stream, column.column, u8::from(column.choice)]);
                put_names(&mut wire, &column.names);
            }
            wire
        }

        fn counts(&self) -> Counts {
            Counts {
                groups: self.groups.len() as u8,
                outputs: self.outputs.len() as u8,
                entries: self.entries.len() as u16,
                edges: self.edges.len() as u16,
                columns: self.columns.len() as u16,
            }
        }

        /// The model written through the code's writer.
        fn written(&self, sink: &mut impl Sink) {
            let mut writer = Writer::new(sink, self.counts());
            for group in &self.groups {
                writer.group(&Group {
                    parent: group.parent,
                    reason: group.reason,
                    name: &group.name,
                });
            }
            for entry in &self.entries {
                let names: Vec<&str> = entry.names.iter().map(String::as_str).collect();
                writer.entry(&Entry {
                    group: entry.group,
                    kind: Kind::from_code(entry.kind).unwrap(),
                    marks: Marks {
                        confirm_true: entry.marks[0],
                        confirm_false: entry.marks[1],
                        choice: entry.marks[2],
                    },
                    relation: match entry.relation {
                        0 => Relation::None,
                        1 => Relation::ViewOf(entry.target),
                        2 => Relation::UpperLimitOf(entry.target),
                        3 => Relation::LowerLimitOf(entry.target),
                        _ => Relation::OwnedBy(entry.target),
                    },
                    unit: &entry.unit,
                    range: entry.range,
                    names: Names::of(&names),
                });
            }
            for [from, to] in &self.edges {
                writer.edge(Edge {
                    from: *from,
                    to: *to,
                });
            }
            for name in &self.outputs {
                writer.output(name);
            }
            for column in &self.columns {
                let names: Vec<&str> = column.names.iter().map(String::as_str).collect();
                writer.column(&Column {
                    stream: column.stream,
                    column: column.column,
                    choice: column.choice,
                    names: Names::of(&names),
                });
            }
            writer.finish();
        }
    }

    /// A sink that keeps every byte.
    #[derive(Default)]
    struct All(Vec<u8>);

    impl Sink for All {
        fn put(&mut self, bytes: &[u8]) {
            self.0.extend(bytes);
        }
    }

    /// What `description` yields, written through the code's writer.
    fn rewritten(description: &Description<'_>) -> Vec<u8> {
        let mut all = All::default();
        let mut writer = Writer::new(&mut all, description.counts());
        description.groups().for_each(|group| writer.group(&group));
        description.entries().for_each(|entry| writer.entry(&entry));
        description.edges().for_each(|edge| writer.edge(edge));
        description.outputs().for_each(|name| writer.output(name));
        description
            .columns()
            .for_each(|column| writer.column(&column));
        writer.finish();
        all.0
    }

    fn names() -> impl Strategy<Value = Vec<String>> {
        prop::collection::vec(text(MAX_TEXT), 0..3)
    }

    /// A range whose numbers fit the size it gives.
    fn range() -> impl Strategy<Value = Range> {
        let kept = |size: u8, value: u64| value & (u64::MAX >> (64 - 8 * u32::from(size)));
        let signed = |size: u8, value: i64| {
            let unused = 64 - 8 * u32::from(size);
            (value << unused) >> unused
        };
        let size = || prop::sample::select(vec![1u8, 2, 4, 8]);
        let float = || {
            prop_oneof![
                Just(f64::INFINITY),
                Just(f64::NAN),
                any::<f32>().prop_map(f64::from)
            ]
        };
        prop_oneof![
            (size(), any::<[u64; 3]>(), any::<bool>()).prop_map(
                move |(size, [min, max, step], stepped)| Range::Uint {
                    size,
                    min: kept(size, min),
                    max: kept(size, max),
                    step: stepped.then_some(kept(size, step)),
                }
            ),
            (size(), any::<[i64; 3]>(), any::<bool>()).prop_map(
                move |(size, [min, max, step], stepped)| Range::Int {
                    size,
                    min: signed(size, min),
                    max: signed(size, max),
                    step: stepped.then_some(signed(size, step)),
                }
            ),
            (any::<bool>(), [float(), float(), float()], any::<bool>()).prop_map(
                |(wide, [min, max, step], stepped)| Range::Float {
                    size: if wide { 8 } else { 4 },
                    min,
                    max,
                    step: stepped.then_some(step),
                }
            ),
        ]
    }

    /// A model whose records name only what it holds.
    fn model() -> impl Strategy<Value = Model> {
        (0usize..4, 0usize..5, 0usize..3).prop_flat_map(|(groups, entries, outputs)| {
            let target = move || {
                (any::<Index>(), any::<bool>()).prop_map(move |(at, hidden)| {
                    match hidden || entries == 0 {
                        true => Target::Hidden,
                        false => Target::Entry(at.index(entries) as u16),
                    }
                })
            };
            let end = move || {
                (any::<Index>(), 0u8..3).prop_map(move |(at, pick)| match pick {
                    1 if entries > 0 => End::Entry(at.index(entries) as u16),
                    2 if outputs > 0 => End::Output(at.index(outputs) as u8),
                    _ => End::Hidden,
                })
            };
            let group = (0..groups)
                .map(|index| {
                    (
                        any::<Option<Index>>(),
                        any::<bool>(),
                        target(),
                        text(MAX_TEXT),
                    )
                        .prop_map(move |(parent, reasoned, reason, name)| {
                            GroupModel {
                                parent: parent
                                    .filter(|_| index > 0)
                                    .map(|at| at.index(index) as u8),
                                reason: reasoned.then_some(reason),
                                name,
                            }
                        })
                })
                .collect::<Vec<_>>();
            let entry = (
                any::<Option<Index>>(),
                (0u8..6, any::<[bool; 3]>(), 0u8..5),
                target(),
                text(MAX_TEXT),
                prop::option::of(range()),
                names(),
            )
                .prop_map(
                    move |(group, (kind, marks, relation), target, unit, range, names)| {
                        EntryModel {
                            group: group
                                .filter(|_| groups > 0)
                                .map(|at| at.index(groups) as u8),
                            kind,
                            marks,
                            relation,
                            target,
                            unit,
                            range,
                            names,
                        }
                    },
                );
            let column = (any::<u8>(), any::<u8>(), any::<bool>(), names()).prop_map(
                |(stream, column, choice, names)| ColumnModel {
                    stream,
                    column,
                    choice,
                    names,
                },
            );
            (
                group,
                prop::collection::vec(entry, entries),
                prop::collection::vec([end(), end()], 0..4),
                prop::collection::vec(text(MAX_TEXT), outputs),
                prop::collection::vec(column, 0..3),
            )
                .prop_map(|(groups, entries, edges, outputs, columns)| Model {
                    groups,
                    entries,
                    edges,
                    outputs,
                    columns,
                })
        })
    }

    proptest! {
        /// D1 and D2.
        #[test]
        fn a_description_is_laid_out_as_its_model_and_reads_back(model in model()) {
            let wire = model.wire();
            let mut written = All::default();
            model.written(&mut written);
            prop_assert_eq!(&written.0, &wire);

            let read = Description::parse(&wire).unwrap();
            prop_assert_eq!(read.counts(), model.counts());
            prop_assert_eq!(rewritten(&read), wire);
        }

        /// D3.
        #[test]
        fn windows_keep_each_byte_of_a_description_once(model in model(), room in 1usize..40) {
            let wire = model.wire();
            let mut length = Length::default();
            model.written(&mut length);
            prop_assert_eq!(length.0, wire.len());

            let mut kept: Vec<u8> = Vec::new();
            loop {
                let mut block = vec![0xA5; room];
                let mut window = Window::new(kept.len(), &mut block);
                model.written(&mut window);
                let len = window.kept();
                kept.extend(&block[..len]);
                if len < room {
                    break;
                }
            }
            prop_assert_eq!(kept, wire);
        }

        /// D4.
        #[test]
        fn a_description_cut_short_or_run_long_is_malformed(
            model in model(),
            cut in any::<Index>(),
            extra in any::<u8>(),
            version in any::<u8>().prop_filter("another version", |&version| version != VERSION),
        ) {
            let mut wire = model.wire();
            let short = &wire[..cut.index(wire.len())];
            prop_assert_eq!(Description::parse(short).err(), Some(Unreadable::Malformed));

            wire[0] = version;
            prop_assert_eq!(Description::parse(&wire).err(), Some(Unreadable::Version(version)));

            wire[0] = VERSION;
            wire.push(extra);
            prop_assert_eq!(Description::parse(&wire).err(), Some(Unreadable::Malformed));
        }

        /// D5.
        #[test]
        fn a_description_that_names_what_it_lacks_is_malformed(model in model(), which in 0u8..3) {
            let mut model = model;
            let entry = EntryModel {
                group: None,
                kind: 0,
                marks: [false; 3],
                relation: 0,
                target: Target::Hidden,
                unit: String::new(),
                range: None,
                names: Vec::new(),
            };
            match which {
                0 => model.entries.push(EntryModel {
                    group: Some(model.groups.len() as u8),
                    ..entry
                }),
                1 => model.entries.push(EntryModel {
                    relation: 4,
                    target: Target::Entry(model.entries.len() as u16 + 1),
                    ..entry
                }),
                _ => model
                    .edges
                    .push([End::Hidden, End::Output(model.outputs.len() as u8)]),
            }
            prop_assert_eq!(
                Description::parse(&model.wire()).err(),
                Some(Unreadable::Malformed)
            );
        }

        /// D6.
        #[test]
        fn parse_returns_for_any_bytes(bytes in bytes_to(64), versioned in any::<bool>()) {
            let mut bytes = bytes;
            if let (true, Some(first)) = (versioned, bytes.first_mut()) {
                *first = VERSION;
            }
            let _ = Description::parse(&bytes);
        }
    }
}
