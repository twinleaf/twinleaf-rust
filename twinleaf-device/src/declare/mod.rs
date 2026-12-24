//! What a board's entries are declared with: [`settings!`](crate::settings),
//! [`plan!`](crate::plan), [`report!`](crate::report) and [`diagnostics!`](crate::diagnostics)
//! build its groups, so a firmware board and a simulated one declare theirs the same way.
//!
//! A plan's outputs and shares go to a [`Publish`](crate::rpc::Publish), and a report's writable
//! entry to a [`Process`]; a platform implements both for the cells its tasks wait on.
//!
//! # Examples
//!
//! ```
//! use core::sync::atomic::{AtomicBool, AtomicU32};
//! use twinleaf_device::declare::{Board, Counted};
//!
//! static ON: AtomicBool = AtomicBool::new(false);
//! static CYCLES: AtomicU32 = AtomicU32::new(7);
//!
//! /// The step the regulator holds.
//! fn step() -> u8 {
//!     2
//! }
//!
//! twinleaf_device::report! {
//!     /// The regulator's state.
//!     pub struct RegulatorReport as "regulator" {
//!         /// Whether it is on.
//!         on: bool = &ON,
//!         /// The step it holds.
//!         step as "set.step": u8 = step,
//!     }
//! }
//!
//! twinleaf_device::diagnostics! {
//!     /// The regulator's counters, for developers.
//!     pub struct RegulatorCounters as "regulator" {
//!         /// Cycles since boot.
//!         cycles: u32 = &CYCLES,
//!     }
//! }
//!
//! twinleaf_device::plan! {
//!     /// The sensor.
//!     pub struct Sensor {
//!         /// The sensor's gain.
//!         request gain as "sensor.gain": f32 = 1.0;
//!     }
//! }
//!
//! twinleaf_device::settings! {
//!     /// Board settings.
//!     pub struct Settings {
//!         /// The sensor.
//!         sensor: Sensor = Sensor::new(),
//!         /// The regulator's state.
//!         regulator: RegulatorReport = RegulatorReport::new(),
//!         /// The regulator's counters.
//!         counters: RegulatorCounters = RegulatorCounters::new(),
//!     }
//! }
//!
//! let mut settings = Settings::new();
//! assert_eq!(settings.sensor.gain(), 1.0);
//! let mut names = Vec::new();
//! settings.specs(&mut |spec| names.push(spec.name));
//! assert_eq!(
//!     names,
//!     ["sensor.gain", "regulator.on", "regulator.set.step", "regulator.cycles"]
//! );
//! assert_eq!(Settings::ENTRIES, 4);
//! ```

use crate::device::{Ask, Pass, Reason, Refusal, Restart, Standard, PRIVILEGED};
use crate::rpc::{
    put, Access, Atomic, Columns, GroupFacts, Kind, Range, Relation, Reply, RpcSpec, Scalar,
};
use crate::storage::conf;
use twinleaf_proto::rpc::RpcError;

#[cfg(test)]
pub(crate) mod tests;

/// A board's part that states how many entries it visits, so its board's table is sized at
/// compile time, the shares by path it reads and keeps, so its board orders its plans, and what
/// its source says of its entries.
pub trait Counted {
    /// How many entries it visits.
    const ENTRIES: usize;
    /// The shares, by name, its plans read of other groups.
    const READS: &'static [&'static str] = &[];
    /// The shares, by name, it keeps for other groups' plans.
    const SHARES: &'static [&'static str] = &[];

    /// Hands `visit` each entry and group that has a doc comment, and that comment's lines
    /// joined with a space, for a host's tool to write to a file. Only a build that calls it
    /// holds their text.
    ///
    /// [`plan!`](crate::plan), [`report!`](crate::report), [`diagnostics!`](crate::diagnostics)
    /// and [`settings!`](crate::settings) write it. A part written by hand says nothing unless it
    /// does, and nor does a group `named(…)`, as `new` takes its names.
    fn sentences(visit: &mut dyn FnMut(Subject, &'static str)) {
        let _ = visit;
    }
}

/// What a sentence is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
    /// The group of this name.
    Group(&'static str),
    /// The entry of this full name.
    Entry(&'static str),
}

#[doc(hidden)]
pub use twinleaf_device_macros::sentence;

/// A host's cell for a plan's outputs and shares: the last value until it is taken.
#[cfg(any(test, feature = "sim"))]
impl<T: Send> crate::rpc::Publish<T> for std::sync::Mutex<Option<T>> {
    fn publish(&self, value: T) {
        *self
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(value);
    }
}

/// Where a report's or a diagnostic's field reads its value, `Via` telling an atomic from a function.
pub trait Source<T, Via> {
    /// The value now.
    fn read(&self) -> T;
}

/// [`Source`] through an [`Atomic`].
#[doc(hidden)]
pub enum ByAtomic {}

/// [`Source`] through a function.
#[doc(hidden)]
pub enum ByCall {}

/// [`Source`] through a value its report's source holds.
#[doc(hidden)]
pub enum ByValue {}

impl<T, A: Atomic<T> + ?Sized> Source<T, ByAtomic> for &A {
    fn read(&self) -> T {
        A::load(self)
    }
}

impl<T, F: Fn() -> T> Source<T, ByCall> for F {
    fn read(&self) -> T {
        self()
    }
}

impl<T: Copy> Source<T, ByValue> for T {
    fn read(&self) -> T {
        *self
    }
}

impl<T: Copy> Source<T, ByValue> for &T {
    fn read(&self) -> T {
        **self
    }
}

/// Where a host's write of a report's entry goes, which its report reads back from its source.
pub trait Process<T> {
    /// Take `value`, or refuse it, saying why.
    fn set(&self, value: T) -> Result<(), Refusal>;
}

impl<T, U, E: Into<Refusal>, F: Fn(T) -> Result<U, E>> Process<T> for F {
    fn set(&self, value: T) -> Result<(), Refusal> {
        self(value).map(drop).map_err(Into::into)
    }
}

/// What a [`plan!`](crate::plan) item computes, its refusal depending on a privileged request
/// when it reads one.
#[doc(hidden)]
pub fn planned<T>(
    privileged: bool,
    value: impl FnOnce() -> Result<T, Refusal>,
) -> Result<T, Refusal> {
    value().map_err(|refusal| Refusal {
        privileged: refusal.privileged | privileged,
        ..refusal
    })
}

/// A value a readout hands its device, encoded as its RPC replies it.
pub trait Value {
    /// Encode it into `out`.
    fn write(&self, out: &mut Reply) -> Result<(), RpcError>;
}

impl<T: Scalar> Value for T {
    fn write(&self, out: &mut Reply) -> Result<(), RpcError> {
        Scalar::encode(*self, out)
    }
}

/// Which of a readout's entries a sample takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sample<'a> {
    /// Every one, as a heartbeat does.
    Every,
    /// The one a host reads, called this.
    Read(&'a str),
    /// The ones a commit's outputs move, as the commit that published them ends.
    Consequences,
}

impl Sample<'_> {
    /// Whether it takes the entry called `name`, which a commit's outputs move or not.
    pub fn picks(self, name: &str, moves: bool) -> bool {
        match self {
            Self::Every => true,
            Self::Read(read) => read == name,
            Self::Consequences => moves,
        }
    }
}

/// What a board reads out and never commits: a report's state, or a developer's diagnostics.
pub trait Readout {
    /// Visit each entry's table entry and its value now, in table order.
    fn read(&self, visit: &mut dyn FnMut(RpcSpec, &dyn Value));

    /// Take what the tasks behind the entries `which` picks now say, naming each that moved.
    fn sample(&mut self, which: Sample<'_>, moved: &mut dyn FnMut(&'static str)) {
        let _ = (which, moved);
    }

    /// Hand a host's write of `value` to the [`Process`] of the entry called `name`.
    fn write(&self, name: &str, value: &[u8]) -> Result<(), Refusal> {
        let _ = (name, value);
        Err(RpcError::ReadOnly.into())
    }
}

/// A diagnostic `read` computes when asked, typed so its entry and reply agree;
/// see [the five channels](crate#channels) for when a value is one.
pub struct Probe<T: Scalar> {
    name: &'static str,
    read: fn() -> T,
}

impl<T: Scalar> Probe<T> {
    /// `name`, answered with what `read` returns.
    pub const fn new(name: &'static str, read: fn() -> T) -> Self {
        Self { name, read }
    }
}

/// A diagnostic's entry, `name` of `kind`, privileged so no board can make one public.
pub const fn diagnostic(name: &'static str, kind: Kind) -> RpcSpec {
    RpcSpec::prop(name, kind, Access::READ).privileged()
}

/// A request's entry, `name` of `kind`, read, written and announced, and `persistent` and
/// `privileged` or not.
pub const fn request(
    name: &'static str,
    kind: Kind,
    persistent: bool,
    privileged: bool,
) -> RpcSpec {
    let access = match persistent {
        true => Access::RW.union(Access::PERSISTENT),
        false => Access::RW,
    };
    let access = match privileged {
        true => access.privileged(),
        false => access,
    };
    RpcSpec::prop(name, kind, access).announced()
}

/// A developer's number, whose entry the device makes privileged so no board can make one public.
impl<T: Scalar> Readout for Probe<T> {
    fn read(&self, visit: &mut dyn FnMut(RpcSpec, &dyn Value)) {
        visit(diagnostic(self.name, T::KIND), &(self.read)());
    }
}

impl<T: Scalar> Counted for Probe<T> {
    const ENTRIES: usize = 1;
}

/// Where a board's struct `S` keeps one of its parts, as `T`.
pub type Reach<S, T> = fn(&mut S) -> &mut T;

/// A part of a board's struct `S`: a group, with the step a commit runs of it, or a readout.
pub enum Member<S> {
    /// A group.
    Group(Step<S>),
    /// A readout.
    Readout(Reach<S, dyn Readout>),
}

impl<S> Clone for Member<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Member<S> {}

/// Where an entry lies among its board's parts.
#[derive(Clone, Copy)]
pub enum Place {
    /// At this field of the plan of the group at this place in [`Board::PLANS`].
    Group(u8, u8),
    /// At this entry of the readout at this place in [`Board::READOUTS`].
    Readout(u8, u8),
}

/// What a field of a board's struct `S`, which `A` reaches, is to it.
pub trait Part<S, A> {
    /// It, as its board reaches it.
    const MEMBER: Member<S>;

    /// The group it states, if it describes one.
    fn groups(&self, visit: &mut dyn FnMut(&'static GroupFacts)) {
        let _ = visit;
    }
}

impl<S, A: At<S, Group = R>, R: Readout + 'static> Part<S, A> for R {
    const MEMBER: Member<S> = Member::Readout(|s| A::at(s));
}

/// Where a board's struct `S` keeps one of its groups.
pub trait At<S> {
    /// The group.
    type Group;
    /// It, in `s`.
    fn at(s: &mut S) -> &mut Self::Group;
}

/// A board's struct of settings that holds the group `G`, which the plans that read it reach.
pub trait Has<G> {
    /// The group.
    fn get(&mut self) -> &mut G;
}

/// A board's struct of settings, whose plans one commit runs in order.
pub trait Board: Sized + 'static + Has<Standard> + Columns {
    /// Its groups' plans, each after every plan whose share it reads.
    const ORDER: &'static [Option<Step<Self>>];
    /// For each place in [`Board::ORDER`], the places whose shares it reads.
    const UP: &'static [u64];
    /// Its groups' plans, in table order, its [`Standard`] settings' first: what a commit holds.
    const PLANS: &'static [Reach<Self, dyn Plan>];
    /// Its readouts, in table order: what is only observed.
    const READOUTS: &'static [Reach<Self, dyn Readout>];

    /// Where its entry at table position `at` lies, if it has one there.
    fn place(at: usize) -> Option<Place>;

    /// The standard settings it holds ahead of its own.
    fn standard(&self) -> &Standard;

    /// Every group it states, each parent ahead of its children, in the same order at every
    /// call. A description holds them, and the edges and outputs each states.
    fn groups(&self, visit: &mut dyn FnMut(&'static GroupFacts));

    /// Every entry's table entry, in table order.
    fn specs(&mut self, visit: &mut dyn FnMut(RpcSpec)) {
        (0..)
            .map_while(Self::place)
            .for_each(|place| entry(self, place, &mut |spec, _| visit(spec.clone())));
    }
}

/// An entry of a board as [`entry`] finds it: a group's field, or a readout's value.
pub(crate) enum Found<'a, 'p> {
    Field(&'a Parts<'p>, usize),
    Value(&'a dyn Value),
}

/// Hand `found` the table entry of `board`'s entry at `place`, and the entry.
pub(crate) fn entry<B: Board>(
    board: &mut B,
    place: Place,
    found: &mut dyn FnMut(&RpcSpec, Found<'_, '_>),
) {
    match place {
        Place::Group(plan, field) => {
            let parts = B::PLANS[usize::from(plan)](board).parts();
            let field = usize::from(field);
            found(&parts.fields[field].spec, Found::Field(&parts, field));
        }
        Place::Readout(readout, entry) => {
            let mut at = 0;
            B::READOUTS[usize::from(readout)](board).read(&mut |spec, value| {
                if at == usize::from(entry) {
                    found(&spec, Found::Value(value));
                }
                at += 1;
            });
        }
    }
}

/// A step's turn over a board's struct `S`, refused or done.
pub type Turn<S, T> = fn(&mut S) -> Result<T, Refusal>;

/// A step's boot rules over a board's struct `S`, moving its next requests after a restart.
pub type Boot<S> = fn(&mut S, Restart) -> Result<(), RpcError>;

/// One plan of a board's struct `S`, as a commit runs it.
pub struct Step<S> {
    /// What it holds.
    pub state: Reach<S, dyn Plan>,
    /// Move its next requests as its boot rules ask.
    pub boot: Option<Boot<S>>,
    /// Plan its next requests, or the ones that last ran, with what the plans before it share.
    pub plan: fn(&mut S, bool) -> Result<(), Refusal>,
    /// Show the views that read what the plans after it share.
    pub show: Option<Turn<S, ()>>,
    /// Signal what it runs to its tasks.
    pub publish: Option<fn(&mut S)>,
}

impl<S> Clone for Step<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Step<S> {}

/// What a commit plans for a value next, beside what runs.
#[derive(Clone, Copy)]
pub struct Staged<T> {
    /// What runs.
    pub live: T,
    /// What the commit plans.
    pub next: T,
}

impl<T: Copy> Staged<T> {
    /// Run what is next, or begin again at what runs.
    fn stage(&mut self, run: bool) {
        match run {
            true => self.live = self.next,
            false => self.next = self.live,
        }
    }
}

/// One entry of a plan: its table entry, and where its bytes lie.
pub struct Field {
    /// Its table entry.
    pub spec: RpcSpec,
    /// Where its bytes start among the requests, or the views.
    pub at: usize,
    /// What it is.
    pub holds: Holds,
}

/// What a plan's entry is.
pub enum Holds {
    /// A request: what takes a written value within a range, and what holds it within a bound.
    Request(Admit, Option<Clamp>),
    /// A view, and the request a write of it moves with what that takes.
    View(Option<(usize, Put)>),
    /// An action that puts the request at this place back at its default, or every one.
    Reset(Option<usize>),
    /// Why what was asked conflicts.
    Conflict,
}

/// Decode a written value, refuse it outside a range, and encode it into the request's bytes.
pub type Admit = fn(&[u8], Option<&Range>, &mut [u8]) -> Result<(), RpcError>;

/// Hold a request's bytes within a bound's, a cap or a floor.
pub type Clamp = fn(&mut [u8], &[u8], bool);

/// Encode what a written view, with the requests, gives its request.
pub type Put = fn(&[u8], &[u8], &mut Reply) -> Result<(), RpcError>;

/// How many bytes a value of `kind` takes.
///
/// # Panics
///
/// At compile time, for a kind of no fixed size.
pub const fn width(kind: Kind) -> usize {
    match kind {
        Kind::Uint(size) | Kind::Int(size) | Kind::Float(size) | Kind::Bytes(size) => size as usize,
        Kind::Bool => 1,
        Kind::Any | Kind::Void | Kind::String => panic!("a plan's values take a fixed size"),
    }
}

/// Where each of values of `kinds` starts, one after another, and where they end.
pub const fn spans<const N: usize, const M: usize>(kinds: [Kind; N]) -> [usize; M] {
    let (mut at, mut each) = ([0; M], 0);
    while each < N {
        at[each + 1] = at[each] + width(kinds[each]);
        each += 1;
    }
    at
}

/// `value` encoded into `out`, which it must fill, unless `out` holds a value equal to it.
pub fn set<T: Scalar>(out: &mut [u8], value: T) -> Result<(), RpcError> {
    if T::decode(out).is_ok_and(|held| held == value) {
        return Ok(());
    }
    let mut encoded = Reply::new();
    value.encode(&mut encoded)?;
    (encoded.len() == out.len())
        .then(|| out.copy_from_slice(&encoded))
        .ok_or(RpcError::ArgsSize)
}

/// The value encoded at `at` of `bytes`.
pub fn get<T: Scalar>(bytes: &[u8], at: usize) -> Result<T, RpcError> {
    let span = bytes.get(at..at + width(T::KIND)).ok_or(RpcError::State)?;
    T::decode(span)
}

/// [`Admit`] for a request of `T`.
pub fn admit<T: Scalar>(
    args: &[u8],
    range: Option<&Range>,
    out: &mut [u8],
) -> Result<(), RpcError> {
    checked::<T>(args, range, out, Ok)
}

/// [`Admit`] for a request of `T` that `check` takes first.
pub fn checked<T: Scalar>(
    args: &[u8],
    range: Option<&Range>,
    out: &mut [u8],
    check: fn(T) -> Result<T, RpcError>,
) -> Result<(), RpcError> {
    let value = check(T::decode(args)?)?;
    match range.is_some_and(|range| !value.within(range)) {
        true => Err(RpcError::Range),
        false => set(out, value),
    }
}

/// [`Clamp`] for a request of `T`.
pub fn clamp<T: Scalar + PartialOrd>(value: &mut [u8], bound: &[u8], cap: bool) {
    if let (Ok(held), Ok(limit)) = (T::decode(value), T::decode(bound)) {
        if (cap && held > limit) || (!cap && held < limit) {
            let _ = set(value, limit);
        }
    }
}

/// What a plan holds, through one vtable whatever its types.
pub trait Plan {
    /// Its entries, its defaults, what runs and what the commit plans.
    fn parts(&mut self) -> Parts<'_>;
    /// Run what the commit planned, or begin a commit at what runs.
    fn stage(&mut self, run: bool);
}

/// A group's state: its requests' `D` bytes of defaults, its requests, the ones that last ran and
/// its views as `N` bytes, its conflict, and its shares and outputs, each as it runs and as a
/// commit plans it.
pub struct Planned<T, const N: usize, const D: usize, const H: usize> {
    fields: &'static [Field],
    defaults: [u8; D],
    bytes: Staged<[u8; N]>,
    conflict: [Staged<Option<Refusal>>; H],
    /// What it shares and signals, once it planned.
    pub shares: Staged<Option<T>>,
}

impl<T: Copy, const N: usize, const D: usize, const H: usize> Planned<T, N, D, H> {
    /// A plan of `fields` at `defaults`, which a commit plans before its tasks hear it.
    pub fn new(fields: &'static [Field], defaults: [u8; D]) -> Self {
        let mut bytes = [0; N];
        bytes[..D].copy_from_slice(&defaults);
        bytes.copy_within(..D, D);
        Self {
            fields,
            defaults,
            bytes: Staged {
                live: bytes,
                next: bytes,
            },
            conflict: [Staged {
                live: None,
                next: None,
            }; H],
            shares: Staged {
                live: None,
                next: None,
            },
        }
    }

    /// The next requests, or the ones that last ran.
    pub fn requests(&self, ran: bool) -> &[u8] {
        let at = D * usize::from(ran);
        &self.bytes.next[at..at + D]
    }

    /// The next views.
    pub fn views(&mut self) -> &mut [u8] {
        &mut self.bytes.next[2 * D..]
    }

    /// The request at `at` as it runs.
    pub fn get<V: Scalar>(&self, at: usize) -> V {
        get(&self.bytes.live, at).expect("a request decodes as it was encoded")
    }
}

impl<T: Copy, const N: usize, const D: usize, const H: usize> Plan for Planned<T, N, D, H> {
    fn parts(&mut self) -> Parts<'_> {
        Parts {
            fields: self.fields,
            defaults: &self.defaults,
            live: &self.bytes.live,
            next: &mut self.bytes.next,
            conflict: &mut self.conflict,
        }
    }

    fn stage(&mut self, run: bool) {
        self.bytes.stage(run);
        self.conflict.iter_mut().for_each(|held| held.stage(run));
        self.shares.stage(run);
    }
}

/// A plan's entries, its defaults, what runs and what the commit plans, as bytes.
pub struct Parts<'a> {
    pub(crate) fields: &'static [Field],
    defaults: &'a [u8],
    pub(crate) live: &'a [u8],
    next: &'a mut [u8],
    conflict: &'a mut [Staged<Option<Refusal>>],
}

impl Parts<'_> {
    /// Take `value` into the request at `field` of the next requests.
    pub fn set<V: Scalar>(&mut self, field: usize, value: V) -> Result<(), RpcError> {
        let mut encoded = Reply::new();
        value.encode(&mut encoded)?;
        self.admit(field, &encoded)
    }

    /// Take `args` into the request at `field` of the next requests.
    fn admit(&mut self, field: usize, args: &[u8]) -> Result<(), RpcError> {
        let Field { spec, at, holds } = &self.fields[field];
        let Holds::Request(admit, _) = holds else {
            return Err(RpcError::ReadOnly);
        };
        admit(
            args,
            spec.facts.range,
            &mut self.next[*at..*at + width(spec.kind)],
        )
    }

    /// Write `args` to the request called `name`, if it holds one.
    fn write(&mut self, name: &str, args: &[u8]) -> Option<Result<(), RpcError>> {
        let mut fields = self.fields.iter();
        let field = fields.position(|field| {
            field.spec.name == name && matches!(field.holds, Holds::Request(..))
        })?;
        Some(self.admit(field, args))
    }

    /// Put what the action called `name` resets back at its defaults, if it holds that action.
    fn reset(&mut self, name: &str) -> Option<()> {
        let action = self.fields.iter().find(|field| field.spec.name == name)?;
        let span = match action.holds {
            Holds::Reset(Some(request)) => {
                let Field { spec, at, .. } = &self.fields[request];
                *at..*at + width(spec.kind)
            }
            Holds::Reset(None) => 0..self.defaults.len(),
            Holds::Request(..) | Holds::View(_) | Holds::Conflict => return None,
        };
        self.next[span.clone()].copy_from_slice(&self.defaults[span]);
        Some(())
    }

    /// Take what `image` stores for each persistent request.
    fn restore(&mut self, image: &[u8]) -> Result<(), RpcError> {
        let fields = self.fields;
        (0..fields.len())
            .filter(|&field| fields[field].spec.access.contains(Access::PERSISTENT))
            .try_for_each(|field| match conf::stored(image, fields[field].spec.name) {
                Some(stored) => self.admit(field, stored).map_err(|_| RpcError::Load),
                None => Ok(()),
            })
    }

    /// Put the next requests back at the defaults.
    fn back(&mut self) {
        self.next[..self.defaults.len()].copy_from_slice(self.defaults);
    }

    /// Hold each next request within the floors and then the caps the others set, the cap winning.
    fn clamp(&mut self) {
        let fields = self.fields;
        let bounds = fields.iter().filter_map(|bound| {
            let (of, cap) = match bound.spec.facts.relation {
                Relation::UpperLimitOf(of) => (of, true),
                Relation::LowerLimitOf(of) => (of, false),
                Relation::None | Relation::ViewOf(_) | Relation::OwnedBy(_) => return None,
            };
            let held = fields.iter().find(|field| field.spec.name == of)?;
            let Holds::Request(_, Some(clamp)) = held.holds else {
                return None;
            };
            Some((bound, held, clamp, cap))
        });
        for _ in fields {
            let floors_first = bounds
                .clone()
                .filter(|bound| !bound.3)
                .chain(bounds.clone().filter(|bound| bound.3));
            for (bound, held, clamp, cap) in floors_first {
                let mut limit = [0; 8];
                let limit = &mut limit[..width(bound.spec.kind)];
                limit.copy_from_slice(&self.next[bound.at..bound.at + limit.len()]);
                clamp(
                    &mut self.next[held.at..held.at + width(held.spec.kind)],
                    limit,
                    cap,
                );
            }
        }
    }

    /// Note the next requests as the ones that ran, and `conflict` as why the next ones did not.
    fn ran(&mut self, conflict: Option<Refusal>) {
        let requests = self.defaults.len();
        if conflict.is_none() {
            self.next.copy_within(..requests, requests);
        }
        self.conflict
            .iter_mut()
            .for_each(|held| held.next = conflict);
    }

    /// Whether what it runs on moved.
    fn moved(&self) -> bool {
        let ran = self.defaults.len()..2 * self.defaults.len();
        self.live[ran.clone()] != self.next[ran]
    }

    /// Note in `pass` each entry the commit moves.
    fn announce(&self, pass: &mut Pass<'_, '_>) {
        let views = 2 * self.defaults.len();
        for Field { spec, at, holds } in self.fields {
            let span = |base: usize| base + at..base + at + width(spec.kind);
            let moved = match holds {
                Holds::Request(..) => self.live[span(0)] != self.next[span(0)],
                Holds::View(_) => self.live[span(views)] != self.next[span(views)],
                Holds::Conflict => {
                    let shown = |refusal: Option<Refusal>, before| {
                        refusal.map_or(Reason::NONE, |refusal| {
                            pass.commit.shown_at(refusal, before)
                        })
                    };
                    (self.conflict.iter())
                        .any(|held| shown(held.live, true) != shown(held.next, false))
                }
                Holds::Reset(_) => false,
            };
            if moved {
                pass.mark(spec.name);
            }
        }
    }

    /// Encode what the entry at `field` reads as it runs, as a session `unlocked` or not reads it.
    pub(crate) fn read(
        &self,
        field: usize,
        unlocked: bool,
        out: &mut Reply,
    ) -> Result<(), RpcError> {
        let Field { spec, at, holds } = &self.fields[field];
        let span = |base: usize| &self.live[base + at..base + at + width(spec.kind)];
        match holds {
            Holds::Request(..) => put(out, span(0)),
            Holds::View(_) => put(out, span(2 * self.defaults.len())),
            Holds::Conflict => match self.conflict.first().and_then(|held| held.live) {
                Some(refusal) if refusal.privileged && !unlocked => {
                    Reason::from(PRIVILEGED).encode(out)
                }
                Some(refusal) => refusal.why.encode(out),
                None => Reason::NONE.encode(out),
            },
            Holds::Reset(_) => Err(RpcError::NotFound),
        }
    }

    /// What a host's request with `args` does to the entry at `field`, staging into `staged` what
    /// it writes.
    pub(crate) fn reach(
        &self,
        field: usize,
        args: &[u8],
        staged: &mut Reply,
    ) -> Result<Reached, RpcError> {
        let Field { spec, holds, .. } = &self.fields[field];
        let name = |field: usize| self.fields[field].spec.name;
        match (holds, args) {
            (Holds::Reset(_), _) => Ok(Reached::Run(spec.name)),
            (Holds::Request(..) | Holds::View(_) | Holds::Conflict, []) => Ok(Reached::Read),
            (Holds::Request(..), _) => put(staged, args).map(|()| Reached::Written(spec.name)),
            (Holds::View(Some((request, put))), _) => {
                put(args, &self.live[..self.defaults.len()], staged)?;
                Ok(Reached::Written(name(*request)))
            }
            (Holds::View(None) | Holds::Conflict, _) => Err(RpcError::ReadOnly),
        }
    }

    /// Store in `image` each persistent request as it runs, if `always` or `stored` says an entry
    /// of it moved since boot.
    pub(crate) fn save<const M: usize>(
        &self,
        always: bool,
        stored: impl Fn(&str) -> bool,
        image: &mut conf::Image<M>,
    ) -> Result<(), RpcError> {
        if !always && !self.fields.iter().any(|field| stored(field.spec.name)) {
            return Ok(());
        }
        (self.fields.iter())
            .filter(|field| field.spec.access.contains(Access::PERSISTENT))
            .try_for_each(|Field { spec, at, .. }| {
                let value = &self.live[*at..*at + width(spec.kind)];
                conf::put(image, spec.name.as_bytes(), value)
            })
    }
}

/// What a host's request does to the entry it reaches.
pub(crate) enum Reached {
    /// Writes the request called this, then reads the entry.
    Written(&'static str),
    /// Runs the action called this.
    Run(&'static str),
    /// Reads it.
    Read,
    /// Writes it through the source behind it, of the readout at this place in its board's.
    Set(u8),
}

/// Run `pass` through the plans of `board` in order, each from what runs: take what it asks into
/// each plan's requests, plan each once, show each once, and run them all, or none if one refused,
/// noting what moved and signalling each plan whose requests, or a plan's before it, moved.
pub fn update<S: Board>(board: &mut S, pass: &mut Pass<'_, '_>) {
    let restoring = match pass.ask {
        Ask::Restore(..) => true,
        Ask::Run(_) | Ask::Settle | Ask::Write(..) => false,
    };
    let steps = || {
        S::ORDER
            .iter()
            .enumerate()
            .filter_map(|(at, step)| Some((at, (*step)?)))
    };
    let mut moved = 0u64;
    for (at, step) in steps() {
        (step.state)(board).stage(false);
        match pass.ask {
            Ask::Restore(image, restart) => {
                let restored = (step.state)(board).parts().restore(image);
                let booted = restart
                    .zip(step.boot)
                    .map_or(Ok(()), |(restart, boot)| boot(board, restart));
                pass.outcome = pass.outcome.and(restored).and(booted);
            }
            Ask::Settle => {}
            Ask::Run(name) => {
                (step.state)(board).parts().reset(name);
            }
            Ask::Write(name, args) => {
                if let Some(Err(error)) = (step.state)(board).parts().write(name, args) {
                    pass.block(error.into());
                }
            }
        }
        let refused = match settle(board, &step) {
            Ok(None) => None,
            Ok(Some(conflict)) => restoring.then_some(conflict),
            Err(refusal) => Some(refusal),
        };
        if let Some(refusal) = refused {
            let retried = match pass.ask {
                Ask::Restore(..) => {
                    let why = pass.commit.shown(refusal);
                    pass.repaired.get_or_insert(Refusal { why, ..refusal });
                    (step.state)(board).parts().back();
                    settle(board, &step).err()
                }
                Ask::Settle | Ask::Run(_) | Ask::Write(..) => Some(refusal),
            };
            if let Some(refusal) = retried {
                pass.block(refusal);
            }
        }
        if restoring || S::UP[at] & moved != 0 || (step.state)(board).parts().moved() {
            moved |= 1 << at;
        }
    }
    for show in steps().filter_map(|(_, step)| step.show) {
        if let Err(refusal) = show(board) {
            pass.block(refusal);
        }
    }
    if pass.blocked.is_some() {
        return;
    }
    for (_, step) in steps() {
        let plan = (step.state)(board);
        plan.parts().announce(pass);
        plan.stage(true);
    }
    let owed = steps().filter(|&(at, _)| moved >> at & 1 == 1);
    for publish in owed.filter_map(|(_, step)| step.publish) {
        publish(board);
        pass.commit.consequences = true;
    }
}

/// Plan `step`'s next requests held within their bounds: the conflict when it holds and plans what
/// last ran instead, keeping what runs if that fails too.
fn settle<S>(board: &mut S, step: &Step<S>) -> Result<Option<Refusal>, Refusal> {
    let hold = !(step.state)(board).parts().conflict.is_empty();
    (step.state)(board).parts().clamp();
    let conflict = match (step.plan)(board, false) {
        Ok(()) => None,
        Err(refusal) if hold => {
            let _ = (step.plan)(board, true);
            Some(refusal)
        }
        Err(refusal) => return Err(refusal),
    };
    (step.state)(board).parts().ran(conflict);
    Ok(conflict)
}

/// How many of `members` are groups.
pub const fn groups<S, const N: usize>(members: &[Member<S>; N]) -> usize {
    let (mut groups, mut at) = (0, 0);
    while at < N {
        groups += match members[at] {
            Member::Group(_) => 1,
            Member::Readout(_) => 0,
        };
        at += 1;
    }
    groups
}

/// A board's `N` parts' steps in commit order, its `G` groups' plans and `R` readouts each in table
/// order, and where its `E` entries lie.
pub struct Sorted<S, const N: usize, const G: usize, const R: usize, const E: usize> {
    /// The step of each part in commit order, none for a readout.
    pub order: [Option<Step<S>>; N],
    /// Its groups' plans.
    pub plans: [Reach<S, dyn Plan>; G],
    /// Its readouts.
    pub readouts: [Reach<S, dyn Readout>; R],
    /// Where each entry lies, in table order.
    pub table: [Place; E],
}

/// `members`, each holding its count of `entries`, sorted into groups and readouts, and into the commit order `places` gives.
///
/// # Panics
///
/// At compile time, for more than 256 parts or 256 entries of one.
pub const fn sorted<S, const N: usize, const G: usize, const R: usize, const E: usize>(
    members: [Member<S>; N],
    places: [usize; N],
    entries: [usize; N],
) -> Sorted<S, N, G, R, E> {
    let mut sorted = Sorted {
        order: [None; N],
        plans: [unsorted as _; G],
        readouts: [unsorted as _; R],
        table: [Place::Group(0, 0); E],
    };
    let (mut at, mut placed, mut groups) = (0, 0, 0);
    while at < N {
        let (each, mut entry) = (at - groups, 0);
        assert!(
            at < 256 && entries[at] <= 256,
            "a board holds at most 256 parts of 256 entries"
        );
        while entry < entries[at] {
            sorted.table[placed + entry] = match members[at] {
                Member::Group(_) => Place::Group(groups as u8, entry as u8),
                Member::Readout(_) => Place::Readout(each as u8, entry as u8),
            };
            entry += 1;
        }
        sorted.order[at] = match members[places[at]] {
            Member::Group(step) => Some(step),
            Member::Readout(_) => None,
        };
        match members[at] {
            Member::Group(step) => (sorted.plans[groups], groups) = (step.state, groups + 1),
            Member::Readout(readout) => sorted.readouts[each] = readout,
        }
        (placed, at) = (placed + entries[at], at + 1);
    }
    sorted
}

/// What [`sorted`] holds at each place until it sorts a part there, which it does at every place.
fn unsorted<S, T: ?Sized>(_: &mut S) -> &mut T {
    unreachable!("sorted fills every place")
}

/// For each place of `order` over `groups`, each its `(reads, shares)`, the places it reads a share of.
///
/// # Panics
///
/// At compile time, for more than 64 groups.
pub const fn upstream<const N: usize>(
    groups: [(&[&str], &[&str]); N],
    order: [usize; N],
) -> [u64; N] {
    assert!(N <= 64, "a struct of settings holds at most 64 groups");
    let (mut up, mut at) = ([0; N], 0);
    while at < N {
        let mut other = 0;
        while other < N {
            if reads(groups[order[at]].0, groups[order[other]].1) {
                up[at] |= 1 << other;
            }
            other += 1;
        }
        at += 1;
    }
    up
}

/// Whether one of `reads` is one of `shares`.
const fn reads(reads: &[&str], shares: &[&str]) -> bool {
    let mut read = 0;
    while read < reads.len() {
        let mut share = 0;
        while share < shares.len() {
            if same(reads[read], shares[share]) {
                return true;
            }
            share += 1;
        }
        read += 1;
    }
    false
}

/// The order a struct of `groups`, each its `(reads, shares)`, refreshes them in: each after
/// every other one that keeps a share it reads.
///
/// # Panics
///
/// At compile time, where groups read each other's shares in a cycle.
pub const fn order<const N: usize>(groups: [(&[&str], &[&str]); N]) -> [usize; N] {
    let (mut order, mut done, mut placed) = ([0; N], [false; N], 0);
    while placed < N {
        let mut next = 0;
        while next < N && (done[next] || waits(&groups, &done, next)) {
            next += 1;
        }
        assert!(
            next < N,
            "the settings' groups read each other's shares in a cycle"
        );
        (order[placed], done[next], placed) = (next, true, placed + 1);
    }
    order
}

/// Whether the group at `at` reads a share that one of `groups` not yet `done` keeps.
const fn waits(groups: &[(&[&str], &[&str])], done: &[bool], at: usize) -> bool {
    let mut other = 0;
    while other < groups.len() {
        if other != at && !done[other] && reads(groups[at].0, groups[other].1) {
            return true;
        }
        other += 1;
    }
    false
}

/// Whether `a` and `b` are the same name.
const fn same(a: &str, b: &str) -> bool {
    let (a, b, mut at) = (a.as_bytes(), b.as_bytes(), 0);
    while at < a.len() && a.len() == b.len() && a[at] == b[at] {
        at += 1;
    }
    at == a.len() && a.len() == b.len()
}

/// How many names `lists` hold together.
pub const fn total(lists: &[&[&str]]) -> usize {
    let (mut count, mut at) = (0, 0);
    while at < lists.len() {
        count += lists[at].len();
        at += 1;
    }
    count
}

/// The names of `lists`, one after another, `N` of them.
pub const fn joined<const N: usize>(lists: &[&[&'static str]]) -> [&'static str; N] {
    let (mut names, mut made, mut at) = ([""; N], 0, 0);
    while at < lists.len() {
        let mut name = 0;
        while name < lists[at].len() {
            names[made] = lists[at][name];
            (made, name) = (made + 1, name + 1);
        }
        at += 1;
    }
    names
}

/// Declares a board's struct of groups and readouts; see [the module](crate::declare).
///
/// `pub struct Settings(range: Range) { … }` takes `range` in `new`, for initial
/// values a board reads at boot, such as its straps. `pub struct Settings streams(STREAMS) { … }`
/// describes the named columns of `STREAMS`, its [`StreamDef`](crate::data::StreamDef)s in the
/// order of their ids, and a board without it names none. A board that names a column that is not
/// an unsigned integer does not compile. A struct of groups plans each after
/// every group whose share it reads; groups that read each other's shares do not compile:
///
/// ```compile_fail
/// # #[derive(Clone, Copy, Debug, PartialEq)]
/// # pub struct Level { total: u32 }
/// twinleaf_device::plan! {
///     /// A level that adds a step to what the echo shares.
///     pub struct Call as "call" hold {
///         const echoed = Echo::level;
///         /// What it adds.
///         request step: u32 = 1;
///         /// The level, for the echo.
///         share level: Level { total: echoed.total + step };
///     }
/// }
///
/// twinleaf_device::plan! {
///     /// A level that shares back what the call shares.
///     pub struct Echo as "echo" hold {
///         const called = Call::level;
///         /// The level, for the call.
///         share level: Level { total: called.total };
///     }
/// }
///
/// twinleaf_device::settings! {
///     /// Two groups that read each other's shares.
///     pub struct Cycle {
///         /// The one that adds.
///         call: Call = Call::new(),
///         /// The one that answers.
///         echo: Echo = Echo::new(),
///     }
/// }
/// ```
///
/// ```compile_fail
/// # use twinleaf_device::data::{ColumnDef, StreamDef};
/// # use twinleaf_device::rpc::Named;
/// static LEVEL: StreamDef = StreamDef {
///     name: "level",
///     columns: &[ColumnDef {
///         name: "level",
///         units: "V",
///         data_type: twinleaf_proto::data::DataType::F32,
///         description: "A level",
///         names: Named::Choice(&["low", "high"]),
///     }],
/// };
///
/// twinleaf_device::settings! {
///     /// A board that names the values of a float column.
///     pub struct Floating streams(&[&LEVEL]) {}
/// }
/// ```
///
/// ```
/// twinleaf_device::plan! {
///     /// A sensor whose gain the board's straps choose.
///     pub struct Sensor(gain: f32) {
///         /// The sensor's gain.
///         request gain as "sensor.gain": f32 = *gain;
///     }
/// }
///
/// twinleaf_device::settings! {
///     /// A gain the board's straps choose.
///     pub struct Strapped(gain: f32) {
///         /// The sensor.
///         sensor: Sensor = Sensor::new(gain),
///     }
/// }
///
/// assert_eq!(Strapped::new(2.0).sensor.gain(), 2.0);
/// ```
pub use twinleaf_device_macros::settings;

/// Declares a group whose views and outputs are one plan of its requests; see [the module](crate::declare).
///
/// `pub struct Name as "prefix" policy { … }` holds `const name: ty = expr;`, a `request name as
/// "rpc": ty = default, lo..=hi, flags;` (range, flags and `as` optional; a flag is `persistent`,
/// `privileged`, `checked(check)` for a check a written value passes first, or `publishes(target)`
/// for a target signalled its value), a node `name = expr;` after the
/// nodes it reads, a `view name as "rpc": ty = expr, put request = |value| expr;` (`put`
/// optional), and an `output name: Type { … } => &TARGET;` signalled what its struct expression
/// makes when a commit moves it, or `output name: Type = expr => &TARGET;`; a `share` in its place,
/// its target optional, is handed along the commit to the groups after it that read it as `const
/// name = Group::share;`, which describe the edge; `view const name = Group::share;` is read by the
/// group's views only, so a group may show what another planned on its share. An
/// `action name as "rpc" resets request;` puts the request back at its default as a host's write of
/// it would, and `resets;` alone every one. A `boot request = |restart| expr;` moves the request
/// once a boot has restored the settings, before anything publishes, from the requests restored and
/// the [`Restart`]; a `dev.conf.load` runs none. What an expression reads is what it names, and it
/// may fail with `?` on a reason. The policy, `refuse` or `hold`, what a write does when it fails:
/// hold keeps the write and the last plan, reported as `prefix.conflict`. A locked session reads
/// the reason of an item that reads a privileged request as [`PRIVILEGED`].
///
/// A group with no policy refuses and describes nothing of itself: each entry is named by its `as`,
/// joined to the prefix where it has one. A group `named(fields)` in place of `as "prefix"` takes
/// its entries from `fields`, which its `fields` builds from what `new` takes, so one type serves
/// under several names.
///
/// A request's or view's type may be followed by its facts, `[…]`, comma separated: a unit such as
/// `"mW"`, `step 10` for the distance between the values a host's slider and number field offer in
/// a request's range, which is above zero and no wider than the range and refuses no value between
/// two steps, `bits("first", …)` for the names of an unsigned integer's bits from bit zero,
/// `caps request` or `floors request` for a request that bounds another, clamping each
/// write of it by a host and moving it along when the bound moves past it, or `caps "entry"` for an
/// entry outside the group, which only the description states, `confirm true`, `confirm false` or
/// `confirm always`, and `choice("first", …)` for the names of its values. The group describes
/// itself: each entry's facts, and an edge from each request to each view and output that reads it.
///
/// `pub struct Name(cell: Type, …) as …` takes each `cell` in `new` and keeps it unless only
/// `named(…)` reads it, a target its outputs and shares name and a default may read, for a
/// platform that runs several devices. Each request reads as it runs through a method of its name.
///
/// ```
/// use std::sync::Mutex;
/// use twinleaf_device::{declare::{Board, Counted}, rpc::Publish};
///
/// /// What the part leaves of the total, as the task applies it.
/// #[derive(Clone, Copy, Debug, PartialEq)]
/// pub struct Room {
///     room: u32,
/// }
///
/// # struct Last(Mutex<Option<Room>>);
/// # impl Publish<Room> for Last {
/// #     fn publish(&self, value: Room) { *self.0.lock().unwrap() = Some(value); }
/// # }
/// static ROOM: Last = Last(Mutex::new(None));
///
/// twinleaf_device::plan! {
///     /// A part inside a total.
///     pub struct Budget as "budget" hold {
///         const unit: u32 = 2;
///         /// The total, in units.
///         request total: u32 = 10, 1..=100, persistent;
///         /// The part, in units.
///         request part: u32 = 4;
///         room = total.checked_sub(part).ok_or("the part exceeds the total")?;
///         /// What is left, in half units; a write moves the part.
///         view left as "room": u32 = room * unit, put part = |left| total - left / unit;
///         /// The room the task runs.
///         output running: Room { room } => &ROOM;
///     }
/// }
///
/// twinleaf_device::settings! {
///     /// The budget alone.
///     pub struct Alone {
///         /// The budget.
///         budget: Budget = Budget::new(),
///     }
/// }
///
/// let mut alone = Alone::new();
/// let mut names = Vec::new();
/// alone.specs(&mut |spec| names.push(spec.name));
/// assert_eq!(names, ["budget.total", "budget.part", "budget.room", "budget.conflict"]);
/// assert_eq!((alone.budget.total(), Budget::ENTRIES), (10, 4));
/// ```
///
/// A step with no range, or one wider than its range, does not compile, and nor do more names of
/// bits than a value has, names of the bits of what is no unsigned integer, or a choice beside
/// them:
///
/// ```compile_fail
/// twinleaf_device::plan! { pub struct P as "p" refuse { request a: u32 [step 10] = 0; } }
/// ```
///
/// ```compile_fail
/// twinleaf_device::plan! { pub struct P as "p" refuse { request a: u32 [step 11] = 0, 0..=10; } }
/// ```
///
/// ```compile_fail
/// twinleaf_device::report! { pub struct R { a: u32 [step 10] = || 0 } }
/// ```
///
/// ```compile_fail
/// twinleaf_device::report! { pub struct R { a: u32 [0..=10, step 0] = || 0 } }
/// ```
///
/// ```compile_fail
/// twinleaf_device::report! { pub struct R { a: u8 [bits("a","b","c","d","e","f","g","h","i")] = || 0 } }
/// ```
///
/// ```compile_fail
/// twinleaf_device::report! { pub struct R { a: bool [bits("a")] = || false } }
/// ```
///
/// ```compile_fail
/// twinleaf_device::report! { pub struct R { a: u8 [choice("a"), bits("b")] = || 0 } }
/// ```
///
/// A node or an output that reads a view, which nothing but a later view reads, does not compile:
///
/// ```compile_fail
/// # #[derive(Clone, Copy, Debug, PartialEq)]
/// # pub struct Room { left: u32 }
/// # struct Last;
/// # impl twinleaf_device::rpc::Publish<Room> for Last { fn publish(&self, _: Room) {} }
/// twinleaf_device::plan! {
///     /// A part inside a total.
///     pub struct Budget as "budget" refuse {
///         /// The total, in units.
///         request total: u32 = 10;
///         /// What is left, in units.
///         view left as "room": u32 = total;
///         /// The room the task runs.
///         output running: Room { left } => &Last;
///     }
/// }
/// ```
pub use twinleaf_device_macros::plan;

/// Declares a subsystem's state as a [`Readout`] its device announces as it moves; see
/// [the module](crate::declare).
///
/// `pub struct Name as "prefix" { field as "rpc": ty [facts] = value, … }` names each entry
/// `prefix.rpc`, or `prefix.field` without its `as`, and by its `as` alone without a prefix. Each
/// `value` reads an atomic, a function or what a leading `let now = source;` holds, which each
/// sample reads once for every field, so the fields of a sample come from one read of the source.
/// A field's type may be followed by its facts, `[…]`, a unit such as `"Hz"`, a range `lo..=hi`
/// and its `step`, `choice("first", …)` or `bits("first", …)` and `confirm true`, `confirm false` or `confirm always` as
/// [`plan!`](crate::plan) writes them, and `owned by "entry"` for one its source moves itself while
/// that entry is true.
///
/// A `derived` field is sampled as each commit that publishes outputs ends, as well as when read.
/// A field followed by `=> process` is sampled so too, and is a request a host writes through that
/// [`Process`], such as a closure of the value written, which answers with what its source then reads.
///
/// `pub struct Name(cell: Type, …) as …` takes each `cell` in `new` and keeps it, a source its
/// fields name, for a platform that runs several devices. `as "prefix" [0, 1]` declares the fields
/// once for each of those ports, `prefix0.field` first, each source a function of the port.
///
/// ```
/// use std::sync::Mutex;
/// use twinleaf_device::{declare::Readout, device::Refusal, rpc::RpcError};
///
/// /// Two channels a loop drives while it runs.
/// static DRIVES: Mutex<([f32; 2], bool)> = Mutex::new(([0.0; 2], false));
///
/// /// Drive `channel` at `value` by hand, which the loop refuses while it runs.
/// fn drive(channel: usize, value: f32) -> Result<f32, Refusal> {
///     let mut drives = DRIVES.lock().unwrap();
///     if drives.1 {
///         return Err(Refusal::new(RpcError::ReadOnly, "loop.enable"));
///     }
///     drives.0[channel] = value.clamp(0.0, 100.0);
///     Ok(drives.0[channel])
/// }
///
/// twinleaf_device::report! {
///     /// Each channel's drive and their total.
///     pub struct Drives {
///         let now = DRIVES.lock().unwrap().0;
///         /// The first channel's drive.
///         first as "first.drive": f32 ["mW", 0.0..=100.0] = now[0] => |value| drive(0, value),
///         /// The second channel's drive.
///         second as "second.drive": f32 ["mW", 0.0..=100.0] = now[1] => |value| drive(1, value),
///         /// What the two draw together.
///         total as "drive.total": f32 ["mW", derived] = now[0] + now[1],
///     }
/// }
///
/// twinleaf_device::report! {
///     /// Each port's link.
///     pub struct Links as "port" [0, 1] {
///         /// Whether a peer answers.
///         up: bool = |port| port == 1,
///         /// Its baud rate.
///         rate: u32 ["Bd"] = |port| 115_200 * (port as u32 + 1),
///     }
/// }
///
/// let mut names = Vec::new();
/// Drives::new().read(&mut |spec, _| names.push(spec.name));
/// Links::new().read(&mut |spec, _| names.push(spec.name));
/// assert_eq!(
///     names,
///     ["first.drive", "second.drive", "drive.total", "port0.up", "port0.rate", "port1.up", "port1.rate"]
/// );
/// assert!(Drives::new().write("second.drive", &250f32.to_le_bytes()).is_ok());
/// assert_eq!(DRIVES.lock().unwrap().0, [0.0, 100.0]);
/// ```
#[macro_export]
macro_rules! report {
    (@name [$prefix:literal] $field:ident []) => {
        concat!($prefix, ".", stringify!($field))
    };
    (@name [$prefix:literal] $field:ident [$rpc:literal]) => {
        concat!($prefix, ".", $rpc)
    };
    (@name [] $field:ident []) => {
        stringify!($field)
    };
    (@name [] $field:ident [$rpc:literal]) => {
        $rpc
    };
    (@spec $facts:tt $process:tt $name:expr, $ty:ty) => {
        $crate::rpc::RpcSpec::prop($name, <$ty as $crate::rpc::Scalar>::KIND, $crate::report!(@access $process))
            .announced()
            .described(&const {
                $crate::report!(@facts [$crate::rpc::Facts::new($crate::report!(@role $process))] [] [] $ty; $facts)
            })
    };
    (@facts $facts:tt $range:tt $step:tt $ty:ty; [derived $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts $facts $range $step $ty; [$($($rest)*)?])
    };
    (@facts [$($facts:tt)*] $range:tt $step:tt $ty:ty; [$unit:literal $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts [$($facts)*.unit($unit)] $range $step $ty; [$($($rest)*)?])
    };
    (@facts [$($facts:tt)*] $range:tt $step:tt $ty:ty; [owned by $owner:literal $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts [$($facts)*.relation($crate::rpc::Relation::OwnedBy($owner))] $range $step $ty; [$($($rest)*)?])
    };
    (@facts [$($facts:tt)*] $range:tt $step:tt $ty:ty; [choice($($name:literal),* $(,)?) $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts [$($facts)*.names($crate::rpc::Named::Choice(&[$($name),*]))] $range $step $ty; [$($($rest)*)?])
    };
    (@facts [$($facts:tt)*] $range:tt $step:tt $ty:ty; [bits($($name:literal),* $(,)?) $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts [$($facts)*.names($crate::rpc::Named::bits(<$ty as $crate::rpc::Scalar>::KIND, &[$($name),*]))] $range $step $ty; [$($($rest)*)?])
    };
    (@facts [$($facts:tt)*] $range:tt $step:tt $ty:ty; [confirm $how:tt $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts [$($facts)*.confirm($crate::report!(@confirm $how))] $range $step $ty; [$($($rest)*)?])
    };
    (@confirm true) => { $crate::rpc::Confirm::True };
    (@confirm false) => { $crate::rpc::Confirm::False };
    (@confirm always) => { $crate::rpc::Confirm::Always };
    (@facts $facts:tt $range:tt $old:tt $ty:ty; [step $step:expr $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts $facts $range [$step] $ty; [$($($rest)*)?])
    };
    (@facts $facts:tt $old:tt $step:tt $ty:ty; [$range:expr $(, $($rest:tt)*)?]) => {
        $crate::report!(@facts $facts [$range] $step $ty; [$($($rest)*)?])
    };
    (@facts [$($facts:tt)*] [] [] $ty:ty; []) => { $($facts)* };
    (@facts [$($facts:tt)*] [] [$step:expr] $ty:ty; []) => { compile_error!("a step needs a range") };
    (@facts [$($facts:tt)*] [$range:expr] $step:tt $ty:ty; []) => {
        $($facts)*.range(&const {
            let range = $range;
            let range = $crate::rpc::Range::float(*range.start() as $ty as f64, *range.end() as $ty as f64);
            $crate::report!(@step range $step $ty)
        })
    };
    (@step $range:ident [] $ty:ty) => { $range };
    (@step $range:ident [$step:expr] $ty:ty) => { $range.step($step as $ty as f64) };
    (@access []) => { $crate::rpc::Access::READ };
    (@access [$($process:tt)+]) => { $crate::rpc::Access::RW };
    (@role []) => { $crate::rpc::Role::Report };
    (@role [$($process:tt)+]) => { $crate::rpc::Role::Request };
    (@moves [$($fact:tt)*] [$($process:tt)+]) => { true };
    (@moves [] []) => { false };
    (@moves [derived $($rest:tt)*] []) => { true };
    (@moves [$other:tt $($rest:tt)*] []) => { $crate::report!(@moves [$($rest)*] []) };
    (@sample $which:ident $moved:ident $facts:tt $process:tt $name:expr, $cached:expr, $next:expr) => {
        if $which.picks($name, $crate::report!(@moves $facts $process)) {
            let now = $next;
            if !$crate::rpc::Scalar::same($cached, now) {
                $moved($name);
            }
            $cached = now;
        }
    };
    (@said $visit:ident $name:expr, [$($meta:tt)*]) => {{
        let sentence = $crate::declare::sentence!($($meta)*);
        if !sentence.is_empty() {
            $visit($crate::declare::Subject::Entry($name), sentence);
        }
    }};
    (@value $ty:ty, [$value:expr]) => { $crate::declare::Source::<$ty, _>::read(&$value) };
    (@put $asked:ident $value:ident $name:expr, $ty:ty, []) => {};
    (@put $asked:ident $value:ident $name:expr, $ty:ty, [$process:expr]) => {
        if $asked == $name {
            let value = <$ty as $crate::rpc::Scalar>::decode($value)?;
            return $crate::declare::Process::<$ty>::set(&$process, value);
        }
    };
    (@default $name:ident []) => {
        impl ::core::default::Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
    };
    (@default $name:ident [$($arg:ident)+]) => {};
    (@ports [$($port:literal),+]) => { [$($port),+].len() };
    (@each $prefix:literal [$($port:literal),+] $fields:tt $then:tt) => {
        $($crate::report!(@port $prefix $port $fields $then);)+
    };
    (@port $prefix:literal $port:literal [$($field:ident [$($meta:tt)*])*] [said $visit:ident]) => {
        $($crate::report!(@said $visit concat!($prefix, $port, ".", stringify!($field)), [$($meta)*]);)*
    };
    (@port $prefix:literal $port:literal [$($field:ident $ty:ty, $facts:tt)*] [$self:ident read $visit:ident]) => {
        $($visit(
            $crate::report!(@spec $facts [] concat!($prefix, $port, ".", stringify!($field)), $ty),
            &$self.$field[$port],
        );)*
    };
    (@port $prefix:literal $port:literal [$($field:ident $ty:ty, $facts:tt)*]
        [$self:ident sample $which:ident $moved:ident $next:ident]
    ) => {
        $($crate::report!(@sample $which $moved $facts [] concat!($prefix, $port, ".", stringify!($field)),
            $self.$field[$port], $next.get_or_insert_with(Self::new).$field[$port]);)*
    };
    (@report [$($meta:tt)*] $vis:vis $name:ident [$($arg:ident: $arg_ty:ty),*] $prefix:tt [$now:ident = $source:expr]
        [$($(#[$field_meta:meta])* $field:ident $ty:ty, $facts:tt $rpc:tt $value:tt $process:tt;)*]
    ) => {
        $($meta)*
        $vis struct $name {
            $($arg: $arg_ty,)*
            $($(#[$field_meta])* $field: $ty,)*
        }

        impl $name {
            /// What each field reads of its source now, from what the report is made with.
            pub fn new($($arg: $arg_ty),*) -> Self {
                let ($($field,)*) = {
                    $(#[allow(unused_variables)] let $arg = &$arg;)*
                    let snapshot = $source;
                    #[allow(unused_variables)]
                    let $now = &snapshot;
                    ($($crate::report!(@value $ty, $value),)*)
                };
                Self { $($arg,)* $($field,)* }
            }
        }

        $crate::report!(@default $name [$($arg)*]);

        impl $crate::declare::Readout for $name {
            fn read(&self, visit: &mut dyn FnMut($crate::rpc::RpcSpec, &dyn $crate::declare::Value)) {
                $(visit(
                    $crate::report!(@spec $facts $process $crate::report!(@name $prefix $field $rpc), $ty),
                    &self.$field,
                );)*
            }

            fn sample(&mut self, which: $crate::declare::Sample<'_>, moved: &mut dyn FnMut(&'static str)) {
                $(#[allow(unused_variables)] let $arg = &self.$arg;)*
                let mut snapshot = None;
                $($crate::report!(@sample which moved $facts $process $crate::report!(@name $prefix $field $rpc),
                    self.$field, {
                        #[allow(unused_variables)]
                        let $now = &*snapshot.get_or_insert_with(|| $source);
                        $crate::report!(@value $ty, $value)
                    });)*
            }

            #[allow(unused_variables)]
            fn write(&self, asked: &str, value: &[u8]) -> Result<(), $crate::device::Refusal> {
                $(let $arg = &self.$arg;)*
                $($crate::report!(@put asked value $crate::report!(@name $prefix $field $rpc), $ty, $process);)*
                Err($crate::rpc::RpcError::ReadOnly.into())
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize = [$(stringify!($field)),*].len();

            fn sentences(visit: &mut dyn FnMut($crate::declare::Subject, &'static str)) {
                $($crate::report!(@said visit $crate::report!(@name $prefix $field $rpc), [$(#[$field_meta])*]);)*
            }
        }
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident as $prefix:literal $ports:tt {
            $($(#[$field_meta:meta])* $field:ident: $ty:ty $([$($fact:tt)*])? = $source:expr),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq)]
        $vis struct $name {
            $($(#[$field_meta])* $field: [$ty; $crate::report!(@ports $ports)],)*
        }

        impl $name {
            /// What each field's source now holds at each port.
            pub fn new() -> Self {
                Self {
                    $($field: ::core::array::from_fn($source),)*
                }
            }
        }

        $crate::report!(@default $name []);

        impl $crate::declare::Readout for $name {
            fn read(&self, visit: &mut dyn FnMut($crate::rpc::RpcSpec, &dyn $crate::declare::Value)) {
                $crate::report!(@each $prefix $ports [$($field $ty, [$($($fact)*)?])*] [self read visit]);
            }

            fn sample(&mut self, which: $crate::declare::Sample<'_>, moved: &mut dyn FnMut(&'static str)) {
                let mut next = None::<Self>;
                $crate::report!(@each $prefix $ports [$($field $ty, [$($($fact)*)?])*] [self sample which moved next]);
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize =
                $crate::report!(@ports $ports) * [$(stringify!($field)),*].len();

            fn sentences(visit: &mut dyn FnMut($crate::declare::Subject, &'static str)) {
                $crate::report!(@each $prefix $ports [$($field [$(#[$field_meta])*])*] [said visit]);
            }
        }
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident $(($($arg:ident: $arg_ty:ty),+ $(,)?))? $(as $prefix:literal)? {
            let $now:ident = $source:expr;
            $($(#[$field_meta:meta])* $field:ident $(as $rpc:literal)?: $ty:ty $([$($fact:tt)*])?
                = $value:expr $(=> $process:expr)?),* $(,)?
        }
    ) => {
        $crate::report!(@report [$(#[$meta])*] $vis $name [$($($arg: $arg_ty),+)?] [$($prefix)?] [$now = $source]
            [$($(#[$field_meta])* $field $ty, [$($($fact)*)?] [$($rpc)?] [$value] [$($process)?];)*]);
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident $(($($arg:ident: $arg_ty:ty),+ $(,)?))? $(as $prefix:literal)? {
            $($(#[$field_meta:meta])* $field:ident $(as $rpc:literal)?: $ty:ty $([$($fact:tt)*])?
                = $value:expr $(=> $process:expr)?),* $(,)?
        }
    ) => {
        $crate::report!(@report [$(#[$meta])*] $vis $name [$($($arg: $arg_ty),+)?] [$($prefix)?] [unread = ()]
            [$($(#[$field_meta])* $field $ty, [$($($fact)*)?] [$($rpc)?] [$value] [$($process)?];)*]);
    };
}

/// Declares a subsystem's developer counters as probes; see [the module](crate::declare).
#[macro_export]
macro_rules! diagnostics {
    (@name $prefix:literal $field:ident) => {
        concat!($prefix, ".", stringify!($field))
    };
    (@name $prefix:literal $field:ident $rpc:literal) => {
        concat!($prefix, ".", $rpc)
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident as $prefix:literal {
            $($(#[$field_meta:meta])* $field:ident $(as $rpc:literal)?: $ty:ty = $source:expr),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis struct $name {
            $($(#[$field_meta])* $field: $crate::declare::Probe<$ty>,)*
        }

        impl $name {
            /// A probe over each field's source.
            pub const fn new() -> Self {
                Self {
                    $($field: $crate::declare::Probe::new(
                        $crate::diagnostics!(@name $prefix $field $($rpc)?),
                        {
                            fn source() -> $ty {
                                $crate::declare::Source::<$ty, _>::read(&$source)
                            }
                            source
                        },
                    ),)*
                }
            }
        }

        impl ::core::default::Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $crate::declare::Readout for $name {
            fn read(&self, visit: &mut dyn FnMut($crate::rpc::RpcSpec, &dyn $crate::declare::Value)) {
                $($crate::declare::Readout::read(&self.$field, visit);)*
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize = [$(stringify!($field)),*].len();

            fn sentences(visit: &mut dyn FnMut($crate::declare::Subject, &'static str)) {
                $($crate::report!(@said visit $crate::diagnostics!(@name $prefix $field $($rpc)?), [$(#[$field_meta])*]);)*
            }
        }
    };
}
