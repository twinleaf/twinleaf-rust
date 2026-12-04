//! What a board's entries are declared with: [`settings!`](crate::settings),
//! [`plan!`](crate::plan), [`report!`](crate::report) and [`diagnostics!`](crate::diagnostics)
//! build its groups, so a firmware board and a simulated one declare theirs the same way.
//!
//! A plan's outputs and shares go to a [`Publish`](crate::rpc::Publish), and its inputs are
//! taken from a [`Take`]; a platform implements both for the cells its tasks wait on.
//!
//! # Examples
//!
//! ```
//! use core::sync::atomic::{AtomicBool, AtomicU32};
//! use twinleaf_device::{declare::Counted, device::Group, rpc::Setting};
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
//! twinleaf_device::settings! {
//!     /// Board settings.
//!     pub struct Settings {
//!         /// The sensor's gain.
//!         gain: Setting<f32> = Setting::new("sensor.gain", 1.0),
//!         /// The regulator's state.
//!         regulator: RegulatorReport = RegulatorReport::new(),
//!         /// The regulator's counters.
//!         counters: RegulatorCounters = RegulatorCounters::new(),
//!     }
//! }
//!
//! let mut settings = Settings::new();
//! assert_eq!(settings.gain.get(), 1.0);
//! let mut names = Vec::new();
//! settings.entries(&mut |entry| names.push(entry.spec().name));
//! assert_eq!(
//!     names,
//!     ["sensor.gain", "regulator.on", "regulator.set.step", "regulator.cycles"]
//! );
//! assert_eq!(Settings::ENTRIES, 4);
//! ```

use crate::device::{Group, NoSettings, Probe, Refusal};
use crate::rpc::{Atomic, Edge, End, Initial, Publish, Scalar, Setting};

#[cfg(test)]
mod tests;

/// A [`Group`] that states how many entries it visits, so its board's table is sized at compile time.
pub trait Counted: Group {
    /// How many entries [`Group::entries`] visits.
    const ENTRIES: usize;
}

impl Counted for NoSettings {
    const ENTRIES: usize = 0;
}

impl<T: Scalar, I: Initial<T>> Counted for Setting<T, I> {
    const ENTRIES: usize = 1;
}

impl<T: Scalar> Counted for Probe<T> {
    const ENTRIES: usize = 1;
}

/// A group [`plan!`](crate::plan) declares, naming what a host asked of it as its plan reads it.
pub trait Planned: Group {
    /// The requests its `plan` takes.
    type Requests;
}

/// Where a plan's `input` takes what a task last signalled the request it moves, once.
pub trait Take<T>: Sync {
    /// What was signalled since the last take, if anything.
    fn try_take(&self) -> Option<T>;
}

/// A host's cell for a plan's outputs, shares and inputs: the last value until it is taken.
#[cfg(any(test, feature = "sim"))]
impl<T: Send> crate::rpc::Publish<T> for std::sync::Mutex<Option<T>> {
    fn publish(&self, value: T) {
        *self
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(value);
    }
}

#[cfg(any(test, feature = "sim"))]
impl<T: Send> Take<T> for std::sync::Mutex<Option<T>> {
    fn try_take(&self) -> Option<T> {
        self.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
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

/// The bits of every source a [`plan!`](crate::plan) item reads, its inputs' own bits or theirs.
pub const fn sources(inputs: &[u64]) -> u64 {
    let (mut bits, mut at) = (0, 0);
    while at < inputs.len() {
        bits |= inputs[at];
        at += 1;
    }
    bits
}

/// The first `N` edges from each source `from` names by its bit to each end of `to` whose bits
/// hold it, and how many there are.
pub const fn edges<const N: usize>(from: &[Option<End>], to: &[(u64, End)]) -> ([Edge; N], usize) {
    let unset = Edge {
        from: End::Output(""),
        to: End::Output(""),
    };
    let (mut edges, mut made, mut at) = ([unset; N], 0, 0);
    while at < to.len() * 64 {
        let ((bits, end), bit) = (to[at / 64], at % 64);
        if (bits >> bit) & 1 == 1 && bit < from.len() {
            if let Some(start) = from[bit] {
                if made < N {
                    edges[made] = Edge {
                        from: start,
                        to: end,
                    };
                }
                made += 1;
            }
        }
        at += 1;
    }
    (edges, made)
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

/// A group's `share` as the plans that read it by path find it: its name and its latest value.
pub struct Share<T> {
    /// Its name as an output of its group.
    pub name: &'static str,
    /// What it last shared, its group's defaults' share before then.
    pub read: fn() -> T,
    /// Keeps what it shares now.
    pub keep: fn(T),
}

impl<T> Share<T> {
    /// What it last shared, its group's defaults' share before then.
    pub fn get(&self) -> T {
        (self.read)()
    }
}

impl<T> Publish<T> for Share<T> {
    fn publish(&self, value: T) {
        (self.keep)(value)
    }
}

/// What a share's cell holds: nothing yet, its group's defaults being planned, or what it shared.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Slot<T> {
    /// Nothing yet.
    Empty,
    /// Its group's defaults being planned.
    Planning,
    /// What it shared.
    Shared(T),
}

/// What a [`plan!`](crate::plan) expression finds in place of a node its inputs do not name.
#[doc(hidden)]
pub struct NotAnInput;

/// Declares a struct of board settings; see [the module](crate::declare).
///
/// `pub struct Settings(range: Range) { … }` takes `range` in `new`, for initial
/// values a board reads at boot, such as its straps.
///
/// ```
/// use twinleaf_device::rpc::Setting;
///
/// twinleaf_device::settings! {
///     /// A gain the board's straps choose.
///     pub struct Strapped(gain: f32) {
///         /// The sensor's gain.
///         gain: Setting<f32> = Setting::new("sensor.gain", gain),
///     }
/// }
///
/// assert_eq!(Strapped::new(2.0).gain.get(), 2.0);
/// ```
///
/// A struct of settings alone may follow them with sections, each optional and in this order:
/// `keeps` holds what is no setting; an input moves a request to what a task last signalled into
/// its source, at each refresh, announced and published; a view announces what its expression
/// computes from the settings, by name, at each refresh, writable when `put` names the one request
/// a write moves; a rule refuses a write whose expression is an error, saying why; an output is
/// signalled the expression at each publish.
///
/// ```
/// use std::sync::Mutex;
/// use twinleaf_device::{declare::{Counted, Take}, device::Group, rpc::{Publish, Setting, finite}};
/// use twinleaf_proto::rpc::RpcError;
///
/// # struct Last(Mutex<Option<f32>>);
/// # impl Publish<f32> for Last {
/// #     fn publish(&self, value: f32) { *self.0.lock().unwrap() = Some(value); }
/// # }
/// # impl Take<f32> for Last {
/// #     fn try_take(&self) -> Option<f32> { self.0.lock().unwrap().take() }
/// # }
/// static POWER: Last = Last(Mutex::new(None));
/// static KNOB: Last = Last(Mutex::new(None));
///
/// twinleaf_device::settings! {
///     /// A load driven at a current.
///     pub struct Load(resistance: f32) {
///         /// The current, in mA.
///         current: Setting<f32> = Setting::new("load.current", 10.0).checked(finite),
///         /// The resistance, in ohms.
///         resistance: Setting<f32> = Setting::new("load.resistance", resistance).checked(finite),
///     }
///     keeps {
///         /// Where the power goes.
///         target: &'static Last = &POWER,
///     }
///     inputs {
///         &KNOB => current;
///     }
///     views {
///         /// The power, in mW; a write moves the current.
///         power: f32 = "load.power" => current * current * resistance / 1000.0,
///             put current = (power * 1000.0 / resistance).sqrt();
///         /// The voltage, in V.
///         voltage: f32 = "load.voltage" => current * resistance / 1000.0;
///     }
///     rules {
///         sink: "the load sinks no current" => match current < 0.0 {
///             true => Err(RpcError::Range),
///             false => Ok(()),
///         };
///     }
///     outputs {
///         target => current * current * resistance / 1000.0;
///     }
/// }
///
/// let mut load = Load::new(20.0);
/// let mut names = Vec::new();
/// load.entries(&mut |entry| names.push(entry.spec().name));
/// assert_eq!(names, ["load.current", "load.resistance", "load.power", "load.voltage"]);
/// assert_eq!(Load::ENTRIES, 4);
/// assert_eq!(load.power.get(), 2.0);
/// assert_eq!(load.check(), Ok(()));
/// load.publish();
/// assert_eq!(POWER.try_take(), Some(2.0));
/// ```
#[macro_export]
macro_rules! settings {
    (@bind $self:ident [$($field:ident)*] [$($kept:ident)*]) => {
        $(#[allow(unused_variables)] let $field = $self.$field.get();)*
        $(#[allow(unused_variables)] let $kept = &$self.$kept;)*
    };
    (@view $self:ident $visit:ident $view:ident: $view_ty:ty) => {
        $visit($crate::device::Entry::Setting(&mut $self.$view))
    };
    (@view $self:ident $visit:ident $view:ident: $view_ty:ty, $request:ident = $put:expr) => {
        $visit($crate::device::Entry::View(&mut $crate::device::Writable::new(
            &$self.$view,
            &mut $self.$request,
            $crate::rpc::Unlimited,
            move |$view: $view_ty| $put,
        )))
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ($($arg:ident: $arg_ty:ty),* $(,)?) {
            $($(#[$field_meta:meta])* $field:ident: $ty:ty = $init:expr),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis struct $name {
            $($(#[$field_meta])* $field: $ty,)*
        }

        impl $name {
            /// Creates board settings with their declared initial values.
            pub fn new($($arg: $arg_ty),*) -> Self {
                Self { $($field: $init,)* }
            }
        }

        impl $crate::device::Group for $name {
            fn entries(&mut self, visit: &mut dyn FnMut($crate::device::Entry<'_>)) {
                $($crate::device::Group::entries(&mut self.$field, visit);)*
            }

            fn groups(&self, visit: &mut dyn FnMut(&'static $crate::rpc::GroupFacts)) {
                $($crate::device::Group::groups(&self.$field, visit);)*
            }

            fn publish(&self) {
                $($crate::device::Group::publish(&self.$field);)*
            }

            fn refresh(&mut self, to: &mut $crate::device::Announcer<'_>) {
                $($crate::device::Group::refresh(&mut self.$field, to);)*
            }

            fn check(&self) -> ::core::result::Result<(), $crate::device::Refusal> {
                $($crate::device::Group::check(&self.$field)?;)*
                Ok(())
            }

            fn hold(&self) -> ::core::result::Result<(), $crate::device::Refusal> {
                $($crate::device::Group::hold(&self.$field)?;)*
                Ok(())
            }

            fn leaves(&mut self, visit: &mut dyn FnMut(&mut dyn $crate::device::Group)) {
                $($crate::device::Group::leaves(&mut self.$field, visit);)*
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize = 0 $(+ <$ty as $crate::declare::Counted>::ENTRIES)*;
        }
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ($($arg:ident: $arg_ty:ty),* $(,)?) {
            $($(#[$field_meta:meta])* $field:ident: $ty:ty = $init:expr),* $(,)?
        }
        $(keeps {
            $($(#[$kept_meta:meta])* $kept:ident: $kept_ty:ty = $kept_init:expr),* $(,)?
        })?
        $(inputs {
            $($source:expr => $input:ident);* $(;)?
        })?
        $(views {
            $($(#[$view_meta:meta])* $view:ident: $view_ty:ty = $view_name:expr => $value:expr
                $(, put $request:ident = $put:expr)?);* $(;)?
        })?
        $(rules {
            $($rule:ident: $why:literal => $test:expr);* $(;)?
        })?
        $(outputs {
            $($target:expr => $sent:expr);* $(;)?
        })?
    ) => {
        $(#[$meta])*
        $vis struct $name {
            $($(#[$field_meta])* $field: $ty,)*
            $($($(#[$kept_meta])* $kept: $kept_ty,)*)?
            $($($(#[$view_meta])* $view: $crate::rpc::Setting<$view_ty, $crate::rpc::Computed>,)*)?
        }

        impl $name {
            /// Creates board settings with their declared initial values, and the views they give.
            pub fn new($($arg: $arg_ty),*) -> Self {
                let ($($field,)* $($($kept,)*)?) = ($($init,)* $($($kept_init,)*)?);
                #[allow(clippy::unused_unit)]
                let ($($($view,)*)?) = {
                    $(#[allow(unused_variables)] let $field = $field.get();)*
                    $($(#[allow(unused_variables)] let $kept = &$kept;)*)?
                    ($($($value,)*)?)
                };
                Self {
                    $($field,)*
                    $($($kept,)*)?
                    $($($view: $crate::rpc::Setting::new($view_name, $view)
                        .read_only()
                        .described(&const { $crate::rpc::Facts::new($crate::rpc::Role::View) }),)*)?
                }
            }
        }

        impl $crate::device::Group for $name {
            fn entries(&mut self, visit: &mut dyn FnMut($crate::device::Entry<'_>)) {
                $crate::settings!(@bind self [$($field)*] [$($($kept)*)?]);
                $(visit($crate::device::Entry::Setting(&mut self.$field));)*
                $($($crate::settings!(@view self visit $view: $view_ty $(, $request = $put)?);)*)?
            }

            fn publish(&self) {
                #[allow(unused_imports)]
                use $crate::rpc::Publish as _;
                $($crate::device::Group::publish(&self.$field);)*
                $crate::settings!(@bind self [$($field)*] [$($($kept)*)?]);
                $($($target.publish($sent);)*)?
            }

            fn refresh(&mut self, to: &mut $crate::device::Announcer<'_>) {
                #[allow(unused_imports)]
                use $crate::declare::Take as _;
                $($(let _ = $source.try_take().map(|value| {
                    to.input(self, |group| &mut group.$input, $crate::rpc::Unlimited, value)
                });)*)?
                $crate::settings!(@bind self [$($field)*] [$($($kept)*)?]);
                $($(let _ = to.set(&mut self.$view, $value);)*)?
            }

            fn check(&self) -> ::core::result::Result<(), $crate::device::Refusal> {
                $crate::settings!(@bind self [$($field)*] [$($($kept)*)?]);
                #[allow(unused_variables)]
                let privileged = false
                    $(|| $crate::device::Cell::spec(&self.$field).access.is_privileged())*;
                $($(($test).map_err(|error| $crate::device::Refusal {
                    error,
                    why: $why.into(),
                    privileged,
                })?;)*)?
                Ok(())
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize =
                [$(stringify!($field),)* $($(stringify!($view),)*)?].len();
        }
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident {
            $($(#[$field_meta:meta])* $field:ident: $ty:ty = $init:expr),* $(,)?
        }
        $($sections:tt)*
    ) => {
        $crate::settings! {
            $(#[$meta])*
            $vis struct $name() {
                $($(#[$field_meta])* $field: $ty = $init),*
            }
            $($sections)*
        }

        impl ::core::default::Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
    };
}

/// Declares a group whose views and outputs are one plan of its requests; see [the module](crate::declare).
///
/// `pub struct Name as "prefix" policy { … }` holds `const name: ty = expr;`, a `request name as
/// "rpc": ty = default, lo..=hi, flags;` (range, flags and `as` optional, each flag a
/// [`Setting`](crate::rpc::Setting) builder such as `persistent`), a node `name (inputs) = expr;`
/// after the nodes it reads, a `view name as "rpc": ty (inputs) = expr, put request (inputs) =
/// |value| expr;` (`put` optional), and an `output name: Type (inputs) => &TARGET;` signalled
/// `Type { inputs }` at each publish; a `share` in its place is also signalled each time the plan
/// runs, and one with no target is kept, in the cell the platform names first (`cell Latest;`, a
/// type with a `const fn new`, a `get` and [`Publish`](crate::rpc::Publish)), for the groups that
/// read it as `const name = Group::share;`, which describe the edge; `view const name =
/// Group::share;` is read after the group's own outputs are shared, by its views only, so a group
/// may show what another planned on its share. An `input &SOURCE =>
/// request;` moves the request to what a task last signalled into `SOURCE` at each refresh,
/// announced, and publishes the plan it makes. An `action name as "rpc" resets request;` puts
/// the request back at its default as a host's write of it would. An expression reads only the inputs it lists,
/// constants after a `;`, and may fail with `?` on a reason. `Name::plan` gives the views and outputs, and the policy, `refuse` or
/// `hold`, what a write does when it fails: hold keeps the write and the last plan, reported as
/// `prefix.conflict`. A locked session reads the reason of an item that reads a privileged request
/// as [`PRIVILEGED`](crate::device::PRIVILEGED).
///
/// A request's or view's type may be followed by its facts, `[…]`, comma separated: a unit such as
/// `"mW"`, `caps request` or `floors request` for a request that bounds another, clamping each
/// write of it by a host or a task and moving it along when the bound moves past it, `owned by
/// "entry"` for one a task moves while that entry is true, `confirm true`, `confirm false` or
/// `confirm always`, and `choice("first", …)` for the names of its values. The group describes
/// itself: each entry's facts, and the edges its declared inputs make.
///
/// `pub struct Name(cell: Type, …) as …` takes each `cell` in `new` and keeps it, a source or
/// target its inputs, outputs and shares name, for a platform that runs several devices.
///
/// ```
/// use std::sync::Mutex;
/// use twinleaf_device::{device::Group, rpc::Publish};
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
///         room (total, part) = total.checked_sub(part).ok_or("the part exceeds the total")?;
///         /// What is left, in half units; a write moves the part.
///         view left as "room": u32 (room; unit) = room * unit,
///             put part (total; unit) = |left| total - left / unit;
///         /// The room the task runs.
///         output running: Room (room) => &ROOM;
///     }
/// }
///
/// let mut budget = Budget::new();
/// let mut names = Vec::new();
/// budget.entries(&mut |entry| names.push(entry.spec().name));
/// assert_eq!(names, ["budget.total", "budget.part", "budget.room", "budget.conflict"]);
/// let mut requests = budget.requests();
/// assert_eq!(Budget::plan(&requests).map(|plan| plan.left), Ok(12));
/// requests.part = 12;
/// assert_eq!(Budget::plan(&requests).unwrap_err().why, "the part exceeds the total".into());
/// budget.publish();
/// assert_eq!(ROOM.0.lock().unwrap().take(), Some(Room { room: 6 }));
/// ```
///
/// An expression that reads what its inputs leave out does not compile:
///
/// ```compile_fail
/// twinleaf_device::plan! {
///     /// A part inside a total.
///     pub struct Budget as "budget" refuse {
///         /// The total, in units.
///         request total: u32 = 10;
///         /// The part, in units.
///         request part: u32 = 4;
///         /// What is left, in units.
///         view left as "room": u32 (total) = total - part;
///     }
/// }
/// ```
///
/// Nor does a node or an output that reads a view, which nothing but a later view or a `put` reads:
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
///         view left as "room": u32 (total) = total;
///         /// The room the task runs.
///         output running: Room (left) => &Last;
///     }
/// }
/// ```
#[macro_export]
macro_rules! plan {
    (@policy refuse $head:tt $($body:tt)*) => {
        $crate::plan!(@munch [] [$head check []] [] [[] []] [] [] [] [] [] $($body)*);
    };
    (@policy hold $head:tt $($body:tt)*) => {
        $crate::plan!(@munch [] [$head hold [conflict]] [] [[] []] [] [] [] [] [] $($body)*);
    };
    (@bind $self:ident [$($arg:ident)*]) => {
        $(#[allow(unused_variables)] let $arg = &$self.$arg;)*
    };
    (@default $name:ident []) => {
        impl ::core::default::Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
    };
    (@default $name:ident [$($arg:ident)+]) => {};
    (@privileged privileged) => { true };
    (@privileged $flag:ident) => { false };
    (@share output $target:expr, $value:expr) => {
        let _ = $value;
    };
    (@share share $target:expr, $value:expr) => {
        $target.publish($value)
    };
    (@facts [$($facts:tt)*]) => { $($facts)* };
    (@facts [$($facts:tt)*] $unit:literal $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.unit($unit)] $($($rest)*)?)
    };
    (@facts [$($facts:tt)*] caps $limited:ident $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.relation($crate::rpc::Relation::UpperLimitOf(Names::$limited))]
            $($($rest)*)?)
    };
    (@facts [$($facts:tt)*] floors $limited:ident $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.relation($crate::rpc::Relation::LowerLimitOf(Names::$limited))]
            $($($rest)*)?)
    };
    (@facts [$($facts:tt)*] owned by $owner:literal $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.relation($crate::rpc::Relation::OwnedBy($owner))] $($($rest)*)?)
    };
    (@facts [$($facts:tt)*] confirm true $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.confirm($crate::rpc::Confirm::True)] $($($rest)*)?)
    };
    (@facts [$($facts:tt)*] confirm false $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.confirm($crate::rpc::Confirm::False)] $($($rest)*)?)
    };
    (@facts [$($facts:tt)*] confirm always $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.confirm($crate::rpc::Confirm::Always)] $($($rest)*)?)
    };
    (@facts [$($facts:tt)*] choice($($name:literal),* $(,)?) $(, $($rest:tt)*)?) => {
        $crate::plan!(@facts [$($facts)*.names($crate::rpc::Named::Choice(&[$($name),*]))]
            $($($rest)*)?)
    };
    (@limits $values:ident $request:ident []) => {};
    (@limits $values:ident $request:ident [caps $limited:ident $($rest:tt)*]) => {
        let $limited = $crate::rpc::Bounds::from($limited).cap($values.$request);
        $crate::plan!(@limits $values $request [$($rest)*]);
    };
    (@limits $values:ident $request:ident [floors $limited:ident $($rest:tt)*]) => {
        let $limited = $crate::rpc::Bounds::from($limited).floor($values.$request);
        $crate::plan!(@limits $values $request [$($rest)*]);
    };
    (@limits $values:ident $request:ident [$skipped:tt $($rest:tt)*]) => {
        $crate::plan!(@limits $values $request [$($rest)*]);
    };
    (@written [$($facts:tt)*]) => { $($facts)* };
    (@written [$($facts:tt)*] $request:ident $($put:tt)*) => {
        $($facts)*.relation($crate::rpc::Relation::ViewOf(Names::$request))
    };
    (@kept $cell:tt $vis:vis $name:ident $prefix:literal $field:ident $ty:tt) => {};
    (@kept [] $vis:vis $name:ident $prefix:literal $field:ident $ty:tt kept) => {
        ::core::compile_error!(::core::concat!(
            "`", $prefix, ".", ::core::stringify!($field), "` is read by path, which needs the ",
            "platform's cell: `cell Latest;` before the group"
        ));
    };
    (@kept [$($cell:tt)+] $vis:vis $name:ident $prefix:literal $field:ident [$($ty:tt)*] kept) => {
        impl $name {
            #[doc = ::core::concat!("What `", $prefix, ".", ::core::stringify!($field),
                "` shares, for the plans that read it by path.")]
            #[allow(non_upper_case_globals)]
            $vis const $field: $crate::declare::Share<$($ty)*> = {
                static CELL: $($cell)+<$crate::declare::Slot<$($ty)*>> =
                    <$($cell)+<$crate::declare::Slot<$($ty)*>>>::new($crate::declare::Slot::Empty);
                $crate::declare::Share {
                    name: ::core::concat!($prefix, ".", ::core::stringify!($field)),
                    read: || match CELL.get() {
                        $crate::declare::Slot::Shared(value) => value,
                        $crate::declare::Slot::Planning => ::core::panic!(::core::concat!(
                            "a cycle of shares runs through ", $prefix, ".", ::core::stringify!($field)
                        )),
                        $crate::declare::Slot::Empty => {
                            CELL.publish($crate::declare::Slot::Planning);
                            let shared = Self::staged(&Self::defaults())
                                .unwrap_or_else(|_| ::core::panic!("a group's defaults plan"))
                                .0
                                .$field;
                            CELL.publish($crate::declare::Slot::Shared(shared));
                            shared
                        }
                    },
                    keep: |value| CELL.publish($crate::declare::Slot::Shared(value)),
                }
            };
        }
    };
    (@scope [$($all:ident)*] [] $value:expr) => {{
        $(#[allow(unused_variables)] let $all = $crate::declare::NotAnInput;)*
        $value
    }};
    (@scope [$($all:ident)*] [$($input:ident)+] $value:expr) => {{
        let inputs = ($($input,)+);
        $(#[allow(unused_variables)] let $all = $crate::declare::NotAnInput;)*
        let ($($input,)+) = inputs;
        $value
    }};
    (@view $self:ident $visit:ident $limits:ident $names:tt $view:ident: $ty:ident) => {
        $visit($crate::device::Entry::Setting(&mut $self.$view))
    };
    (@view $self:ident $visit:ident $limits:ident $names:tt $view:ident: $ty:ident
        $request:ident [$($input:ident)*] $written:ident [$put:expr]
    ) => {
        $visit($crate::device::Entry::View(&mut $crate::device::Writable::new(
            &$self.$view,
            &mut $self.$request,
            $limits.$request,
            $crate::plan!(@scope $names [$($input)*] move |$written: $ty| $put),
        )))
    };
    (@munch $actions:tt $head:tt [$($names:ident)*] [$consts:tt [$($shown:tt)*]] $requests:tt $nodes:tt $views:tt $outputs:tt
        $inputs:tt $(#[$doc:meta])* view const $name:ident = $share:path; $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head [$($names)* $name] [$consts [$($shown)* [$name $share]]]
            $requests $nodes $views $outputs $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt [$($names:ident)*] [[$($const:tt)*] $shown:tt] $requests:tt $nodes:tt $views:tt $outputs:tt
        $inputs:tt $(#[$doc:meta])* const $name:ident = $share:path; $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head [$($names)* $name]
            [[$($const)* [$name [_] [$share.get()] [Some($crate::rpc::End::Output($share.name))]]] $shown]
            $requests $nodes $views $outputs $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt [$($names:ident)*] [[$($const:tt)*] $shown:tt] $requests:tt $nodes:tt $views:tt $outputs:tt
        $inputs:tt $(#[$doc:meta])* const $name:ident: $ty:ty = $value:expr; $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head [$($names)* $name] [[$($const)* [$name [$ty] [$value] [None]]] $shown]
            $requests $nodes $views $outputs $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt [$($names:ident)*] $consts:tt [$($request:tt)*] $nodes:tt $views:tt $outputs:tt $inputs:tt
        $(#[$doc:meta])* request $field:ident $(as $rpc:literal)?: $ty:ty $([$($fact:tt)*])?
            = $default:expr, $lo:literal ..= $hi:literal $(, $flag:ident)*; $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head [$($names)* $field] $consts
            [$($request)* [[$(#[$doc])*] $field [$($rpc)?] [$ty] [$default] [$lo $hi] [$($flag)*]
                [$($($fact)*)?]]]
            $nodes $views $outputs $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt [$($names:ident)*] $consts:tt [$($request:tt)*] $nodes:tt $views:tt $outputs:tt $inputs:tt
        $(#[$doc:meta])* request $field:ident $(as $rpc:literal)?: $ty:ty $([$($fact:tt)*])?
            = $default:expr $(, $flag:ident)*; $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head [$($names)* $field] $consts
            [$($request)* [[$(#[$doc])*] $field [$($rpc)?] [$ty] [$default] [] [$($flag)*]
                [$($($fact)*)?]]]
            $nodes $views $outputs $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt [$($names:ident)*] $consts:tt $requests:tt $nodes:tt [$($view:tt)*] $outputs:tt $inputs:tt
        $(#[$doc:meta])* view $field:ident $(as $rpc:literal)?: $ty:ident $([$($fact:tt)*])?
            ($($input:ident),* $(; $($constant:ident),*)?) = $value:expr
            $(, put $request:ident ($($put_input:ident),* $(; $($put_constant:ident),*)?)
                = |$written:ident| $put:expr)?;
        $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head [$($names)* $field] $consts $requests $nodes
            [$($view)* [[$(#[$doc])*] $field [$($rpc)?] $ty [$($input)* $($($constant)*)?] [$value]
                [$($request [$($put_input)* $($($put_constant)*)?] $written [$put])?] [$($($fact)*)?]]]
            $outputs $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt $names:tt $consts:tt $requests:tt $nodes:tt $views:tt [$($output:tt)*] $inputs:tt
        $(#[$doc:meta])* share $field:ident: $($path:ident)::+
            ($($input:ident),* $(; $($constant:ident),*)?); $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head $names $consts $requests $nodes $views
            [$($output)*
                [[$(#[$doc])*] $field [$($path)::+] [$($input)* $($($constant)*)?] [Self::$field] share
                    [kept]]]
            $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt $names:tt $consts:tt $requests:tt $nodes:tt $views:tt [$($output:tt)*] $inputs:tt
        $(#[$doc:meta])* $kind:ident $field:ident: $($path:ident)::+
            ($($input:ident),* $(; $($constant:ident),*)?) => $target:expr; $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head $names $consts $requests $nodes $views
            [$($output)*
                [[$(#[$doc])*] $field [$($path)::+] [$($input)* $($($constant)*)?] [$target] $kind []]]
            $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt $names:tt $consts:tt $requests:tt $nodes:tt $views:tt $outputs:tt [$($input:tt)*]
        input $source:expr => $request:ident; $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head $names $consts $requests $nodes $views $outputs
            [$($input)* [$source => $request]] $($rest)*);
    };
    (@munch [$($action:tt)*] $head:tt $names:tt $consts:tt $requests:tt $nodes:tt $views:tt $outputs:tt
        $inputs:tt $(#[$doc:meta])* action $field:ident $(as $rpc:literal)? resets $request:ident;
        $($rest:tt)*
    ) => {
        $crate::plan!(@munch [$($action)* [[$(#[$doc])*] $field [$($rpc)?] $request]] $head $names
            $consts $requests $nodes $views $outputs $inputs $($rest)*);
    };
    (@munch $actions:tt $head:tt [$($names:ident)*] $consts:tt $requests:tt [$($node:tt)*] $views:tt $outputs:tt $inputs:tt
        $(#[$doc:meta])* $field:ident ($($input:ident),* $(; $($constant:ident),*)?) = $value:expr;
        $($rest:tt)*
    ) => {
        $crate::plan!(@munch $actions $head [$($names)* $field] $consts $requests
            [$($node)* [$field [$($input)* $($($constant)*)?] [$value]]] $views $outputs $inputs
            $($rest)*);
    };
    (@munch [$([[$($action_doc:tt)*] $action:ident [$($action_rpc:literal)?] $reset:ident])*]
        [[[$($meta:tt)*] $vis:vis $name:ident $prefix:literal $cell:tt [$([$arg:ident $arg_ty:ty])*] $bound:tt]
            $fails:ident [$($conflict:ident)?]]
        $names:tt
        [[$([$const:ident [$const_ty:ty] [$const_value:expr] [$const_from:expr]])*]
            [$([$shown:ident $shown_share:path])*]]
        [$([[$($request_doc:tt)*] $request:ident [$($request_rpc:literal)?] [$request_ty:ty]
            [$default:expr] [$($lo:literal $hi:literal)?] [$($flag:ident)*] [$($request_fact:tt)*]])*]
        [$([$node:ident [$($node_input:ident)*] [$node_value:expr]])*]
        [$([[$($view_doc:tt)*] $view:ident [$($view_rpc:literal)?] $view_ty:ident
            [$($view_input:ident)*] [$view_value:expr] [$($put:tt)*] [$($view_fact:tt)*]])*]
        [$([[$($output_doc:tt)*] $output:ident [$($output_ty:tt)*] [$($output_input:ident)*]
            [$target:expr] $kind:ident [$($kept:ident)?]])*]
        [$([$source:expr => $moved:ident])*]
    ) => {
        $($meta)*
        $vis struct $name {
            $($arg: $arg_ty,)*
            $($($request_doc)* $request: $crate::rpc::Setting<$request_ty>,)*
            $($($view_doc)* $view: $crate::rpc::Setting<$view_ty, $crate::rpc::Computed>,)*
            $($($output_doc)* $output: $($output_ty)*,)*
            $($conflict: $crate::rpc::Setting<$crate::device::Reason, $crate::rpc::Computed>,)?
        }

        /// The group's requests and their plan, named only through it.
        const _: () = {
            #[allow(unused_imports)]
            use $crate::{declare::Take as _, rpc::Limit as _, rpc::Publish as _};

            /// The group's entries' names, by field.
            struct Names;

            #[allow(non_upper_case_globals)]
            impl Names {
                $(const $request: &'static str =
                    $crate::diagnostics!(@name $prefix $request $($request_rpc)?);)*
                $(const $view: &'static str = $crate::diagnostics!(@name $prefix $view $($view_rpc)?);)*
                $($($action_doc)* const $action: &'static str =
                    $crate::diagnostics!(@name $prefix $action $($action_rpc)?);)*
            }

            /// Whether each node and then each view reads a privileged request, in their order.
            #[allow(dead_code, unused_variables, unused_assignments, unused_mut)]
            const PRIVILEGED: &[bool] = &{
                $(let $request = false $(|| $crate::plan!(@privileged $flag))*;)*
                $(let $const = false;)*
                $(let $shown = false;)*
                let mut reads = [false; <[&str]>::len(&[$(stringify!($node),)* $(stringify!($view),)*])];
                let mut at = 0;
                $(let $node = false $(|| $node_input)*;
                reads[at] = $node;
                at += 1;)*
                $(let $view = false $(|| $view_input)*;
                reads[at] = $view;
                at += 1;)*
                reads
            };

            /// The group, the edges from each entry or share its views and outputs read, and the outputs.
            static GROUP: $crate::rpc::GroupFacts = {
                const FROM: &[Option<$crate::rpc::End>] = &[
                    $(Some($crate::rpc::End::Entry(Names::$request)),)*
                    $(Some($crate::rpc::End::Entry(Names::$view)),)*
                    $($const_from,)*
                    $(Some($crate::rpc::End::Output($shown_share.name)),)*
                ];
                #[allow(unused_variables, unused_assignments, unused_mut)]
                const TO: &[(u64, $crate::rpc::End)] = &{
                    #[allow(non_camel_case_types)]
                    enum Source { $($request,)* $($view,)* $($const,)* $($shown,)* }
                    $(let $request: u64 = 1 << Source::$request as u32;)*
                    $(let $const: u64 = 1 << Source::$const as u32;)*
                    $(let $shown: u64 = 1 << Source::$shown as u32;)*
                    $(let $node = $crate::declare::sources(&[$($node_input),*]);)*
                    let mut to = [(0, $crate::rpc::End::Output(""));
                        <[&str]>::len(&[$(stringify!($view),)* $(stringify!($output),)*])];
                    let mut at = 0;
                    $(to[at] = (
                        $crate::declare::sources(&[$($view_input),*]),
                        $crate::rpc::End::Entry(Names::$view),
                    );
                    at += 1;
                    let $view: u64 = 1 << Source::$view as u32;)*
                    $(to[at] = (
                        $crate::declare::sources(&[$($output_input),*]),
                        $crate::rpc::End::Output(concat!($prefix, ".", stringify!($output))),
                    );
                    at += 1;)*
                    to
                };
                const EDGES: [$crate::rpc::Edge; $crate::declare::edges::<0>(FROM, TO).1] =
                    $crate::declare::edges(FROM, TO).0;
                $crate::rpc::GroupFacts::new($prefix)
                    .edges(&EDGES, &[$(concat!($prefix, ".", stringify!($output))),*])
            };

            /// What a host asked of the group, as its plan reads it.
            #[derive(Clone, Copy, Debug, PartialEq)]
            pub struct Requests {
                $($($request_doc)* pub $request: $request_ty,)*
            }

            /// What each request's caps and floors hold a write of it within, by field.
            #[allow(non_camel_case_types)]
            struct Clamps<$($request,)*> {
                $($request: $request,)*
            }

            /// What the requests run: the group's views, then what its tasks are signalled.
            #[derive(Clone, Copy, Debug, PartialEq)]
            pub struct Plan {
                $($($view_doc)* pub $view: $view_ty,)*
                $($($output_doc)* pub $output: $($output_ty)*,)*
            }

            /// What the requests signal and share, planned ahead of the views.
            #[derive(Clone, Copy)]
            struct Outputs {
                $($output: $($output_ty)*,)*
            }

            impl $name {
                /// The requests a host has yet to write.
                fn defaults() -> Requests {
                    Requests { $($request: $default,)* }
                }

                /// Creates the group at its defaults, and the views their plan gives.
                ///
                /// # Panics
                ///
                /// If its defaults plan nothing.
                pub fn new($($arg: $arg_ty),*) -> Self {
                    let defaults = Self::defaults();
                    let (Outputs { $($output,)* }, views) =
                        Self::staged(&defaults).expect("a group's defaults plan");
                    $($crate::plan!(@share $kind $target, $output);)*
                    #[allow(clippy::unused_unit)]
                    let ($($view,)*) = views().expect("a group's defaults plan");
                    let ($($request,)*) = ($($crate::rpc::Setting::new(Names::$request, defaults.$request)
                        .described(&const {
                            $crate::plan!(@facts [
                                $crate::rpc::Facts::new($crate::rpc::Role::Request)
                                    .group(&GROUP)
                                    $(.range(&const {
                                        $crate::rpc::Range::float(
                                            $lo as $request_ty as f64,
                                            $hi as $request_ty as f64,
                                        )
                                    }))?
                            ] $($request_fact)*)
                        })
                        $(.$flag())*,)*);
                    Self {
                        $($arg,)*
                        $($request,)*
                        $($view: $crate::rpc::Setting::new(Names::$view, $view)
                            .read_only()
                            .described(&const {
                                $crate::plan!(@facts [$crate::plan!(@written [
                                    $crate::rpc::Facts::new($crate::rpc::Role::View).group(&GROUP)
                                ] $($put)*)] $($view_fact)*)
                            }),)*
                        $($conflict: $crate::rpc::Setting::new(
                            concat!($prefix, ".conflict"),
                            $crate::device::Reason::NONE,
                        )
                            .read_only()
                            .described(&const {
                                $crate::rpc::Facts::new($crate::rpc::Role::Reason).group(&GROUP)
                            }),)?
                        $($output,)*
                    }
                }

                /// What a host asked, as the plan reads it.
                pub fn requests(&self) -> Requests {
                    Requests { $($request: self.$request.get(),)* }
                }

                /// What each request's caps and floors among `requests` hold it within.
                #[allow(unused_variables)]
                fn limits(requests: Requests) -> Clamps<$(impl $crate::rpc::Limit<$request_ty>,)*> {
                    $(let $request = $crate::rpc::Unlimited;)*
                    $($crate::plan!(@limits requests $request [$($request_fact)*]);)*
                    Clamps { $($request,)* }
                }

                /// `requests` held within their caps and floors, carried down every chain of them.
                #[allow(unused_variables)]
                fn held(requests: Requests) -> Requests {
                    ::core::iter::successors(Some(requests), |&held| {
                        let limits = Self::limits(held);
                        let next = Requests {
                            $($request: limits.$request.clamp(held.$request),)*
                        };
                        (next != held).then_some(next)
                    })
                    .take(1 + <[&str]>::len(&[$(stringify!($request)),*]))
                    .last()
                    .unwrap_or(requests)
                }

                /// What `requests` run, or the constraint they break.
                pub fn plan(requests: &Requests) -> Result<Plan, $crate::device::Refusal> {
                    let (Outputs { $($output,)* }, views) = Self::staged(requests)?;
                    #[allow(clippy::unused_unit)]
                    let ($($view,)*) = views()?;
                    Ok(Plan { $($view,)* $($output,)* })
                }

                /// The plan's outputs, and its views once the shares they read are kept.
                #[allow(unused_mut, unused_assignments, unused_variables, clippy::type_complexity)]
                fn staged(
                    requests: &Requests,
                ) -> Result<
                    (Outputs, impl FnOnce() -> Result<($($view_ty,)*), $crate::device::Refusal>),
                    $crate::device::Refusal,
                > {
                    let Requests { $($request,)* } = *requests;
                    $(let $const: $const_ty = $crate::plan!(@scope $names [] $const_value);)*
                    let mut at = 0;
                    $(let $node = $crate::declare::planned(PRIVILEGED[at], || {
                        Ok($crate::plan!(@scope $names [$($node_input)*] $node_value))
                    })?;
                    at += 1;)*
                    $(let $output = $crate::plan!(
                        @scope $names [$($output_input)*] $($output_ty)* { $($output_input),* }
                    );)*
                    Ok((Outputs { $($output,)* }, move || {
                        let mut at = at;
                        $(let $shown = $shown_share.get();)*
                        $(let $view: $view_ty = $crate::declare::planned(PRIVILEGED[at], || {
                            Ok($crate::plan!(@scope $names [$($view_input)*] $view_value))
                        })?;
                        at += 1;)*
                        Ok(($($view,)*))
                    }))
                }
            }

            $($crate::plan!(@kept $cell $vis $name $prefix $output [$($output_ty)*] $($kept)?);)*

            $crate::plan!(@default $name $bound);

            impl $crate::device::Group for $name {
                fn entries(&mut self, visit: &mut dyn FnMut($crate::device::Entry<'_>)) {
                    #[allow(unused_variables)]
                    let limits = Self::limits(self.requests());
                    #[allow(unused_variables)]
                    let Requests { $($request,)* } = self.requests();
                    $(#[allow(unused_variables)]
                    let $const: $const_ty = $crate::plan!(@scope $names [] $const_value);)*
                    $(#[allow(unused_variables)]
                    let $shown = $shown_share.get();)*
                    $(visit($crate::device::Entry::Setting(
                        &mut $crate::device::Limited::new(&mut self.$request, limits.$request),
                    ));)*
                    $($crate::plan!(@view self visit limits $names $view: $view_ty $($put)*);)*
                    $(visit($crate::device::Entry::Action(&mut $crate::device::Reset::new(
                        Names::$action,
                        &const { $crate::rpc::Facts::new($crate::rpc::Role::Action).group(&GROUP) },
                        &mut self.$reset,
                        limits.$reset,
                    )));)*
                    $(visit($crate::device::Entry::Setting(&mut self.$conflict));)?
                }

                fn groups(&self, visit: &mut dyn FnMut(&'static $crate::rpc::GroupFacts)) {
                    visit(&GROUP);
                }

                fn publish(&self) {
                    if let Ok(Plan { $($output,)* .. }) = Self::plan(&self.requests()) {
                        $crate::plan!(@bind self $bound);
                        $($target.publish($output);)*
                    }
                }

                #[allow(unused_variables)]
                fn refresh(&mut self, to: &mut $crate::device::Announcer<'_>) {
                    $(let taken = {
                        $crate::plan!(@bind self $bound);
                        $source.try_take()
                    };
                    let limit = Self::limits(self.requests()).$moved;
                    let _ = taken.map(|value| {
                        to.input(self, |group| &mut group.$moved, limit, value)
                    });)*
                    let held = Self::held(self.requests());
                    $(let _ = to.set(&mut self.$request, held.$request);)*
                    let planned = Self::plan(&self.requests());
                    if let Ok(Plan { $($view,)* $($output,)* }) = planned {
                        $(let _ = to.set(&mut self.$view, $view);)*
                        $crate::plan!(@bind self $bound);
                        $($crate::plan!(@share $kind $target, $output);)*
                        $(to.keep(&mut self.$output, $output);)*
                    }
                    $(let why = planned.err().map_or($crate::device::Reason::NONE, |refusal| {
                        to.shown(refusal)
                    });
                    let _ = to.set(&mut self.$conflict, why);)?
                }

                fn $fails(&self) -> Result<(), $crate::device::Refusal> {
                    Self::plan(&Self::held(self.requests())).map(|Plan { $($output,)* .. }| {
                        $crate::plan!(@bind self $bound);
                        $($crate::plan!(@share $kind $target, $output);)*
                    })
                }
            }

            impl $crate::declare::Planned for $name {
                type Requests = Requests;
            }

            impl $crate::declare::Counted for $name {
                const ENTRIES: usize = [$(stringify!($request),)* $(stringify!($view),)*
                    $(stringify!($action),)* $(stringify!($conflict))?].len();
            }
        };
    };
    (
        cell $($cell:ident)::+;
        $(#[$meta:meta])*
        $vis:vis struct $name:ident $(($($arg:ident: $arg_ty:ty),* $(,)?))?
            as $prefix:literal $policy:ident { $($body:tt)* }
    ) => {
        $crate::plan!(@policy $policy [[$(#[$meta])*] $vis $name $prefix [$($cell)::+]
            [$($([$arg $arg_ty])*)?] [$($($arg)*)?]] $($body)*);
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident $(($($arg:ident: $arg_ty:ty),* $(,)?))?
            as $prefix:literal $policy:ident { $($body:tt)* }
    ) => {
        $crate::plan!(@policy $policy
            [[$(#[$meta])*] $vis $name $prefix [] [$($([$arg $arg_ty])*)?] [$($($arg)*)?]] $($body)*);
    };
}

/// Declares a subsystem's state as read-only settings; see [the module](crate::declare).
///
/// `as "prefix" [0, 1]` declares the fields once for each of those ports, `prefix0.field` first,
/// each source a function of the port. A field's type may be followed by its facts, `[…]`, a unit
/// such as `"Hz"` and `choice("first", …)`, as [`plan!`](crate::plan) writes them.
///
/// `pub struct Name(cell: Type, …) as …` takes each `cell` in `new` and keeps it, a source its
/// fields name, for a platform that runs several devices.
///
/// ```
/// use twinleaf_device::device::Group;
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
/// Links::new().entries(&mut |entry| names.push(entry.spec().name));
/// assert_eq!(names, ["port0.up", "port0.rate", "port1.up", "port1.rate"]);
/// ```
#[macro_export]
macro_rules! report {
    (@setting $facts:tt $prefix:literal $field:ident, $value:expr) => {
        $crate::report!(@named $facts concat!($prefix, ".", stringify!($field)), $value)
    };
    (@setting $facts:tt $prefix:literal $field:ident $rpc:literal, $value:expr) => {
        $crate::report!(@named $facts concat!($prefix, ".", $rpc), $value)
    };
    (@setting $facts:tt $prefix:literal $port:literal $field:ident, $value:expr) => {
        $crate::report!(@named $facts concat!($prefix, $port, ".", stringify!($field)), $value)
    };
    (@named [$($fact:tt)*] $name:expr, $value:expr) => {
        $crate::rpc::Setting::new($name, $value)
            .read_only()
            .described(&const {
                $crate::plan!(@facts [$crate::rpc::Facts::new($crate::rpc::Role::Report)] $($fact)*)
            })
    };
    (@ports [$($port:literal),+]) => { [$($port),+].len() };
    (@each $prefix:literal [$($port:literal),+] $fields:tt $then:tt) => {
        $($crate::report!(@port $prefix $port $fields $then);)+
    };
    (@port $prefix:literal $port:literal [$($field:ident $facts:tt)*] [$self:ident entries $visit:ident]) => {
        $($visit($crate::device::Entry::Setting(
            &mut $crate::report!(@setting $facts $prefix $port $field, $self.$field[$port]),
        ));)*
    };
    (@port $prefix:literal $port:literal [$($field:ident $facts:tt)*]
        [$self:ident refresh $to:ident $next:ident]
    ) => {
        $(let _ = $to.set(
            &mut $crate::report!(@setting $facts $prefix $port $field, $self.$field[$port]),
            $next.$field[$port],
        );)*
    };
    (@entries $prefix:literal [$($field:ident $facts:tt $($rpc:literal)?),*]) => {
        fn entries(&mut self, visit: &mut dyn FnMut($crate::device::Entry<'_>)) {
            $(visit($crate::device::Entry::Setting(
                &mut $crate::report!(@setting $facts $prefix $field $($rpc)?, self.$field),
            ));)*
        }
    };
    (@group $name:ident $prefix:literal [$($field:ident $facts:tt $($rpc:literal)?),*]) => {
        impl ::core::default::Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $crate::device::Group for $name {
            $crate::report!(@entries $prefix [$($field $facts $($rpc)?),*]);

            fn refresh(&mut self, to: &mut $crate::device::Announcer<'_>) {
                let next = Self::new();
                $(let _ = to.set(
                    &mut $crate::report!(@setting $facts $prefix $field $($rpc)?, self.$field),
                    next.$field,
                );)*
                *self = next;
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize = [$(stringify!($field)),*].len();
        }
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident as $prefix:literal from $from:path {
            $($(#[$field_meta:meta])* $field:ident $(as $rpc:literal)?: $ty:ty $([$($fact:tt)*])?),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq)]
        $vis struct $name {
            $($(#[$field_meta])* $field: $ty,)*
        }

        impl $name {
            /// What the function behind it now returns.
            pub fn new() -> Self {
                $from()
            }
        }

        $crate::report!(@group $name $prefix [$($field [$($($fact)*)?] $($rpc)?),*]);
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident as $prefix:literal {
            $($(#[$field_meta:meta])* $field:ident $(as $rpc:literal)?: $ty:ty $([$($fact:tt)*])?
                = $source:expr),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq)]
        $vis struct $name {
            $($(#[$field_meta])* $field: $ty,)*
        }

        impl $name {
            /// What each field's source now holds.
            pub fn new() -> Self {
                Self {
                    $($field: $crate::declare::Source::<$ty, _>::read(&$source),)*
                }
            }
        }

        $crate::report!(@group $name $prefix [$($field [$($($fact)*)?] $($rpc)?),*]);
    };
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ($($arg:ident: $arg_ty:ty),+ $(,)?) as $prefix:literal {
            $($(#[$field_meta:meta])* $field:ident $(as $rpc:literal)?: $ty:ty $([$($fact:tt)*])?
                = $source:expr),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis struct $name {
            $($arg: $arg_ty,)+
            $($(#[$field_meta])* $field: $ty,)*
        }

        impl $name {
            /// What each field's source now holds, read from what the report is made with.
            pub fn new($($arg: $arg_ty),+) -> Self {
                let ($($field,)*) = {
                    $(#[allow(unused_variables)] let $arg = &$arg;)+
                    ($($crate::declare::Source::<$ty, _>::read(&$source),)*)
                };
                Self { $($arg,)+ $($field,)* }
            }
        }

        impl $crate::device::Group for $name {
            $crate::report!(@entries $prefix [$($field [$($($fact)*)?] $($rpc)?),*]);

            fn refresh(&mut self, to: &mut $crate::device::Announcer<'_>) {
                $(#[allow(unused_variables)] let $arg = &self.$arg;)+
                $(let next = $crate::declare::Source::<$ty, _>::read(&$source);
                let _ = to.set(
                    &mut $crate::report!(@setting [$($($fact)*)?] $prefix $field $($rpc)?, self.$field),
                    next,
                );
                self.$field = next;)*
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize = [$(stringify!($field)),*].len();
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

        impl ::core::default::Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $crate::device::Group for $name {
            fn entries(&mut self, visit: &mut dyn FnMut($crate::device::Entry<'_>)) {
                $crate::report!(@each $prefix $ports [$($field [$($($fact)*)?])*] [self entries visit]);
            }

            fn refresh(&mut self, to: &mut $crate::device::Announcer<'_>) {
                let next = Self::new();
                $crate::report!(@each $prefix $ports [$($field [$($($fact)*)?])*] [self refresh to next]);
                *self = next;
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize =
                $crate::report!(@ports $ports) * [$(stringify!($field)),*].len();
        }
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
            $($(#[$field_meta])* $field: $crate::device::Probe<$ty>,)*
        }

        impl $name {
            /// A probe over each field's source.
            pub const fn new() -> Self {
                Self {
                    $($field: $crate::device::Probe::new(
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

        impl $crate::device::Group for $name {
            fn entries(&mut self, visit: &mut dyn FnMut($crate::device::Entry<'_>)) {
                $($crate::device::Group::entries(&mut self.$field, visit);)*
            }
        }

        impl $crate::declare::Counted for $name {
            const ENTRIES: usize = [$(stringify!($field)),*].len();
        }
    };
}
