//! A shot's segments, each a start and an end point, placed by the clauses a
//! [`timeline!`](macro@crate::timeline) declares, each lowering to [`Constraint`]s named
//! `segment.clause`.

use core::iter::once;
use core::ops::{Add, Sub};

use super::clock::{Clocks, Period};
use super::{Constraint, Error, Schedule, Slack, Timeline, ORIGIN};
use crate::device::Reason;

/// The origin, where every shot starts.
pub const START: Point = Point {
    point: 0,
    offset: Clocks(0),
};

/// The end of the shot, one period after the origin.
pub const END: Point = Point {
    point: 1,
    offset: Clocks(0),
};

/// The name of the constraint that pins the end one period after the origin.
pub const PERIOD: &str = "period";

/// A time in a shot: `offset` clocks after one of its points.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Point {
    /// The point it counts from.
    pub point: usize,
    /// How far after it, before it when negative.
    pub offset: Clocks,
}

impl Add<Clocks> for Point {
    type Output = Self;

    fn add(self, by: Clocks) -> Self {
        Self {
            offset: Clocks(self.offset.0 + by.0),
            ..self
        }
    }
}

impl Sub<Clocks> for Point {
    type Output = Self;

    fn sub(self, by: Clocks) -> Self {
        Self {
            offset: Clocks(self.offset.0 - by.0),
            ..self
        }
    }
}

/// When a segment starts and ends, and whether its channel runs, read only from a [`Schedule`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    /// When it starts.
    start: Clocks,
    /// When it ends.
    end: Clocks,
    /// Whether its channel runs.
    enabled: bool,
}

impl Span {
    /// When it starts.
    pub const fn start(self) -> Clocks {
        self.start
    }

    /// When it ends.
    pub const fn end(self) -> Clocks {
        self.end
    }

    /// Whether its channel runs.
    pub const fn enabled(self) -> bool {
        self.enabled
    }

    /// How long it lasts.
    pub const fn length(self) -> Clocks {
        Clocks(self.end.0 - self.start.0)
    }
}

impl<const N: usize> Schedule<N> {
    /// The segment from point `start` to the next, its channel running if `enabled`.
    pub const fn span(&self, start: usize, enabled: bool) -> Span {
        Span {
            start: self.0[start],
            end: self.0[start + 1],
            enabled,
        }
    }
}

/// `t[to]` at `point`, named.
#[doc(hidden)]
pub const fn pin(point: Point, to: usize, name: &'static str) -> Constraint {
    Constraint::exactly(point.point, to, point.offset, name)
}

/// The slack going to the segment starting at `point`, named.
#[doc(hidden)]
pub const fn fills(point: usize, name: &'static str) -> Slack {
    Slack::Fills(Constraint::at_least(point, point + 1, Clocks(0), name))
}

/// How many of `names` are `name`, for a timeline's checks at compile time.
#[doc(hidden)]
pub const fn count(names: &[&str], name: &str) -> usize {
    let (mut found, mut at) = (0, 0);
    while at < names.len() {
        let (a, b) = (names[at].as_bytes(), name.as_bytes());
        let mut same = a.len() == b.len();
        let mut byte = 0;
        while same && byte < a.len() {
            same = a[byte] == b[byte];
            byte += 1;
        }
        found += same as usize;
        at += 1;
    }
    found
}

/// The earliest times of `N` points one `period` long under `constraints`, each on its raster,
/// or the constraints they break, from the first declared.
#[doc(hidden)]
pub fn solve<const N: usize>(
    period: Period,
    constraints: impl Iterator<Item = Constraint> + Clone,
    rasters: [Clocks; N],
    slack: Slack,
) -> Result<Schedule<N>, Reason> {
    let constraints = once(Constraint::exactly(
        START.point,
        END.point,
        period.clocks(),
        PERIOD,
    ))
    .chain(constraints);
    let timeline = Timeline {
        constraints: constraints.clone(),
        slack,
        rasters,
    };
    match timeline.schedule() {
        Ok(schedule) => Ok(schedule),
        Err(Error::Infeasible(cycle)) => {
            let walk = || {
                cycle
                    .edges()
                    .filter(|e| ![ORIGIN, PERIOD].contains(&e.name))
            };
            let start = walk()
                .enumerate()
                .min_by_key(|(_, e)| constraints.clone().position(|c| c.name == e.name))
                .map_or(0, |(at, _)| at);
            let names = walk().chain(walk()).skip(start).take(walk().count());
            let then = match cycle.edges().any(|e| e.name == PERIOD) {
                true => "exceed the shot",
                false => "conflict",
            };
            Err(Reason::of(names.map(|e| e.name), then))
        }
        Err(Error::Unbounded(_)) => unreachable!("every segment keeps inside the shot"),
        Err(Error::Raster { constraint, .. }) => Err(constraint.into()),
    }
}

/// Declares a shot: a struct of one [`Span`] per segment, and `solve`, which places each segment
/// by its clauses from the shot's period and the declared parameters.
///
/// ```text
/// timeline! {
///     /// Doc.
///     pub struct Name (parameter: Type, …) [idle] {
///         segment: clause, clause, …;
///         …
///     }
/// }
/// ```
///
/// A point is `start`, `end`, `segment.start` or `segment.end`, each optionally `+ length` or
/// `- length`; a length is an expression of the parameters in [`Clocks`]. The clauses, each
/// lowering to constraints named `segment.clause` that a conflict reports:
///
/// - `at point`: it starts and ends there (`axis: at start`)
/// - `from point`: it starts there (`first: from start + Clocks(1)`)
/// - `to point`: it ends there (`rest: from first.end, to end`)
/// - `ends point`: it ends there, found from its length (`rest: ends end, lasting rest`)
/// - `lasting length`: it lasts that long (`first: from start, lasting first`)
/// - `within segment`: it lies inside that segment (`second: within first`)
/// - `after length`, following `within`: it starts that long into it (`within first, after
///   Clocks(1)`)
/// - `before segment`, following `within`: it ends by that segment's start (`within first,
///   before rest`)
/// - `raster length`: its start and end land on multiples of it (`raster Clocks(768)`)
/// - `if condition`: whether its channel runs; it keeps its place either way (`if polarize`)
/// - `fills`: it takes the slack, as long as every other constraint allows; or `idle` after the
///   parameters leaves the slack unused. A timeline says exactly one of the two.
///
/// Every segment also keeps its end no earlier than its start (`segment.order`) and no later
/// than the shot's (`segment.within_shot`).
///
/// ```
/// use twinleaf_device::timeline::clock::{Clocks, Period};
///
/// twinleaf_device::timeline! {
///     /// A shot of a segment and what follows it.
///     pub struct Shot (length: Clocks) {
///         first: from start + Clocks(1), lasting length;
///         rest: from first.end, to end, fills;
///     }
/// }
///
/// let shot = Shot::solve(Period::root(Clocks(10)), Clocks(4)).unwrap();
/// assert_eq!((shot.rest.start(), shot.rest.end()), (Clocks(5), Clocks(10)));
/// let text: String = Shot::solve(Period::root(Clocks(4)), Clocks(4)).unwrap_err().pieces().collect();
/// assert_eq!(text, "first.from + first.within_shot + first.for exceed the shot");
/// ```
///
/// It refuses to compile, saying why: an unknown clause, naming the valid ones; a point that is
/// none of the four; a segment it does not declare, as rustc's `no field` at the name; `after`
/// or `before` without `within`; `within`, `raster`, `if` or `fills` given twice in a segment; a
/// segment placed against itself, or named `start` or `end`; a segment declared twice, as
/// rustc's `defined multiple times`; and a timeline with no `fills` or `idle`, or both.
#[macro_export]
macro_rules! timeline {
    (@point $points:ident $base:tt $(. $edge:ident)? + $($offset:tt)+) => {
        $crate::timeline!(@point $points $base $(. $edge)?) + ($($offset)+)
    };
    (@point $points:ident $base:tt $(. $edge:ident)? - $($offset:tt)+) => {
        $crate::timeline!(@point $points $base $(. $edge)?) - ($($offset)+)
    };
    (@point $points:ident start) => {
        $crate::timeline::segment::START
    };
    (@point $points:ident end) => {
        $crate::timeline::segment::END
    };
    (@point $points:ident $segment:ident . start) => {
        $crate::timeline::segment::Point {
            point: $points.$segment,
            offset: $crate::timeline::clock::Clocks(0),
        }
    };
    (@point $points:ident $segment:ident . end) => {
        $crate::timeline::segment::Point {
            point: $points.$segment + 1,
            offset: $crate::timeline::clock::Clocks(0),
        }
    };
    (@point $points:ident $($other:tt)*) => {
        ::core::compile_error!(::core::concat!(
            "expected a point, `start`, `end`, `segment.start` or `segment.end`, each optionally ",
            "`+ length` or `- length`; found `", ::core::stringify!($($other)*), "`"
        ))
    };
    (@or [] $default:expr) => { $default };
    (@or [$value:tt] $default:expr) => { $value };
    (@slack $points:ident [$fills:ident]) => {
        $crate::timeline::segment::fills($points.$fills, ::core::concat!(::core::stringify!($fills), ".fills"))
    };
    (@slack $points:ident [$($fills:ident)*]) => {
        $crate::timeline::Slack::Idle
    };
    (@idle) => {};
    (@idle idle) => {};
    (@idle $other:tt) => {
        ::core::compile_error!(::core::concat!(
            "expected `idle` or the segments' `{`; found `", ::core::stringify!($other), "`"
        ));
    };
    (@named $segment:ident $clause:literal) => {
        ::core::concat!(::core::stringify!($segment), ".", $clause)
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] [$($r:tt)*] $w:tt $ra:tt $if:tt $f:tt]
        [at $base:tt $($point:tt)*] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::segment::pin($crate::timeline!(@point $p $base $($point)*), $p.$s,
                $crate::timeline!(@named $s "at")),
            $crate::timeline::segment::pin($crate::timeline!(@point $p $base $($point)*), $p.$s + 1,
                $crate::timeline!(@named $s "at")),
        ] [$($r)* $base] $w $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] [$($r:tt)*] $w:tt $ra:tt $if:tt $f:tt]
        [from $base:tt $($point:tt)*] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::segment::pin($crate::timeline!(@point $p $base $($point)*), $p.$s,
                $crate::timeline!(@named $s "from")),
        ] [$($r)* $base] $w $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] [$($r:tt)*] $w:tt $ra:tt $if:tt $f:tt]
        [to $base:tt $($point:tt)*] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::segment::pin($crate::timeline!(@point $p $base $($point)*), $p.$s + 1,
                $crate::timeline!(@named $s "to")),
        ] [$($r)* $base] $w $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] [$($r:tt)*] $w:tt $ra:tt $if:tt $f:tt]
        [ends $base:tt $($point:tt)*] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::segment::pin($crate::timeline!(@point $p $base $($point)*), $p.$s + 1,
                $crate::timeline!(@named $s "ends")),
        ] [$($r)* $base] $w $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] $r:tt $w:tt $ra:tt $if:tt $f:tt]
        [lasting $($length:tt)+] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::Constraint::exactly($p.$s, $p.$s + 1, ($($length)+),
                $crate::timeline!(@named $s "for")),
        ] $r $w $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] [$($r:tt)*] [] $ra:tt $if:tt $f:tt]
        [within $outer:ident] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::Constraint::at_least($p.$outer, $p.$s,
                $crate::timeline::clock::Clocks(0), $crate::timeline!(@named $s "within")),
            $crate::timeline::Constraint::at_least($p.$s + 1, $p.$outer + 1,
                $crate::timeline::clock::Clocks(0), $crate::timeline!(@named $s "within")),
        ] [$($r)* $outer] [$outer] $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] $r:tt [$outer:ident] $ra:tt $if:tt $f:tt]
        [after $($length:tt)+] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::Constraint::at_least($p.$outer, $p.$s, ($($length)+),
                $crate::timeline!(@named $s "after")),
        ] $r [$outer] $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident [$($c:tt)*] [$($r:tt)*] [$outer:ident] $ra:tt $if:tt $f:tt]
        [before $next:ident] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s [$($c)*
            $crate::timeline::Constraint::at_least($p.$s + 1, $p.$next,
                $crate::timeline::clock::Clocks(0), $crate::timeline!(@named $s "before")),
        ] [$($r)* $next] [$outer] $ra $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident $c:tt $r:tt $w:tt [] $if:tt $f:tt]
        [raster $($raster:tt)+] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s $c $r $w [($($raster)+)] $if $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident $c:tt $r:tt $w:tt $ra:tt [] $f:tt]
        [if $($enabled:tt)+] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s $c $r $w $ra [($($enabled)+)] $f] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident $c:tt $r:tt $w:tt $ra:tt $if:tt []]
        [fills] $($rest:tt)*
    ) => {
        $crate::timeline!(@next $p $meta $done [$s $c $r $w $ra $if [$s]] $($rest)*);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident $c:tt $r:tt [] $ra:tt $if:tt $f:tt]
        [$clause:ident $($tokens:tt)*] $($rest:tt)*
    ) => {
        $crate::timeline!(@misplaced $s $clause);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident $($line:tt)*] [$clause:tt $($tokens:tt)*] $($rest:tt)*) => {
        $crate::timeline!(@twice $s $clause);
    };
    (@apply $p:ident $meta:tt $done:tt [$s:ident $($line:tt)*] [] $($rest:tt)*) => {
        ::core::compile_error!(::core::concat!(
            "timeline segment `", ::core::stringify!($s), "` has an empty clause"
        ));
    };
    (@misplaced $s:ident after) => {
        ::core::compile_error!(::core::concat!(
            "timeline segment `", ::core::stringify!($s), "`: `after` follows `within`, the segment it measures from"
        ));
    };
    (@misplaced $s:ident before) => {
        ::core::compile_error!(::core::concat!(
            "timeline segment `", ::core::stringify!($s), "`: `before` follows `within`"
        ));
    };
    (@misplaced $s:ident $clause:tt) => {
        $crate::timeline!(@twice $s $clause);
    };
    (@twice $s:ident within) => { $crate::timeline!(@again $s "within"); };
    (@twice $s:ident raster) => { $crate::timeline!(@again $s "raster"); };
    (@twice $s:ident if) => { $crate::timeline!(@again $s "if"); };
    (@twice $s:ident fills) => { $crate::timeline!(@again $s "fills"); };
    (@twice $s:ident $clause:tt) => {
        ::core::compile_error!(::core::concat!(
            "unknown timeline clause `", ::core::stringify!($clause), "` in segment `",
            ::core::stringify!($s), "`; a clause is one of at, from, to, ends, lasting, within, ",
            "after, before, raster, if or fills"
        ));
    };
    (@again $s:ident $clause:literal) => {
        ::core::compile_error!(::core::concat!(
            "timeline segment `", ::core::stringify!($s), "` gives `", $clause, "` twice"
        ));
    };
    (@next $p:ident $meta:tt $done:tt $line:tt , $($rest:tt)*) => {
        $crate::timeline!(@words $p $meta $done $line [] $($rest)*);
    };
    (@next $p:ident $meta:tt [$($done:tt)*] $line:tt ; $($rest:tt)*) => {
        $crate::timeline!(@lines $p $meta [$($done)* $line] $($rest)*);
    };
    (@words $p:ident $meta:tt $done:tt $line:tt [$($word:tt)*] , $($rest:tt)*) => {
        $crate::timeline!(@apply $p $meta $done $line [$($word)*] , $($rest)*);
    };
    (@words $p:ident $meta:tt $done:tt $line:tt [$($word:tt)*] ; $($rest:tt)*) => {
        $crate::timeline!(@apply $p $meta $done $line [$($word)*] ; $($rest)*);
    };
    (@words $p:ident $meta:tt $done:tt $line:tt [$($word:tt)*] $token:tt $($rest:tt)*) => {
        $crate::timeline!(@words $p $meta $done $line [$($word)* $token] $($rest)*);
    };
    (@words $p:ident $meta:tt $done:tt [$s:ident $($line:tt)*] [$($word:tt)*]) => {
        ::core::compile_error!(::core::concat!(
            "timeline segment `", ::core::stringify!($s), "` ends with `;`"
        ));
    };
    (@lines $p:ident $meta:tt $done:tt $s:ident : $($rest:tt)*) => {
        $crate::timeline!(@words $p $meta $done [$s [] [] [] [] [] []] [] $($rest)*);
    };
    (@lines $p:ident $meta:tt $done:tt) => {
        $crate::timeline!(@emit $p $meta $done);
    };
    (@lines $p:ident $meta:tt $done:tt $($other:tt)+) => {
        ::core::compile_error!(::core::concat!(
            "expected `segment: clause, …;`, found `", ::core::stringify!($($other)+), "`"
        ));
    };
    (@emit $p:ident
        [[$(#[$doc:meta])*] $vis:vis $name:ident [$($param:ident: $ty:ty),*] [$($idle:tt)?]]
        [$([$s:ident [$($c:tt)*] [$($r:tt)*] $w:tt $ra:tt $if:tt [$($fills:ident)?]])*]
    ) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        $vis struct $name {
            $(#[doc = ::core::concat!("When `", ::core::stringify!($s), "` runs.")]
            pub $s: $crate::timeline::segment::Span,)*
        }

        impl $name {
            /// The earliest shot one `period` long its parameters place, or the constraints they break.
            pub fn solve(
                period: $crate::timeline::clock::Period,
                $($param: $ty),*
            ) -> ::core::result::Result<Self, $crate::device::Reason> {
                /// Each segment's place in the shot.
                #[allow(non_camel_case_types)]
                #[repr(usize)]
                enum Index { $($s,)* }
                /// Each segment's start point.
                struct Points { $($s: usize,)* }
                let $p = Points { $($s: 2 + 2 * Index::$s as usize,)* };
                let constraints = [$(
                    $($c)*
                    $crate::timeline::Constraint::at_least($p.$s, $p.$s + 1,
                        $crate::timeline::clock::Clocks(0), $crate::timeline!(@named $s "order")),
                    $crate::timeline::Constraint::at_least($p.$s + 1, $crate::timeline::segment::END.point,
                        $crate::timeline::clock::Clocks(0), $crate::timeline!(@named $s "within_shot")),
                )*];
                let one = $crate::timeline::clock::Clocks(1);
                let schedule = $crate::timeline::segment::solve(
                    period,
                    constraints.into_iter(),
                    [one, one, $($crate::timeline!(@or $ra one), $crate::timeline!(@or $ra one),)*],
                    $crate::timeline!(@slack $p [$($($fills)?)*]),
                )?;
                Ok(Self {
                    $($s: schedule.span($p.$s, $crate::timeline!(@or $if true)),)*
                })
            }
        }

        $crate::timeline!(@idle $($idle)?);

        const _: () = {
            $(
                ::core::assert!(
                    $crate::timeline::segment::count(&["start", "end"], ::core::stringify!($s)) == 0,
                    ::core::concat!("timeline segment `", ::core::stringify!($s),
                        "` takes the name of a point of the shot; name it otherwise")
                );
                ::core::assert!(
                    $crate::timeline::segment::count(&[$(::core::stringify!($r)),*], ::core::stringify!($s)) == 0,
                    ::core::concat!("timeline segment `", ::core::stringify!($s), "` is placed against itself")
                );
            )*
            /// The segments that fill, and `idle` if it says so.
            const SLACK: &[&str] = &[$($(::core::stringify!($fills),)?)* $(::core::stringify!($idle))?];
            ::core::assert!(
                !SLACK.is_empty(),
                "a timeline says where its slack goes: `fills` on one segment, or `idle` after its parameters"
            );
            ::core::assert!(
                SLACK.len() == 1,
                "a timeline's slack goes to one place: `fills` on one segment or `idle`, not both or two"
            );
        };
    };
    (
        $(#[$doc:meta])*
        $vis:vis struct $name:ident ($($param:ident: $ty:ty),* $(,)?) $($idle:ident)? { $($body:tt)* }
    ) => {
        $crate::timeline!(@lines points [[$(#[$doc])*] $vis $name [$($param: $ty),*] [$($idle)?]] [] $($body)*);
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    crate::timeline! {
        /// `first` from a clock in; `second` inside it, a clock in, before `rest`; `rest` the
        /// shot's last clocks.
        struct Shot (first: Clocks, second: Clocks, rest: Clocks) idle {
            first: from start + Clocks(1), lasting first;
            second: within first, after Clocks(1), before rest, lasting second;
            rest: ends end, lasting rest;
        }
    }

    crate::timeline! {
        /// Every other clause: `first` a point, `second` from after it to before the end, and
        /// `rest` filling `second` on a raster, running if `on`.
        struct Placed (on: bool, raster: Clocks) {
            first: at start + Clocks(3);
            second: from first.end + Clocks(2), to end - Clocks(1);
            rest: within second, raster raster, if on, fills;
        }
    }

    /// The text of what `solved` breaks, empty if it solves.
    fn broken<T>(solved: Result<T, Reason>) -> String {
        solved
            .err()
            .map_or_else(String::new, |why| why.pieces().collect())
    }

    /// The shot `length` clocks long, a root.
    fn period(length: i32) -> Period {
        Period::root(Clocks(length))
    }

    /// Each segment's start and end.
    fn places(spans: [Span; 3]) -> [(i32, i32); 3] {
        spans.map(|span| (span.start().0, span.end().0))
    }

    #[test]
    fn each_clause_places_its_segment_as_it_says() {
        let shot = Shot::solve(period(20), Clocks(6), Clocks(4), Clocks(5)).unwrap();
        assert_eq!(
            places([shot.first, shot.second, shot.rest]),
            [(1, 7), (2, 6), (15, 20)]
        );
        assert_eq!(shot.second.length(), Clocks(4));
        let placed = Placed::solve(period(20), true, Clocks(4)).unwrap();
        assert_eq!(
            places([placed.first, placed.second, placed.rest]),
            [(3, 3), (5, 19), (8, 16)]
        );
    }

    #[test]
    fn a_disabled_segment_leaves_every_point_where_it_is() {
        let [on, off] = [true, false].map(|on| Placed::solve(period(20), on, Clocks(1)).unwrap());
        let spans = |placed: Placed| [placed.first, placed.second, placed.rest];
        assert_eq!(places(spans(off)), places(spans(on)));
        assert_eq!(
            spans(off).map(Span::enabled),
            [true, true, false],
            "only its channel stops"
        );
    }

    #[test]
    fn a_filling_segment_takes_the_slack_an_idle_shot_leaves() {
        let placed = Placed::solve(period(20), true, Clocks(1)).unwrap();
        assert_eq!(
            (placed.rest.start(), placed.rest.end()),
            (Clocks(5), Clocks(19))
        );
        let idle = Shot::solve(period(20), Clocks(6), Clocks(2), Clocks(5)).unwrap();
        assert_eq!(idle.second.end(), Clocks(4));
        let coarse = Placed::solve(period(22), true, Clocks(6)).unwrap();
        assert_eq!(
            (coarse.rest.start(), coarse.rest.end()),
            (Clocks(6), Clocks(18))
        );
    }

    #[test]
    fn a_conflict_names_every_clause_of_the_contradiction() {
        let solve = |first, second, rest| {
            broken(Shot::solve(
                period(20),
                Clocks(first),
                Clocks(second),
                Clocks(rest),
            ))
        };
        assert_eq!(
            solve(6, 6, 5),
            "first.for + second.within + second.for + second.after conflict"
        );
        assert_eq!(
            solve(16, 14, 5),
            "first.from + rest.ends + rest.for + second.before + second.for + second.after \
             exceed the shot"
        );
        assert_eq!(solve(6, 4, 25), "rest.ends + rest.for exceed the shot");
        assert_eq!(
            broken(Placed::solve(period(20), true, Clocks(20))),
            "period"
        );
        assert_eq!(solve(16, 14, 5), solve(16, 14, 5));
    }
}
