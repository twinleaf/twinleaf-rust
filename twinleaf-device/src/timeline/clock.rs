//! Time in timer clocks, the one unit a timeline counts in, ticks of a coarser clock, and the
//! clauses that derive one period from another.

use twinleaf_proto::rpc::RpcError;

use crate::rpc::{Kind, Range, Reply, Scalar};

/// A count of timer clocks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Clocks(pub i32);

/// Clocks a host reads and writes, as an `i32`.
impl Scalar for Clocks {
    const KIND: Kind = i32::KIND;

    fn decode(args: &[u8]) -> Result<Self, RpcError> {
        i32::decode(args).map(Self)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        self.0.encode(out)
    }

    fn within(self, range: &Range) -> bool {
        self.0.within(range)
    }
}

/// A count of ticks `CLOCKS` timer clocks long, which meets [`Clocks`] only through a named rounding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ticks<const CLOCKS: i32>(pub i32);

impl<const CLOCKS: i32> Ticks<CLOCKS> {
    /// Its length in clocks, exact.
    pub const fn clocks(self) -> Clocks {
        Clocks(self.0 * CLOCKS)
    }

    /// The last tick at or before `clocks`.
    pub const fn floor(clocks: Clocks) -> Self {
        Self(clocks.0.div_euclid(CLOCKS))
    }

    /// The first tick at or after `clocks`.
    pub const fn ceil(clocks: Clocks) -> Self {
        Self(-(-clocks.0).div_euclid(CLOCKS))
    }

    /// The tick nearest `clocks`, halves up.
    pub const fn nearest(clocks: Clocks) -> Self {
        Self((clocks.0 + CLOCKS / 2).div_euclid(CLOCKS))
    }
}

/// A clock's period in timer clocks, made only by a root or a clause deriving it from another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Period(Clocks);

impl Period {
    /// A root, a period the board's clock tree fixes, such as a second of its timer.
    pub const fn root(clocks: Clocks) -> Self {
        Self(clocks)
    }

    /// Its length in clocks.
    pub const fn clocks(self) -> Clocks {
        self.0
    }
}

/// Why a period does not divide exactly: the clocks it leaves over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inexact(pub Clocks);

/// One `n`th of `period`, refused unless `n` divides it.
pub const fn exact(Period(Clocks(period)): Period, n: u32) -> Result<Period, Inexact> {
    match (period as i64).rem_euclid(n as i64) {
        0 => Ok(Period(Clocks((period as i64 / n as i64) as i32))),
        rest => Err(Inexact(Clocks(rest as i32))),
    }
}

/// The multiple of `step` nearest one `n`th of `period`, halves up: the period a rounding clock achieves.
pub const fn round(Period(Clocks(period)): Period, n: u32, step: Clocks) -> Period {
    let span = n as i64 * step.0 as i64;
    Period(Clocks(
        ((2 * period as i64 + span).div_euclid(2 * span) * step.0 as i64) as i32,
    ))
}

/// The first boundary after phase 0 that every period shares, their least common multiple, `None` past `i32`.
pub fn boundary(periods: impl IntoIterator<Item = Period>) -> Option<Period> {
    periods
        .into_iter()
        .try_fold(Clocks(1), |Clocks(lcm), Period(Clocks(period))| {
            lcm.checked_mul(period / gcd(lcm, period)).map(Clocks)
        })
        .map(Period)
}

/// The greatest common divisor of `a` and `b`.
const fn gcd(a: i32, b: i32) -> i32 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

#[cfg(test)]
mod tests {
    use proptest::{collection::vec, prelude::*};

    use super::*;

    proptest! {
        /// `exact` takes a period apart exactly when some whole count of `n` makes it, and otherwise names what is left.
        #[test]
        fn exact_refuses_exactly_the_non_divisors(period in 0i32..500, n in 1u32..40) {
            let root = Period::root(Clocks(period));
            prop_assert_eq!(exact(root, n).is_ok(), (0..=period).any(|k| k * n as i32 == period));
            match exact(root, n) {
                Ok(Period(Clocks(part))) => prop_assert_eq!(part * n as i32, period),
                Err(Inexact(Clocks(rest))) => prop_assert!((1..n as i32).contains(&rest) && (period - rest) % n as i32 == 0),
            }
        }

        /// A period derived exactly from its parent divides it, `n` times.
        #[test]
        fn a_derived_period_divides_its_parent(parent in 1i32..100_000, n in 1u32..100) {
            if let Ok(Period(Clocks(child))) = exact(Period::root(Clocks(parent)), n) {
                prop_assert!(child > 0 && parent % child == 0 && parent / child == n as i32);
            }
        }

        /// `round` lands on its step, no neighbour on the step is nearer, and a tie goes to the later one.
        #[test]
        fn rounding_is_nearest_on_its_step_halves_up(period in -500i32..500, n in 1u32..20, step in 1i32..30) {
            let Period(Clocks(achieved)) = round(Period::root(Clocks(period)), n, Clocks(step));
            let off = |at: i32| (at as i64 * n as i64 - period as i64).abs();
            prop_assert_eq!(achieved % step, 0);
            prop_assert!(off(achieved - step) >= off(achieved) && off(achieved + step) > off(achieved));
        }

        /// The boundary is a multiple of every period, and no earlier clock is.
        #[test]
        fn the_boundary_is_the_least_multiple_of_every_period(periods in vec(1i32..13, 0..4)) {
            let Some(Period(Clocks(boundary))) = boundary(periods.iter().map(|&p| Period::root(Clocks(p)))) else {
                return Err(TestCaseError::fail("small periods overflow"));
            };
            prop_assert!(periods.iter().all(|p| boundary % p == 0));
            prop_assert!((1..boundary).all(|m| periods.iter().any(|p| m % p != 0)));
        }

        /// Ticks round down, up and to the nearest, halves up, and come back to clocks exactly.
        #[test]
        fn ticks_round_as_named(clocks in -1000i32..1000, ticks in -100i32..100) {
            type Tick = Ticks<8>;
            prop_assert!((0..8).contains(&(clocks - Tick::floor(Clocks(clocks)).clocks().0)));
            prop_assert!((0..8).contains(&(Tick::ceil(Clocks(clocks)).clocks().0 - clocks)));
            prop_assert!((-4..4).contains(&(clocks - Tick::nearest(Clocks(clocks)).clocks().0)));
            prop_assert_eq!(Tick::floor(Ticks::<8>(ticks).clocks()), Ticks(ticks));
        }
    }
}
