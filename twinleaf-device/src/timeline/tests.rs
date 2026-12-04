//! Solver properties over random networks against exhaustive search, and a two-segment shot.

use proptest::{array::uniform, collection::vec, option, prelude::*};

use super::{clock::Clocks, *};

/// Points in a random network.
const N: usize = 4;

/// The latest clock exhaustive search tries.
const HORIZON: i32 = 10;

/// Names a random constraint draws from.
const NAMES: [&str; 4] = ["first", "second", "third", "fourth"];

/// A constraint between any two points, small weights, either side possibly open.
fn constraint() -> impl Strategy<Value = Constraint> {
    (
        0..N,
        0..N,
        -6i32..6,
        0i32..6,
        any::<bool>(),
        any::<bool>(),
        0..NAMES.len(),
    )
        .prop_map(|(from, to, lo, span, lower, upper, name)| Constraint {
            from,
            to,
            lo: lower.then_some(Clocks(lo)),
            hi: upper.then_some(Clocks(lo + span)),
            name: NAMES[name],
        })
}

/// Each point's raster, one to four clocks.
fn rasters() -> impl Strategy<Value = [Clocks; N]> {
    uniform::<_, N>((1i32..=4).prop_map(Clocks))
}

/// `constraints` with every point at most [`HORIZON`] after the origin.
fn within_horizon(constraints: &[Constraint]) -> Vec<Constraint> {
    (1..N)
        .map(|i| Constraint::at_most(0, i, Clocks(HORIZON), "horizon"))
        .chain(constraints.iter().copied())
        .collect()
}

/// Every schedule within the horizon on the timeline's rasters that satisfies its constraints.
fn search<C: Iterator<Item = Constraint> + Clone>(timeline: &Timeline<C, N>) -> Vec<[Clocks; N]> {
    let fills = match timeline.slack {
        Slack::Fills(segment) => Some(segment),
        Slack::Idle => None,
    };
    let side = HORIZON + 1;
    (0..side.pow(N as u32 - 1))
        .map(|k| {
            core::array::from_fn(|i| {
                Clocks((i > 0) as i32 * (k / side.pow(i.max(1) as u32 - 1) % side))
            })
        })
        .filter(|times: &[Clocks; N]| {
            times
                .iter()
                .zip(&timeline.rasters)
                .all(|(t, r)| t.0 % r.0 == 0)
        })
        .filter(|times| {
            timeline
                .constraints
                .clone()
                .chain(fills)
                .all(|c| c.holds(times))
        })
        .collect()
}

/// The earliest of `schedules`, point by point.
fn least(schedules: impl IntoIterator<Item = [Clocks; N]>) -> Option<[Clocks; N]> {
    schedules
        .into_iter()
        .reduce(|a, b| core::array::from_fn(|i| a[i].min(b[i])))
}

proptest! {
    /// A reported cycle is a closed walk over the inputs' edges weighing below zero, reported exactly when inconsistent.
    #[test]
    fn a_reported_cycle_is_a_negative_cycle_of_the_inputs(constraints in vec(constraint(), 0..16)) {
        let edges = || constraints.iter().flat_map(|c| c.edges());
        let cycle = Cycle::<N>::find(edges());
        prop_assert_eq!(cycle.is_some(), Stn::<N>::solve(edges()).is_none());
        if let Some(cycle) = cycle {
            let walk: Vec<Edge> = cycle.edges().collect();
            prop_assert!(!walk.is_empty());
            prop_assert!(walk.iter().zip(walk.iter().cycle().skip(1)).all(|(e, next)| e.to == next.from));
            prop_assert!(walk.iter().all(|e| edges().any(|known| known == *e)));
            prop_assert!(walk.iter().map(|e| e.w as i64).sum::<i64>() < 0);
        }
    }

    /// A schedule starts at the origin, lands on its rasters and satisfies every constraint; each refusal holds up.
    #[test]
    fn a_schedule_satisfies_every_constraint(
        constraints in vec(constraint(), 0..10),
        bounded in any::<bool>(),
        rasters in rasters(),
        fills in option::of(constraint()),
    ) {
        let constraints = if bounded { within_horizon(&constraints) } else { constraints };
        let timeline = Timeline { constraints: constraints.iter().copied(), slack: fills.map_or(Slack::Idle, Slack::Fills), rasters };
        match timeline.schedule() {
            Ok(times) => {
                prop_assert_eq!(times[0], Clocks(0));
                prop_assert!(times.iter().zip(&rasters).all(|(t, r)| t.0 >= 0 && t.0 % r.0 == 0));
                prop_assert!(constraints.iter().chain(&fills).all(|c| c.holds(&*times)));
            }
            Err(Error::Infeasible(cycle)) => {
                prop_assert!(Stn::<N>::solve(timeline.edges()).is_none());
                prop_assert!(cycle.edges().all(|e| timeline.edges().any(|known| known == e)));
                prop_assert!(cycle.edges().map(|e| e.w as i64).sum::<i64>() < 0);
            }
            Err(Error::Unbounded(point)) => {
                prop_assert_eq!(Stn::<N>::solve(timeline.edges()).and_then(|stn| stn.distance(0, point)), None);
            }
            Err(Error::Raster { constraint, point, raster }) => {
                prop_assert!(raster == rasters[point] && raster.0 > 1);
                prop_assert!(constraints.iter().chain(&fills).any(|c| c.name == constraint));
            }
        }
    }

    /// On rasters, the schedule is the least one exhaustive search finds, and there is none exactly when search finds none.
    #[test]
    fn the_raster_fixpoint_is_the_least_schedule_search_finds(constraints in vec(constraint(), 0..10), rasters in rasters()) {
        let constraints = within_horizon(&constraints);
        let timeline = Timeline { constraints: constraints.iter().copied(), slack: Slack::Idle, rasters };
        prop_assert_eq!(timeline.schedule().ok().map(|times| *times), least(search(&timeline)));
    }

    /// Rasters of one clock reproduce the earliest schedule, each point as early as the network's distances allow.
    #[test]
    fn rasters_of_one_reproduce_the_earliest_schedule(constraints in vec(constraint(), 0..10), bounded in any::<bool>()) {
        let constraints = if bounded { within_horizon(&constraints) } else { constraints };
        let timeline = Timeline { constraints: constraints.iter().copied(), slack: Slack::Idle, rasters: [Clocks(1); N] };
        let earliest = Stn::<N>::solve(timeline.edges())
            .filter(|stn| (0..N).all(|i| stn.distance(0, i).is_some()))
            .map(|stn| core::array::from_fn(|i| stn.distance(i, 0).map_or(Clocks(0), |d| Clocks(-d.0))));
        prop_assert_eq!(timeline.schedule().ok().map(|times| *times), earliest);
    }

    /// The fills segment takes exactly the slack: the longest any schedule on the rasters gives it, every point then at its earliest.
    #[test]
    fn fills_takes_exactly_the_slack(constraints in vec(constraint(), 0..10), fills in constraint(), rasters in rasters()) {
        let constraints = within_horizon(&constraints);
        let timeline = Timeline { constraints: constraints.iter().copied(), slack: Slack::Fills(fills), rasters };
        let found = search(&timeline);
        let length = |times: &[Clocks; N]| times[fills.to].0 - times[fills.from].0;
        let longest = found.iter().map(length).max();
        prop_assert_eq!(timeline.schedule().ok().map(|times| *times), least(found.into_iter().filter(|t| Some(length(t)) == longest)));
    }
}

/// The start of the first segment.
const FIRST_START: usize = 1;
/// The end of the first segment.
const FIRST_END: usize = 2;
/// The start of the second segment.
const SECOND_START: usize = 3;
/// The end of the second segment.
const SECOND_END: usize = 4;
/// The end of the period.
const END: usize = 5;

/// The second segment, at least three clocks.
const SECOND: Constraint = Constraint::at_least(SECOND_START, SECOND_END, Clocks(3), "second");

/// `first` lasts `length` from two clocks in; `second` starts a clock after it and ends by the 20-clock period's end.
fn shot(length: i32) -> [Constraint; 6] {
    [
        Constraint::at_least(0, FIRST_START, Clocks(2), "first.from"),
        Constraint::exactly(FIRST_START, FIRST_END, Clocks(length), "first.for"),
        Constraint::at_least(FIRST_END, SECOND_START, Clocks(1), "second.after"),
        SECOND,
        Constraint::at_least(SECOND_END, END, Clocks(0), "second.by"),
        Constraint::exactly(0, END, Clocks(20), "period"),
    ]
}

/// Idle, the second segment is its shortest and the rest of the period is idle; filling, it takes that rest.
#[test]
fn the_second_segment_fills_the_period_after_the_first() {
    let shot = shot(6);
    let timeline = |slack| Timeline::<_, 6> {
        constraints: shot.iter().copied(),
        slack,
        rasters: [Clocks(1); 6],
    };
    assert_eq!(
        timeline(Slack::Idle).schedule().map(|times| *times),
        Ok([0, 2, 8, 9, 12, 20].map(Clocks))
    );
    assert_eq!(
        timeline(Slack::Fills(SECOND))
            .schedule()
            .map(|times| *times),
        Ok([0, 2, 8, 9, 20, 20].map(Clocks))
    );
}

/// A first segment longer than the period has no schedule, and the cycle runs through both.
#[test]
fn a_first_segment_longer_than_the_period_reports_the_cycle_through_both() {
    let shot = shot(25);
    let timeline = Timeline::<_, 6> {
        constraints: shot.iter().copied(),
        slack: Slack::Idle,
        rasters: [Clocks(1); 6],
    };
    let Err(Error::Infeasible(cycle)) = timeline.schedule() else {
        panic!("feasible")
    };
    let names: Vec<&str> = cycle.edges().map(|e| e.name).collect();
    assert!(
        ["first.for", "period"]
            .iter()
            .all(|name| names.contains(name)),
        "{names:?}"
    );
    assert!(cycle.edges().map(|e| e.w).sum::<i32>() < 0);
}

/// The second segment's start rounded up to four clocks shortens its fill to what is left of the period.
#[test]
fn rounding_the_second_start_shortens_its_fill() {
    let shot = shot(6);
    let mut rasters = [Clocks(1); 6];
    rasters[SECOND_START] = Clocks(4);
    let timeline = |slack| Timeline::<_, 6> {
        constraints: shot.iter().copied(),
        slack,
        rasters,
    };
    assert_eq!(
        timeline(Slack::Idle).schedule().map(|times| *times),
        Ok([0, 2, 8, 12, 15, 20].map(Clocks))
    );
    assert_eq!(
        timeline(Slack::Fills(SECOND))
            .schedule()
            .map(|times| *times),
        Ok([0, 2, 8, 12, 20, 20].map(Clocks))
    );
}

/// A fill ending on an eight-clock raster, which the 20-clock period is not on, ends at the last raster line inside it.
#[test]
fn a_fill_on_a_coarse_raster_takes_its_longest_aligned_length() {
    let shot = shot(6);
    let mut rasters = [Clocks(1); 6];
    rasters[SECOND_END] = Clocks(8);
    let timeline = Timeline::<_, 6> {
        constraints: shot.iter().copied(),
        slack: Slack::Fills(SECOND),
        rasters,
    };
    assert_eq!(
        timeline.schedule().map(|times| *times),
        Ok([0, 2, 8, 9, 16, 20].map(Clocks))
    );
}
