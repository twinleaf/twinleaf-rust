//! When each point of a shot happens, counted in [`clock::Clocks`]: difference constraints between
//! its points (a simple temporal network, Dechter, Meiri and Pearl, 1991), solved to the earliest
//! schedule with every point on its raster and the slack given to one segment or left idle.

pub mod clock;
pub mod segment;
#[cfg(test)]
mod tests;

use core::iter::successors;
use core::ops::Deref;

use clock::Clocks;

/// The name of the bound that keeps every point at or after the origin.
pub const ORIGIN: &str = "origin";

/// No bound: the distance between unconnected points.
const INF: i32 = i32::MAX;

/// `lo ≤ t[to] − t[from] ≤ hi`, `None` for an open side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Constraint {
    /// The point it measures from.
    pub from: usize,
    /// The point it measures to.
    pub to: usize,
    /// The least difference.
    pub lo: Option<Clocks>,
    /// The greatest difference.
    pub hi: Option<Clocks>,
    /// Its name in error reports.
    pub name: &'static str,
}

/// `t[to] − t[from] ≤ w` clocks, from the constraint named.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Edge {
    /// The point it leaves.
    pub from: usize,
    /// The point it enters.
    pub to: usize,
    /// Its weight.
    pub w: i32,
    /// The constraint it came from.
    pub name: &'static str,
}

impl Constraint {
    /// `t[to] − t[from]` exactly `length`.
    pub const fn exactly(from: usize, to: usize, length: Clocks, name: &'static str) -> Self {
        Self {
            from,
            to,
            lo: Some(length),
            hi: Some(length),
            name,
        }
    }

    /// `t[to] − t[from]` at least `lo`.
    pub const fn at_least(from: usize, to: usize, lo: Clocks, name: &'static str) -> Self {
        Self {
            from,
            to,
            lo: Some(lo),
            hi: None,
            name,
        }
    }

    /// `t[to] − t[from]` at most `hi`.
    pub const fn at_most(from: usize, to: usize, hi: Clocks, name: &'static str) -> Self {
        Self {
            from,
            to,
            lo: None,
            hi: Some(hi),
            name,
        }
    }

    /// Its edges: `from → to` weighing `hi`, `to → from` weighing `−lo`, each only if bounded.
    pub fn edges(self) -> impl Iterator<Item = Edge> + Clone {
        let Self {
            from,
            to,
            lo,
            hi,
            name,
        } = self;
        let upper = hi.map(|hi| Edge {
            from,
            to,
            w: hi.0,
            name,
        });
        let lower = lo.map(|lo| Edge {
            from: to,
            to: from,
            w: -lo.0,
            name,
        });
        upper.into_iter().chain(lower)
    }

    /// Whether `times` satisfies it.
    pub fn holds(&self, times: &[Clocks]) -> bool {
        let difference = times[self.to].0 as i64 - times[self.from].0 as i64;
        self.lo.is_none_or(|lo| difference >= lo.0 as i64)
            && self.hi.is_none_or(|hi| difference <= hi.0 as i64)
    }
}

/// All-pairs shortest distances over `N` points: `distance(a, b)` bounds `t[b] − t[a]` above.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stn<const N: usize> {
    /// `d[a][b]`, `INF` where no path joins them.
    d: [[i32; N]; N],
}

impl<const N: usize> Stn<N> {
    /// The network of `edges` by Floyd–Warshall, `None` if they hold a negative cycle.
    pub fn solve(edges: impl IntoIterator<Item = Edge>) -> Option<Self> {
        let mut d: [[i32; N]; N] =
            core::array::from_fn(|i| core::array::from_fn(|j| if i == j { 0 } else { INF }));
        edges
            .into_iter()
            .for_each(|e| d[e.from][e.to] = d[e.from][e.to].min(e.w));
        for k in 0..N {
            let via = d[k];
            d.iter_mut().filter(|row| row[k] != INF).for_each(|row| {
                let ik = row[k];
                row.iter_mut()
                    .zip(&via)
                    .filter(|&(_, &kj)| kj != INF)
                    .for_each(|(ij, &kj)| *ij = (*ij).min(ik.saturating_add(kj)));
            });
        }
        (0..N).all(|i| d[i][i] >= 0).then_some(Self { d })
    }

    /// The bound on `t[b] − t[a]`, `None` where no path joins them.
    pub fn distance(&self, a: usize, b: usize) -> Option<Clocks> {
        (self.d[a][b] != INF).then_some(Clocks(self.d[a][b]))
    }
}

/// A negative cycle's edges in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cycle<const N: usize> {
    /// The edges, then `None`s.
    edges: [Option<Edge>; N],
}

impl<const N: usize> Cycle<N> {
    /// A negative cycle among `edges`, by Bellman–Ford from every point at once, `None` if there is none.
    pub fn find(edges: impl Iterator<Item = Edge> + Clone) -> Option<Self> {
        let sum = |a: i32, b: i32| match a == INF || b == INF {
            true => INF,
            false => a.saturating_add(b),
        };
        let mut dist = [0i32; N];
        let mut pred: [Option<Edge>; N] = [None; N];
        let mut last = None;
        for _ in 0..N {
            last = edges
                .clone()
                .fold(None, |last, e| match sum(dist[e.from], e.w) < dist[e.to] {
                    true => {
                        dist[e.to] = sum(dist[e.from], e.w);
                        pred[e.to] = Some(e);
                        Some(e.to)
                    }
                    false => last,
                });
            last?;
        }
        let mut start = last?;
        for _ in 0..N {
            start = pred[start]?.from;
        }
        let mut cycle = Self { edges: [None; N] };
        let (mut at, mut len) = (start, 0);
        while len == 0 || at != start {
            let e = pred[at]?;
            *cycle.edges.get_mut(len)? = Some(e);
            (at, len) = (e.from, len + 1);
        }
        cycle.edges[..len].reverse();
        Some(cycle)
    }

    /// Its edges, each leading into the next and the last into the first.
    pub fn edges(&self) -> impl Iterator<Item = Edge> + '_ {
        self.edges.iter().flatten().copied()
    }
}

/// Where a timeline's slack goes, which every timeline says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slack {
    /// To this segment, lengthened as far as every other constraint allows.
    Fills(Constraint),
    /// Nowhere: every point at its earliest, the slack left idle.
    Idle,
}

/// A shot over `N` points, point 0 its origin and every point at or after it.
#[derive(Clone, Copy, Debug)]
pub struct Timeline<C, const N: usize> {
    /// What holds between its points.
    pub constraints: C,
    /// Where its slack goes.
    pub slack: Slack,
    /// Each point's raster, a positive count it lands on a multiple of, 1 for any clock.
    pub rasters: [Clocks; N],
}

/// Each point's time, made only by solving a [`Timeline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Schedule<const N: usize>([Clocks; N]);

impl<const N: usize> Deref for Schedule<N> {
    type Target = [Clocks; N];

    fn deref(&self) -> &[Clocks; N] {
        &self.0
    }
}

/// Why a timeline has no schedule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error<const N: usize> {
    /// The constraints contradict each other, and the cycle shows how.
    Infeasible(Cycle<N>),
    /// Nothing bounds the point's time from the origin.
    Unbounded(usize),
    /// Rounding up to the rasters broke a constraint.
    Raster {
        /// The constraint it broke.
        constraint: &'static str,
        /// The point whose rounding moved the schedule.
        point: usize,
        /// That point's raster.
        raster: Clocks,
    },
}

impl<C: Iterator<Item = Constraint> + Clone, const N: usize> Timeline<C, N> {
    /// Its edges: every constraint's and the fills segment's, and each point's at or after the origin.
    pub fn edges(&self) -> impl Iterator<Item = Edge> + Clone {
        let fills = match self.slack {
            Slack::Fills(segment) => Some(segment),
            Slack::Idle => None,
        };
        self.constraints
            .clone()
            .chain(fills)
            .flat_map(Constraint::edges)
            .chain((1..N).map(|from| Edge {
                from,
                to: 0,
                w: 0,
                name: ORIGIN,
            }))
    }

    /// The earliest schedule with every point on its raster, the fills segment as long as rasters allow.
    pub fn schedule(&self) -> Result<Schedule<N>, Error<N>> {
        let Some(stn) = Stn::<N>::solve(self.edges()) else {
            return Err(Error::Infeasible(
                Cycle::find(self.edges()).expect("an inconsistent network has a negative cycle"),
            ));
        };
        if let Some(point) = (0..N).find(|&i| stn.d[0][i] == INF) {
            return Err(Error::Unbounded(point));
        }
        let rastered = |fill: Option<Constraint>| {
            let edges = || {
                self.constraints
                    .clone()
                    .chain(fill)
                    .flat_map(Constraint::edges)
            };
            let (mut times, mut by) = ([0i32; N], [None::<usize>; N]);
            let broken = loop {
                if let Some(e) = edges().find(|e| e.from == 0 && times[e.to] > e.w) {
                    break Some(e);
                }
                let moved = edges().filter(|e| e.from != 0).fold(false, |moved, e| {
                    let earliest = times[e.to].saturating_sub(e.w);
                    if earliest <= times[e.from] {
                        return moved;
                    }
                    let raster = self.rasters[e.from].0;
                    times[e.from] = -(-earliest).div_euclid(raster) * raster;
                    by[e.from] = (times[e.from] == earliest).then_some(e.to);
                    true
                });
                if !moved {
                    break None;
                }
            };
            match broken {
                None => Ok(Schedule(times.map(Clocks))),
                Some(e) => {
                    let point = successors(Some(e.to), |&i| by[i])
                        .take(N)
                        .fold(e.to, |_, i| i);
                    Err(Error::Raster {
                        constraint: e.name,
                        point,
                        raster: self.rasters[point],
                    })
                }
            }
        };
        match self.slack {
            Slack::Idle => rastered(None),
            Slack::Fills(segment) => {
                let fill = |length| {
                    rastered(Some(Constraint {
                        lo: Some(Clocks(length)),
                        ..segment
                    }))
                };
                let (mut short, mut long) = (
                    -stn.d[segment.to][segment.from],
                    stn.d[segment.from][segment.to],
                );
                while short < long {
                    let length = long - (long - short) / 2;
                    match fill(length).is_ok() {
                        true => short = length,
                        false => long = length - 1,
                    }
                }
                fill(short)
            }
        }
    }
}
