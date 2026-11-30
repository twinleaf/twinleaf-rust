//! A streaming decimator that keeps the shape of a signal, for drawing many
//! samples as few points.
//!
//! The algorithm is FPCS, feature preserving compensated sampling, from Li,
//! Yang, and Chua, "FPCS", IEEE TVCG 2025. This is adapted from
//! <https://github.com/tmichela/fpcs> (MIT), `src/fpcs/fpcs_pure.py`.

use crate::{ColumnArray, ColumnOp, Continuity};

/// A streaming FPCS decimator over one column. It keeps each window's
/// extremes, and a plot of its output still shows the signal's peaks.
///
/// It reads the column in windows of [`ratio`](Self::ratio) samples. Each
/// window emits the earlier of its minimum and maximum and carries the later
/// one forward. A window whose samples and the point carried into it are one
/// number among NaNs emits that number and carries nothing. When consecutive windows keep the same kind of extreme, the
/// point carried forward is emitted between them, and a fast oscillation
/// keeps every extreme. A sample earlier than the last point emitted is
/// dropped.
///
/// A run of NaN samples is one gap. It reaches the output as one NaN, at the
/// time of the run's first sample and in time order, and two points of the
/// output have a NaN between them when the samples between them held one.
/// The output never holds two NaNs in a row, so a column of NaN costs a
/// window no more than a column of numbers does. A ratio of one passes every
/// sample through, each NaN among them.
///
/// Its output is `(time, value)` points in time order. The same column
/// decimates the same way however its batches split.
#[derive(Debug)]
pub struct Fpcs {
    ratio: usize,
    retention_seconds: f64,
    out: Vec<(f64, f64)>,

    // `None` until the window's first non-NaN sample.
    min_point: Option<(f64, f64)>,
    max_point: Option<(f64, f64)>,
    counter: usize,
    /// The first NaN of each gap not yet emitted, in time order, reinserted
    /// around the extremum when the window closes.
    pending_nans: Vec<(f64, f64)>,
    /// Whether the last sample was a NaN, whose gap has its NaN already.
    in_gap: bool,
    /// Extremum deferred by the previous close, awaiting possible compensation.
    potential_point: Option<(f64, f64)>,
    /// Kind the previous window retained (min = `true`), for compensation.
    previous_min_retained: Option<bool>,
}

impl Fpcs {
    /// Creates a decimator over windows of `ratio` samples. A `ratio` of zero
    /// or one passes every sample through.
    ///
    /// Output points more than `retention_seconds` older than the newest are
    /// dropped once they make up a quarter of the output. A
    /// `retention_seconds` that is not a positive, finite number keeps every
    /// point.
    pub fn new(ratio: usize, retention_seconds: f64) -> Self {
        Self {
            ratio: ratio.max(1),
            retention_seconds,
            out: Vec::new(),
            min_point: None,
            max_point: None,
            counter: 0,
            pending_nans: Vec::new(),
            in_gap: false,
            potential_point: None,
            previous_min_retained: None,
        }
    }

    /// Returns the number of samples per window.
    pub fn ratio(&self) -> usize {
        self.ratio
    }

    /// Sets the samples per window, with a minimum of one. Reset the
    /// decimator and replay the column after a change, as
    /// [`ColumnProcessor::invalidate`](crate::ColumnProcessor::invalidate)
    /// arranges.
    pub fn set_ratio(&mut self, ratio: usize) {
        self.ratio = ratio.max(1);
    }

    /// Returns how long output points are kept, in seconds before the newest.
    pub fn retention_seconds(&self) -> f64 {
        self.retention_seconds
    }

    /// Sets how long output points are kept, as [`new`](Self::new) takes it.
    /// A shorter retention drops the older points with the next samples, and
    /// a longer one keeps more from then on. Points already dropped do not
    /// come back.
    pub fn set_retention_seconds(&mut self, retention_seconds: f64) {
        self.retention_seconds = retention_seconds;
    }

    /// Removes every output point but the newest and returns them, oldest
    /// first, for a caller that keeps the output itself. The newest stays,
    /// so a sample earlier than it is still dropped, and leaves with a later
    /// call once a newer point is emitted.
    pub fn take_settled(&mut self) -> impl Iterator<Item = (f64, f64)> + '_ {
        let settled = self.out.len().saturating_sub(1);
        self.out.drain(..settled)
    }

    /// Returns the least and the greatest of the samples no window has
    /// closed over yet, the earlier first, or the one sample that is both.
    /// The extreme the last closed window carried forward counts among
    /// them. With the output, they bound every sample fed. No sample is
    /// above the greatest of the points within two windows of it, or below
    /// the least.
    pub fn pending(&self) -> impl Iterator<Item = (f64, f64)> {
        let (earlier, later) = match (self.min_point, self.max_point) {
            (Some(min), Some(max)) if min.0 < max.0 => (Some(min), Some(max)),
            (Some(min), Some(max)) if max.0 < min.0 => (Some(max), Some(min)),
            (one, _) => (one, None),
        };
        earlier.into_iter().chain(later)
    }

    /// Emits `p`, unless it is earlier than the last point emitted.
    fn push_out(&mut self, p: (f64, f64)) {
        if self.out.last().is_some_and(|&(t, _)| p.0 < t) {
            return;
        }
        self.out.push(p);
    }

    /// Emits `nan`, a gap's NaN, unless the last point emitted is a NaN,
    /// which is the same gap to a plot.
    fn push_gap(&mut self, nan: (f64, f64)) {
        if self.out.last().is_some_and(|last| last.1.is_nan()) {
            return;
        }
        self.push_out(nan);
    }

    fn add_point(&mut self, x: f64, y: f64) {
        if self.ratio == 1 {
            self.push_out((x, y));
            return;
        }

        if y.is_nan() {
            // A run of NaNs is one gap, which its first NaN stands for.
            if !self.in_gap {
                self.pending_nans.push((x, y));
                self.in_gap = true;
            }
            self.counter += 1;
            if self.counter >= self.ratio {
                self.close_window();
            }
            return;
        }
        self.in_gap = false;

        let Some(max_point) = self.max_point else {
            // Seed both extrema with the window's first non-NaN sample.
            self.min_point = Some((x, y));
            self.max_point = Some((x, y));
            self.counter += 1;
            return;
        };
        let min_point = self.min_point.expect("seeded together with max_point");

        self.counter += 1;
        if y >= max_point.1 {
            self.max_point = Some((x, y));
        } else if y < min_point.1 {
            self.min_point = Some((x, y));
        }

        if self.counter >= self.ratio {
            self.close_window();
        }
    }

    fn close_window(&mut self) {
        let (Some(min_point), Some(max_point)) = (self.min_point, self.max_point) else {
            // Only NaNs this window: flush them and keep waiting.
            let nans = std::mem::take(&mut self.pending_nans);
            for nan in nans {
                self.push_gap(nan);
            }
            self.counter = 0;
            return;
        };

        if min_point == max_point {
            // One number among NaNs, the window's own or the one carried
            // into it. It is emitted here, so nothing is carried on, and the
            // next window starts as the first did.
            self.emit_window_points(min_point);
            self.min_point = None;
            self.max_point = None;
            self.potential_point = None;
            self.previous_min_retained = None;
            self.counter = 0;
            return;
        }

        let (retained, deferred, min_retained) = if min_point.0 < max_point.0 {
            (min_point, max_point, true)
        } else {
            (max_point, min_point, false)
        };

        // Same kind retained twice: the deferred point predates this window
        // and would otherwise never surface, so emit it first.
        if self.previous_min_retained == Some(min_retained) {
            if let Some(pp) = self.potential_point {
                if pp != retained {
                    self.push_out(pp);
                }
            }
        }

        // `deferred` isn't emitted yet (it may surface later via compensation),
        // so hold back any NaN after its time to keep them ordered after it.
        let hold_at = self.pending_nans.partition_point(|p| p.0 <= deferred.0);
        let held = self.pending_nans.split_off(hold_at);
        self.emit_window_points(retained);
        self.pending_nans = held;

        self.potential_point = Some(deferred);
        self.min_point = Some(deferred);
        self.max_point = Some(deferred);
        self.previous_min_retained = Some(min_retained);
        self.counter = 0;
    }

    /// Emits the retained extremum among its window's NaNs, in time order.
    fn emit_window_points(&mut self, retained: (f64, f64)) {
        let nans = std::mem::take(&mut self.pending_nans);
        let insert_at = nans.partition_point(|p| p.0 <= retained.0);
        for &nan in &nans[..insert_at] {
            self.push_gap(nan);
        }
        self.push_out(retained);
        for &nan in &nans[insert_at..] {
            self.push_gap(nan);
        }
    }

    /// Drops the points older than the retention once they are a quarter of
    /// the output.
    fn prune_retention(&mut self) {
        if !self.retention_seconds.is_finite() || self.retention_seconds <= 0.0 {
            return;
        }
        let Some(&(newest_t, _)) = self.out.last() else {
            return;
        };
        let cutoff = newest_t - self.retention_seconds;
        let cut = self.out.partition_point(|&(t, _)| t < cutoff);
        if cut * 4 >= self.out.len() {
            self.out.drain(..cut);
        }
    }

    /// Consumes the next span of samples, their values already `f64`, as
    /// [`ColumnOp::update_batch`] does a column's.
    pub(crate) fn update_f64(&mut self, timestamps: &[f64], values: &[f64]) {
        for (&t, &v) in timestamps.iter().zip(values) {
            self.add_point(t, v);
        }
        self.prune_retention();
    }
}

impl ColumnOp for Fpcs {
    type Output = Vec<(f64, f64)>;

    /// A plot shows the gaps between the runs of samples it draws, so the
    /// decimator keeps its output across them.
    fn continuity(&self) -> Continuity {
        Continuity::Monotonic
    }

    fn reset(&mut self) {
        self.out.clear();
        self.min_point = None;
        self.max_point = None;
        self.counter = 0;
        self.pending_nans.clear();
        self.in_gap = false;
        self.potential_point = None;
        self.previous_min_retained = None;
    }

    fn update_batch(&mut self, timestamps: &[f64], values: &ColumnArray) {
        self.update_f64(timestamps, &values.to_f64());
    }

    fn output(&self) -> &Self::Output {
        &self.out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// Feed one span of `f64` samples.
    fn push(op: &mut Fpcs, ts: &[f64], vals: &[f64]) {
        op.update_batch(ts, &ColumnArray::F64(vals.to_vec().into()));
    }

    fn is_monotonic(out: &[(f64, f64)]) -> bool {
        out.windows(2).all(|w| w[1].0 >= w[0].0)
    }

    /// Point equality treating NaN values as equal, for output containing NaNs.
    fn points_eq(a: &[(f64, f64)], b: &[(f64, f64)]) -> bool {
        a.len() == b.len()
            && a.iter().zip(b.iter()).all(|(&(t1, v1), &(t2, v2))| {
                t1 == t2 && (v1 == v2 || (v1.is_nan() && v2.is_nan()))
            })
    }

    #[test]
    fn streaming_matches_batch_across_chunkings() {
        let n = 500;
        let ts: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let vals: Vec<f64> = (0..n)
            .map(|i| ((i as f64) * 0.31).sin() * 10.0 + (i % 13) as f64)
            .collect();

        let mut batch = Fpcs::new(7, 1e9);
        push(&mut batch, &ts, &vals);
        let expected = batch.output().clone();
        assert!(!expected.is_empty());

        for chunk_size in [1, 2, 3, 5, 7, 16, 64, 500] {
            let mut streamed = Fpcs::new(7, 1e9);
            for (tc, vc) in ts.chunks(chunk_size).zip(vals.chunks(chunk_size)) {
                push(&mut streamed, tc, vc);
            }
            assert_eq!(
                streamed.output(),
                &expected,
                "chunk_size={chunk_size} diverged from single-chunk batch"
            );
        }
    }

    #[test]
    fn streaming_matches_batch_across_every_span_split() {
        let n = 40;
        let ts: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let vals: Vec<f64> = (0..n).map(|i| ((i as f64) * 0.9).sin() * 5.0).collect();

        let mut batch = Fpcs::new(4, 1e9);
        push(&mut batch, &ts, &vals);
        let expected = batch.output().clone();

        for split in 1..n {
            let mut streamed = Fpcs::new(4, 1e9);
            push(&mut streamed, &ts[..split], &vals[..split]);
            push(&mut streamed, &ts[split..], &vals[split..]);
            assert_eq!(streamed.output(), &expected, "split={split} diverged");
        }
    }

    /// Streaming matches one batch with NaNs interleaved, which guards the
    /// logic that holds NaNs back.
    #[test]
    fn streaming_matches_batch_with_nans_across_chunkings() {
        let n = 600;
        let ts: Vec<f64> = (0..n).map(|i| i as f64 * 0.5).collect();
        let vals: Vec<f64> = (0..n)
            .map(|i| {
                if i % 11 == 0 {
                    f64::NAN
                } else {
                    ((i as f64) * 0.17).sin() * 20.0 - (i % 9) as f64
                }
            })
            .collect();

        for ratio in [2, 3, 5, 9] {
            let mut batch = Fpcs::new(ratio, 1e9);
            push(&mut batch, &ts, &vals);
            let expected = batch.output().clone();
            assert!(is_monotonic(&expected));

            for chunk_size in [1, 4, 11, 13, 37, 600] {
                let mut streamed = Fpcs::new(ratio, 1e9);
                for (tc, vc) in ts.chunks(chunk_size).zip(vals.chunks(chunk_size)) {
                    push(&mut streamed, tc, vc);
                }
                assert!(
                    points_eq(streamed.output(), &expected),
                    "ratio={ratio} chunk_size={chunk_size} diverged: {:?} vs {:?}",
                    streamed.output(),
                    expected
                );
            }
        }
    }

    /// Two windows of two that each keep their minimum emit the first one's
    /// deferred maximum between them. The first, -1 at t0 and 100 at t1, keeps
    /// its minimum at t0 and defers the maximum at t1. The second, -20 at t2
    /// and 150 at t3, keeps its minimum at t2 again, so 100 goes between them.
    #[test]
    fn compensation_emits_deferred_extremum_between_same_kind_windows() {
        let ts = vec![0.0, 1.0, 2.0, 3.0];
        let vals = vec![-1.0, 100.0, -20.0, 150.0];
        let mut op = Fpcs::new(2, 1e9);
        push(&mut op, &ts, &vals);

        let out = op.output().clone();
        let pos = |p: (f64, f64)| {
            out.iter()
                .position(|&q| q == p)
                .unwrap_or_else(|| panic!("expected point {:?} in output {:?}", p, out))
        };

        let min_a = pos((0.0, -1.0));
        let deferred_max = pos((1.0, 100.0));
        let min_b = pos((2.0, -20.0));
        assert!(
            min_a < deferred_max && deferred_max < min_b,
            "compensation ordering violated: {:?}",
            out
        );
    }

    /// A NaN reaches the output as a gap. The tests of streaming against one
    /// batch cannot catch this, since both sides run the same code.
    #[test]
    fn nan_emitted_as_gap_with_decimation() {
        let ts = vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0];
        let vals = vec![1.0, f64::NAN, 3.0, -5.0, 2.0, 9.0];
        let mut op = Fpcs::new(3, 1e9);
        push(&mut op, &ts, &vals);
        assert!(op.output().iter().any(|&(t, v)| t == 1.0 && v.is_nan()));
        assert!(is_monotonic(op.output()));
    }

    /// Samples at times 0, 1, 2 and on, each a number or a NaN, in runs.
    fn runs_of_samples() -> impl Strategy<Value = Vec<f64>> {
        let run = (any::<bool>(), 1usize..40, -100i32..100);
        proptest::collection::vec(run, 1..30).prop_map(|runs| {
            let mut values = Vec::new();
            for (gap, len, base) in runs {
                for i in 0..len {
                    let wave = ((values.len() * 7 + i * 13) % 23) as f64;
                    values.push(if gap { f64::NAN } else { base as f64 + wave });
                }
            }
            values
        })
    }

    proptest! {
        /// A plot of the output breaks where the samples do. Every point is
        /// a sample. Two numbers next to each other in the output have no
        /// NaN among the samples between them, and two with a NaN between
        /// them have one, which is the first of its run. No two NaNs are
        /// next to each other, so the NaNs are no more than the numbers and
        /// one.
        #[test]
        fn the_output_breaks_where_the_samples_do(
            values in runs_of_samples(),
            ratio in 2usize..40,
            chunk in 1usize..50,
        ) {
            let ts: Vec<f64> = (0..values.len()).map(|i| i as f64).collect();
            let mut op = Fpcs::new(ratio, 0.0);
            for (tc, vc) in ts.chunks(chunk).zip(values.chunks(chunk)) {
                push(&mut op, tc, vc);
            }
            let out = op.output().clone();
            prop_assert!(out.windows(2).all(|pair| pair[0].0 < pair[1].0));
            let sample = |t: f64| values[t as usize];
            for &(t, v) in &out {
                prop_assert!(v == sample(t) || (v.is_nan() && sample(t).is_nan()), "{t} is no sample");
                // A gap's NaN is the first of its run.
                prop_assert!(!v.is_nan() || t == 0.0 || !sample(t - 1.0).is_nan(), "{t} is inside a run");
            }
            let gap_between = |from: f64, to: f64| ((from as usize + 1)..(to as usize)).any(|i| values[i].is_nan());
            for pair in out.windows(2) {
                prop_assert!(!(pair[0].1.is_nan() && pair[1].1.is_nan()), "two NaNs at {} and {}", pair[0].0, pair[1].0);
                if !pair[0].1.is_nan() && !pair[1].1.is_nan() {
                    prop_assert!(!gap_between(pair[0].0, pair[1].0), "a gap is lost between {} and {}", pair[0].0, pair[1].0);
                }
            }
            for three in out.windows(3) {
                if !three[0].1.is_nan() && three[1].1.is_nan() && !three[2].1.is_nan() {
                    prop_assert!(three[0].0 < three[1].0 && three[1].0 < three[2].0);
                }
            }
            let nans = out.iter().filter(|point| point.1.is_nan()).count();
            prop_assert!(nans <= out.len() - nans + 1);
        }

        /// What a column of NaN leaves in a decimator does not grow with the
        /// column. However many samples it reads, it holds one NaN, the
        /// first.
        #[test]
        fn a_column_of_nan_is_one_point(rows in 1usize..5000, ratio in 2usize..2000) {
            let ts: Vec<f64> = (0..rows).map(|i| i as f64).collect();
            let mut op = Fpcs::new(ratio, 0.0);
            push(&mut op, &ts, &vec![f64::NAN; rows]);
            prop_assert!(op.pending_nans.len() + op.output().len() == 1);
            prop_assert!(op.pending_nans.iter().chain(op.output()).all(|point| point.0 == 0.0));
        }
    }

    #[test]
    fn reset_clears_all_state() {
        let ts: Vec<f64> = (0..20).map(|i| i as f64).collect();
        let vals: Vec<f64> = (0..20).map(|i| i as f64 * 2.0).collect();
        let mut op = Fpcs::new(3, 1e9);
        push(&mut op, &ts, &vals);
        assert!(!op.output().is_empty());

        op.reset();
        assert!(op.output().is_empty());

        // No residual state leaks into the next run.
        push(&mut op, &ts, &vals);
        assert!(!op.output().is_empty());
    }

    #[test]
    fn backward_time_jump_is_dropped() {
        let ts = vec![0.0, 1.0, 2.0, -30.0, 3.0, 4.0];
        let vals = vec![10.0, 11.0, 12.0, 99.0, 13.0, 14.0];
        let mut op = Fpcs::new(1, 1e9);
        push(&mut op, &ts, &vals);

        assert!(is_monotonic(op.output()));
        assert_eq!(
            op.output(),
            &[
                (0.0, 10.0),
                (1.0, 11.0),
                (2.0, 12.0),
                (3.0, 13.0),
                (4.0, 14.0)
            ]
        );
    }

    /// The points taken as they settle, then the one left, are the output of
    /// a decimator nothing was taken from, and a sample earlier than the
    /// newest point is dropped though the points before it were taken.
    #[test]
    fn taking_settled_points_leaves_the_output_as_it_would_be() {
        let ts: Vec<f64> = (0..200)
            .map(|i| if i == 119 { -30.0 } else { i as f64 })
            .collect();
        let vals: Vec<f64> = (0..200)
            .map(|i| {
                if i == 119 {
                    100.0
                } else {
                    ((i as f64) * 0.9).sin() * 5.0
                }
            })
            .collect();
        for ratio in [1, 3, 8] {
            let mut whole = Fpcs::new(ratio, 0.0);
            push(&mut whole, &ts, &vals);
            let mut taken = Vec::new();
            let mut op = Fpcs::new(ratio, 0.0);
            for (tc, vc) in ts.chunks(7).zip(vals.chunks(7)) {
                push(&mut op, tc, vc);
                taken.extend(op.take_settled());
                assert!(op.output().len() <= 1);
            }
            taken.extend(op.output());
            assert_eq!(&taken, whole.output(), "ratio={ratio}");
        }
    }

    /// Whenever the samples stop, each of them has a point at least as high
    /// and one at least as low within two windows of it, among the output
    /// and the pending extremes.
    #[test]
    fn the_output_and_the_pending_extremes_bound_every_sample() {
        let value = |i: usize| {
            let noise = (i.wrapping_mul(2_654_435_761) >> 7) % 1000;
            ((i as f64) * 0.05).sin() * 300.0 + noise as f64
        };
        for ratio in [2, 5, 16] {
            let mut op = Fpcs::new(ratio, 0.0);
            for n in 0..400 {
                push(&mut op, &[n as f64], &[value(n)]);
                let points: Vec<(f64, f64)> =
                    op.output().iter().copied().chain(op.pending()).collect();
                assert!(points.windows(2).all(|pair| pair[0].0 < pair[1].0));
                for i in 0..=n {
                    let near = |p: &&(f64, f64)| (p.0 - i as f64).abs() < (2 * ratio) as f64;
                    let high = points
                        .iter()
                        .filter(near)
                        .map(|p| p.1)
                        .fold(f64::MIN, f64::max);
                    let low = points
                        .iter()
                        .filter(near)
                        .map(|p| p.1)
                        .fold(f64::MAX, f64::min);
                    assert!(
                        low <= value(i) && value(i) <= high,
                        "ratio={ratio} sample {i} of {n}"
                    );
                }
            }
        }
    }

    #[test]
    fn retention_prunes_old_points() {
        let mut op = Fpcs::new(1, 5.0);
        let ts: Vec<f64> = (0..100).map(|i| i as f64).collect();
        let vals: Vec<f64> = vec![0.0; 100];
        push(&mut op, &ts, &vals);

        let out = op.output();
        let newest = out.last().unwrap().0;
        assert!(out.len() < 100, "expected pruning to shrink the buffer");
        assert!(out.iter().all(|&(t, _)| t >= newest - 5.0));
    }
}
