//! A history and its buffer, taken through any steps beside a plain list of
//! every row pushed.
//!
//! The list knows no chunk, no level and no shared copy. A [`Kept`] says
//! which of its rows a buffer keeps, and the history's buffer, the copy it
//! holds and a frozen one are each held to theirs by the laws of [`List`].

use super::*;
use crate::fixtures;
use crate::model::sample::{BatchContext, ColumnData, SampleBatchBuilder, SampleRow};
use crate::ops::{Point, BLOCK, FINE, FINEST};
use crate::proto::{DeviceRoute, SampleNumber, SegmentId, SessionId, StreamId};
use crate::store::buffer::CHUNK_BYTES;
use crate::{Change, ColumnArray, ColumnOp, Continuity, RunStart};
use proptest::prelude::*;
use std::collections::BTreeSet;
use std::sync::Mutex;

/// When the time of each stream starts. A time of the first is a Unix time,
/// whose last place is 2.4e-7 s.
const STARTS: [u32; 3] = [1_700_000_000, 0, 5_000];
/// The columns of a stream, the last only in its wide schema, and the float
/// column it always has.
const COLUMNS: [DataType; 3] = [DataType::U16, DataType::F32, DataType::F64];
const FLOAT: u8 = 1;

/// A step by its name, the stream it is on, and numbers that say how far and
/// how much.
type Step = (&'static str, usize, f64, f64, u32);
/// The steps, each as likely as it is listed.
const STEPS: &str = "push push push push push push push push push push push push push push \
    read read read read read read read read retain retain catch-up catch-up hold hold \
    trim trim forget release freeze";

/// The change each of the first turns of a stream names. Those before `RATE`
/// open a run, the first two with time started again, and those before
/// `ROLLOVER` leave a gap.
fn changes() -> [Change; 7] {
    let (old, new) = (SessionId::new(1), SessionId::new(2));
    let (old_id, new_id) = (SegmentId::new(0), SegmentId::new(1));
    let (old_rate, new_rate) = (100.0, 250.0);
    [
        Change::Initial,
        Change::TimeBackward { gap_seconds: 1.0 },
        Change::SessionChanged { old, new },
        Change::TimeRefSessionChanged { old, new },
        Change::RateChanged { old_rate, new_rate },
        Change::Restarted { old_id, new_id },
        Change::SegmentRollover { old_id, new_id },
    ]
}
const RATE: usize = 4;
const ROLLOVER: usize = 6;
/// The turns that name nothing, but whose batch has another schema or a newer
/// generation. A later turn has neither.
const SCHEMA: usize = 7;
const UNSAID: usize = 8;

/// The steps and cases some run has met.
static MET: Mutex<BTreeSet<&str>> = Mutex::new(BTreeSet::new());

fn met(when: bool, what: &'static str) {
    if when {
        MET.lock().unwrap().insert(what);
    }
}

/// A row of the list, by its batch and its place in it.
type At = (usize, usize);

/// A run of the list, its rows and gaps whatever a buffer keeps of them.
struct Past {
    stream: usize,
    began: RunStart,
    rows: Vec<At>,
    gaps: Vec<Gap>,
    row_bytes: usize,
}

/// Some rows of a run of the list, and whether an age or a capacity cut them
/// last, maybe within a chunk.
#[derive(Clone, Copy)]
struct Part {
    run: usize,
    from: usize,
    to: usize,
    cut: bool,
}

/// What a buffer keeps of each stream of the list.
#[derive(Clone, Default)]
struct Kept {
    parts: [Option<Part>; STARTS.len()],
    lost: [Lost; STARTS.len()],
}

impl Kept {
    /// The first row it keeps of `run`, or the greatest number for none.
    fn from(&self, run: usize) -> usize {
        let mut parts = self.parts.iter().flatten();
        (parts.find(|part| part.run == run)).map_or(usize::MAX, |part| part.from)
    }
}

/// Every batch pushed, as of the run that took it, and the runs they make,
/// of which a buffer keeps at most `capacity` rows of a stream.
#[derive(Default)]
struct List {
    batches: Vec<SampleBatch>,
    runs: Vec<Past>,
    capacity: usize,
}

fn key(stream: usize) -> StreamKey {
    let route = DeviceRoute::from_hops(&[7][..stream / 2]).unwrap();
    StreamKey::new(route, StreamId::new(1 + stream as u8 % 2))
}

fn column(stream: usize, index: u8) -> ColumnKey {
    let key = key(stream);
    ColumnKey::new(key.route, key.stream_id, ColumnId::new(index))
}

/// A row and what its batch says of it, a boundary being of the first row.
fn plain(batch: &SampleBatch, at: usize) -> impl PartialEq + '_ {
    let row = batch.row(at).unwrap();
    let boundary = batch.boundary().filter(|_| at == 0);
    let segment = batch.metadata().segment_record();
    let values = [0, 1, 2].map(|id| row.value(ColumnId::new(id)));
    let said = (batch.run(), batch.generations(), segment, boundary);
    (said, row.timestamp_end(), row.sample_number(), values)
}

impl List {
    /// How many rows, of `row_bytes` each, fill a chunk.
    fn chunk(&self, row_bytes: usize) -> usize {
        [256, CHUNK_BYTES / row_bytes][usize::from(self.capacity > 4096)]
    }

    fn rows(&self, part: &Part) -> &[At] {
        &self.runs[part.run].rows[part.from..part.to]
    }

    fn row(&self, &(batch, at): &At) -> SampleRow<'_> {
        self.batches[batch].row(at).unwrap()
    }

    fn time(&self, at: &At) -> f64 {
        self.row(at).timestamp_end()
    }

    fn point(&self, at: &At, column: u8) -> Option<Point> {
        let value = self.row(at).value(ColumnId::new(column))?;
        Some((self.time(at), value.try_as_f64()?))
    }

    /// The first and last times of a stream's rows.
    fn ends(&self, part: &Option<Part>) -> Option<(f64, f64)> {
        let rows = self.rows(part.as_ref()?);
        Some((self.time(rows.first()?), self.time(rows.last()?)))
    }

    /// The gaps between two rows of `part`.
    fn gaps<'a>(&'a self, part: &'a Part) -> impl Iterator<Item = &'a Gap> {
        let within = |gap: &&Gap| part.from < gap.row as usize && (gap.row as usize) < part.to;
        self.runs[part.run].gaps.iter().filter(within)
    }

    /// The rows of `part` within `t0..=t1`.
    fn within(&self, part: &Part, t0: f64, t1: f64) -> Part {
        let rows = self.rows(part);
        let from = part.from + rows.partition_point(|at| self.time(at) < t0);
        let to = part.from + rows.partition_point(|at| self.time(at) <= t1);
        Part { from, to, ..*part }
    }

    /// A read returns the rows of its range, once, in order, as they were
    /// pushed, and a batch begins at each boundary.
    fn reads(&self, batches: &[SampleBatch], parts: &[Part]) {
        let read = |batch| (0..SampleBatch::len(batch)).map(move |at| plain(batch, at));
        let rows = parts.iter().flat_map(|part| self.rows(part));
        let rows = rows.map(|&(batch, at)| plain(&self.batches[batch], at));
        assert!(batches.iter().flat_map(read).eq(rows));
    }

    /// Rows more than `age` older than a stream's newest go, and those past
    /// the capacity.
    fn cut(&self, kept: &mut Kept, age: Option<f64>) {
        for part in kept.parts.iter_mut().flatten() {
            let rows = self.rows(part);
            let since = rows.last().zip(age).map(|(at, age)| self.time(at) - age);
            let old = rows.partition_point(|at| since.is_some_and(|since| self.time(at) < since));
            let over = rows.len().saturating_sub(self.capacity);
            met(old > over, "rows go by age");
            met(over > old, "rows go by count");
            part.from += old.max(over);
            part.cut |= old.max(over) > 0;
        }
    }

    /// Over `room` bytes whole chunks go, the one that arrived first going
    /// first, and no more of them than must, so `real` takes `now`. The rows
    /// a buffer still gathers for a chunk stay, as do those of a copy that
    /// the buffer beside it, which keeps `live`, has.
    fn let_go(&self, real: &Buffer, kept: &mut Kept, now: usize, room: usize, live: Option<&Kept>) {
        let (mut last, mut gone, mut stay) = (0, Vec::new(), Vec::new());
        for part in kept.parts.iter_mut().flatten() {
            let past = &self.runs[part.run];
            let size = self.chunk(past.row_bytes);
            let beside = live.map_or(usize::MAX, |live| live.from(part.run));
            let run = real.run(&key(past.stream)).unwrap();
            let from = run.retained_rows().start as usize;
            assert!(part.from <= from && from <= beside.max(part.from));
            let went = &past.rows[part.from..from];
            let batch = went.iter().filter(|at| at.0 == went[went.len() - 1].0);
            let chunk = (size - 1 + batch.count()).min(went.len());
            last = last.max(chunk * past.row_bytes);
            gone.extend(went.first().filter(|_| !part.cut));
            let joins = |at: &&At| self.batches[at.0].boundary().is_none();
            let newest = past.rows.iter().rev().take(size).take_while(joins).count();
            let gathers = live.is_none() && newest < size && !part.cut;
            assert!(went.is_empty() || !gathers || from + newest <= part.to);
            let chunks = run.rows(0..u64::MAX);
            let whole = chunks.len() > 1 || part.to - from >= size;
            if whole && from + chunks[0].len() <= beside {
                stay.push(&past.rows[from]);
            }
            part.cut &= went.is_empty();
            part.from = from;
        }
        assert!(last == 0 || now + last > room);
        assert!(now <= room || stay.is_empty());
        met(gone.len() * stay.len() > 1, "a later chunk stays");
        assert!(gone.iter().max() < stay.iter().min() || stay.is_empty());
    }

    /// A buffer says of each stream what the list says of the rows it keeps,
    /// why the run began, its gaps with the times on either side of each,
    /// and its losses, whatever went since. A copy costs its chunks of which
    /// the history's buffer, which keeps `live`, has let every row go. Its
    /// last may be of rows the buffer went on to add to, and costs nothing
    /// until all of those go.
    fn agrees(&self, real: &Buffer, kept: &Kept, live: &Kept, cost: usize) {
        let (mut bytes, mut least, mut most) = (0, 0, 0);
        for (stream, part) in kept.parts.iter().enumerate() {
            let (key, lost) = (key(stream), kept.lost[stream]);
            let listed = real.losses().find(|(of, _)| **of == key);
            assert_eq!(listed.map_or(Lost::default(), |(_, lost)| lost), lost);
            assert_eq!(real.lost(&key), lost);
            assert_eq!(real.stream_keys().any(|of| *of == key), part.is_some());
            let latest = real.latest_row(&key);
            let Some(run) = real.run(&key) else {
                assert!(part.is_none() && latest.is_none());
                continue;
            };
            let ends = run.first_timestamp().zip(run.last_timestamp());
            assert_eq!(ends, self.ends(part));
            let part = part.unwrap();
            let past = &self.runs[part.run];
            assert_eq!(run.retained_rows(), part.from as u64..part.to as u64);
            let from = part.from.max(part.to - 1);
            self.reads(latest.as_slice(), &[Part { from, ..part }]);
            let number = latest.map(|batch| batch.sample_numbers()[0]);
            assert_eq!(run.last_sample_number(), number);
            assert_eq!(run.began(), &past.began);
            let [first, last] = [0, part.to - 1].map(|at| &self.batches[past.rows[at].0]);
            assert_eq!(Some(run.ordinal()), first.run());
            assert_eq!(run.generations(), first.generations());
            assert_eq!(run.latest_generations(), last.generations());
            assert!(run.metadata().segment_record() == last.metadata().segment_record());
            assert_eq!(run.metadata().schema(), last.schema());
            let kept = |gap: &&Gap| run.retained_rows().contains(&gap.row);
            assert!(run.boundaries().eq(past.gaps.iter().filter(kept)));
            assert_eq!(run.row_bytes(), past.row_bytes);
            assert_eq!(run.bytes(), (part.to - part.from) * past.row_bytes);
            bytes += run.bytes();
            let (from, mut at) = (live.from(part.run), part.from);
            for chunk in run.rows(0..u64::MAX) {
                at += chunk.len();
                let gone = chunk.len() * past.row_bytes * usize::from(at <= from);
                let shared = at == part.to && from < usize::MAX;
                most += gone;
                least += if shared { 0 } else { gone };
            }
        }
        assert_eq!(real.bytes(), bytes);
        assert!(least <= cost && cost <= most);
        met(least > 0, "a copy costs");
    }

    /// An op fed a read is of the rows since the last break. Time turning
    /// back is one for any op, a gap or another run only for one that is not
    /// fed `across` them. Rows that both the copy and the buffer have let go,
    /// between the copy's part and the buffer's, are named by no batch and
    /// are no break.
    fn feeds(&self, batches: &[SampleBatch], parts: &[Part]) {
        let rows: Vec<&At> = parts.iter().flat_map(|part| self.rows(part)).collect();
        for across in [false, true] {
            let goes_on = |before: &&At, at: &&At| {
                let (old, new) = (&self.batches[before.0], &self.batches[at.0]);
                let of = |batch: &SampleBatch| (batch.generations().stream, batch.run());
                let boundary = new.boundary().filter(|_| at.1 == 0);
                let turns = boundary.is_some_and(|of| !of.is_monotonic());
                let gap = boundary.is_some_and(|of| !of.is_continuous());
                let whole = !gap && of(old) == of(new);
                self.time(before) <= self.time(at) && !turns && (across || whole)
            };
            let rows = rows.chunk_by(goes_on).next_back().unwrap_or(&[]);
            let mut op = Collect(across, Vec::new());
            let (fed, covered) = op.feed_rows(batches, ColumnId::new(FLOAT));
            let points = rows.iter().filter_map(|at| self.point(at, FLOAT));
            assert!(fed.iter().copied().eq(points));
            let ends = rows.first().zip(rows.last());
            let want = ends.map(|(first, last)| (rows.len(), self.time(first), self.time(last)));
            assert_eq!(covered.map(|of| (of.rows, of.first, of.last)), want);
        }
    }

    /// A stretch of a window shows its rows, its first and last among them
    /// and a point as high and one as low as each row within two points'
    /// rows of it, cut where a gap lies between two points. It costs by the
    /// `points` asked for, and by its rows when each point stands for few.
    fn shows(&self, stretch: &Stretch, part: &Part, index: u8, ratio: usize, points: usize) {
        let (pieces, cost, rows) = (stretch.points(), stretch.cost(), self.rows(part).iter());
        let rows: Vec<Point> = rows.filter_map(|at| self.point(at, index)).collect();
        if rows.is_empty() {
            return assert!(pieces.is_empty());
        }
        met(ratio >= FINEST, "a window reads a level");
        let most = [4 * points + 6, rows.len()][usize::from(ratio < FINEST)];
        assert!(cost <= most && (ratio >= FINEST || cost == most));
        let place = |point: &Point| rows.binary_search_by(|row| row.partial_cmp(point).unwrap());
        let shown = pieces.iter().flatten().map(|point| place(point).unwrap());
        let shown: Vec<usize> = shown.collect();
        assert!(shown.is_sorted_by(|a, b| a < b) && (ratio > 1 || shown.len() == rows.len()));
        assert!(shown[0] == 0 && shown.last() == Some(&(rows.len() - 1)));
        let gaps = self.gaps(part).map(|gap| gap.row as usize - part.from);
        let edges: Vec<usize> = [0].into_iter().chain(gaps).chain([rows.len()]).collect();
        let whole = shown.chunk_by(|&a, &b| !edges.iter().any(|&gap| a < gap && gap <= b));
        assert!(pieces.iter().map(Vec::len).eq(whole.map(<[usize]>::len)));
        let reach = 2 * ratio;
        for piece in edges.windows(2) {
            for row in piece[0] + reach..piece[1].saturating_sub(reach) {
                let near = &shown[shown.partition_point(|at| at + reach <= row)..];
                let near = near.iter().take_while(|&&at| at < row + reach);
                let mut near = near.map(|&at| rows[at].1 - rows[row].1);
                assert!(near.clone().any(|above| above >= 0.0) && near.any(|above| above <= 0.0));
            }
        }
    }

    /// The levels before `first` hold no point. Each other is of the rows as
    /// far as the newest, but for those of its next three points, and of its
    /// full blocks only the newest may be all of rows let go.
    fn levels(&self, levels: Option<&[Level]>, first: usize, part: &Option<Part>) {
        if let (Some(part), Some((oldest, _))) = (part, self.ends(part)) {
            let (fine, levels) = levels.unwrap().split_at(first);
            assert!(fine.iter().all(|level| level.len() == 0));
            for (k, level) in levels.iter().enumerate() {
                let (points, newest) = level.emitted();
                met(points > level.len() as u64, "a block goes");
                let after = self.within(part, newest, f64::MAX);
                assert!(after.to - after.from <= 3 << (first + k));
                let older = level.between(f64::MIN, oldest);
                let older = older.iter().map(|slice| slice.points().len());
                assert!(older.sum::<usize>() <= BLOCK || level.blocks() < 2);
            }
        }
    }
}

/// An op that keeps the points fed since it was reset, and whether it is fed
/// across gaps.
struct Collect(bool, Vec<Point>);

impl ColumnOp for Collect {
    type Output = Vec<Point>;
    fn continuity(&self) -> Continuity {
        [Continuity::Continuous, Continuity::Monotonic][usize::from(self.0)]
    }
    fn reset(&mut self) {
        self.1.clear();
    }
    fn update_batch(&mut self, times: &[f64], values: &ColumnArray) {
        let values = values.to_f64();
        (self.1).extend(times.iter().copied().zip(values.iter().copied()));
    }
    fn output(&self) -> &Vec<Point> {
        &self.1
    }
}

/// A history beside the list, with what its buffer, the copy it holds and a
/// frozen copy of the buffer keep, and an op of each stream that follows the
/// buffer and is fed no gap.
struct World {
    list: List,
    history: History,
    live: Kept,
    held: Option<Kept>,
    copy: Option<(Buffer, Kept)>,
    ops: [ColumnProcessor<Collect>; STARTS.len()],
}

impl World {
    fn take(&mut self, (step, stream, x, y, n): Step) {
        met(true, step);
        let chunk = self.list.chunk(20) as f64;
        let bytes = |chunks: f64| (chunks * chunk * 20.0) as usize;
        let (buffer, live) = (&self.history.buffer, &self.live);
        match step {
            "push" => {
                let rows = [0.0, x / 10.0, 3.0 * x, 3.0 * x][n as usize % 4] * chunk;
                let lost = [0, 0, 0, n / 16 * 9][n as usize / 4 % 4];
                self.push(stream, rows.ceil() as u32, (y * 32.0) as usize, lost);
            }
            "forget" => {
                let had = self.live.parts[stream].take().is_some();
                assert_eq!(self.history.forget(&key(stream)), had);
                assert!(self.history.levels(&column(stream, FLOAT)).is_none());
            }
            "retain" => {
                // An age may end within the stream's last gap.
                let (part, some) = (live.parts[stream], Some((10.0 * x * chunk / 100.0).round()));
                let gap = part.and_then(|part| self.list.runs[part.run].gaps.last());
                let gap = gap.zip(self.list.ends(&part));
                let gap = gap.map(|(gap, ends)| ends.1 - (gap.before + gap.after) / 2.0);
                let age = [None, gap, some, some][n as usize % 4];
                let (some, now) = (Some(bytes(12.0 * y)), Some(self.history.bytes()));
                let budget = [None, now, some, some][n as usize / 4 % 4];
                self.history.set_retention(age, budget);
                assert_eq!(self.history.max_age(), age);
                assert_eq!(self.history.budget(), budget);
            }
            "catch-up" => self.catch_up(),
            "hold" => {
                self.history.hold();
                self.held = Some(live.clone());
            }
            "release" => {
                self.history.release();
                self.held = None;
            }
            "freeze" => self.copy = Some((buffer.frozen(), live.clone())),
            "trim" => {
                if let Some((copy, kept)) = &mut self.copy {
                    // To a budget of its own, or to what it costs beside the buffer.
                    let (none, own) = (Kept::default(), usize::from(n % 4 == 0));
                    let room = [bytes(6.0 * x), copy.bytes_not_in(buffer)][n as usize / 4 % 2];
                    copy.set_budget([None, Some(room)][own]);
                    let left = copy.trim_not_in(buffer, [room, usize::MAX][own]);
                    let left = [left, copy.bytes()][own];
                    assert!(left <= room);
                    let live = Some([live, &none][own]);
                    self.list.let_go(copy, kept, left, room, live);
                }
            }
            _ => self.read(stream, x, y, n as usize),
        }
        self.check(step == "push" || step == "retain");
    }

    /// Pushes `rows` rows after `lost`, as `turn` says, and lists them. A
    /// stream's first batch says it is the first, and values are under 256.
    fn push(&mut self, stream: usize, rows: u32, turn: usize, lost: u32) {
        let (key, list, part) = (key(stream), &mut self.list, &mut self.live.parts[stream]);
        let id = key.stream_id.value();
        let old = list.batches.iter().rfind(|batch| batch.stream_key() == key);
        let turn = if old.is_none() { 0 } else { turn };
        let old = old.cloned();
        let old = old.unwrap_or_else(|| fixtures::batch(id, &[], 0, &[]));
        let lost = if turn == UNSAID { 0 } else { lost };
        let mut segment = old.metadata().segment().fields();
        let mut number = old.sample_numbers().last().map_or(0, |n| n.value() + 1) + lost;
        if turn <= ROLLOVER {
            // Seconds pass before a segment but one that rolls over.
            let after = 5 * u32::from(turn < ROLLOVER) + 1;
            let newest = old.timestamps().last().filter(|_| turn > 1);
            segment.segment_id = SegmentId::new(1 - segment.segment_id.value());
            segment.start_time = newest.map_or(STARTS[stream], |time| *time as u32 + after);
            segment.sampling_rate = [100, 250][turn / RATE % 2];
            number = 0;
        }
        let wide = usize::from((old.columns().len() > 2) ^ (turn == SCHEMA || turn == 0));
        let record = |(index, of): (u8, &DataType)| fixtures::column(id, index, *of);
        let columns: Vec<_> = (0..).zip(&COLUMNS[..2 + wide]).map(record).collect();
        let (of, device) = (fixtures::stream(id), fixtures::device());
        // A receiver's queue drops rows and moves no generation on.
        let moves = turn < ROLLOVER || turn == SCHEMA || turn == UNSAID || lost % 2 > 0;
        let mut generations = old.generations();
        generations.stream += u32::from(moves);
        let [all, link, proxy, dropped] = [lost, lost / 2, lost / 4, lost / 8].map(u64::from);
        let loss = (lost > 0).then(|| fixtures::loss(all, None, 1, dropped, link, proxy));
        let total = &mut self.live.lost[stream];
        loss.iter().for_each(|loss| total.add(loss));
        let named = turn <= ROLLOVER || lost > 0;
        let boundary = named.then(|| fixtures::boundary(changes().get(turn).cloned(), loss));
        let context = BatchContext {
            metadata: fixtures::metadata(key.route, device, of, segment, &columns),
            boundary: boundary.clone(),
            generations,
        };
        let mut batch = SampleBatchBuilder::new(context, rows as usize);
        for number in number..number + rows {
            let hash = f64::from((number.wrapping_mul(2_654_435_761) >> 8) % 251);
            let values = (0..columns.len()).map(|at| ColumnData::F64(hash + at as f64));
            batch.push_row(SampleNumber::new(number), values);
        }
        let batch = batch.finish();

        let floats = (1..columns.len() as u8).map(|index| column(stream, index));
        let new = floats.filter(|key| rows > 0 && self.history.levels(key).is_none());
        let new: Vec<_> = new.collect();
        assert_eq!(self.history.process_batch(&batch), new);
        if rows == 0 {
            return;
        }
        let began = match turn {
            _ if part.is_none() => Some(RunStart::First),
            ..RATE => boundary.clone().map(RunStart::Boundary),
            SCHEMA => Some(RunStart::Schema),
            UNSAID => Some(RunStart::Generation),
            _ => None,
        };
        if let Some(began) = began {
            let (run, from, to, cut) = (list.runs.len(), 0, 0, false);
            *part = Some(Part { run, from, to, cut });
            list.runs.push(Past {
                stream,
                began,
                rows: Vec::new(),
                gaps: Vec::new(),
                row_bytes: [18, 26][wide],
            });
        }
        // A run records no gap while a budget has left it no row.
        let before = list.ends(part).map(|ends| ends.1);
        let part = part.as_mut().unwrap();
        let past = &mut list.runs[part.run];
        if let Some((before, boundary)) = before.zip(boundary.filter(|of| !of.is_continuous())) {
            let (row, after) = (part.to as u64, batch.timestamps()[0]);
            past.gaps.push(Gap {
                row,
                before,
                after,
                boundary,
            });
        }
        (past.rows).extend((0..batch.len()).map(|at| (list.batches.len(), at)));
        part.to = past.rows.len();
        let ordinal = self.history.run(&key).unwrap().ordinal();
        list.batches.push(batch.in_run(ordinal));
    }

    /// Holds the buffer and its copies to the list. The held copy keeps no
    /// more of each stream's time than the buffer does, and the room the
    /// buffer leaves of its budget.
    fn check(&mut self, trims: bool) {
        let (list, history, buffer) = (&self.list, &self.history, &self.history.buffer);
        let (used, room) = (history.bytes(), history.budget().unwrap_or(usize::MAX));
        list.cut(&mut self.live, history.max_age());
        list.let_go(buffer, &mut self.live, used, room, None);
        let live = &self.live;
        list.agrees(buffer, live, live, 0);
        assert!(history.stream_keys().eq(buffer.stream_keys()));
        if let Some((copy, kept)) = &self.copy {
            list.agrees(copy, kept, live, copy.bytes_not_in(buffer));
        }
        let (cost, room) = (history.held_bytes(), room.saturating_sub(used));
        if let Some((copy, kept)) = history.held().zip(self.held.as_mut()) {
            if trims {
                list.cut(kept, history.max_age());
                list.let_go(copy, kept, cost, room, Some(live));
                assert!(cost <= room);
            }
            list.agrees(copy, kept, live, cost);
        }
        let seconds = |kept: &Kept| {
            let ends = kept.parts.iter().filter_map(|part| list.ends(part));
            let least = ends.map(|(first, last)| last - first).reduce(f64::min);
            least.unwrap_or(0.0)
        };
        assert_eq!(history.seconds(), seconds(live));
        assert_eq!(history.held_seconds(), self.held.as_ref().map(seconds));
        for (stream, part) in live.parts.iter().enumerate() {
            let held = self.held.as_ref().and_then(|kept| kept.parts[stream]);
            let ends = [list.ends(&held), list.ends(part)];
            let oldest = ends.iter().flatten().map(|ends| ends.0);
            assert_eq!(history.oldest(&key(stream)), oldest.reduce(f64::min));
            assert_eq!(history.lost(&key(stream)), live.lost[stream]);
            if trims {
                list.levels(history.held_levels(&column(stream, FLOAT)), FINE, &held);
            }
        }
    }

    /// Caught up, an op has been fed each row since the last gap once, in
    /// order.
    fn catch_up(&mut self) {
        self.history.catch_up();
        for (stream, part) in self.live.parts.iter().enumerate() {
            let levels = self.history.levels(&column(stream, FLOAT));
            self.list.levels(levels, 0, part);
            let fed = self.ops[stream].catch_up(&self.history.buffer);
            if let Some(part) = part {
                let past = &self.list.runs[part.run];
                let gap = past.gaps.last().map_or(0, |gap| gap.row as usize);
                let from = part.to - fed.len();
                assert!(gap <= from && from <= gap.max(part.from));
                let rows = past.rows[from..].iter();
                let points = rows.filter_map(|at| self.list.point(at, FLOAT));
                assert!(points.eq(fed.iter().copied()));
            }
        }
    }

    /// Reads `stream` between two times, near a row or a gap each, as its
    /// rows, its gaps and a window of its points.
    fn read(&mut self, stream: usize, x: f64, y: f64, n: usize) {
        let (list, key, live) = (&self.list, key(stream), self.live.parts[stream]);
        // The copy's rows the buffer does not keep, then the buffer's.
        let held = self.held.as_ref().and_then(|kept| kept.parts[stream]);
        let held = held.map(|part| {
            let to = part.to.min(self.live.from(part.run));
            Part { to, ..part }
        });
        let parts: Vec<Part> = held.into_iter().chain(live).collect();
        let rows = parts.iter().flat_map(|part| list.rows(part));
        let rows: Vec<f64> = rows.map(|at| list.time(at)).collect();
        let gaps = parts.iter().flat_map(|part| &list.runs[part.run].gaps);
        let gaps: Vec<f64> = gaps.flat_map(|gap| [gap.before, gap.after]).collect();
        let at = |x: f64, n: usize| {
            let (times, off) = ([&rows, &gaps][n % 2], [-0.003, 0.0, 0.0, 0.003][n / 2 % 4]);
            let time = times.get((1.1 * x * times.len() as f64) as usize);
            time.map_or(f64::MAX, |time| time + off)
        };
        let (a, b) = (at(x, n), at(y, n / 8));
        let (t0, t1) = (a.min(b), a.max(b));
        let parts = parts.iter().map(|part| list.within(part, t0, t1));
        let parts: Vec<Part> = parts.filter(|part| part.from < part.to).collect();
        let batches = self.history.rows(&key, t0, t1);
        list.reads(&batches, &parts);
        list.feeds(&batches, &parts);
        // A gap counts when the rows on both sides of it are read.
        let joined = match parts[..] {
            [a, b] if (a.run, a.to) == (b.run, b.from) => vec![Part { to: b.to, ..a }],
            _ => parts.clone(),
        };
        let gaps = joined.iter().flat_map(|part| list.gaps(part));
        assert!(self.history.gaps(&key, t0, t1).iter().eq(gaps));
        // Reads one after another return every row once.
        if let Some((copy, kept)) = &self.copy {
            if let Some((run, part)) = copy.run(&key).zip(kept.parts[stream]) {
                let read = run.rows_between(t0, t1);
                let all = [0..read.start, read.clone(), read.end..u64::MAX];
                list.reads(&all.map(|rows| run.rows(rows)).concat(), &[part]);
            }
        }

        // Of a few points, of many, or of the finest level a window reads.
        let rows: usize = parts.iter().map(|part| part.to - part.from).sum();
        let points = [10 + n, 1 + n % 11, 1 + rows / 200][n % 3];
        let index = FLOAT + n as u8 / 64 % 2;
        let window = self.history.window(&column(stream, index), t0, t1, points);
        assert_eq!(window.is_some(), live.is_some());
        let Some(window) = window else { return };
        let ratio = rows.div_ceil(points).max(1);
        let ratio = [1 << ratio.ilog2(), ratio][usize::from(ratio < FINEST)];
        assert_eq!((window.ratio, window.stretches.len()), (ratio, parts.len()));
        met(parts.len() > 1, "a window joins a copy's rows");
        for (stretch, part) in window.stretches.iter().zip(&parts) {
            list.shows(stretch, part, index, ratio, points);
        }
    }
}

/// Whatever is pushed, lost, forgotten, held, frozen and trimmed, and however
/// much is kept, the history and its buffer say what the list says. Some run
/// meets each step and case.
#[test]
fn a_history_says_what_a_plain_list_of_its_rows_says() {
    let capacity = prop::sample::select(vec![100, 1000, 1000, 4096, 4096, 4096, usize::MAX]);
    let step = prop::sample::select(STEPS.split(' ').collect::<Vec<_>>());
    let step = (step, 0..STARTS.len(), 0.0..1.0f64, 0.0..1.0f64, 0..1024u32);
    let steps = prop::collection::vec(step, 1..60);
    proptest!(ProptestConfig::with_cases(96), |(capacity in capacity, steps in steps)| {
        live(capacity, steps);
    });
    let met = MET.lock().unwrap();
    assert_eq!(met.len(), 16, "only these were met: {met:#?}");
}

fn live(capacity: usize, steps: Vec<Step>) {
    let op = |of| ColumnProcessor::new(column(of, FLOAT), Collect(false, Vec::new()));
    let mut world = World {
        list: List::default(),
        history: History::new(capacity),
        live: Kept::default(),
        held: None,
        copy: None,
        ops: [0, 1, 2].map(op),
    };
    world.list.capacity = capacity;
    if capacity == usize::MAX {
        // Two blocks of the finest level a window reads.
        world.history.buffer = Buffer::with_budget(8_000_000);
        assert_eq!(world.history.budget(), Some(8_000_000));
        world.push(0, 240_000, 0, 0);
        world.take(("hold", 0, 0.0, 0.0, 0));
    }
    steps.into_iter().for_each(|step| world.take(step));
    // Each stream is cut at its last gap, maybe with a copy of the rows before.
    for stream in 0..STARTS.len() {
        world.take(("retain", stream, 0.0, 0.0, 1));
        world.take(("read", stream, 0.0, 1.0, 36));
    }
    // To a few seconds, so whole blocks of levels go.
    world.take(("retain", 0, 0.01, 0.0, 2));
    world.take(("catch-up", 0, 0.0, 0.0, 0));
}
