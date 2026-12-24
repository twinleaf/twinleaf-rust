//! The history of every stream, kept to read back spans of any length.
//!
//! A [`History`] holds a [`Buffer`] and, for each float column that has
//! delivered rows, a [`Pyramid`] of that column's rows over the buffer. A
//! read of a span by time returns its rows as batches that share the
//! buffer's chunks. A window of a span for a view of some points reads
//! the column's levels, so it costs by the points, whatever the span.
//!
//! A history may hold a copy of itself as it was when [`History::hold`] was
//! called, a frozen buffer and the levels of each column a window reads,
//! with an empty level in place of each fine one. The copy shares the
//! chunks and blocks the history goes on with, so it costs memory only as
//! the history drops them. The buffer keeps its whole budget, and the copy
//! only what of the budget the buffer leaves, and no more of each stream's
//! time before its own newest row than the buffer keeps. So a hold never
//! shortens the history the buffer keeps. Reads take the copy's rows the
//! buffer no longer holds, then the buffer's, each row once, as
//! [`History::rows`] says.
//!
//! A history runs no thread. Its owner feeds it and reads it.

use crate::ops::{self, Level, Pyramid, Stretch};
use crate::proto::ColumnId;
use crate::{Buffer, ColumnKey, ColumnProcessor, DataType, Gap, Lost, Run, SampleBatch, StreamKey};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::ops::Range;

/// The newest rows of every stream in a [`Buffer`], the decimations of each
/// float column, and a copy of both held while a reader needs the history
/// as it was.
///
/// # Examples
///
/// ```
/// use twinleaf_data::{ColumnKey, History};
/// # use twinleaf_data::LogFile;
/// # use std::io::Write;
/// # use twinleaf_data::proto::data::{self as wire, DataType};
/// # use twinleaf_data::proto::sync::Epoch;
/// # use twinleaf_data::proto::{ColumnId, SampleNumber, SegmentId, SessionId, StreamId};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let (id, mut buf) = (StreamId::new(1), [0u8; 512]);
/// # let mut file = tempfile::NamedTempFile::new()?;
/// # for record in [
/// #     wire::Metadata::Device(wire::Device { session: SessionId::new(1), n_streams: 1, name: "sensor", serial: "S1", firmware: "1", protocol: 0 }),
/// #     wire::Metadata::Stream(wire::Stream { stream_id: id, n_columns: 1, n_segments: 1, sample_size: 4, buf_samples: 128, name: "field" }),
/// #     wire::Metadata::Segment(wire::Segment { stream_id: id, segment_id: SegmentId::new(0), flags: wire::SegmentFlags::VALID, epoch: Epoch::UNIX, timeref_serial: "", timeref_session: SessionId::new(1), start_time: 0, sampling_rate: 10, decimation: 1, filter_cutoff: 0.0, filter_type: wire::FilterType::NONE }),
/// #     wire::Metadata::Column(wire::Column { stream_id: id, index: ColumnId::new(0), data_type: DataType::F32, name: "x", units: "nT", description: "" }),
/// # ] {
/// #     let len = record.write(wire::MetadataFlags::UPDATE, &mut buf)?;
/// #     file.write_all(&buf[..len])?;
/// # }
/// # let data: Vec<u8> = [1.0f32, 2.0, 3.0].iter().flat_map(|x| x.to_le_bytes()).collect();
/// # let samples = wire::Samples { stream_id: id, segment_id: SegmentId::new(0), first: SampleNumber::new(0), data: &data };
/// # let len = samples.write(&mut buf)?;
/// # file.write_all(&buf[..len])?;
/// # let path = file.path();
/// let mut history = History::new(usize::MAX);
/// history.set_retention(Some(600.0), Some(100_000_000));
/// let mut columns = Vec::new();
/// for batch in LogFile::open(path)?.scan(false).batches(4096) {
///     columns.extend(history.process_batch(&batch?));
/// }
///
/// let key: ColumnKey = columns[0];
/// let rows = history.rows(&key.stream_key(), 0.0, 1.0);
/// assert_eq!(rows.iter().map(|batch| batch.len()).sum::<usize>(), 3);
/// let window = history.window(&key, 0.0, 1.0, 100).expect("a run");
/// assert_eq!(window.ratio, 1);
/// let values: Vec<f64> = window.stretches[0].points()[0].iter().map(|point| point.1).collect();
/// assert_eq!(values, [1.0, 2.0, 3.0]);
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct History {
    buffer: Buffer,
    /// The decimations of each float column that has delivered rows.
    levels: HashMap<ColumnKey, ColumnProcessor<Pyramid>>,
    held: Option<Held>,
}

/// A read of a column within a span for a view of some points, as
/// [`History::window`] returns it.
#[derive(Debug)]
pub struct Window {
    /// A [`Stretch`] of each part of the span that [`History::rows`] reads,
    /// in the same order.
    pub stretches: Vec<Stretch>,
    /// The rows a point stands for, as the stretches were read.
    pub ratio: usize,
}

/// Where some rows of a stream are, a range of one run's rows.
struct Span<'a> {
    run: &'a Run,
    /// The logical positions of the rows in `run`.
    rows: Range<u64>,
    /// Whether `run` is the held copy's, whose levels are held with it.
    held: bool,
}

/// The history as it was when it was held. Both share what the history
/// goes on with and keep what it drops, as much as the room left them holds.
#[derive(Debug)]
struct Held {
    buffer: Buffer,
    levels: HashMap<ColumnKey, Vec<Level>>,
}

impl Held {
    /// Keeps each stream's rows no older than its newest by more than `live`
    /// keeps of its own, and at most `room` bytes of the rows `live` no
    /// longer holds, dropping the oldest first, and drops the levels of the
    /// rows no longer held.
    fn trim(&mut self, live: &Buffer, room: usize) {
        if self.buffer.max_age() != live.max_age() {
            self.buffer.set_max_age(live.max_age());
        }
        self.buffer.trim_not_in(live, room);
        for (key, levels) in &mut self.levels {
            let run = self.buffer.run(&key.stream_key());
            if let Some(oldest) = run.and_then(Run::first_timestamp) {
                levels
                    .iter_mut()
                    .for_each(|level| level.drop_before(oldest));
            }
        }
    }
}

impl History {
    /// Creates a history that keeps at most `capacity` rows of each stream,
    /// as [`Buffer::new`] does, and holds no copy.
    pub fn new(capacity: usize) -> History {
        History {
            buffer: Buffer::new(capacity),
            levels: HashMap::new(),
            held: None,
        }
    }

    /// Appends `batch` to the buffer, as [`Buffer::process_batch`] does, and
    /// trims the held copy to the room the buffer leaves. Returns the float
    /// columns of the batch that delivered rows for the first time, in the
    /// order of its schema.
    pub fn process_batch(&mut self, batch: &SampleBatch) -> Vec<ColumnKey> {
        self.buffer.process_batch(batch);
        // As the buffer drops what the held copy keeps, the copy costs more,
        // and gives up its oldest to stay within the room left.
        self.trim_held();
        if batch.is_empty() {
            return Vec::new();
        }
        let stream = batch.stream_key();
        let mut new = Vec::new();
        for (index, column) in batch.schema().columns().enumerate() {
            if !matches!(column.data_type(), DataType::F64 | DataType::F32) {
                continue;
            }
            let key = ColumnKey::new(stream.route, stream.stream_id, ColumnId::new(index as u8));
            if let Entry::Vacant(entry) = self.levels.entry(key) {
                entry.insert(ColumnProcessor::new(key, Pyramid::new()));
                new.push(key);
            }
        }
        new
    }

    /// Keeps each stream to `seconds` of its own time and every stream
    /// together to `bytes`, or lifts either limit with `None`, dropping what
    /// no longer fits at once. The held copy keeps the same span before its
    /// own newest row, and the room the buffer leaves of `bytes`. So a lower
    /// setting frees what the copy held beyond them at once, and a higher
    /// one brings back nothing it dropped.
    pub fn set_retention(&mut self, seconds: Option<f64>, bytes: Option<usize>) {
        self.buffer.set_max_age(seconds);
        self.buffer.set_budget(bytes);
        self.trim_held();
    }

    /// Returns the span of its own time each stream keeps, if limited.
    pub fn max_age(&self) -> Option<f64> {
        self.buffer.max_age()
    }

    /// Returns the bytes the streams may hold together, if limited.
    pub fn budget(&self) -> Option<usize> {
        self.buffer.budget()
    }

    /// Trims the held copy to the span the buffer keeps of each stream,
    /// before the copy's own newest row, and to the room the buffer leaves
    /// of the budget. That room is the budget less what the buffer holds, as
    /// the chunks both hold count once, in the buffer.
    fn trim_held(&mut self) {
        let Some(held) = &mut self.held else { return };
        let budget = self.buffer.budget();
        let room = budget.map_or(usize::MAX, |b| b.saturating_sub(self.buffer.bytes()));
        held.trim(&self.buffer, room);
    }

    /// Holds a copy of the history as it is now, in place of any copy held,
    /// with each column's decimations caught up with the buffer. The copy
    /// keeps the levels a window reads. In place of each fine level it holds
    /// an empty one, so the levels keep their indexes.
    pub fn hold(&mut self) {
        let levels = (self.levels.iter_mut())
            .map(|(key, levels)| {
                let levels = levels.catch_up(&self.buffer).iter().enumerate();
                let copy = levels.map(|(k, level)| match k < ops::FINE {
                    true => Level::default(),
                    false => level.clone(),
                });
                (*key, copy.collect())
            })
            .collect();
        self.held = Some(Held {
            buffer: self.buffer.frozen(),
            levels,
        });
    }

    /// Lets the held copy go, and with it what only the copy held.
    pub fn release(&mut self) {
        self.held = None;
    }

    /// Returns the buffer of the held copy, or `None` when no copy is held.
    fn held(&self) -> Option<&Buffer> {
        self.held.as_ref().map(|held| &held.buffer)
    }

    /// Returns the bytes the buffer holds.
    pub fn bytes(&self) -> usize {
        self.buffer.bytes()
    }

    /// Returns the bytes of the rows the held copy holds and the buffer no
    /// longer does, or 0 when no copy is held.
    pub fn held_bytes(&self) -> usize {
        self.held()
            .map_or(0, |held| held.bytes_not_in(&self.buffer))
    }

    /// Returns the seconds of its own time every stream of the buffer holds,
    /// from its oldest row to its newest, the least of any stream. It is 0
    /// when the buffer holds no row.
    pub fn seconds(&self) -> f64 {
        seconds_of(&self.buffer)
    }

    /// Returns the seconds of its own time every stream of the held copy
    /// holds, as [`seconds`](Self::seconds) counts them, or `None` when no
    /// copy is held.
    pub fn held_seconds(&self) -> Option<f64> {
        self.held().map(seconds_of)
    }

    /// Catches each column's decimations up with the buffer, and drops their
    /// points of rows the buffer no longer holds, a block at a time. A window
    /// catches up the column it reads, so this spreads the work of
    /// decimating over the calls, and frees the points of dropped rows.
    pub fn catch_up(&mut self) {
        for levels in self.levels.values_mut() {
            let Some(run) = self.buffer.run(&levels.key().stream_key()) else {
                continue;
            };
            levels.catch_up(&self.buffer);
            if let Some(oldest) = run.first_timestamp() {
                levels.op_mut().drop_before(oldest);
            }
        }
    }

    /// Returns the column's levels as of the last catch up, finest first, or
    /// `None` for a column that is not a float column of the history.
    pub fn levels(&self, key: &ColumnKey) -> Option<&[Level]> {
        self.levels
            .get(key)
            .map(|levels| levels.output().as_slice())
    }

    /// Returns the column's decimations held with the copy, or `None` when
    /// no copy is held or the column had none when it was.
    fn held_levels(&self, key: &ColumnKey) -> Option<&[Level]> {
        self.held.as_ref()?.levels.get(key).map(Vec::as_slice)
    }

    /// Returns where the stream's rows within `t0..=t1` are, the held copy's
    /// part first, then the buffer's, as [`rows`](Self::rows) says. No row
    /// is in two of them, and none is empty.
    fn spans(&self, key: &StreamKey, t0: f64, t1: f64) -> Vec<Span<'_>> {
        let live = self.buffer.run(key);
        let mut spans = Vec::new();
        if let Some(run) = self.held().and_then(|held| held.run(key)) {
            let mut rows = run.rows_between(t0, t1);
            // One run counts its rows from its first, in the copy as in the
            // buffer, so the buffer's retained rows begin at a place in both.
            let same = live.filter(|live| live.ordinal() == run.ordinal());
            if let Some(live) = same {
                rows.end = rows.end.min(live.retained_rows().start);
            }
            spans.push(Span {
                run,
                rows,
                held: true,
            });
        }
        if let Some(run) = live {
            let rows = run.rows_between(t0, t1);
            spans.push(Span {
                run,
                rows,
                held: false,
            });
        }
        spans.retain(|span| span.rows.start < span.rows.end);
        spans
    }

    /// Returns every retained row of the stream within `t0..=t1`, the held
    /// copy's part, then the buffer's. When the copy's run is the buffer's
    /// run, of one [ordinal](Run::ordinal), the copy's part ends where the
    /// buffer's retained rows begin, by their place in the run, and the
    /// buffer reads the rest. When they are two runs, the copy's part is
    /// every row of its run within the span, and it comes before the
    /// buffer's. A run that opens after the stream is forgotten is another
    /// run, though its batches carry the generations of the run before. So
    /// no row is read twice. The batches share the chunks they come from, so
    /// only the rows still accumulating are copied. Each carries the ordinal
    /// of its run as [`SampleBatch::run`] returns it.
    pub fn rows(&self, key: &StreamKey, t0: f64, t1: f64) -> Vec<SampleBatch> {
        (self.spans(key, t0, t1).into_iter())
            .flat_map(|span| span.run.rows(span.rows))
            .collect()
    }

    /// Returns each gap between two rows that [`rows`](Self::rows) reads of
    /// the stream within `t0..=t1`, oldest first, as its run records it in
    /// [`Run::boundaries`]. A gap counts when the rows before and after it
    /// are both read. So one where the held copy's part meets the buffer's
    /// within one run counts, and the place where the copy's run ends and
    /// the buffer's other run begins does not, as neither run records it.
    pub fn gaps(&self, key: &StreamKey, t0: f64, t1: f64) -> Vec<Gap> {
        let mut gaps = Vec::new();
        let mut before: Option<(u64, u64)> = None;
        for span in self.spans(key, t0, t1) {
            let run = span.run.ordinal();
            // The part goes on from the part before it, in the same run.
            let joined = before == Some((run, span.rows.start));
            let within = |row: u64| {
                (row > span.rows.start || (joined && row == span.rows.start)) && row < span.rows.end
            };
            gaps.extend(span.run.boundaries().filter(|gap| within(gap.row)).cloned());
            before = Some((run, span.rows.end));
        }
        gaps
    }

    /// Reads the column within `t0..=t1` for a view of `points` points, with
    /// the rows a point stands for the rows of the span over `points`. It
    /// catches the column's decimations up first. Returns a [`Stretch`] of
    /// each part [`rows`](Self::rows) reads, the held copy's part read from
    /// the levels held with it, and the rows a point stands for as they were
    /// read. Returns `None` when the buffer holds no run of the column's
    /// stream.
    pub fn window(&mut self, key: &ColumnKey, t0: f64, t1: f64, points: usize) -> Option<Window> {
        let stream = key.stream_key();
        self.buffer.run(&stream)?;
        if let Some(levels) = self.levels.get_mut(key) {
            levels.catch_up(&self.buffer);
        }
        let spans = self.spans(&stream, t0, t1);
        let rows: u64 = (spans.iter())
            .map(|span| span.rows.end - span.rows.start)
            .sum();
        let ratio = (rows as usize).div_ceil(points.max(1)).max(1);
        let stretches = (spans.into_iter())
            .map(|span| {
                let levels = match span.held {
                    true => self.held_levels(key),
                    false => self.levels(key),
                };
                Stretch::read(span.run, span.rows, key.column_id, ratio, levels)
            })
            .collect();
        let ratio = ops::level_for(ratio).map_or(ratio, |(_, ratio)| ratio);
        Some(Window { stretches, ratio })
    }

    /// Returns the oldest time the history holds of the stream, held or not.
    pub fn oldest(&self, key: &StreamKey) -> Option<f64> {
        let held = (self.held())
            .and_then(|held| held.run(key))
            .and_then(Run::first_timestamp);
        let live = self.buffer.run(key).and_then(Run::first_timestamp);
        held.into_iter().chain(live).reduce(f64::min)
    }

    /// Forgets the stream, as [`Buffer::forget`] does, and the decimations of
    /// its columns, and returns whether it had a run. A column of it that
    /// delivers rows again is new again, with a new pyramid. A reader's
    /// number of a level is of one pyramid, so a reader of a column that was
    /// forgotten starts again from 0, as [`Level::emitted_from`] says. The
    /// held copy keeps what it held.
    pub fn forget(&mut self, key: &StreamKey) -> bool {
        self.levels.retain(|column, _| column.stream_key() != *key);
        self.buffer.forget(key)
    }

    /// Returns the buffer, for a caller that drives its own
    /// [`ColumnProcessor`]s over it.
    pub fn buffer(&self) -> &Buffer {
        &self.buffer
    }

    /// Returns the stream's run in the buffer, as [`Buffer::run`] does.
    pub fn run(&self, key: &StreamKey) -> Option<&Run> {
        self.buffer.run(key)
    }

    /// Returns an iterator over the streams that hold a run in the buffer, in
    /// no particular order.
    pub fn stream_keys(&self) -> impl Iterator<Item = &StreamKey> {
        self.buffer.stream_keys()
    }

    /// Returns the rows the stream lost, as [`Buffer::lost`] does.
    pub fn lost(&self, key: &StreamKey) -> Lost {
        self.buffer.lost(key)
    }
}

/// The seconds of its own time every stream of `buffer` holds, the least of
/// any, or 0 with no row.
fn seconds_of(buffer: &Buffer) -> f64 {
    (buffer.stream_keys())
        .filter_map(|key| buffer.run(key))
        .filter_map(|run| Some(run.last_timestamp()? - run.first_timestamp()?))
        .reduce(f64::min)
        .unwrap_or(0.0)
}

#[cfg(test)]
mod tests;
