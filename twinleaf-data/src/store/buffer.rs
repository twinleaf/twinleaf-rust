//! Bounded retention of the newest samples of every live stream.
//!
//! [`Buffer`] keeps one [`Run`] per stream. A run lasts while the stream's
//! time stays monotonic and its schema holds. A boundary that keeps time
//! monotonic, such as lost samples, a rate change or an acquisition restart,
//! stays inside the run and the run records it. Any other boundary, such as
//! a new session, a time reference change or time moving backward, starts a
//! new run. A run retains its rows as frozen [`SampleBatch`]es. A
//! [`BatchCoalescer`] merges incoming batches into chunks, and retention
//! drops the oldest rows by slicing the front chunk.
//!
//! A buffer may also keep each stream to a span of time, by the stream's
//! own clock, so rows older than its newest by more than that go.
//!
//! A buffer may also hold a budget of bytes across every stream. Each chunk
//! records when its first row arrived, by a count of the batches the buffer
//! has processed, and over the budget the chunk that arrived first goes
//! first. Arrival, not sample time, orders them, as streams of different
//! devices may run on clocks that disagree.
//! Reads return slices of the retained chunks and copy only the
//! still-accumulating rows they ask for.
//!
//! [`Buffer::frozen`] copies a buffer as it is, to read while the buffer goes
//! on. The copy shares the chunks, which never change, so only the rows still
//! accumulating are copied.
//!
//! A buffer counts the rows each stream lost since the buffer was made, as a
//! [`Lost`], which no eviction or new run resets.

use crate::model::continuity::{Boundary, Generations, Lost};
use crate::model::sample::SampleBatch;
use crate::model::schema::{StreamKey, StreamMetadataSnapshot};
use crate::proto::SampleNumber;
use crate::store::coalesce::BatchCoalescer;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::ops::Range;
/// The most bytes a chunk holds, so eviction under a budget frees memory in
/// small steps.
pub(crate) const CHUNK_BYTES: usize = 256 * 1024;
#[cfg(not(target_family = "wasm"))]
use std::time::Instant;

/// The newest samples of every stream that has delivered data, each capped at
/// `capacity` rows and, given a maximum age, that span of its own time, and
/// all of them, given a budget, at that many bytes. Each limit holds at once,
/// so the tightest decides.
///
/// # Examples
///
/// Batches usually come from a `Device`'s `samples`. This example replays a
/// recorded log of three samples into a buffer that keeps two.
///
/// ```
/// use twinleaf_data::{Buffer, LogFile};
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
/// let mut buffer = Buffer::new(2);
/// for batch in LogFile::open(path)?.scan(false).batches(4096) {
///     buffer.process_batch(&batch?);
/// }
///
/// let key = *buffer.stream_keys().next().expect("one stream");
/// let run = buffer.run(&key).expect("a run");
/// assert_eq!(run.retained_rows(), 1..3);
/// assert_eq!(run.metadata().rate_hz(), 10.0);
///
/// let latest = buffer.latest_row(&key).expect("a retained row");
/// println!("{}", latest.row(0).expect("one row"));
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Buffer {
    capacity: usize,
    /// The bytes every run may hold together, or `None` for no such limit.
    budget: Option<usize>,
    /// The span of its own time each run keeps, in seconds, or `None`.
    max_age: Option<f64>,
    /// How many batches the buffer has processed, which is the arrival number
    /// of the newest.
    arrivals: u64,
    runs: HashMap<StreamKey, Run>,
    /// The rows each stream lost since the buffer was made, for the streams
    /// that lost any.
    lost: HashMap<StreamKey, Lost>,
}

impl Buffer {
    /// Creates a buffer that keeps at most `capacity` rows of each stream.
    pub fn new(capacity: usize) -> Buffer {
        Buffer {
            capacity,
            budget: None,
            max_age: None,
            arrivals: 0,
            runs: HashMap::new(),
            lost: HashMap::new(),
        }
    }

    /// Creates a buffer whose streams hold at most `budget` bytes together.
    /// Over it, the oldest chunk by arrival goes first, from whichever stream
    /// holds it, so every stream keeps about the same span of history.
    pub fn with_budget(budget: usize) -> Buffer {
        Buffer {
            budget: Some(budget),
            ..Buffer::new(usize::MAX)
        }
    }

    /// Sets the bytes the streams may hold together, or lifts the limit with
    /// `None`, and drops the oldest chunks at once to meet it.
    pub fn set_budget(&mut self, budget: Option<usize>) {
        self.budget = budget;
        self.trim_to_budget();
    }

    /// Keeps each stream to rows no older than its newest by more than
    /// `seconds`, by the stream's own clock, or lifts the limit with `None`.
    /// Older rows go at once.
    pub fn set_max_age(&mut self, seconds: Option<f64>) {
        self.max_age = seconds;
        for run in self.runs.values_mut() {
            run.max_age = seconds;
            let newest = run.last_timestamp();
            run.evict(newest);
        }
    }

    /// Returns the span of its own time each stream keeps, if limited.
    pub fn max_age(&self) -> Option<f64> {
        self.max_age
    }

    /// Returns the bytes the streams may hold together, if limited.
    pub fn budget(&self) -> Option<usize> {
        self.budget
    }

    /// Returns the bytes the streams hold, each retained row's time, sample
    /// number and columns counted at their native widths.
    pub fn bytes(&self) -> usize {
        self.runs.values().map(Run::bytes).sum()
    }

    /// Drops the chunk that arrived first, run by run, while the streams hold
    /// more than the budget. The rows still accumulating in each run stay,
    /// so a budget smaller than those is held to them.
    fn trim_to_budget(&mut self) {
        let Some(budget) = self.budget else { return };
        while self.bytes() > budget {
            let oldest = self
                .runs
                .iter()
                .filter_map(|(key, run)| Some((run.front_arrival()?, *key)))
                .min();
            let Some((_, key)) = oldest else { break };
            if let Some(run) = self.runs.get_mut(&key) {
                run.drop_front_chunk();
            }
        }
    }

    /// Appends `batch`'s rows to its stream's run. A batch of the run's
    /// latest per-stream generation joins the run. So does a batch of a newer
    /// one whose boundary keeps time monotonic and whose schema is the run's,
    /// and the run records that boundary as a [`Gap`] when it is not
    /// continuous.
    ///
    /// Any other batch with rows starts a new run, and [`Run::began`] says
    /// which of these it was. The buffer held no run of the stream. The
    /// batch's boundary turns time back or starts the stream over. The
    /// batch's schema is not the run's. The batch is of a newer generation
    /// and carries no boundary. The new run takes the place of the old one,
    /// which is dropped with every row it held, and the stream's [`Lost`]
    /// stays.
    ///
    /// The rows the batch's boundary says were lost add to the stream's
    /// [`Lost`], and those of an empty batch do too. An empty batch adds no
    /// rows.
    pub fn process_batch(&mut self, batch: &SampleBatch) {
        if let Some(loss) = batch.boundary().and_then(|b| b.loss.as_ref()) {
            self.lost.entry(batch.stream_key()).or_default().add(loss);
        }
        if batch.is_empty() {
            return;
        }
        self.arrivals += 1;
        let stream_key = batch.stream_key();
        let began = match self.runs.get_mut(&stream_key) {
            Some(run) if run.admits(batch) => {
                run.append(batch, self.arrivals);
                None
            }
            Some(run) => Some(run.ended_by(batch)),
            None => Some(RunStart::First),
        };
        if let Some(began) = began {
            let run = Run::new(batch, self.capacity, self.max_age, self.arrivals, began);
            self.runs.insert(stream_key, run);
        }
        self.trim_to_budget();
    }

    /// A copy of the buffer as it is now, which takes no more batches and
    /// drops nothing by age. Its runs share this buffer's chunks, and the
    /// rows still accumulating are copied into a chunk of their own. A
    /// budget, if given one later, drops its oldest chunks as this buffer's
    /// does.
    pub fn frozen(&self) -> Buffer {
        Buffer {
            capacity: self.capacity,
            budget: None,
            max_age: None,
            arrivals: self.arrivals,
            runs: self
                .runs
                .iter()
                .map(|(key, run)| (*key, run.frozen()))
                .collect(),
            lost: self.lost.clone(),
        }
    }

    /// Returns the bytes of this buffer's completed chunks that `newer`, the
    /// buffer this one was frozen from, no longer holds, which are those that
    /// arrived before the oldest row `newer` keeps of the same stream. The
    /// chunks both hold are shared, and count once, in `newer`.
    pub fn bytes_not_in(&self, newer: &Buffer) -> usize {
        self.runs
            .iter()
            .map(|(key, run)| run.bytes_arrived_before(newer.kept_from(key)))
            .sum()
    }

    /// Drops the chunks of this buffer that `newer`, the buffer it was
    /// frozen from, no longer holds, the one that arrived first going first,
    /// until they come to at most `bytes`. The chunks both hold stay. Returns
    /// the bytes of those `newer` no longer holds that remain.
    pub fn trim_not_in(&mut self, newer: &Buffer, bytes: usize) -> usize {
        let mut not_in = self.bytes_not_in(newer);
        while not_in > bytes {
            let oldest = self
                .runs
                .iter()
                .filter_map(|(key, run)| {
                    let arrived = run.front_arrival()?;
                    (arrived < newer.kept_from(key)).then_some((arrived, *key))
                })
                .min();
            let Some((_, key)) = oldest else { break };
            if let Some(run) = self.runs.get_mut(&key) {
                not_in -= run.drop_front_chunk();
            }
        }
        not_in
    }

    /// The arrival number of the oldest row this buffer keeps of the
    /// stream, before which a copy frozen from it holds what it no longer
    /// does. A stream it keeps no row of keeps none.
    fn kept_from(&self, key: &StreamKey) -> u64 {
        self.run(key)
            .and_then(Run::first_arrival)
            .unwrap_or(u64::MAX)
    }

    /// Drops the stream's run and every row it held, and returns whether
    /// there was one. The rows the stream lost stay counted, as
    /// [`lost`](Self::lost) counts them since the buffer was made.
    pub fn forget(&mut self, stream_key: &StreamKey) -> bool {
        self.runs.remove(stream_key).is_some()
    }

    /// Returns the stream's current run, or `None` if it has delivered no data.
    pub fn run(&self, stream_key: &StreamKey) -> Option<&Run> {
        self.runs.get(stream_key)
    }

    /// Returns an iterator over the streams that hold a run, in no particular
    /// order.
    pub fn stream_keys(&self) -> impl Iterator<Item = &StreamKey> {
        self.runs.keys()
    }

    /// Returns the rows the stream lost since the buffer was made, by the
    /// place they were lost, or no rows for a stream that lost none.
    pub fn lost(&self, stream_key: &StreamKey) -> Lost {
        self.lost.get(stream_key).copied().unwrap_or_default()
    }

    /// Returns every stream that lost rows since the buffer was made, with
    /// what it lost, whether or not it holds a run, in no particular order.
    pub fn losses(&self) -> impl Iterator<Item = (&StreamKey, Lost)> {
        self.lost.iter().map(|(key, lost)| (key, *lost))
    }

    /// Returns the stream's newest retained row as a one-row batch, copying at
    /// most that row. Returns `None` if the stream has no run or the run
    /// retains no rows.
    pub fn latest_row(&self, stream_key: &StreamKey) -> Option<SampleBatch> {
        self.runs.get(stream_key)?.last_row()
    }
}

/// Why a run began, as [`Run::began`] says. [`Buffer::process_batch`]
/// says when a batch begins a run.
#[derive(Clone, Debug, PartialEq)]
pub enum RunStart {
    /// The buffer held no run of the stream. The run is the stream's first
    /// in the buffer, or its first since [`Buffer::forget`].
    First,
    /// The run's first batch carried this boundary, which turns time back
    /// or starts the stream over.
    Boundary(Boundary),
    /// The run's first batch has a schema other than the run before it, and
    /// carried no boundary that turns time back or starts the stream over.
    Schema,
    /// The run's first batch is of a newer generation than the run before
    /// it, and carried no boundary to say why. The batch that carried the
    /// boundary never reached the buffer.
    Generation,
}

/// A boundary within a run that is not continuous, and where in the run it
/// fell. Every one keeps time monotonic. Most are lost samples, others a
/// rate change or an acquisition restart.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Gap {
    /// The logical position of the row after the gap, which the gap falls
    /// before.
    pub row: u64,
    /// The time of the last row before the gap. It is the time that row had
    /// when the gap arrived, and stays once retention has dropped that row.
    pub before: f64,
    /// The time of the first row after the gap, the row at `row`.
    pub after: f64,
    /// The boundary of the batch that began after the gap.
    pub boundary: Boundary,
}

/// The retained rows of one stream's current run, oldest first.
///
/// Time never moves backward within a run, so its rows are in time order.
/// Rows may be missing between them, and [`boundaries`](Run::boundaries)
/// says where.
pub struct Run {
    /// The arrival number of the batch that opened this run, which tells it
    /// from every other run of its buffer.
    ordinal: u64,
    /// The continuity generations of the batch that opened this run.
    generations: Generations,
    /// The continuity generations of the run's newest batch.
    latest: Generations,
    /// Why this run began.
    began: RunStart,
    /// Each boundary within the run that is not continuous, oldest first.
    boundaries: VecDeque<Gap>,
    /// The newest batch's metadata. Its schema is constant within a run.
    metadata: StreamMetadataSnapshot,
    /// Completed chunks in row order. The coalescer holds the rows after them.
    chunks: VecDeque<SampleBatch>,
    /// The logical position of each chunk's first row, chunk by chunk, so a
    /// read finds the chunk of a row or a time by bisection.
    starts: VecDeque<u64>,
    /// The logical position of the first row the coalescer holds, where the
    /// completed chunks end.
    tail_start: u64,
    /// The arrival number of each chunk's first row, chunk by chunk.
    arrived: VecDeque<u64>,
    /// The arrival number of the first row the coalescer holds.
    tail_arrived: u64,
    coalescer: BatchCoalescer,
    /// Exclusive logical position of the next row appended to this run.
    next_row: u64,
    /// Retained rows, the tail included.
    rows: usize,
    capacity: usize,
    /// The span of its own time the run keeps, in seconds.
    max_age: Option<f64>,
    /// The bytes of one row, its time, sample number and columns together.
    row_bytes: usize,
    #[cfg(not(target_family = "wasm"))]
    last_seen: Instant,
}

impl std::fmt::Debug for Run {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Run")
            .field("ordinal", &self.ordinal)
            .field("generations", &self.generations)
            .field("latest", &self.latest)
            .field("boundaries", &self.boundaries.len())
            .field("rows", &self.rows)
            .field("capacity", &self.capacity)
            .field("next_row", &self.next_row)
            .finish_non_exhaustive()
    }
}

impl Run {
    fn new(
        batch: &SampleBatch,
        capacity: usize,
        max_age: Option<f64>,
        arrival: u64,
        began: RunStart,
    ) -> Run {
        let columns: usize = batch.schema().columns().map(|c| c.data_type().size()).sum();
        let row_bytes = size_of::<f64>() + size_of::<SampleNumber>() + columns;
        let target = (capacity / 16)
            .clamp(256, 65_536)
            .min((CHUNK_BYTES / row_bytes).max(256));
        let mut run = Run {
            ordinal: arrival,
            generations: batch.generations(),
            latest: batch.generations(),
            began,
            boundaries: VecDeque::new(),
            metadata: batch.metadata().clone(),
            chunks: VecDeque::new(),
            starts: VecDeque::new(),
            tail_start: 0,
            arrived: VecDeque::new(),
            tail_arrived: arrival,
            coalescer: BatchCoalescer::new(Some(target)),
            next_row: 0,
            rows: 0,
            capacity,
            max_age,
            row_bytes,
            #[cfg(not(target_family = "wasm"))]
            last_seen: Instant::now(),
        };
        run.append(batch, arrival);
        run
    }

    /// A copy of the run that takes no more rows and drops none by age. It
    /// shares the run's chunks, and the rows still accumulating become a
    /// chunk of its own.
    fn frozen(&self) -> Run {
        let mut chunks = self.chunks.clone();
        let mut starts = self.starts.clone();
        let mut arrived = self.arrived.clone();
        let buffered = self.coalescer.buffered_len();
        if buffered > 0 {
            chunks.push_back(
                self.coalescer
                    .buffered_rows(0..buffered)
                    .expect("a nonempty buffered tail"),
            );
            starts.push_back(self.tail_start);
            arrived.push_back(self.tail_arrived);
        }
        Run {
            ordinal: self.ordinal,
            generations: self.generations,
            latest: self.latest,
            began: self.began.clone(),
            boundaries: self.boundaries.clone(),
            metadata: self.metadata.clone(),
            chunks,
            starts,
            tail_start: self.next_row,
            arrived,
            tail_arrived: self.tail_arrived,
            coalescer: BatchCoalescer::new(None),
            next_row: self.next_row,
            rows: self.rows,
            capacity: self.capacity,
            max_age: None,
            row_bytes: self.row_bytes,
            #[cfg(not(target_family = "wasm"))]
            last_seen: self.last_seen,
        }
    }

    /// Whether `batch` continues this run, as a batch of the run's latest
    /// generation does, and one whose boundary keeps time monotonic and whose
    /// schema is the run's.
    fn admits(&self, batch: &SampleBatch) -> bool {
        if batch.generations().stream == self.latest.stream {
            return true;
        }
        batch
            .boundary()
            .is_some_and(|b| b.is_monotonic() && !b.is_initial())
            && batch.schema() == self.metadata.schema()
    }

    /// Why `batch`, which this run does not admit, begins a new run.
    fn ended_by(&self, batch: &SampleBatch) -> RunStart {
        match batch.boundary() {
            Some(boundary) if !boundary.is_monotonic() || boundary.is_initial() => {
                RunStart::Boundary(boundary.clone())
            }
            _ if batch.schema() != self.metadata.schema() => RunStart::Schema,
            _ => RunStart::Generation,
        }
    }

    /// Appends `batch`, which arrived as the buffer's batch `arrival`.
    fn append(&mut self, batch: &SampleBatch, arrival: u64) {
        debug_assert!(
            batch.schema() == self.metadata.schema(),
            "a run admits only batches of its schema"
        );
        if let Some(before) = self.last_timestamp() {
            if let Some(boundary) = batch.boundary().filter(|b| !b.is_continuous()) {
                self.boundaries.push_back(Gap {
                    row: self.next_row,
                    before,
                    after: batch.timestamps()[0],
                    boundary: boundary.clone(),
                });
            }
        }
        self.latest = batch.generations();
        if self.coalescer.buffered_len() == 0 {
            self.tail_arrived = arrival;
        }
        self.coalescer.push(batch);
        self.take_completed_chunks(arrival);

        self.metadata = batch.metadata().clone();
        self.next_row += batch.len() as u64;
        self.rows += batch.len();
        #[cfg(not(target_family = "wasm"))]
        {
            self.last_seen = Instant::now();
        }
        self.evict(batch.timestamps().last().copied());
    }

    /// Moves the coalescer's completed chunks to the run. The first began
    /// with the tail's first row, and any after it with batch `arrival`.
    fn take_completed_chunks(&mut self, arrival: u64) {
        while let Some(chunk) = self.coalescer.next_completed_batch() {
            self.starts.push_back(self.tail_start);
            self.tail_start += chunk.len() as u64;
            self.chunks.push_back(chunk);
            self.arrived.push_back(self.tail_arrived);
            self.tail_arrived = arrival;
        }
    }

    /// Drops the oldest rows until at most `capacity` remain and, given a
    /// maximum age, every row older than `newest` by more than it. A cut
    /// that falls inside the front chunk slices it.
    fn evict(&mut self, newest: Option<f64>) {
        let over_capacity = self.rows.saturating_sub(self.capacity);
        let too_old = match (self.max_age, newest) {
            (Some(age), Some(newest)) => {
                let keep_from = self.first_row_at_or_after(newest - age, false);
                (keep_from - self.retained_rows().start) as usize
            }
            _ => 0,
        };
        let mut excess = over_capacity.max(too_old);
        if excess == 0 {
            return;
        }
        if self.rows - self.coalescer.buffered_len() < excess {
            // The rows to drop reach into the tail, so freeze it first.
            self.coalescer.finish_buffered_batch();
            self.take_completed_chunks(self.tail_arrived);
        }
        while excess > 0 {
            let front = self.chunks.front_mut().expect("chunks cover the excess");
            let dropped = excess.min(front.len());
            if dropped == front.len() {
                self.chunks.pop_front();
                self.starts.pop_front();
                self.arrived.pop_front();
            } else {
                *front = front.slice(dropped..front.len());
                self.starts[0] += dropped as u64;
            }
            self.rows -= dropped;
            excess -= dropped;
        }
        self.forget_dropped_boundaries();
    }

    /// Drops the oldest completed chunk, if any, and returns its bytes. The
    /// rows still accumulating are never dropped this way.
    fn drop_front_chunk(&mut self) -> usize {
        let Some(chunk) = self.chunks.pop_front() else {
            return 0;
        };
        self.starts.pop_front();
        self.arrived.pop_front();
        self.rows -= chunk.len();
        self.forget_dropped_boundaries();
        chunk.len() * self.row_bytes
    }

    /// The arrival number of the oldest completed chunk's first row.
    fn front_arrival(&self) -> Option<u64> {
        self.arrived.front().copied()
    }

    /// The arrival number of the oldest retained row, in a completed chunk
    /// or among the rows still accumulating.
    fn first_arrival(&self) -> Option<u64> {
        let accumulating = self.coalescer.buffered_len() > 0;
        self.front_arrival()
            .or(accumulating.then_some(self.tail_arrived))
    }

    /// The bytes of the completed chunks whose first row arrived before
    /// `arrival`.
    fn bytes_arrived_before(&self, arrival: u64) -> usize {
        self.chunks
            .iter()
            .zip(&self.arrived)
            .filter(|&(_, &arrived)| arrived < arrival)
            .map(|(chunk, _)| chunk.len() * self.row_bytes)
            .sum()
    }

    /// Forgets the boundaries before the first retained row.
    fn forget_dropped_boundaries(&mut self) {
        let start = self.retained_rows().start;
        while self.boundaries.front().is_some_and(|gap| gap.row < start) {
            self.boundaries.pop_front();
        }
    }

    /// Returns the retained rows within `rows` as contiguous spans in row
    /// order.
    pub(crate) fn row_spans(&self, rows: Range<u64>) -> Vec<SampleBatch> {
        let retained = self.retained_rows();
        let (first, last) = (rows.start.max(retained.start), rows.end.min(retained.end));
        if first >= last {
            return Vec::new();
        }
        // The rows of `first..last` a batch of `len` rows from row `at` holds.
        let within = |at: u64, len: usize| {
            let from = first.max(at) - at;
            let to = last.min(at + len as u64).saturating_sub(at);
            (from < to).then_some(from as usize..to as usize)
        };
        let mut spans = Vec::new();
        // The chunk that holds `first` is the last to start at or before it.
        let holder = self.starts.partition_point(|&at| at <= first);
        let chunks = self.chunks.range(holder.saturating_sub(1)..);
        let starts = self.starts.range(holder.saturating_sub(1)..);
        for (batch, &at) in chunks.zip(starts) {
            if at >= last {
                break;
            }
            if let Some(rows) = within(at, batch.len()) {
                spans.push(batch.slice(rows));
            }
        }
        if let Some(rows) = within(self.tail_start, self.coalescer.buffered_len()) {
            spans.push(
                self.coalescer
                    .buffered_rows(rows)
                    .expect("a nonempty buffered tail"),
            );
        }
        (spans.into_iter())
            .map(|span| span.in_run(self.ordinal))
            .collect()
    }

    /// Returns the newest retained row as a one-row batch.
    fn last_row(&self) -> Option<SampleBatch> {
        let buffered = self.coalescer.buffered_len();
        let row = if buffered > 0 {
            self.coalescer.buffered_rows(buffered - 1..buffered)?
        } else {
            let chunk = self.chunks.back()?;
            chunk.slice(chunk.len() - 1..chunk.len())
        };
        Some(row.in_run(self.ordinal))
    }

    /// Returns the run's ordinal, which no other run of its buffer or of the
    /// buffer's frozen copies has. It identifies the run. A frozen copy of a
    /// run has the run's ordinal, and every batch read from the run carries
    /// it as [`SampleBatch::run`] returns it. A run that opens after a
    /// stream is forgotten has a new ordinal, though its batches may carry
    /// the generations of the run before.
    pub fn ordinal(&self) -> u64 {
        self.ordinal
    }

    /// Returns the continuity generations of the batch that opened this run.
    /// Batches that joined the run across a monotonic boundary carry newer
    /// ones, as [`latest_generations`](Self::latest_generations) returns.
    pub fn generations(&self) -> Generations {
        self.generations
    }

    /// Returns the continuity generations of the run's newest batch.
    pub fn latest_generations(&self) -> Generations {
        self.latest
    }

    /// Returns why the run began, such as a new session or time that moved
    /// backward. It stays while the run lives, whatever retention drops.
    pub fn began(&self) -> &RunStart {
        &self.began
    }

    /// Returns each retained [`Gap`] within the run, oldest first. A gap is
    /// retained while the row after it is.
    pub fn boundaries(&self) -> impl DoubleEndedIterator<Item = &Gap> + ExactSizeIterator + '_ {
        self.boundaries.iter()
    }

    /// Returns the row after each retained gap that lies within `rows`.
    pub(crate) fn gap_rows(&self, rows: &Range<u64>) -> Vec<u64> {
        (self.boundaries.iter().map(|gap| gap.row))
            .filter(|row| rows.contains(row))
            .collect()
    }

    /// Returns the retained rows within `rows`, a range of logical positions,
    /// as contiguous batches in row order. Rows outside the retained ones are
    /// left out. Only the newest rows, those not yet frozen into a chunk, are
    /// copied.
    pub fn rows(&self, rows: Range<u64>) -> Vec<SampleBatch> {
        self.row_spans(rows)
    }

    /// Returns the logical positions of the retained rows whose time lies in
    /// `start..=end`, in seconds after the segment's epoch, as
    /// [`SampleBatch::timestamps`] reports them. Time never moves backward
    /// within a run, so the rows are one range. It is empty when no retained
    /// row lies in the window.
    pub fn rows_between(&self, start: f64, end: f64) -> Range<u64> {
        let first = self.first_row_at_or_after(start, false);
        let last = self.first_row_at_or_after(end, true);
        first..last.max(first)
    }

    /// The logical position of the first retained row whose time is at least
    /// `time`, or after it when `strictly`, or the end of the retained rows.
    fn first_row_at_or_after(&self, time: f64, strictly: bool) -> u64 {
        let before = |t: f64| if strictly { t <= time } else { t < time };
        // Time never moves backward, so the chunks that end before `time`
        // come first.
        let ended = self
            .chunks
            .partition_point(|chunk| chunk.timestamps().last().is_some_and(|&t| before(t)));
        if let Some(chunk) = self.chunks.get(ended) {
            let within = chunk.timestamps().partition_point(|&t| before(t));
            return self.starts[ended] + within as u64;
        }
        let buffered = self.coalescer.buffered_len();
        if buffered == 0 {
            return self.tail_start;
        }
        let tail = self
            .coalescer
            .buffered_rows(0..buffered)
            .expect("a nonempty buffered tail");
        self.tail_start + tail.timestamps().partition_point(|&t| before(t)) as u64
    }

    /// Returns when this run last received a batch through
    /// [`Buffer::process_batch`].
    #[cfg(not(target_family = "wasm"))]
    #[cfg_attr(docsrs, doc(cfg(not(target_family = "wasm"))))]
    pub fn last_seen(&self) -> Instant {
        self.last_seen
    }

    /// Returns the metadata of the run's newest batch. Its schema is the
    /// run's, and its segment and rate are the newest.
    pub fn metadata(&self) -> &StreamMetadataSnapshot {
        &self.metadata
    }

    /// Returns the end-of-sample time of the oldest retained row, in seconds
    /// after the segment's epoch, or `None` if no rows remain.
    pub fn first_timestamp(&self) -> Option<f64> {
        let first = self.retained_rows().start;
        self.row_spans(first..first + 1)
            .first()
            .map(|row| row.timestamps()[0])
    }

    /// Returns the end-of-sample time of the newest retained row, in seconds
    /// after the segment's epoch, or `None` if no rows remain.
    pub fn last_timestamp(&self) -> Option<f64> {
        self.last_row().map(|row| row.timestamps()[0])
    }

    /// Returns the sample number of the newest retained row, or `None` if no
    /// rows remain.
    pub fn last_sample_number(&self) -> Option<SampleNumber> {
        self.last_row().map(|row| row.sample_numbers()[0])
    }

    /// Returns the logical positions of the retained rows, counted from the
    /// run's first row.
    pub fn retained_rows(&self) -> Range<u64> {
        self.next_row - self.rows as u64..self.next_row
    }

    /// Returns the bytes of one row, its time, sample number and columns
    /// together at their native widths.
    pub fn row_bytes(&self) -> usize {
        self.row_bytes
    }

    /// Returns the bytes the retained rows hold.
    pub fn bytes(&self) -> usize {
        self.rows * self.row_bytes
    }
}
