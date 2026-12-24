//! Incremental conversion from routed TIO packets to columnar sample batches.
//!
//! [`PacketParser`] applies packets in arrival order. Shared metadata and
//! continuity state validates each stream payload, after which this module
//! decodes its rows and accumulates them into [`SampleBatch`] values.

use crate::decode::state::{DataError, PacketEvent, ParseState, ScannedRows};
use crate::model::continuity::LossSite;
use crate::model::sample::{RowSource, SampleBatch};
use crate::model::schema::{DeviceMetadataSnapshot, MetadataQuery, Record, StreamKey};
use crate::proto::packet::{Checked, Payload};
use crate::proto::proxy::ProxyRx;
use crate::proto::{DeviceRoute, StreamId};
use crate::store::coalesce::BatchCoalescer;
use std::collections::HashMap;
use std::collections::VecDeque;

/// Incremental, route-aware parser for TIO packets.
///
/// The caller owns packet I/O and supplies packets in arrival order. By
/// default each decodable stream-data packet emits one [`SampleBatch`].
/// [`PacketParser::with_batch_rows`] accumulates compatible packets into
/// larger batches for bulk consumers. Boundaries and schema changes always end
/// the current batch.
///
/// Stream data can arrive before the metadata describing it. Such packets
/// produce no rows, and [`PacketParser::take_metadata_queries_for`] returns
/// the metadata the caller must fetch before later packets decode.
///
/// The parser decodes a segment's rows only with that segment's record,
/// which the device sends before the segment's first sample. Rows that
/// arrive without it are lost, and the first batch of the stream once the
/// record is known reports them as a [`Loss`](crate::Loss), unless a change
/// other than a rollover stands for them. A record the parser holds counts
/// only if the device announced its segment since the stream's last rows,
/// by a broadcast, a proxy metadata update or a bootstrap reply.
///
/// For a device that [marks its starts and
/// stops](crate::proto::data::DeviceView::declares_protocol), rows of a
/// segment a start opened, or of one after a close, come as a
/// [`Change::Restarted`](crate::Change::Restarted) with no loss, a reboot
/// among them, and a new session changes nothing of a stream's state, as rows
/// of the last session may still come after it. A new segment that starts
/// before the last rows end comes as a backward step in time. A device whose
/// record declares no revision, the deprecated C firmware, marks neither, so
/// its restarts come as a rollover with a loss of the sample periods between
/// the acquisitions, and its reboots as a
/// [`Change::SessionChanged`](crate::Change::SessionChanged).
///
/// # Examples
///
/// Decode a recorded log packet by packet.
///
/// ```
/// use twinleaf_data::{LogFile, PacketParser};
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
/// let log = LogFile::open(path)?;
/// let mut parser = PacketParser::new(false);
/// let mut rows = 0;
/// for packet in log.packets() {
///     let (_offset, packet) = packet?;
///     parser.push_packet(packet)?;
///     while let Some(batch) = parser.pop_batch() {
///         println!("{}: {} rows", batch.stream_key(), batch.len());
///         rows += batch.len();
///     }
/// }
/// for batch in parser.finish() {
///     rows += batch.len();
/// }
/// assert_eq!(rows, 3);
/// # Ok(())
/// # }
/// ```
pub struct PacketParser {
    state: ParseState,
    batcher: Batcher,
}

impl std::fmt::Debug for PacketParser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PacketParser")
            .field("routes", &self.routes())
            .field("batch_rows", &self.batcher.target_rows)
            .field("ready", &self.batcher.ready.len())
            .finish_non_exhaustive()
    }
}

/// State transition produced by pushing one packet into a [`PacketParser`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketOutcome {
    /// A control packet was applied without producing sample rows.
    Applied,
    /// Stream data is valid so far but cannot be decoded until metadata arrives.
    WaitingForMetadata,
    /// The stream has a column of a type this build cannot decode, so its
    /// rows are refused.
    Unsupported,
    /// A disconnect dropped the metadata of the devices behind it, which the
    /// parser learns again. Their streams keep their last rows, so rows
    /// after the disconnect report what was lost, or a new session, against
    /// them. A stream starts over as
    /// [`Change::Initial`](crate::Change::Initial) says, as when
    /// another device answers, and rows in another segment are told as
    /// [`Change::Restarted`](crate::Change::Restarted) says.
    Reset,
    /// The packet contained this many validated sample rows.
    Rows(usize),
}

impl PacketOutcome {
    /// Returns the number of sample rows the packet carried, or zero for any
    /// other outcome.
    pub fn row_count(self) -> usize {
        match self {
            Self::Rows(count) => count,
            _ => 0,
        }
    }
}

/// A parser's decoding state at one point in a packet sequence.
///
/// Taken with [`PacketParser::checkpoint`] and resumed with
/// [`PacketParser::replay_from`] to decode a log from the middle.
#[derive(Clone)]
pub(crate) struct ParserCheckpoint(ParseState);

impl PacketParser {
    fn from_state(state: ParseState) -> Self {
        Self {
            state,
            batcher: Batcher::new(),
        }
    }

    /// Creates a parser for packets whose routes are absolute.
    ///
    /// If `ignore_session` is `false`, a heartbeat that reports a new session
    /// discards the device's metadata and starts discovery again.
    pub fn new(ignore_session: bool) -> Self {
        Self::from_state(ParseState::new(ignore_session))
    }

    /// Accumulates about `rows` decoded samples per stream before emitting a
    /// batch. Boundaries and schema changes always end a batch.
    ///
    /// # Panics
    ///
    /// Panics if `rows` is zero.
    pub fn with_batch_rows(mut self, rows: usize) -> Self {
        assert!(rows > 0, "batch row target must be nonzero");
        self.batcher.target_rows = Some(rows);
        self
    }

    /// Applies one port-relative packet and advances the decoding state.
    ///
    /// Missing metadata is reported as [`PacketOutcome::WaitingForMetadata`],
    /// and [`PacketParser::take_metadata_queries_for`] says what to fetch.
    /// Completed batches are available through [`PacketParser::pop_batch`].
    ///
    /// # Errors
    ///
    /// Returns a [`DataError`] if stream data contradicts the metadata
    /// retained for its stream. The packet's rows are dropped, and the
    /// metadata stays for later packets.
    pub fn push_packet<'a>(
        &mut self,
        packet: impl Into<Checked<'a>>,
    ) -> Result<PacketOutcome, DataError> {
        let Self { state, batcher } = self;
        Ok(match apply(state, batcher, packet.into())? {
            PacketEvent::Applied => PacketOutcome::Applied,
            PacketEvent::WaitingForMetadata => PacketOutcome::WaitingForMetadata,
            PacketEvent::Unsupported => PacketOutcome::Unsupported,
            PacketEvent::Reset => PacketOutcome::Reset,
            PacketEvent::Rows(rows) => PacketOutcome::Rows(batcher.queue(rows)),
        })
    }

    /// Applies one packet and validates its rows without decoding sample
    /// values.
    ///
    /// The scanning counterpart of [`push_packet`](Self::push_packet). It
    /// produces no batches and returns the same errors.
    pub(crate) fn scan_packet<'a>(
        &'a mut self,
        packet: Checked<'a>,
    ) -> Result<Option<ScannedRows<'a>>, DataError> {
        Ok(match apply(&mut self.state, &mut self.batcher, packet)? {
            PacketEvent::Rows(rows) => Some(rows),
            PacketEvent::Applied
            | PacketEvent::WaitingForMetadata
            | PacketEvent::Unsupported
            | PacketEvent::Reset => None,
        })
    }

    /// Captures the decoding state reached so far.
    pub(crate) fn checkpoint(&self) -> ParserCheckpoint {
        ParserCheckpoint(self.state.clone())
    }

    /// Creates a parser from a captured state, as if it had read every packet
    /// before the checkpoint.
    pub(crate) fn replay_from(checkpoint: &ParserCheckpoint) -> Self {
        Self::from_state(checkpoint.0.clone())
    }

    /// Removes and returns the oldest completed batch.
    pub fn pop_batch(&mut self) -> Option<SampleBatch> {
        self.batcher.ready.pop_front()
    }

    /// Ends every partially accumulated batch without resetting metadata.
    /// [`pop_batch`](Self::pop_batch) then returns them.
    pub fn flush(&mut self) {
        self.batcher.flush();
    }

    /// Flushes accumulated samples and returns every completed batch.
    pub fn finish(mut self) -> Vec<SampleBatch> {
        self.flush();
        self.batcher.ready.into()
    }

    /// Forgets device metadata at and below the absolute route `subtree`.
    /// Every partial batch ends, and only the subtree's routes discover their
    /// metadata again.
    pub fn reset_subtree(&mut self, subtree: DeviceRoute) {
        self.flush();
        self.state.reset(|route| route.starts_with(&subtree));
    }

    /// Tells the parser that packets received for it were dropped before
    /// they reached it, as by a receiver whose queue had no room for them.
    /// The rows each stream loses before its next rows then count as
    /// dropped by the receiver, in
    /// [`Loss::dropped_samples`](crate::Loss::dropped_samples).
    pub fn note_dropped_packets(&mut self) {
        self.state.blame(LossSite::Receiver, |_| true);
    }

    /// Drops the device metadata of the absolute route `route` alone to learn
    /// it again, as a disconnect does for its subtree. Each stream keeps its
    /// last rows, so the rows after report what was lost, or a new session,
    /// against them, as [`PacketOutcome::Reset`] says.
    pub fn relearn_route(&mut self, route: DeviceRoute) {
        self.flush();
        self.state.relearn(|device| *device == route);
    }

    /// Takes the pending metadata query for `route`, creating the route's
    /// state if it has none. The list is empty while a query is outstanding
    /// or when nothing is missing. The caller answers each query with
    /// [`apply_metadata_reply`](Self::apply_metadata_reply) or
    /// [`fail_metadata_query`](Self::fail_metadata_query).
    pub fn take_metadata_queries_for(&mut self, route: DeviceRoute) -> Vec<MetadataQuery> {
        self.state.take_metadata_queries_for(route)
    }

    /// Applies the `dev.metadata` reply to `query`. Records the reply leaves
    /// out stay missing, and the next query asks for them. A reply to a stale
    /// query is ignored.
    pub fn apply_metadata_reply(&mut self, query: MetadataQuery, reply: &[u8]) {
        self.state.apply_metadata_reply(query, reply)
    }

    /// Merges `record` into the state of the absolute route `route` as the
    /// device's own broadcast of it would.
    pub(crate) fn learn(&mut self, route: DeviceRoute, record: Record) {
        self.state.learn(route, record);
    }

    /// Gives up on `query` and arms discovery for its route again. Returns
    /// `false` if a reset or a new session had already made the query stale.
    pub fn fail_metadata_query(&mut self, query: MetadataQuery) -> bool {
        self.state.fail_metadata_query(query)
    }

    /// Returns the complete metadata for an absolute route, or `None` until
    /// all of it has arrived.
    pub fn metadata(&self, route: DeviceRoute) -> Option<DeviceMetadataSnapshot> {
        self.state.metadata(route)
    }

    /// Returns the route's metadata generation. It moves on when a query
    /// completes or fails and when the route relearns or resets.
    pub fn metadata_generation(&self, route: DeviceRoute) -> Option<u32> {
        self.state.metadata_generation(route)
    }

    /// Returns the route's current metadata revision without building a
    /// snapshot.
    #[cfg(test)]
    pub(super) fn metadata_revision(&self, route: DeviceRoute) -> Option<u32> {
        self.state.metadata_revision(route)
    }

    /// Returns the complete metadata of the absolute route `route` if it was
    /// revised since this call last returned it. The flag says this call
    /// returned none since the parser last forgot the route.
    pub fn revised_metadata(
        &mut self,
        route: DeviceRoute,
    ) -> Option<(bool, DeviceMetadataSnapshot)> {
        self.state.revised_metadata(route)
    }

    /// Returns the absolute routes this parser holds state for.
    pub fn routes(&self) -> Vec<DeviceRoute> {
        self.state.routes()
    }
}

/// Applies `packet` to `state`. A proxy's marker packet becomes a note. A
/// link status of a disconnect or a stop makes the routes of the subtree its
/// route names learn their metadata again, blames the link for what their
/// streams lose and ends every partial batch. Any other status changes
/// nothing. A count of dropped packets blames the proxy for what its stream
/// loses. Every other packet goes to the state machine.
fn apply<'a>(
    state: &'a mut ParseState,
    batcher: &mut Batcher,
    packet: Checked<'a>,
) -> Result<PacketEvent<'a>, DataError> {
    let route = packet.route();
    let payload = packet.payload();
    if let Some(status) = payload.link_status() {
        if !status.forgets_device() {
            return Ok(PacketEvent::Applied);
        }
        state.relearn(|device| device.starts_with(&route));
        state.blame(LossSite::Link, |device| device.starts_with(&route));
        batcher.flush();
        return Ok(PacketEvent::Reset);
    }
    match payload {
        Payload::ProxyRx(ProxyRx::Dropped { stream_id, .. }) => {
            note_proxy_dropped(state, route, StreamId::new(stream_id));
            Ok(PacketEvent::Applied)
        }
        _ => state.apply_packet(route, payload, packet.payload_bytes()),
    }
}

/// Tells `state` that the proxy dropped packets of stream `stream_id` of
/// `route`. The rows the stream loses before its next rows count as dropped
/// by the proxy.
fn note_proxy_dropped(state: &mut ParseState, route: DeviceRoute, stream_id: StreamId) {
    state.blame_stream(route, stream_id, LossSite::Proxy);
}

/// The batching half of the parser. It is not part of a [`ParserCheckpoint`],
/// and a replayed parser starts with no partial batches.
struct Batcher {
    target_rows: Option<usize>,
    pending: HashMap<StreamKey, BatchCoalescer>,
    ready: VecDeque<SampleBatch>,
}

impl Batcher {
    fn new() -> Self {
        Self {
            target_rows: None,
            pending: HashMap::new(),
            ready: VecDeque::new(),
        }
    }

    /// Decodes validated rows into their stream's coalescer and collects the
    /// batches it completes. Returns the number of rows.
    fn queue(&mut self, input: ScannedRows<'_>) -> usize {
        let rows = input.len();
        let key = input.stream_key();
        let global_generation = input.generations().global;
        // A stream's own continuity is the coalescer's business; the parser only
        // enforces the rule spanning streams: a pending batch must never straddle a
        // bump of the shared generations, so everything from the older generation emits
        // first, preserving arrival order at the bump.
        if self.pending.values().any(|c| {
            c.buffered_generations()
                .is_some_and(|e| e.global != global_generation)
        }) {
            self.flush();
        }

        let target_rows = self.target_rows;
        self.pending
            .entry(key)
            .or_insert_with(|| BatchCoalescer::new(target_rows))
            .push(&input);
        self.drain(key);

        rows
    }

    /// Ends every partially accumulated batch, in stream key order.
    fn flush(&mut self) {
        let mut keys: Vec<_> = self.pending.keys().copied().collect();
        keys.sort_unstable();
        for key in keys {
            self.pending
                .get_mut(&key)
                .expect("key came from the map")
                .finish_buffered_batch();
            self.drain(key);
        }
    }

    fn drain(&mut self, key: StreamKey) {
        let Some(coalescer) = self.pending.get_mut(&key) else {
            return;
        };
        while let Some(batch) = coalescer.next_completed_batch() {
            self.ready.push_back(batch);
        }
    }
}
