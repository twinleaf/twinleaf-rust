//! A data stream: what it carries, what it is acquiring, and what it sends.
//!
//! The definition is static, the segment ring is the acquisition, and the
//! publisher turns issued samples into packets. A slice of streams is what a
//! device describes itself with.

use twinleaf_proto::data::{self, DataType, FilterType, MetadataFlags, CURRENT_SEGMENT};
use twinleaf_proto::{ColumnId, SegmentId, StreamId};

use super::filter::{Filter, MAX_COLUMNS};
use super::metadata::Streams;
use super::publisher::{Publisher, MAX_SAMPLE_BYTES};
use super::segments::{Busy, Params, Segment, Segments, Timeref};
use crate::rpc::Named;
use crate::Sink;

/// One column of a stream's sample.
pub struct ColumnDef {
    /// Column name.
    pub name: &'static str,
    /// Units of the value.
    pub units: &'static str,
    /// How the value is encoded.
    pub data_type: DataType,
    /// What the column is.
    pub description: &'static str,
    /// The names of its values, which only an unsigned integer column has.
    pub names: Named,
}

/// What a stream carries: its name and the columns of one sample.
pub struct StreamDef {
    /// Stream name.
    pub name: &'static str,
    /// Columns, in the order they are packed into a sample.
    pub columns: &'static [ColumnDef],
}

impl StreamDef {
    /// Bytes of one packed sample.
    pub const fn sample_size(&self) -> usize {
        let mut size = 0;
        let mut index = 0;
        while index < self.columns.len() {
            size += self.columns[index].data_type.size();
            index += 1;
        }
        size
    }

    /// Columns the anti-alias filter holds state for.
    pub const fn float_columns(&self) -> usize {
        float_columns(self.columns)
    }

    /// Columns that name their values, `None` past [`MAX_NAMED`] or if one is not an unsigned
    /// integer of at most 64 bits, which a decimated stream could not reduce.
    pub const fn named(&self) -> Option<usize> {
        let (mut count, mut index) = (0, 0);
        while index < self.columns.len() {
            let column = &self.columns[index];
            let named = !matches!(column.names, Named::None);
            let reducible = column.data_type.value() & 0x0F == 0 && column.data_type.size() <= 8;
            if named && !reducible {
                return None;
            }
            count += named as usize;
            index += 1;
        }
        if count > MAX_NAMED {
            return None;
        }
        Some(count)
    }
}

/// Columns of one stream that name their values, at most.
pub const MAX_NAMED: usize = 4;

/// Columns a filter holds state for, which is how a board sizes the one its
/// stream declares.
pub const fn float_columns(columns: &[ColumnDef]) -> usize {
    let mut count = 0;
    let mut index = 0;
    while index < columns.len() {
        if columns[index].data_type.value() == DataType::F32.value() {
            count += 1;
        }
        index += 1;
    }
    count
}

/// Columns of `streams` whose values they name, as a board's description counts them. A board
/// whose stream [`StreamDef::named`] refuses fails to build, as this panics.
pub const fn named_columns(streams: &[&StreamDef]) -> usize {
    let (mut count, mut stream) = (0, 0);
    while stream < streams.len() {
        let Some(named) = streams[stream].named() else {
            panic!("a stream names at most MAX_NAMED columns, each an unsigned integer of at most 64 bits");
        };
        count += named;
        stream += 1;
    }
    count
}

/// What a stream's named columns have held over the window so far, bits ORed and a choice at its
/// least, from the first sample after it last ended.
#[derive(Default)]
struct Window {
    kept: [u64; MAX_NAMED],
    open: bool,
}

/// One data stream with `N` segments.
pub struct DataStream<const N: usize> {
    id: StreamId,
    def: &'static StreamDef,
    segments: Segments<N>,
    publisher: Publisher,
    filter: &'static mut dyn Filter,
    tuned: Option<SegmentId>,
    window: Option<Window>,
}

impl<const N: usize> DataStream<N> {
    /// A stopped stream decimating through `filter`, `None` if its sample does
    /// not fit a packet, [`StreamDef::named`] refuses it, or it has more than
    /// [`MAX_COLUMNS`] float columns for a filter to hold; an unfiltered stream has no such limit.
    pub fn new(
        id: StreamId,
        def: &'static StreamDef,
        filter: &'static mut dyn Filter,
        params: Params,
    ) -> Option<Self> {
        let fits = (1..=MAX_SAMPLE_BYTES).contains(&def.sample_size());
        let filterable = def.float_columns() <= MAX_COLUMNS || filter.kind() == FilterType::NONE;
        let named = def.named()?;
        (fits && filterable).then(|| Self {
            id,
            def,
            segments: Segments::new(params),
            publisher: Publisher::new(),
            filter,
            tuned: None,
            window: (named > 0).then(Window::default),
        })
    }

    /// Send a packet once it holds `bytes` of samples rather than when full.
    pub fn batched(mut self, bytes: usize) -> Self {
        self.publisher = Publisher::with_capacity(bytes);
        self
    }

    /// Sample bytes in the packet being filled.
    pub fn staged(&self) -> usize {
        self.publisher.staged()
    }

    /// The stream id.
    pub fn id(&self) -> StreamId {
        self.id
    }

    /// What the stream carries.
    pub fn def(&self) -> &'static StreamDef {
        self.def
    }

    /// The decimation filter its declaration names.
    pub fn filter(&self) -> FilterType {
        self.filter.kind()
    }

    /// Begin acquiring, with sample zero at `timeref`, sending its segment's record.
    pub fn start(&mut self, timeref: Timeref, out: &mut impl Sink) -> Result<(), Busy> {
        self.segments.start(timeref)?;
        self.filter.prime();
        self.tuned = None;
        if let Some(window) = &mut self.window {
            window.open = false;
        }
        self.opened(out);
        Ok(())
    }

    /// Stop acquiring, sending what is staged and then the record that closes the segment.
    pub fn stop(&mut self, out: &mut impl Sink) {
        if self.segments.stop() {
            let record = self.segments.current().record(self.id, self.filter.kind());
            self.publisher.record(record, MetadataFlags::UPDATE, out);
        }
    }

    /// Acquire with `params` from the next segment on.
    pub fn retune(&mut self, params: Params, out: &mut impl Sink) {
        self.segments.retune(params);
        self.opened(out);
    }

    /// Begin a new segment with the same parameters.
    pub fn rollover(&mut self, out: &mut impl Sink) {
        self.segments.rollover();
        self.opened(out);
    }

    /// Mark every segment opened from here on as begun while the time
    /// reference's pulses were absent.
    pub fn set_holdover(&mut self, holdover: bool) {
        self.segments.set_holdover(holdover);
    }

    /// Name second `from` of the current time reference `to` from the next
    /// segment on.
    pub fn relabel(&mut self, from: u32, to: Timeref, out: &mut impl Sink) {
        self.segments.relabel(from, to);
        self.opened(out);
    }

    /// Publish one sample of [`StreamDef::sample_size`] bytes, packed in column
    /// order. A decimated segment of a filtered stream publishes the anti-alias
    /// output for its [`DataType::F32`] columns, and of any stream each named
    /// column held over its window, which a segment change carries on and a stop
    /// drops. Everything else goes out as it came.
    pub fn push(&mut self, sample: &[u8], out: &mut impl Sink) {
        let Some(issued) = self.segments.issue() else {
            return;
        };
        self.opened(out);
        let segment = self
            .segments
            .get(issued.segment)
            .expect("the segment issuing is in the ring");
        let cutoff = segment.params().cutoff(self.filter.kind());
        if self.tuned != Some(issued.segment) {
            self.tuned = Some(issued.segment);
            self.filter
                .setup(cutoff / segment.params().rate.get() as f32);
        }
        if cutoff <= 0.0 && self.window.is_none() {
            self.publisher.push(issued, self.id, sample, out);
            return;
        }
        let mut buf = [0u8; MAX_SAMPLE_BYTES];
        let filter = (cutoff > 0.0).then_some(&mut *self.filter as &mut dyn Filter);
        let ends = issued.output.is_some();
        let sample = filtered(
            self.def,
            sample,
            filter,
            self.window.as_mut(),
            ends,
            &mut buf,
        );
        self.publisher.push(issued, self.id, sample, out);
    }

    /// Advance past `count` samples without publishing them, first sending the rows before them.
    pub fn skip(&mut self, count: u32, out: &mut impl Sink) {
        self.publisher.flush(out);
        self.segments.skip(count);
        self.opened(out);
    }

    /// Send the packet being filled, if there is one.
    pub fn flush(&mut self, out: &mut impl Sink) {
        self.publisher.flush(out);
    }

    /// Send the record the current segment owes.
    fn opened(&mut self, out: &mut impl Sink) {
        if let Some((segment, flags)) = self.segments.opened() {
            self.publisher
                .record(segment.record(self.id, self.filter.kind()), flags, out);
        }
    }

    /// The segment a host asks about: the one its samples arrive on.
    pub fn current(&self) -> &Segment {
        self.segments.current()
    }

    /// The stream record. There is no retransmission buffer, so it offers no
    /// buffered samples.
    pub fn record(&self) -> data::Stream<'_> {
        data::Stream {
            stream_id: self.id,
            n_columns: self.def.columns.len() as u8,
            n_segments: N as u8,
            sample_size: self.def.sample_size() as u16,
            buf_samples: 0,
            name: self.def.name,
        }
    }

    /// A segment record, with [`CURRENT_SEGMENT`] naming the one acquiring.
    pub fn segment(&self, index: u8) -> Option<data::Segment<'_>> {
        match index {
            CURRENT_SEGMENT => Some(self.segments.current().record(self.id, self.filter.kind())),
            index => Some(
                self.segments
                    .get(SegmentId::new(index))?
                    .record(self.id, self.filter.kind()),
            ),
        }
    }

    /// A column record.
    pub fn column(&self, index: u8) -> Option<data::Column<'_>> {
        let column = self.def.columns.get(usize::from(index))?;
        Some(data::Column {
            stream_id: self.id,
            index: ColumnId::new(index),
            data_type: column.data_type,
            name: column.name,
            units: column.units,
            description: column.description,
        })
    }
}

/// A device's streams, in the order it describes them.
impl<const N: usize> Streams for [DataStream<N>] {
    fn ids(&self) -> impl Iterator<Item = u8> {
        self.iter().map(|stream| stream.id.value())
    }

    fn stream(&self, stream_id: u8) -> Option<data::Stream<'_>> {
        Some(find(self, stream_id)?.record())
    }

    fn segment(&self, stream_id: u8, index: u8) -> Option<data::Segment<'_>> {
        find(self, stream_id)?.segment(index)
    }

    fn column(&self, stream_id: u8, index: u8) -> Option<data::Column<'_>> {
        find(self, stream_id)?.column(index)
    }
}

/// Hold a sample's named columns over the `window` that `ends` at a sample published and filter its
/// float columns through `filter`, into `buf`, and hand back what to publish. A sample not of its
/// stream's size passes as it came.
fn filtered<'a>(
    def: &StreamDef,
    sample: &'a [u8],
    filter: Option<&mut dyn Filter>,
    window: Option<&mut Window>,
    ends: bool,
    buf: &'a mut [u8; MAX_SAMPLE_BYTES],
) -> &'a [u8] {
    if sample.len() != def.sample_size() {
        return sample;
    }
    let buf = &mut buf[..sample.len()];
    buf.copy_from_slice(sample);
    let columns = || {
        def.columns.iter().scan(0, |offset, column| {
            let at = *offset;
            *offset += column.data_type.size();
            Some((at..*offset, column))
        })
    };
    if let Some(window) = window {
        let open = window.open;
        columns()
            .filter(|(_, column)| column.names != Named::None)
            .zip(&mut window.kept)
            .for_each(|((at, column), kept)| {
                let mut value = [0u8; 8];
                value[..at.len()].copy_from_slice(&buf[at.clone()]);
                let value = u64::from_le_bytes(value);
                let held = match column.names {
                    Named::Bits(_) => *kept | value,
                    Named::Choice(_) => (*kept).min(value),
                    Named::None => value,
                };
                *kept = if open { held } else { value };
                buf[at.clone()].copy_from_slice(&kept.to_le_bytes()[..at.len()]);
            });
        window.open = !ends;
    }
    let Some(filter) = filter else {
        return buf;
    };
    let floats = || {
        columns()
            .filter(|(_, column)| column.data_type == DataType::F32)
            .map(|(at, _)| at.start)
    };
    let mut columns = [0.0; MAX_COLUMNS];
    for (value, at) in columns.iter_mut().zip(floats()) {
        *value = f32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], buf[at + 3]]);
    }
    filter.sample(&mut columns[..def.float_columns()]);
    for (value, at) in columns.iter().zip(floats()) {
        buf[at..at + 4].copy_from_slice(&value.to_le_bytes());
    }
    buf
}

fn find<const N: usize>(streams: &[DataStream<N>], stream_id: u8) -> Option<&DataStream<N>> {
    streams.iter().find(|stream| stream.id.value() == stream_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::filter::{self, Butterworth4};
    use crate::data::SegmentState;
    use core::cell::Cell;
    use core::num::NonZeroU32;
    use core::ops::Range;
    use proptest::prelude::*;
    use proptest::strategy::ValueTree;
    use proptest_state_machine::{prop_state_machine, ReferenceStateMachine, StateMachineTest};
    use std::collections::BTreeMap;
    use std::rc::Rc;
    use twinleaf_proto::contract::{self, Observed, Sender};
    use twinleaf_proto::data::{Metadata, SegmentFlags, SAMPLE_HEADER_SIZE};
    use twinleaf_proto::packet::{Packet, PacketType, PacketView};
    use twinleaf_proto::sync::Epoch;
    use twinleaf_proto::{DeviceRoute, SessionId};

    const INPUT: ColumnDef = ColumnDef {
        name: "input",
        units: "",
        data_type: DataType::U32,
        description: "The board's count of its samples",
        names: Named::None,
    };

    const LEVEL: ColumnDef = ColumnDef {
        name: "level",
        units: "V",
        data_type: DataType::F32,
        description: "A level",
        names: Named::None,
    };

    const ROW: StreamDef = StreamDef {
        name: "row",
        columns: &[INPUT, LEVEL],
    };

    const SIZE: usize = ROW.sample_size();
    const RING: usize = 3;
    const STREAM: StreamId = StreamId::new(1);
    /// The second of the time reference a start names sample zero.
    const START: u32 = 1000;
    /// The second of the time reference a relabel names anew.
    const FROM: u32 = 5000;
    /// What a spy adds to a float it filters, for each unit of its corner.
    const MARK: f32 = 1024.0;

    /// A filter that marks each float it filters with the corner it was set to, and counts the
    /// times it starts afresh.
    struct Spy {
        kind: FilterType,
        corner: f32,
        primes: Rc<Cell<u32>>,
    }

    impl Filter for Spy {
        fn setup(&mut self, cutoff: f32) {
            self.corner = cutoff;
        }

        fn prime(&mut self) {
            self.primes.set(self.primes.get() + 1);
        }

        fn sample(&mut self, columns: &mut [f32]) {
            assert_ne!(
                self.kind,
                FilterType::NONE,
                "an unfiltered stream ran its filter"
            );
            columns
                .iter_mut()
                .for_each(|value| *value += self.corner * MARK);
        }

        fn kind(&self) -> FilterType {
            self.kind
        }
    }

    /// Every packet a stream sent, with the board's samples it went out among.
    #[derive(Default)]
    struct Sent {
        packets: Vec<(Range<u64>, Vec<u8>)>,
        at: Range<u64>,
    }

    impl Sink for Sent {
        fn send(&mut self, packet: &[u8]) {
            self.packets.push((self.at.clone(), packet.to_vec()));
        }
    }

    /// A packet a stream sent: a segment record with its flags, or rows.
    enum Heard<'a> {
        Record(data::Segment<'a>, MetadataFlags),
        Rows(data::Samples<'a>),
    }

    fn heard(packet: &[u8]) -> Heard<'_> {
        let (view, _) = PacketView::parse_prefix(packet).unwrap();
        if view.header.ptype != PacketType::METADATA {
            return Heard::Rows(data::Samples::parse(view.header, view.payload).unwrap());
        }
        match Metadata::parse(view.payload) {
            Some((Metadata::Segment(record), flags)) => Heard::Record(record, flags),
            Some((Metadata::Device(_) | Metadata::Stream(_) | Metadata::Column(_), _)) | None => {
                panic!("a stream sends rows and segment records")
            }
        }
    }

    fn recorded(packet: &[u8]) -> data::Segment<'_> {
        match heard(packet) {
            Heard::Record(record, _) => record,
            Heard::Rows(_) => panic!("a record"),
        }
    }

    /// One sample a row carries: its segment, its number, and its columns.
    #[derive(Debug, Clone, Copy, PartialEq)]
    struct Row {
        segment: u8,
        number: i64,
        input: u32,
        level: f32,
    }

    fn params(rate: u32, decimation: u32, enabled: bool) -> Params {
        Params {
            rate: NonZeroU32::new(rate).unwrap(),
            decimation: NonZeroU32::new(decimation).unwrap(),
            enabled,
        }
    }

    /// What a board does with its stream next.
    #[derive(Debug, Clone)]
    enum Step {
        /// The board takes this many samples.
        Push(u32),
        /// It loses this many.
        Skip(u32),
        /// The stream acquires with these from its next segment, at the rate the board samples.
        Retune(Params),
        /// It begins a new segment.
        Rollover,
        /// Its time reference is named this many seconds on from its next segment.
        Relabel(i32),
        /// The time reference's pulses are absent, or back.
        Holdover(bool),
        /// It begins acquiring on a new time reference.
        Start,
        /// It stops.
        Stop,
        /// It sends the packet it is filling.
        Flush,
    }

    /// A combination of the stream's states at which a law is at risk.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Target {
        /// A gap while rows are staged.
        GapWhileStaged,
        /// A retune on a whole second of a segment that has issued, so its switch is due at once.
        RetuneOnSecond,
        /// A rollover while rows are staged, so its switch closes a partial packet.
        RolloverWhileStaged,
        /// A stop while a switch is due.
        StopWhileSwitching,
        /// A relabel while a switch is due.
        RelabelWhileSwitching,
        /// Holdover changes while a switch is due.
        HoldoverWhileSwitching,
        /// A segment opens on an id the ring used before.
        RingWrap,
        /// A decimated segment a switch opened publishes its first row.
        DecimatedFirstRow,
        /// A start while acquiring.
        StartWhileAcquiring,
    }

    /// A stream as the steps leave it: its shape, its segment, the switch due, and the targets
    /// reached on the way.
    #[derive(Debug, Clone)]
    struct Bench {
        capacity: usize,
        kind: FilterType,
        on: bool,
        issued: u64,
        tune: Params,
        switched: bool,
        pending: Option<(u64, Params)>,
        /// Whether the segment issuing has issued its last sample before the switch due.
        done: bool,
        staged: bool,
        opened: usize,
        reached: Vec<Target>,
    }

    impl Bench {
        fn reach(&mut self, target: Target, when: bool) {
            if when {
                self.reached.push(target);
            }
        }

        /// The next whole second of the segment issuing.
        fn second(&self) -> u64 {
            let rate = u64::from(self.tune.rate.get());
            self.issued.div_ceil(rate) * rate
        }

        /// Whether the segment issuing has issued whole seconds, and nothing is due.
        fn on_second(&self) -> bool {
            self.on && self.pending.is_none() && self.issued > 0 && self.issued == self.second()
        }

        fn open(&mut self) {
            self.opened += 1;
            self.reach(Target::RingWrap, self.opened > RING);
        }

        /// A change lands on the next segment, `tune` retuning it.
        fn change(&mut self, tune: Option<Params>) {
            if !self.on {
                self.tune = tune.unwrap_or(self.tune);
                return;
            }
            match self.pending {
                Some((at, next)) => self.pending = Some((at, tune.unwrap_or(next))),
                None if self.issued == 0 => self.tune = tune.unwrap_or(self.tune),
                None => self.pending = Some((self.second(), tune.unwrap_or(self.tune))),
            }
        }

        /// The stream issues one sample, publishing it if `pushing`.
        fn sample(&mut self, pushing: bool) {
            if let Some((_, tune)) = self.pending.filter(|&(at, _)| at == self.issued) {
                (self.issued, self.tune, self.pending) = (0, tune, None);
                (self.switched, self.staged, self.done) = (true, false, false);
                self.open();
            }
            let rate = u64::from(self.tune.rate.get());
            let decimation = u64::from(self.tune.decimation.get());
            self.staged &= self.issued == 0 || !self.issued.is_multiple_of(rate);
            self.issued += 1;
            let row = pushing && self.tune.enabled && self.issued.is_multiple_of(decimation);
            self.reach(
                Target::DecimatedFirstRow,
                row && self.switched && self.issued == decimation && decimation > 1,
            );
            self.staged |= row;
            self.done = self.pending.is_some_and(|(at, _)| at == self.issued);
            self.staged &= !self.done;
        }
    }

    /// The steps a board takes next, drawn toward the targets its stream is near.
    struct Benches;

    impl ReferenceStateMachine for Benches {
        type State = Bench;
        type Transition = Step;

        fn init_state() -> BoxedStrategy<Bench> {
            let rates = prop::sample::select(&[1u32, 10, 100][..]);
            let capacities = prop::sample::select(&[1, 2 * SIZE + 3, Packet::MAX_SIZE][..]);
            let kinds = prop::sample::select(&[FilterType::NONE, FilterType::IIR_BW_LPF4][..]);
            (rates, capacities, kinds, 1..=3u32)
                .prop_map(|(rate, capacity, kind, decimation)| Bench {
                    capacity,
                    kind,
                    on: false,
                    issued: 0,
                    tune: params(rate, decimation, true),
                    switched: false,
                    pending: None,
                    done: false,
                    staged: false,
                    opened: 0,
                    reached: Vec::new(),
                })
                .boxed()
        }

        fn transitions(bench: &Bench) -> BoxedStrategy<Step> {
            let near = |when: bool, weight: u32| if when { weight } else { 1 };
            let (on, switching) = (bench.on, bench.pending.is_some());
            let rate = bench.tune.rate.get();
            let retune = || {
                (1..=3u32, prop::bool::weighted(0.8)).prop_map(move |(decimation, enabled)| {
                    Step::Retune(params(rate, decimation, enabled))
                })
            };
            prop_oneof![
                near(!on, 8) => Just(Step::Start),
                near(on, 10) => (1..16u32).prop_map(Step::Push),
                near(bench.staged, 4) => (1..4u32).prop_map(Step::Skip),
                near(on, 3) => retune(),
                near(bench.on_second(), 16) => retune(),
                near(bench.staged && !switching, 3) => Just(Step::Rollover),
                near(switching, 4) => (-5..=5i32).prop_map(Step::Relabel),
                near(switching, 3) => any::<bool>().prop_map(Step::Holdover),
                near(switching, 3) => Just(Step::Stop),
                1 => Just(Step::Flush),
            ]
            .boxed()
        }

        fn apply(mut bench: Bench, step: &Step) -> Bench {
            let (on, switching) = (bench.on, bench.pending.is_some());
            match *step {
                Step::Push(count) => (0..count).filter(|_| on).for_each(|_| bench.sample(true)),
                Step::Skip(count) => {
                    bench.reach(Target::GapWhileStaged, bench.staged);
                    bench.staged = false;
                    (0..count).filter(|_| on).for_each(|_| bench.sample(false));
                }
                Step::Retune(params) => {
                    bench.reach(Target::RetuneOnSecond, bench.on_second());
                    bench.change(Some(params));
                }
                Step::Rollover => {
                    bench.reach(Target::RolloverWhileStaged, bench.staged && !switching);
                    bench.change(None);
                }
                Step::Relabel(_) => {
                    bench.reach(Target::RelabelWhileSwitching, switching);
                    bench.change(None);
                }
                Step::Holdover(_) => bench.reach(Target::HoldoverWhileSwitching, switching),
                Step::Start => {
                    bench.reach(Target::StartWhileAcquiring, on);
                    if !on {
                        (bench.on, bench.issued, bench.switched, bench.done) =
                            (true, 0, false, false);
                        bench.open();
                    }
                }
                Step::Stop => {
                    bench.reach(Target::StopWhileSwitching, switching);
                    bench.tune = bench.pending.map_or(bench.tune, |(_, tune)| tune);
                    (bench.on, bench.pending, bench.staged, bench.done) =
                        (false, None, false, false);
                }
                Step::Flush => bench.staged = false,
            }
            bench
        }
    }

    /// A board's stream, all it sent, and what the board knows of its samples and changes.
    struct World {
        stream: DataStream<RING>,
        sent: Sent,
        prelude: Vec<Vec<u8>>,
        rate: u32,
        room: usize,
        acquiring: bool,
        input: u64,
        /// The sample at second zero of each time reference, by its session.
        zeros: BTreeMap<u32, i64>,
        reference: Timeref,
        sessions: u32,
        tune: Params,
        holdover: bool,
        /// Each holdover since the last change.
        holdovers: Vec<bool>,
        expected: Vec<Row>,
        matched: usize,
        flushed: Vec<usize>,
        starts: u32,
        primes: Rc<Cell<u32>>,
        judged: usize,
        latest: Option<usize>,
        populated: Option<usize>,
        /// Whether a change has yet to open its segment.
        due: bool,
        /// Whether the segment issuing has issued nothing.
        fresh: bool,
    }

    impl World {
        fn new(bench: &Bench) -> Self {
            let primes = Rc::new(Cell::new(0));
            let spy = Box::leak(Box::new(Spy {
                kind: bench.kind,
                corner: 0.0,
                primes: primes.clone(),
            }));
            let stream = DataStream::new(STREAM, &ROW, spy, bench.tune)
                .unwrap()
                .batched(bench.capacity);
            let device = Metadata::Device(data::Device {
                session: SessionId::new(1),
                n_streams: 1,
                name: "d",
                serial: "S",
                firmware: "f",
                protocol: twinleaf_proto::PROTOCOL,
            });
            let prelude = [device, Metadata::Stream(stream.record())]
                .iter()
                .map(|record| {
                    let mut buf = [0; Packet::MAX_SIZE];
                    let len = record.write(MetadataFlags::UPDATE, &mut buf).unwrap();
                    buf[..len].to_vec()
                })
                .collect();
            Self {
                stream,
                sent: Sent::default(),
                prelude,
                rate: bench.tune.rate.get(),
                room: bench
                    .capacity
                    .clamp(SIZE, Packet::MAX_PAYLOAD - SAMPLE_HEADER_SIZE),
                acquiring: false,
                input: 0,
                zeros: BTreeMap::from([(0, 0)]),
                reference: Timeref::default(),
                sessions: 0,
                tune: bench.tune,
                holdover: false,
                holdovers: vec![false],
                expected: Vec::new(),
                matched: 0,
                flushed: Vec::new(),
                starts: 0,
                primes,
                judged: 0,
                latest: None,
                populated: None,
                due: false,
                fresh: false,
            }
        }

        /// A time reference of a session of its own, naming sample zero second `start_time`.
        fn reference(&mut self, start_time: u32) -> Timeref {
            self.sessions += 1;
            Timeref::new(
                Epoch::UNIX,
                start_time,
                SessionId::new(self.sessions),
                "REF",
            )
            .unwrap()
        }

        /// The board's sample that is sample zero of the segment `record` describes.
        fn base(&self, record: &data::Segment<'_>) -> i64 {
            self.zeros[&record.timeref_session.value()]
                + i64::from(record.start_time) * i64::from(self.rate)
        }

        /// The board takes its next sample, and expects it published as its segment says.
        fn push(&mut self) {
            let input = self.input;
            self.input += 1;
            self.sent.at = input..input + 1;
            let level = 1.0 / (input + 1) as f32;
            let sample = [(input as u32).to_le_bytes(), level.to_le_bytes()].concat();
            self.stream.push(&sample, &mut self.sent);
            if !self.acquiring {
                return;
            }
            let record = self.stream.segment(CURRENT_SEGMENT).unwrap();
            let offset = input as i64 - self.base(&record) + 1;
            let decimation = i64::from(record.decimation);
            let mark = (record.filter_type != FilterType::NONE)
                .then(|| record.filter_cutoff / record.sampling_rate as f32 * MARK);
            let row = Row {
                segment: record.segment_id.value(),
                number: offset / decimation - 1,
                input: input as u32,
                level: mark.map_or(level, |mark| level + mark),
            };
            if self.stream.current().params().enabled && offset % decimation == 0 {
                self.expected.push(row);
            }
        }

        /// The board takes `step`, and the stream keeps its laws.
        fn take(&mut self, step: &Step) {
            let (before, acquiring) = (self.sent.packets.len(), self.acquiring);
            self.sent.at = self.input..self.input + 1;
            match *step {
                Step::Push(count) => (0..count).for_each(|_| self.push()),
                Step::Skip(count) => {
                    self.sent.at = self.input..self.input + u64::from(count);
                    self.input += u64::from(count);
                    self.stream.skip(count, &mut self.sent);
                }
                Step::Retune(params) => {
                    self.tune = params;
                    self.holdovers = vec![self.holdover];
                    self.stream.retune(self.tune, &mut self.sent);
                }
                Step::Rollover => {
                    self.holdovers = vec![self.holdover];
                    self.stream.rollover(&mut self.sent);
                }
                Step::Relabel(shift) => {
                    let to = self.reference(FROM.wrapping_add_signed(shift));
                    let zero = self.zeros[&self.reference.session.value()]
                        - i64::from(shift) * i64::from(self.rate);
                    self.zeros.insert(to.session.value(), zero);
                    self.reference = to.clone();
                    self.holdovers = vec![self.holdover];
                    self.stream.relabel(FROM, to, &mut self.sent);
                }
                Step::Holdover(holdover) => {
                    self.holdover = holdover;
                    self.holdovers.push(holdover);
                    self.stream.set_holdover(holdover);
                }
                Step::Start => {
                    let timeref = self.reference(START);
                    let started = self.stream.start(timeref.clone(), &mut self.sent).is_ok();
                    assert_eq!(
                        started, !acquiring,
                        "a start is refused while acquiring, and only then"
                    );
                    if started {
                        let zero = self.input as i64 - i64::from(START) * i64::from(self.rate);
                        self.zeros.insert(timeref.session.value(), zero);
                        (self.reference, self.acquiring) = (timeref, true);
                        self.holdovers = vec![self.holdover];
                        self.starts += 1;
                    }
                }
                Step::Stop => {
                    self.stream.stop(&mut self.sent);
                    self.acquiring = false;
                }
                Step::Flush => self.stream.flush(&mut self.sent),
            }
            let flushes = matches!(step, Step::Skip(_) | Step::Flush | Step::Stop);
            if flushes {
                self.flushed.push(self.sent.packets.len());
            }
            let quiet =
                matches!(step, Step::Holdover(_)) || acquiring == matches!(step, Step::Start);
            assert!(
                !quiet || self.sent.packets.len() == before,
                "{step:?} sends nothing"
            );
            let moves = matches!(step, Step::Retune(..) | Step::Rollover | Step::Relabel(_));
            assert!(
                !moves || !acquiring || (self.sent.packets.len() > before) == self.fresh,
                "a change lands at once on a segment that has issued nothing"
            );
            self.fresh = matches!(step, Step::Start) && !acquiring
                || self.fresh && !matches!(step, Step::Push(_) | Step::Skip(_));
            self.due |= moves && acquiring;
            self.judge(moves || matches!(step, Step::Start));
            assert_eq!(
                self.stream.staged(),
                (self.expected.len() - self.matched) * SIZE,
                "what is published and not sent is staged"
            );
            assert!(
                self.acquiring && !flushes || self.stream.staged() == 0,
                "{step:?} leaves nothing staged"
            );
            let latest = self
                .latest
                .map(|latest| recorded(&self.sent.packets[latest].1));
            if let Some(latest) = latest {
                assert_eq!(
                    [CURRENT_SEGMENT, latest.segment_id.value()]
                        .map(|index| self.stream.segment(index)),
                    [Some(latest); 2],
                    "a host asks of the current segment what it heard of it last"
                );
            }
            let current = latest.map(|latest| latest.segment_id.value());
            assert!(
                (0..RING as u8)
                    .filter(|&id| Some(id) != current)
                    .filter_map(|id| self.stream.segment(id))
                    .all(|record| !record.flags.contains(SegmentFlags::ACTIVE)),
                "no segment but the current one is active"
            );
            assert_eq!(
                self.stream.segment(RING as u8),
                None,
                "the ring holds no segment past it"
            );
            assert_eq!(
                self.primes.get(),
                self.starts,
                "the filter starts afresh at each start, and only then"
            );
            let trace: Vec<Observed<'_>> = self
                .prelude
                .iter()
                .chain(self.sent.packets.iter().map(|(_, packet)| packet))
                .map(|packet| Observed {
                    arrival_ns: 0,
                    route: DeviceRoute::root(),
                    sender: Sender::Device,
                    packet: PacketView::parse_prefix(packet).unwrap().0,
                })
                .collect();
            assert_eq!(contract::check(&trace), [], "{step:?} keeps the contract");
        }

        /// The laws each packet sent since the last step keeps, `changes` if a change sent them.
        fn judge(&mut self, changes: bool) {
            let rate = u64::from(self.rate);
            let mut opened = false;
            for index in self.judged..self.sent.packets.len() {
                let (sent, packet) = &self.sent.packets[index];
                let latest = self
                    .latest
                    .map(|latest| recorded(&self.sent.packets[latest].1));
                match heard(packet) {
                    Heard::Record(record, flags) => {
                        assert_eq!(record.stream_id, STREAM);
                        let base = self.base(&record);
                        let after = (sent.start as i64 - base).max(1) as u64;
                        let second = base + (after.div_ceil(rate) * rate) as i64;
                        let repeated = latest == Some(record) && second < sent.end as i64;
                        assert!(
                            flags == MetadataFlags::UPDATE
                                || flags == MetadataFlags::PERIODIC && repeated,
                            "a record goes out as an update, or as it went at each whole second"
                        );
                        let last =
                            latest.map_or(RING as u8 - 1, |latest| latest.segment_id.value());
                        let opens = record.segment_id.value() != last;
                        assert!(
                            !opens || record.segment_id.value() == (last + 1) % RING as u8,
                            "segment ids advance by one around the ring"
                        );
                        assert!(
                            !opens || changes || self.due,
                            "a segment ends only at a change"
                        );
                        if opens || changes {
                            self.due = false;
                            assert_eq!(
                                (
                                    record.decimation,
                                    record.epoch,
                                    record.timeref_session,
                                    record.timeref_serial
                                ),
                                (
                                    self.tune.decimation.get(),
                                    self.reference.epoch,
                                    self.reference.session,
                                    self.reference.serial.as_str()
                                ),
                                "a segment a change opens carries the change"
                            );
                            assert!(
                                self.holdovers
                                    .contains(&record.flags.contains(SegmentFlags::HOLDOVER)),
                                "a segment carries the holdover of its change or since"
                            );
                            opened = true;
                        }
                        match self
                            .populated
                            .map(|populated| recorded(&self.sent.packets[populated].1))
                        {
                            Some(populated) if populated.segment_id == record.segment_id => {
                                assert_eq!(
                                    data::Segment {
                                        flags: record.flags | SegmentFlags::ACTIVE,
                                        ..record
                                    },
                                    data::Segment {
                                        flags: populated.flags | SegmentFlags::ACTIVE,
                                        ..populated
                                    },
                                    "a record says what its rows were sent under, but for a close"
                                )
                            }
                            Some(_) | None => self.populated = None,
                        }
                        self.latest = Some(index);
                    }
                    Heard::Rows(samples) => {
                        assert_eq!(samples.stream_id, STREAM);
                        let (chunks, rest) = samples.data.as_chunks::<SIZE>();
                        assert!(
                            rest.is_empty() && samples.data.len() <= self.room,
                            "a packet carries whole samples, and no more than its room"
                        );
                        let latest = self
                            .latest
                            .expect("a segment's record goes before its rows");
                        let rows: Vec<Row> = chunks
                            .iter()
                            .zip(samples.first.value()..)
                            .map(|(bytes, number)| Row {
                                segment: samples.segment_id.value(),
                                number: i64::from(number),
                                input: u32::from_le_bytes(bytes[..4].try_into().unwrap()),
                                level: f32::from_le_bytes(bytes[4..].try_into().unwrap()),
                            })
                            .collect();
                        assert_eq!(
                            Some(&rows[..]),
                            self.expected.get(self.matched..self.matched + rows.len()),
                            "rows carry the samples published, in order"
                        );
                        self.matched += rows.len();
                        let sent = self.sent.packets[latest].0.end;
                        assert!(
                            rows.iter()
                                .all(|row| u64::from(row.input) + 1 < sent + rate),
                            "a segment's record goes out within a second before each of its rows"
                        );
                        let joins = index
                            .checked_sub(1)
                            .map(|before| heard(&self.sent.packets[before].1));
                        if let Some(Heard::Rows(before)) =
                            joins.filter(|_| !self.flushed.contains(&index))
                        {
                            let contiguous = before.segment_id == samples.segment_id
                                && before.first.value() + (before.data.len() / SIZE) as u32
                                    == samples.first.value();
                            assert!(
                                !contiguous || before.data.len() + SIZE > self.room,
                                "a packet goes out when full, at a boundary, or when flushed"
                            );
                        }
                        self.populated = Some(latest);
                    }
                }
            }
            self.judged = self.sent.packets.len();
            if opened {
                assert_eq!(
                    *self.stream.current().params(),
                    self.tune,
                    "a segment a change opens acquires with it"
                );
            }
        }
    }

    /// The laws a stream keeps on the steps of `Benches`.
    struct Laws;

    impl StateMachineTest for Laws {
        type SystemUnderTest = World;
        type Reference = Benches;

        fn init_test(bench: &Bench) -> World {
            World::new(bench)
        }

        fn apply(mut world: World, bench: &Bench, step: Step) -> World {
            world.take(&step);
            let state = if bench.on && bench.done {
                SegmentState::Done
            } else if bench.on {
                SegmentState::Issuing
            } else if bench.opened > 0 {
                SegmentState::Inactive
            } else {
                SegmentState::Next
            };
            assert_eq!(
                world.stream.current().state(),
                state,
                "the current segment stands where its samples leave it"
            );
            world
        }
    }

    prop_state_machine! {
        #![proptest_config(ProptestConfig::with_cases(1024))]

        /// Every step a board takes keeps its stream's laws.
        #[test]
        fn a_stream_keeps_its_laws(sequential 1..60 => Laws);
    }

    /// Each target is reached in a tenth or more of a fixed sample of 200 runs.
    #[test]
    fn every_target_is_reached() {
        let mut runner = proptest::test_runner::TestRunner::deterministic();
        let cases = Benches::sequential_strategy(1..60);
        let runs: Vec<Vec<Target>> = (0..200)
            .map(|_| {
                let (bench, steps, _) = cases.new_tree(&mut runner).unwrap().current();
                steps.iter().fold(bench, Benches::apply).reached
            })
            .collect();
        let reached: Vec<(Target, usize)> = [
            Target::GapWhileStaged,
            Target::RetuneOnSecond,
            Target::RolloverWhileStaged,
            Target::StopWhileSwitching,
            Target::RelabelWhileSwitching,
            Target::HoldoverWhileSwitching,
            Target::RingWrap,
            Target::DecimatedFirstRow,
            Target::StartWhileAcquiring,
        ]
        .into_iter()
        .map(|target| {
            (
                target,
                runs.iter().filter(|run| run.contains(&target)).count(),
            )
        })
        .collect();
        assert!(
            reached.iter().all(|&(_, runs)| runs >= 20),
            "runs of 200 per target: {reached:?}"
        );
    }

    /// A stream whose sample is empty, or too wide for a packet, or whose float columns are more
    /// than its filter holds, is refused; an unfiltered one may carry as many as a packet does.
    #[test]
    fn a_stream_too_wide_for_its_packet_or_filter_is_refused() {
        const WIDE: ColumnDef = ColumnDef {
            data_type: DataType::F64,
            ..LEVEL
        };
        static EMPTY: StreamDef = StreamDef {
            name: "empty",
            columns: &[],
        };
        static PAST_A_PACKET: StreamDef = StreamDef {
            name: "wide",
            columns: &[WIDE; 64],
        };
        static PAST_A_FILTER: StreamDef = StreamDef {
            name: "levels",
            columns: &[LEVEL; MAX_COLUMNS + 1],
        };
        let butterworth =
            || -> &'static mut dyn Filter { Box::leak(Box::new(Butterworth4::<9>::new())) };
        let unfiltered = || -> &'static mut dyn Filter { Box::leak(Box::new(filter::None)) };
        let refused = [
            (&EMPTY, butterworth(), false),
            (&PAST_A_PACKET, unfiltered(), false),
            (&PAST_A_FILTER, butterworth(), false),
            (&PAST_A_FILTER, unfiltered(), true),
        ]
        .map(|(def, filter, fits)| {
            (
                DataStream::<RING>::new(STREAM, def, filter, params(10, 1, true)).is_some(),
                fits,
            )
        });
        assert!(
            refused.iter().all(|(made, fits)| made == fits),
            "{refused:?}"
        );
    }

    /// A device's streams answer by stream id for their records, segments and columns, and for
    /// nothing they do not hold.
    #[test]
    fn a_slice_of_streams_describes_a_device() {
        let mut streams = [1, 2].map(|id| {
            let filter: &'static mut dyn Filter = Box::leak(Box::new(filter::None));
            DataStream::<RING>::new(StreamId::new(id), &ROW, filter, params(10, 1, true)).unwrap()
        });
        streams[1]
            .start(Timeref::default(), &mut Sent::default())
            .unwrap();
        let current = streams[1]
            .current()
            .record(StreamId::new(2), FilterType::NONE);
        let streams = &streams[..];
        assert_eq!(streams.ids().collect::<Vec<u8>>(), [1, 2]);
        assert_eq!(
            streams.stream(2),
            Some(data::Stream {
                stream_id: StreamId::new(2),
                n_columns: 2,
                n_segments: RING as u8,
                sample_size: SIZE as u16,
                buf_samples: 0,
                name: "row",
            })
        );
        assert_eq!(streams.segment(2, CURRENT_SEGMENT), Some(current));
        assert_eq!(streams.segment(2, 1), None);
        assert_eq!(
            streams.column(2, 1).map(|column| column.name),
            Some("level")
        );
        assert_eq!(streams.column(2, 2), None);
        assert_eq!(
            (
                streams.stream(3),
                streams.segment(3, CURRENT_SEGMENT),
                streams.column(3, 0)
            ),
            (None, None, None)
        );
    }

    /// Unfiltered, as a board's status streams, a decimated row holds each named column over the
    /// samples it stands for without running its filter, so a fault of one sample or two survives,
    /// one in a window a rollover or retune cuts shows in the next row, and one a stop cuts is dropped.
    #[test]
    fn a_decimated_named_column_keeps_every_fault_but_a_stopped_window() {
        const STATE: ColumnDef = ColumnDef {
            name: "state",
            data_type: DataType::U8,
            names: Named::Choice(&["inactive", "heating", "locked"]),
            ..INPUT
        };
        const FAULTS: ColumnDef = ColumnDef {
            name: "faults",
            data_type: DataType::U16,
            names: Named::Bits(&["sensor", "held"]),
            ..INPUT
        };
        static STATUS: StreamDef = StreamDef {
            name: "status",
            columns: &[STATE, FAULTS, INPUT],
        };
        let filter = Box::leak(Box::new(Spy {
            kind: FilterType::NONE,
            corner: 0.0,
            primes: Rc::default(),
        }));
        let mut stream =
            DataStream::<RING>::new(STREAM, &STATUS, filter, params(100, 30, true)).unwrap();
        let mut sent = Sent::default();
        let push = |stream: &mut DataStream<RING>, sent: &mut Sent, inputs: Range<u32>| {
            inputs.for_each(|input| {
                let (state, faults) = match input {
                    3 | 4 | 195 => (1u8, 1u16),
                    95 | 212 => (0, 2),
                    _ => (2, 0),
                };
                let sample = [
                    [state].as_slice(),
                    &faults.to_le_bytes(),
                    &input.to_le_bytes(),
                ]
                .concat();
                stream.push(&sample, sent);
            })
        };
        stream.start(Timeref::default(), &mut sent).unwrap();
        push(&mut stream, &mut sent, 0..50);
        stream.rollover(&mut sent);
        push(&mut stream, &mut sent, 50..130);
        stream.retune(params(100, 10, true), &mut sent);
        push(&mut stream, &mut sent, 130..215);
        stream.stop(&mut sent);
        stream.start(Timeref::default(), &mut sent).unwrap();
        push(&mut stream, &mut sent, 215..225);
        stream.flush(&mut sent);
        let rows: Vec<(u8, u16, u32)> = sent
            .packets
            .iter()
            .flat_map(|(_, packet)| match heard(packet) {
                Heard::Rows(samples) => samples.data.to_vec(),
                Heard::Record(..) => Vec::new(),
            })
            .collect::<Vec<u8>>()
            .chunks(STATUS.sample_size())
            .map(|row| {
                (
                    row[0],
                    u16::from_le_bytes([row[1], row[2]]),
                    u32::from_le_bytes(row[3..].try_into().unwrap()),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (1, 1, 29),
                (2, 0, 59),
                (2, 0, 89),
                (0, 2, 129),
                (2, 0, 159),
                (2, 0, 189),
                (1, 1, 209),
                (2, 0, 224)
            ]
        );
    }

    /// A stream names at most [`MAX_NAMED`] columns, each an unsigned integer of at most eight
    /// bytes, as a decimated row reduces no other, and a board counts those of all its streams.
    #[test]
    fn a_stream_names_only_columns_a_decimated_row_can_reduce() {
        let column = |data_type, names| ColumnDef {
            data_type,
            names,
            ..INPUT
        };
        let stream = |columns: Vec<ColumnDef>| -> &'static StreamDef {
            let columns = Box::leak(columns.into_boxed_slice());
            Box::leak(Box::new(StreamDef {
                name: "status",
                columns,
            }))
        };
        let named = |data_type, count| {
            stream(
                (0..count)
                    .map(|_| column(data_type, Named::Bits(&["fault"])))
                    .collect(),
            )
        };
        let streams = [
            stream(vec![INPUT, LEVEL]),
            named(DataType::U8, MAX_NAMED),
            stream(vec![
                column(DataType::U64, Named::Choice(&["off", "on"])),
                LEVEL,
            ]),
            named(DataType::U8, MAX_NAMED + 1),
            named(DataType::I16, 1),
            named(DataType::F32, 1),
            named(DataType::new(0x90), 1),
        ];
        assert_eq!(
            streams.map(StreamDef::named),
            [Some(0), Some(MAX_NAMED), Some(1), None, None, None, None]
        );
        assert_eq!(named_columns(&streams[..3]), MAX_NAMED + 1);
    }
}
