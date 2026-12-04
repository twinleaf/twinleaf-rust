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
}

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

/// One data stream with `N` segments.
pub struct DataStream<const N: usize> {
    id: StreamId,
    def: &'static StreamDef,
    segments: Segments<N>,
    publisher: Publisher,
    filter: &'static mut dyn Filter,
    tuned: Option<SegmentId>,
}

impl<const N: usize> DataStream<N> {
    /// A stopped stream decimating through `filter`, `None` if its sample does
    /// not fit a packet or it has more than [`MAX_COLUMNS`] float columns for
    /// a filter to hold; an unfiltered stream has no such limit.
    pub fn new(
        id: StreamId,
        def: &'static StreamDef,
        filter: &'static mut dyn Filter,
        params: Params,
    ) -> Option<Self> {
        let fits = (1..=MAX_SAMPLE_BYTES).contains(&def.sample_size());
        let filterable = def.float_columns() <= MAX_COLUMNS || filter.kind() == FilterType::NONE;
        (fits && filterable).then(|| Self {
            id,
            def,
            segments: Segments::new(params),
            publisher: Publisher::new(),
            filter,
            tuned: None,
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
        self.filter.prime();
        self.tuned = None;
        self.segments.start(timeref)?;
        self.opened(out);
        Ok(())
    }

    /// Stop acquiring, sending what is staged and then the record that closes the segment.
    pub fn stop(&mut self, out: &mut impl Sink) {
        self.publisher.flush(out);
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
    /// output for its [`DataType::F32`] columns; everything else goes out as it
    /// came.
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
        if cutoff <= 0.0 {
            self.publisher.push(issued, self.id, sample, out);
            return;
        }
        let mut buf = [0u8; MAX_SAMPLE_BYTES];
        let sample = filtered(self.filter, self.def, sample, &mut buf);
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

/// Filter a sample's float columns into `buf`, and hand back what to publish.
/// An unfiltered stream's sample passes as it came, however wide.
fn filtered<'a>(
    filter: &mut dyn Filter,
    def: &StreamDef,
    sample: &'a [u8],
    buf: &'a mut [u8; MAX_SAMPLE_BYTES],
) -> &'a [u8] {
    if sample.len() != def.sample_size() || filter.kind() == FilterType::NONE {
        return sample;
    }
    buf[..sample.len()].copy_from_slice(sample);
    let floats = || {
        def.columns
            .iter()
            .scan(0, |offset, column| {
                let at = *offset;
                *offset += column.data_type.size();
                Some((at, column.data_type))
            })
            .filter(|(_, data_type)| *data_type == DataType::F32)
            .map(|(at, _)| at)
    };
    let mut columns = [0.0; MAX_COLUMNS];
    for (value, at) in columns.iter_mut().zip(floats()) {
        *value = f32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], buf[at + 3]]);
    }
    filter.sample(&mut columns[..def.float_columns()]);
    for (value, at) in columns.iter().zip(floats()) {
        buf[at..at + 4].copy_from_slice(&value.to_le_bytes());
    }
    &buf[..sample.len()]
}

fn find<const N: usize>(streams: &[DataStream<N>], stream_id: u8) -> Option<&DataStream<N>> {
    streams.iter().find(|stream| stream.id.value() == stream_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::filter::{self, Butterworth4};
    use core::num::NonZeroU32;
    use twinleaf_proto::data::{FilterType, MetadataType, SegmentFlags};
    use twinleaf_proto::packet::{PacketType, PacketView};
    use twinleaf_proto::sync::Epoch;
    use twinleaf_proto::SessionId;

    static SINE: StreamDef = StreamDef {
        name: "sine",
        columns: &[
            ColumnDef {
                name: "sine",
                units: "V",
                data_type: DataType::F64,
                description: "Noisy sine wave",
            },
            ColumnDef {
                name: "cosine",
                units: "V",
                data_type: DataType::F64,
                description: "Noisy quadrature wave",
            },
        ],
    };

    const LEVEL: ColumnDef = ColumnDef {
        name: "level",
        units: "V",
        data_type: DataType::F32,
        description: "A level",
    };

    static STEP: StreamDef = StreamDef {
        name: "step",
        columns: &[LEVEL],
    };

    static WIDE: StreamDef = StreamDef {
        name: "wide",
        columns: &[LEVEL; MAX_COLUMNS + 1],
    };

    static MIXED: StreamDef = StreamDef {
        name: "mixed",
        columns: &[
            ColumnDef {
                name: "count",
                units: "",
                data_type: DataType::U32,
                description: "A count",
            },
            LEVEL,
            ColumnDef {
                name: "reference",
                units: "V",
                data_type: DataType::F64,
                description: "A wider level",
            },
        ],
    };

    static STATUS: StreamDef = StreamDef {
        name: "status",
        columns: &[ColumnDef {
            name: "status",
            units: "",
            data_type: DataType::U8,
            description: "",
        }],
    };

    #[derive(Default)]
    struct Sent(Vec<Vec<u8>>);

    impl Sink for Sent {
        fn send(&mut self, packet: &[u8]) {
            self.0.push(packet.to_vec());
        }
    }

    fn stream_packet(stream_id: u8) -> PacketType {
        PacketType::stream(stream_id).unwrap()
    }

    /// One stream's own filter, as a board's static lends it to a ring.
    fn butterworth<const C: usize>() -> &'static mut dyn Filter {
        Box::leak(Box::new(Butterworth4::<C>::new()))
    }

    fn unfiltered() -> &'static mut dyn Filter {
        Box::leak(Box::new(filter::None))
    }

    impl Sent {
        /// Every sample packet as its segment and the floats it carries.
        fn floats(&self) -> Vec<(u8, Vec<f32>)> {
            self.0
                .iter()
                .filter_map(|packet| {
                    let (view, _) = PacketView::parse_prefix(packet).unwrap();
                    let samples = data::Samples::parse(view.header, view.payload)?;
                    Some((
                        samples.segment_id.value(),
                        samples
                            .data
                            .as_chunks::<4>()
                            .0
                            .iter()
                            .map(|bytes| f32::from_le_bytes(*bytes))
                            .collect(),
                    ))
                })
                .collect()
        }

        fn types(&self) -> Vec<PacketType> {
            self.0
                .iter()
                .map(|packet| PacketView::parse_prefix(packet).unwrap().0.header.ptype)
                .collect()
        }
    }

    fn params(rate: u32) -> Params {
        Params {
            rate: NonZeroU32::new(rate).unwrap(),
            decimation: NonZeroU32::MIN,
            enabled: true,
        }
    }

    fn streams() -> [DataStream<4>; 2] {
        [
            DataStream::new(StreamId::new(1), &SINE, butterworth::<0>(), params(10)).unwrap(),
            DataStream::new(StreamId::new(2), &STATUS, butterworth::<0>(), params(10)).unwrap(),
        ]
    }

    fn decimated(filter: &'static mut dyn Filter, decimation: u32) -> DataStream<4> {
        let params = Params {
            decimation: NonZeroU32::new(decimation).unwrap(),
            ..params(10)
        };
        let mut stream = DataStream::new(StreamId::new(1), &STEP, filter, params).unwrap();
        stream.start(timeref(), &mut Sent::default()).unwrap();
        stream
    }

    fn timeref() -> Timeref {
        Timeref::new(Epoch::UNIX, 1000, SessionId::new(3), "S1").unwrap()
    }

    fn started() -> [DataStream<4>; 2] {
        let timeref = timeref();
        let mut streams = streams();
        streams
            .iter_mut()
            .for_each(|stream| stream.start(timeref.clone(), &mut Sent::default()).unwrap());
        streams
    }

    #[test]
    fn a_sample_that_does_not_fit_a_packet_has_no_stream() {
        const WIDE_COLUMN: ColumnDef = ColumnDef {
            name: "c",
            units: "",
            data_type: DataType::F64,
            description: "",
        };
        static WIDE: StreamDef = StreamDef {
            name: "wide",
            columns: &[WIDE_COLUMN; 64],
        };
        static EMPTY: StreamDef = StreamDef {
            name: "empty",
            columns: &[],
        };
        assert_eq!(SINE.sample_size(), 16);
        let params = params(10);
        assert!(
            DataStream::<4>::new(StreamId::new(1), &WIDE, butterworth::<0>(), params).is_none()
        );
        assert!(
            DataStream::<4>::new(StreamId::new(1), &EMPTY, butterworth::<0>(), params).is_none()
        );
    }

    #[test]
    fn a_stream_publishes_a_record_as_it_starts_and_then_its_samples() {
        let mut streams = streams();
        let mut sent = Sent::default();
        streams[0].start(timeref(), &mut sent).unwrap();
        assert_eq!(sent.types(), [PacketType::METADATA]);
        streams[0].push(&[0; 16], &mut sent);
        streams[0].push(&[1; 16], &mut sent);
        streams[0].flush(&mut sent);
        assert_eq!(sent.types(), [PacketType::METADATA, stream_packet(1)]);
        let (view, _) = PacketView::parse_prefix(&sent.0[1]).unwrap();
        let samples = data::Samples::parse(view.header, view.payload).unwrap();
        assert_eq!(samples.stream_id, StreamId::new(1));
        assert_eq!(samples.data.len(), 32);
    }

    #[test]
    fn a_batched_stream_sends_short_packets() {
        let mut stream =
            DataStream::<4>::new(StreamId::new(1), &SINE, butterworth::<0>(), params(10))
                .unwrap()
                .batched(32);
        let mut sent = Sent::default();
        stream.start(timeref(), &mut sent).unwrap();
        (0..3).for_each(|_| stream.push(&[0; 16], &mut sent));
        assert_eq!(stream.staged(), 16);
        assert_eq!(sent.types(), [PacketType::METADATA, stream_packet(1)]);
    }

    #[test]
    fn a_stopped_stream_publishes_nothing() {
        let mut streams = streams();
        let mut sent = Sent::default();
        streams[0].push(&[0; 16], &mut sent);
        streams[0].flush(&mut sent);
        assert!(sent.0.is_empty());
    }

    #[test]
    fn a_skipped_sample_leaves_a_gap_and_no_packet_spans_it() {
        let mut streams = started();
        let mut sent = Sent::default();
        streams[1].push(&[0], &mut sent);
        streams[1].skip(1, &mut sent);
        streams[1].push(&[2], &mut sent);
        streams[1].flush(&mut sent);

        let numbers: Vec<u32> = sent
            .0
            .iter()
            .map(|packet| {
                let (view, _) = PacketView::parse_prefix(packet).unwrap();
                data::Samples::parse(view.header, view.payload)
                    .unwrap()
                    .first
                    .value()
            })
            .collect();
        assert_eq!(numbers, [0, 2]);
    }

    #[test]
    fn a_rollover_records_the_new_segment_before_its_first_sample() {
        let mut streams = started();
        let mut sent = Sent::default();
        (0..10).for_each(|_| streams[0].push(&[0; 16], &mut sent));
        streams[0].rollover(&mut sent);
        (0..11).for_each(|_| streams[0].push(&[0; 16], &mut sent));
        streams[0].flush(&mut sent);

        assert_eq!(
            sent.types(),
            [
                stream_packet(1),
                PacketType::METADATA,
                stream_packet(1),
                PacketType::METADATA,
                stream_packet(1)
            ],
            "the new segment's record again at its first whole second"
        );
        let (view, _) = PacketView::parse_prefix(&sent.0[2]).unwrap();
        let samples = data::Samples::parse(view.header, view.payload).unwrap();
        assert_eq!(samples.segment_id.value(), 1);
        assert_eq!(samples.first.value(), 0);
        assert_eq!(streams[0].current().timeref().start_time, 1001);
    }

    /// A host hears of a pending segment as it opens, before its first output sample, and until
    /// then of the one its samples are on.
    #[test]
    fn a_pending_segment_is_current_from_its_opening() {
        let mut streams = started();
        let mut sent = Sent::default();
        (0..5).for_each(|_| streams[0].push(&[0; 16], &mut sent));
        let decimated = Params {
            decimation: NonZeroU32::new(2).unwrap(),
            ..params(20)
        };
        streams[0].retune(decimated, &mut sent);
        let current = |streams: &[DataStream<4>]| {
            let record = streams.segment(1, CURRENT_SEGMENT).unwrap();
            (
                record.segment_id.value(),
                record.sampling_rate,
                record.flags,
            )
        };
        let issuing = SegmentFlags::VALID | SegmentFlags::ACTIVE;

        (0..5).for_each(|_| {
            streams[0].push(&[0; 16], &mut sent);
            assert_eq!(current(&streams), (0, 10, issuing | SegmentFlags::START));
        });
        streams[0].push(&[0; 16], &mut sent);
        assert_eq!(current(&streams), (1, 20, issuing));
        assert_eq!(sent.types().last(), Some(&PacketType::METADATA));
    }

    /// D8: no segment spans a change of holdover, and the one begun in it is
    /// flagged.
    #[test]
    fn a_holdover_rollover_flags_the_segment_it_opens() {
        let mut streams = started();
        let mut sent = Sent::default();
        (0..10).for_each(|_| streams[0].push(&[0; 16], &mut sent));
        streams[0].set_holdover(true);
        streams[0].rollover(&mut sent);
        (0..11).for_each(|_| streams[0].push(&[0; 16], &mut sent));

        assert_eq!(
            streams[0].segment(0).unwrap().flags,
            SegmentFlags::VALID | SegmentFlags::START
        );
        assert_eq!(
            streams[0].segment(1).unwrap().flags,
            SegmentFlags::VALID | SegmentFlags::ACTIVE | SegmentFlags::HOLDOVER
        );
        assert_eq!(streams[0].current().timeref().start_time, 1001);
    }

    #[test]
    fn a_decimated_float_column_is_the_filter_output() {
        let mut stream = decimated(butterworth::<1>(), 4);
        let mut sent = Sent::default();
        stream.push(&0.0f32.to_le_bytes(), &mut sent);
        (0..400).for_each(|_| stream.push(&1.0f32.to_le_bytes(), &mut sent));
        stream.flush(&mut sent);

        let published: Vec<f32> = sent.floats().into_iter().flat_map(|(_, v)| v).collect();
        assert_eq!(published.len(), 100);
        assert!(
            (0.0..0.2).contains(&published[0]),
            "the first decimated sample {} is the filter's, not the raw 1.0",
            published[0]
        );
        assert_eq!(*published.last().unwrap(), 1.0);

        let record = stream.segment(CURRENT_SEGMENT).unwrap();
        assert_eq!(record.filter_cutoff, 0.8);
        assert_eq!(record.filter_type, FilterType::IIR_BW_LPF4);
    }

    #[test]
    fn an_undecimated_stream_publishes_the_bytes_it_was_given() {
        for filter in [unfiltered(), butterworth::<1>()] {
            let mut stream = decimated(filter, 1);
            let mut sent = Sent::default();
            [[0xDE, 0xAD, 0xBE, 0xEF], [1, 2, 3, 4]]
                .iter()
                .for_each(|sample| stream.push(sample, &mut sent));
            stream.flush(&mut sent);

            let (view, _) = PacketView::parse_prefix(&sent.0[0]).unwrap();
            let samples = data::Samples::parse(view.header, view.payload).unwrap();
            assert_eq!(samples.data, [0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4]);

            let record = stream.segment(CURRENT_SEGMENT).unwrap();
            assert_eq!(record.filter_cutoff, 0.0);
            assert_eq!(record.filter_type, FilterType::NONE);
        }
    }

    #[test]
    fn an_unfiltered_stream_publishes_the_samples_it_decimates_to() {
        let mut stream = decimated(unfiltered(), 10);
        let mut sent = Sent::default();
        (0..30).for_each(|i| stream.push(&(i as f32).to_le_bytes(), &mut sent));
        stream.flush(&mut sent);

        let published: Vec<f32> = sent.floats().into_iter().flat_map(|(_, v)| v).collect();
        assert_eq!(published, [9.0, 19.0, 29.0]);

        let record = stream.segment(CURRENT_SEGMENT).unwrap();
        assert_eq!(record.filter_cutoff, 0.0);
        assert_eq!(record.filter_type, FilterType::NONE);
    }

    /// A retune only recomputes coefficients, so the new segment carries on
    /// from where the old one settled.
    #[test]
    fn a_retune_carries_the_filter_across_the_segment_switch() {
        let mut stream = decimated(butterworth::<1>(), 4);
        let mut sent = Sent::default();
        stream.push(&0.0f32.to_le_bytes(), &mut sent);
        (0..400).for_each(|_| stream.push(&1.0f32.to_le_bytes(), &mut sent));
        stream.retune(
            Params {
                decimation: NonZeroU32::new(2).unwrap(),
                ..params(10)
            },
            &mut sent,
        );
        (0..9).for_each(|_| stream.push(&1.0f32.to_le_bytes(), &mut sent));
        (0..20).for_each(|_| stream.push(&5.0f32.to_le_bytes(), &mut sent));
        stream.flush(&mut sent);

        let opened: Vec<f32> = sent
            .floats()
            .into_iter()
            .filter(|(segment, _)| *segment == 1)
            .flat_map(|(_, values)| values)
            .collect();
        assert!(
            (1.0..5.0).contains(&opened[0]),
            "the new segment opens at {}, not the raw 5.0 a re-prime would give",
            opened[0]
        );
    }

    /// A segment index the ring comes round to again is tuned for the corner
    /// it carries now, not the one it carried the first time.
    #[test]
    fn a_reused_segment_retunes_the_filter() {
        let mut stream = DataStream::<3>::new(
            StreamId::new(1),
            &STEP,
            butterworth::<1>(),
            Params {
                decimation: NonZeroU32::new(2).unwrap(),
                ..params(10)
            },
        )
        .unwrap();
        let mut sent = Sent::default();
        stream.start(timeref(), &mut sent).unwrap();
        stream.push(&0.0f32.to_le_bytes(), &mut sent);
        for decimation in [1, 1, 4] {
            stream.retune(
                Params {
                    decimation: NonZeroU32::new(decimation).unwrap(),
                    ..params(10)
                },
                &mut sent,
            );
            (0..10).for_each(|_| stream.push(&0.0f32.to_le_bytes(), &mut sent));
        }

        let mut sent = Sent::default();
        (0..8).for_each(|_| stream.push(&1.0f32.to_le_bytes(), &mut sent));
        stream.flush(&mut sent);
        let opened = sent.floats()[0].1[0];
        assert!(
            opened < 0.1,
            "the reused segment opens at {opened}, the corner it carried before"
        );
    }

    #[test]
    fn a_decimated_stream_filters_its_f32_columns_and_no_others() {
        let params = Params {
            decimation: NonZeroU32::new(2).unwrap(),
            ..params(10)
        };
        let mut stream =
            DataStream::<4>::new(StreamId::new(1), &MIXED, butterworth::<1>(), params).unwrap();
        let mut sent = Sent::default();
        stream.start(timeref(), &mut sent).unwrap();
        let mut sample = [0u8; 16];
        sample[..4].copy_from_slice(&7u32.to_le_bytes());
        sample[4..8].copy_from_slice(&1.0f32.to_le_bytes());
        sample[8..].copy_from_slice(&2.0f64.to_le_bytes());
        stream.push(&sample, &mut sent);
        sample[4..8].copy_from_slice(&5.0f32.to_le_bytes());
        stream.push(&sample, &mut sent);
        stream.flush(&mut sent);

        let (view, _) = PacketView::parse_prefix(&sent.0[1]).unwrap();
        let data = data::Samples::parse(view.header, view.payload)
            .unwrap()
            .data;
        assert_eq!(data[..4], 7u32.to_le_bytes());
        assert_eq!(data[8..], 2.0f64.to_le_bytes());
        let level = f32::from_le_bytes([data[4], data[5], data[6], data[7]]);
        assert!(
            (1.0..5.0).contains(&level),
            "the float column reads {level}"
        );
    }

    #[test]
    fn a_stream_with_more_float_columns_than_the_filter_holds_is_refused() {
        assert_eq!(WIDE.float_columns(), MAX_COLUMNS + 1);
        assert!(WIDE.sample_size() <= MAX_SAMPLE_BYTES);
        assert!(
            DataStream::<4>::new(StreamId::new(1), &WIDE, butterworth::<9>(), params(10)).is_none()
        );
    }

    #[test]
    fn an_unfiltered_stream_may_be_wider_than_a_filter_holds() {
        let mut stream =
            DataStream::<4>::new(StreamId::new(1), &WIDE, unfiltered(), params(10)).unwrap();
        let mut sent = Sent::default();
        stream.start(timeref(), &mut sent).unwrap();
        let sample: Vec<u8> = (0..WIDE.float_columns())
            .flat_map(|i| (i as f32).to_le_bytes())
            .collect();
        stream.push(&sample, &mut sent);
        stream.flush(&mut sent);
        let floats = sent.floats();
        assert_eq!(floats.len(), 1);
        assert_eq!(
            floats[0].1,
            (0..WIDE.float_columns())
                .map(|i| i as f32)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_slice_of_streams_describes_a_device() {
        let mut streams = started();
        streams[0].push(&[0; 16], &mut Sent::default());
        let streams = &streams[..];

        assert_eq!(streams.ids().collect::<Vec<u8>>(), [1, 2]);
        let record = streams.stream(1).unwrap();
        assert_eq!(record.n_columns, 2);
        assert_eq!(record.n_segments, 4);
        assert_eq!(record.sample_size, 16);
        assert_eq!(record.buf_samples, 0);
        assert_eq!(record.name, "sine");

        let current = streams.segment(1, CURRENT_SEGMENT).unwrap();
        assert_eq!(current.segment_id.value(), 0);
        assert_eq!(
            current.flags,
            SegmentFlags::VALID | SegmentFlags::ACTIVE | SegmentFlags::START
        );
        assert_eq!(streams.segment(1, 0).unwrap(), current);
        assert_eq!(streams.segment(1, 1), None);
        assert_eq!(streams.segment(1, 4), None);
        assert_eq!(streams.segment(9, CURRENT_SEGMENT), None);

        assert_eq!(streams.column(2, 0).unwrap().name, "status");
        assert_eq!(streams.column(2, 1), None);
        assert_eq!(streams.stream(9), None);
    }

    #[test]
    fn a_bootstrap_sweep_reaches_every_stream() {
        let streams = started();
        let mut out = crate::rpc::Reply::new();
        let device = data::Device {
            session: SessionId::new(3),
            n_streams: 2,
            name: "d",
            serial: "S1",
            firmware: "fw",
            protocol: 0,
        };
        crate::data::metadata::reply(device, &streams[..], &[], &mut out).unwrap();
        let kinds: Vec<MetadataType> = data::MetadataReply::parse(&out)
            .unwrap()
            .map(|(kind, _)| kind)
            .collect();
        use MetadataType::*;
        assert_eq!(
            kinds,
            [Device, Stream, Segment, Column, Column, Stream, Segment, Column]
        );
    }

    #[test]
    fn a_stopped_stream_keeps_its_segment_readable() {
        let mut streams = started();
        streams[0].push(&[0; 16], &mut Sent::default());
        streams[0].stop(&mut Sent::default());
        assert_eq!(streams[0].segment(CURRENT_SEGMENT), streams[0].segment(0));
        assert_eq!(streams[0].segment(0).unwrap().segment_id.value(), 0);
        assert_eq!(
            streams[0].segment(0).unwrap().flags,
            SegmentFlags::VALID | SegmentFlags::START
        );
    }

    /// A stop sends what is staged and then the segment's record with ACTIVE cleared, and a
    /// stream already stopped sends nothing.
    #[test]
    fn a_stop_closes_the_segment_after_its_last_row() {
        let mut streams = started();
        let mut sent = Sent::default();
        streams[0].push(&[0; 16], &mut sent);
        streams[0].stop(&mut sent);
        streams[0].stop(&mut sent);
        assert_eq!(sent.types(), [stream_packet(1), PacketType::METADATA]);
        let (view, _) = PacketView::parse_prefix(&sent.0[1]).unwrap();
        let Some((data::Metadata::Segment(record), _)) = data::Metadata::parse(view.payload) else {
            panic!("a segment record");
        };
        assert_eq!(record.flags, SegmentFlags::VALID | SegmentFlags::START);

        let mut sent = Sent::default();
        streams[1].stop(&mut sent);
        assert_eq!(
            sent.types(),
            [PacketType::METADATA],
            "a segment with no rows closes too"
        );
    }

    /// A start, a rollover, whole seconds and a stop send their segment records without LAST.
    #[test]
    fn segment_records_carry_no_last() {
        let mut streams = streams();
        let mut sent = Sent::default();
        streams[0].start(timeref(), &mut sent).unwrap();
        (0..25).for_each(|_| streams[0].push(&[0; 16], &mut sent));
        streams[0].rollover(&mut sent);
        (0..25).for_each(|_| streams[0].push(&[0; 16], &mut sent));
        streams[0].stop(&mut sent);
        let flags: Vec<MetadataFlags> = sent
            .0
            .iter()
            .filter_map(|packet| {
                data::Metadata::parse(PacketView::parse_prefix(packet).ok()?.0.payload)
            })
            .map(|(_, flags)| flags)
            .collect();
        let (update, periodic) = (MetadataFlags::UPDATE, MetadataFlags::PERIODIC);
        assert_eq!(
            flags,
            [update, periodic, periodic, update, periodic, update]
        );
    }
}
