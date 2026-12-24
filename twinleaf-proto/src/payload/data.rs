//! Sample packets and metadata records.
//!
//! A sample packet has type `STREAM0 + stream id` and a payload of
//! `[first sample number u24le][segment id u8]` followed by packed samples.
//!
//! A `METADATA` packet payload is `[record type u8][flags u8]` followed by one
//! record. A record is a fixed-size head whose first byte is its own length,
//! then the strings whose lengths the head records. A device may append head
//! fields, and readers take the strings from the declared head length.
//!
//! A `dev.metadata` RPC selects records with [`MetadataSelector`] triples and
//! replies with `[type][record length u8][record]` frames ([`MetadataReply`]).
//! The records inside a reply are bare, with no `[type][flags]` header.
//!
//! [`Samples`] parses and writes sample packets. [`Metadata`] parses and
//! writes records.

use zerocopy::byteorder::little_endian::{F32, U16, U32};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

use crate::packet::{Header, Packet, PacketType, WriteError};
use crate::sync::Epoch;
use crate::{ColumnId, SampleNumber, SegmentId, SessionId, StreamId};

/// Size of the `[record type][flags]` header before every metadata record.
pub const METADATA_HEADER_SIZE: usize = 2;
/// Size of the `[first sample number u24le][segment id]` header before a
/// packet's samples.
pub const SAMPLE_HEADER_SIZE: usize = 4;
/// Shortest sample payload, the sample header and one sample byte. A sample
/// packet always carries at least one sample byte.
pub(crate) const MIN_SAMPLE_PAYLOAD: usize = SAMPLE_HEADER_SIZE + 1;
/// Largest sample number on the wire. Sample numbers wrap at 24 bits.
pub const MAX_SAMPLE_NUMBER: u32 = crate::SampleNumber::MAX;

/// Lowest stream id a device may allocate, 1. Id 0 is reserved for `STREAM0`,
/// which carries a 32-bit sample number and no segment id.
pub const FIRST_STREAM_ID: u8 = crate::StreamId::MIN;
/// Highest stream id, 127.
pub const LAST_STREAM_ID: u8 = crate::StreamId::MAX;

/// Column sample encoding (`TL_DATA_TYPE_*`). The high nibble is the byte size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DataType(u8);

impl DataType {
    /// Unsigned 8-bit, 0x10.
    pub const U8: Self = Self(0x10);
    /// Signed 8-bit, 0x11.
    pub const I8: Self = Self(0x11);
    /// Unsigned 16-bit, 0x20.
    pub const U16: Self = Self(0x20);
    /// Signed 16-bit, 0x21.
    pub const I16: Self = Self(0x21);
    /// Unsigned 24-bit, 0x30.
    pub const U24: Self = Self(0x30);
    /// Signed 24-bit, 0x31.
    pub const I24: Self = Self(0x31);
    /// Unsigned 32-bit, 0x40.
    pub const U32: Self = Self(0x40);
    /// Signed 32-bit, 0x41.
    pub const I32: Self = Self(0x41);
    /// Unsigned 64-bit, 0x80.
    pub const U64: Self = Self(0x80);
    /// Signed 64-bit, 0x81.
    pub const I64: Self = Self(0x81);
    /// 32-bit float, 0x42.
    pub const F32: Self = Self(0x42);
    /// 64-bit float, 0x82.
    pub const F64: Self = Self(0x82);

    /// Creates a data type from its byte.
    pub const fn new(value: u8) -> Self {
        Self(value)
    }

    /// Returns the type byte.
    pub const fn value(self) -> u8 {
        self.0
    }

    /// Returns the size of one value of this type, in bytes.
    pub const fn size(self) -> usize {
        (self.0 >> 4) as usize
    }
}

impl core::fmt::Display for DataType {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let name = match *self {
            Self::U8 => "u8",
            Self::I8 => "i8",
            Self::U16 => "u16",
            Self::I16 => "i16",
            Self::U24 => "u24",
            Self::I24 => "i24",
            Self::U32 => "u32",
            Self::I32 => "i32",
            Self::U64 => "u64",
            Self::I64 => "i64",
            Self::F32 => "f32",
            Self::F64 => "f64",
            Self(value) => return write!(f, "raw{value}"),
        };
        f.write_str(name)
    }
}

/// Why a metadata record was sent (`TL_METADATA_*` flags).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct MetadataFlags(u8);

impl MetadataFlags {
    /// Part of the periodic broadcast sweep.
    pub const PERIODIC: Self = Self(1 << 0);
    /// Sent after the thing it describes changed.
    pub const UPDATE: Self = Self(1 << 1);
    /// Closes a sweep. The host has now seen every record once.
    pub const LAST: Self = Self(1 << 2);

    /// Creates flags from their byte.
    pub const fn from_bits(bits: u8) -> Self {
        Self(bits)
    }

    /// Returns the raw bits.
    pub const fn bits(self) -> u8 {
        self.0
    }

    /// Returns `true` if no flags are set.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Returns `true` if every bit of `other` is set.
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Returns the flags set in either `self` or `other`.
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl core::ops::BitOr for MetadataFlags {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        self.union(rhs)
    }
}

/// State of the segment a metadata record describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct SegmentFlags(u8);

impl SegmentFlags {
    /// The rest of the segment record is populated. Without this the record
    /// describes no segment and says only that its slot holds nothing.
    pub const VALID: Self = Self(1);
    /// New samples are still being generated for this segment.
    pub const ACTIVE: Self = Self(2);
    /// The time reference's pulses were absent when this segment began.
    pub const HOLDOVER: Self = Self(4);
    /// A start opened this segment, so it begins an acquisition rather than following a switch.
    pub const START: Self = Self(8);

    /// Creates flags from their byte.
    pub const fn from_bits(bits: u8) -> Self {
        Self(bits)
    }

    /// Returns the raw bits.
    pub const fn bits(self) -> u8 {
        self.0
    }

    /// Returns `true` if no flags are set.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Returns `true` if every bit of `other` is set.
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Returns the flags set in either `self` or `other`.
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl core::ops::BitOr for SegmentFlags {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        self.union(rhs)
    }
}

/// Filter applied to floating-point columns before decimation
/// (`TL_METADATA_FILTER_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct FilterType(u8);

impl FilterType {
    /// No filter, 0.
    pub const NONE: Self = Self(0);
    /// First order IIR low-pass, 1.
    pub const IIR_SP_LPF1: Self = Self(1);
    /// Second order IIR low-pass, 2.
    pub const IIR_SP_LPF2: Self = Self(2);
    /// Fourth order IIR Butterworth low-pass, 3.
    pub const IIR_BW_LPF4: Self = Self(3);

    /// Creates a filter type from its byte.
    pub const fn new(value: u8) -> Self {
        Self(value)
    }

    /// Returns the filter byte.
    pub const fn value(self) -> u8 {
        self.0
    }
}

impl core::fmt::Display for FilterType {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match *self {
            Self::NONE => f.write_str("none"),
            Self::IIR_SP_LPF1 => f.write_str("iir-sp-lpf1"),
            Self::IIR_SP_LPF2 => f.write_str("iir-sp-lpf2"),
            Self::IIR_BW_LPF4 => f.write_str("iir-bw-lpf4"),
            Self(value) => write!(f, "filter{value}"),
        }
    }
}

/// Device identity and stream count (`TL_METADATA_DEVICE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Device<'a> {
    /// Session id of the device.
    pub session: SessionId,
    /// Streams the host should expect to be described in this sweep.
    pub n_streams: u8,
    /// Device name.
    pub name: &'a str,
    /// Device serial.
    pub serial: &'a str,
    /// Firmware build serial.
    pub firmware: &'a str,
    /// The [`PROTOCOL`](crate::PROTOCOL) revision the device keeps, 0 from firmware that declares none.
    pub protocol: u8,
}

#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C, packed)]
struct DeviceHead {
    head_len: u8,
    name_len: u8,
    session: U32,
    serial_len: u8,
    firmware_len: u8,
    n_streams: u8,
    protocol: u8,
}

impl<'a> Device<'a> {
    /// Length of the head this build reads. A device may declare a longer one.
    pub const HEAD_SIZE: usize = size_of::<DeviceHead>();

    /// Writes the bare record, without a `[type][flags]` header, into `buf`,
    /// and returns its length. Strings are truncated to the room left.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if `buf` cannot hold the head.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let mut record = RecordWriter::new(buf, Self::HEAD_SIZE)?;
        let name_len = record.push(self.name);
        let serial_len = record.push(self.serial);
        let firmware_len = record.push(self.firmware);
        Ok(record.finish(DeviceHead {
            head_len: Self::HEAD_SIZE as u8,
            name_len,
            session: self.session.value().into(),
            serial_len,
            firmware_len,
            n_streams: self.n_streams,
            protocol: self.protocol,
        }))
    }

    /// Parses a bare record, without a `[type][flags]` header. Returns `None`
    /// if the record is truncated or a string is not UTF-8. Fields past a shorter
    /// head than this build's read as zero.
    pub fn parse(buf: &'a [u8]) -> Option<Self> {
        Self::read(buf, Text::Utf8)
    }

    /// Reads a bare record whose strings are read as `text` says.
    fn read(buf: &'a [u8], text: Text) -> Option<Self> {
        let (head, mut strings) = RecordReader::split_defaulting::<DeviceHead>(buf, text)?;
        Some(Self {
            session: SessionId::new(head.session.get()),
            n_streams: head.n_streams,
            name: strings.take(head.name_len)?,
            serial: strings.take(head.serial_len)?,
            firmware: strings.take(head.firmware_len)?,
            protocol: head.protocol,
        })
    }
}

/// Shape of one data stream (`TL_METADATA_STREAM`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stream<'a> {
    /// Stream id.
    pub stream_id: StreamId,
    /// Number of columns in a sample.
    pub n_columns: u8,
    /// Number of segments in the ring.
    pub n_segments: u8,
    /// Bytes per sample, the packed size of all columns.
    pub sample_size: u16,
    /// Samples the device retains for retransmission.
    pub buf_samples: u16,
    /// Stream name.
    pub name: &'a str,
}

#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C, packed)]
struct StreamHead {
    head_len: u8,
    stream_id: u8,
    n_columns: u8,
    n_segments: u8,
    sample_size: U16,
    buf_samples: U16,
    name_len: u8,
}

impl<'a> Stream<'a> {
    /// Length of the head this build reads. A device may declare a longer one.
    pub const HEAD_SIZE: usize = size_of::<StreamHead>();

    /// Writes the bare record, without a `[type][flags]` header, into `buf`,
    /// and returns its length. Strings are truncated to the room left.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if `buf` cannot hold the head.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let mut record = RecordWriter::new(buf, Self::HEAD_SIZE)?;
        let name_len = record.push(self.name);
        Ok(record.finish(StreamHead {
            head_len: Self::HEAD_SIZE as u8,
            stream_id: self.stream_id.value(),
            n_columns: self.n_columns,
            n_segments: self.n_segments,
            sample_size: self.sample_size.into(),
            buf_samples: self.buf_samples.into(),
            name_len,
        }))
    }

    /// Parses a bare record, without a `[type][flags]` header. Returns `None`
    /// if the record is truncated, the stream id is outside 1 to
    /// 127, or a string is not UTF-8. Fields past a shorter head than this
    /// build's read as zero.
    pub fn parse(buf: &'a [u8]) -> Option<Self> {
        Self::read(buf, Text::Utf8)
    }

    /// Reads a bare record whose strings are read as `text` says.
    fn read(buf: &'a [u8], text: Text) -> Option<Self> {
        let (head, mut strings) = RecordReader::split_defaulting::<StreamHead>(buf, text)?;
        Some(Self {
            stream_id: StreamId::try_new(head.stream_id)?,
            n_columns: head.n_columns,
            n_segments: head.n_segments,
            sample_size: head.sample_size.get(),
            buf_samples: head.buf_samples.get(),
            name: strings.take(head.name_len)?,
        })
    }
}

/// Acquisition parameters for one contiguous run of samples
/// (`TL_METADATA_SEGMENT`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Segment<'a> {
    /// Stream id.
    pub stream_id: StreamId,
    /// Segment id.
    pub segment_id: SegmentId,
    /// Segment state.
    pub flags: SegmentFlags,
    /// Timescale of `start_time`.
    pub epoch: Epoch,
    /// Serial of the device that owns the timebase.
    pub timeref_serial: &'a str,
    /// Session id of the timebase source.
    pub timeref_session: SessionId,
    /// Time of sample zero, in seconds after `epoch`.
    pub start_time: u32,
    /// Samples per second before decimation.
    pub sampling_rate: u32,
    /// Samples averaged into each output sample.
    pub decimation: u32,
    /// Filter cutoff in hertz.
    pub filter_cutoff: f32,
    /// Filter applied before decimation.
    pub filter_type: FilterType,
}

#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C, packed)]
struct SegmentHead {
    head_len: u8,
    stream_id: u8,
    segment_id: u8,
    flags: u8,
    epoch: u8,
    timeref_serial_len: u8,
    timeref_session: U32,
    start_time: U32,
    sampling_rate: U32,
    decimation: U32,
    filter_cutoff: F32,
    filter_type: u8,
}

impl<'a> Segment<'a> {
    /// Length of the head this build reads. A device may declare a longer one.
    pub const HEAD_SIZE: usize = size_of::<SegmentHead>();

    /// Whether the record describes a segment, which its
    /// [`VALID`](SegmentFlags::VALID) flag says.
    pub fn is_populated(&self) -> bool {
        self.flags.contains(SegmentFlags::VALID)
    }

    /// Writes the bare record, without a `[type][flags]` header, into `buf`,
    /// and returns its length. Strings are truncated to the room left.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if `buf` cannot hold the head.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let mut record = RecordWriter::new(buf, Self::HEAD_SIZE)?;
        let timeref_serial_len = record.push(self.timeref_serial);
        Ok(record.finish(SegmentHead {
            head_len: Self::HEAD_SIZE as u8,
            stream_id: self.stream_id.value(),
            segment_id: self.segment_id.value(),
            flags: self.flags.bits(),
            epoch: self.epoch.value(),
            timeref_serial_len,
            timeref_session: self.timeref_session.value().into(),
            start_time: self.start_time.into(),
            sampling_rate: self.sampling_rate.into(),
            decimation: self.decimation.into(),
            filter_cutoff: self.filter_cutoff.into(),
            filter_type: self.filter_type.value(),
        }))
    }

    /// Parses a bare record, without a `[type][flags]` header. Returns `None`
    /// if the record is truncated, the stream id is outside 1 to
    /// 127, or a string is not UTF-8. Fields past a shorter head than this
    /// build's read as zero.
    pub fn parse(buf: &'a [u8]) -> Option<Self> {
        Self::read(buf, Text::Utf8)
    }

    /// Reads a bare record whose strings are read as `text` says.
    fn read(buf: &'a [u8], text: Text) -> Option<Self> {
        let (head, mut strings) = RecordReader::split_defaulting::<SegmentHead>(buf, text)?;
        Some(Self {
            stream_id: StreamId::try_new(head.stream_id)?,
            segment_id: SegmentId::new(head.segment_id),
            flags: SegmentFlags::from_bits(head.flags),
            epoch: Epoch::new(head.epoch),
            timeref_session: SessionId::new(head.timeref_session.get()),
            start_time: head.start_time.get(),
            sampling_rate: head.sampling_rate.get(),
            decimation: head.decimation.get(),
            filter_cutoff: head.filter_cutoff.get(),
            filter_type: FilterType::new(head.filter_type),
            timeref_serial: strings.take(head.timeref_serial_len)?,
        })
    }
}

/// The time reference a segment's times count from. Two segments are on the
/// same time reference only if all three fields are equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimeReference<'a> {
    /// Timescale the times count in.
    pub epoch: Epoch,
    /// Session id of the timebase source.
    pub session: SessionId,
    /// Serial of the device that owns the timebase.
    pub serial: &'a str,
}

/// One column of a stream's sample (`TL_METADATA_COLUMN`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Column<'a> {
    /// Stream id.
    pub stream_id: StreamId,
    /// Position of this column within the packed sample.
    pub index: ColumnId,
    /// Sample encoding.
    pub data_type: DataType,
    /// Column name.
    pub name: &'a str,
    /// Units of the value.
    pub units: &'a str,
    /// Description of the column.
    pub description: &'a str,
}

#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C, packed)]
struct ColumnHead {
    head_len: u8,
    stream_id: u8,
    index: u8,
    data_type: u8,
    name_len: u8,
    units_len: u8,
    description_len: u8,
}

impl<'a> Column<'a> {
    /// Length of the head this build reads. A device may declare a longer one.
    pub const HEAD_SIZE: usize = size_of::<ColumnHead>();

    /// Writes the bare record, without a `[type][flags]` header, into `buf`,
    /// and returns its length. Strings are truncated to the room left.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if `buf` cannot hold the head.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let mut record = RecordWriter::new(buf, Self::HEAD_SIZE)?;
        let name_len = record.push(self.name);
        let units_len = record.push(self.units);
        let description_len = record.push(self.description);
        Ok(record.finish(ColumnHead {
            head_len: Self::HEAD_SIZE as u8,
            stream_id: self.stream_id.value(),
            index: self.index.value(),
            data_type: self.data_type.value(),
            name_len,
            units_len,
            description_len,
        }))
    }

    /// Parses a bare record, without a `[type][flags]` header. Returns `None`
    /// if the record is truncated, the stream id is outside 1 to
    /// 127, or a string is not UTF-8. Fields past a shorter head than this
    /// build's read as zero.
    pub fn parse(buf: &'a [u8]) -> Option<Self> {
        Self::read(buf, Text::Utf8)
    }

    /// Reads a bare record whose strings are read as `text` says.
    fn read(buf: &'a [u8], text: Text) -> Option<Self> {
        let (head, mut strings) = RecordReader::split_defaulting::<ColumnHead>(buf, text)?;
        Some(Self {
            stream_id: StreamId::try_new(head.stream_id)?,
            index: ColumnId::new(head.index),
            data_type: DataType::new(head.data_type),
            name: strings.take(head.name_len)?,
            units: strings.take(head.units_len)?,
            description: strings.take(head.description_len)?,
        })
    }
}

/// Defines a view that reads one kind of bare record in place.
macro_rules! record_view {
    ($view:ident, $fields:ident, $head:ident) => {
        #[doc = concat!("A bare [`", stringify!($fields), "`] record, read in place.")]
        ///
        /// [`new_checked`](Self::new_checked) checks the record once. Each
        /// accessor then reads its field from the record's bytes, without
        /// copying the record or checking its strings again in full. A field
        /// past a shorter head than this build's reads as zero. Equality is
        /// byte equality, so a head field this build does not know still
        /// counts.
        #[derive(Clone, Copy, PartialEq, Eq)]
        pub struct $view<'a> {
            record: &'a [u8],
        }

        impl<'a> $view<'a> {
            /// Returns a view of `record`, or `None` if it does not parse as
            /// this record.
            pub fn new_checked(record: &'a [u8]) -> Option<Self> {
                $fields::parse(record)?;
                Some(Self { record })
            }

            /// Returns a view of `record` without checking it.
            ///
            /// # Panics
            ///
            /// Accessors panic if `record` would not pass
            /// [`new_checked`](Self::new_checked).
            pub fn new_unchecked(record: &'a [u8]) -> Self {
                Self { record }
            }

            /// Returns the bare record the view reads.
            pub fn bytes(&self) -> &'a [u8] {
                self.record
            }

            /// Returns every field this build knows, for writing the record
            /// again.
            pub fn fields(&self) -> $fields<'a> {
                $fields::parse(self.record).expect("a view's record was checked")
            }

            /// Reads the head field of type `T` at `offset`, or zero when the
            /// record's head ends before it.
            fn field<T: FromBytes>(&self, offset: usize) -> T {
                head_field(self.record, offset)
            }

            fn split(&self) -> ($head, RecordReader<'a>) {
                RecordReader::split_defaulting::<$head>(self.record, Text::Utf8)
                    .expect("a view's record was checked")
            }
        }

        impl core::fmt::Debug for $view<'_> {
            fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                self.fields().fmt(formatter)
            }
        }
    };
}

/// Reads the `n`th string of a checked record, after skipping the lengths
/// before it.
fn nth_string<'a>(mut strings: RecordReader<'a>, before: &[u8], len: u8) -> &'a str {
    for &skipped in before {
        strings.skip(skipped).expect("a view's record was checked");
    }
    strings.take(len).expect("a view's record was checked")
}

/// Reads the head field of type `T` at `offset` of a checked record, or zero
/// when the head the record declares ends before the field, the default the
/// protocol gives a field an older device does not send.
fn head_field<T: FromBytes>(record: &[u8], offset: usize) -> T {
    let end = offset + size_of::<T>();
    record
        .get(offset..end)
        .filter(|_| end <= usize::from(record[0]))
        .and_then(|bytes| T::read_from_bytes(bytes).ok())
        .unwrap_or_else(T::new_zeroed)
}

record_view!(DeviceView, Device, DeviceHead);
record_view!(StreamView, Stream, StreamHead);
record_view!(SegmentView, Segment, SegmentHead);
record_view!(ColumnView, Column, ColumnHead);

impl<'a> DeviceView<'a> {
    /// Session id of the device.
    pub fn session(&self) -> SessionId {
        SessionId::new(
            self.field::<U32>(core::mem::offset_of!(DeviceHead, session))
                .get(),
        )
    }

    /// Streams the host should expect to be described in this sweep.
    pub fn n_streams(&self) -> u8 {
        self.field::<u8>(core::mem::offset_of!(DeviceHead, n_streams))
    }

    /// The protocol revision the device keeps, 0 from firmware that declares none.
    pub fn protocol(&self) -> u8 {
        self.field::<u8>(core::mem::offset_of!(DeviceHead, protocol))
    }

    /// Whether the device runs this protocol at all, declaring a revision as no C firmware does. Such
    /// a device marks its streams' starts and stops and the last announcement of each commit.
    pub fn declares_protocol(&self) -> bool {
        self.protocol() > 0
    }

    /// Device name.
    pub fn name(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(strings, &[], head.name_len)
    }

    /// Device serial.
    pub fn serial(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(strings, &[head.name_len], head.serial_len)
    }

    /// Firmware build serial.
    pub fn firmware(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(
            strings,
            &[head.name_len, head.serial_len],
            head.firmware_len,
        )
    }
}

impl<'a> StreamView<'a> {
    /// Stream id.
    ///
    /// # Panics
    ///
    /// Panics if the view reads a record that
    /// [`new_checked`](Self::new_checked) would refuse.
    pub fn stream_id(&self) -> StreamId {
        StreamId::try_new(self.field::<u8>(core::mem::offset_of!(StreamHead, stream_id)))
            .expect("a view's record was checked")
    }

    /// Number of columns in a sample.
    pub fn n_columns(&self) -> u8 {
        self.field::<u8>(core::mem::offset_of!(StreamHead, n_columns))
    }

    /// Number of segments in the ring.
    pub fn n_segments(&self) -> u8 {
        self.field::<u8>(core::mem::offset_of!(StreamHead, n_segments))
    }

    /// Bytes per sample, the packed size of all columns.
    pub fn sample_size(&self) -> u16 {
        self.field::<U16>(core::mem::offset_of!(StreamHead, sample_size))
            .get()
    }

    /// Samples the device retains for retransmission.
    pub fn buf_samples(&self) -> u16 {
        self.field::<U16>(core::mem::offset_of!(StreamHead, buf_samples))
            .get()
    }

    /// Stream name.
    pub fn name(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(strings, &[], head.name_len)
    }
}

impl<'a> SegmentView<'a> {
    /// Stream id.
    ///
    /// # Panics
    ///
    /// Panics if the view reads a record that
    /// [`new_checked`](Self::new_checked) would refuse.
    pub fn stream_id(&self) -> StreamId {
        StreamId::try_new(self.field::<u8>(core::mem::offset_of!(SegmentHead, stream_id)))
            .expect("a view's record was checked")
    }

    /// Segment id.
    pub fn segment_id(&self) -> SegmentId {
        SegmentId::new(self.field::<u8>(core::mem::offset_of!(SegmentHead, segment_id)))
    }

    /// Segment state.
    pub fn flags(&self) -> SegmentFlags {
        SegmentFlags::from_bits(self.field::<u8>(core::mem::offset_of!(SegmentHead, flags)))
    }

    /// Whether the record describes a segment, which its
    /// [`VALID`](SegmentFlags::VALID) flag says.
    pub fn is_populated(&self) -> bool {
        self.flags().contains(SegmentFlags::VALID)
    }

    /// Timescale of `start_time`.
    pub fn epoch(&self) -> Epoch {
        Epoch::new(self.field::<u8>(core::mem::offset_of!(SegmentHead, epoch)))
    }

    /// Serial of the device that owns the timebase.
    pub fn timeref_serial(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(strings, &[], head.timeref_serial_len)
    }

    /// Session id of the timebase source.
    pub fn timeref_session(&self) -> SessionId {
        SessionId::new(
            self.field::<U32>(core::mem::offset_of!(SegmentHead, timeref_session))
                .get(),
        )
    }

    /// The time reference the segment's times count from.
    pub fn time_reference(&self) -> TimeReference<'a> {
        TimeReference {
            epoch: self.epoch(),
            session: self.timeref_session(),
            serial: self.timeref_serial(),
        }
    }

    /// Time of sample zero, in seconds after `epoch`.
    pub fn start_time(&self) -> u32 {
        self.field::<U32>(core::mem::offset_of!(SegmentHead, start_time))
            .get()
    }

    /// Whether `other` names the same segment. That is the same id, start
    /// time and time reference.
    pub fn is_same_segment(&self, other: &SegmentView<'_>) -> bool {
        self.segment_id() == other.segment_id()
            && self.start_time() == other.start_time()
            && self.time_reference() == other.time_reference()
    }

    /// Samples per second before decimation.
    pub fn sampling_rate(&self) -> u32 {
        self.field::<U32>(core::mem::offset_of!(SegmentHead, sampling_rate))
            .get()
    }

    /// Samples averaged into each output sample.
    pub fn decimation(&self) -> u32 {
        self.field::<U32>(core::mem::offset_of!(SegmentHead, decimation))
            .get()
    }

    /// Rows per second, `sampling_rate / decimation`, or `None` if either is
    /// zero.
    pub fn rate_hz(&self) -> Option<f64> {
        let (sampling_rate, decimation) = (self.sampling_rate(), self.decimation());
        (sampling_rate != 0 && decimation != 0)
            .then(|| f64::from(sampling_rate) / f64::from(decimation))
    }

    /// Seconds from one row to the next, `decimation / sampling_rate`, or
    /// `None` if either is zero.
    pub fn period(&self) -> Option<f64> {
        let (sampling_rate, decimation) = (self.sampling_rate(), self.decimation());
        (sampling_rate != 0 && decimation != 0)
            .then(|| f64::from(decimation) / f64::from(sampling_rate))
    }

    /// Filter cutoff in hertz.
    pub fn filter_cutoff(&self) -> f32 {
        self.field::<F32>(core::mem::offset_of!(SegmentHead, filter_cutoff))
            .get()
    }

    /// Filter applied before decimation.
    pub fn filter_type(&self) -> FilterType {
        FilterType::new(self.field::<u8>(core::mem::offset_of!(SegmentHead, filter_type)))
    }
}

impl<'a> ColumnView<'a> {
    /// Stream id.
    ///
    /// # Panics
    ///
    /// Panics if the view reads a record that
    /// [`new_checked`](Self::new_checked) would refuse.
    pub fn stream_id(&self) -> StreamId {
        StreamId::try_new(self.field::<u8>(core::mem::offset_of!(ColumnHead, stream_id)))
            .expect("a view's record was checked")
    }

    /// Position of this column within the packed sample.
    pub fn index(&self) -> ColumnId {
        ColumnId::new(self.field::<u8>(core::mem::offset_of!(ColumnHead, index)))
    }

    /// Sample encoding.
    pub fn data_type(&self) -> DataType {
        DataType::new(self.field::<u8>(core::mem::offset_of!(ColumnHead, data_type)))
    }

    /// Column name.
    pub fn name(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(strings, &[], head.name_len)
    }

    /// Units of the value.
    pub fn units(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(strings, &[head.name_len], head.units_len)
    }

    /// Description of the column.
    pub fn description(&self) -> &'a str {
        let (head, strings) = self.split();
        nth_string(
            strings,
            &[head.name_len, head.units_len],
            head.description_len,
        )
    }
}

/// Record type byte of a metadata record, as both the `dev.metadata` RPC and
/// the `METADATA` packet spell it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum MetadataType {
    /// Device record, 1.
    Device,
    /// Stream record, 2.
    Stream,
    /// Segment record, 3.
    Segment,
    /// Column record, 4.
    Column,
    /// Any other record type.
    Unknown(u8),
}

impl From<u8> for MetadataType {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::Device,
            2 => Self::Stream,
            3 => Self::Segment,
            4 => Self::Column,
            other => Self::Unknown(other),
        }
    }
}

impl From<MetadataType> for u8 {
    fn from(kind: MetadataType) -> Self {
        match kind {
            MetadataType::Device => 1,
            MetadataType::Stream => 2,
            MetadataType::Segment => 3,
            MetadataType::Column => 4,
            MetadataType::Unknown(value) => value,
        }
    }
}

/// One metadata record.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Metadata<'a> {
    /// Device identity and stream count.
    Device(Device<'a>),
    /// Shape of one stream.
    Stream(Stream<'a>),
    /// Acquisition parameters of one segment.
    Segment(Segment<'a>),
    /// One column of a stream.
    Column(Column<'a>),
}

impl<'a> Metadata<'a> {
    /// Returns `true` if record type `kind` has a defined layout, 1 to 4.
    pub const fn defines(kind: u8) -> bool {
        matches!(kind, 1..=4)
    }

    /// Writes the bare record into `buf` and returns its type byte and length.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if `buf` cannot hold the head.
    pub fn write_record(&self, buf: &mut [u8]) -> Result<(u8, usize), WriteError> {
        let (kind, len) = match self {
            Self::Device(record) => (MetadataType::Device, record.write(buf)?),
            Self::Stream(record) => (MetadataType::Stream, record.write(buf)?),
            Self::Segment(record) => (MetadataType::Segment, record.write(buf)?),
            Self::Column(record) => (MetadataType::Column, record.write(buf)?),
        };
        Ok((kind.into(), len))
    }

    /// Writes one `dev.metadata` reply frame, `[type][record length u8][record]`,
    /// into `buf` and returns its length.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if `buf` cannot hold the frame
    /// header and the record head, and [`WriteError::RecordTooLong`] if the
    /// record is longer than a `u8` length holds.
    pub fn write_reply_frame(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let record = buf
            .get_mut(METADATA_REPLY_FRAME_HEADER..)
            .ok_or(WriteError::BufferTooSmall)?;
        let (kind, len) = self.write_record(record)?;
        buf[0] = kind;
        buf[1] = u8::try_from(len).map_err(|_| WriteError::RecordTooLong)?;
        Ok(METADATA_REPLY_FRAME_HEADER + len)
    }

    /// Returns the length of the bare record, with each string capped at 255
    /// bytes.
    pub fn record_len(&self) -> usize {
        fn string(value: &str) -> usize {
            value.len().min(u8::MAX as usize)
        }
        match self {
            Self::Device(r) => {
                Device::HEAD_SIZE + string(r.name) + string(r.serial) + string(r.firmware)
            }
            Self::Stream(r) => Stream::HEAD_SIZE + string(r.name),
            Self::Segment(r) => Segment::HEAD_SIZE + string(r.timeref_serial),
            Self::Column(r) => {
                Column::HEAD_SIZE + string(r.name) + string(r.units) + string(r.description)
            }
        }
    }

    /// Writes a full `METADATA` packet with `flags` into `buf` and returns its
    /// length. Strings are truncated to the room left.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if the head does not fit, and
    /// [`WriteError::PayloadTooLarge`] if the payload exceeds
    /// [`Packet::MAX_PAYLOAD`].
    pub fn write(&self, flags: MetadataFlags, buf: &mut [u8]) -> Result<usize, WriteError> {
        let record = buf
            .get_mut(Header::SIZE + METADATA_HEADER_SIZE..)
            .ok_or(WriteError::BufferTooSmall)?;
        let (kind, len) = self.write_record(record)?;
        write_metadata_headers(buf, kind, flags, len)
    }

    /// Parses a record and its flags from a `METADATA` packet payload, without
    /// the packet header. Returns `None` for an unknown record type or a
    /// malformed record.
    pub fn parse(payload: &'a [u8]) -> Option<(Self, MetadataFlags)> {
        let (kind, flags, record) = split_metadata(payload)?;
        Some((parse_record(kind, record)?, flags))
    }
}

/// Writes the packet and metadata headers around a record already in place.
/// Returns the packet length, or [`WriteError::PayloadTooLarge`] if the
/// payload is too big.
fn write_metadata_headers(
    buf: &mut [u8],
    kind: u8,
    flags: MetadataFlags,
    record_len: usize,
) -> Result<usize, WriteError> {
    let payload_len = METADATA_HEADER_SIZE + record_len;
    Header::for_payload(PacketType::METADATA, payload_len)?
        .write((&mut buf[..Header::SIZE]).try_into().unwrap());
    buf[Header::SIZE] = kind;
    buf[Header::SIZE + 1] = flags.bits();
    Ok(Header::SIZE + payload_len)
}

/// Writes a full `METADATA` packet that carries the bare `record` unchanged,
/// and returns its length.
///
/// # Errors
///
/// Returns [`WriteError::BufferTooSmall`] if it does not fit `buf`, and
/// [`WriteError::PayloadTooLarge`] if it does not fit a packet.
pub fn write_metadata_record(
    buf: &mut [u8],
    kind: u8,
    flags: MetadataFlags,
    record: &[u8],
) -> Result<usize, WriteError> {
    let start = Header::SIZE + METADATA_HEADER_SIZE;
    buf.get_mut(start..start + record.len())
        .ok_or(WriteError::BufferTooSmall)?
        .copy_from_slice(record);
    write_metadata_headers(buf, kind, flags, record.len())
}

/// Splits a `METADATA` payload into its record type, flags, and bare record,
/// without parsing the record. Returns `None` if the payload is under two
/// bytes.
pub fn split_metadata(payload: &[u8]) -> Option<(u8, MetadataFlags, &[u8])> {
    let (head, record) = payload.split_at_checked(METADATA_HEADER_SIZE)?;
    Some((head[0], MetadataFlags::from_bits(head[1]), record))
}

/// Shortest head a record can declare, its own length byte and one field.
const MIN_RECORD_HEAD: usize = 2;

/// Splits a record into the head it declares and the strings after it.
/// Returns `None` if the record is truncated or the head is under two bytes.
pub fn split_record(record: &[u8]) -> Option<(&[u8], &[u8])> {
    let declared = *record.first()? as usize;
    if declared < MIN_RECORD_HEAD || record.len() < declared {
        return None;
    }
    Some(record.split_at(declared))
}

impl DeviceHead {
    /// Where the head holds the length of each string, in string order.
    const STRINGS: [usize; 3] = [
        core::mem::offset_of!(DeviceHead, name_len),
        core::mem::offset_of!(DeviceHead, serial_len),
        core::mem::offset_of!(DeviceHead, firmware_len),
    ];
}

impl StreamHead {
    /// Where the head holds the length of each string, in string order.
    const STRINGS: [usize; 1] = [core::mem::offset_of!(StreamHead, name_len)];
}

impl SegmentHead {
    /// Where the head holds the length of each string, in string order.
    const STRINGS: [usize; 1] = [core::mem::offset_of!(SegmentHead, timeref_serial_len)];
}

impl ColumnHead {
    /// Where the head holds the length of each string, in string order.
    const STRINGS: [usize; 3] = [
        core::mem::offset_of!(ColumnHead, name_len),
        core::mem::offset_of!(ColumnHead, units_len),
        core::mem::offset_of!(ColumnHead, description_len),
    ];
}

/// Parses the bare `record` as record type `kind`. Returns `None` for a type
/// with no defined layout or a record that does not parse.
fn parse_record(kind: u8, record: &[u8]) -> Option<Metadata<'_>> {
    read_record(kind, record, Text::Utf8)
}

/// Reads the bare `record` as record type `kind` with its strings read as
/// `text` says. Returns `None` for a type with no defined layout or a
/// record that does not read.
fn read_record(kind: u8, record: &[u8], text: Text) -> Option<Metadata<'_>> {
    Some(match MetadataType::from(kind) {
        MetadataType::Device => Metadata::Device(Device::read(record, text)?),
        MetadataType::Stream => Metadata::Stream(Stream::read(record, text)?),
        MetadataType::Segment => Metadata::Segment(Segment::read(record, text)?),
        MetadataType::Column => Metadata::Column(Column::read(record, text)?),
        MetadataType::Unknown(_) => return None,
    })
}

/// A bare metadata record of a defined type whose framing holds.
///
/// Its head and the lengths of its strings are read as [`Metadata::parse`]
/// reads them, and its text is not read. [`read`](Self::read) reads its
/// fields and checks its text.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct MetadataRecord<'a> {
    kind: MetadataType,
    record: &'a [u8],
}

impl<'a> MetadataRecord<'a> {
    /// Returns the bare `record` of type `kind`, or `None` if the type has
    /// no defined layout or the record would not parse for a reason other
    /// than its text.
    pub fn new(kind: u8, record: &'a [u8]) -> Option<Self> {
        read_record(kind, record, Text::Unread)?;
        Some(Self {
            kind: kind.into(),
            record,
        })
    }

    /// Returns the record's type.
    pub fn kind(&self) -> MetadataType {
        self.kind
    }

    /// Returns the bare record.
    pub fn bytes(&self) -> &'a [u8] {
        self.record
    }

    /// Returns the record's fields as [`Metadata::parse`] reads them, or
    /// `None` if a string is not UTF-8.
    pub fn read(&self) -> Option<Metadata<'a>> {
        read_record(self.kind.into(), self.record, Text::Utf8)
    }

    /// Calls `f` with the record's fields, read with each string that is not
    /// UTF-8 repaired by [`repair_record_text`]. Returns `None` if the record
    /// does not repair within [`Packet::MAX_PAYLOAD`] bytes.
    pub fn read_lossy<R>(&self, f: impl FnOnce(Metadata<'_>) -> R) -> Option<R> {
        if let Some(fields) = self.read() {
            return Some(f(fields));
        }
        let mut out = [0; Packet::MAX_PAYLOAD];
        let room = out.get_mut(..repaired_record_room(self.record.len()))?;
        let len = repair_record_text(self.kind.into(), self.record, room)?;
        Some(f(read_record(self.kind.into(), &out[..len], Text::Utf8)?))
    }
}

/// Prints the fields [`MetadataRecord::read_lossy`] reads, or the type and
/// the bare record when they do not read.
impl core::fmt::Debug for MetadataRecord<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self.read_lossy(|fields| fields.fmt(f)) {
            Some(result) => result,
            None => (f.debug_struct("MetadataRecord"))
                .field("kind", &self.kind)
                .field("record", &self.record)
                .finish(),
        }
    }
}

/// Returns the room a repair of a bare record of `record_len` bytes is given.
/// It is `record_len` or 255 bytes, whichever is larger. A repaired string
/// grows as each invalid sequence becomes U+FFFD, and a record of 255 bytes
/// is the longest a `dev.metadata` reply frame holds, as its length is one
/// byte. So a short record may grow to that length and no further.
pub const fn repaired_record_room(record_len: usize) -> usize {
    if record_len > u8::MAX as usize {
        record_len
    } else {
        u8::MAX as usize
    }
}

/// Writes the bare `record` of type `kind` into `out` with the text of each
/// string repaired, and returns the length written. Callers give it the
/// room [`repaired_record_room`] returns for the record.
///
/// Each string that is not UTF-8 becomes what [`String::from_utf8_lossy`]
/// gives for it, with U+FFFD in place of each invalid sequence. Text that is
/// UTF-8 is unchanged. The output is the head as the record declares it,
/// with only the string lengths rewritten, then each string cut on a
/// character boundary to the room left in `out` and to 255 bytes in turn,
/// then the bytes the record holds after its last string as far as `out`
/// has room. A record that parses comes back unchanged when `out` holds it.
///
/// Returns `None` if `kind` has no defined layout, if the record would be
/// refused for a reason other than its text, or if `out` cannot hold the
/// head. Whenever it returns a length, the output parses as `kind`.
///
/// [`String::from_utf8_lossy`]: https://doc.rust-lang.org/std/string/struct.String.html#method.from_utf8_lossy
pub fn repair_record_text(kind: u8, record: &[u8], out: &mut [u8]) -> Option<usize> {
    let lengths: &[usize] = match MetadataType::from(kind) {
        MetadataType::Device => &DeviceHead::STRINGS,
        MetadataType::Stream => &StreamHead::STRINGS,
        MetadataType::Segment => &SegmentHead::STRINGS,
        MetadataType::Column => &ColumnHead::STRINGS,
        MetadataType::Unknown(_) => return None,
    };
    let (head, mut rest) = split_record(record)?;
    out.get_mut(..head.len())?.copy_from_slice(head);
    let mut len = head.len();
    for &offset in lengths {
        // A length the declared head does not reach is zero.
        let Some(&declared) = head.get(offset) else {
            continue;
        };
        let (text, after) = rest.split_at_checked(usize::from(declared))?;
        rest = after;
        let written = write_lossy(text, &mut out[len..]);
        out[offset] = written as u8;
        len += written;
    }
    let tail = rest.len().min(out.len() - len);
    out[len..len + tail].copy_from_slice(&rest[..tail]);
    len += tail;
    parse_record(kind, &out[..len])?;
    Some(len)
}

/// Writes the longest prefix of the lossy UTF-8 reading of `text` that ends
/// on a character boundary and fits both `out` and 255 bytes. Returns its
/// length.
fn write_lossy(text: &[u8], out: &mut [u8]) -> usize {
    const REPLACEMENT: &[u8] = "\u{FFFD}".as_bytes();
    let limit = out.len().min(u8::MAX as usize);
    let mut len = 0;
    for chunk in text.utf8_chunks() {
        let valid = chunk.valid();
        let mut keep = valid.len().min(limit - len);
        while !valid.is_char_boundary(keep) {
            keep -= 1;
        }
        out[len..len + keep].copy_from_slice(&valid.as_bytes()[..keep]);
        len += keep;
        if keep < valid.len() {
            return len;
        }
        if !chunk.invalid().is_empty() {
            if limit - len < REPLACEMENT.len() {
                return len;
            }
            out[len..len + REPLACEMENT.len()].copy_from_slice(REPLACEMENT);
            len += REPLACEMENT.len();
        }
    }
    len
}

/// Name of the RPC that reads metadata records on demand.
pub const METADATA_RPC_METHOD: &str = "dev.metadata";
/// Most selectors one `dev.metadata` request may carry.
pub const MAX_METADATA_SELECTORS: usize = 16;
/// Segment index selecting whichever segment is currently acquiring.
pub const CURRENT_SEGMENT: u8 = 0xff;
/// Size of the `[type][record length u8]` header before the record in each
/// reply frame.
pub const METADATA_REPLY_FRAME_HEADER: usize = 2;
/// Most frame bytes in one `dev.metadata` reply. A reply may hold fewer
/// records than were selected.
pub const MAX_METADATA_REPLY_SIZE: usize = Packet::MAX_PAYLOAD - crate::rpc::REPLY_HEADER_SIZE;

/// One `dev.metadata` request selector, encoded as `[type][stream id][index]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct MetadataSelector {
    /// Record type requested.
    pub mtype: MetadataType,
    /// Stream id. Ignored for a device record.
    pub stream_id: u8,
    /// Segment or column index, with [`CURRENT_SEGMENT`] naming the segment
    /// being acquired. Ignored for device and stream records.
    pub index: u8,
}

impl MetadataSelector {
    /// Encoded size of one selector.
    pub const SIZE: usize = 3;

    /// Creates the selector for the device record.
    pub const fn device() -> Self {
        Self {
            mtype: MetadataType::Device,
            stream_id: 0,
            index: 0,
        }
    }

    /// Creates a selector for the record of stream `stream_id`.
    pub const fn stream(stream_id: u8) -> Self {
        Self {
            mtype: MetadataType::Stream,
            stream_id,
            index: 0,
        }
    }

    /// Creates a selector for segment `index` of stream `stream_id`. `index`
    /// may be [`CURRENT_SEGMENT`].
    pub const fn segment(stream_id: u8, index: u8) -> Self {
        Self {
            mtype: MetadataType::Segment,
            stream_id,
            index,
        }
    }

    /// Creates a selector for column `index` of stream `stream_id`.
    pub const fn column(stream_id: u8, index: u8) -> Self {
        Self {
            mtype: MetadataType::Column,
            stream_id,
            index,
        }
    }

    /// Returns the three request bytes.
    pub fn encode(self) -> [u8; Self::SIZE] {
        [self.mtype.into(), self.stream_id, self.index]
    }
}

/// Why a `dev.metadata` request argument does not parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum MetadataRequestError {
    /// Argument length is not a multiple of three.
    #[error("argument length is not a whole number of selectors")]
    Misaligned,
    /// More than sixteen selectors.
    #[error("more selectors than a request may carry")]
    TooManySelectors,
}

/// The selectors of a `dev.metadata` request argument. An empty argument
/// selects a device-chosen prefix of all records.
#[derive(Debug, Clone, Copy)]
pub struct MetadataRequest<'a> {
    arg: &'a [u8],
}

impl<'a> MetadataRequest<'a> {
    /// Parses the selectors of a request argument.
    ///
    /// # Errors
    ///
    /// Returns [`MetadataRequestError::Misaligned`] if the length of `arg` is
    /// not a multiple of three, and [`MetadataRequestError::TooManySelectors`]
    /// if it holds more than [`MAX_METADATA_SELECTORS`].
    pub fn parse(arg: &'a [u8]) -> Result<Self, MetadataRequestError> {
        if !arg.len().is_multiple_of(MetadataSelector::SIZE) {
            return Err(MetadataRequestError::Misaligned);
        }
        if arg.len() / MetadataSelector::SIZE > MAX_METADATA_SELECTORS {
            return Err(MetadataRequestError::TooManySelectors);
        }
        Ok(Self { arg })
    }

    /// Returns `true` if the argument is empty, which requests the device's
    /// default set.
    pub fn is_bootstrap(&self) -> bool {
        self.arg.is_empty()
    }

    /// Returns the selectors in request order.
    pub fn selectors(&self) -> impl Iterator<Item = MetadataSelector> + 'a {
        let (selectors, _) = self.arg.as_chunks::<{ MetadataSelector::SIZE }>();

        selectors
            .iter()
            .map(|&[record_type, stream_id, index]| MetadataSelector {
                mtype: record_type.into(),
                stream_id,
                index,
            })
    }
}

/// The `[type][record length u8][record]` frames of a `dev.metadata` reply.
#[derive(Debug, Clone, Copy)]
pub struct MetadataReply<'a> {
    frames: &'a [u8],
}

impl<'a> MetadataReply<'a> {
    /// Parses the frames of a reply payload. Returns `None` if any frame is
    /// truncated.
    pub fn parse(reply: &'a [u8]) -> Option<Self> {
        let mut remaining = reply;
        while !remaining.is_empty() {
            let (head, rest) = remaining.split_at_checked(METADATA_REPLY_FRAME_HEADER)?;
            remaining = rest.get(usize::from(head[1])..)?;
        }
        Some(Self { frames: reply })
    }
}

impl<'a> Iterator for MetadataReply<'a> {
    type Item = (MetadataType, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (head, rest) = self.frames.split_at_checked(METADATA_REPLY_FRAME_HEADER)?;
        let (record, remaining) = rest.split_at_checked(usize::from(head[1]))?;
        self.frames = remaining;
        Some((head[0].into(), record))
    }
}

/// A run of consecutive samples from one stream segment. It holds at least
/// one sample byte, and the codec neither writes nor reads a sample packet
/// with none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Samples<'a> {
    /// Stream id.
    pub stream_id: StreamId,
    /// Segment id.
    pub segment_id: SegmentId,
    /// Sample number of the first sample in `data`.
    pub first: SampleNumber,
    /// Samples packed back to back, each `Stream::sample_size` bytes.
    pub data: &'a [u8],
}

impl<'a> Samples<'a> {
    /// Byte offset of the first sample in a data packet.
    pub const DATA_OFFSET: usize = Header::SIZE + SAMPLE_HEADER_SIZE;

    /// Writes a full sample packet into `buf` and returns its length.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`write_header`](Self::write_header).
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let total = Self::write_header(
            buf,
            self.stream_id,
            self.segment_id,
            self.first,
            self.data.len(),
        )?;
        buf[Self::DATA_OFFSET..total].copy_from_slice(self.data);
        Ok(total)
    }

    /// Writes the headers of a packet carrying `data_len` bytes of samples
    /// already in place at [`Self::DATA_OFFSET`], and returns the packet
    /// length.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::SampleNumberTooLarge`] if `first` does not fit
    /// its field, [`WriteError::NoSamples`] if `data_len` is 0,
    /// [`WriteError::PayloadTooLarge`] if the payload exceeds
    /// [`Packet::MAX_PAYLOAD`], and [`WriteError::BufferTooSmall`] if `buf`
    /// cannot hold the packet, in that order.
    pub fn write_header(
        buf: &mut [u8],
        stream_id: StreamId,
        segment_id: SegmentId,
        first: SampleNumber,
        data_len: usize,
    ) -> Result<usize, WriteError> {
        if !first.fits_stream_packet() {
            return Err(WriteError::SampleNumberTooLarge);
        }
        if data_len == 0 {
            return Err(WriteError::NoSamples);
        }
        let payload_len = SAMPLE_HEADER_SIZE + data_len;
        let total = Header::SIZE + payload_len;
        let ptype = PacketType::stream(stream_id.value()).ok_or(WriteError::NotAPacket)?;
        let header = Header::for_payload(ptype, payload_len)?;
        if buf.len() < total {
            return Err(WriteError::BufferTooSmall);
        }
        let head = buf.first_chunk_mut().ok_or(WriteError::BufferTooSmall)?;
        header.write(head);
        buf[Header::SIZE..Header::SIZE + 3].copy_from_slice(&first.to_le_bytes()[..3]);
        buf[Header::SIZE + 3] = segment_id.value();
        Ok(total)
    }

    /// Parses a sample packet from its header and payload. Returns `None` if it
    /// is not a sample packet of streams 1 to 127, or if the payload is too
    /// short to carry the sample header and one sample byte.
    pub fn parse(header: Header, payload: &'a [u8]) -> Option<Self> {
        let stream_id = header.ptype.sample_stream()?;
        let (head, data) = payload.split_at_checked(SAMPLE_HEADER_SIZE)?;
        if data.is_empty() {
            return None;
        }
        Some(Self {
            stream_id,
            segment_id: SegmentId::new(head[3]),
            first: SampleNumber::new(u32::from_le_bytes([head[0], head[1], head[2], 0])),
            data,
        })
    }
}

/// Writer of a record, a fixed-size head whose first byte is its own length
/// followed by the strings the head measures. Strings are appended in call
/// order and truncated on a character boundary when the buffer fills.
pub(crate) struct RecordWriter<'a> {
    buf: &'a mut [u8],
    len: usize,
}

impl<'a> RecordWriter<'a> {
    /// Returns a writer of a record whose head is `head` bytes, or
    /// [`WriteError::BufferTooSmall`] if `buf` cannot hold the head.
    pub(crate) fn new(buf: &'a mut [u8], head: usize) -> Result<Self, WriteError> {
        if buf.len() < head {
            return Err(WriteError::BufferTooSmall);
        }
        Ok(Self { buf, len: head })
    }

    /// Appends `value` and returns how many of its bytes fit.
    pub(crate) fn push(&mut self, value: &str) -> u8 {
        let mut len = value
            .len()
            .min(self.buf.len() - self.len)
            .min(u8::MAX as usize);
        while !value.is_char_boundary(len) {
            len -= 1;
        }
        self.buf[self.len..self.len + len].copy_from_slice(&value.as_bytes()[..len]);
        self.len += len;
        len as u8
    }

    /// Lays `head` over the room reserved for it and returns the record length.
    pub(crate) fn finish(self, head: impl IntoBytes + Immutable) -> usize {
        self.buf[..size_of_val(&head)].copy_from_slice(head.as_bytes());
        self.len
    }
}

/// How a [`RecordReader`] reads the bytes of each string.
#[derive(Clone, Copy)]
enum Text {
    /// Each string is UTF-8, or the record does not read.
    Utf8,
    /// Each string reads as empty, and its bytes are not read.
    Unread,
}

/// Reader of a record written by [`RecordWriter`]. Strings start at the head
/// length found on the wire. A record with head fields this build does not know
/// still parses.
pub(crate) struct RecordReader<'a> {
    strings: &'a [u8],
    text: Text,
}

impl<'a> RecordReader<'a> {
    /// Returns the head this build reads and a reader of the strings after the
    /// head on the wire, which may be longer but never shorter.
    pub(crate) fn split<H: FromBytes + KnownLayout + Immutable>(
        record: &'a [u8],
    ) -> Option<(&'a H, Self)> {
        let (declared, strings) = split_record(record)?;
        let (head, _) = H::ref_from_prefix(declared).ok()?;
        let text = Text::Utf8;
        Some((head, Self { strings, text }))
    }

    /// Returns the head this build reads and a reader of the strings after the
    /// head on the wire, read as `text` says. A head shorter than this build's
    /// leaves the fields it does not reach zero, the default the protocol
    /// gives a field an older device does not send. A longer one is read as
    /// far as this build knows.
    fn split_defaulting<H: FromBytes + IntoBytes>(
        record: &'a [u8],
        text: Text,
    ) -> Option<(H, Self)> {
        let (declared, strings) = split_record(record)?;
        let mut head = H::new_zeroed();
        let known = declared.len().min(size_of::<H>());
        head.as_mut_bytes()[..known].copy_from_slice(&declared[..known]);
        Some((head, Self { strings, text }))
    }

    /// Skips the next string of `len` bytes. Returns `None` if the record ends
    /// first.
    fn skip(&mut self, len: u8) -> Option<()> {
        self.strings = self.strings.get(len as usize..)?;
        Some(())
    }

    pub(crate) fn take(&mut self, len: u8) -> Option<&'a str> {
        let (value, rest) = self.strings.split_at_checked(len as usize)?;
        self.strings = rest;
        match self.text {
            Text::Utf8 => core::str::from_utf8(value).ok(),
            Text::Unread => Some(""),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Laws of metadata records and of the capture metadata reply, which is
    //! framed as they are.
    //!
    //! A record is drawn as its bytes, from the heads the firmware structs
    //! `tl_metadata_device`, `tl_metadata_stream`, `tl_metadata_segment`,
    //! `tl_metadata_column` and `capture_metadata_fixed` lay out, which
    //! [`layout`] measures and one test pins byte by byte. The laws read those
    //! bytes and write them back, so a reader and a writer cannot agree on a
    //! wrong offset, and a float is compared by its bits.
    //!
    //! Two oracles read a record from its bytes alone. [`framed`] finds its
    //! strings, and [`cut_in_turn`] says what a buffer keeps of them.
    //!
    //! A head cut inside a field is not drawn. `parse` reads the bytes of the
    //! field that are there and the view reads zero, and no device sends one.

    use super::*;
    use crate::capture::CaptureMetadata;
    use crate::packet::{Checked, PacketError, Payload};
    use crate::payload::strategy::{bytes, bytes_to, cut_in_turn, octet, text, write_over_any};
    use core::ops::RangeInclusive;
    use proptest::prelude::*;
    use proptest::sample::{select, Index};
    use proptest::test_runner::TestCaseError;

    /// The type a capture metadata reply is given here. It names no record on
    /// the wire.
    const CAPTURE: u8 = 0;

    /// The longest string a length byte measures.
    const MAX_STRING: usize = u8::MAX as usize;

    /// The size of the head of record type `kind`, where it holds the length
    /// of each string in the order the strings follow it, and where an older
    /// device's head may end, after each field but the last.
    fn layout(kind: u8) -> (usize, &'static [usize], &'static [usize]) {
        match kind {
            CAPTURE => (30, &[26, 27, 28, 29], &[]),
            1 => (10, &[1, 6, 7], &[2, 6, 7, 8, 9]),
            2 => (9, &[8], &[2, 3, 4, 6, 8]),
            3 => (27, &[5], &[2, 3, 4, 5, 6, 10, 14, 18, 22, 26]),
            _ => (7, &[4, 5, 6], &[2, 3, 4, 5, 6]),
        }
    }

    /// A record type in `kinds`, a head of it whose string lengths are not set
    /// yet, and strings of up to `max` bytes for it.
    fn record(
        kinds: RangeInclusive<u8>,
        max: usize,
    ) -> impl Strategy<Value = (u8, Vec<u8>, Vec<String>)> {
        let stream = prop_oneof![Just(1), Just(127), 1..=127u8];
        (kinds, stream).prop_flat_map(move |(kind, stream)| {
            let (size, lengths, _) = layout(kind);
            let head = prop::collection::vec(octet(), size).prop_map(move |mut head| {
                head[0] = size as u8;
                match kind {
                    CAPTURE => head[3] = 0, // reserved
                    1 => {}
                    _ => head[1] = stream,
                }
                head
            });
            let strings = prop::collection::vec(text(max), lengths.len());
            (Just(kind), head, strings)
        })
    }

    /// The bytes of a record, `head` with the length of each string it reaches
    /// and then the strings.
    fn laid_out(kind: u8, head: &[u8], strings: &[&str]) -> Vec<u8> {
        let mut record = head.to_vec();
        for (&at, text) in layout(kind).1.iter().zip(strings) {
            if let Some(len) = record.get_mut(at) {
                *len = text.len() as u8;
            }
        }
        record.extend(strings.concat().bytes());
        record
    }

    /// The bytes of each string of `record`, or `None` where its head, its
    /// stream id or a string is not whole. A length the head does not reach is
    /// zero.
    fn framed(kind: u8, record: &[u8]) -> Option<Vec<&[u8]>> {
        let (size, lengths, _) = layout(kind);
        let head = usize::from(*record.first()?);
        let shortest = if kind == CAPTURE { size } else { 2 };
        let mut rest = record.get(head..).filter(|_| head >= shortest)?;
        if kind > 4 || (kind > 1 && !(1..=127).contains(&record[1])) {
            return None;
        }
        let strings = lengths.iter().map(|&at| {
            let len = if at < head {
                usize::from(record[at])
            } else {
                0
            };
            let (text, after) = rest.split_at_checked(len)?;
            rest = after;
            Some(text)
        });
        strings.collect()
    }

    /// A record as the code reads it.
    #[derive(Clone, Copy, Debug)]
    enum Read<'a> {
        Record(Metadata<'a>),
        Capture(CaptureMetadata<'a>),
    }
    use Read::{Capture, Record};

    impl<'a> Read<'a> {
        fn write(self, buf: &mut [u8]) -> Result<usize, WriteError> {
            match self {
                Record(record) => record.write_record(buf).map(|(_, len)| len),
                Capture(reply) => reply.write(buf),
            }
        }

        /// The strings in the order the record carries them.
        fn strings(&mut self) -> Vec<&mut &'a str> {
            match self {
                Record(Metadata::Device(r)) => vec![&mut r.name, &mut r.serial, &mut r.firmware],
                Record(Metadata::Stream(r)) => vec![&mut r.name],
                Record(Metadata::Segment(r)) => vec![&mut r.timeref_serial],
                Record(Metadata::Column(r)) => vec![&mut r.name, &mut r.units, &mut r.description],
                Capture(r) => vec![&mut r.name, &mut r.units, &mut r.x_name, &mut r.x_units],
            }
        }
    }

    fn read(kind: u8, record: &[u8]) -> Option<Read<'_>> {
        match kind {
            CAPTURE => CaptureMetadata::parse(record).map(Capture),
            _ => parse_record(kind, record).map(Record),
        }
    }

    /// Reads a record with the accessors of its view, if its type has one.
    #[rustfmt::skip]
    fn view(kind: u8, record: &[u8]) -> Option<Read<'_>> {
        Some(Record(match kind {
            1 => {
                let v = DeviceView::new_checked(record)?;
                let (name, serial, firmware) = (v.name(), v.serial(), v.firmware());
                let (session, n_streams, protocol) = (v.session(), v.n_streams(), v.protocol());
                Metadata::Device(Device { session, n_streams, name, serial, firmware, protocol })
            }
            2 => {
                let v = StreamView::new_checked(record)?;
                let (stream_id, n_columns, n_segments) = (v.stream_id(), v.n_columns(), v.n_segments());
                let (sample_size, buf_samples, name) = (v.sample_size(), v.buf_samples(), v.name());
                Metadata::Stream(Stream { stream_id, n_columns, n_segments, sample_size, buf_samples, name })
            }
            3 => {
                let v = SegmentView::new_checked(record)?;
                let (stream_id, segment_id, flags) = (v.stream_id(), v.segment_id(), v.flags());
                let (epoch, timeref_session, timeref_serial) = (v.epoch(), v.timeref_session(), v.timeref_serial());
                let (start_time, sampling_rate, decimation) = (v.start_time(), v.sampling_rate(), v.decimation());
                let (filter_cutoff, filter_type) = (v.filter_cutoff(), v.filter_type());
                Metadata::Segment(Segment {
                    stream_id, segment_id, flags, epoch, timeref_serial, timeref_session,
                    start_time, sampling_rate, decimation, filter_cutoff, filter_type,
                })
            }
            4 => {
                let v = ColumnView::new_checked(record)?;
                let (stream_id, index, data_type) = (v.stream_id(), v.index(), v.data_type());
                let (name, units, description) = (v.name(), v.units(), v.description());
                Metadata::Column(Column { stream_id, index, data_type, name, units, description })
            }
            _ => return read(kind, record),
        }))
    }

    /// Fails the case unless `record`, read by its parse and through its view,
    /// writes `expected`, whatever the buffer held before.
    fn writes(kind: u8, record: &[u8], expected: &[u8]) -> Result<(), TestCaseError> {
        for read in [read(kind, record), view(kind, record)] {
            let read = read.ok_or_else(|| TestCaseError::fail("the record does not read"))?;
            let (len, written) = write_over_any(expected.len(), |buf| read.write(buf))?;
            prop_assert_eq!((len, &written[..]), (Ok(expected.len()), expected));
        }
        Ok(())
    }

    /// The bytes of a record of each type and what they hold, no two fields of
    /// a record alike, and the bit of each flag.
    #[test]
    fn each_record_matches_the_packed_wire_layout() {
        #[rustfmt::skip]
        let rows: [(&[u8], Read<'_>); 5] = [
            (&[10, 2, 1, 2, 3, 4, 3, 1, 5, 6, b'A', b'B', b'C', b'D', b'E', b'F'],
             Record(Metadata::Device(Device {
                 session: SessionId::new(0x0403_0201), n_streams: 5, name: "AB", serial: "CDE", firmware: "F",
                 protocol: 6,
             }))),
            (&[9, 4, 6, 2, 0x34, 0x12, 0x78, 0x56, 3, b'i', b'm', b'u'],
             Record(Metadata::Stream(Stream {
                 stream_id: StreamId::new(4), n_columns: 6, n_segments: 2, sample_size: 0x1234, buf_samples: 0x5678,
                 name: "imu",
             }))),
            (&[27, 4, 5, 6, 3, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 0, 0, 0x20, 0x41, 2, b'S'],
             Record(Metadata::Segment(Segment {
                 stream_id: StreamId::new(4), segment_id: SegmentId::new(5), flags: SegmentFlags::from_bits(6),
                 epoch: Epoch::UNIX, timeref_serial: "S", timeref_session: SessionId::new(0x0403_0201),
                 start_time: 0x0807_0605, sampling_rate: 0x0C0B_0A09, decimation: 0x100F_0E0D,
                 filter_cutoff: 10.0, filter_type: FilterType::IIR_SP_LPF2,
             }))),
            (&[7, 4, 5, 0x42, 1, 2, 3, b'x', b'n', b'T', b'e', b'n', b'd'],
             Record(Metadata::Column(Column {
                 stream_id: StreamId::new(4), index: ColumnId::new(5), data_type: DataType::F32,
                 name: "x", units: "nT", description: "end",
             }))),
            (&[30, 9, 0x42, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 0, 0, 0x20, 0x41, 0, 0, 0xA0, 0x40, 0, 0, 0x80, 0x3F,
               1, 2, 0, 3, b'a', b'n', b'T', b's', b'e', b'c'],
             Capture(CaptureMetadata {
                 version: 9, data_type: DataType::F32, data_size: 0x0403_0201, block_size: 0x0605, length: 0x0A09_0807,
                 y_calibration: 10.0, x_offset: 5.0, x_stride: 1.0, name: "a", units: "nT", x_name: "", x_units: "sec",
             })),
        ];
        for (kind, (bytes, record)) in [1, 2, 3, 4, CAPTURE].into_iter().zip(rows) {
            let read = read(kind, bytes).unwrap();
            assert_eq!(format!("{read:?}"), format!("{record:?}"));
        }
        let view = StreamView::new_checked(rows[1].0).unwrap();
        assert_eq!(format!("{view:?}"), format!("{:?}", view.fields()));
        assert_eq!(view.bytes(), rows[1].0);

        use {MetadataFlags as Meta, SegmentFlags as Of};
        let meta = [Meta::PERIODIC, Meta::UPDATE, Meta::LAST];
        assert_eq!(meta.map(Meta::bits), [1, 2, 4]);
        let segment = [Of::VALID, Of::ACTIVE, Of::HOLDOVER, Of::START];
        assert_eq!(segment.map(Of::bits), [1, 2, 4, 8]);
    }

    proptest! {
        /// A record writes back as it was read. A head longer than this
        /// build's is read as far as this build knows, and the strings start
        /// after it.
        #[test]
        fn a_record_is_written_as_it_was_read(
            (kind, head, strings) in record(0..=4, MAX_STRING),
            extra in prop_oneof![Just(1), Just(225), 1..=225usize].prop_flat_map(bytes),
        ) {
            let strings: Vec<&str> = strings.iter().map(String::as_str).collect();
            let record = laid_out(kind, &head, &strings);
            writes(kind, &record, &record)?;

            let mut longer = record.clone();
            longer[0] += extra.len() as u8;
            longer.splice(head.len()..head.len(), extra);
            writes(kind, &longer, &record)?;
        }

        /// A head cut after one of its fields reads as a whole one with zeros
        /// past the cut, and so with no string it does not measure.
        #[test]
        fn a_shorter_head_reads_zero_past_its_end(
            (kind, mut head, strings) in record(1..=4, MAX_STRING),
            end in any::<Index>(),
        ) {
            let (_, lengths, ends) = layout(kind);
            let end = *end.get(ends);
            head[end..].fill(0);
            let measured = strings.iter().zip(lengths).filter(|(_, &at)| at < end);
            let strings: Vec<&str> = measured.map(|(text, _)| text.as_str()).collect();
            let whole = laid_out(kind, &head, &strings);
            let mut older = whole.clone();
            older[0] = end as u8;
            older.drain(end..head.len());
            writes(kind, &older, &whole)?;
        }

        /// Into a buffer that holds the head and some room more, each string
        /// in turn keeps what fits the room left and 255 bytes, cut on a
        /// character boundary. A buffer short of the head is refused. A
        /// metadata record travels so in a `METADATA` packet of up to 500
        /// bytes of payload, and in a reply frame of up to 255 of record.
        #[test]
        fn strings_are_cut_to_the_room_left(
            (kind, head, strings) in record(0..=4, 300),
            at_limit in prop::option::of(select(vec![255, 256, 498, 499])),
            room in any::<Index>(),
            flags in octet(),
        ) {
            let strings: Vec<&str> = strings.iter().map(String::as_str).collect();
            let room = match at_limit {
                Some(limit) => limit - head.len(),
                None => room.index(strings.concat().len() + 2),
            };
            let bare = laid_out(kind, &head, &vec![""; strings.len()]);
            let mut record = read(kind, &bare).unwrap();
            for (slot, text) in record.strings().into_iter().zip(&strings) {
                *slot = text;
            }
            let cut = laid_out(kind, &head, &cut_in_turn(&strings, room));

            let (len, written) = write_over_any(head.len() + room, |buf| record.write(buf))?;
            prop_assert_eq!(len, Ok(cut.len()));
            prop_assert_eq!(&written[..cut.len()], &cut[..]);
            let (short, _) = write_over_any(head.len() - 1, |buf| record.write(buf))?;
            prop_assert_eq!(short, Err(WriteError::BufferTooSmall));

            let Record(metadata) = record else {
                return Ok(());
            };
            let whole: usize = strings.iter().map(|text| text.len().min(MAX_STRING)).sum();
            prop_assert_eq!(metadata.record_len(), head.len() + whole);

            let [low, high] = (2 + cut.len() as u16).to_le_bytes();
            let packet = [&[11, 0, low, high, kind, flags][..], &cut].concat();
            let carried = match cut.len() {
                0..=498 => Ok(packet.len()),
                _ => Err(WriteError::PayloadTooLarge),
            };
            let flags = MetadataFlags::from_bits(flags);
            let room = head.len() + room;
            let (len, written) = write_over_any(6 + room, |buf| metadata.write(flags, buf))?;
            let (relayed, relay) =
                write_over_any(packet.len(), |buf| write_metadata_record(buf, kind, flags, &cut))?;
            prop_assert_eq!((len, relayed), (carried, carried));
            if carried.is_ok() {
                prop_assert_eq!(&written[..packet.len()], &packet[..]);
                prop_assert_eq!(&relay, &packet);
            }
            let (short, _) = write_over_any(5 + head.len(), |buf| metadata.write(flags, buf))?;
            prop_assert_eq!(short, Err(WriteError::BufferTooSmall));

            let (len, written) = write_over_any(2 + room, |buf| metadata.write_reply_frame(buf))?;
            if cut.len() > MAX_STRING {
                prop_assert_eq!(len, Err(WriteError::RecordTooLong));
            } else {
                prop_assert_eq!(len, Ok(2 + cut.len()));
                let frame = &written[..2 + cut.len()];
                prop_assert_eq!(frame, &[&[kind, cut.len() as u8][..], &cut].concat()[..]);
                let frames: Vec<_> = MetadataReply::parse(frame).unwrap().collect();
                prop_assert_eq!(frames, vec![(MetadataType::from(kind), &cut[..])]);
            }
        }

        /// Any bytes read as their record type says or not at all. A record
        /// reads exactly when [`framed`] finds its strings and each is UTF-8,
        /// and the check of the packet that carries it leaves the text unread.
        #[test]
        fn a_record_reads_when_its_strings_lie_in_it_and_are_text(
            (kind, record) in any_record(),
            flags in octet(),
        ) {
            let framed = framed(kind, &record);
            let strings: Option<Vec<&str>> = framed.as_ref().and_then(|strings| {
                strings.iter().map(|text| core::str::from_utf8(text).ok()).collect()
            });
            let read = read(kind, &record);
            let kept = read.map(|mut read| read.strings().into_iter().map(|text| *text).collect());
            prop_assert_eq!(kept, strings);
            prop_assert_eq!(Metadata::defines(kind), (1..=4).contains(&kind));
            if kind == CAPTURE {
                return Ok(());
            }

            let [low, high] = (2 + record.len() as u16).to_le_bytes();
            let raw = [&[11, 0, low, high, kind, flags][..], &record].concat();
            let flags = MetadataFlags::from_bits(flags);
            let read = format!("{read:?}");
            let parsed = Metadata::parse(&raw[Header::SIZE..]);
            prop_assert!(parsed.is_none_or(|(_, parsed)| parsed == flags));
            prop_assert_eq!(format!("{:?}", parsed.map(|(record, _)| Record(record))), &read[..]);
            match Checked::exact(&raw).map(|checked| checked.payload()) {
                Ok(Payload::Metadata(kept, kept_flags)) => {
                    prop_assert!(framed.is_some());
                    prop_assert_eq!((kept.kind(), kept.bytes()), (kind.into(), &record[..]));
                    prop_assert_eq!(kept_flags, flags);
                    prop_assert_eq!(format!("{:?}", kept.read().map(Record)), read);
                }
                Ok(payload) => prop_assert!(kind > 4, "{:?}", payload),
                Err(error) => {
                    prop_assert_eq!(error, PacketError::InvalidPayload);
                    prop_assert!(framed.is_none());
                }
            }
        }

        /// Metadata and segment flags are sets of bits.
        #[test]
        fn flags_are_sets_of_bits(a in octet(), b in octet()) {
            let (meta, other) = (MetadataFlags::from_bits(a), MetadataFlags::from_bits(b));
            prop_assert_eq!(meta.bits(), a);
            prop_assert_eq!(meta.is_empty(), a == 0);
            prop_assert_eq!(meta.contains(other), a & b == b);
            prop_assert_eq!(meta.union(other).bits(), a | b);
            prop_assert_eq!((meta | other).bits(), a | b);
            let (segment, other) = (SegmentFlags::from_bits(a), SegmentFlags::from_bits(b));
            prop_assert_eq!(segment.bits(), a);
            prop_assert_eq!(segment.is_empty(), a == 0);
            prop_assert_eq!(segment.contains(other), a & b == b);
            prop_assert_eq!(segment.union(other).bits(), a | b);
            prop_assert_eq!((segment | other).bits(), a | b);
        }

        /// A repair gives the record [`repaired`] does and refuses the same
        /// ones, whatever the buffer held before. A lenient read of a record
        /// and its `Debug` text give the fields of its repair.
        #[test]
        fn a_repair_reads_each_string_lossily_and_cuts_it_in_turn(
            (kind, record) in damaged(),
            (room, filled) in (any::<Index>(), any::<bool>()),
        ) {
            // Half the rooms end where a replacement character ends, so the
            // room left for it is its length exactly.
            let full = repaired(kind, &record, 3 * record.len()).unwrap_or_default();
            let ends: Vec<usize> = (0..=full.len())
                .filter(|&end| full[..end].ends_with("\u{FFFD}".as_bytes()))
                .collect();
            let room = match filled && !ends.is_empty() {
                true => *room.get(&ends),
                false => room.index(3 * record.len() + 3),
            };
            let (len, out) = write_over_any(room, |out| {
                repair_record_text(kind, &record, out).ok_or(WriteError::BufferTooSmall)
            })?;
            let expected = repaired(kind, &record, room);
            prop_assert_eq!(len.ok().map(|len| &out[..len]), expected.as_deref());

            let kept = MetadataRecord::new(kind, &record);
            prop_assert_eq!(kept.is_some(), framed(kind, &record).is_some());
            if let Some(kept) = kept.filter(|_| record.len() <= Packet::MAX_PAYLOAD) {
                let whole = repaired(kind, &record, repaired_record_room(record.len())).unwrap();
                let fields = format!("{:?}", parse_record(kind, &whole).unwrap());
                prop_assert_eq!(format!("{kept:?}"), &fields[..]);
                prop_assert_eq!(kept.read_lossy(|read| format!("{read:?}")), Some(fields));
            }
        }
    }

    /// A record type and bytes for it. A tenth are any bytes. The rest are a
    /// record with strings of up to 16 bytes and one byte changed, a quarter of
    /// them cut anywhere, and a fifth of them under another type.
    fn any_record() -> impl Strategy<Value = (u8, Vec<u8>)> {
        let other = prop_oneof![
            4 => Just(None),
            1 => prop_oneof![0..=5u8, Just(u8::MAX)].prop_map(Some),
        ];
        let byte = prop_oneof![
            3 => select(vec![0, 1, 2, 29, 31, 127, 128, 255]),
            1 => any::<u8>(),
        ];
        let cut = prop_oneof![3 => Just(None), 1 => any::<Index>().prop_map(Some)];
        prop_oneof![
            1 => (0..=4u8, bytes_to(80)),
            9 => (record(0..=4, 16), other, (any::<Index>(), byte), cut).prop_map(
                |((kind, head, strings), other, (at, byte), cut)| {
                    let strings: Vec<&str> = strings.iter().map(String::as_str).collect();
                    let mut record = laid_out(kind, &head, &strings);
                    *at.get_mut(&mut record) = byte;
                    if let Some(cut) = cut {
                        record.truncate(cut.index(record.len() + 1));
                    }
                    (other.unwrap_or(kind), record)
                }
            ),
        ]
    }

    /// A metadata record's type and bytes. Half are a record with up to eight
    /// bytes of its strings set to ones that break UTF-8 or any value, and a
    /// quarter of those with the byte after the head length changed. The rest
    /// are what [`any_record`] gives.
    fn damaged() -> impl Strategy<Value = (u8, Vec<u8>)> {
        let byte = prop_oneof![
            6 => select(vec![0x80, 0xB0, 0xC2, 0xE2, 0xF0, 0xFF]),
            1 => any::<u8>(),
        ];
        let changes = prop::collection::vec((any::<Index>(), byte), 0..=8);
        let second = prop_oneof![3 => Just(None), 1 => select(vec![0, 128, 255]).prop_map(Some)];
        prop_oneof![
            (record(1..=4, MAX_STRING), changes, second).prop_map(
                |((kind, head, strings), changes, second)| {
                    let strings: Vec<&str> = strings.iter().map(String::as_str).collect();
                    let mut record = laid_out(kind, &head, &strings);
                    record[1] = second.unwrap_or(record[1]);
                    let text = &mut record[head.len()..];
                    if !text.is_empty() {
                        (changes.iter()).for_each(|(at, byte)| *at.get_mut(text) = *byte);
                    }
                    (kind, record)
                }
            ),
            any_record().prop_filter("a metadata record", |&(kind, _)| kind != CAPTURE),
        ]
    }

    /// The record a repair of `record` into `room` bytes gives, its head, then
    /// each string as `from_utf8_lossy` reads it and [`cut_in_turn`] cuts it,
    /// then the bytes after the last string as far as there is room.
    fn repaired(kind: u8, record: &[u8], room: usize) -> Option<Vec<u8>> {
        let strings = framed(kind, record)?;
        let (head, rest) = record.split_at(usize::from(record[0]));
        let lossy = strings.iter().map(|text| String::from_utf8_lossy(text));
        let lossy: Vec<String> = lossy.map(Into::into).collect();
        let lossy: Vec<&str> = lossy.iter().map(String::as_str).collect();
        let kept = cut_in_turn(&lossy, room.checked_sub(head.len())?);
        let mut out = laid_out(kind, head, &kept);
        let left = room - out.len();
        out.extend(rest[strings.concat().len()..].iter().take(left));
        Some(out)
    }

    #[test]
    fn the_room_for_a_repair_is_the_record_or_a_reply_frame_whichever_is_longer() {
        assert_eq!(repaired_record_room(0), 255);
        assert_eq!(repaired_record_room(10), 255);
        assert_eq!(repaired_record_room(255), 255);
        assert_eq!(repaired_record_room(300), 300);
    }

    /// A segment's rate is its sampling rate over its decimation and its
    /// period is the decimation over the sampling rate. A zero in either
    /// field gives neither.
    #[test]
    fn a_segment_rate_and_period_come_from_its_sampling_rate_and_decimation() {
        let rate_and_period = |sampling_rate: u32, decimation: u32| {
            let mut record = [0; 27];
            record[..2].copy_from_slice(&[27, 1]);
            record[14..18].copy_from_slice(&sampling_rate.to_le_bytes());
            record[18..22].copy_from_slice(&decimation.to_le_bytes());
            let view = SegmentView::new_checked(&record).unwrap();
            (view.rate_hz(), view.period())
        };
        let (rate, period) = (1000.0 / 3.0, 3.0 / 1000.0);
        assert_eq!(rate_and_period(1000, 3), (Some(rate), Some(period)));
        for (sampling_rate, decimation) in [(1000, 0), (0, 3), (0, 0)] {
            assert_eq!(rate_and_period(sampling_rate, decimation), (None, None));
        }
    }

    /// A request holds up to sixteen whole selectors, and one with none is
    /// the bootstrap.
    #[test]
    fn a_metadata_request_reads_as_its_selectors() {
        let read = |arg: &[u8]| {
            let request = MetadataRequest::parse(arg)?;
            Ok((
                request.is_bootstrap(),
                request.selectors().collect::<Vec<_>>(),
            ))
        };
        let selectors = [
            MetadataSelector::device(),
            MetadataSelector::stream(1),
            MetadataSelector::segment(1, CURRENT_SEGMENT),
            MetadataSelector::column(1, 2),
        ];
        let arg = selectors.map(MetadataSelector::encode).concat();
        assert_eq!(arg, [1, 0, 0, 2, 1, 0, 3, 1, 0xff, 4, 1, 2]);
        assert_eq!(read(&arg), Ok((false, selectors.to_vec())));
        assert_eq!(read(&[]), Ok((true, vec![])));
        assert_eq!(read(&[1, 0]), Err(MetadataRequestError::Misaligned));
        assert!(read(&[0; 16 * 3]).is_ok());
        let oversized = read(&[0; 17 * 3]);
        assert_eq!(oversized, Err(MetadataRequestError::TooManySelectors));
    }

    #[test]
    fn a_truncated_reply_fails_validation_instead_of_yielding_a_prefix() {
        assert!(MetadataReply::parse(&[]).is_some());
        assert!(MetadataReply::parse(&[1, 2, 7, 7]).is_some());
        // A second frame that promises more than remains, and half a header.
        assert!(MetadataReply::parse(&[1, 2, 7, 7, 4, 10, 0]).is_none());
        assert!(MetadataReply::parse(&[3]).is_none());
    }

    #[test]
    fn a_full_reply_fits_one_rpc_reply() {
        let fits = |len| {
            let (mut buf, frames) = ([0; Packet::MAX_SIZE], vec![0; len]);
            crate::rpc::write_reply(&mut buf, crate::RpcRequestId::new(1), &frames).is_ok()
        };
        assert!(fits(MAX_METADATA_REPLY_SIZE));
        assert!(!fits(MAX_METADATA_REPLY_SIZE + 1));
    }

    #[test]
    fn sample_headers_go_in_front_of_samples_already_in_place() {
        let mut buf = [0, 0, 0, 0, 0, 0, 0, 0, 5, 6];
        let (stream, segment, first) = (StreamId::new(1), SegmentId::new(4), 0x03_0201);
        let len = Samples::write_header(&mut buf, stream, segment, SampleNumber::new(first), 2);
        assert_eq!(len, Ok(10));
        assert_eq!(buf, [129, 0, 6, 0, 1, 2, 3, 4, 5, 6]);
    }

    /// A type this build does not know is named by its byte.
    #[test]
    fn each_data_and_filter_type_has_its_name() {
        for (data_type, name, size) in [
            (DataType::U8, "u8", 1),
            (DataType::I24, "i24", 3),
            (DataType::F32, "f32", 4),
            (DataType::U64, "u64", 8),
            (DataType::F64, "f64", 8),
            (DataType::new(0x35), "raw53", 3),
        ] {
            assert_eq!((&*data_type.to_string(), data_type.size()), (name, size));
        }
        for (value, name) in [(0, "none"), (3, "iir-bw-lpf4"), (9, "filter9")] {
            assert_eq!(FilterType::new(value).to_string(), name);
        }
    }
}
