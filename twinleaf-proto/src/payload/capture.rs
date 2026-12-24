//! The capture RPC's selector, its status and its metadata reply.
//!
//! A capture RPC takes an `i16` selector as its argument, little endian.
//! `-1` triggers a capture, `-2` reports its [`Status`], `-3` reports its
//! [`CaptureMetadata`], and `0` and up read that block of its data. An empty
//! argument reports the status. [`Selector`] parses and writes the argument.
//!
//! A capture RPC called with the metadata selector replies with a fixed head
//! whose first byte is its own length, then four strings whose lengths the
//! head records. The strings are `name`, `units`, `x_name`, and `x_units`.
//! [`CaptureMetadata`] parses and writes the reply.

use zerocopy::byteorder::little_endian::{F32, U16, U32};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

use crate::data::{DataType, RecordReader, RecordWriter};
use crate::packet::WriteError;
use crate::rpc::RpcError;

/// Where a capture stands, as the status selector reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum Status {
    /// Nothing captured yet.
    Idle = 0,
    /// A capture is in progress.
    Capturing = 1,
    /// Data is ready to read.
    Done = 2,
    /// The last capture failed.
    Error = 4,
}

impl Status {
    /// The byte the status selector replies with.
    pub const fn code(self) -> u8 {
        self as u8
    }

    /// The status a reply byte names, or `None` for a byte no status has.
    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Idle),
            1 => Some(Self::Capturing),
            2 => Some(Self::Done),
            4 => Some(Self::Error),
            _ => None,
        }
    }
}

/// What a capture RPC argument asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Selector {
    /// Start a capture.
    Trigger,
    /// The [`Status`] byte.
    Status,
    /// The [`CaptureMetadata`].
    Metadata,
    /// One block of the data.
    Block(u16),
}

impl Selector {
    /// The largest block index a selector holds.
    pub const MAX_BLOCK: u16 = i16::MAX as u16;

    /// The selector an argument encodes.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::ArgsSize`] for an argument that is neither empty
    /// nor two bytes, and [`RpcError::Invalid`] for a value below `-3`.
    pub fn parse(arg: &[u8]) -> Result<Self, RpcError> {
        let selector = match arg {
            [] => return Ok(Self::Status),
            [low, high] => i16::from_le_bytes([*low, *high]),
            _ => return Err(RpcError::ArgsSize),
        };
        match selector {
            -1 => Ok(Self::Trigger),
            -2 => Ok(Self::Status),
            -3 => Ok(Self::Metadata),
            index if index >= 0 => Ok(Self::Block(index as u16)),
            _ => Err(RpcError::Invalid),
        }
    }

    /// The argument that encodes the selector. `None` for a block above
    /// [`Self::MAX_BLOCK`].
    pub fn arg(self) -> Option<[u8; 2]> {
        let selector: i16 = match self {
            Self::Trigger => -1,
            Self::Status => -2,
            Self::Metadata => -3,
            Self::Block(index) => i16::try_from(index).ok()?,
        };
        Some(selector.to_le_bytes())
    }
}

/// Version of the layout described here (`TL_CAPTURE_METADATA_VERSION`).
pub const METADATA_VERSION: u8 = 1;
/// Length of the head this build reads (`TL_CAPTURE_METADATA_FIXED_LEN`). A
/// device may declare a longer one.
pub const METADATA_FIXED_LEN: usize = size_of::<MetadataHead>();

#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C, packed)]
struct MetadataHead {
    head_len: u8,
    version: u8,
    data_type: u8,
    reserved: u8,
    data_size: U32,
    block_size: U16,
    length: U32,
    y_calibration: F32,
    x_offset: F32,
    x_stride: F32,
    name_len: u8,
    units_len: u8,
    x_name_len: u8,
    x_units_len: u8,
}

/// What one capture holds and how to read it (`capture_metadata_fixed`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CaptureMetadata<'a> {
    /// Layout version of the reply. A reader that does not know it should stop.
    pub version: u8,
    /// Element encoding.
    pub data_type: DataType,
    /// Bytes of capture data the block RPCs serve, `length` elements in all.
    pub data_size: u32,
    /// Bytes one block RPC returns.
    pub block_size: u16,
    /// Elements captured.
    pub length: u32,
    /// Multiplier taking a raw element to its value in `units`.
    pub y_calibration: f32,
    /// X value of element zero, in `x_units`.
    pub x_offset: f32,
    /// X step between consecutive elements.
    pub x_stride: f32,
    /// Capture name.
    pub name: &'a str,
    /// Units of the values.
    pub units: &'a str,
    /// Name of the x axis.
    pub x_name: &'a str,
    /// Units of the x axis.
    pub x_units: &'a str,
}

impl<'a> CaptureMetadata<'a> {
    /// Writes the RPC reply payload into `buf` and returns its length. Strings
    /// are truncated to the room left after the head.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::BufferTooSmall`] if `buf` cannot hold the head.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let mut record = RecordWriter::new(buf, METADATA_FIXED_LEN)?;
        let name_len = record.push(self.name);
        let units_len = record.push(self.units);
        let x_name_len = record.push(self.x_name);
        let x_units_len = record.push(self.x_units);
        Ok(record.finish(MetadataHead {
            head_len: METADATA_FIXED_LEN as u8,
            version: self.version,
            data_type: self.data_type.value(),
            reserved: 0,
            data_size: self.data_size.into(),
            block_size: self.block_size.into(),
            length: self.length.into(),
            y_calibration: self.y_calibration.into(),
            x_offset: self.x_offset.into(),
            x_stride: self.x_stride.into(),
            name_len,
            units_len,
            x_name_len,
            x_units_len,
        }))
    }

    /// Parses an RPC reply payload. Returns `None` if the reply is truncated,
    /// its head is shorter than [`METADATA_FIXED_LEN`], or a string is not
    /// UTF-8. [`Self::version`] is returned unchecked.
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        let (head, mut strings) = RecordReader::split::<MetadataHead>(payload)?;
        Some(Self {
            version: head.version,
            data_type: DataType::new(head.data_type),
            data_size: head.data_size.get(),
            block_size: head.block_size.get(),
            length: head.length.get(),
            y_calibration: head.y_calibration.get(),
            x_offset: head.x_offset.get(),
            x_stride: head.x_stride.get(),
            name: strings.take(head.name_len)?,
            units: strings.take(head.units_len)?,
            x_name: strings.take(head.x_name_len)?,
            x_units: strings.take(head.x_units_len)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every argument of two bytes names one selector, which encodes it
    /// again, or is refused.
    #[test]
    fn selectors_parse_from_the_argument() {
        for value in i16::MIN..=i16::MAX {
            let (arg, selector) = (value.to_le_bytes(), Selector::parse(&value.to_le_bytes()));
            let named = match value {
                0.. => Selector::Block(value as u16),
                -1 => Selector::Trigger,
                -2 => Selector::Status,
                -3 => Selector::Metadata,
                _ => {
                    assert_eq!(selector, Err(RpcError::Invalid));
                    continue;
                }
            };
            assert_eq!((selector, named.arg()), (Ok(named), Some(arg)));
        }
        assert_eq!(Selector::parse(&[]), Ok(Selector::Status));
        assert_eq!(Selector::parse(&[1, 2, 3]), Err(RpcError::ArgsSize));
        assert_eq!(Selector::Block(Selector::MAX_BLOCK + 1).arg(), None);
    }

    /// Each status reads back from its code, and every other byte names no
    /// status.
    #[test]
    fn a_status_reads_back_from_its_code() {
        for code in 0..=u8::MAX {
            let status = match code {
                0 => Some(Status::Idle),
                1 => Some(Status::Capturing),
                2 => Some(Status::Done),
                4 => Some(Status::Error),
                _ => None,
            };
            assert_eq!(Status::from_code(code), status);
            assert_eq!(status.map(Status::code), status.map(|_| code));
        }
    }
}
