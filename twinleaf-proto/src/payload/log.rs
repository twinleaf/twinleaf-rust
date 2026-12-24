//! The `LOG` packet, a log message.
//!
//! The payload is `{ data: u32le, level: u8 }` followed by the message bytes.
//! The message runs to the end of the payload and is not NUL-terminated.
//!
//! `data` is chosen by the sender. Twinleaf devices send their uptime in
//! milliseconds. [`LogMessage`] parses and writes the packet.

use crate::packet::{Header, Packet, PacketType, WriteError};

/// Size of the `{ data, level }` head before the message.
pub const LOG_HEADER_SIZE: usize = 5;
/// Longest message one `LOG` packet carries (`TL_LOG_MAX_MESSAGE_SIZE`).
pub const MAX_MESSAGE_SIZE: usize = Packet::MAX_PAYLOAD - LOG_HEADER_SIZE;

/// Severity of a log message (`TL_LOG_*`), 0 for critical up to 4 for debug.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct LogLevel(u8);

impl LogLevel {
    /// Critical, 0.
    pub const CRITICAL: Self = Self(0);
    /// Error, 1.
    pub const ERROR: Self = Self(1);
    /// Warning, 2.
    pub const WARNING: Self = Self(2);
    /// Info, 3.
    pub const INFO: Self = Self(3);
    /// Debug, 4.
    pub const DEBUG: Self = Self(4);

    /// Creates a level from its byte.
    pub const fn new(value: u8) -> Self {
        Self(value)
    }

    /// Returns the level byte.
    pub const fn value(self) -> u8 {
        self.0
    }
}

/// One log message, as it travels in a `LOG` packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogMessage<'a> {
    /// Severity.
    pub level: LogLevel,
    /// Sender-defined value, the uptime in milliseconds on Twinleaf devices.
    pub data: u32,
    /// Message text, not NUL-terminated.
    pub message: &'a [u8],
}

impl<'a> LogMessage<'a> {
    /// Parses a message from a `LOG` packet payload, without the packet header.
    /// Returns `None` if the payload is shorter than [`LOG_HEADER_SIZE`].
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        if payload.len() < LOG_HEADER_SIZE {
            return None;
        }
        Some(Self {
            level: LogLevel::new(payload[4]),
            data: u32::from_le_bytes(*payload.first_chunk()?),
            message: &payload[LOG_HEADER_SIZE..],
        })
    }

    /// Writes a full `LOG` packet into `buf` and returns its length.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::MessageTooLong`] if the message exceeds
    /// [`MAX_MESSAGE_SIZE`], and [`WriteError::BufferTooSmall`] if `buf`
    /// cannot hold the packet.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        if self.message.len() > MAX_MESSAGE_SIZE {
            return Err(WriteError::MessageTooLong);
        }
        let payload_len = LOG_HEADER_SIZE + self.message.len();
        let total = Header::SIZE + payload_len;
        if buf.len() < total {
            return Err(WriteError::BufferTooSmall);
        }
        let hdr = Header::new(PacketType::LOG, payload_len as u16);
        hdr.write(buf.first_chunk_mut().ok_or(WriteError::BufferTooSmall)?);
        buf[Header::SIZE..Header::SIZE + 4].copy_from_slice(&self.data.to_le_bytes());
        buf[Header::SIZE + 4] = self.level.value();
        buf[Header::SIZE + LOG_HEADER_SIZE..total].copy_from_slice(self.message);
        Ok(total)
    }
}
