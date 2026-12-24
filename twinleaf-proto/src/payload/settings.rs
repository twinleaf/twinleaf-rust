//! The `SETTING` packet, a setting change broadcast.
//!
//! The payload is `{ name_len: u8, flags: u8 }`, then a `u32le` sequence
//! number if `flags` has [`VERSION`], then the name, then the value. The value
//! runs to the end of the payload. Neither is NUL-terminated. The value is the
//! bytes the RPC of that name would return. [`ENDS`] marks the last
//! announcement of a commit, and the other `flags` bits are reserved and sent
//! as zero. [`Setting`] parses and writes the packet.

use crate::packet::{Header, Packet, PacketType, WriteError};

/// Size of the `{ name_len, flags }` head before the name and value.
pub const SETTING_HEADER_SIZE: usize = 2;
/// Most bytes of name and value together in an unnumbered announcement
/// (`TL_SETTING_MAX_PAYLOAD_SIZE`).
pub const MAX_SETTING_SIZE: usize = Packet::MAX_PAYLOAD - SETTING_HEADER_SIZE;
/// The `flags` bit saying a sequence number follows the head, 0x01.
pub const VERSION: u8 = 0x01;
/// The `flags` bit saying the announcement is the last of its commit, 0x02.
pub const ENDS: u8 = 0x02;
/// Size of the sequence number [`VERSION`] puts after the head.
pub const SEQUENCE_SIZE: usize = 4;

/// One setting announcement, as it travels in a `SETTING` packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Setting<'a> {
    /// RPC name, not NUL-terminated. At most 255 bytes, the limit of its
    /// one-byte length field.
    pub name: &'a [u8],
    /// The device's `settings.version` once this change is counted, or `None`
    /// from firmware that does not number its announcements.
    pub seq: Option<u32>,
    /// The new value, as the RPC of that name would have replied it.
    pub reply: &'a [u8],
    /// Whether it is the last announcement of its commit.
    pub ends: bool,
}

impl<'a> Setting<'a> {
    /// Parses an announcement from a `SETTING` packet payload, without the
    /// packet header. Returns `None` if the payload is truncated.
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        let (&name_len, rest) = payload.split_first()?;
        let (&flags, rest) = rest.split_first()?;
        let (seq, rest) = match flags & VERSION {
            0 => (None, rest),
            _ => rest
                .split_first_chunk()
                .map(|(seq, rest)| (Some(u32::from_le_bytes(*seq)), rest))?,
        };
        let (name, reply) = rest.split_at_checked(name_len as usize)?;
        Some(Self {
            name,
            seq,
            reply,
            ends: flags & ENDS != 0,
        })
    }

    /// Returns the name as text, or `None` if it is not UTF-8.
    pub fn name_str(&self) -> Option<&'a str> {
        core::str::from_utf8(self.name).ok()
    }

    /// Returns the payload length.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::NameTooLong`] if the name is longer than 255
    /// bytes, and [`WriteError::PayloadTooLarge`] if the payload exceeds
    /// [`Packet::MAX_PAYLOAD`].
    pub fn payload_len(&self) -> Result<usize, WriteError> {
        if self.name.len() > u8::MAX as usize {
            return Err(WriteError::NameTooLong);
        }
        let len = self.head_len() + self.name.len() + self.reply.len();
        Header::for_payload(PacketType::SETTING, len).map(|_| len)
    }

    /// Writes a full `SETTING` packet into `buf` and returns its length.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`payload_len`](Self::payload_len), and
    /// [`WriteError::BufferTooSmall`] if the packet does not fit `buf`.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        let payload_len = self.payload_len()?;
        let total = Header::SIZE + payload_len;
        if buf.len() < total {
            return Err(WriteError::BufferTooSmall);
        }
        let hdr = Header::new(PacketType::SETTING, payload_len as u16);
        hdr.write(buf.first_chunk_mut().ok_or(WriteError::BufferTooSmall)?);
        self.write_payload(&mut buf[Header::SIZE..total])?;
        Ok(total)
    }

    /// Writes the payload alone, without a packet header, into `out`, and
    /// returns its length.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`payload_len`](Self::payload_len), and
    /// [`WriteError::BufferTooSmall`] if the payload does not fit `out`.
    pub fn write_payload(&self, out: &mut [u8]) -> Result<usize, WriteError> {
        let len = self.payload_len()?;
        if out.len() < len {
            return Err(WriteError::BufferTooSmall);
        }
        out[0] = self.name.len() as u8;
        out[1] = match self.seq {
            Some(seq) => {
                out[SETTING_HEADER_SIZE..][..SEQUENCE_SIZE].copy_from_slice(&seq.to_le_bytes());
                VERSION
            }
            None => 0,
        } | (ENDS * u8::from(self.ends));
        let name_start = self.head_len();
        let value_start = name_start + self.name.len();
        out[name_start..value_start].copy_from_slice(self.name);
        out[value_start..len].copy_from_slice(self.reply);
        Ok(len)
    }

    fn head_len(&self) -> usize {
        match self.seq {
            Some(_) => SETTING_HEADER_SIZE + SEQUENCE_SIZE,
            None => SETTING_HEADER_SIZE,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_text_only_when_it_is_utf_8() {
        let text = |name| {
            let (seq, reply, ends) = (None, &[][..], false);
            Setting {
                name,
                seq,
                reply,
                ends,
            }
            .name_str()
        };
        assert_eq!(text("é".as_bytes()), Some("é"));
        assert_eq!(text(&[b'a', 0xFF]), None);
    }

    #[test]
    fn max_setting_size_matches_the_wire() {
        // TL_PACKET_MAX_PAYLOAD_SIZE - sizeof(tl_rpc_setting_header)
        assert_eq!(MAX_SETTING_SIZE, 500 - 2);
    }
}
