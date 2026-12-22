//! The `NAMES` packet, parsed and written by [`Record`].
//!
//! The payload is `{ session: u32le, hash: u32le, name, serial, description }`,
//! each text its length in a byte and its UTF-8 bytes, and the description one
//! that holds only the names of some of the device's stream columns.

use crate::packet::{write_routing, Header, Packet, PacketType, WriteError};
use crate::DeviceRoute;

/// What a recording keeps of the names one device gives its stream columns in
/// one session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record<'a> {
    /// The device's session.
    pub session: u32,
    /// The `rpc.hash` of the table the names were read with.
    pub hash: u32,
    /// The device's name.
    pub name: &'a str,
    /// The device's serial.
    pub serial: &'a str,
    /// A description that holds only the names.
    pub description: &'a [u8],
}

impl<'a> Record<'a> {
    /// Reads the record a `NAMES` payload holds, or `None` where it holds none.
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        let (session, rest) = payload.split_first_chunk()?;
        let (hash, rest) = rest.split_first_chunk()?;
        let (name, rest) = text(rest)?;
        let (serial, description) = text(rest)?;
        Some(Self {
            session: u32::from_le_bytes(*session),
            hash: u32::from_le_bytes(*hash),
            name,
            serial,
            description,
        })
    }

    /// Writes the record as a whole `NAMES` packet to `route` into `buf`, and
    /// returns its length.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::NameTooLong`] if the name or serial is over 255
    /// bytes, [`WriteError::PayloadTooLarge`] if the record is over
    /// [`Packet::MAX_PAYLOAD`] bytes, and [`WriteError::BufferTooSmall`] if
    /// `buf` cannot hold the packet.
    pub fn write(&self, route: DeviceRoute, buf: &mut [u8]) -> Result<usize, WriteError> {
        let length = |text: &str| u8::try_from(text.len()).map_err(|_| WriteError::NameTooLong);
        let parts: [&[u8]; 7] = [
            &self.session.to_le_bytes(),
            &self.hash.to_le_bytes(),
            &[length(self.name)?],
            self.name.as_bytes(),
            &[length(self.serial)?],
            self.serial.as_bytes(),
            self.description,
        ];
        let len: usize = parts.iter().map(|part| part.len()).sum();
        if len > Packet::MAX_PAYLOAD {
            return Err(WriteError::PayloadTooLarge);
        }
        let (head, body) = (buf.split_first_chunk_mut()).ok_or(WriteError::BufferTooSmall)?;
        let body = body.get_mut(..len).ok_or(WriteError::BufferTooSmall)?;
        Header::new(PacketType::NAMES, len as u16).write(head);
        parts.iter().fold(body, |rest, part| {
            let (into, rest) = rest.split_at_mut(part.len());
            into.copy_from_slice(part);
            rest
        });
        write_routing(buf, Header::SIZE + len, route)
    }
}

/// Splits a text, its length in a byte and its UTF-8 bytes, off the front of
/// `bytes`.
fn text(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let (len, rest) = bytes.split_first()?;
    let (text, rest) = rest.split_at_checked(usize::from(*len))?;
    Some((core::str::from_utf8(text).ok()?, rest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packet::{Checked, Payload};

    /// A record reads back as written to its route and one cut short as none, while one a byte
    /// over a payload, a text over its length byte or a buffer a byte short is refused.
    #[test]
    fn a_record_reads_back_as_written() {
        let route = DeviceRoute::from_hops(&[1, 2]).unwrap();
        let fill = [7; Packet::MAX_PAYLOAD];
        let record = |name, description| Record {
            session: 0xDEAD_BEEF,
            hash: 7,
            name,
            serial: "S1",
            description,
        };
        let full = record("dev", &fill[..Packet::MAX_PAYLOAD - 15]);
        let mut buf = [0; Packet::MAX_SIZE];
        let len = full.write(route, &mut buf).unwrap();
        let packet = Checked::exact(&buf[..len]).unwrap();
        let Payload::Unknown(PacketType::NAMES, payload) = packet.payload() else {
            panic!("a names packet reads as {:?}", packet.payload());
        };
        assert_eq!(
            (packet.route(), Record::parse(payload)),
            (route, Some(full))
        );
        let cut = (0..15).map(|len| Record::parse(&payload[..len]));
        assert!(cut.into_iter().all(|record| record.is_none()));

        let long = "n".repeat(256);
        let refused = [
            record("devs", &fill[..Packet::MAX_PAYLOAD - 15]).write(route, &mut buf),
            record(&long, &[]).write(route, &mut buf),
            full.write(route, &mut buf[..len - 1]),
        ];
        let reasons = [
            WriteError::PayloadTooLarge,
            WriteError::NameTooLong,
            WriteError::BufferTooSmall,
        ];
        assert_eq!(refused, reasons.map(Err));
    }
}
