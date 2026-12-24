//! The `HEARTBEAT` packet, parsed and written by [`Heartbeat`].
//!
//! The payload is `{ session: u32le, settings: u32le }`, the sender's session
//! id and its settings sequence number, or the session id alone from firmware
//! that has no sequence, or anything else, usually empty. A hub sends empty
//! heartbeats to keep a child port awake, and a host sends one when it opens a
//! serial port.

use crate::packet::{Header, PacketType, WriteError};
use crate::SessionId;

/// How often a device sends a heartbeat.
pub const PERIOD: core::time::Duration = core::time::Duration::from_millis(200);

/// Payload length of a heartbeat carrying only a session, `sizeof(tl_session_id)`.
pub const SESSION_PAYLOAD_SIZE: usize = 4;
/// Payload length of a heartbeat carrying a session and a settings sequence.
pub const SETTINGS_PAYLOAD_SIZE: usize = 8;

/// One heartbeat, as it travels in a `HEARTBEAT` packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Heartbeat<'a> {
    /// Which boot the sender is, and how far its settings have moved in it.
    Session {
        /// The session id, telling a receiver which boot it is talking to.
        session: SessionId,
        /// The sequence number of the sender's last setting announcement, or
        /// `None` from firmware that sends only the session.
        settings: Option<u32>,
    },
    /// Any other payload, including the empty one a keepalive carries.
    Any(&'a [u8]),
}

impl<'a> Heartbeat<'a> {
    /// Parses a `HEARTBEAT` payload. A 4- or 8-byte payload is a
    /// [`Session`](Self::Session) and any other is [`Any`](Self::Any). Always
    /// returns `Some`.
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        Some(match payload.split_first_chunk() {
            Some((session, settings))
                if matches!(payload.len(), SESSION_PAYLOAD_SIZE | SETTINGS_PAYLOAD_SIZE) =>
            {
                Self::Session {
                    session: SessionId::from_le_bytes(*session),
                    settings: settings.try_into().ok().map(u32::from_le_bytes),
                }
            }
            _ => Self::Any(payload),
        })
    }

    /// Returns the session id this heartbeat announces, if it announces one.
    pub const fn session(&self) -> Option<SessionId> {
        match self {
            Self::Session { session, .. } => Some(*session),
            Self::Any(_) => None,
        }
    }

    /// Returns the settings sequence number this heartbeat carries, if it carries one.
    pub const fn settings(&self) -> Option<u32> {
        match self {
            Self::Session { settings, .. } => *settings,
            Self::Any(_) => None,
        }
    }

    /// Writes a full `HEARTBEAT` packet into `buf` and returns its length.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::PayloadTooLarge`] if the payload exceeds
    /// [`Packet::MAX_PAYLOAD`](crate::packet::Packet::MAX_PAYLOAD), and [`WriteError::BufferTooSmall`] if `buf`
    /// cannot hold the packet.
    pub fn write(&self, buf: &mut [u8]) -> Result<usize, WriteError> {
        match self {
            Self::Session {
                session,
                settings: None,
            } => write_packet(buf, &session.to_le_bytes()),
            Self::Session {
                session,
                settings: Some(settings),
            } => {
                let mut payload = [0; SETTINGS_PAYLOAD_SIZE];
                payload[..4].copy_from_slice(&session.to_le_bytes());
                payload[4..].copy_from_slice(&settings.to_le_bytes());
                write_packet(buf, &payload)
            }
            Self::Any(payload) => write_packet(buf, payload),
        }
    }
}

fn write_packet(buf: &mut [u8], payload: &[u8]) -> Result<usize, WriteError> {
    let hdr = Header::for_payload(PacketType::HEARTBEAT, payload.len())?;
    let total = Header::SIZE + payload.len();
    if buf.len() < total {
        return Err(WriteError::BufferTooSmall);
    }
    hdr.write((&mut buf[..Header::SIZE]).try_into().unwrap());
    buf[Header::SIZE..total].copy_from_slice(payload);
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Four bytes are a session alone, eight a session and its settings
    /// sequence, and any other length names neither.
    #[test]
    fn a_heartbeat_names_its_session_and_its_settings_sequence() {
        let read = |payload| {
            let beat = Heartbeat::parse(payload).unwrap();
            (beat.session().map(SessionId::value), beat.settings())
        };
        assert_eq!(read(&[1, 2, 3, 4]), (Some(0x0403_0201), None));
        assert_eq!(
            read(&[1, 2, 3, 4, 5, 6, 7, 8]),
            (Some(0x0403_0201), Some(0x0807_0605))
        );
        assert_eq!(read(&[1, 2, 3, 4, 5]), (None, None));
    }
}
