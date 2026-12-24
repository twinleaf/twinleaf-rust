//! The UDP framing.
//!
//! Each TIO packet travels unchanged in a datagram of its own.

use super::{rejected_frame, Error, ReceiveResult};
use crate::tio::packet::Packet;
use crate::tio::transport::TransportEvent;

/// Decodes `datagram` as the one packet it holds.
///
/// # Errors
///
/// Returns [`Error::TrailingBytes`] if bytes follow the packet, and
/// [`Error::Invalid`] if `datagram` does not start with a valid packet.
pub(crate) fn decode(datagram: &[u8]) -> Result<Packet, Error> {
    super::decode_exact(datagram)
}

/// Returns the datagram that carries `packet`.
pub(crate) fn encode(packet: &Packet) -> &[u8] {
    packet.as_bytes()
}

/// Returns what `datagram` is to a port, its packet or a rejected frame.
pub(crate) fn event(datagram: &[u8]) -> ReceiveResult {
    decode(datagram).map_or_else(rejected_frame, |packet| Ok(TransportEvent::Packet(packet)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tio::transport::codec::tests::strategy;
    use proptest::prelude::*;

    proptest! {
        /// The datagram of any packet decodes as that packet. One that is not
        /// exactly one packet gives one error. Bytes after the packet give
        /// `TrailingBytes`, a datagram that ends before its packet does, the
        /// empty one too, gives `PacketTooSmall`, and an invalid header or
        /// payload gives the error the packet gives.
        #[test]
        fn a_datagram_decodes_as_its_one_packet_or_its_error(
            packet in strategy::packet(),
            (datagram, error, _) in strategy::not_one_packet(),
        ) {
            let decoded = decode(encode(&packet)).unwrap();
            prop_assert_eq!(decoded.as_bytes(), packet.as_bytes());
            prop_assert_eq!(decode(&datagram).err(), Some(error));
        }
    }
}
