//! The TCP framing.
//!
//! TIO packets go on the stream unchanged, back to back. The decoder splits
//! the stream into packets by the size each header gives.

use super::Error;
use crate::proto::packet::Header;
use crate::tio::packet::{self, Packet};
use bytes::{Buf, BytesMut};

/// A codec of packets back to back on a byte stream.
#[derive(Debug, Default)]
pub(crate) struct Codec {
    /// Set once the stream holds bytes no header explains.
    lost_framing: Option<packet::DecodeError>,
}

impl Codec {
    /// Decodes the packet at the start of `src` and removes its bytes.
    /// Returns `None` while `src` holds less than a whole packet.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] for a packet whose header decodes but
    /// whose body does not, and removes that packet. Returns
    /// [`Error::LostFraming`] for a header that does not decode, and leaves
    /// `src` as it is. Every later call returns the same terminal error.
    pub(crate) fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Packet>, Error> {
        if let Some(error) = self.lost_framing {
            return Err(Error::LostFraming(error));
        }
        match Packet::from_slice_prefix(src) {
            Ok((packet, size)) => {
                src.advance(size);
                Ok(Some(packet))
            }
            Err(packet::DecodeError::NeedMore) => Ok(None),
            Err(error) => {
                // A header that parses says where its packet ends, so only that
                // packet is skipped. One that does not leaves no boundary to
                // find, so decoding stops once this error is reported.
                match Header::parse_prefix(src) {
                    Ok(header) => {
                        src.advance(header.packet_len());
                        Err(Error::Invalid(error))
                    }
                    Err(_) => {
                        self.lost_framing = Some(error);
                        Err(Error::LostFraming(error))
                    }
                }
            }
        }
    }

    /// Appends the wire bytes of `packet` to `dst`.
    pub(crate) fn encode(&mut self, packet: &Packet, dst: &mut BytesMut) {
        dst.extend_from_slice(packet.as_bytes());
    }
}

impl tokio_util::codec::Decoder for Codec {
    type Item = super::super::TransportEvent;
    type Error = super::super::RecvError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match Codec::decode(self, src) {
            Ok(packet) => Ok(packet.map(Self::Item::Packet)),
            Err(error) => super::rejected_frame(error).map(Some),
        }
    }
}

impl tokio_util::codec::Encoder<Packet> for Codec {
    type Error = super::super::RecvError;

    fn encode(&mut self, packet: Packet, dst: &mut BytesMut) -> Result<(), Self::Error> {
        Codec::encode(self, &packet, dst);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tio::transport::codec::tests::strategy;
    use packet::DecodeError;
    use proptest::prelude::*;
    use proptest::sample::Index;

    /// What the wire format says the start of `stream` decodes as, a packet as its bytes, and how
    /// many bytes that uses.
    fn head(stream: &[u8]) -> (Result<Option<Vec<u8>>, Error>, usize) {
        let error = match *stream {
            [0 | 9 | 10 | 13, ..] => DecodeError::InvalidPacketType,
            [_, routing, _, _, ..] if routing & 0x0f > 8 => DecodeError::RoutingTooBig,
            [_, routing, low, high, ..] => match u16::from_le_bytes([low, high]) {
                payload @ 0..=500 => {
                    let size = 4 + usize::from(payload) + usize::from(routing & 0x0f);
                    let Some(packet) = stream.get(..size) else {
                        return (Ok(None), 0);
                    };
                    let checked = Packet::from_wire(packet.to_vec().into());
                    return (
                        checked
                            .map(|_| Some(packet.to_vec()))
                            .map_err(Error::Invalid),
                        size,
                    );
                }
                _ => DecodeError::PayloadTooBig,
            },
            _ => return (Ok(None), 0),
        };
        (Err(Error::LostFraming(error)), 0)
    }

    proptest! {
        /// A stream decodes as its headers say, however it is cut into reads, and each call removes
        /// the packet it returns or refuses and nothing else. A header that does not decode ends
        /// the decoding there, whatever arrives after it.
        #[test]
        fn a_stream_decodes_as_its_headers_say(
            parts in prop::collection::vec(prop_oneof![
                7 => strategy::framed(),
                1 => strategy::invalid_header().prop_map(|(header, _)| header),
                1 => prop::collection::vec(any::<u8>(), 1..8),
            ], 0..6),
            last in strategy::packet(),
            cuts in prop::collection::vec(any::<Index>(), 0..16),
        ) {
            let mut codec = Codec::default();
            let mut stream = BytesMut::from(&parts.concat()[..]);
            codec.encode(&last, &mut stream);
            prop_assert_eq!(&stream[..], [&parts.concat()[..], last.as_bytes()].concat());

            let mut src = BytesMut::new();
            for read in strategy::pieces(&stream, &cuts) {
                src.extend_from_slice(read);
                loop {
                    let (expected, used) = head(&src);
                    let left = src[used..].to_vec();
                    let decoded = codec.decode(&mut src);
                    let decoded = decoded.map(|packet| packet.map(|p| p.as_bytes().to_vec()));
                    prop_assert_eq!(&decoded, &expected);
                    prop_assert_eq!(&src[..], &left[..]);
                    if used == 0 {
                        break;
                    }
                }
            }
        }
    }
}
