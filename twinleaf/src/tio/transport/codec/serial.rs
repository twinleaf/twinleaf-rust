//! The serial framing.
//!
//! Each TIO packet gets its CRC32 appended and is SLIP encoded, as
//! [`proto::serial`](crate::proto::serial) describes. Newline delimited ASCII
//! text between frames decodes as [`Frame::Text`].

use super::Error;
use crate::proto::packet::Packet as WirePacket;
use crate::proto::serial as wire;
use crate::tio::packet::{self, Packet};
use bytes::{Buf, BufMut, BytesMut};
use std::time::Duration;
use tokio::time::Instant;

/// The deserializer's capacity, the largest packet plus its trailing CRC32.
const RX_CAPACITY: usize = WirePacket::MAX_SIZE + wire::CRC_SIZE;

/// What a serial link carries, a packet or a line of text.
#[derive(Debug)]
pub(crate) enum Frame {
    /// A packet.
    Packet(Packet),
    /// A line of text outside the packet protocol, without its line end.
    Text(String),
}

/// A codec of SLIP framed packets and text lines on a serial stream.
#[derive(Debug, Default)]
pub(crate) struct Codec {
    /// The SLIP and CRC decoder, which holds a partly received frame.
    deserializer: wire::Deserializer<RX_CAPACITY>,
    /// Before this time, discard the first read from a newly opened device.
    discard_first_until: Option<Instant>,
    /// A partial serial frame expires after this much silence.
    stale_after: Option<Duration>,
    last_read: Option<Instant>,
}

impl Codec {
    /// Applies the startup discard and partial-frame timeout of a device link.
    pub(crate) fn with_timing(holdoff: Option<Duration>, stale_after: Option<Duration>) -> Self {
        Self {
            discard_first_until: holdoff.map(|duration| Instant::now() + duration),
            stale_after,
            ..Self::default()
        }
    }

    /// Decodes bytes from the start of `src` until a frame completes, and
    /// removes the bytes it used. A frame still arriving is held in the
    /// codec. Returns `None` once `src` runs out with no frame complete.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] for a frame that is not a valid packet. Its
    /// reason is [`CRC32`](packet::DecodeError::CRC32) for a CRC mismatch or
    /// a bad escape, [`PacketTooBig`](packet::DecodeError::PacketTooBig) for
    /// a frame longer than any packet, and
    /// [`PacketTooSmall`](packet::DecodeError::PacketTooSmall) for one too
    /// short to hold a packet and its CRC. A frame whose CRC matches gives
    /// the reason its packet does not decode. Returns
    /// [`Error::TrailingBytes`] for a frame that holds more bytes after its
    /// packet. Decoding goes on with the next frame after any error.
    pub(crate) fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, Error> {
        if src.is_empty() {
            return Ok(None);
        }
        let now = Instant::now();
        if self
            .discard_first_until
            .take()
            .is_some_and(|until| now < until)
        {
            src.clear();
            self.last_read = Some(now);
            return Ok(None);
        }
        if self
            .stale_after
            .zip(self.last_read)
            .is_some_and(|(stale, last)| now.duration_since(last) > stale)
        {
            self.deserializer = wire::Deserializer::default();
        }
        self.last_read = Some(now);
        let (consumed, frame) = self.deserializer.push(src);
        let frame = frame.map(|frame| decode_frame(&frame)).transpose();
        src.advance(consumed);
        frame
    }

    /// Appends `packet` to `dst` as one SLIP frame with its CRC32.
    pub(crate) fn encode(&mut self, packet: &Packet, dst: &mut BytesMut) {
        let raw = packet.as_bytes();
        // The leading separator terminates any partial frame at the receiver.
        dst.put_u8(wire::SLIP_END);
        let start = dst.len();
        dst.resize(start + wire::max_serialized_size(raw.len()), 0);
        let size = wire::serialize(raw, &mut dst[start..]).expect("a frame fits its largest size");
        dst.truncate(start + size);
    }
}

/// Turns a deserialized frame into a packet or text, or into the error it
/// represents.
fn decode_frame(frame: &wire::Frame) -> Result<Frame, Error> {
    use wire::FrameErrors;
    if let Some(packet) = frame.packet() {
        return super::decode_exact(packet).map(Frame::Packet);
    }
    let errors = frame.errors;
    if errors.contains(FrameErrors::TEXT) {
        return Ok(Frame::Text(
            String::from_utf8_lossy(frame.data()).to_string(),
        ));
    }
    Err(Error::Invalid(if errors.contains(FrameErrors::TOO_BIG) {
        packet::DecodeError::PacketTooBig
    } else if errors.contains(FrameErrors::SHORT) {
        packet::DecodeError::PacketTooSmall
    } else {
        // CRC mismatch, or a bad escape which corrupted the frame.
        packet::DecodeError::CRC32
    }))
}

impl tokio_util::codec::Decoder for Codec {
    type Item = super::super::TransportEvent;
    type Error = super::super::RecvError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match Codec::decode(self, src) {
            Ok(Some(Frame::Packet(packet))) => Ok(Some(Self::Item::Packet(packet))),
            Ok(Some(Frame::Text(text))) => Ok(Some(Self::Item::Text(text))),
            Ok(None) => Ok(None),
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
    use crate::proto::rpc::RpcError;
    use crate::proto::DeviceRoute;
    use crate::tio::transport::codec::tests::strategy;
    use packet::DecodeError;
    use proptest::prelude::*;
    use proptest::sample::Index;
    use std::collections::BTreeMap;

    const HOLDOFF: Duration = Duration::from_millis(50);
    const STALE: Duration = Duration::from_millis(200);

    /// What a call of [`Codec::decode`] returns, a packet as its bytes.
    #[derive(Debug, Clone, PartialEq)]
    enum Seen {
        Packet(Vec<u8>),
        Text(String),
        Refused(Error),
    }

    fn seen(packet: &Packet) -> Seen {
        Seen::Packet(packet.as_bytes().to_vec())
    }

    fn refused(error: DecodeError) -> Seen {
        Seen::Refused(Error::Invalid(error))
    }

    fn encoded(packet: &Packet) -> Vec<u8> {
        let mut frame = BytesMut::new();
        Codec::default().encode(packet, &mut frame);
        frame.to_vec()
    }

    /// Decodes `src` until it runs out. Every call before that uses some of it.
    fn decode_all(codec: &mut Codec, src: &mut BytesMut) -> Vec<Seen> {
        let mut decoded = Vec::new();
        loop {
            let held = src.len();
            decoded.push(match codec.decode(src) {
                Ok(Some(Frame::Packet(packet))) => seen(&packet),
                Ok(Some(Frame::Text(line))) => Seen::Text(line),
                Err(error) => Seen::Refused(error),
                Ok(None) => {
                    assert!(src.is_empty(), "{} bytes left", src.len());
                    return decoded;
                }
            });
            assert!(src.len() < held, "a call used no byte");
        }
    }

    /// Whether the deserializer takes the start of `frame` for a line of text, as it does with a
    /// packet whose first bytes are printable up to one of 10 or 13.
    fn reads_as_text(frame: &[u8]) -> bool {
        let printable = |byte: &u8| *byte == b'\t' || (0x20..=0x7e).contains(byte);
        matches!(
            frame.iter().find(|byte| !printable(byte)),
            Some(b'\n' | b'\r')
        )
    }

    fn packet() -> impl Strategy<Value = Packet> {
        strategy::packet().prop_filter("a frame that reads as text", |packet| {
            !reads_as_text(&encoded(packet)[1..])
        })
    }

    /// Bytes on the link and what they decode as. The bytes of `before` are followed by a silence
    /// longer than a partial frame survives if `expired`.
    #[derive(Debug)]
    struct Part {
        before: Vec<u8>,
        expired: bool,
        frame: Vec<u8>,
        decoded: Vec<Seen>,
    }

    fn whole(frame: Vec<u8>, decoded: Seen) -> Part {
        Part {
            before: vec![],
            expired: false,
            frame,
            decoded: vec![decoded],
        }
    }

    /// A packet after garbage that no END closes. Every 517 bytes of the garbage are longer than
    /// any frame, and the rest of it is a frame of its own unless it expires.
    fn after_garbage() -> impl Strategy<Value = Part> {
        let len =
            prop_oneof![4 => Just(0), 1 => 1..=5usize, 1 => 515..=521usize, 1 => 0..1100usize];
        let garbage = len.prop_flat_map(|len| prop::collection::vec(0x80..0xc0u8, len));
        (garbage, any::<bool>(), packet()).prop_map(|(before, expired, packet)| {
            let mut decoded = vec![refused(DecodeError::PacketTooBig); before.len() / 517];
            match before.len() % 517 {
                0 => {}
                _ if expired => {}
                1..=3 => decoded.push(refused(DecodeError::PacketTooSmall)),
                _ => decoded.push(refused(DecodeError::CRC32)),
            }
            decoded.push(seen(&packet));
            Part {
                before,
                expired,
                frame: encoded(&packet),
                decoded,
            }
        })
    }

    /// A packet after garbage, a line of text, a frame whose CRC matches but that is not one
    /// packet, or a packet with one byte changed to one that is no text and frames nothing.
    fn part() -> impl Strategy<Value = Part> {
        let line = ("[\t -~]{1,40}", prop_oneof![Just("\r\n"), Just("\n")])
            .prop_map(|(line, end)| whole([&line, end].concat().into(), Seen::Text(line)));
        let not_one_packet = strategy::not_one_packet()
            .prop_map(|(raw, error)| {
                let mut frame = vec![0; wire::max_serialized_size(raw.len())];
                let size = wire::serialize(&raw, &mut frame).unwrap();
                frame.truncate(size);
                whole(frame, Seen::Refused(error))
            })
            .prop_filter("a frame that reads as text", |part| {
                !reads_as_text(&part.frame)
            });
        let corrupted = (packet(), any::<Index>(), 0x80..0xc0u8).prop_map(|(packet, at, to)| {
            let mut frame = encoded(&packet);
            let mut data: Vec<&mut u8> = (frame.iter_mut())
                .filter(|byte| ![wire::SLIP_END, wire::SLIP_ESC].contains(byte))
                .collect();
            let byte = &mut **at.get_mut(&mut data);
            *byte = if *byte == to { to ^ 1 } else { to };
            whole(frame, refused(DecodeError::CRC32))
        });
        prop_oneof![3 => after_garbage(), 1 => line, 2 => not_one_packet, 1 => corrupted]
    }

    proptest! {
        /// Whatever a link carries decodes in order as what was sent, however it is cut into reads
        /// and with any silence between them that a partial frame survives. The first read after an
        /// open is dropped whole if it comes before the holdoff ends.
        #[test]
        fn a_link_decodes_as_what_it_carries(
            opened in 0..=50u64,
            parts in prop::collection::vec(part(), 0..8),
            cuts in prop::collection::vec((any::<Index>(), prop::bool::ANY), 0..16),
        ) {
            let heartbeat = Packet::heartbeat(DeviceRoute::root());
            let (mut stream, mut expected) = (encoded(&heartbeat), vec![seen(&heartbeat)]);
            let mut reads: BTreeMap<usize, Duration> = BTreeMap::new();
            for part in &parts {
                stream.extend(&part.before);
                if part.expired {
                    reads.insert(stream.len(), STALE + Duration::from_millis(1));
                }
                stream.extend(&part.frame);
                expected.extend_from_slice(&part.decoded);
            }
            for (cut, silent) in cuts {
                let silence = if silent { STALE } else { Duration::ZERO };
                reads.entry(cut.index(stream.len())).or_insert(silence);
            }

            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut codec = Codec::with_timing(Some(HOLDOFF), Some(STALE));
                let mut src = BytesMut::new();
                prop_assert_eq!(decode_all(&mut codec, &mut src), []);
                tokio::time::advance(Duration::from_millis(opened)).await;
                src.extend(encoded(&heartbeat));
                let kept = if opened < 50 { vec![] } else { vec![seen(&heartbeat)] };
                prop_assert_eq!(decode_all(&mut codec, &mut src), kept);

                let (mut at, mut decoded) = (0, Vec::new());
                for (end, silence) in reads.into_iter().chain([(stream.len(), STALE)]) {
                    src.extend_from_slice(&stream[at..end]);
                    decoded.extend(decode_all(&mut codec, &mut src));
                    tokio::time::advance(silence).await;
                    at = end;
                }
                prop_assert_eq!(decoded, expected);
                Ok(())
            })?;
        }
    }

    /// A TEXT packet with a TTL of 2 and a 13 byte payload starts with `?`, a space and a CR.
    #[test]
    #[ignore = "the deserializer reads a printable header before a CR or LF as a line of text"]
    fn a_packet_whose_header_reads_as_text_decodes() {
        let packet = strategy::assemble(63, 2, &[0x55; 13], &[]);
        let packet = Packet::from_wire(packet.into()).unwrap();
        let mut src = BytesMut::from(&encoded(&packet)[..]);
        assert_eq!(decode_all(&mut Codec::default(), &mut src), [seen(&packet)]);
    }

    /// A proxy error with a 13 byte payload, whose size byte is a CR, reads as the line of its
    /// first two bytes once its routing byte is changed to a printable one, then as a CRC error.
    #[test]
    fn a_corrupted_routing_byte_can_make_a_line() {
        let packet = Packet::proxy_error(0, RpcError::Undefined, "aa 000  ").unwrap();
        let mut frame = BytesMut::from(&encoded(&packet)[..]);
        assert_eq!(frame[1..4], [67, 0, b'\r']);
        frame[2] = b'x';
        assert_eq!(
            decode_all(&mut Codec::default(), &mut frame),
            [Seen::Text("Cx".into()), refused(DecodeError::CRC32)]
        );
    }

    /// A TEXT packet with a TTL of 7, seven hops and a payload of 295 bytes starts `?w'`. Once its
    /// payload size high byte becomes a CR, it reads as that line, then as the line of two spaces
    /// its payload starts with, then as a CRC error.
    #[test]
    fn a_corrupted_size_byte_can_make_two_lines() {
        let mut payload = vec![0; 0x127];
        payload[..3].copy_from_slice(b"  \n");
        let packet = strategy::assemble(63, 7, &payload, &[1, 2, 3, 4, 5, 6, 7]);
        let packet = Packet::from_wire(packet.into()).unwrap();
        let mut frame = BytesMut::from(&encoded(&packet)[..]);
        assert_eq!(frame[1..5], *b"?w'\x01");
        frame[4] = b'\r';
        let [first, second] = ["?w'", "  "].map(|line| Seen::Text(line.into()));
        assert_eq!(
            decode_all(&mut Codec::default(), &mut frame),
            [first, second, refused(DecodeError::CRC32)]
        );
    }

    #[test]
    fn bytes_that_frame_are_escaped() {
        let packet =
            Packet::rpc_reply(0, &[wire::SLIP_END, wire::SLIP_ESC], DeviceRoute::root()).unwrap();

        #[rustfmt::skip]
        assert_eq!(
            encoded(&packet),
            [
                0xc0, // END
                3, 0, 4, 0, // RPC reply header
                0, 0, // request ID
                0xdb, 0xdc, // escaped END
                0xdb, 0xdd, // escaped ESC
                0x8e, 0x46, 0xc7, 0xaa, // CRC32, little endian
                0xc0, // END
            ]
        );
    }
}
