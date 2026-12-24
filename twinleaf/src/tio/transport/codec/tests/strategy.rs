use crate::proto::packet::Packet as WirePacket;
use crate::proto::DeviceRoute;
use crate::tio::packet::{DecodeError, Packet};
use crate::tio::transport::codec::Error;
use proptest::prelude::*;
use proptest::sample::{select, Index};

/// The largest payload, 500 bytes.
const MAX: usize = WirePacket::MAX_PAYLOAD;

/// Bytes of any value, as many as `len` draws.
fn bytes(len: impl Strategy<Value = usize>) -> impl Strategy<Value = Vec<u8>> {
    len.prop_flat_map(|len| prop::collection::vec(any::<u8>(), len))
}

/// The wire bytes of a packet of type `ptype` that carries `payload`,
/// with `ttl` and the routing bytes `hops`. The header is the type, then
/// the TTL above the routing size, then the payload size, little endian.
pub(crate) fn assemble(ptype: u8, ttl: u8, payload: &[u8], hops: &[u8]) -> Vec<u8> {
    let size = u16::try_from(payload.len()).expect("a payload fits its size field");
    let mut raw = vec![ptype, (ttl << 4) | hops.len() as u8];
    raw.extend(size.to_le_bytes());
    raw.extend(payload);
    raw.extend(hops);
    raw
}

/// The packet the valid wire bytes `raw` hold.
pub(crate) fn wire(raw: Vec<u8>) -> Packet {
    Packet::from_wire(raw.into()).expect("a valid packet")
}

/// A type byte that starts a packet.
fn ptype() -> impl Strategy<Value = u8> {
    any::<u8>().prop_filter("a valid type", |t| !matches!(t, 0 | 9 | 10 | 13))
}

/// The bytes of a packet whose header decodes, with any TTL and any payload.
/// Half are of a type whose payload has a layout, which the payload may not
/// hold, metadata the most often of them. The route is most often of no hops or eight. A payload length is
/// often 0, 500, at most 8, or one whose low byte is a line end, which a
/// serial link reads in a header as text.
pub(crate) fn framed() -> impl Strategy<Value = Vec<u8>> {
    let with_layout = select(vec![1, 2, 3, 4, 5, 11, 11, 11, 12, 64, 66, 67, 129]);
    let payload = prop_oneof![
        Just(0),
        Just(MAX),
        select(vec![10, 13, 266, 269]),
        0..=8usize,
        0..=MAX,
    ];
    let max_hops = DeviceRoute::MAX_HOPS;
    let hops = prop_oneof![Just(0), Just(max_hops), 0..=max_hops];
    (
        prop_oneof![with_layout, ptype()],
        0..=15u8,
        bytes(payload),
        bytes(hops),
    )
        .prop_map(|(ptype, ttl, payload, hops)| assemble(ptype, ttl, &payload, &hops))
}

/// A packet of any kind a link carries, one [`framed`] draws whose payload
/// is valid.
pub(crate) fn packet() -> impl Strategy<Value = Packet> {
    framed().prop_filter_map("a valid payload", |raw| Packet::from_wire(raw.into()).ok())
}

/// A header that does not decode, of one to four bytes, and the error it
/// gives. A type byte of 0, 9, 10 or 13 fails alone, with any bytes after
/// it. A valid type fails with a routing size over 8 and a payload size of
/// at most 500, or a payload size over 500 and a routing size of at most 8.
pub(crate) fn invalid_header() -> impl Strategy<Value = (Vec<u8>, DecodeError)> {
    let sized = |hops: std::ops::RangeInclusive<u8>, size: BoxedStrategy<u16>, error| {
        (ptype(), 0..16u8, hops, size).prop_map(move |(ptype, ttl, hops, size)| {
            let [low, high] = size.to_le_bytes();
            (vec![ptype, (ttl << 4) | hops, low, high], error)
        })
    };
    let too_big = prop_oneof![Just(501), 501..=u16::MAX];
    prop_oneof![
        (select(vec![0, 9, 10, 13]), bytes(0..=3usize)).prop_map(|(ptype, rest)| {
            let header = [vec![ptype], rest].concat();
            (header, DecodeError::InvalidPacketType)
        }),
        sized(9..=15, (0..=500u16).boxed(), DecodeError::RoutingTooBig),
        sized(0..=8, too_big.boxed(), DecodeError::PayloadTooBig),
    ]
}

/// The bytes of a frame or a datagram that are not exactly one packet,
/// at most 512 of them, with the error they give and their class. They
/// are a packet with bytes after it, a packet cut short anywhere from
/// empty to one byte less, a header that does not decode, or a packet
/// whose payload is not valid for its type.
pub(crate) fn not_one_packet() -> impl Strategy<Value = (Vec<u8>, Error, &'static str)> {
    let packet = || packet().prop_map(|packet| packet.as_bytes().to_vec());
    prop_oneof![
        (packet(), bytes(1..=WirePacket::MAX_SIZE)).prop_filter_map(
            "room after the packet",
            |(packet, more)| {
                let room = WirePacket::MAX_SIZE - packet.len();
                let bytes = [&packet, &more[..more.len().min(room)]].concat();
                (room > 0).then_some((bytes, Error::TrailingBytes, "bytes after the packet"))
            }
        ),
        (packet(), prop::option::of(any::<Index>())).prop_map(|(mut packet, cut)| {
            packet.truncate(cut.map_or(0, |cut| cut.index(packet.len())));
            let error = Error::Invalid(DecodeError::PacketTooSmall);
            (packet, error, "cut short")
        }),
        invalid_header().prop_map(|(bytes, error)| (
            bytes,
            Error::Invalid(error),
            "invalid header"
        )),
        framed().prop_filter_map("an invalid payload", |raw| {
            let error = Packet::from_wire(raw.clone().into()).err()?;
            Some((raw, Error::Invalid(error), "invalid payload"))
        }),
    ]
}

/// `wire` cut at each of `cuts`, in order, as the reads that deliver it.
pub(crate) fn pieces<'a>(wire: &'a [u8], cuts: &[Index]) -> Vec<&'a [u8]> {
    let mut at: Vec<usize> = cuts.iter().map(|cut| cut.index(wire.len() + 1)).collect();
    at.sort_unstable();
    let ends = at.iter().copied().chain([wire.len()]);
    let starts = [0].into_iter().chain(at.iter().copied());
    starts
        .zip(ends)
        .map(|(start, end)| &wire[start..end])
        .collect()
}
