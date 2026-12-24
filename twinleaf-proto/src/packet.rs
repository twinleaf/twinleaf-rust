//! The packet header and whole-packet buffers.
//!
//! A packet is the header `[type u8][routing_size_and_ttl u8][payload_size u16le]`,
//! then the payload, then up to 8 routing bytes.
//!
//! [`Header`] parses and writes the header. [`PacketView`] borrows a framed
//! packet and [`Packet`] owns one. [`Checked`] borrows a packet whose route
//! and payload have been read, and is the one check that bytes are a whole
//! valid packet. [`Payload`] is a payload read as the type its header names.

use core::ops::Range;

use crate::data::{self, split_metadata, MetadataType};
use crate::heartbeat::Heartbeat;
use crate::log::LogMessage;
use crate::proxy::{LinkStatus, ProxyRx};
use crate::route::{DeviceRoute, ForwardError};
use crate::rpc;
use crate::settings::Setting;
use crate::StreamId;

/// Valid packet type, including unknown extension values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PacketType(u8);

impl PacketType {
    /// Log message.
    pub const LOG: Self = Self(1);
    /// RPC request.
    pub const RPC_REQ: Self = Self(2);
    /// RPC reply.
    pub const RPC_REP: Self = Self(3);
    /// RPC error.
    pub const RPC_ERROR: Self = Self(4);
    /// Heartbeat.
    pub const HEARTBEAT: Self = Self(5);
    /// Legacy timebase descriptor, unsupported.
    pub const LEGACY_TIMEBASE: Self = Self(6);
    /// Legacy source descriptor, unsupported.
    pub const LEGACY_SOURCE: Self = Self(7);
    /// Legacy stream descriptor, unsupported.
    pub const LEGACY_STREAM: Self = Self(8);
    /// Stream metadata record.
    pub const METADATA: Self = Self(11);
    /// Setting change broadcast.
    pub const SETTING: Self = Self(12);
    /// Time reference, hub to children.
    pub const SYNC: Self = Self(62);
    /// Console text.
    pub const TEXT: Self = Self(63);
    /// First application defined type. It is the same byte as
    /// [`PROXY_STATUS`](Self::PROXY_STATUS). Nothing sends an application
    /// packet of this type, and a host reads every packet of this type as a
    /// legacy link status.
    pub const USER: Self = Self(64);
    /// Legacy proxy link status. It is the same byte as [`USER`](Self::USER).
    /// Nothing sends an application packet of this type, and a host reads
    /// every packet of this type as a legacy link status. Proxies send it
    /// only to clients that predate `PROXY_RX`.
    pub const PROXY_STATUS: Self = Self(64);
    /// Proxy control request, from a client to its proxy. Host only, and not
    /// routed to devices.
    pub const PROXY_TX: Self = Self(66);
    /// Proxy control reply or link status, from a proxy to its client. Host
    /// only, and not routed to devices.
    pub const PROXY_RX: Self = Self(67);
    /// The names a device gives some of its stream columns in one session, as
    /// a recording keeps them in a [`names`](crate::names) record. Host only,
    /// and found only in recordings.
    pub const NAMES: Self = Self(68);
    /// The type byte that stream numbers count from. Stream n from 1 to 127
    /// is `STREAM0 + n`. By itself it is legacy stream data, which this
    /// protocol does not read. It travels the data lane.
    pub const STREAM0: Self = Self(128);

    /// Creates a packet type from its byte. Returns `None` for 0, 9, 10, and 13.
    pub const fn try_new(value: u8) -> Option<Self> {
        if matches!(value, 0 | 9 | 10 | 13) {
            None
        } else {
            Some(Self(value))
        }
    }

    /// Creates a packet type from its byte.
    ///
    /// # Panics
    ///
    /// Panics if `value` is 0, 9, 10, or 13. In a `const` context this is a
    /// compile error.
    pub const fn new(value: u8) -> Self {
        assert!(
            !matches!(value, 0 | 9 | 10 | 13),
            "invalid or reserved packet type"
        );
        Self(value)
    }

    /// Returns the type byte.
    pub const fn value(self) -> u8 {
        self.0
    }

    /// Returns the sample packet type of stream `stream_id`, or `None` above 127.
    pub const fn stream(stream_id: u8) -> Option<Self> {
        match 128u8.checked_add(stream_id) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Returns the stream id of a sample packet type, or `None` for any other
    /// type.
    pub const fn stream_id(self) -> Option<u8> {
        if self.0 >= Self::STREAM0.0 {
            Some(self.0 - Self::STREAM0.0)
        } else {
            None
        }
    }

    /// Returns the stream of a sample packet type, for streams 1 to 127. Returns
    /// `None` for stream 0 and for any type that carries no samples.
    pub const fn sample_stream(self) -> Option<StreamId> {
        match self.stream_id() {
            Some(stream_id) => StreamId::try_new(stream_id),
            None => None,
        }
    }
}

/// The lane a device's packet travels, control for its state and data for its time series. Each
/// lane keeps its write order, and lanes keep none between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Lane {
    /// Heartbeats, announcements and the device, stream and column records to every port, replies
    /// to the port that asked.
    Control,
    /// Each stream's rows and segment records.
    Data,
    /// Logs.
    Event,
}

/// The lane `packet` travels from a device or a hub, the same at every hop, or `None` for a
/// request, a time reference, console text, a legacy descriptor or an application packet. The
/// legacy stream types travel the data lane and are not read as samples.
pub fn lane_of(packet: PacketView<'_>) -> Option<Lane> {
    match packet.header.ptype {
        PacketType::SETTING
        | PacketType::RPC_REP
        | PacketType::RPC_ERROR
        | PacketType::HEARTBEAT => Some(Lane::Control),
        PacketType::METADATA => {
            match split_metadata(packet.payload).map(|(kind, ..)| kind.into()) {
                Some(MetadataType::Device | MetadataType::Stream | MetadataType::Column) => {
                    Some(Lane::Control)
                }
                Some(MetadataType::Segment | MetadataType::Unknown(_)) | None => Some(Lane::Data),
            }
        }
        PacketType::LEGACY_STREAM | PacketType::STREAM0 => Some(Lane::Data),
        PacketType::LOG => Some(Lane::Event),
        ptype if ptype.sample_stream().is_some() => Some(Lane::Data),
        _ => None,
    }
}

/// Why bytes do not parse as a packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum PacketError {
    /// Not enough bytes yet.
    #[error("more data needed")]
    NeedMore,
    /// Type byte 0, 9, 10, or 13.
    #[error("invalid packet type")]
    InvalidPacketType,
    /// Payload above 500 bytes, or packet above 512.
    #[error("payload too big")]
    PayloadTooBig,
    /// Routing above 8 bytes.
    #[error("routing too big")]
    RoutingTooBig,
    /// The payload is shorter than its type requires.
    #[error("payload too short")]
    PayloadTooShort,
    /// The payload does not parse as its type.
    #[error("invalid payload")]
    InvalidPayload,
    /// Bytes follow the packet where exactly one packet was expected.
    #[error("bytes after the packet")]
    TrailingBytes,
}

/// Why a writer refuses to write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum WriteError {
    /// The output buffer cannot hold what is written.
    #[error("buffer too small")]
    BufferTooSmall,
    /// The payload is over [`Packet::MAX_PAYLOAD`] bytes.
    #[error("payload too large")]
    PayloadTooLarge,
    /// A sample packet with no sample bytes.
    #[error("no samples")]
    NoSamples,
    /// The first sample number does not fit its 24 bit field.
    #[error("sample number too large")]
    SampleNumberTooLarge,
    /// A name is longer than its length field holds.
    #[error("name too long")]
    NameTooLong,
    /// A time reference serial is over its limit.
    #[error("serial too long")]
    SerialTooLong,
    /// A log message is over its limit.
    #[error("message too long")]
    MessageTooLong,
    /// A metadata record is too long for its one byte length.
    #[error("record too long")]
    RecordTooLong,
    /// The buffer does not start with a packet header, or the header would
    /// name no packet type.
    #[error("not a packet")]
    NotAPacket,
}

/// The four byte packet header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct Header {
    /// Packet type.
    pub ptype: PacketType,
    /// Number of routing bytes, 0 to 8.
    pub routing_size: u8,
    /// Reserved, 0 to 15. A sender writes 0, and forwarding passes the field
    /// through unchanged. Nothing reads it.
    pub ttl: u8,
    /// Payload length, 0 to 500.
    pub payload_size: u16,
}

impl Header {
    /// Header length, 4 bytes.
    pub const SIZE: usize = 4;
    /// Largest value the TTL field holds, 15.
    pub const MAX_TTL: u8 = 15;

    /// Creates a header with no routing and a TTL of 0.
    pub fn new(ptype: PacketType, payload_size: u16) -> Self {
        Self {
            ptype,
            routing_size: 0,
            ttl: 0,
            payload_size,
        }
    }

    /// Creates a header as [`Header::new`] does for a payload of `len` bytes.
    /// Returns [`WriteError::PayloadTooLarge`] if a packet cannot carry them.
    #[inline]
    pub(crate) fn for_payload(ptype: PacketType, len: usize) -> Result<Self, WriteError> {
        if len > Packet::MAX_PAYLOAD {
            return Err(WriteError::PayloadTooLarge);
        }
        Ok(Self::new(ptype, len as u16))
    }

    /// Parses a 4-byte header. Returns `None` if the header is malformed.
    pub fn parse(buf: &[u8; Header::SIZE]) -> Option<Self> {
        Self::parse_prefix(buf).ok()
    }

    /// Parses the header at the start of a possibly incomplete packet.
    ///
    /// # Errors
    ///
    /// Returns [`PacketError::NeedMore`] if the header is incomplete. Returns
    /// another [`PacketError`] if the type, the routing length, or the payload
    /// length is invalid.
    pub fn parse_prefix(buf: &[u8]) -> Result<Self, PacketError> {
        let Some(&raw_ptype) = buf.first() else {
            return Err(PacketError::NeedMore);
        };
        let ptype = PacketType::try_new(raw_ptype).ok_or(PacketError::InvalidPacketType)?;
        if buf.len() < Header::SIZE {
            return Err(PacketError::NeedMore);
        }
        let routing_size = buf[1] & 0x0F;
        let payload_size = u16::from_le_bytes([buf[2], buf[3]]);
        if routing_size as usize > DeviceRoute::MAX_HOPS {
            return Err(PacketError::RoutingTooBig);
        }
        if payload_size as usize > Packet::MAX_PAYLOAD {
            return Err(PacketError::PayloadTooBig);
        }
        let total = Header::SIZE + payload_size as usize + routing_size as usize;
        if total > Packet::MAX_SIZE {
            return Err(PacketError::PayloadTooBig);
        }
        Ok(Self {
            ptype,
            routing_size,
            ttl: buf[1] >> 4,
            payload_size,
        })
    }

    /// Writes the four header bytes into `buf`.
    pub fn write(&self, buf: &mut [u8; Header::SIZE]) {
        buf[0] = self.ptype.value();
        buf[1] = (self.ttl << 4) | (self.routing_size & 0x0F);
        buf[2..4].copy_from_slice(&self.payload_size.to_le_bytes());
    }

    /// Returns the length of the payload and routing that follow the header.
    pub fn body_len(&self) -> usize {
        self.payload_size as usize + self.routing_size as usize
    }

    /// Returns the total packet length.
    pub fn packet_len(&self) -> usize {
        Header::SIZE + self.body_len()
    }

    /// Returns the byte range of the payload within the packet.
    pub fn payload_range(&self) -> Range<usize> {
        Header::SIZE..Header::SIZE + self.payload_size as usize
    }
}

/// Borrowed packet payload and routing bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketView<'a> {
    /// The parsed header.
    pub header: Header,
    /// The payload bytes.
    pub payload: &'a [u8],
    /// The routing bytes, next hop last.
    pub routing: &'a [u8],
}

impl<'a> PacketView<'a> {
    /// Parses one packet from the start of `raw`. Returns the packet and the
    /// number of bytes it took. Any bytes after it belong to the next packet.
    ///
    /// # Errors
    ///
    /// Returns [`PacketError::NeedMore`] if `raw` holds less than a whole
    /// packet. Returns another [`PacketError`] if the header is invalid.
    pub fn parse_prefix(raw: &'a [u8]) -> Result<(Self, usize), PacketError> {
        let header = Header::parse_prefix(raw)?;
        let packet_len = header.packet_len();
        if raw.len() < packet_len {
            return Err(PacketError::NeedMore);
        }
        let payload_range = header.payload_range();
        let routing_start = payload_range.end;
        Ok((
            Self {
                header,
                payload: &raw[payload_range],
                routing: &raw[routing_start..packet_len],
            },
            packet_len,
        ))
    }

    /// Parses `raw` as exactly one packet, its header and length alone. The
    /// payload is not read, for an endpoint that forwards or dispatches
    /// packets without reading every payload.
    ///
    /// # Errors
    ///
    /// Returns [`PacketError::NeedMore`] if `raw` holds less than a whole
    /// packet, [`PacketError::TrailingBytes`] if bytes follow it, and another
    /// [`PacketError`] if the header is invalid.
    pub fn parse_exact(raw: &'a [u8]) -> Result<Self, PacketError> {
        let (view, len) = Self::parse_prefix(raw)?;
        if len != raw.len() {
            return Err(PacketError::TrailingBytes);
        }
        Ok(view)
    }

    /// Returns the payload, read as the type its header names.
    ///
    /// # Errors
    ///
    /// Returns [`PacketError::PayloadTooShort`] if the payload is shorter
    /// than its type requires, and [`PacketError::InvalidPayload`] if it does
    /// not parse as its type.
    pub fn payload(&self) -> Result<Payload<'a>, PacketError> {
        parse_payload(self.header, self.payload)
    }

    /// Returns the route the packet is addressed to or came from.
    ///
    /// # Errors
    ///
    /// Returns [`PacketError::RoutingTooBig`] if the routing bytes hold more
    /// than eight hops.
    pub fn route(&self) -> Result<DeviceRoute, PacketError> {
        DeviceRoute::from_wire(self.routing).map_err(|_| PacketError::RoutingTooBig)
    }
}

/// One whole packet whose route and payload have been read.
///
/// [`exact`](Self::exact) and [`prefix`](Self::prefix) are its only
/// constructors, so a `Checked` always holds the bytes of one valid packet.
#[derive(Debug, Clone, Copy)]
pub struct Checked<'a> {
    bytes: &'a [u8],
    view: PacketView<'a>,
    payload: Payload<'a>,
    route: DeviceRoute,
}

impl<'a> Checked<'a> {
    /// Checks that `raw` is exactly one packet. The header parses, the bytes
    /// hold the whole packet and nothing after it, the route reads, and the
    /// payload reads as its type. A metadata record's text is not read.
    ///
    /// # Errors
    ///
    /// Returns [`PacketError::NeedMore`] if `raw` holds less than a whole
    /// packet, [`PacketError::TrailingBytes`] if bytes follow it, and another
    /// [`PacketError`] if the header, the route or the payload is invalid.
    pub fn exact(raw: &'a [u8]) -> Result<Self, PacketError> {
        Self::read(raw, PacketView::parse_exact(raw)?)
    }

    /// Checks the packet at the start of `raw` as [`exact`](Self::exact)
    /// does. Returns it and the number of bytes it took. Any bytes after it
    /// belong to the next packet.
    ///
    /// # Errors
    ///
    /// Returns [`PacketError::NeedMore`] if `raw` holds less than a whole
    /// packet, and another [`PacketError`] if the header, the route or the
    /// payload is invalid.
    pub fn prefix(raw: &'a [u8]) -> Result<(Self, usize), PacketError> {
        let (view, len) = PacketView::parse_prefix(raw)?;
        Ok((Self::read(&raw[..len], view)?, len))
    }

    /// Reads the route and the payload of `view`, the framing of `bytes`.
    fn read(bytes: &'a [u8], view: PacketView<'a>) -> Result<Self, PacketError> {
        let route = view.route()?;
        let payload = view.payload()?;
        Ok(Self {
            bytes,
            view,
            payload,
            route,
        })
    }

    /// Returns the whole packet as it travels the wire.
    pub fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Returns the header.
    pub fn header(&self) -> Header {
        self.view.header
    }

    /// Returns the payload, read as the type its header names.
    pub fn payload(&self) -> Payload<'a> {
        self.payload
    }

    /// Returns the payload's bytes.
    pub fn payload_bytes(&self) -> &'a [u8] {
        self.view.payload
    }

    /// Returns the route the packet is addressed to or came from.
    pub fn route(&self) -> DeviceRoute {
        self.route
    }
}

/// Addresses the packet at the start of `buf` to `routing`. The packet's
/// header and payload are its first `len` bytes. Writes the route after them
/// and its length into the header, and returns the packet's new length.
///
/// # Errors
///
/// Returns [`WriteError::NotAPacket`] if `buf` does not start with a header,
/// and [`WriteError::BufferTooSmall`] if it has no room for the route.
pub fn write_routing(
    buf: &mut [u8],
    len: usize,
    routing: DeviceRoute,
) -> Result<usize, WriteError> {
    let total = len
        .checked_add(routing.len())
        .ok_or(WriteError::BufferTooSmall)?;
    let head = buf.get(..Header::SIZE).ok_or(WriteError::NotAPacket)?;
    let head = head.try_into().map_err(|_| WriteError::NotAPacket)?;
    let mut header = Header::parse(head).ok_or(WriteError::NotAPacket)?;
    header.routing_size = routing.len() as u8;
    let route = buf.get_mut(len..total).ok_or(WriteError::BufferTooSmall)?;
    routing
        .write_wire(route)
        .map_err(|_| WriteError::BufferTooSmall)?;
    let head = (&mut buf[..Header::SIZE])
        .try_into()
        .map_err(|_| WriteError::NotAPacket)?;
    header.write(head);
    Ok(total)
}

/// Borrowed view of a packet's payload, read as the type its header names.
///
/// Text fields are `&str` only where the payload codec validated them as
/// UTF-8. Everything else stays bytes, and callers convert at the point of
/// use.
#[derive(Debug, Clone, Copy)]
pub enum Payload<'a> {
    /// A device log line.
    Log(LogMessage<'a>),
    /// An RPC request, from a host or a hub.
    RpcRequest(rpc::Request<'a>),
    /// A successful RPC reply.
    RpcReply(rpc::Reply<'a>),
    /// An RPC refused with an error code.
    RpcError(rpc::ErrorReply<'a>),
    /// A keepalive, with the device's session id when it carries one.
    Heartbeat(Heartbeat<'a>),
    /// One metadata record, framed with its text not read, and the flags
    /// describing it.
    Metadata(data::MetadataRecord<'a>, data::MetadataFlags),
    /// A run of samples from one stream.
    Samples(data::Samples<'a>),
    /// A device announcing that one of its settings changed.
    Setting(Setting<'a>),
    /// A proxy's link status in the legacy form, type 64, which old proxies
    /// and old recordings still carry.
    LegacyStatus(LinkStatus),
    /// A control request from a client to its proxy, an RPC request naming its
    /// method.
    ProxyTx(rpc::Request<'a>),
    /// A control reply or a link status from a proxy to its client.
    ProxyRx(ProxyRx<'a>),
    /// A packet type this build does not interpret, kept whole for forwarding
    /// and logging.
    Unknown(PacketType, &'a [u8]),
}

impl Payload<'_> {
    /// Returns the link status a payload announces in either form, the legacy
    /// `PROXY_STATUS` or a `PROXY_RX` link. Returns `None` for any other
    /// payload.
    pub fn link_status(&self) -> Option<LinkStatus> {
        match *self {
            Self::LegacyStatus(status) | Self::ProxyRx(ProxyRx::Link(status)) => Some(status),
            _ => None,
        }
    }
}

/// Reads `payload` as the type `header` names.
fn parse_payload(header: Header, payload: &[u8]) -> Result<Payload<'_>, PacketError> {
    let ptype = header.ptype;
    let too_short = PacketError::PayloadTooShort;
    Ok(match ptype {
        PacketType::LOG => Payload::Log(LogMessage::parse(payload).ok_or(too_short)?),
        PacketType::RPC_REQ => Payload::RpcRequest(rpc::Request::parse(payload).ok_or(too_short)?),
        PacketType::RPC_REP => Payload::RpcReply(rpc::Reply::parse(payload).ok_or(too_short)?),
        PacketType::RPC_ERROR => {
            Payload::RpcError(rpc::ErrorReply::parse(payload).ok_or(too_short)?)
        }
        PacketType::HEARTBEAT => {
            Payload::Heartbeat(Heartbeat::parse(payload).ok_or(PacketError::InvalidPayload)?)
        }
        PacketType::METADATA => parse_metadata(ptype, payload)?,
        PacketType::SETTING => Payload::Setting(Setting::parse(payload).ok_or(too_short)?),
        PacketType::PROXY_STATUS => {
            Payload::LegacyStatus(LinkStatus::parse_status(payload).ok_or(too_short)?)
        }
        PacketType::PROXY_TX => Payload::ProxyTx(rpc::Request::parse(payload).ok_or(too_short)?),
        PacketType::PROXY_RX => Payload::ProxyRx(ProxyRx::parse(payload).ok_or(too_short)?),
        _ => match ptype.sample_stream() {
            Some(_) => {
                if payload.len() < data::MIN_SAMPLE_PAYLOAD {
                    return Err(too_short);
                }
                Payload::Samples(
                    data::Samples::parse(header, payload).ok_or(PacketError::InvalidPayload)?,
                )
            }
            // Legacy metadata and stream types, and anything this build
            // predates, ride along whole so a proxy can forward them.
            _ => Payload::Unknown(ptype, payload),
        },
    })
}

/// Reads a metadata payload. A record of a defined type has its framing
/// checked and its text is not read. A record kind this build does not know
/// has its framing checked and is kept whole as [`Payload::Unknown`].
fn parse_metadata(ptype: PacketType, payload: &[u8]) -> Result<Payload<'_>, PacketError> {
    let (kind, flags, record) = split_metadata(payload).ok_or(PacketError::PayloadTooShort)?;
    match data::MetadataRecord::new(kind, record) {
        Some(record) => Ok(Payload::Metadata(record, flags)),
        None if data::Metadata::defines(kind) => Err(PacketError::InvalidPayload),
        None => {
            data::split_record(record).ok_or(PacketError::InvalidPayload)?;
            Ok(Payload::Unknown(ptype, payload))
        }
    }
}

/// Complete wire packet with space for route tagging.
#[derive(Clone)]
pub struct Packet {
    len: u16,
    buf: [u8; Packet::MAX_SIZE],
}

impl core::fmt::Debug for Packet {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Packet")
            .field("bytes", &self.as_slice())
            .finish_non_exhaustive()
    }
}

impl Packet {
    /// Largest packet, 512 bytes.
    pub const MAX_SIZE: usize = 512;
    /// Largest payload, 500 bytes.
    pub const MAX_PAYLOAD: usize = Self::MAX_SIZE - Header::SIZE - DeviceRoute::MAX_HOPS;

    /// Copies a packet from `data`. Returns `None` unless `data` is exactly one
    /// complete, valid packet.
    pub fn from_slice(data: &[u8]) -> Option<Self> {
        PacketView::parse_exact(data).ok()?;
        let mut packet = Self {
            len: data.len() as u16,
            buf: [0; Packet::MAX_SIZE],
        };
        packet.buf[..data.len()].copy_from_slice(data);
        Some(packet)
    }

    /// Returns the packet bytes.
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len as usize]
    }

    /// Returns the payload bytes for writing, without the header or routing.
    pub fn payload_mut(&mut self) -> &mut [u8] {
        // Every constructor parses, and pop/push_hop only edit routing, so a
        // `Packet` always has a readable header.
        let range = match Header::parse_prefix(self.as_slice()) {
            Ok(header) => header.payload_range(),
            Err(_) => 0..0,
        };
        &mut self.buf[range]
    }

    /// Removes and returns the next hop, the port a router sends the packet to.
    ///
    /// # Errors
    ///
    /// Returns [`ForwardError::NotRouted`] if the packet is addressed to this
    /// device.
    pub fn pop_hop(&mut self) -> Result<u8, ForwardError> {
        let (hop, len) = crate::route::pop_hop(&mut self.buf[..self.len as usize])?;
        self.len = len as u16;
        Ok(hop)
    }

    /// Appends `hop`, the port the packet arrived on, to its routing.
    ///
    /// # Errors
    ///
    /// Returns [`ForwardError::RoutingFull`] if the packet already has eight
    /// hops.
    pub fn push_hop(&mut self, hop: u8) -> Result<(), ForwardError> {
        let len = crate::route::push_hop(&mut self.buf, hop)?;
        self.len = len as u16;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::LogLevel;
    use crate::names;
    use crate::payload::strategy::{bytes, slack, write_over_any};
    use crate::sync::{Epoch, Timeref, MAX_SERIAL_SIZE};
    use crate::{RpcMethodId, RpcRequestId, SampleNumber, SegmentId, SessionId};
    use proptest::prelude::*;

    #[test]
    fn header_roundtrip() {
        let h = Header {
            ptype: PacketType::RPC_REQ,
            routing_size: 2,
            ttl: 3,
            payload_size: 500,
        };
        let mut buf = [0u8; 4];
        h.write(&mut buf);
        assert_eq!(buf, [2, 0x32, 0xF4, 0x01]);
        assert_eq!(Header::parse(&buf), Some(h));
    }

    #[test]
    fn header_rejects_oversize() {
        // Payload has a fixed 500-byte ceiling even when routing is empty.
        assert!(Header::parse(&[8, 0, 0xFD, 0x01]).is_none());
        // routing nibble 9 > max 8
        assert!(Header::parse(&[8, 0x09, 0, 0]).is_none());
    }

    /// A router edits the payload and nothing else. The header and the hops
    /// tagged after it stay where they were.
    #[test]
    fn payload_mut_reaches_the_payload_alone() {
        let raw = [PacketType::RPC_REP.value(), 0, 3, 0, 10, 11, 12];
        let mut packet = Packet::from_slice(&raw).unwrap();
        packet.push_hop(4).unwrap();
        packet.payload_mut().copy_from_slice(&[1, 2, 3]);

        let (view, _) = PacketView::parse_prefix(packet.as_slice()).unwrap();
        assert_eq!(view.payload, [1, 2, 3]);
        assert_eq!(view.routing, [4]);
        assert_eq!(view.header.ptype, PacketType::RPC_REP);
    }

    #[test]
    fn prefix_parser_distinguishes_incomplete_and_invalid() {
        assert_eq!(Header::parse_prefix(&[]), Err(PacketError::NeedMore));
        assert_eq!(
            Header::parse_prefix(&[9]),
            Err(PacketError::InvalidPacketType)
        );
        assert_eq!(
            PacketView::parse_prefix(&[PacketType::HEARTBEAT.value(), 0, 4, 0, 1]),
            Err(PacketError::NeedMore)
        );
    }

    /// The bytes of each packet type and the payload they hold, no two fields
    /// of a payload alike. The records of `METADATA` packets are in `data`.
    #[test]
    fn each_packet_type_reads_as_its_payload() {
        let id = RpcRequestId::new(0x0201);
        let by_name = |args| {
            let method = rpc::Method::ByName(b"x");
            rpc::Request { id, method, args }
        };
        let by_id = rpc::Request {
            method: rpc::Method::ById(RpcMethodId::new(0x0403)),
            ..by_name(&[5])
        };
        #[rustfmt::skip]
        let rows: &[(&[u8], Payload<'_>)] = &[
            (&[1, 0, 6, 0, 1, 2, 3, 4, 5, b'h'],
             Payload::Log(LogMessage { data: 0x0403_0201, level: LogLevel::new(5), message: b"h" })),
            (&[2, 0, 7, 0, 1, 2, 1, 0x80, b'x', 5, 6], Payload::RpcRequest(by_name(&[5, 6]))),
            (&[2, 0, 5, 0, 1, 2, 3, 4, 5], Payload::RpcRequest(by_id)),
            (&[3, 0, 3, 0, 1, 2, 9], Payload::RpcReply(rpc::Reply { req_id: id, value: &[9] })),
            (&[4, 0, 5, 0, 1, 2, 3, 4, b'n'],
             Payload::RpcError(rpc::ErrorReply { req_id: id, code: 0x0403, message: b"n" })),
            (&[5, 0, 4, 0, 1, 2, 3, 4],
             Payload::Heartbeat(Heartbeat::Session { session: SessionId::new(0x0403_0201), settings: None })),
            (&[5, 0, 1, 0, 1], Payload::Heartbeat(Heartbeat::Any(&[1]))),
            (&[11, 0, 5, 0, 5, 0, 3, 0xaa, 0xbb],
             Payload::Unknown(PacketType::METADATA, &[5, 0, 3, 0xaa, 0xbb])),
            (&[12, 0, 4, 0, 1, 2, b'x', 9],
             Payload::Setting(Setting { name: b"x", seq: None, reply: &[9], ends: true })),
            // The flag bits without a meaning are ignored.
            (&[12, 0, 8, 0, 1, 0xFD, 1, 2, 3, 4, b'x', 9],
             Payload::Setting(Setting { name: b"x", seq: Some(0x0403_0201), reply: &[9], ends: false })),
            (&[63, 0, 1, 0, b'a'], Payload::Unknown(PacketType::TEXT, b"a")),
            (&[64, 0, 1, 0, 2], Payload::LegacyStatus(LinkStatus::FailedToReconnect)),
            (&[66, 0, 6, 0, 1, 2, 1, 0x80, b'x', 5], Payload::ProxyTx(by_name(&[5]))),
            (&[67, 0, 4, 0, 0, 1, 2, 9],
             Payload::ProxyRx(ProxyRx::Reply(rpc::Reply { req_id: id, value: &[9] }))),
            (&[67, 0, 6, 0, 1, 1, 2, 3, 4, b'n'],
             Payload::ProxyRx(ProxyRx::Error(rpc::ErrorReply { req_id: id, code: 0x0403, message: b"n" }))),
            (&[67, 0, 2, 0, 2, 4], Payload::ProxyRx(ProxyRx::Link(LinkStatus::Stopped))),
            (&[67, 0, 1, 0, 3], Payload::ProxyRx(ProxyRx::Alive)),
            (&[67, 0, 6, 0, 4, 5, 1, 2, 3, 4],
             Payload::ProxyRx(ProxyRx::Dropped { stream_id: 5, packets: 0x0403_0201 })),
            (&[67, 0, 2, 0, 9, 0xaa], Payload::ProxyRx(ProxyRx::Unknown(9, &[0xaa]))),
            (&[128, 0, 5, 0, 1, 2, 3, 4, 5], Payload::Unknown(PacketType::STREAM0, &[1, 2, 3, 4, 5])),
            (&[129, 0, 5, 0, 1, 2, 3, 4, 5],
             Payload::Samples(data::Samples {
                 stream_id: StreamId::new(1), first: SampleNumber::new(0x03_0201), segment_id: SegmentId::new(4), data: &[5],
             })),
        ];
        for (raw, payload) in rows {
            let read = Checked::exact(raw).unwrap().payload();
            assert_eq!(format!("{read:?}"), format!("{payload:?}"), "{raw:?}");
        }
        // A metadata payload with no flags.
        let short = Checked::exact(&[11, 0, 1, 0, 1]);
        assert_eq!(short.unwrap_err(), PacketError::PayloadTooShort);
    }

    /// The bytes of a packet, laid out by hand.
    fn packet(ptype: u8, payload: &[u8], routing: &[u8]) -> Vec<u8> {
        let [low, high] = (payload.len() as u16).to_le_bytes();
        let head = [ptype, routing.len() as u8, low, high];
        [&head[..], payload, routing].concat()
    }

    /// Reads the packet `raw`, and writes what it holds and its route into
    /// `buf` with the writer of its type.
    fn write_back(raw: &[u8], buf: &mut [u8]) -> Result<Result<usize, WriteError>, PacketError> {
        let packet = Checked::exact(raw)?;
        let written = match packet.payload() {
            Payload::Log(log) => log.write(buf),
            Payload::RpcRequest(rpc::Request { id, method, args }) => {
                rpc::write_request(buf, id, method, args)
            }
            Payload::ProxyTx(rpc::Request { id, method, args }) => {
                rpc::write_proxy_request(buf, id, method, args)
            }
            Payload::RpcReply(reply) => rpc::write_reply(buf, reply.req_id, reply.value),
            Payload::RpcError(error) if error.message.is_empty() => {
                rpc::write_error(buf, error.req_id, error.error())
            }
            Payload::RpcError(error) => {
                rpc::write_error_with(buf, error.req_id, error.error(), error.message)
            }
            Payload::Heartbeat(beat) => beat.write(buf),
            Payload::Samples(samples) => samples.write(buf),
            Payload::Setting(setting) => setting.write(buf),
            Payload::LegacyStatus(status) => status.write(buf),
            Payload::ProxyRx(rx) => rx.write(buf),
            Payload::Unknown(PacketType::NAMES, payload) => {
                let record = names::Record::parse(payload).ok_or(PacketError::PayloadTooShort)?;
                return Ok(record.write(packet.route(), buf));
            }
            other => unreachable!("no writer is known for {other:?}"),
        };
        Ok(written.and_then(|len| write_routing(buf, len, packet.route())))
    }

    /// The least bytes a payload of type `ptype` that starts with `payload`
    /// holds, by its layout and the lengths in it, and whether the bytes after
    /// them belong to it.
    fn claimed(ptype: u8, payload: &[u8]) -> (usize, bool) {
        let at = |at: usize| usize::from(payload[at]);
        match (ptype, at(0)) {
            (1 | 129.., _) => (5, true),
            (2 | 66, _) if at(3) >= 0x80 => (4 + at(2) + 256 * (at(3) - 0x80), true),
            (2 | 4 | 66, _) => (4, true),
            (3, _) => (2, true),
            (12, name) => (2 + 4 * (at(1) % 2) + name, true),
            (64, _) => (1, false),
            (67, 0) => (3, true),
            (67, 1) => (5, true),
            (67, 2) => (2, false),
            (67, 3) => (1, false),
            (67, 4) => (6, false),
            (67, _) => (1, true),
            (68, _) => (10 + at(8) + at(9 + at(8)), true),
            _ => (0, true),
        }
    }

    proptest! {
        /// A packet of each type that has a writer reads exactly when its
        /// payload holds what its layout and its own lengths claim. What it
        /// reads as is written as the bytes it was read from, whatever the
        /// buffer held before, and is refused by a buffer short of them.
        #[test]
        fn a_packet_that_holds_what_it_claims_is_written_as_it_was_read(
            head in prop::collection::vec(
                prop_oneof![Just(0), 0..=5u8, prop::sample::select(vec![0x80, 0xFF]), any::<u8>()],
                10,
            ),
            rest in bytes(Packet::MAX_PAYLOAD - 10),
            over in prop_oneof![-1..=1isize, -8..=8isize, Just(Packet::MAX_PAYLOAD as isize)],
            routing in prop_oneof![Just(vec![]), (0..=DeviceRoute::MAX_HOPS).prop_flat_map(bytes)],
            slack in slack(),
        ) {
            for ptype in [1, 2, 3, 4, 5, 12, 64, 66, 67, 68, 129, 255] {
                let mut payload = [&head[..], &rest].concat();
                match ptype {
                    // The flag bits without a meaning are written as zero.
                    12 => payload[1] &= 0x03,
                    // The name and the serial are text.
                    68 => payload.iter_mut().for_each(|byte| *byte &= 0x7F),
                    _ => {}
                }
                let (least, runs_on) = claimed(ptype, &payload);
                payload.truncate(least.saturating_add_signed(over));
                let raw = packet(ptype, &payload, &routing);
                if payload.len() < least {
                    let refused = write_back(&raw, &mut []);
                    prop_assert_eq!(refused, Err(PacketError::PayloadTooShort), "{:?}", raw);
                    continue;
                }
                if !runs_on {
                    payload.truncate(least);
                }
                let whole = packet(ptype, &payload, &routing);
                let room = whole.len().saturating_add_signed(slack);
                let (len, buf) = write_over_any(room, |buf| write_back(&raw, buf).unwrap())?;
                if slack < 0 {
                    prop_assert_eq!(len, Err(WriteError::BufferTooSmall), "{:?}", raw);
                } else {
                    prop_assert_eq!(len, Ok(whole.len()));
                    prop_assert_eq!(&buf[..whole.len()], &whole[..]);
                }
            }
        }
    }

    #[test]
    fn write_routing_addresses_a_packet_and_keeps_its_ttl() {
        let mut buf = [0u8; 16];
        buf[..6].copy_from_slice(&[PacketType::RPC_REP.value(), 0x30, 2, 0, 1, 0]);
        let route = DeviceRoute::from_hops(&[1, 2]).unwrap();

        let len = write_routing(&mut buf, 6, route).unwrap();
        assert_eq!(buf[..len], [3, 0x32, 2, 0, 1, 0, 2, 1]);
        let (view, _) = PacketView::parse_prefix(&buf[..len]).unwrap();
        assert_eq!(view.route(), Ok(route));
        assert_eq!(view.header.ttl, 3);

        assert_eq!(
            write_routing(&mut buf[..7], 6, route),
            Err(WriteError::BufferTooSmall)
        );
        assert_eq!(
            write_routing(&mut [0u8; 8], 4, route),
            Err(WriteError::NotAPacket)
        );
    }

    #[test]
    fn a_view_reads_its_route() {
        let (view, _) = PacketView::parse_prefix(&[5, 2, 0, 0, 2, 1]).unwrap();
        assert_eq!(view.route(), Ok(DeviceRoute::from_hops(&[1, 2]).unwrap()));
        let view = PacketView {
            routing: &[0; 9],
            ..view
        };
        assert_eq!(view.route(), Err(PacketError::RoutingTooBig));
    }

    /// A reply to request 1 with value `[9]`, routed through hops 1 and 2.
    const REPLY: [u8; 9] = [3, 2, 3, 0, 1, 0, 9, 2, 1];

    #[test]
    fn a_checked_packet_reads_one_whole_packet() {
        let checked = Checked::exact(&REPLY).unwrap();
        assert_eq!(checked.as_bytes(), REPLY);
        assert_eq!(checked.header().ptype, PacketType::RPC_REP);
        assert_eq!(checked.payload_bytes(), [1, 0, 9]);
        assert_eq!(
            PacketView::parse_exact(checked.as_bytes()).unwrap().routing,
            [2, 1]
        );
        assert_eq!(checked.route(), DeviceRoute::from_hops(&[1, 2]).unwrap());
        assert!(matches!(checked.payload(), Payload::RpcReply(reply) if reply.value == [9]));

        let mut raw = REPLY.to_vec();
        raw.extend_from_slice(&[5, 0, 0, 0]);
        let (checked, used) = Checked::prefix(&raw).unwrap();
        assert_eq!(used, REPLY.len());
        assert_eq!(checked.as_bytes(), REPLY);
    }

    #[test]
    fn a_checked_packet_refuses_bytes_after_it_only_when_exact() {
        let mut raw = REPLY.to_vec();
        raw.push(0);
        assert_eq!(
            Checked::exact(&raw).unwrap_err(),
            PacketError::TrailingBytes
        );
        assert_eq!(
            PacketView::parse_exact(&raw).unwrap_err(),
            PacketError::TrailingBytes
        );
        assert_eq!(Checked::prefix(&raw).unwrap().1, REPLY.len());
    }

    #[test]
    fn a_payload_names_its_link_status_in_either_form() {
        let status = |raw: &[u8]| Checked::exact(raw).unwrap().payload().link_status();
        assert_eq!(
            status(&[64, 0, 1, 0, 1]),
            Some(LinkStatus::SensorReconnected)
        );
        assert_eq!(status(&[67, 0, 2, 0, 2, 4]), Some(LinkStatus::Stopped));
        assert_eq!(status(&[67, 0, 1, 0, 3]), None);
        assert_eq!(status(&REPLY), None);
    }

    /// Device, stream and column records share control with announcements, replies and
    /// heartbeats, a segment record shares data with rows, and a log travels alone.
    #[test]
    fn each_packet_type_has_one_lane() {
        let lane = |ptype: PacketType, payload: &[u8]| {
            let raw = [&[ptype.value(), 0, payload.len() as u8, 0][..], payload].concat();
            lane_of(PacketView::parse_prefix(&raw).unwrap().0)
        };
        let control = [
            PacketType::SETTING,
            PacketType::RPC_REP,
            PacketType::RPC_ERROR,
        ];
        assert!(control
            .into_iter()
            .all(|ptype| lane(ptype, &[]) == Some(Lane::Control)));
        assert_eq!(lane(PacketType::HEARTBEAT, &[0; 8]), Some(Lane::Control));
        assert!([1, 2, 4]
            .into_iter()
            .all(|kind| lane(PacketType::METADATA, &[kind, 0]) == Some(Lane::Control)));
        assert!([3, 9]
            .into_iter()
            .all(|kind| lane(PacketType::METADATA, &[kind, 0]) == Some(Lane::Data)));
        assert_eq!(lane(PacketType::stream(1).unwrap(), &[]), Some(Lane::Data));
        assert_eq!(lane(PacketType::LEGACY_STREAM, &[]), Some(Lane::Data));
        assert_eq!(lane(PacketType::LOG, &[]), Some(Lane::Event));
        assert!([
            PacketType::RPC_REQ,
            PacketType::SYNC,
            PacketType::TEXT,
            PacketType::USER
        ]
        .into_iter()
        .all(|ptype| lane(ptype, &[]).is_none()));
    }

    /// Each reason a writer refuses a value for in a buffer longer than any
    /// packet, a byte or a number past what the value may hold.
    #[test]
    fn each_write_error_names_its_reason() {
        let zeroes = [0; Packet::MAX_PAYLOAD + 1];
        let long = "n".repeat(rpc::NAMELEN_MASK as usize + 1);
        let (id, by_id) = (RpcRequestId::new(1), rpc::Method::ById(RpcMethodId::new(1)));
        let samples = |first: u32, data| data::Samples {
            stream_id: StreamId::new(1),
            segment_id: SegmentId::new(0),
            first: SampleNumber::new(first),
            data,
        };
        let log = LogMessage {
            level: LogLevel::INFO,
            data: 0,
            message: &zeroes[..crate::log::MAX_MESSAGE_SIZE + 1],
        };
        let setting = |name, reply| Setting {
            name,
            seq: None,
            reply,
            ends: false,
        };
        let timeref = Timeref {
            epoch: Epoch::UNIX,
            time: 0,
            session: SessionId::new(1),
            serial: &zeroes[..MAX_SERIAL_SIZE + 1],
            clock: None,
        };
        let names = |name, description| names::Record {
            session: 1,
            hash: 1,
            name,
            serial: "",
            description,
        };
        let device = data::Metadata::Device(data::Device {
            session: SessionId::new(1),
            n_streams: 1,
            name: &long[..246],
            serial: "",
            firmware: "",
            protocol: 0,
        });
        let route = DeviceRoute::root();
        let buf = &mut [0; 2 * Packet::MAX_SIZE][..];
        #[rustfmt::skip]
        let refused = [
            (samples(0, &[]).write(buf), WriteError::NoSamples),
            (samples(1 << 24, &[1]).write(buf), WriteError::SampleNumberTooLarge),
            (samples(0, &zeroes[..497]).write(buf), WriteError::PayloadTooLarge),
            (rpc::write_reply(buf, id, &zeroes[..499]), WriteError::PayloadTooLarge),
            (rpc::write_error_with(buf, id, rpc::RpcError::Range, &zeroes[..497]), WriteError::PayloadTooLarge),
            (rpc::write_request(buf, id, by_id, &zeroes[..497]), WriteError::PayloadTooLarge),
            (rpc::write_request(buf, id, rpc::Method::ByName(long.as_bytes()), &[]), WriteError::NameTooLong),
            // The longest name there is, too long for any packet.
            (rpc::write_request(buf, id, rpc::Method::ByName(&long.as_bytes()[1..]), &[]), WriteError::BufferTooSmall),
            (rpc::write_request_payload(&mut [0; 4], id, by_id, &[1]), WriteError::BufferTooSmall),
            (Heartbeat::Any(&zeroes).write(buf), WriteError::PayloadTooLarge),
            (log.write(buf), WriteError::MessageTooLong),
            (setting(&zeroes[..256], &[]).write(buf), WriteError::NameTooLong),
            (setting(b"x", &zeroes[..498]).write(buf), WriteError::PayloadTooLarge),
            (setting(b"x", &[]).write_payload(&mut [0; 2]), WriteError::BufferTooSmall),
            (ProxyRx::Unknown(9, &zeroes[..500]).write(buf), WriteError::PayloadTooLarge),
            (timeref.write(buf), WriteError::SerialTooLong),
            (names(&long[..256], &[]).write(route, buf), WriteError::NameTooLong),
            (names("", &zeroes[..491]).write(route, buf), WriteError::PayloadTooLarge),
            (device.write_reply_frame(buf), WriteError::RecordTooLong),
            (write_routing(&mut [0; 8], 4, route), WriteError::NotAPacket),
        ];
        for (written, reason) in refused {
            assert_eq!(written, Err(reason));
        }
    }
}
