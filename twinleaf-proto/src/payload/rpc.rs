//! RPC packets, which carry a request, a reply, or an error.
//!
//! A request payload is `{ id: u16le, method: u16le }`, then the method name
//! if `method & 0x8000` is set, then the argument bytes. The name is
//! `method & 0x7FFF` bytes long and not NUL-terminated.
//!
//! A reply payload is `{ req_id: u16le }` followed by the return value.
//!
//! An error payload is `{ req_id: u16le, code: u16le }` followed by an
//! optional message.
//!
//! [`Request`], [`Reply`], and [`ErrorReply`] parse the payloads, and the
//! `write_*` functions build them. [`RpcMeta`] decodes the `rpc.info` word.

use crate::packet::{Header, PacketType, WriteError};
use crate::{RpcMethodId, RpcRequestId};

/// Method word bit marking a request by name, 0x8000.
pub const REQUEST_BY_NAME: u16 = 0x8000;
/// Method word bits holding the name length, 0x7FFF.
pub const NAMELEN_MASK: u16 = 0x7FFF;

/// Size of the `[request id u16le]` header before a reply's value.
pub const REPLY_HEADER_SIZE: usize = 2;

/// Error codes (`TL_RPC_ERROR_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum RpcError {
    /// No error, 0.
    #[error("no error")]
    None,
    /// Undefined error, 1.
    #[error("undefined error")]
    Undefined,
    /// RPC not found, 2.
    #[error("RPC not found")]
    NotFound,
    /// Malformed request, 3.
    #[error("malformed request")]
    Malformed,
    /// Wrong argument size, 4.
    #[error("wrong size args")]
    ArgsSize,
    /// Invalid arguments, 5.
    #[error("invalid arguments")]
    Invalid,
    /// Read-only, 6.
    #[error("read-only")]
    ReadOnly,
    /// Write-only, 7.
    #[error("write-only")]
    WriteOnly,
    /// Timeout, 8.
    #[error("timeout")]
    Timeout,
    /// Device busy, 9.
    #[error("device busy")]
    Busy,
    /// Wrong device state, 10.
    #[error("wrong device state")]
    State,
    /// Load failed, 11.
    #[error("load failed")]
    Load,
    /// Load RPC failed, 12.
    #[error("load RPC failed")]
    LoadRpc,
    /// Save failed, 13.
    #[error("save failed")]
    Save,
    /// Save write failed, 14.
    #[error("save write failed")]
    SaveWrite,
    /// Internal error, 15.
    #[error("internal error")]
    Internal,
    /// Out of memory, 16.
    #[error("out of memory")]
    NoBufs,
    /// Out of range, 17.
    #[error("out of range")]
    Range,
    /// Any other code. Codes from 18 up are defined per RPC.
    #[error("unknown error code {0}")]
    Unknown(u16),
}

impl RpcError {
    /// Returns the error code.
    pub const fn value(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Undefined => 1,
            Self::NotFound => 2,
            Self::Malformed => 3,
            Self::ArgsSize => 4,
            Self::Invalid => 5,
            Self::ReadOnly => 6,
            Self::WriteOnly => 7,
            Self::Timeout => 8,
            Self::Busy => 9,
            Self::State => 10,
            Self::Load => 11,
            Self::LoadRpc => 12,
            Self::Save => 13,
            Self::SaveWrite => 14,
            Self::Internal => 15,
            Self::NoBufs => 16,
            Self::Range => 17,
            Self::Unknown(code) => code,
        }
    }
}

impl From<u16> for RpcError {
    fn from(code: u16) -> Self {
        match code {
            0 => Self::None,
            1 => Self::Undefined,
            2 => Self::NotFound,
            3 => Self::Malformed,
            4 => Self::ArgsSize,
            5 => Self::Invalid,
            6 => Self::ReadOnly,
            7 => Self::WriteOnly,
            8 => Self::Timeout,
            9 => Self::Busy,
            10 => Self::State,
            11 => Self::Load,
            12 => Self::LoadRpc,
            13 => Self::Save,
            14 => Self::SaveWrite,
            15 => Self::Internal,
            16 => Self::NoBufs,
            17 => Self::Range,
            code => Self::Unknown(code),
        }
    }
}

impl From<RpcError> for u16 {
    fn from(error: RpcError) -> Self {
        error.value()
    }
}

/// How a request names its method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method<'a> {
    /// By numeric id.
    ById(RpcMethodId),
    /// By name, not NUL-terminated.
    ByName(&'a [u8]),
}

/// A request, as it travels in an `RPC_REQ` packet.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    /// Request id, returned with the reply.
    pub id: RpcRequestId,
    /// Method called.
    pub method: Method<'a>,
    /// Argument bytes.
    pub args: &'a [u8],
}

impl<'a> Request<'a> {
    /// Parses an RPC request from a packet payload, without the packet header.
    /// Returns `None` if the payload is truncated.
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        if payload.len() < 4 {
            return None;
        }
        let id = RpcRequestId::from_le_bytes([payload[0], payload[1]]);
        let method_id = u16::from_le_bytes([payload[2], payload[3]]);
        let rest = &payload[4..];
        if method_id & REQUEST_BY_NAME != 0 {
            let name_len = (method_id & NAMELEN_MASK) as usize;
            if rest.len() < name_len {
                return None;
            }
            Some(Self {
                id,
                method: Method::ByName(&rest[..name_len]),
                args: &rest[name_len..],
            })
        } else {
            Some(Self {
                id,
                method: Method::ById(RpcMethodId::new(method_id)),
                args: rest,
            })
        }
    }
}

/// Writes a full `RPC_REQ` packet with no routing into `buf` and returns its
/// length.
///
/// # Errors
///
/// Returns [`WriteError::NameTooLong`] if the method name is longer than
/// [`NAMELEN_MASK`] bytes, [`WriteError::BufferTooSmall`] if the packet does
/// not fit `buf`, and [`WriteError::PayloadTooLarge`] if the payload exceeds
/// [`Packet::MAX_PAYLOAD`](crate::packet::Packet::MAX_PAYLOAD), in that order.
pub fn write_request(
    buf: &mut [u8],
    id: RpcRequestId,
    method: Method<'_>,
    args: &[u8],
) -> Result<usize, WriteError> {
    write_request_packet(buf, PacketType::RPC_REQ, id, method, args)
}

/// Writes a full `PROXY_TX` packet with no routing into `buf`, a control
/// request to a proxy whose payload is a request payload, and returns its
/// length.
///
/// # Errors
///
/// Returns the errors of [`write_request`].
pub fn write_proxy_request(
    buf: &mut [u8],
    id: RpcRequestId,
    method: Method<'_>,
    args: &[u8],
) -> Result<usize, WriteError> {
    write_request_packet(buf, PacketType::PROXY_TX, id, method, args)
}

/// Writes a packet of type `ptype` whose payload is a request payload.
fn write_request_packet(
    buf: &mut [u8],
    ptype: PacketType,
    id: RpcRequestId,
    method: Method<'_>,
    args: &[u8],
) -> Result<usize, WriteError> {
    let payload_len = request_payload_len(method, args)?;
    let total = Header::SIZE + payload_len;
    if buf.len() < total {
        return Err(WriteError::BufferTooSmall);
    }
    let hdr = Header::for_payload(ptype, payload_len)?;
    hdr.write(buf.first_chunk_mut().ok_or(WriteError::BufferTooSmall)?);
    write_request_payload(&mut buf[Header::SIZE..total], id, method, args)?;
    Ok(total)
}

/// Returns the payload length of a request.
///
/// # Errors
///
/// Returns [`WriteError::NameTooLong`] if the method name is longer than
/// [`NAMELEN_MASK`] bytes.
pub fn request_payload_len(method: Method<'_>, args: &[u8]) -> Result<usize, WriteError> {
    let name_len = match method {
        Method::ById(_) => 0,
        Method::ByName(name) => name.len(),
    };
    if name_len > NAMELEN_MASK as usize {
        return Err(WriteError::NameTooLong);
    }
    Ok(4 + name_len + args.len())
}

/// Writes the request payload alone, without a packet header, into `out`,
/// and returns its length.
///
/// # Errors
///
/// Returns [`WriteError::NameTooLong`] if the method name is longer than
/// [`NAMELEN_MASK`] bytes, and [`WriteError::BufferTooSmall`] if the payload
/// does not fit `out`.
pub fn write_request_payload(
    out: &mut [u8],
    id: RpcRequestId,
    method: Method<'_>,
    args: &[u8],
) -> Result<usize, WriteError> {
    let len = request_payload_len(method, args)?;
    if out.len() < len {
        return Err(WriteError::BufferTooSmall);
    }
    let (method_id, name) = match method {
        Method::ById(id) => (id.value(), &[][..]),
        Method::ByName(name) => (REQUEST_BY_NAME | name.len() as u16, name),
    };
    out[0..2].copy_from_slice(&id.to_le_bytes());
    out[2..4].copy_from_slice(&method_id.to_le_bytes());
    out[4..4 + name.len()].copy_from_slice(name);
    out[4 + name.len()..len].copy_from_slice(args);
    Ok(len)
}

/// Overwrites the request id at the start of a request, reply, or error
/// payload. Returns `false` if the payload is under two bytes.
pub fn set_req_id(payload: &mut [u8], id: RpcRequestId) -> bool {
    let Some(field) = payload.get_mut(..2) else {
        return false;
    };
    field.copy_from_slice(&id.to_le_bytes());
    true
}

/// A successful answer, with the id of its request and the returned value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reply<'a> {
    /// Id of the request answered.
    pub req_id: RpcRequestId,
    /// Return value bytes.
    pub value: &'a [u8],
}

impl<'a> Reply<'a> {
    /// Parses an RPC reply from a packet payload, without the packet header.
    /// Returns `None` if the payload is under two bytes.
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        let (req_id, value) = payload.split_at_checked(2)?;
        Some(Self {
            req_id: RpcRequestId::from_le_bytes([req_id[0], req_id[1]]),
            value,
        })
    }
}

/// Writes a full `RPC_REP` packet with no routing into `buf` and returns its
/// length.
///
/// # Errors
///
/// Returns [`WriteError::BufferTooSmall`] if `buf` is too small, and
/// [`WriteError::PayloadTooLarge`] if the value is longer than a packet
/// carries, in that order.
pub fn write_reply(
    buf: &mut [u8],
    req_id: RpcRequestId,
    value: &[u8],
) -> Result<usize, WriteError> {
    let payload_len = 2 + value.len();
    let total = Header::SIZE + payload_len;
    if buf.len() < total {
        return Err(WriteError::BufferTooSmall);
    }
    let hdr = Header::for_payload(PacketType::RPC_REP, payload_len)?;
    hdr.write(buf.first_chunk_mut().ok_or(WriteError::BufferTooSmall)?);
    write_reply_payload(&mut buf[Header::SIZE..total], req_id, value)?;
    Ok(total)
}

/// Writes the reply payload alone, without a packet header, into `out`, and
/// returns its length.
///
/// # Errors
///
/// Returns [`WriteError::BufferTooSmall`] if the payload does not fit `out`.
pub fn write_reply_payload(
    out: &mut [u8],
    req_id: RpcRequestId,
    value: &[u8],
) -> Result<usize, WriteError> {
    let len = 2 + value.len();
    if out.len() < len {
        return Err(WriteError::BufferTooSmall);
    }
    out[0..2].copy_from_slice(&req_id.to_le_bytes());
    out[2..len].copy_from_slice(value);
    Ok(len)
}

/// A refused request, with its raw error code and any message that followed
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorReply<'a> {
    /// Id of the request answered.
    pub req_id: RpcRequestId,
    /// Error code, see [`RpcError`].
    pub code: u16,
    /// Optional message bytes.
    pub message: &'a [u8],
}

impl<'a> ErrorReply<'a> {
    /// Parses an RPC error from a packet payload, without the packet header.
    /// Returns `None` if the payload is under four bytes.
    pub fn parse(payload: &'a [u8]) -> Option<Self> {
        let (head, message) = payload.split_at_checked(4)?;
        Some(Self {
            req_id: RpcRequestId::from_le_bytes([head[0], head[1]]),
            code: u16::from_le_bytes([head[2], head[3]]),
            message,
        })
    }

    /// Returns the error this reply names.
    pub fn error(&self) -> RpcError {
        RpcError::from(self.code)
    }
}

/// Writes a full `RPC_ERROR` packet with no routing and no message into
/// `buf` and returns its length.
///
/// # Errors
///
/// Returns [`WriteError::BufferTooSmall`] if `buf` is too small.
pub fn write_error(
    buf: &mut [u8],
    req_id: RpcRequestId,
    code: RpcError,
) -> Result<usize, WriteError> {
    write_error_with(buf, req_id, code, &[])
}

/// Writes a full `RPC_ERROR` packet with no routing into `buf`, with
/// `message` after its code, and returns its length.
///
/// # Errors
///
/// Returns [`WriteError::BufferTooSmall`] if `buf` is too small, and
/// [`WriteError::PayloadTooLarge`] if the message is longer than a packet
/// carries, in that order.
pub fn write_error_with(
    buf: &mut [u8],
    req_id: RpcRequestId,
    code: RpcError,
    message: &[u8],
) -> Result<usize, WriteError> {
    let payload_len = 4 + message.len();
    let total = Header::SIZE + payload_len;
    if buf.len() < total {
        return Err(WriteError::BufferTooSmall);
    }
    let hdr = Header::for_payload(PacketType::RPC_ERROR, payload_len)?;
    hdr.write(buf.first_chunk_mut().ok_or(WriteError::BufferTooSmall)?);
    write_error_payload(&mut buf[Header::SIZE..total], req_id, code.value(), message)?;
    Ok(total)
}

/// Writes the error payload alone, without a packet header, into `out`, and
/// returns its length. `code` is raw and may be a code with no [`RpcError`]
/// name.
///
/// # Errors
///
/// Returns [`WriteError::BufferTooSmall`] if the payload does not fit `out`.
pub fn write_error_payload(
    out: &mut [u8],
    req_id: RpcRequestId,
    code: u16,
    message: &[u8],
) -> Result<usize, WriteError> {
    let len = 4 + message.len();
    if out.len() < len {
        return Err(WriteError::BufferTooSmall);
    }
    out[0..2].copy_from_slice(&req_id.to_le_bytes());
    out[2..4].copy_from_slice(&code.to_le_bytes());
    out[4..len].copy_from_slice(message);
    Ok(len)
}

/// A reply or an error, told apart by the packet type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer<'a> {
    /// A reply.
    Reply(Reply<'a>),
    /// An error.
    Error(ErrorReply<'a>),
}

impl<'a> Answer<'a> {
    /// Parses a payload as the answer its packet type `ptype` names. Returns
    /// `None` for any other packet type or a payload too short to name a
    /// request.
    pub fn parse(ptype: PacketType, payload: &'a [u8]) -> Option<Self> {
        match ptype {
            PacketType::RPC_REP => Reply::parse(payload).map(Self::Reply),
            PacketType::RPC_ERROR => ErrorReply::parse(payload).map(Self::Error),
            _ => None,
        }
    }

    /// Returns the id of the request answered.
    pub fn req_id(&self) -> RpcRequestId {
        match self {
            Self::Reply(reply) => reply.req_id,
            Self::Error(error) => error.req_id,
        }
    }
}

/// Access/behavior flags in the 16-bit legacy `rpc.info` value.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub struct RpcMetaFlags(u16);

impl core::fmt::Debug for RpcMetaFlags {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let mut first = true;
        for (flag, name) in [
            (Self::READABLE, "READABLE"),
            (Self::WRITABLE, "WRITABLE"),
            (Self::PERSISTENT, "PERSISTENT"),
            (Self::CAPTURE, "CAPTURE"),
            (Self::ANNOUNCED, "ANNOUNCED"),
            (Self::PRIVILEGED, "PRIVILEGED"),
        ] {
            if self.contains(flag) {
                write!(f, "{}{name}", if first { "" } else { " | " })?;
                first = false;
            }
        }
        if first {
            write!(f, "(none)")?;
        }
        Ok(())
    }
}

impl RpcMetaFlags {
    /// Readable, 0x0100.
    pub const READABLE: Self = Self(0x0100);
    /// Writable, 0x0200.
    pub const WRITABLE: Self = Self(0x0200);
    /// Saved across reboots, 0x0400.
    pub const PERSISTENT: Self = Self(0x0400);
    /// Capture, an array of the element type read in blocks, 0x1000.
    pub const CAPTURE: Self = Self(0x1000);
    /// Every change is announced, so a host may cache the value, 0x2000.
    pub const ANNOUNCED: Self = Self(0x2000);
    /// Callable only by a session `dev.priv` has unlocked, 0x4000.
    pub const PRIVILEGED: Self = Self(0x4000);

    // Preserve unknown flag bits when decoding.
    const MASK: u16 = 0xff00;

    /// Extracts the flags from an `rpc.info` word.
    pub const fn from_meta(meta: u16) -> Self {
        Self(meta & Self::MASK)
    }

    /// Returns the raw bits.
    pub const fn bits(self) -> u16 {
        self.0
    }

    /// Returns `true` if every bit of `other` is set.
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Returns the flags set in either `self` or `other`.
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Returns the access implied by the readable and writable flags.
    pub const fn access(self) -> RpcAccess {
        match (self.contains(Self::READABLE), self.contains(Self::WRITABLE)) {
            (true, true) => RpcAccess::ReadWrite,
            (true, false) => RpcAccess::ReadOnly,
            (false, true) => RpcAccess::WriteOnly,
            (false, false) => RpcAccess::Action,
        }
    }

    /// Returns `true` if the value is saved across reboots.
    pub const fn is_persistent(self) -> bool {
        self.contains(Self::PERSISTENT)
    }
}

impl core::ops::BitOr for RpcMetaFlags {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        self.union(rhs)
    }
}

/// Access of a method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcAccess {
    /// Readable and writable.
    ReadWrite,
    /// Readable only.
    ReadOnly,
    /// Writable only.
    WriteOnly,
    /// Neither, an action.
    Action,
}

/// A length of 1 to 15 bytes, as the metadata size nibble encodes it, which
/// bounds a string and sizes a byte array.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct RpcStringLen(u8);

impl RpcStringLen {
    /// Longest bounded length, 15.
    pub const MAX: u8 = 0x0f;

    /// Creates a bounded string length. Returns `None` for 0 and for lengths
    /// above 15. An unbounded string is `RpcValueType::String { max_len: None }`.
    pub const fn new(len: u8) -> Option<Self> {
        if len == 0 || len > Self::MAX {
            None
        } else {
            Some(Self(len))
        }
    }

    /// Returns the length.
    pub const fn get(self) -> u8 {
        self.0
    }
}

impl core::fmt::Display for RpcStringLen {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        self.0.fmt(f)
    }
}

/// Value kind encoded in `rpc.info`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcValueType {
    /// No value.
    Unit,
    /// Integer.
    Int {
        /// Whether the integer is signed.
        signed: bool,
        /// Size in bytes, 1, 2, 4, or 8.
        size: u8,
    },
    /// Float.
    Float {
        /// Size in bytes, 4 or 8.
        size: u8,
    },
    /// String.
    String {
        /// Longest value in bytes, or `None` if unbounded.
        max_len: Option<RpcStringLen>,
    },
    /// Boolean, one byte, nonzero for true.
    Bool,
    /// Raw bytes.
    Bytes {
        /// The exact length in bytes, or `None` if it varies.
        len: Option<RpcStringLen>,
    },
    /// Any other encoding.
    Raw {
        /// The raw `rpc.info` word.
        meta: u16,
    },
}

impl RpcValueType {
    const TYPE_UINT: u8 = 0;
    const TYPE_INT: u8 = 1;
    const TYPE_FLOAT: u8 = 2;
    const TYPE_STRING: u8 = 3;
    const TYPE_BOOL: u8 = 4;
    const TYPE_BYTES: u8 = 5;

    /// Decodes the value type in the low byte of an `rpc.info` word. Returns
    /// `None` for an undefined encoding.
    pub const fn from_low_byte(byte: u8) -> Option<Self> {
        let data_type = byte & 0x0f;
        let data_size = (byte >> 4) & 0x0f;
        match data_type {
            Self::TYPE_UINT => match data_size {
                0 => Some(Self::Unit),
                1 | 2 | 4 | 8 => Some(Self::Int {
                    signed: false,
                    size: data_size,
                }),
                _ => None,
            },
            Self::TYPE_INT => match data_size {
                0 => Some(Self::Unit),
                1 | 2 | 4 | 8 => Some(Self::Int {
                    signed: true,
                    size: data_size,
                }),
                _ => None,
            },
            Self::TYPE_FLOAT => match data_size {
                0 => Some(Self::Unit),
                4 | 8 => Some(Self::Float { size: data_size }),
                _ => None,
            },
            Self::TYPE_STRING => Some(Self::String {
                max_len: RpcStringLen::new(data_size),
            }),
            Self::TYPE_BOOL => match data_size {
                0 => Some(Self::Unit),
                1 => Some(Self::Bool),
                _ => None,
            },
            Self::TYPE_BYTES => Some(Self::Bytes {
                len: RpcStringLen::new(data_size),
            }),
            _ => None,
        }
    }

    /// Returns the low byte of an `rpc.info` word for this type.
    pub const fn low_byte(self) -> u8 {
        match self {
            Self::Unit => 0,
            Self::Int {
                signed: false,
                size,
            } => (size << 4) | Self::TYPE_UINT,
            Self::Int { signed: true, size } => (size << 4) | Self::TYPE_INT,
            Self::Float { size } => (size << 4) | Self::TYPE_FLOAT,
            Self::String { max_len } => match max_len {
                Some(size) => (size.get() << 4) | Self::TYPE_STRING,
                None => Self::TYPE_STRING,
            },
            Self::Bool => (1 << 4) | Self::TYPE_BOOL,
            Self::Bytes { len } => match len {
                Some(size) => (size.get() << 4) | Self::TYPE_BYTES,
                None => Self::TYPE_BYTES,
            },
            Self::Raw { meta } => (meta & 0x00ff) as u8,
        }
    }
}

/// The 16-bit `rpc.info` word, with flags in the high byte and the value type
/// in the low byte.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub struct RpcMeta(u16);

impl core::fmt::Debug for RpcMeta {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("RpcMeta")
            .field("bits", &format_args!("{:#06x}", self.0))
            .field("access", &self.access())
            .field("persistent", &self.is_persistent())
            .field("kind", &self.kind())
            .finish()
    }
}

impl RpcMeta {
    const TYPED: u16 = 0x8000;
    /// The retired bool flag older firmware sets on a `u8`, read but never written.
    const LEGACY_BOOL: u16 = 0x0800;

    /// Untyped metadata, for a variable-size or unspecified value.
    pub const ANY: Self = Self(0);
    /// Void action RPC, with neither the readable nor the writable flag.
    pub const ACTION: Self = Self(Self::TYPED);

    /// Creates a word from its bits.
    pub const fn from_bits(bits: u16) -> Self {
        Self(bits)
    }

    /// Creates typed metadata, including the legacy type marker. Same as
    /// [`typed`](Self::typed).
    pub const fn new(kind: RpcValueType, flags: RpcMetaFlags) -> Self {
        Self::typed(kind, flags)
    }

    /// Creates the word for a value of type `kind` with `flags`.
    pub const fn typed(kind: RpcValueType, flags: RpcMetaFlags) -> Self {
        Self(Self::TYPED | kind.low_byte() as u16 | flags.bits())
    }

    /// Creates the word for an unsigned integer of `size` bytes.
    ///
    /// # Panics
    ///
    /// Panics unless `size` is 1, 2, 4, or 8. In a `const` context this is a
    /// compile error.
    pub const fn fixed_uint(size: u8, flags: RpcMetaFlags) -> Self {
        assert!(matches!(size, 1 | 2 | 4 | 8), "unsupported RPC uint size");
        Self::typed(
            RpcValueType::Int {
                signed: false,
                size,
            },
            flags,
        )
    }

    /// Creates the word for an unbounded string.
    pub const fn string(flags: RpcMetaFlags) -> Self {
        Self::typed(RpcValueType::String { max_len: None }, flags)
    }

    /// Returns the raw word.
    pub const fn bits(self) -> u16 {
        self.0
    }

    /// Returns the two wire bytes, little endian.
    pub const fn to_le_bytes(self) -> [u8; 2] {
        self.0.to_le_bytes()
    }

    /// Returns the flag bits.
    pub const fn flags(self) -> RpcMetaFlags {
        RpcMetaFlags::from_meta(self.0)
    }

    /// Returns `true` if the word is zero, an untyped method.
    pub const fn is_unknown(self) -> bool {
        self.0 == 0
    }

    /// Returns the access of the method.
    pub const fn access(self) -> RpcAccess {
        self.flags().access()
    }

    /// Returns `true` if the value is saved across reboots.
    pub const fn is_persistent(self) -> bool {
        self.flags().is_persistent()
    }

    /// Returns the value type. An untyped word, a capture, or an undefined
    /// encoding is [`RpcValueType::Raw`], and a `u8` with the retired bool
    /// flag is [`RpcValueType::Bool`].
    pub const fn kind(self) -> RpcValueType {
        if self.is_unknown() || self.flags().contains(RpcMetaFlags::CAPTURE) {
            return RpcValueType::Raw { meta: self.0 };
        }
        match RpcValueType::from_low_byte(self.0 as u8) {
            Some(RpcValueType::Int {
                signed: false,
                size: 1,
            }) if self.0 & Self::LEGACY_BOOL != 0 => RpcValueType::Bool,
            Some(kind) => kind,
            None => RpcValueType::Raw { meta: self.0 },
        }
    }

    /// Returns the fixed value size in bytes, or `None` for strings and raw
    /// encodings.
    pub const fn size_bytes(self) -> Option<usize> {
        match self.kind() {
            RpcValueType::Unit => Some(0),
            RpcValueType::Int { size, .. } | RpcValueType::Float { size } => Some(size as usize),
            RpcValueType::Bool => Some(1),
            RpcValueType::Bytes { len: Some(len) } => Some(len.get() as usize),
            RpcValueType::Bytes { len: None }
            | RpcValueType::String { .. }
            | RpcValueType::Raw { .. } => None,
        }
    }
}

impl From<u16> for RpcMeta {
    fn from(bits: u16) -> Self {
        Self::from_bits(bits)
    }
}

impl From<RpcMeta> for u16 {
    fn from(meta: RpcMeta) -> Self {
        meta.bits()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A new request id takes the first two bytes of a payload and leaves the
    /// rest. A payload too short for one is left as it is and refused.
    #[test]
    fn a_request_id_is_replaced_without_moving_anything_else() {
        let id = RpcRequestId::new(0x0504);
        for (payload, replaced) in [(&[1, 2, 3][..], &[4, 5, 3][..]), (&[1], &[1])] {
            let mut payload = payload.to_vec();
            assert_eq!(set_req_id(&mut payload, id), payload.len() >= 2);
            assert_eq!(payload, replaced);
        }
    }

    #[test]
    fn an_answer_is_what_its_packet_type_names() {
        let payload = [1, 2, 3, 4, b'n'];
        let req_id = RpcRequestId::new(0x0201);
        let (code, value, message) = (0x0403, &payload[2..], &payload[4..]);
        let reply = Answer::Reply(Reply { req_id, value });
        #[rustfmt::skip]
        let error = Answer::Error(ErrorReply { req_id, code, message });
        assert_eq!(Answer::parse(PacketType::RPC_REP, &payload), Some(reply));
        assert_eq!(Answer::parse(PacketType::RPC_ERROR, &payload), Some(error));
        assert_eq!(Answer::parse(PacketType::RPC_REQ, &payload), None);
        assert_eq!((reply.req_id(), error.req_id()), (req_id, req_id));
    }

    #[test]
    fn every_error_keeps_its_code() {
        for code in 0..=u16::MAX {
            assert_eq!(u16::from(RpcError::from(code)), code);
        }
    }

    /// The word of each kind of value a host may read, with the size of the
    /// value.
    #[test]
    fn metadata_matches_the_wire_encoding() {
        let uint = |size| RpcValueType::Int {
            signed: false,
            size,
        };
        let bytes = |len| RpcValueType::Bytes {
            len: RpcStringLen::new(len),
        };
        let text = |max_len| RpcValueType::String {
            max_len: RpcStringLen::new(max_len),
        };
        let readable = RpcMetaFlags::READABLE;
        for (bits, kind, size) in [
            (0x8120, uint(2), Some(2)),
            (0x8103, text(0), None),
            (0x81c3, text(12), None),
            (0x81c5, bytes(12), Some(12)),
            (0x8105, bytes(0), None),
            (0x8114, RpcValueType::Bool, Some(1)),
        ] {
            let meta = RpcMeta::from_bits(bits);
            assert_eq!(RpcMeta::typed(kind, readable), meta);
            assert_eq!((meta.kind(), meta.size_bytes()), (kind, size));
            assert_eq!(meta.access(), RpcAccess::ReadOnly);
        }
        // The retired flag makes a bool of a `u8` and is ignored on anything else.
        assert_eq!(RpcMeta::from_bits(0x8b10).kind(), RpcValueType::Bool);
        assert_eq!(RpcMeta::from_bits(0x8b20).kind(), uint(2));

        assert_eq!(RpcMeta::fixed_uint(2, readable).bits(), 0x8120);
        assert_eq!(RpcMeta::string(readable).bits(), 0x8103);
        assert_eq!(RpcMeta::ACTION.bits(), 0x8000);
        assert_eq!(RpcMeta::ANY.bits(), 0);
        assert_eq!(
            RpcMeta::from_bits(0xe114).flags(),
            readable
                | RpcMetaFlags::ANNOUNCED
                | RpcMetaFlags::PRIVILEGED
                | RpcMetaFlags::from_meta(0x8000)
        );
    }
}
