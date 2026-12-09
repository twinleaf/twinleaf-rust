//! What a setting's value is: how it is encoded as its RPC reads and writes it, and where a
//! task's signal of it comes from and goes to.

use core::sync::atomic::{
    AtomicBool, AtomicI16, AtomicI32, AtomicU16, AtomicU32, AtomicU8, Ordering,
};

use twinleaf_proto::rpc::RpcError;

use crate::rpc::{self, put, Range, Reply};

/// A value a setting holds, encoded as its RPC reads and writes it.
pub trait Scalar: Copy + PartialEq + Send + Sync + 'static {
    /// The kind of value the table declares for it.
    const KIND: rpc::Kind;

    /// Decode the argument of a write.
    fn decode(args: &[u8]) -> Result<Self, RpcError>;

    /// Append the value as the RPC replies it.
    fn encode(self, out: &mut Reply) -> Result<(), RpcError>;

    /// Whether `range` holds the value. A value that is no number is held by every range.
    fn within(self, range: &Range) -> bool {
        let _ = range;
        true
    }

    /// Whether `other` is the value it holds; a number is the same as an equal one or its own
    /// bits, so a NaN stays the same NaN.
    fn same(self, other: Self) -> bool {
        self == other
    }
}

macro_rules! number {
    ($($type:ty => $variant:ident $holds:ident $wide:ty,)*) => {$(
        impl Scalar for $type {
            const KIND: rpc::Kind = rpc::Kind::$variant(core::mem::size_of::<$type>() as u16);

            fn decode(args: &[u8]) -> Result<Self, RpcError> {
                let bytes = args.try_into().map_err(|_| RpcError::ArgsSize)?;
                Ok(Self::from_le_bytes(bytes))
            }

            fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
                put(out, &self.to_le_bytes())
            }

            fn within(self, range: &Range) -> bool {
                range.$holds(self as $wide)
            }

            fn same(self, other: Self) -> bool {
                self == other || self.to_le_bytes() == other.to_le_bytes()
            }
        }
    )*};
}

number! {
    u8 => Uint holds_int i64,
    u16 => Uint holds_int i64,
    u32 => Uint holds_int i64,
    i16 => Int holds_int i64,
    i32 => Int holds_int i64,
    f32 => Float holds_float f64,
    f64 => Float holds_float f64,
}

/// A short string a setting holds, at most `N - 1` bytes, since the NUL that
/// ends them is one of the `N`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Text<const N: usize> {
    bytes: [u8; N],
    len: usize,
}

impl<const N: usize> Default for Text<N> {
    fn default() -> Self {
        Self {
            bytes: [0; N],
            len: 0,
        }
    }
}

impl<const N: usize> Text<N> {
    /// The bytes it holds, which a write cut at the first NUL.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

/// A string too long for the cell leaves it empty, which no write can match.
impl<const N: usize> From<&str> for Text<N> {
    fn from(value: &str) -> Self {
        Self::decode(value.as_bytes()).unwrap_or_default()
    }
}

impl<const N: usize> Scalar for Text<N> {
    const KIND: rpc::Kind = rpc::Kind::String;

    fn decode(args: &[u8]) -> Result<Self, RpcError> {
        let len = args
            .iter()
            .position(|&byte| byte == 0)
            .unwrap_or(args.len());
        if len >= N {
            return Err(RpcError::ArgsSize);
        }
        let mut text = Self::default();
        text.bytes[..len].copy_from_slice(&args[..len]);
        text.len = len;
        Ok(text)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        put(out, self.as_bytes())
    }
}

/// A reason the device names, such as a held conflict's, which a host only reads.
impl Scalar for &'static str {
    const KIND: rpc::Kind = rpc::Kind::String;

    fn decode(_: &[u8]) -> Result<Self, RpcError> {
        Err(RpcError::ReadOnly)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        put(out, self.as_bytes())
    }
}

/// A flag, one byte on the wire like every other libtio bool.
impl Scalar for bool {
    const KIND: rpc::Kind = rpc::Kind::Bool;

    fn decode(args: &[u8]) -> Result<Self, RpcError> {
        Ok(u8::decode(args)? != 0)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        u8::from(self).encode(out)
    }
}

/// A setting check that rejects NaN as [`RpcError::Invalid`] and infinity as [`RpcError::Range`].
pub fn finite(value: f32) -> Result<f32, RpcError> {
    if value.is_nan() {
        return Err(RpcError::Invalid);
    }
    if value.is_infinite() {
        return Err(RpcError::Range);
    }
    Ok(value)
}

/// Where a setting hands each value it takes, for the tasks that read it.
pub trait Publish<T>: Sync {
    /// Take `value` as what the setting now holds.
    fn publish(&self, value: T);
}

/// An atomic a task moves and a probe reads; a setting may publish into one.
pub trait Atomic<T>: Sync {
    /// The value it holds.
    fn load(&self) -> T;
}

macro_rules! atomic {
    ($($atomic:ty => $type:ty,)*) => {$(
        impl Atomic<$type> for $atomic {
            fn load(&self) -> $type {
                <$atomic>::load(self, Ordering::Relaxed)
            }
        }

        impl Publish<$type> for $atomic {
            fn publish(&self, value: $type) {
                self.store(value, Ordering::Relaxed)
            }
        }
    )*};
}

atomic! {
    AtomicBool => bool,
    AtomicU8 => u8,
    AtomicU16 => u16,
    AtomicU32 => u32,
    AtomicI16 => i16,
    AtomicI32 => i32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_that_is_not_a_number_is_refused() {
        assert_eq!(finite(f32::NAN), Err(RpcError::Invalid));
        assert_eq!(finite(f32::INFINITY), Err(RpcError::Range));
        assert_eq!(finite(-0.5), Ok(-0.5));
    }

    #[test]
    fn a_text_cell_holds_as_much_as_it_is_given() {
        let held = |args: &[u8]| Text::<16>::decode(args).map(|text| text.as_bytes().to_vec());
        assert_eq!(
            Text::<16>::from("test-password").as_bytes(),
            b"test-password"
        );
        assert_eq!(
            held(b"opensesame\0\0"),
            Ok(b"opensesame".to_vec()),
            "a write is cut at the first NUL"
        );
        assert_eq!(held(&[b'x'; 15]), Ok(vec![b'x'; 15]));
        assert_eq!(
            held(&[b'x'; 16]),
            Err(RpcError::ArgsSize),
            "a cell of sixteen holds fifteen bytes and the NUL that ends them"
        );
        assert_eq!(
            Text::<16>::from("a string too long for the cell").as_bytes(),
            b""
        );
    }
}
