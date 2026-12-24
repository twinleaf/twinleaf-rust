//! Calling a device's RPCs from the host.
//!
//! An RPC can be called in two ways, depending on what is known at compile
//! time.
//!
//! - (**Typed**) The RPC's name and Rust types are known.
//!     - [`RpcArgs`] encodes the arguments.
//!     - [`RpcReply`] decodes the reply, for scalars, strings, byte vectors,
//!       and tuples of those.
//!     - [`rpc`](crate::device::Device::rpc), [`get`](crate::device::Device::get),
//!       and [`action`](crate::device::Device::action) are typed calls.
//! - (**Dynamic**) The RPC is learned from the device.
//!     - [`RpcRegistry`] reads the device's table into [`RpcDescriptor`]s.
//!       Each holds what the device states of its entry, which is its
//!       [`RpcKind`], unit, [`RpcRange`], value names, [`RpcMarks`] and
//!       [`RpcRelation`]. The registry holds the device's [`RpcGroup`]s and
//!       the edges between entries too.
//!     - [`RpcMeta`] gives the type an RPC carries and whether it can be read
//!       or written.
//!     - [`RpcValueTypeExt`] encodes and decodes an owned [`RpcValue`] of that
//!       type.
//!     - Interactive tools and GUIs use this way.
//!
//! A device announces every change to a setting or report, numbered by
//! `settings.version`. [`Device::settings`](crate::device::Device::settings)
//! holds the announced values, kept by those numbers and the heartbeat's,
//! and read again whenever one was missed. [`STANDARD`] and [`Channel`] say
//! what each standard entry is for, from the same table the device crate
//! answers.
//!
//! Either way, [`submit`](crate::device::Device::submit) issues a call and
//! returns a [`PendingReply`] to block on or await. [`pipelined`] keeps a
//! window of them in flight. Every failure is a [`CallError`], and a device's
//! refusal carries its [`RpcErrorPayload`].
//! [`call_each`](crate::device::DeviceTree::call_each) makes one call of
//! several devices, all or none, and says each device's [`Outcome`].
//!
//! [`RpcMeta`], [`RpcValueType`], [`RpcAccess`], [`RpcStringLen`], and
//! [`RpcMetaFlags`] are the protocol's own definitions, re-exported from
//! [`proto::rpc`](crate::proto::rpc). The wire layout of requests, replies,
//! and errors is documented there.

pub(crate) mod cache;
mod error;
#[cfg(feature = "json")]
mod info;
mod outcome;
mod registry;
mod reply;
#[cfg(feature = "json")]
mod sentences;
mod value;

#[doc(no_inline)]
pub use crate::proto::description::{Kind as RpcKind, Marks as RpcMarks, Range as RpcRange};
#[doc(no_inline)]
pub use crate::proto::rpc::{RpcAccess, RpcMeta, RpcMetaFlags, RpcStringLen, RpcValueType};
#[doc(inline)]
pub use crate::tio::rpc::{RpcArgs, RpcDecodeError, RpcReply, RpcReplyFixedSize};
#[cfg(feature = "test-util")]
#[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
pub use cache::Scratch;
pub use error::{CallError, RpcErrorPayload};
#[cfg(feature = "json")]
pub use info::RpcInfo;
pub(crate) use outcome::plan;
pub use outcome::{Outcome, Refusal};
pub use registry::{
    RpcDescriptor, RpcEnd, RpcGroup, RpcRegistry, RpcRegistryError, RpcRelation, RpcTarget,
};
pub use reply::{pipelined, PendingReply, ReplyFuture, READ_WINDOW};
pub(crate) use reply::{Next, ReadWindow};
#[cfg(feature = "json")]
#[cfg_attr(docsrs, doc(cfg(feature = "json")))]
pub use sentences::{Listing, Sentences};
#[doc(no_inline)]
pub use twinleaf_device::rpc::{Channel, Std, STANDARD};
pub use value::{RpcMetaExt, RpcValue, RpcValueDecodeError, RpcValueEncodeError, RpcValueTypeExt};
