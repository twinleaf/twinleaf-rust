//! What a request finds: the table a device declares, the values its
//! properties read and write, and the capture buffer one of them reads back.
//!
//! Inward come a method name and its argument bytes; outward go a [`Reply`]
//! and the flags word `rpc.hash` covers. Nothing here knows which request is being
//! answered or when: [`crate::device::Device`] decides that.

mod capture;
mod facts;
mod settings;
mod table;

pub use capture::{Capture, Selector, Status};
pub use facts::{
    describe, Columns, Confirm, Edge, End, Facts, GroupFacts, Groups, Named, Range, Relation, Role,
};
pub use settings::{finite, Atomic, Publish, Scalar, Text};
pub use table::{
    hash, hash_with, id, info, list, listed, match_name, name, put, read, Access, Channel, Kind,
    Method, Reply, RpcSpec, Std, REPLY_MAX, STANDARD, UID_SIZE,
};
pub use twinleaf_proto::rpc::RpcError;
