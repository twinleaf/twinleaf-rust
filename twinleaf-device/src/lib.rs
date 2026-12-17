//! What a Twinleaf device does with the packets it receives and the samples it
//! takes, and nothing else: no transport, no allocation, no clock of its own.
//! Every piece is a state machine stepped by whoever owns the wire and the
//! nanosecond — a firmware task, a host tool, or a test — and
//! [twinleaf-proto](https://docs.rs/twinleaf-proto) encodes what crosses it.
//!
//! The map below is the order to read the modules in.
//!
//! - [`device`] — the one machine that answers a request: the device, its
//!   settings, and the [`Actions`](device::Actions) a platform is to perform.
//! - [`control`] — the actor around it: what each request, worker outcome and tick leaves to
//!   the platform, and the replies only it writes.
//! - [`declare`] — the macros a board declares its groups of entries with.
//! - [`rpc`] — what a request finds: the standard table and its `rpc.hash`,
//!   the [`Scalar`](rpc::Scalar) values behind properties, and capture.
//! - [`data`] — what a stream carries: its definition, its segment ring, the
//!   sample packets it sends, and the `dev.metadata` records describing it.
//! - [`sync`] — the reference timeline: pulse tracking, the oscillator servo,
//!   and the acquisition scheduler, free of any counter peripheral.
//! - [`timeline`](mod@timeline) — when each point of a shot happens: time in timer clocks,
//!   the clauses deriving one period from another, and the solver placing
//!   each point on its raster.
//! - [`hub`] — the child-facing half: routing, presence, and the table of
//!   requests still waiting for an answer.
//! - [`storage`] — what outlives a boot: the configuration image and the
//!   firmware upload cursor.
//! - [`egress`] — what a device keeps for the hosts on its ports and the
//!   order each port sends it in.
//! - [`host`] — the ports as one sans-IO host a driver feeds with what its
//!   links did.
//! - `sim`, with the `sim` feature — a host platform that runs a device to
//!   the lane rules on a clock it is handed, for tools and tests.
//!
//! # Channels
//!
//! A device emits what it knows through five channels, and no other:
//!
//! | Channel | Audience | What it is |
//! |---|---|---|
//! | Setting, a [`plan!`] request | users, apps | host-configured, read-write, announced on every change, may persist |
//! | Report, a [`report!`] | users, apps | state with a latest value, announced on change as [`refresh`](declare::Readout::refresh) moves it, never periodic |
//! | [Stream](data) | users, apps | anything sampled on the device clock |
//! | Log | users, developers | one packet per occurrence, rate-limited |
//! | Diagnostic, a [`diagnostics!`] probe | developers | read when asked, always privileged, never announced, not a stable interface |
//!
//! Would an app user want to see it? If not, it is a diagnostic. If so, what
//! is configured is a setting, state a report, what is sampled over time a
//! stream, and an occurrence a log. A plan's view is a report a host
//! writes through the setting it is computed from. The standard table also
//! holds protocol and actions; [`rpc::Channel`] classifies every entry of it.

#![cfg_attr(not(any(test, feature = "sim")), no_std)]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![warn(rustdoc::all)]

pub mod control;
pub mod declare;
pub mod device;
pub mod rpc;

pub mod data;
pub mod sync;
pub mod timeline;

pub mod egress;
pub mod host;
pub mod hub;
pub mod storage;

#[cfg(any(test, feature = "sim"))]
pub mod sim;

pub use declare::{plan, settings};
pub use device::Device;

extern crate self as twinleaf_device;

/// Where a device's packets go.
pub trait Sink {
    /// Send one complete packet.
    fn send(&mut self, packet: &[u8]);
}

/// Drops every packet.
impl Sink for () {
    fn send(&mut self, _: &[u8]) {}
}

impl<S: Sink + ?Sized> Sink for &mut S {
    fn send(&mut self, packet: &[u8]) {
        (**self).send(packet);
    }
}
