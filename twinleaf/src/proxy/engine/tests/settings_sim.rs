//! A deterministic simulation of a `twinleaf-device` board behind faulty
//! links and the hosts caching its settings, which checks every
//! [`SettingsCache`] against a written spec.
//!
//! Time is simulated. Each host waits on its calls as a state machine and
//! handles its events one at a time, as the engine's tracker does. It takes
//! a snapshot only when its cache asks for one. It loads the registry at its
//! first event, and again when a heartbeat of another session comes, as the
//! engine takes that for a restart, or its link reconnects to a device that
//! rebooted, keeping the events queued meanwhile for the cache the load
//! builds. After a load
//! that fails it drops its events for `RELOAD_DELAY` and loads again at the
//! first event after. The cache's own [`Snapshot`] is a state machine the
//! world polls as each read is answered or times out. The world sends each
//! read the moment the snapshot asks for it, so the snapshot's window of
//! reads in flight slides as in the engine, and once the snapshot ends the
//! reads still in flight are let go.
//!
//! The spec comes from the docs of [`SettingsCache`], [`CacheAction`] and
//! their methods, the docs of the engine's trackers, and the device's docs of
//! its channels, and not from the cache's code. Each law names its kind, its
//! source and a wrong implementation it rules out, and each failure names
//! the law it broke. A failure marked as the model's is a fault of the
//! simulation or the device, not of the cache, and one marked as the
//! harness's is a quiet period that never ended.
//!
//! # Observations
//!
//! What each host's cache says through [`SettingsCache::version`],
//! [`SettingsCache::values`] and [`SettingsCache::get`] after every event
//! and snapshot, the [`CacheAction`] each [`SettingsCache::observe`]
//! returns, and the outcome of each snapshot with the calls it submitted, in
//! order. On the device side, every announcement it writes, and at the end
//! of each quiet period every cacheable value and the counter, read past
//! the links.
//!
//! # The model
//!
//! For each session of the device, the cacheable values it held after each
//! announcement, by position. The device raises its counter by one on every
//! announcement, as the doc of `SETTINGS_VERSION` says, so position `i` of a
//! session is the count `i` past the count it booted at. The model compares
//! positions and never compares counts across a wrap. The cacheable entries
//! are the standard table's settings and reports, which the device's
//! `Channel` docs say a host caches, and the board's settings and reports
//! but the privileged one.
//!
//! Every packet a host receives carries, beside it in the simulation, the
//! session the device was in when it sent the packet and its position then.
//! For each host the model keeps what its cache claims. That is a position
//! of the session it read its registry in, or nothing, or unknown once the
//! cache was handed what another session announced, which no cache can tell
//! apart. A snapshot sets the claim from the counts it read. An announcement
//! of the cache's session one past the last it heard joins the commit after
//! the claim, and moves the claim to it if it ends that commit. One at or
//! behind the last it heard leaves the claim, and one further on drops it to
//! nothing. A heartbeat ahead of the claim drops it too. A commit ends at an
//! announcement with `ENDS`. A heartbeat of another session drops it until
//! the host reads the registry again.
//!
//! # Laws
//!
//! 1. Only cacheable entries, invariant. A cache never holds an entry outside
//!    the cacheable set. Source, the doc of [`SettingsCache`], "every
//!    readable, announced entry that is neither a capture nor privileged".
//!    Rules out holding every announced name, such as the privileged
//!    `test.secret`.
//! 2. Snapshot reads, postcondition. A snapshot that succeeds reads the
//!    counter, then every cacheable entry, then the counter again. Between
//!    two reads of the counter it reads every cacheable entry, each
//!    once, and again only when its read timed out, with at most three
//!    reads of one entry. It reads them all and the counter again while the
//!    last two counts differ, giving up only after more than one try. It
//!    claims the first count of its last pair. A cache that caches nothing reads nothing.
//!    Source, the doc of [`Snapshot`], "until both reads
//!    agree. If they never do, the last read is kept at the first version"
//!    and "A read that times out is asked again", the doc of `ReadWindow`,
//!    "A read is asked at most three times", and the doc of
//!    `SNAPSHOT_ATTEMPTS`. Rules out a snapshot that skips the second read,
//!    claims the second count, reads a privileged entry, reads again once
//!    the counts agree, reads again an entry whose read was answered, or
//!    reads an entry a fourth time.
//! 3. The claim, model based. After every event and snapshot, a cache whose
//!    claim the model knows claims exactly the count at the model's position,
//!    or claims no count and holds nothing. Each [`SettingsCache::observe`]
//!    returns [`CacheAction::Keep`] while the claim stays, waits on its
//!    commit or moves on,
//!    [`CacheAction::Snapshot`] when an announcement past a gap or a
//!    heartbeat ahead drops it, [`CacheAction::Snapshot`] again for every
//!    numbered announcement and every heartbeat of its session with the count
//!    while it claims nothing. A heartbeat of another session reaches no
//!    cache. Its host drops the cache and claims nothing until it has loaded
//!    the registry again. Source, the doc of [`SettingsCache`], "kept by the
//!    numbered announcements after it", "An announcement numbered at or
//!    before the last one applied is already held and changes nothing",
//!    "One numbered past the next, or a heartbeat ahead of the last one
//!    applied, drops every value until the next snapshot" and "While it
//!    waits for a snapshot, every numbered announcement and every heartbeat
//!    that carries the count asks for one", the docs of
//!    [`CacheAction`], and the doc of the engine's `take_snapshot`, where a
//!    cache whose snapshot failed is left "to ask for another at the next
//!    heartbeat".
//!    Rules out an announcement applied past a gap, a heartbeat ahead
//!    ignored, a duplicate that drops the values, a drop that says keep, a
//!    cache that never asks again after a failed snapshot, and counts
//!    compared without the wrap.
//! 4. Values at the claim, model based. A cache that claims position `p` of
//!    its session holds, for every cacheable entry, what the device held at
//!    `p`. After a snapshot whose counts never agreed, it may hold what the
//!    device held at any position from `p` to the last count the snapshot
//!    read. Source, the doc of [`SettingsCache`], "exactly as the device
//!    announced them", and the doc of [`Snapshot`], "the
//!    last read is kept at the first version, and the announcements between
//!    the two, still to be observed, bring it up to date". Rules out an
//!    announcement's value stored under another entry, or a snapshot that
//!    keeps values read before the count moved.
//! 5. Legacy firmware, invariant. A cache of a device without
//!    `settings.version` holds nothing. Source, the doc of [`SettingsCache`],
//!    "is never cached". Rules out caching what an unnumbered announcement
//!    says.
//! 6. Quiet, completeness. A quiet period is one in which nothing moves and
//!    no link loses, duplicates or holds back a packet, and every packet
//!    comes after those sent before it. It ends once the device has beaten
//!    since its last request, no packet is in flight, and every host waits on
//!    nothing, has nothing queued, owes no load and holds a cache at the
//!    device's count or one that caches nothing. Then every cache claims the
//!    device's count and holds exactly its cacheable values, or, under law
//!    5, holds nothing. A quiet period still open after `QUIET_LIMIT` is
//!    checked all the same, so a cache stuck short of the device fails this
//!    law. Source, the doc of [`SettingsCache`], "at most one heartbeat old",
//!    and the doc of [`CacheAction::Keep`], "as exact as the events so far
//!    show". Rules out a cache that never snapshots or always holds nothing,
//!    which passes laws 1 to 5.
//! 7. Own write, a completeness check on the model. A host's write is
//!    answered, and the events queued ahead of the reply are in. Let `w` be
//!    the device's position when it sent the reply. If the cache claims a
//!    position at or past `w`, and the device held the written value at
//!    every position from `w` to the end of the cache's window of law 4, the
//!    cache holds the written value. Given laws 3 and 4 a cache cannot break
//!    it alone. It fails when the model loses track of what the cache was
//!    handed, or when the device's reply and its announcement disagree. A
//!    claim short of `w` is allowed, as a value is "at most one heartbeat
//!    old" in the doc of [`SettingsCache`], but never on links that lose
//!    nothing and keep order, which deliver the announcements ahead of the
//!    reply sent after them. The floors of [`Class::OwnHeld`],
//!    [`Class::OwnHeldFaulty`] and [`Class::OwnOrdered`] make sure the cases
//!    reach it. Rules out a model whose claims drift from the device.
//! 8. A failed snapshot, postcondition. Every snapshot starts from a cache
//!    that claims and holds nothing, which the world checks, as a new cache
//!    holds nothing and one that asks for a snapshot has dropped its values
//!    under law 3. A snapshot that ends at an error, a timeout among them,
//!    leaves the cache so, and law 3 keeps it so until a snapshot succeeds.
//!    What a timed out write did reaches the cache through its announcement
//!    or the next snapshot, under laws 3, 4 and 6. Source, the doc of
//!    [`SettingsCache::version`], "`None` while the cache waits for a
//!    snapshot", the doc of [`SettingsCache`], "read in one snapshot", and
//!    the doc of the engine's `take_snapshot`, which "logs why it failed and
//!    leaves the cache to ask for another at the next heartbeat". Rules
//!    out a snapshot that keeps what it read before the error, or claims the
//!    count it read first.
//! 9. Whole commits, invariant. A cache whose claim the model knows claims a
//!    position at which a commit ended, so under law 4 it holds no part of
//!    one, whatever the links lose. Source, the doc of [`SettingsCache`],
//!    "each commit's applied together at the one that ends it". Rules out a
//!    cache that applies each announcement as it comes.
//!
//! # Generator obligations
//!
//! Every case is valid by construction. Hosts and ports are taken modulo
//! their counts and no op has a precondition, so a shrunk case stays valid.
//! Each case draws how its links lose, duplicate, delay, reorder and hold
//! back packets past the timeout, and its firmware, legacy or wrapping or
//! neither. Each op carries its own seed, which every random choice draws
//! from until the next op. Shrinking away one op keeps the seeds of the
//! others, though the ops after it move earlier, as each op's time counts
//! from the one before. On links that reorder, the device stays off longer
//! than any packet takes, so no packet of one session arrives after the
//! next began. Wrapping firmware boots each session at most eight
//! announcements short of the wrap, after it loads its stored settings, so
//! caches apply announcements across it.
//!
//! The classes counted are those of [`Class`]. With
//! `TWINLEAF_SETTINGS_CLASSES` set, [`exercise`] prints each class's total
//! and the share of cases that reached it. The default run draws from a
//! fixed seed, so its floors are met or missed the same way every time. A
//! run of at least [`FLOOR_CASES`] cases fails when a class falls short of
//! its floor, which covers the reloads, the wraps, the replies that come
//! after their call timed out, the snapshots that fail at one, the own
//! writes of law 7, and the commits held whole and cut short. It fails too when the checks that skip laws 3 and 4 for
//! an unknown claim number more than one in ten of the checks of law 4.
//!
//! # Exclusions
//!
//! - A packet of one session that arrives after the next session began, on a
//!   link that reorders. Announcements carry no session, so no cache can
//!   tell them apart, and a TCP link closes at a reboot.
//! - A link that does not reconnect when the device reboots, as a serial
//!   link may not. Every link here reconnects, so its hosts load the
//!   registry again behind the old session's packets. Without that, a host
//!   whose load spans the reboot keeps the old session's announcements
//!   queued for a cache read in the new one, which applies those numbered
//!   next after its snapshot. It then claims a count ahead of the device
//!   and holds values the new session never had, and every heartbeat after
//!   is behind it, so it stays so until the device counts past it.
//! - The time a host takes to catch up, which the engine does not bound. A
//!   host takes at most one snapshot for each event it was handed past the
//!   count its snapshot read, which after a reboot may be every event the old
//!   session left queued, and while snapshots fail every heartbeat asks for
//!   another. A quiet period waits for the hosts however long that takes, up
//!   to `QUIET_LIMIT`.
//! - A reply that comes after its call timed out. The world routes replies
//!   by request id and lets a late one go before any cache sees it, as the
//!   RPC layer does, so the late fault exercises the timeouts and the
//!   announcements of writes done anyway, not the routing.
//! - Captures, as the board declares none.
//! - How many times a snapshot tries before it gives up, which the unit tests
//!   of `settings.rs` pin.
//! - A cache that caches nothing never asks for a reload, so a firmware
//!   update that adds `settings.version` waits for the host to reconnect.
//!   Each case runs one firmware.
//!
//! # Examples that stay
//!
//! The unit tests of `settings.rs`, which pin the reads of one snapshot, a
//! refused read, a counter that never settles, the wrap of a heartbeat and
//! a device that is never read.

use crate::proto::heartbeat::Heartbeat;
use crate::proto::packet::{Packet as WirePacket, PacketType, PacketView};
use crate::proto::rpc::{self as wire, Method, Request, RpcError};
use crate::proto::settings::Setting as Announcement;
use crate::proto::{DeviceRoute, RpcRequestId, SessionId};
use crate::proxy::engine::settings::{self, CacheAction, DeviceEvent, SettingsCache};
use crate::proxy::engine::settings::{Snapshot, Ticket};
use crate::session::rpc::{CallError, RpcDescriptor, RpcErrorPayload, RpcRegistry};
use crate::session::SettingChange;
use crate::tio::packet::Payload;
use crate::tio::rpc::RpcReply;
use crate::tio::Packet;
use proptest::prelude::*;
use proptest::test_runner::{RngSeed, TestRunner};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::OnceLock;
use twinleaf_device::declare::{Board as _, Counted, Probe, Readout, Sample, Value};
use twinleaf_device::device::{Entries, FlashOp, Identity, Restart};
use twinleaf_device::egress;
use twinleaf_device::host::{Holder, Host, Input, Outgoing, Output, Owned};
use twinleaf_device::rpc::{
    self as table, finite, Access, Channel, RpcSpec, Scalar, Std, STANDARD,
};
use twinleaf_device::sim::DEPTH;
use twinleaf_device::storage::conf;

const MS: u64 = 1_000_000;

/// How long a host waits for a reply.
const TIMEOUT: u64 = 250 * MS;

/// How long a host waits after a failed load of the registry before it loads
/// again, as the engine's `RELOAD_DELAY` says.
const RELOAD_DELAY: u64 = 5_000 * MS;

/// The longest a quiet period may last before the harness gives up on the
/// hosts catching up. A quiet period ends once they have, and this guards
/// the harness only.
const QUIET_LIMIT: u64 = 300_000 * MS;

const PASSWORD: &str = "sim";

/// The counter a snapshot reads before and after the values.
const COUNTER: &str = "settings.version";

/// The variable that has [`exercise`] print its class counts.
const CLASSES: &str = "TWINLEAF_SETTINGS_CLASSES";

/// Values a float setting is written with, a negative zero, a NaN and an
/// infinity among them.
const FLOATS: [f32; 7] = [0.0, -0.0, 1.5, -2.25, f32::NAN, f32::INFINITY, 1e-40];

/// The port the model reads the device through, which no link carries.
const TAP: usize = 2;

/// The device on its host, with a port for each link and the tap.
type Hosted =
    Host<Sim, Owned<Box<[u8]>, { TAP + 1 }, DEPTH, { egress::LEAF_ORIGINS }>, { TAP + 1 }>;

twinleaf_device::plan! {
    /// The board's own settings, with a clamp, a check and a privilege, and an action that moves them.
    struct Board {
        /// The gain, held at a hundred or less.
        request gain as "test.gain": u8 = 10, checked(|gain| Ok(gain.min(100))), persistent;
        /// The offset, a number.
        request offset as "test.offset": f32 = 0.0, checked(finite), persistent;
        /// The mode.
        request mode as "test.mode": bool = false;
        /// A developer's value.
        request secret as "test.secret": u8 = 0, privileged;
        /// Puts every setting back.
        action zero as "test.zero" resets;
    }
}

/// What the board measures, and what its two reports last showed of it.
#[derive(Default)]
struct Measured {
    measured: (u8, i16),
    shown: (u8, i16),
}

/// A report of `T` called `name`.
fn report<T: Scalar>(name: &'static str) -> RpcSpec {
    RpcSpec::prop(name, T::KIND, Access::READ).announced()
}

impl Readout for Measured {
    fn read(&self, visit: &mut dyn FnMut(RpcSpec, &dyn Value)) {
        visit(report::<u8>("test.level"), &self.shown.0);
        visit(report::<i16>("test.temp"), &self.shown.1);
    }

    fn sample(&mut self, which: Sample<'_>, moved: &mut dyn FnMut(&'static str)) {
        let (shown, picks) = (self.shown, |name| which.picks(name, false));
        self.shown.0 = if picks("test.level") {
            self.measured.0
        } else {
            shown.0
        };
        self.shown.1 = if picks("test.temp") {
            self.measured.1
        } else {
            shown.1
        };
        [
            (shown.0 != self.shown.0, "test.level"),
            (shown.1 != self.shown.1, "test.temp"),
        ]
        .into_iter()
        .filter(|(changed, _)| *changed)
        .for_each(|(_, name)| moved(name));
    }
}

impl Counted for Measured {
    const ENTRIES: usize = 2;
}

twinleaf_device::plan! {
    /// A range whose rule refuses a write that crosses its ends.
    struct Range {
        /// The low end.
        request lo as "test.lo": u16 = 0;
        /// The high end.
        request hi as "test.hi": u16 = 100;
        ordered = (lo <= hi).then_some(()).ok_or("test.lo is above test.hi")?;
    }
}

twinleaf_device::settings! {
    /// The board, what it measures and a diagnostic, then its range.
    struct Sim {
        board: Board = Board::new(),
        measured: Measured = Measured::default(),
        probe: Probe<u8> = Probe::new("test.probe", || 7),
        range: Range = Range::new(),
    }
}

/// The standard table and the board's entries.
fn table() -> &'static [RpcSpec] {
    static TABLE: OnceLock<Vec<RpcSpec>> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut specs = STANDARD.to_vec();
        Sim::new().specs(&mut |spec| specs.push(spec));
        specs
    })
}

/// A device powered on at `now` in `session`, on rings of a board's sizes, the tap held.
fn power_on(identity: Identity, session: SessionId, settings: Sim, now: u64) -> Hosted {
    let ring = |capacity| vec![0; capacity].into_boxed_slice();
    let buffers = Owned::new(
        ring(egress::CONTROL_CAPACITY),
        ring(egress::LOG_CAPACITY),
        ring(egress::DATA_FLOOR),
    );
    let mut host = Host::new(
        identity,
        session,
        table(),
        settings,
        PASSWORD,
        now,
        &(),
        buffers,
    );
    let (port, listening) = (TAP, false);
    host.handle(Input::Connected { port, listening }, now, &());
    host
}

/// Does what the host asks of its platform, the flash and the acquisition
/// at once, until it waits, or returns false once it resets.
fn run_host(host: &mut Hosted, now: u64, stored: &mut Option<Entries>) -> bool {
    let mut buf = [0u8; WirePacket::MAX_SIZE];
    loop {
        let input = match host.poll(now, &(), &mut buf) {
            Output::Load => Input::Loaded {
                image: stored.as_deref().ok_or(RpcError::State),
                hours: Ok(0),
                restart: Restart::Power,
            },
            Output::Confirm | Output::Lifetime(_) => Input::Flashed(Ok(&[])),
            Output::Flash(FlashOp::ConfSave(image)) => {
                conf::merge(stored.get_or_insert_default(), &image)
                    .expect("the board's settings fit");
                Input::Flashed(Ok(&[]))
            }
            Output::Flash(FlashOp::ConfLoad) => {
                Input::Flashed(stored.as_deref().ok_or(RpcError::State))
            }
            Output::Flash(FlashOp::ConfReset) => {
                *stored = None;
                Input::Flashed(Ok(&[]))
            }
            Output::Flash(FlashOp::Upload(_) | FlashOp::Upgrade | FlashOp::Abort) => {
                Input::Flashed(Err(RpcError::State))
            }
            Output::Acquire(_) => Input::Acquired(Ok(())),
            Output::Withdraw => Input::Withdrawn { unserved: false },
            Output::Call { port, id, .. } => {
                let result = Err(RpcError::NotFound);
                Input::Answered { port, id, result }
            }
            Output::Route { port, .. } => Input::Refund(port),
            Output::LogLevel(_) => continue,
            Output::Reset => return false,
            Output::Idle => return true,
        };
        host.handle(input, now, &());
    }
}

/// What `port` hands its link until it waits, each flush done at once.
fn transmit(host: &mut Hosted, now: u64, port: usize) -> Vec<Vec<u8>> {
    let mut buf = [0u8; WirePacket::MAX_SIZE];
    let mut sent = Vec::new();
    loop {
        let input = match host.poll_port(port, &mut buf) {
            Outgoing::Transmit { len, .. } => {
                sent.push(buf[..len].to_vec());
                Input::Room(port)
            }
            Outgoing::Flush => Input::Flushed(port),
            Outgoing::Discontinuity => panic!("a leaf's ring marks every loss of its own"),
            Outgoing::Idle => return sent,
        };
        host.handle(input, now, &());
    }
}

/// The entries a host caches. They are the standard table's settings and
/// reports, which [`Channel`] says a host caches, and the board's settings
/// and reports that a session without privilege may read.
fn cacheable() -> &'static BTreeSet<&'static str> {
    static CACHEABLE: OnceLock<BTreeSet<&'static str>> = OnceLock::new();
    CACHEABLE.get_or_init(|| {
        let mut names: BTreeSet<&'static str> = STANDARD
            .iter()
            .enumerate()
            .filter(|(index, _)| {
                Std::at(*index)
                    .is_some_and(|std| matches!(std.channel(), Channel::Setting | Channel::Report))
            })
            .map(|(_, spec)| spec.name)
            .collect();
        Sim::new().specs(&mut |spec| match spec.method {
            table::Method::Prop if !spec.access.is_privileged() => {
                names.insert(spec.name);
            }
            table::Method::Prop | table::Method::Action | table::Method::Std => {}
        });
        names
    })
}

/// A call a host makes.
#[derive(Debug, Clone, Copy)]
enum Target {
    Loglevel,
    Autostart,
    SyncDelay,
    Gain,
    Lo,
    Hi,
    Offset,
    Mode,
    Secret,
    Level,
    Zero,
    Start,
    Stop,
    Unlock,
    Lock,
    Save,
    Reboot,
}

impl Target {
    /// The RPC and argument of this call, from one byte of choice.
    fn call(self, pick: u8) -> (&'static str, Vec<u8>) {
        let float = FLOATS[usize::from(pick) % FLOATS.len()]
            .to_le_bytes()
            .to_vec();
        match self {
            Target::Loglevel => ("dev.loglevel", vec![pick % 8]),
            Target::Autostart => ("dev.autostart", vec![pick]),
            Target::SyncDelay => ("sync.delay", float),
            Target::Gain => ("test.gain", vec![pick]),
            Target::Lo => ("test.lo", u16::from(pick).to_le_bytes().to_vec()),
            Target::Hi => ("test.hi", u16::from(pick).to_le_bytes().to_vec()),
            Target::Offset => ("test.offset", float),
            Target::Mode => ("test.mode", vec![pick % 3]),
            Target::Secret => ("test.secret", vec![pick]),
            Target::Level => ("test.level", vec![pick]),
            Target::Zero => ("test.zero", Vec::new()),
            Target::Start => ("dev.start", Vec::new()),
            Target::Stop => ("dev.stop", Vec::new()),
            Target::Unlock => ("dev.priv", PASSWORD.as_bytes().to_vec()),
            Target::Lock => ("dev.priv.lock", Vec::new()),
            Target::Save => ("dev.conf.save", Vec::new()),
            Target::Reboot => ("dev.reboot", Vec::new()),
        }
    }
}

/// One thing that happens to the system.
#[derive(Debug, Clone)]
enum Op {
    /// A host calls once.
    Call {
        client: u8,
        target: Target,
        pick: u8,
    },
    /// A host sends a burst of writes without waiting, as a slider does.
    Slider {
        client: u8,
        target: Target,
        picks: Vec<u8>,
    },
    /// Two hosts call the same entry at the same instant.
    Race { target: Target, picks: (u8, u8) },
    /// What the board measures moves.
    Measure { level: u8, temp: i16 },
    /// The device loses power and comes back.
    PowerCycle,
    /// Nothing moves and no link loses a packet, after which every cache is exact.
    Quiet,
}

/// An op, how long after the one before it comes, and the seed of every
/// random choice until the next.
#[derive(Debug, Clone)]
struct Step {
    gap_ms: u64,
    seed: u64,
    op: Op,
}

/// How each link mistreats packets.
#[derive(Debug, Clone)]
struct Faults {
    /// Packets dropped, per mille.
    drop: u32,
    /// Packets duplicated, per mille.
    duplicate: u32,
    /// Whether a packet may overtake one sent before it.
    reorder: bool,
    delay_ms: u64,
    jitter_ms: u64,
    /// Packets held back past the timeout, per mille.
    late: u32,
}

impl Faults {
    /// The longest a packet takes along a link.
    fn longest(&self) -> u64 {
        let late = match self.late {
            0 => 0,
            _ => TIMEOUT + TIMEOUT / 2,
        };
        (self.delay_ms + self.jitter_ms) * MS + late
    }

    /// Whether the links lose nothing and keep order.
    fn ordered(&self) -> bool {
        self.drop == 0 && !self.reorder
    }
}

/// What the firmware puts on the wire.
#[derive(Debug, Clone)]
enum Firmware {
    /// This crate's, each session's sequence starting a few short of wrapping if `wrap`.
    Current { wrap: bool },
    /// Shipped firmware, which lacks `settings.version` and numbers nothing.
    C,
}

#[derive(Debug, Clone)]
struct Case {
    /// The seed of the device's sessions and of the choices before the
    /// first op.
    seed: u64,
    ports: usize,
    clients: Vec<usize>,
    faults: Faults,
    firmware: Firmware,
    steps: Vec<Step>,
}

/// What a run counts, each class with the least total 1000 cases reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    /// A packet a link lost.
    Dropped,
    /// A packet a link held back past the timeout.
    Late,
    /// A reply that came after its call timed out.
    LateReply,
    /// A reply to a snapshot's read that came after the read timed out.
    LateRead,
    /// A snapshot that succeeded.
    Snapshot,
    /// A snapshot that read the counter more than twice.
    Retried,
    /// A snapshot that gave up while its counts still differed.
    GaveUp,
    /// A snapshot that ended at an error.
    Failed,
    /// A snapshot that ended at a timeout.
    TimedOut,
    /// A read of a snapshot asked again after it timed out.
    Reasked,
    /// A host that read the registry again and built a new cache.
    Reload,
    /// A cache that applied an announcement across the wrap of the count.
    Wrap,
    /// A cache dropped by an announcement past a gap.
    Gap,
    /// An announcement a cache held for the one that ends its commit.
    Held,
    /// A commit a cache heard in part and dropped, at a gap, a heartbeat ahead or a reconnect.
    Cut,
    /// A cache dropped by a heartbeat ahead of it.
    Behind,
    /// A cache dropped by a heartbeat of another session.
    Foreign,
    /// A cache handed what another session announced.
    Unknown,
    /// A check that skips laws 3 and 4, as the cache's claim is unknown.
    Skipped,
    /// A check of law 4.
    Exact,
    /// The end of a quiet period.
    Quiet,
    /// An own write law 7 holds strictly.
    OwnHeld,
    /// The same, on links that lose or reorder packets.
    OwnHeldFaulty,
    /// An own write the device changed again before the cache's window.
    OwnOverwritten,
    /// An own write ahead of the cache's claim, on links that lose or reorder.
    OwnShort,
    /// An own write on links that lose nothing and keep order, where law 7
    /// allows no shortfall.
    OwnOrdered,
    /// An own write answered while the cache claims nothing.
    OwnNothing,
}

impl Class {
    const ALL: [Class; 27] = [
        Class::Dropped,
        Class::Late,
        Class::LateReply,
        Class::LateRead,
        Class::Snapshot,
        Class::Retried,
        Class::GaveUp,
        Class::Failed,
        Class::TimedOut,
        Class::Reasked,
        Class::Reload,
        Class::Wrap,
        Class::Gap,
        Class::Held,
        Class::Cut,
        Class::Behind,
        Class::Foreign,
        Class::Unknown,
        Class::Skipped,
        Class::Exact,
        Class::Quiet,
        Class::OwnHeld,
        Class::OwnHeldFaulty,
        Class::OwnOverwritten,
        Class::OwnShort,
        Class::OwnOrdered,
        Class::OwnNothing,
    ];

    /// The least total 1000 cases reach. Each is about three tenths of the
    /// least that 2000 cases reached under ten random seeds. The classes at
    /// zero are counted to be seen, and no law needs them.
    fn floor(self) -> u64 {
        match self {
            Class::Dropped => 3_900,
            Class::Late => 650,
            Class::LateReply => 1_100,
            Class::LateRead => 740,
            Class::Snapshot => 4_200,
            Class::Retried => 580,
            Class::GaveUp => 20,
            Class::Failed => 490,
            Class::TimedOut => 490,
            Class::Reasked => 2_700,
            Class::Reload => 3_400,
            Class::Wrap => 130,
            Class::Gap => 220,
            Class::Held => 690,
            Class::Cut => 40,
            Class::Behind => 57,
            Class::Foreign => 480,
            Class::Unknown => 0,
            Class::Skipped => 0,
            Class::Exact => 24_000,
            Class::Quiet => 1_200,
            Class::OwnHeld => 1_000,
            Class::OwnHeldFaulty => 640,
            Class::OwnOverwritten => 0,
            Class::OwnShort => 170,
            Class::OwnOrdered => 310,
            Class::OwnNothing => 0,
        }
    }
}

/// How often a run reached each [`Class`].
#[derive(Debug, Default, Clone, Copy)]
struct Stats([u64; Class::ALL.len()]);

impl Stats {
    fn bump(&mut self, class: Class) {
        self.0[class as usize] += 1;
    }

    fn get(&self, class: Class) -> u64 {
        self.0[class as usize]
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    fn chance(&mut self, per_mille: u32) -> bool {
        self.below(1000) < u64::from(per_mille)
    }
}

/// Every value a session's cacheable entries held, by position.
struct Oracle {
    /// The count the session booted at, as it goes on the wire.
    first: u32,
    /// The first position whose values are known, where the first read
    /// after the boot found them. The load's announcements and the reports
    /// that read refreshed came before it.
    known: usize,
    /// The values at each position from `known` on.
    states: Vec<BTreeMap<String, Vec<u8>>>,
    /// Whether a commit ends at each position from `known` on, as a host reads where one ends.
    ended: Vec<bool>,
}

impl Oracle {
    /// The position of the wire count `count`, if the session reached it.
    fn position(&self, count: u32) -> Option<usize> {
        let position = count.wrapping_sub(self.first) as usize;
        (position <= self.latest()).then_some(position)
    }

    /// The wire count at `position`.
    fn count(&self, position: usize) -> u32 {
        self.first.wrapping_add(position as u32)
    }

    fn latest(&self) -> usize {
        self.known + self.states.len() - 1
    }

    /// The values at `position`, which no law asks for before `known`, as
    /// every claim and every reply comes after the first read.
    fn state(&self, position: usize) -> &BTreeMap<String, Vec<u8>> {
        &self.states[position - self.known]
    }

    /// Whether a commit ends at `position`, which no law asks for before `known`.
    fn ended(&self, position: usize) -> bool {
        self.ended[position - self.known]
    }

    /// The values at each position from `from` to `to`.
    fn window(&self, from: usize, to: usize) -> &[BTreeMap<String, Vec<u8>>] {
        &self.states[from - self.known..=to - self.known]
    }
}

/// The session the device was in when it sent a packet, and its position
/// once it had announced everything the input that wrote the packet moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    session: SessionId,
    position: usize,
}

/// What law 3 says a cache claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Claim {
    /// The count at this position of the session its registry was read in,
    /// with this many announcements heard after it of a commit not yet ended.
    At(usize, usize),
    /// No count and no value.
    Nothing,
    /// Whatever the cache could not tell from another session's announcement.
    Unknown,
}

/// One host connection and its cache.
struct Client {
    port: usize,
    cache: Option<SettingsCache>,
    /// The session the registry behind the cache was read in.
    session: Option<SessionId>,
    /// Whether the host owes a load of the registry, as the engine's tracker
    /// does at its first event, at a new session and after a failed load.
    reload: bool,
    /// When the wait after a failed load ends. Until then the host drops its
    /// events, and it loads again at the first event after.
    reload_at: Option<u64>,
    inbox: VecDeque<(DeviceEvent, Stamp)>,
    /// What it waits on. A host does nothing else meanwhile.
    calling: Option<Calling>,
    /// Counts calls, so a timeout meant for an earlier one is ignored.
    generation: u64,
    ops: VecDeque<Op>,
    /// What the cache claims.
    claim: Claim,
    /// The last count the last snapshot read, the end of the window its
    /// values were read in.
    settled: Option<u32>,
    rebuilt: u64,
}

/// What a host waits on.
enum Calling {
    /// Calls sent at once, the answers so far, and what the host does once
    /// every one is in or their timeout comes.
    Calls {
        ids: Vec<u16>,
        answers: BTreeMap<u16, Answer>,
        then: Then,
    },
    /// A snapshot, whose reads each wait on their own timeout.
    Snapshot(Box<Snapshotting>),
}

/// A call's reply, how many events were queued ahead of it, and the stamp
/// of the packet that brought it.
struct Answer {
    reply: Result<Vec<u8>, CallError>,
    queued: usize,
    stamp: Option<Stamp>,
}

enum Then {
    Writes(Vec<&'static str>),
    Registry,
}

/// One read a snapshot made, the count it read if it read the counter, the
/// session that answered, and whether its reply was a timeout.
struct Read {
    name: String,
    count: Option<u32>,
    session: Option<SessionId>,
    timed_out: bool,
}

/// The two counts of each try of a snapshot that read `reads`, in the order
/// submitted, or `None` where the reads break law 2. The snapshot reads the
/// counter, then each try reads every cacheable entry and the counter, its
/// counts the one before it and its own. Between two counter reads each
/// cacheable entry is answered exactly once, after at most two reads of it
/// that timed out, and nothing else is read.
fn snapshot_tries(reads: &[Read]) -> Option<Vec<(u32, u32)>> {
    let (first, mut rest) = reads.split_first()?;
    let mut count = (first.name == COUNTER && !first.timed_out)
        .then_some(first.count)
        .flatten()?;
    let mut pairs = Vec::new();
    while !rest.is_empty() {
        let end = rest.iter().position(|read| read.name == COUNTER)?;
        let (between, last) = (&rest[..end], &rest[end]);
        rest = &rest[end + 1..];
        let mut asks: BTreeMap<&str, Vec<bool>> = BTreeMap::new();
        for read in between {
            asks.entry(read.name.as_str())
                .or_default()
                .push(read.timed_out);
        }
        let whole = !last.timed_out
            && asks.keys().copied().eq(cacheable().iter().copied())
            && asks.values().all(|timed_out| {
                let (answered, before) = timed_out.split_last().expect("a read at least");
                !answered && before.len() <= 2 && before.iter().all(|timed_out| *timed_out)
            });
        if !whole {
            return None;
        }
        let after = last.count?;
        pairs.push((count, after));
        count = after;
    }
    (!pairs.is_empty()).then_some(pairs)
}

/// A read a snapshot has in flight, its place in the order submitted, and
/// the ticket its answer goes back with.
struct Flight {
    id: u16,
    index: usize,
    name: String,
    ticket: Ticket,
}

/// A [`Snapshot`] of a host's cache, which the world polls whenever one of
/// its reads is answered or times out. The snapshot keeps its window of
/// reads in flight, as it does in the engine, and the world sends each read
/// the moment it is asked for. Once the snapshot ends, the reads still in
/// flight are let go.
struct Snapshotting {
    /// The cache, handed back once the snapshot ends.
    cache: SettingsCache,
    snapshot: Snapshot,
    /// The reads sent and not answered.
    flights: Vec<Flight>,
    /// How many reads were sent.
    sent: usize,
    /// The reads answered, each with its place in the order submitted.
    reads: Vec<(usize, Read)>,
}

type Taken = (SettingsCache, Result<(), CallError>);

enum Wake {
    Timeout(usize, u64),
    ReadTimeout(usize, u16),
    Tick,
    Boot,
    ToDevice(usize, Vec<u8>),
    ToHost(usize, Vec<u8>, Stamp),
    /// The port's link reconnects to the device, which has rebooted.
    Reconnect(usize, Stamp),
    Op(Op, u64),
}

/// What law 3 says follows one event.
struct Expected {
    claim: Claim,
    action: Option<CacheAction>,
    class: Option<Class>,
}

struct World<'c> {
    case: &'c Case,
    now: u64,
    rng: Rng,
    queue: BTreeMap<(u64, u64), Wake>,
    order: u64,
    host: Hosted,
    boots: u32,
    offset: u32,
    stored: Option<Entries>,
    oracles: BTreeMap<SessionId, Oracle>,
    off: bool,
    tick_at: u64,
    /// When each port's link, down and up, is next clear, for links that keep order.
    clear: Vec<[u64; 2]>,
    quiet_until: u64,
    /// Whether the device has beaten, and so refreshed its reports, since
    /// the quiet period began and since the last request it took, so it has
    /// announced every report that moved.
    refreshed: bool,
    routes: BTreeMap<u16, usize>,
    /// The calls that timed out, each saying whether a snapshot made it.
    timed_out: BTreeMap<u16, bool>,
    next_id: u16,
    clients: Vec<Client>,
    failure: Option<String>,
    trace: VecDeque<String>,
    stats: Stats,
}

#[derive(Debug, Clone, Copy)]
enum Direction {
    Down,
    Up(Stamp),
}

impl<'c> World<'c> {
    fn new(case: &'c Case) -> World<'c> {
        let identity = Identity::new("sim", "Simulated device", "SIM0001", "sim-fw")
            .expect("the identity fits");
        let clients = case
            .clients
            .iter()
            .map(|&port| Client {
                port: port % case.ports,
                cache: None,
                session: None,
                reload: true,
                reload_at: None,
                inbox: VecDeque::new(),
                calling: None,
                generation: 0,
                ops: VecDeque::new(),
                claim: Claim::Nothing,
                settled: None,
                rebuilt: 0,
            })
            .collect();
        let mut world = World {
            case,
            now: 0,
            rng: Rng(case.seed),
            queue: BTreeMap::new(),
            order: 0,
            host: power_on(identity, SessionId::new(0), Sim::new(), 0),
            boots: 0,
            offset: 0,
            stored: None,
            oracles: BTreeMap::new(),
            off: true,
            tick_at: 0,
            clear: vec![[0; 2]; case.ports],
            quiet_until: 0,
            refreshed: false,
            routes: BTreeMap::new(),
            timed_out: BTreeMap::new(),
            next_id: 0,
            clients,
            failure: None,
            trace: VecDeque::new(),
            stats: Stats::default(),
        };
        world.boot();
        world
    }

    fn note(&mut self, line: String) {
        if self.trace.len() == 400 {
            self.trace.pop_front();
        }
        self.trace
            .push_back(format!("{:>9.3} ms  {line}", self.now as f64 / MS as f64));
    }

    fn fail(&mut self, violation: String) {
        if self.failure.is_none() {
            let trace: Vec<&str> = self.trace.iter().map(String::as_str).collect();
            self.failure = Some(format!(
                "{violation}\nat {} ms\nlast events:\n{}",
                self.now / MS,
                trace.join("\n")
            ));
        }
    }

    fn schedule(&mut self, at: u64, wake: Wake) {
        self.order += 1;
        self.queue.insert((at, self.order), wake);
    }

    /// The oracle of `session`.
    fn oracle(&self, session: SessionId) -> Option<&Oracle> {
        self.oracles.get(&session)
    }

    /// The oracle of the session the device runs.
    fn current(&self) -> &Oracle {
        self.oracle(self.host.device().session)
            .expect("the device booted into a session with an oracle")
    }

    /// Whether the hosts' caches cache, as they do of firmware with the counter.
    fn live(&self) -> bool {
        matches!(self.case.firmware, Firmware::Current { .. })
    }

    /// Where the device stands now.
    fn stamp(&self) -> Stamp {
        Stamp {
            session: self.host.device().session,
            position: self.current().latest(),
        }
    }

    /// Runs the world until nothing is left before `deadline`.
    fn run_until(&mut self, deadline: u64) {
        while self.failure.is_none() {
            let Some(entry) = self.queue.first_entry() else {
                break;
            };
            if entry.key().0 > deadline {
                break;
            }
            let ((at, _), wake) = entry.remove_entry();
            self.now = at;
            self.dispatch(wake);
        }
        self.now = self.now.max(deadline);
    }

    fn dispatch(&mut self, wake: Wake) {
        match wake {
            Wake::Timeout(c, generation) => {
                if self.clients[c].generation == generation {
                    self.finish(c);
                }
            }
            Wake::ReadTimeout(c, id) => {
                let answer = Answer {
                    reply: Err(CallError::Timeout),
                    queued: 0,
                    stamp: None,
                };
                self.read_answered(c, id, answer);
            }
            Wake::Tick => {
                self.drive(None);
            }
            Wake::Boot => self.boot(),
            Wake::ToDevice(port, packet) => self.device_receives(port, &packet),
            Wake::ToHost(port, packet, stamp) => self.proxy_receives(port, &packet, stamp),
            Wake::Reconnect(port, stamp) => self.hand(port, DeviceEvent::NewHash(None), stamp),
            Wake::Op(op, seed) => {
                self.rng = Rng(seed);
                self.op(op);
            }
        }
    }

    /// Sends `packet` along one direction of a port's link, which delays it,
    /// and outside a quiet period may drop, duplicate, hold back or reorder
    /// it. A packet sent during a quiet period comes after every packet sent
    /// before it along the same direction.
    fn send(&mut self, port: usize, direction: Direction, packet: Vec<u8>) {
        let faults = &self.case.faults;
        let faulty = self.now >= self.quiet_until;
        if faulty && self.rng.chance(faults.drop) {
            self.stats.bump(Class::Dropped);
            return;
        }
        let copies = 1 + usize::from(faulty && self.rng.chance(faults.duplicate));
        for _ in 0..copies {
            let mut delay = faults.delay_ms * MS + self.rng.below(faults.jitter_ms * MS + 1);
            if faulty && self.rng.chance(faults.late) {
                delay += TIMEOUT + self.rng.below(TIMEOUT / 2);
                self.stats.bump(Class::Late);
            }
            let lane = usize::from(matches!(direction, Direction::Up(_)));
            let clear = &mut self.clear[port][lane];
            let at = match faults.reorder && faulty {
                true => self.now + delay,
                false => (self.now + delay).max(*clear),
            };
            *clear = (*clear).max(at);
            let wake = match direction {
                Direction::Down => Wake::ToDevice(port, packet.clone()),
                Direction::Up(stamp) => Wake::ToHost(port, packet.clone(), stamp),
            };
            self.schedule(at, wake);
        }
    }

    /// The packet the firmware sends for what the device wrote, its sequence
    /// numbers offset toward a wrap, or left off where the firmware lacks them.
    fn wire(&self, packet: &[u8], version: Option<RpcRequestId>) -> Vec<u8> {
        let Ok((view, _)) = PacketView::parse_prefix(packet) else {
            return packet.to_vec();
        };
        let live = self.live();
        let offset = |seq: u32| seq.wrapping_add(self.offset);
        let mut buf = [0u8; 512];
        let written = match view.header.ptype {
            PacketType::SETTING => Announcement::parse(view.payload).and_then(|setting| {
                Announcement {
                    seq: setting.seq.filter(|_| live).map(offset),
                    ..setting
                }
                .write(&mut buf)
                .ok()
            }),
            PacketType::HEARTBEAT => match Heartbeat::parse(view.payload) {
                Some(Heartbeat::Session { session, settings }) => Heartbeat::Session {
                    session,
                    settings: settings.filter(|_| live).map(offset),
                }
                .write(&mut buf)
                .ok(),
                Some(Heartbeat::Any(_)) | None => None,
            },
            PacketType::RPC_REP => wire::Reply::parse(view.payload)
                .filter(|reply| Some(reply.req_id) == version)
                .and_then(|reply| Some((reply.req_id, u32::decode_reply(reply.value).ok()?)))
                .and_then(|(id, seq)| {
                    wire::write_reply(&mut buf, id, &offset(seq).to_le_bytes()).ok()
                }),
            _ => None,
        };
        written.map_or_else(|| packet.to_vec(), |len| buf[..len].to_vec())
    }

    /// Counts an announcement the tap heard into the oracle of the device's
    /// session, which must see them numbered one after another from the
    /// boot's read on.
    fn record(&mut self, packet: &[u8]) {
        let Some(setting) = PacketView::parse_prefix(packet)
            .ok()
            .and_then(|(view, _)| Announcement::parse(view.payload))
        else {
            return self.fail("(model) an announcement does not parse".into());
        };
        let name = setting.name_str().unwrap_or_default().to_string();
        let seq = setting.seq.map(|seq| seq.wrapping_add(self.offset));
        let Some(oracle) = self.oracles.get_mut(&self.host.device().session) else {
            return;
        };
        let expected = oracle.count(oracle.latest() + 1);
        if seq != Some(expected) {
            return self.fail(format!(
                "(model) {name} was announced as {seq:?}, not {expected}"
            ));
        }
        let mut next = oracle.state(oracle.latest()).clone();
        if cacheable().contains(name.as_str()) {
            next.insert(name.clone(), setting.reply.to_vec());
        }
        oracle.states.push(next);
        oracle.ended.push(setting.ends);
        self.note(format!(
            "device announces #{expected} {name} = {:?}",
            setting.reply
        ));
    }

    /// Reads every cacheable entry and `settings.version` through the tap,
    /// returning the raw count and every value read.
    fn read_all(&mut self) -> (u32, BTreeMap<String, Vec<u8>>) {
        let mut values: BTreeMap<String, Vec<u8>> = (cacheable().iter().copied())
            .chain([COUNTER])
            .filter_map(|name| {
                let request = Packet::rpc_request(name, &[], 0, DeviceRoute::root())
                    .expect("a read fits a packet");
                let packet = request.as_bytes();
                self.host
                    .handle(Input::Received { port: TAP, packet }, self.now, &());
                let reply = self.drive(None)?;
                match Packet::from_slice_prefix(&reply).ok()?.0.payload() {
                    Payload::RpcReply(reply) => Some((name.to_string(), reply.value.to_vec())),
                    _ => None,
                }
            })
            .collect();
        let count = values
            .remove(COUNTER)
            .and_then(|reply| u32::decode_reply(&reply).ok());
        (count.unwrap_or_default(), values)
    }

    /// Brings the device up in a new session, back at its defaults and then
    /// at what it stored. Wrapping firmware starts the session's count at
    /// most eight short of the wrap once the stored settings are loaded.
    fn boot(&mut self) {
        self.boots += 1;
        let session = SessionId::new(self.boots.wrapping_mul(0x9E37_79B9) ^ self.case.seed as u32);
        let settings = Sim {
            measured: core::mem::take(&mut self.host.device_mut().settings_mut().measured),
            ..Sim::new()
        };
        let identity = self.host.device().identity.clone();
        self.host = power_on(identity, session, settings, self.now);
        self.off = false;
        let (count, values) = self.read_all();
        self.offset = match self.case.firmware {
            Firmware::Current { wrap: true } => u32::MAX
                .wrapping_sub(count)
                .wrapping_sub(self.rng.below(8) as u32),
            Firmware::Current { wrap: false } | Firmware::C => 0,
        };
        self.oracles.insert(
            session,
            Oracle {
                first: self.offset,
                known: count as usize,
                states: vec![values],
                ended: vec![true],
            },
        );
        self.note(format!(
            "device boots session {:#x} at #{}, read at #{}",
            session.value(),
            self.offset,
            count.wrapping_add(self.offset)
        ));
        let (stamp, listening) = (self.stamp(), true);
        for port in 0..self.case.ports {
            self.host
                .handle(Input::Connected { port, listening }, self.now, &());
            let clear = &mut self.clear[port][1];
            let at = self.now.max(*clear);
            *clear = at;
            self.schedule(at, Wake::Reconnect(port, stamp));
        }
        self.drive(None);
    }

    /// Turns the device off, for longer than any packet takes on links that
    /// reorder.
    fn power_off(&mut self) {
        self.off = true;
        let faults = &self.case.faults;
        let downtime = match faults.reorder {
            true => faults.longest() + (100 + self.rng.below(400)) * MS,
            false => self.rng.below(400) * MS,
        };
        self.note("device powers off".into());
        self.schedule(self.now + downtime, Wake::Boot);
    }

    /// Runs the host until it waits, counting the tap's announcements into
    /// the oracle and putting what the other ports sent on their links, and
    /// returns the last reply the tap heard.
    fn drive(&mut self, version: Option<RpcRequestId>) -> Option<Vec<u8>> {
        let mut reply = None;
        while !self.off {
            if !run_host(&mut self.host, self.now, &mut self.stored) {
                self.power_off();
                break;
            }
            let held: Vec<usize> = (0..self.case.ports)
                .filter(|&port| self.host.port(port).holder() != Holder::Absent)
                .collect();
            let tapped = transmit(&mut self.host, self.now, TAP);
            let sent: Vec<_> = held
                .into_iter()
                .map(|port| (port, transmit(&mut self.host, self.now, port)))
                .collect();
            if tapped.is_empty() && sent.iter().all(|(_, sent)| sent.is_empty()) {
                break;
            }
            for packet in tapped {
                match PacketView::parse_prefix(&packet).map(|(view, _)| view.header.ptype) {
                    Ok(PacketType::SETTING) => self.record(&packet),
                    Ok(PacketType::HEARTBEAT) => self.refreshed = true,
                    Ok(PacketType::RPC_REP | PacketType::RPC_ERROR) => reply = Some(packet),
                    Ok(_) | Err(_) => {}
                }
            }
            for (port, packets) in sent {
                let stamp = self.stamp();
                for packet in packets {
                    self.send(port, Direction::Up(stamp), self.wire(&packet, version));
                }
            }
        }
        let due = self.host.deadline_ns().filter(|&at| at != self.tick_at);
        if let Some(at) = due {
            self.tick_at = at;
            self.schedule(at, Wake::Tick);
        }
        reply
    }

    fn device_receives(&mut self, port: usize, packet: &[u8]) {
        if self.off {
            return;
        }
        let Ok((view, _)) = PacketView::parse_prefix(packet) else {
            return;
        };
        self.refreshed = false;
        let version = Request::parse(view.payload)
            .filter(|request| request.method == Method::ByName(COUNTER.as_bytes()))
            .map(|request| request.id);
        if let (Some(id), false) = (version, self.live()) {
            let refused = Packet::rpc_error(id.value(), RpcError::NotFound, DeviceRoute::root());
            let stamp = self.stamp();
            return self.send(port, Direction::Up(stamp), refused.as_bytes().to_vec());
        }
        let received = Input::Received { port, packet };
        if !self.host.handle(received, self.now, &()) {
            return self.fail("(model) the device had no room for a request".into());
        }
        self.drive(version);
    }

    /// The proxy end of a port, which hands a reply to the host that asked
    /// and anything else to every host on the port as the event its pump makes.
    fn proxy_receives(&mut self, port: usize, packet: &[u8], stamp: Stamp) {
        let Ok((packet, _)) = Packet::from_slice_prefix(packet) else {
            return;
        };
        let event = match packet.payload() {
            Payload::RpcReply(reply) => {
                return self.answered(reply.req_id.value(), Ok(reply.value.to_vec()), stamp)
            }
            Payload::RpcError(error) => {
                let refused = CallError::DeviceError(RpcErrorPayload::from_wire(error));
                return self.answered(error.req_id.value(), Err(refused), stamp);
            }
            Payload::Heartbeat(beat) => DeviceEvent::Heartbeat {
                session_id: beat.session(),
                settings: beat.settings(),
            },
            Payload::Setting(setting) => match setting.name_str() {
                Some(name) => DeviceEvent::Setting {
                    change: SettingChange::new(
                        name.to_string(),
                        setting.seq,
                        setting.reply.to_vec(),
                        None,
                    ),
                    ends: setting.ends,
                },
                None => return,
            },
            _ => return,
        };
        self.hand(port, event, stamp);
    }

    /// Queues `event` for every host on `port`, as the proxy's pump does.
    fn hand(&mut self, port: usize, event: DeviceEvent, stamp: Stamp) {
        let listening: Vec<usize> = (0..self.clients.len())
            .filter(|&c| self.clients[c].port == port)
            .collect();
        for &c in &listening {
            self.clients[c].inbox.push_back((event.clone(), stamp));
        }
        for c in listening {
            self.serve(c);
        }
    }

    /// Hands a reply to the host that waits on its call. A reply after its
    /// call timed out is let go.
    fn answered(&mut self, id: u16, reply: Result<Vec<u8>, CallError>, stamp: Stamp) {
        let Some(&c) = self.routes.get(&id) else {
            if let Some(read) = self.timed_out.remove(&id) {
                self.stats.bump(Class::LateReply);
                if read {
                    self.stats.bump(Class::LateRead);
                }
                self.note(format!("a reply to call {id} comes after it timed out"));
            }
            return;
        };
        let client = &mut self.clients[c];
        let answer = Answer {
            reply,
            queued: client.inbox.len(),
            stamp: Some(stamp),
        };
        match client.calling.as_mut() {
            Some(Calling::Calls { ids, answers, .. }) => {
                answers.insert(id, answer);
                if ids.iter().all(|id| answers.contains_key(id)) {
                    self.finish(c);
                }
            }
            Some(Calling::Snapshot(_)) => self.read_answered(c, id, answer),
            None => {}
        }
    }

    /// Host `c` sends each of `calls` at once, then waits for every reply or
    /// its timeout before doing `then`.
    /// Puts host `c`'s call of `name` on the wire, returning its request id.
    fn send_call(&mut self, c: usize, name: &str, arg: &[u8]) -> u16 {
        self.next_id = self.next_id.wrapping_add(1);
        let id = self.next_id;
        self.routes.insert(id, c);
        self.timed_out.remove(&id);
        let request = Packet::rpc_request(name, arg, id, DeviceRoute::root())
            .expect("a request fits a packet");
        self.send(
            self.clients[c].port,
            Direction::Down,
            request.as_bytes().to_vec(),
        );
        id
    }

    /// Host `c` sends each of `calls` at once, then waits for every reply or
    /// its timeout before doing `then`.
    fn start_call(&mut self, c: usize, calls: &[(&str, Vec<u8>)], then: Then) {
        let ids = calls
            .iter()
            .map(|(name, arg)| self.send_call(c, name, arg))
            .collect();
        let client = &mut self.clients[c];
        client.generation += 1;
        client.calling = Some(Calling::Calls {
            ids,
            answers: BTreeMap::new(),
            then,
        });
        let timeout = Wake::Timeout(c, client.generation);
        self.schedule(self.now + TIMEOUT, timeout);
    }

    /// Host `c`'s calls are answered or timed out.
    fn finish(&mut self, c: usize) {
        let client = &mut self.clients[c];
        let Some(Calling::Calls {
            ids,
            mut answers,
            then,
        }) = client.calling.take()
        else {
            return;
        };
        client.generation += 1;
        let queued = client.inbox.len();
        let mut taken = Vec::with_capacity(ids.len());
        for id in ids {
            self.routes.remove(&id);
            let answer = answers.remove(&id).unwrap_or_else(|| {
                self.timed_out.insert(id, false);
                Answer {
                    reply: Err(CallError::Timeout),
                    queued,
                    stamp: None,
                }
            });
            taken.push(answer);
        }
        match then {
            Then::Writes(names) => self.wrote(c, &names, taken),
            Then::Registry => self.registry(c, taken),
        }
        self.serve(c);
    }

    /// Host `c` handles what is queued for it while it waits on nothing.
    fn serve(&mut self, c: usize) {
        while self.failure.is_none() && self.clients[c].calling.is_none() {
            if !self.clients[c].inbox.is_empty() {
                self.drain(c, usize::MAX);
            } else if let Some(op) = self.clients[c].ops.pop_front() {
                self.client_op(c, op);
            } else {
                break;
            }
        }
    }

    /// Hands up to `count` queued events to host `c`'s cache one at a time
    /// and does what each asks before the next, as the engine's tracker does.
    /// It snapshots only when the cache asks. It loads the registry with an
    /// event queued and keeps that event for the cache the load builds, and
    /// drops the cache and loads again at once when a heartbeat of another
    /// session comes. After a failed load it drops every event until
    /// [`RELOAD_DELAY`] has passed and loads again at the first event after.
    /// Returns how many events it took.
    fn drain(&mut self, c: usize, count: usize) -> usize {
        let mut taken = 0;
        while taken < count && self.failure.is_none() && self.clients[c].calling.is_none() {
            let client = &self.clients[c];
            if client.reload && client.reload_at.is_none() && !client.inbox.is_empty() {
                self.read_registry(c);
                break;
            }
            let Some((event, stamp)) = self.clients[c].inbox.pop_front() else {
                break;
            };
            taken += 1;
            let foreign = match &event {
                DeviceEvent::Heartbeat {
                    session_id: Some(session),
                    ..
                } => self.clients[c].cache.is_some() && self.clients[c].session != Some(*session),
                _ => false,
            };
            if foreign && self.live() {
                self.stats.bump(Class::Foreign);
            }
            if foreign || matches!(event, DeviceEvent::NewHash(_)) {
                if matches!(self.clients[c].claim, Claim::At(_, 1..)) {
                    self.stats.bump(Class::Cut);
                }
                let client = &mut self.clients[c];
                client.cache = None;
                client.claim = Claim::Nothing;
                client.reload = true;
                client.reload_at = None;
                self.read_registry(c);
                continue;
            }
            if let Some(at) = self.clients[c].reload_at {
                if self.now >= at {
                    self.clients[c].reload_at = None;
                    self.read_registry(c);
                }
                continue;
            }
            let action = self.observe(c, event, stamp);
            if action == CacheAction::Snapshot {
                self.start_snapshot(c);
            }
        }
        taken
    }

    /// What law 3 says host `c`'s cache claims once it takes `event`, which a
    /// packet stamped `stamp` brought, and the action it returns where the
    /// spec fixes one.
    fn expect(&self, c: usize, event: &DeviceEvent, stamp: Stamp) -> Result<Expected, String> {
        let client = &self.clients[c];
        let live = self.live();
        let expected = |claim, action, class| Expected {
            claim,
            action,
            class,
        };
        let position = |count: u32| {
            self.oracle(stamp.session)
                .and_then(|oracle| oracle.position(count))
                .ok_or_else(|| {
                    format!(
                        "(model) session {:#x} never reached #{count}",
                        stamp.session.value()
                    )
                })
        };
        let keep = Some(CacheAction::Keep);
        Ok(match event {
            DeviceEvent::Heartbeat {
                session_id: Some(_),
                settings,
            } => {
                let Some(count) = settings else {
                    return Ok(expected(Claim::Nothing, keep, None));
                };
                match client.claim {
                    Claim::At(p, heard) if position(*count)? > p => expected(
                        Claim::Nothing,
                        Some(CacheAction::Snapshot),
                        Some(if heard > 0 { Class::Cut } else { Class::Behind }),
                    ),
                    Claim::At(p, heard) => expected(Claim::At(p, heard), keep, None),
                    Claim::Nothing if live => {
                        expected(Claim::Nothing, Some(CacheAction::Snapshot), None)
                    }
                    claim => expected(claim, None, None),
                }
            }
            DeviceEvent::Setting {
                change: SettingChange { seq: None, .. },
                ..
            } => expected(Claim::Nothing, keep, None),
            DeviceEvent::Setting {
                change: SettingChange {
                    seq: Some(count), ..
                },
                ends,
            } => match client.claim {
                Claim::At(p, heard) if client.session == Some(stamp.session) => {
                    match position(*count)? {
                        q if q <= p + heard => expected(Claim::At(p, heard), keep, None),
                        q if q == p + heard + 1 && *ends => expected(Claim::At(q, 0), keep, None),
                        q if q == p + heard + 1 => {
                            expected(Claim::At(p, heard + 1), keep, Some(Class::Held))
                        }
                        _ => expected(
                            Claim::Nothing,
                            Some(CacheAction::Snapshot),
                            Some(if heard > 0 { Class::Cut } else { Class::Gap }),
                        ),
                    }
                }
                Claim::At(..) | Claim::Unknown => {
                    expected(Claim::Unknown, None, Some(Class::Unknown))
                }
                Claim::Nothing if live => {
                    expected(Claim::Nothing, Some(CacheAction::Snapshot), None)
                }
                Claim::Nothing => expected(Claim::Nothing, None, None),
            },
            DeviceEvent::Heartbeat {
                session_id: None, ..
            }
            | DeviceEvent::NewHash(_) => expected(client.claim, keep, None),
        })
    }

    /// Hands one event to host `c`'s cache, returning what it asks.
    fn observe(&mut self, c: usize, event: DeviceEvent, stamp: Stamp) -> CacheAction {
        let expected = match self.clients[c].cache.is_some() {
            true => match self.expect(c, &event, stamp) {
                Ok(expected) => Some(expected),
                Err(failure) => {
                    self.fail(failure);
                    return CacheAction::Keep;
                }
            },
            false => None,
        };
        let client = &mut self.clients[c];
        let before = client.cache.as_ref().and_then(SettingsCache::version);
        let action = client
            .cache
            .as_mut()
            .map_or(CacheAction::Keep, |cache| cache.observe(&event));
        let applied = client.cache.as_ref().and_then(SettingsCache::version);
        if let Some(expected) = &expected {
            client.claim = expected.claim;
        }
        if let (Some(before), Some(applied)) = (before, applied) {
            if applied < before {
                self.stats.bump(Class::Wrap);
            }
        }
        let line = match &event {
            DeviceEvent::Heartbeat {
                session_id,
                settings,
            } => format!(
                "heartbeat {:x?} {settings:?}",
                session_id.map(SessionId::value)
            ),
            DeviceEvent::Setting {
                change: SettingChange { name, seq, .. },
                ends,
            } => format!("{name} {seq:?} ends {ends}"),
            DeviceEvent::NewHash(_) => "another event".to_string(),
        };
        self.note(format!(
            "host {c} observes {line}: {action:?}, at {applied:?}"
        ));
        if let Some(expected) = expected {
            if let Some(class) = expected.class {
                self.stats.bump(class);
            }
            if expected.action.is_some_and(|wanted| wanted != action) {
                self.fail(format!(
                    "law 3, host {c} returned {action:?} for {line}, not {:?}",
                    expected.action
                ));
            }
        }
        self.check(c);
        action
    }

    /// Host `c` reads what identifies the device's registry.
    fn read_registry(&mut self, c: usize) {
        let calls = [
            ("dev.name", vec![]),
            ("rpc.hash", vec![]),
            ("dev.session", vec![]),
        ];
        self.start_call(c, &calls, Then::Registry);
    }

    /// Builds a new cache from the registry the replies describe, as a hit
    /// in the registry's disk cache does, and snapshots it. What was queued
    /// meanwhile stays queued for it, as in the engine. A failed load drops
    /// the cache and waits [`RELOAD_DELAY`] before the next.
    fn registry(&mut self, c: usize, answers: Vec<Answer>) {
        let decoded = |reply: &Result<Vec<u8>, CallError>| match reply {
            Ok(reply) => {
                u32::decode_reply(reply).map_err(|error| CallError::InvalidReply(error.into()))
            }
            Err(error) => Err(error.clone()),
        };
        let read = match answers.as_slice() {
            [Answer { reply: Ok(_), .. }, hash, session] => decoded(&hash.reply)
                .and_then(|hash| Ok((hash, decoded(&session.reply)?, session.stamp))),
            [Answer {
                reply: Err(error), ..
            }, _, _] => Err(error.clone()),
            _ => Err(CallError::ResponseLost),
        };
        let (hash, session) = match read {
            Ok((hash, session, stamp)) => {
                let session = SessionId::new(session);
                if stamp.is_some_and(|stamp| stamp.session != session) {
                    return self.fail(format!(
                        "(model) session {:#x} answered dev.session with {:#x}",
                        stamp.map_or(0, |stamp| stamp.session.value()),
                        session.value()
                    ));
                }
                (hash, session)
            }
            Err(error) => {
                let client = &mut self.clients[c];
                client.cache = None;
                client.claim = Claim::Nothing;
                client.reload_at = Some(self.now + RELOAD_DELAY);
                return self.note(format!("host {c} could not read the registry: {error}"));
            }
        };
        let live = self.live();
        let mut registry = RpcRegistry::new(
            table()
                .iter()
                .filter(|spec| live || spec.name != COUNTER)
                .map(|spec| RpcDescriptor::from_meta(spec.metadata(), spec.name.to_string()))
                .collect(),
        );
        registry.hash = Some(hash);
        registry.session = Some(session);
        let client = &mut self.clients[c];
        client.cache = Some(SettingsCache::new(&registry));
        client.session = Some(session);
        client.reload = false;
        client.claim = Claim::Nothing;
        client.settled = None;
        client.rebuilt += 1;
        self.stats.bump(Class::Reload);
        self.note(format!(
            "host {c} reloads in session {:#x}",
            session.value()
        ));
        self.check(c);
        self.start_snapshot(c);
    }

    /// Starts the cache's own snapshot, each of its calls one of host `c`'s.
    fn start_snapshot(&mut self, c: usize) {
        let Some(cache) = self.clients[c].cache.take() else {
            return;
        };
        if cache.version().is_some() || !cache.values().is_empty() {
            let (claimed, held) = (cache.version(), cache.values().len());
            self.fail(format!(
                "law 8, host {c} snapshots a cache that claims {claimed:?} with {held} values"
            ));
        }
        let Some(snapshot) = cache.snapshot() else {
            return self.snapshot_done(c, &[], (cache, Ok(())));
        };
        let snapshotting = Snapshotting {
            cache,
            snapshot,
            flights: Vec::new(),
            sent: 0,
            reads: Vec::new(),
        };
        self.advance_snapshot(c, Box::new(snapshotting));
    }

    /// Hands host `c`'s snapshot the answer to its read `id`, if the read is
    /// still in flight, and lets the snapshot go on. A read that timed out
    /// is counted, so its reply, if it comes, is known to be late.
    fn read_answered(&mut self, c: usize, id: u16, answer: Answer) {
        let in_flight = match &self.clients[c].calling {
            Some(Calling::Snapshot(snapshotting)) => {
                snapshotting.flights.iter().any(|flight| flight.id == id)
            }
            _ => false,
        };
        if !in_flight {
            return;
        }
        let Some(Calling::Snapshot(mut snapshotting)) = self.clients[c].calling.take() else {
            return;
        };
        let at = snapshotting
            .flights
            .iter()
            .position(|flight| flight.id == id)
            .expect("the read is in flight");
        let flight = snapshotting.flights.remove(at);
        self.routes.remove(&id);
        if answer.stamp.is_none() {
            self.timed_out.insert(id, true);
        }
        let count = match flight.name == COUNTER {
            true => answer
                .reply
                .as_deref()
                .ok()
                .and_then(|reply| u32::decode_reply(reply).ok()),
            false => None,
        };
        let read = Read {
            name: flight.name,
            count,
            session: answer.stamp.map(|stamp| stamp.session),
            timed_out: matches!(answer.reply, Err(CallError::Timeout)),
        };
        snapshotting.reads.push((flight.index, read));
        snapshotting.snapshot.answer(flight.ticket, answer.reply);
        self.advance_snapshot(c, snapshotting);
        if self.clients[c].calling.is_none() {
            self.serve(c);
        }
    }

    /// Polls host `c`'s snapshot and sends each read it asks for, each with
    /// its own timeout, until it waits, or takes its outcome once it has
    /// ended and lets the reads still in flight go.
    fn advance_snapshot(&mut self, c: usize, mut snapshotting: Box<Snapshotting>) {
        let taken = loop {
            let (ticket, name) = match snapshotting.snapshot.poll() {
                settings::Step::Read(ticket, name) => (ticket, name),
                settings::Step::Wait => break None,
                settings::Step::Done(taken) => break Some(taken),
            };
            let try_start = snapshotting
                .reads
                .iter()
                .filter(|(_, read)| read.name == COUNTER)
                .map(|(index, _)| *index)
                .max();
            let reasked = name != COUNTER
                && snapshotting.reads.iter().any(|(index, read)| {
                    read.name == name && read.timed_out && Some(*index) > try_start
                });
            if reasked {
                self.stats.bump(Class::Reasked);
            }
            let id = self.send_call(c, &name, &[]);
            self.schedule(self.now + TIMEOUT, Wake::ReadTimeout(c, id));
            snapshotting.flights.push(Flight {
                id,
                index: snapshotting.sent,
                name,
                ticket,
            });
            snapshotting.sent += 1;
        };
        if let Some(taken) = taken {
            for flight in snapshotting.flights.drain(..) {
                self.routes.remove(&flight.id);
            }
            let mut reads = std::mem::take(&mut snapshotting.reads);
            reads.sort_by_key(|(index, _)| *index);
            let reads: Vec<Read> = reads.into_iter().map(|(_, read)| read).collect();
            let mut cache = snapshotting.cache;
            let taken = taken.map(|settled| cache.settle(settled));
            return self.snapshot_done(c, &reads, (cache, taken));
        }
        if snapshotting.flights.is_empty() {
            return self.fail("(model) a snapshot waits on no call".into());
        }
        self.clients[c].calling = Some(Calling::Snapshot(snapshotting));
    }

    /// Hands host `c` its cache back from a snapshot that read `reads` and
    /// ended at `taken`, checking laws 2 and 8.
    fn snapshot_done(&mut self, c: usize, reads: &[Read], (cache, taken): Taken) {
        let client = &mut self.clients[c];
        client.cache = Some(cache);
        client.rebuilt += 1;
        match &taken {
            Ok(()) => {
                self.stats.bump(Class::Snapshot);
                let claim = self.snapshot_claim(c, reads);
                let client = &mut self.clients[c];
                client.claim = claim;
                client.settled = reads.last().and_then(|read| read.count);
            }
            Err(error) => {
                self.stats.bump(Class::Failed);
                if matches!(error, CallError::Timeout) {
                    self.stats.bump(Class::TimedOut);
                }
                client.claim = Claim::Nothing;
                client.settled = None;
                let cache = client.cache.as_ref().expect("the cache was handed back");
                if cache.version().is_some() || !cache.values().is_empty() {
                    let (claimed, held) = (cache.version(), cache.values().len());
                    self.fail(format!(
                        "law 8, host {c}'s snapshot failed at {error}, but it claims {claimed:?} with {held} values"
                    ));
                }
            }
        }
        let claim = self.clients[c].claim;
        self.note(format!("host {c} snapshot {taken:?}, claiming {claim:?}"));
        self.check(c);
    }

    /// What law 2 says a snapshot that succeeded claims, from the reads it
    /// made.
    fn snapshot_claim(&mut self, c: usize, reads: &[Read]) -> Claim {
        let session = self.clients[c].session;
        if !self.live() {
            if !reads.is_empty() {
                self.fail(format!(
                    "law 2, host {c} read {} entries of a device it cannot keep exact",
                    reads.len()
                ));
            }
            return Claim::Nothing;
        }
        let Some(pairs) = snapshot_tries(reads) else {
            let names: Vec<String> = reads
                .iter()
                .map(|read| match read.timed_out {
                    true => format!("{} (timed out)", read.name),
                    false => read.name.clone(),
                })
                .collect();
            self.fail(format!("law 2, host {c}'s snapshot read {names:?}"));
            return Claim::Unknown;
        };
        let (&(before, after), earlier) = pairs.split_last().expect("a pair at least");
        if earlier.iter().any(|(before, after)| before == after) {
            self.fail(format!(
                "law 2, host {c}'s snapshot read again after its counts agreed, {pairs:?}"
            ));
            return Claim::Unknown;
        }
        if !earlier.is_empty() {
            self.stats.bump(Class::Retried);
        }
        if before != after {
            if earlier.is_empty() {
                self.fail(format!(
                    "law 2, host {c}'s snapshot gave up at its first try, {pairs:?}"
                ));
                return Claim::Unknown;
            }
            self.stats.bump(Class::GaveUp);
        }
        let mut answered = reads.iter().filter_map(|read| read.session);
        if answered.any(|answered| Some(answered) != session) {
            return Claim::Unknown;
        }
        match session
            .and_then(|session| self.oracle(session))
            .and_then(|oracle| oracle.position(before))
        {
            Some(position) => Claim::At(position, 0),
            None => {
                self.fail(format!(
                    "law 2, host {c}'s snapshot claims #{before}, which its session never reached"
                ));
                Claim::Unknown
            }
        }
    }

    /// What every cache promises at every moment, laws 1, 3, 4 and 5.
    fn check(&mut self, c: usize) {
        let client = &self.clients[c];
        let Some(cache) = &client.cache else {
            return;
        };
        if client.claim == Claim::Unknown {
            self.stats.bump(Class::Skipped);
        }
        if let Some(name) = cache
            .values()
            .keys()
            .find(|name| !cacheable().contains(name.as_str()))
        {
            return self.fail(format!("law 1, host {c} caches {name}"));
        }
        if !self.live() && !cache.values().is_empty() {
            let names: Vec<&String> = cache.values().keys().collect();
            return self.fail(format!(
                "law 5, host {c} caches {names:?} of legacy firmware"
            ));
        }
        let claimed = cache.version();
        let p = match client.claim {
            Claim::Unknown => return,
            Claim::Nothing if claimed.is_none() && cache.values().is_empty() => return,
            Claim::Nothing => {
                let held = cache.values().len();
                return self.fail(format!(
                    "law 3, host {c} claims {claimed:?} with {held} values, where it holds nothing"
                ));
            }
            Claim::At(p, _) => p,
        };
        let oracle = client
            .session
            .and_then(|session| self.oracle(session))
            .expect("a claim has the oracle of its session");
        let count = oracle.count(p);
        if claimed != Some(count) {
            return self.fail(format!(
                "law 3, host {c} claims {claimed:?}, where it is at #{count}"
            ));
        }
        if !oracle.ended(p) {
            return self.fail(format!("law 9, host {c} claims #{count}, inside a commit"));
        }
        let last = client
            .settled
            .and_then(|settled| oracle.position(settled))
            .map_or(p, |settled| settled.max(p));
        let wrong = cacheable().iter().find(|name| {
            let held = cache.get(name);
            !oracle
                .window(p, last)
                .iter()
                .any(|state| state.get(**name).map(Vec::as_slice) == held)
        });
        if let Some(name) = wrong {
            let held = cache.get(name).map(<[u8]>::to_vec);
            let device = oracle.state(p).get(*name).cloned();
            return self.fail(format!(
                "law 4, host {c} holds {name} = {held:?} at #{count}, where the device held {device:?}"
            ));
        }
        self.stats.bump(Class::Exact);
    }

    /// Runs a quiet period until every host has caught up, then checks law
    /// 6 and lets the faults resume. Past [`QUIET_LIMIT`] it checks law 6
    /// all the same, and fails as the harness's fault if the law holds.
    fn settle(&mut self) {
        while self.failure.is_none() && !self.caught_up() {
            let Some(entry) = self.queue.first_entry() else {
                break;
            };
            if entry.key().0 > self.quiet_until {
                self.quiet_check();
                return self.fail(format!(
                    "(harness) the hosts did not catch up within {} ms of quiet",
                    QUIET_LIMIT / MS
                ));
            }
            let ((at, _), wake) = entry.remove_entry();
            self.now = at;
            self.dispatch(wake);
        }
        if self.failure.is_none() {
            self.quiet_check();
            self.quiet_until = self.now;
        }
    }

    /// Whether the device is up, refreshed and has no packet in flight, and
    /// every host waits on nothing, has nothing queued and owes no load, with
    /// its cache at the device's count or caching nothing.
    fn caught_up(&self) -> bool {
        let moving = self.queue.values().any(|wake| {
            matches!(
                wake,
                Wake::Boot | Wake::ToDevice(..) | Wake::ToHost(..) | Wake::Reconnect(..)
            )
        });
        if self.off || moving || !self.refreshed {
            return false;
        }
        let oracle = self.current();
        let count = oracle.count(oracle.latest());
        self.clients.iter().all(|client| {
            let idle = client.calling.is_none()
                && client.inbox.is_empty()
                && !client.reload
                && client.reload_at.is_none();
            let current = match self.live() {
                true => {
                    client.session == Some(self.host.device().session)
                        && client.cache.as_ref().and_then(SettingsCache::version) == Some(count)
                }
                false => client.cache.is_some(),
            };
            idle && current
        })
    }

    /// The end of a quiet period, by which the device has announced all it
    /// holds and every cache holds exactly that, law 6.
    fn quiet_check(&mut self) {
        self.stats.bump(Class::Quiet);
        if self.off {
            return self.fail("(model) the device is off at the end of a quiet period".into());
        }
        let latest = self.current().latest();
        let (raw, values) = self.read_all();
        if self.current().latest() != latest {
            return self.fail("(model) the device still had a change to announce".into());
        }
        let oracle = self.current();
        let (count, state) = (oracle.count(oracle.latest()), oracle.state(oracle.latest()));
        if raw.wrapping_add(self.offset) != count || *state != values {
            return self.fail(format!(
                "(model) the device holds #{} {values:?}, but announced #{count} {state:?}",
                raw.wrapping_add(self.offset)
            ));
        }
        let nothing = BTreeMap::new();
        let failure = self.clients.iter().enumerate().find_map(|(c, client)| {
            let Some(cache) = client.cache.as_ref().filter(|_| client.calling.is_none()) else {
                return Some(format!("law 6, host {c} has no cache after a quiet period"));
            };
            let (claim, held) = match self.live() {
                true => (Some(count), state),
                false => (None, &nothing),
            };
            (cache.version() != claim || cache.values() != held).then(|| {
                format!(
                    "law 6, host {c} claims {:?} with {:?} after a quiet period, the device #{count} {state:?}",
                    cache.version(),
                    cache.values()
                )
            })
        });
        if let Some(failure) = failure {
            self.fail(failure);
        }
    }

    fn op(&mut self, op: Op) {
        self.note(format!("op {op:?}"));
        let clients = self.clients.len();
        match op {
            Op::Call { client, .. } | Op::Slider { client, .. } => {
                let c = usize::from(client) % clients;
                self.clients[c].ops.push_back(op);
                self.serve(c);
            }
            Op::Race { target, picks } => {
                let (first, second) = (0, 1 % clients);
                self.clients[first].ops.push_back(Op::Call {
                    client: 0,
                    target,
                    pick: picks.0,
                });
                self.clients[second].ops.push_back(Op::Call {
                    client: 1,
                    target,
                    pick: picks.1,
                });
                self.serve(first);
                self.serve(second);
            }
            Op::Measure { level, temp } => {
                self.host.device_mut().settings_mut().measured.measured = (level, temp)
            }
            Op::PowerCycle => {
                if !self.off {
                    self.power_off();
                }
            }
            Op::Quiet => {
                self.quiet_until = self.now + QUIET_LIMIT;
                self.refreshed = false;
                for client in &mut self.clients {
                    client.ops.clear();
                }
            }
        }
    }

    fn client_op(&mut self, c: usize, op: Op) {
        let (target, picks) = match op {
            Op::Call { target, pick, .. } => (target, vec![pick]),
            Op::Slider { target, picks, .. } => (target, picks),
            Op::Race { .. } | Op::Measure { .. } | Op::PowerCycle | Op::Quiet => return,
        };
        let calls: Vec<(&str, Vec<u8>)> = picks.iter().map(|&pick| target.call(pick)).collect();
        let names = calls.iter().map(|(name, _)| *name).collect();
        self.start_call(c, &calls, Then::Writes(names));
    }

    /// Host `c` checks each of its writes against its cache once the events
    /// queued ahead of its reply are in, unless it snapshots meanwhile.
    fn wrote(&mut self, c: usize, names: &[&str], answers: Vec<Answer>) {
        let mut seen = 0;
        for (name, answer) in names.iter().zip(answers) {
            let rebuilt = self.clients[c].rebuilt;
            seen += self.drain(c, answer.queued.saturating_sub(seen));
            let unbroken = self.clients[c].rebuilt == rebuilt && self.clients[c].calling.is_none();
            if let (Ok(reply), Some(stamp), true) = (answer.reply, answer.stamp, unbroken) {
                self.own_write(c, name, &reply, stamp);
            }
        }
    }

    /// Law 7, for host `c`'s write of `reply` to `name`, answered from where
    /// `stamp` says the device stood.
    fn own_write(&mut self, c: usize, name: &str, reply: &[u8], stamp: Stamp) {
        let client = &self.clients[c];
        let Some(cache) = &client.cache else {
            return;
        };
        if !cacheable().contains(name) || !self.live() || client.session != Some(stamp.session) {
            return;
        }
        let oracle = self
            .oracle(stamp.session)
            .expect("every session has an oracle");
        let w = stamp.position;
        if oracle.state(w).get(name).map(Vec::as_slice) != Some(reply) {
            let device = oracle.state(w).get(name).cloned();
            return self.fail(format!(
                "(model) host {c} wrote {name} = {reply:?} at #{}, where the device held {device:?}",
                oracle.count(w)
            ));
        }
        let ordered = self.case.faults.ordered();
        let class = match client.claim {
            Claim::At(p, _) if p >= w => {
                let last = client
                    .settled
                    .and_then(|settled| oracle.position(settled))
                    .map_or(p, |settled| settled.max(p));
                let unchanged = oracle
                    .window(w, last)
                    .iter()
                    .all(|state| state.get(name).map(Vec::as_slice) == Some(reply));
                match (unchanged, cache.get(name) == Some(reply)) {
                    (false, _) => Class::OwnOverwritten,
                    (true, true) => Class::OwnHeld,
                    (true, false) => {
                        let held = cache.get(name).map(<[u8]>::to_vec);
                        return self.fail(format!(
                            "law 7, host {c} wrote {name} = {reply:?} at #{}, but at #{} its cache holds {held:?}",
                            oracle.count(w),
                            oracle.count(p)
                        ));
                    }
                }
            }
            Claim::At(p, _) if ordered => {
                return self.fail(format!(
                    "law 7, host {c} wrote {name} at #{}, but its cache is at #{} on links that keep order",
                    oracle.count(w),
                    oracle.count(p)
                ));
            }
            Claim::At(..) => Class::OwnShort,
            Claim::Nothing => Class::OwnNothing,
            Claim::Unknown => return,
        };
        self.stats.bump(class);
        if class == Class::OwnHeld && !ordered {
            self.stats.bump(Class::OwnHeldFaulty);
        }
        if ordered && matches!(client.claim, Claim::At(..)) {
            self.stats.bump(Class::OwnOrdered);
        }
    }
}

/// Runs one case to its last quiet period, returning what it counted or the
/// first law it broke.
fn run(case: &Case) -> Result<Stats, String> {
    let mut world = World::new(case);
    let mut at = 0;
    let last = Step {
        gap_ms: 0,
        seed: 0,
        op: Op::Quiet,
    };
    for step in case.steps.iter().chain([&last]) {
        at += step.gap_ms * MS;
        world.schedule(at, Wake::Op(step.op.clone(), step.seed));
        if let Op::Quiet = step.op {
            world.run_until(at);
            world.settle();
            at = world.now;
        }
        if world.failure.is_some() {
            break;
        }
    }
    match world.failure {
        Some(failure) => Err(failure),
        None => Ok(world.stats),
    }
}

fn target() -> impl Strategy<Value = Target> {
    prop_oneof![
        1 => Just(Target::Loglevel),
        1 => Just(Target::Autostart),
        1 => Just(Target::SyncDelay),
        3 => Just(Target::Gain),
        2 => Just(Target::Lo),
        2 => Just(Target::Hi),
        2 => Just(Target::Offset),
        1 => Just(Target::Mode),
        1 => Just(Target::Secret),
        1 => Just(Target::Level),
        1 => Just(Target::Zero),
        1 => Just(Target::Start),
        1 => Just(Target::Stop),
        1 => Just(Target::Unlock),
        1 => Just(Target::Lock),
        1 => Just(Target::Save),
        1 => Just(Target::Reboot),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        8 => (any::<u8>(), target(), any::<u8>())
            .prop_map(|(client, target, pick)| Op::Call { client, target, pick }),
        2 => (any::<u8>(), target(), prop::collection::vec(any::<u8>(), 2..8))
            .prop_map(|(client, target, picks)| Op::Slider { client, target, picks }),
        2 => (target(), any::<(u8, u8)>()).prop_map(|(target, picks)| Op::Race { target, picks }),
        4 => (0u8..4, -2i16..2).prop_map(|(level, temp)| Op::Measure { level, temp }),
        1 => Just(Op::PowerCycle),
        1 => Just(Op::Quiet),
    ]
}

fn gap() -> impl Strategy<Value = u64> {
    prop_oneof![Just(0u64), 0u64..50, 0u64..400]
}

fn step() -> impl Strategy<Value = Step> {
    (gap(), any::<u64>(), op()).prop_map(|(gap_ms, seed, op)| Step { gap_ms, seed, op })
}

fn faults() -> impl Strategy<Value = Faults> {
    (
        prop_oneof![Just(0u32), Just(10), Just(50), Just(200)],
        prop_oneof![Just(0u32), Just(20), Just(100)],
        any::<bool>(),
        0u64..10,
        0u64..20,
        prop_oneof![2 => Just(0u32), 1 => Just(5), 1 => Just(30)],
    )
        .prop_map(
            |(drop, duplicate, reorder, delay_ms, jitter_ms, late)| Faults {
                drop,
                duplicate,
                reorder,
                delay_ms,
                jitter_ms,
                late,
            },
        )
}

fn firmware() -> impl Strategy<Value = Firmware> {
    prop_oneof![
        8 => any::<bool>().prop_map(|wrap| Firmware::Current { wrap }),
        1 => Just(Firmware::C),
    ]
}

fn case() -> impl Strategy<Value = Case> {
    (
        any::<u64>(),
        1usize..=2,
        prop::collection::vec(0usize..2, 1..=3),
        faults(),
        firmware(),
        prop::collection::vec(step(), 1..40),
    )
        .prop_map(|(seed, ports, clients, faults, firmware, steps)| Case {
            seed,
            ports,
            clients,
            faults,
            firmware,
            steps,
        })
}

/// The seed the default run draws its cases from, so that its floors are met
/// or missed the same way every time. `PROPTEST_RNG_SEED` replaces it.
const SEED: u64 = 0x5E77_1265;

fn config(cases: u32, seed: Option<u64>) -> ProptestConfig {
    let mut config = ProptestConfig {
        cases,
        source_file: Some(file!()),
        ..ProptestConfig::default()
    };
    if let (Some(seed), None) = (seed, std::env::var_os("PROPTEST_RNG_SEED")) {
        config.rng_seed = RngSeed::Fixed(seed);
    }
    config
}

/// The fewest cases a run holds its classes to their floors at. Below it,
/// [`Class::GaveUp`] and [`Class::Retried`] may fall short by chance.
const FLOOR_CASES: u32 = 2_000;

/// Runs `cases` cases, drawn from `seed` if given, and panics with the
/// minimal failing case and the law it broke. From [`FLOOR_CASES`] cases on,
/// it also panics when a class falls short of its floor, or when the checks
/// that skip laws 3 and 4 for an unknown claim number more than one in ten
/// of the checks of law 4, against at most one in fifteen under ten random
/// seeds. With [`CLASSES`] set, it prints each class's total and the share
/// of cases that reached it.
fn exercise(cases: u32, seed: Option<u64>) {
    let totals = RefCell::new(Stats::default());
    let reached = RefCell::new(Stats::default());
    let outcome = TestRunner::new(config(cases, seed)).run(&case(), |case| {
        let stats = run(&case).map_err(TestCaseError::fail)?;
        let (mut totals, mut reached) = (totals.borrow_mut(), reached.borrow_mut());
        for class in Class::ALL {
            totals.0[class as usize] += stats.get(class);
            reached.0[class as usize] += u64::from(stats.get(class) > 0);
        }
        Ok(())
    });
    let (totals, reached) = (totals.into_inner(), reached.into_inner());
    if std::env::var_os(CLASSES).is_some() {
        for class in Class::ALL {
            eprintln!(
                "{:<16} {:>9} in all, in {:>5.1}% of {cases} cases",
                format!("{class:?}"),
                totals.get(class),
                100.0 * reached.get(class) as f64 / f64::from(cases)
            );
        }
    }
    if let Err(failure) = outcome {
        panic!("{failure}");
    }
    if cases < FLOOR_CASES {
        return;
    }
    let short: Vec<String> = Class::ALL
        .iter()
        .filter(|class| totals.get(**class) < class.floor() * u64::from(cases) / 1000)
        .map(|class| format!("{class:?} {}", totals.get(*class)))
        .collect();
    assert!(
        short.is_empty(),
        "classes short of their floor over {cases} cases: {short:?}"
    );
    let (skipped, checked) = (totals.get(Class::Skipped), totals.get(Class::Exact));
    assert!(
        10 * skipped <= checked,
        "{skipped} checks skipped laws 3 and 4, against {checked} checks of law 4"
    );
}

/// Every cache keeps to the spec through faults, races, reboots and wraps.
#[test]
fn every_cache_keeps_to_the_spec() {
    exercise(2_000, Some(SEED));
}

/// The same at many more cases, as many as `CACHE_SIM_CASES` sets, from a
/// random seed.
#[test]
#[ignore = "long-running; run with --ignored"]
fn every_cache_keeps_to_the_spec_at_length() {
    let cases = std::env::var("CACHE_SIM_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok());
    exercise(cases.unwrap_or(100_000), None);
}

/// A burst of writes whose announcements an overtaken port lost, and that another host's writes
/// then moved, reaches its client keeping the contract, each reply carrying the value its mirror
/// shows by then, never the one written.
#[tokio::test(start_paused = true)]
async fn a_burst_an_overtaken_port_lost_reaches_its_client_keeping_the_contract_and_its_mirror() {
    use super::{following, joined, Engine, Heard, Update};
    use std::sync::Arc;
    use twinleaf_proto::contract::{self, Observed, Sender};

    const CLIENT: u16 = 0xC0DE;
    let burst = CLIENT..CLIENT + DEPTH as u16;
    let (root, identity) = (
        DeviceRoute::root(),
        Identity::new("sim", "", "", "").expect("fits"),
    );
    let mut device = power_on(identity, SessionId::new(1), Sim::new(), 0);
    let listed = [("test.gain", 0xA310), (COUNTER, 0x8140)];
    let (mut engine, mount, outbox, mut asked) = following(&listed, None);
    let ask = |device: &mut Hosted, port, name: &str, value: &[u8], id| {
        let request = Packet::rpc_request(name, value, id, root).expect("fits");
        let packet = request.as_bytes();
        assert!(device.handle(Input::Received { port, packet }, 0, &()));
        assert!(run_host(device, 0, &mut None));
        transmit(device, 0, 1);
        (Sender::Host, packet.to_vec())
    };
    let (mut trace, mut taken) = (Vec::new(), Vec::<Packet>::new());
    let mut pump = |device: &mut Hosted, engine: &mut Engine, trace: &mut Vec<_>| loop {
        let asks: Vec<Packet> = std::iter::from_fn(|| asked.try_recv().ok()).collect();
        for request in &asks {
            let Payload::RpcRequest(read) = request.payload() else {
                panic!("the engine reads, got {:?}", request.payload());
            };
            let Method::ByName(name) = read.method else {
                panic!("the engine reads by name");
            };
            let name = std::str::from_utf8(name).expect("a name");
            ask(device, 0, name, read.args, read.id.value());
        }
        let sent = transmit(device, 0, 0);
        if asks.is_empty() && sent.is_empty() {
            return;
        }
        for packet in sent
            .iter()
            .map(|raw| Packet::from_slice_prefix(raw).expect("a packet").0)
        {
            engine.take_heard(match packet.payload() {
                Payload::RpcReply(reply) if burst.contains(&reply.req_id.value()) => {
                    Heard::Answer(Arc::clone(&mount), packet, Some("test.gain".into()))
                }
                _ => Heard::Packet(packet),
            });
            let step: Vec<Packet> = outbox.take().packets.into();
            let answer = |packet: &&Packet| {
                matches!(
                    packet.payload(),
                    Payload::RpcReply(_) | Payload::RpcError(_)
                )
            };
            let device =
                (step.iter()).filter(|packet| !matches!(packet.payload(), Payload::ProxyRx(_)));
            let (answers, stream): (Vec<_>, Vec<_>) = device.partition(answer);
            let heard = stream.into_iter().chain(answers);
            trace.extend(heard.map(|packet| (Sender::Device, packet.as_bytes().to_vec())));
            taken.extend(step);
        }
    };

    let listening = true;
    for port in [0, 1] {
        device.handle(Input::Connected { port, listening }, 0, &());
    }
    pump(&mut device, &mut engine, &mut trace);
    for (id, gain) in burst.clone().zip(1..) {
        trace.push(ask(&mut device, 0, "test.gain", &[gain], id));
    }
    ask(&mut device, 1, "test.gain", &[50], 1);
    for at in 1..=300u16 {
        let offset = f32::from(at).to_le_bytes();
        ask(&mut device, 1, "test.offset", &offset, 1);
    }
    ask(&mut device, 1, "test.gain", &[60], 1);
    pump(&mut device, &mut engine, &mut trace);
    assert!(
        device.port(0).losses().announcements > 0,
        "the port was overtaken"
    );

    let observed: Vec<Observed<'_>> = (trace.iter())
        .map(|(sender, packet)| Observed {
            arrival_ns: 0,
            route: root,
            sender: *sender,
            packet: PacketView::parse_prefix(packet).expect("a packet").0,
        })
        .collect();
    assert_eq!(contract::check(&observed), []);
    let updates = joined(&taken);
    let replies: Vec<_> = (taken.iter().enumerate())
        .filter_map(|(at, packet)| match packet.payload() {
            Payload::RpcReply(reply) if burst.contains(&reply.req_id.value()) => {
                let shown = (updates.iter().rev())
                    .filter(|(place, _)| *place < at)
                    .find_map(|(_, update)| match update {
                        Update::Settings(_, _, values) => Some(values.get("test.gain").cloned()),
                        _ => None,
                    });
                Some((
                    reply.value.to_vec(),
                    shown.flatten().map(|gain| gain.to_vec()),
                ))
            }
            _ => None,
        })
        .collect();
    assert_eq!(replies, vec![(vec![60], Some(vec![60])); DEPTH]);
}
