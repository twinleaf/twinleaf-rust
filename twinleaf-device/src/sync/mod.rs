//! Clock synchronization and acquisition scheduling, free of any hardware.
//!
//! [`Synchronizer`] is the whole interface and the only thing that advances
//! the reference timeline. A runtime turns its hardware events into these
//! calls and performs the [`Actions`] and each [`Effect`] that come back;
//! nothing here knows about a counter peripheral, an executor, or a clock of its own.
//!
//! The pieces it composes are below it: the wrapping-counter arithmetic, the
//! timeref association, the oscillator servo, and the acquisition scheduler.

mod acquisition;
mod pulse;
#[cfg(test)]
mod tests;

pub use acquisition::{AcquisitionError, AcquisitionState};
pub use pulse::{ticks, PhaseEstimate, PulseConfig, PulseState};

use core::mem::{discriminant, Discriminant};

use twinleaf_proto::log::LogLevel;
use twinleaf_proto::sync::{Clock, ClockAccuracy, Epoch, TimeSource, Timeref, MAX_SERIAL_SIZE};
use twinleaf_proto::SessionId;

use crate::device::SyncRequest;
use acquisition::{AcquisitionMachine, ScheduledEdge};
use pulse::{PulseTracker, SecondEvent};

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// Coherent observations before a new source may replace the active one.
const CONFIRMATIONS: u8 = 3;

/// How long after the second it labels a SYNC packet may still be paired with
/// it. A hub emits within 500 ms of its edge and never replays history.
const REFERENCE_WINDOW_NS: u64 = 900_000_000;

/// The pad byte counts seconds modulo 64.
const SEQUENCE_MASK: u8 = 0x3f;

/// Seconds a child that lost its qualified train refuses a free-running
/// upstream, its packets and the pulses they come with, before following it.
const HOLDOVER_TIMEOUT: u8 = 60;

/// Steps from its root at which an upstream reference is refused. PTP discards
/// 255; a hub chain is a few cables deep, and a stale source counting up one a
/// second around a loop of them is dropped in half a minute rather than four.
const MAX_STEPS_REMOVED: u8 = 32;
/// How long a time source's clock outlives its last label.
const LABEL_TIMEOUT_NS: u64 = 3_000_000_000;

/// The position of `unknown` among the names of `sync.accuracy` and `sync.error`, which
/// follows the classes of IEEE 1588 in the order of their codes.
const UNKNOWN_CLASS: u8 = 18;

/// Work for the runtime after one [`Synchronizer`] call.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Actions {
    /// At least one second event was processed. A catch-up poll still reports
    /// one: historical SYNC packets must not follow their output edges.
    pub second: bool,
    /// Frequency correction for the oscillator, present once per second event
    /// on a board that has an actuator.
    pub correction_ppm: Option<f32>,
    /// The SYNC packet to send to every child, on a device that has children.
    pub announce: Option<Announce>,
    /// A counter value for the outgoing PPS compare, when the anchor moved.
    pub set_edge: Option<u32>,
}

impl Actions {
    /// Nothing to do.
    pub const NONE: Self = Self {
        second: false,
        correction_ppm: None,
        announce: None,
        set_edge: None,
    };
}

/// What the board is to do, handed one at a time by [`Synchronizer::effect`].
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    /// Program the hardware-timed start at this counter value.
    Arm(u32),
    /// Cancel the compare an [`Self::Arm`] programmed; no start is coming.
    Disarm,
    /// The target edge occurred: start every stream, sample zero on this time reference.
    Start(crate::data::Timeref),
    /// Stop or drain the acquisition a [`Self::Start`] began.
    Stop,
    /// A new reference names the same edges; streams relabel from their next
    /// segment without stopping.
    Relabel {
        /// The second the replaced reference gave the edge.
        from: u32,
        /// The new reference of that edge.
        to: crate::data::Timeref,
    },
    /// The status to report, which is no longer what was last reported.
    Status(Status),
    /// Whether streams mark their segments held over, from a new segment on.
    Holdover(bool),
    /// A line for the device log: its level, its text and its data.
    Log(LogLevel, &'static str, Option<u32>),
}

impl Effect {
    fn relabel((from, to): (u32, Reference)) -> Self {
        Self::Relabel {
            from,
            to: to.into(),
        }
    }
}

/// One second's SYNC packet, as the only emitter of them produces it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Announce {
    /// The second just closed, which a child labels its next edge from.
    pub timeref: Reference,
    /// Sequence in bits 0..=5, [`TimeStatus`] in bits 6..=7.
    pub pad: u8,
}

/// What a device says its own time is worth, in the SYNC pad byte.
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeStatus {
    /// A hub that predates the pad byte, 0. It says nothing either way.
    Legacy,
    /// No pulse train has been established, 1.
    FreeRun,
    /// An established pulse train is absent, 2.
    Holdover,
    /// The pulse train is qualified, 3.
    Locked,
}

impl TimeStatus {
    /// The status a pad byte carries.
    pub const fn from_pad(pad: u8) -> Self {
        match pad >> 6 {
            0 => Self::Legacy,
            1 => Self::FreeRun,
            2 => Self::Holdover,
            3..=u8::MAX => Self::Locked,
        }
    }

    /// The two-bit code, which is also what `sync.status` reports.
    pub const fn code(self) -> u8 {
        match self {
            Self::Legacy => 0,
            Self::FreeRun => 1,
            Self::Holdover => 2,
            Self::Locked => 3,
        }
    }

    /// That code shifted into its pad byte field.
    pub const fn bits(self) -> u8 {
        self.code() << 6
    }

    /// The poorer of two statuses, which is what a hub passes on.
    pub const fn worse(self, other: Self) -> Self {
        if other.rank() < self.rank() {
            other
        } else {
            self
        }
    }

    const fn rank(self) -> u8 {
        match self {
            Self::FreeRun => 0,
            Self::Holdover => 1,
            Self::Legacy | Self::Locked => 2,
        }
    }
}

/// Snapshot for a diagnostic RPC or status stream. Deliberately kept out of
/// the SYNC packet: a child only needs the PPS edge and timeref to follow.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Status {
    /// Qualification of the electrical pulse train.
    pub pulse: PulseState,
    /// Qualification of packet-provided time.
    pub reference: ReferenceState,
    /// Where the acquisition stands.
    pub acquisition: AcquisitionState,
    /// The second carried by the most recently processed edge.
    pub active: Reference,
    /// Counter value of the drift-compensated second edge.
    pub counter_edge: Option<u32>,
    /// Bumped when the edge anchor moves, which restarts an active
    /// acquisition; a replaced timeref only relabels it.
    pub generation: u32,
    /// Measured phase, absent while no pulse is closing the second.
    pub phase_error_ns: Option<f32>,
    /// Estimated RMS time error against the pulse train, 1σ, where a root announces
    /// [`PhaseEstimate::accuracy_ns`]; absent while no outside train is established.
    pub time_error_ns: Option<u64>,
    /// Seconds since the last pulse of a train that went away, 0 while pulses arrive.
    pub holdover_seconds: u32,
    /// `None` on a board with no frequency actuator, so a held zero can never
    /// be mistaken for active discipline.
    pub correction_ppm: Option<f32>,
    /// Whether the servo is against its pull limit.
    pub correction_saturated: bool,
    /// What this device's pad byte says its own time is worth, and what
    /// `sync.status` reports.
    pub announced: TimeStatus,
    /// What the last accepted SYNC packet said its time was worth.
    pub upstream: TimeStatus,
    /// Edges the main pulse train rejected.
    pub spurs: u32,
    /// SYNC packets that arrived too late to label an edge.
    pub late_references: u32,
    /// SYNC packets refused for naming this device's own time, come back
    /// around a loop, or a source 32 or more steps away.
    pub refused_references: u32,
    /// Seconds that did not reconcile; see [`Synchronizer::poll`].
    pub divergences: u32,
    /// Staged starts whose target second never arrived.
    pub superseded_plans: u32,
    /// Timestamps that preceded the previous one.
    pub backward_time: u32,
}

impl Status {
    /// What the `sync.*` reports say of it.
    pub fn report(&self) -> TimeReport {
        let clock = self.active.clock;
        TimeReport {
            status: self.announced.code(),
            source: match clock.time_source {
                TimeSource::Unlisted(_) => 0,
                TimeSource::AtomicClock => 1,
                TimeSource::Gnss => 2,
                TimeSource::TerrestrialRadio => 3,
                TimeSource::Ptp => 4,
                TimeSource::Ntp => 5,
                TimeSource::HandSet => 6,
                TimeSource::Other => 7,
                TimeSource::InternalOscillator => 8,
            },
            steps: clock.steps_removed,
            accuracy: class(clock.accuracy),
            error: self
                .time_error_ns
                .map_or(UNKNOWN_CLASS, |ns| class(ClockAccuracy::within_ns(ns))),
            holdover_minutes: self.holdover_seconds / 60,
        }
    }
}

/// The position of `accuracy` among the names of `sync.accuracy`.
fn class(accuracy: ClockAccuracy) -> u8 {
    accuracy
        .code()
        .checked_sub(ClockAccuracy::WITHIN_25_NS.code())
        .filter(|&class| class < UNKNOWN_CLASS)
        .unwrap_or(UNKNOWN_CLASS)
}

/// What a host is told of a device's time, each field as its `sync.*` entry carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeReport {
    /// `sync.status`, a [`TimeStatus::code`].
    pub status: u8,
    /// `sync.source`, what the root of the chain gets its time from, as a position in the
    /// entry's names.
    pub source: u8,
    /// `sync.steps`, the devices between this one and the root, 0 at the root.
    pub steps: u8,
    /// `sync.accuracy`, how far the root's clock may be from true time, as a position in the
    /// entry's names.
    pub accuracy: u8,
    /// `sync.error`, how far this device's second is estimated to be from the pulse it
    /// follows, as a position in the same names.
    pub error: u8,
    /// `sync.holdover`, whole minutes without the pulse it had.
    pub holdover_minutes: u32,
}

impl TimeReport {
    /// What is said before a synchronizer has stated anything.
    pub const UNSTATED: Self = Self {
        status: TimeStatus::Legacy.code(),
        source: 0,
        steps: 0,
        accuracy: UNKNOWN_CLASS,
        error: UNKNOWN_CLASS,
        holdover_minutes: 0,
    };
}

/// A root's accuracy, the bound its source states and its own together, unknown where either is.
fn root_accuracy(source: ClockAccuracy, own_ns: Option<u64>) -> ClockAccuracy {
    match (source.bound_ns(), own_ns) {
        (Some(source), Some(own)) => ClockAccuracy::within_ns(source.saturating_add(own)),
        (None, Some(_)) if source == ClockAccuracy::BEYOND_10_S => source,
        (Some(_) | None, Some(_) | None) => ClockAccuracy::UNKNOWN,
    }
}

/// One wrapping counter period. The math is unitless: the period may be timer
/// clocks, prescaled ticks, or a simulated counter.
#[derive(Debug, Clone, Copy)]
pub struct CounterDomain {
    period: u32,
}

impl CounterDomain {
    /// # Panics
    ///
    /// On a zero period. Build the domain in a `const` item to get a build
    /// failure instead of a runtime one.
    pub const fn new(period: u32) -> Self {
        assert!(period != 0, "counter period must be nonzero");
        Self { period }
    }

    /// Counter values in one second.
    pub const fn period(self) -> u32 {
        self.period
    }

    /// Bring an arbitrary non-negative value into the counter period.
    pub(crate) const fn normalize(self, value: u64) -> u32 {
        (value % self.period as u64) as u32
    }

    /// Shortest signed displacement from `expected` to `observed`, both inside
    /// the period. An exactly half-period ambiguity resolves negative.
    pub(crate) const fn signed_delta(self, observed: u32, expected: u32) -> i64 {
        let period = self.period as i64;
        let mut delta = observed as i64 - expected as i64;
        // Twice the delta against the whole period, so an odd period has no
        // rounded half.
        if 2 * delta >= period {
            delta -= period;
        } else if 2 * delta < -period {
            delta += period;
        }
        delta
    }

    /// Convert counter ticks to nanoseconds without assuming a prescaler.
    pub(crate) fn ticks_to_ns(self, ticks: i64) -> f64 {
        ticks as f64 * (1_000_000_000.0 / self.period as f64)
    }
}

/// Owned form of the source serial carried by a borrowed [`Timeref`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSerial {
    len: u8,
    bytes: [u8; MAX_SERIAL_SIZE],
}

impl SourceSerial {
    /// Truncates rather than rejects: the wire format allows a longer serial
    /// than this field holds, and dropping the packet would lose the timeref.
    pub const fn new(value: &[u8]) -> Self {
        let len = if value.len() > MAX_SERIAL_SIZE {
            MAX_SERIAL_SIZE
        } else {
            value.len()
        };
        let mut bytes = [0; MAX_SERIAL_SIZE];
        let mut i = 0;
        while i < len {
            bytes[i] = value[i];
            i += 1;
        }
        Self {
            len: len as u8,
            bytes,
        }
    }

    /// The serial as it goes back on the wire.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }
}

/// Identity of one timebase instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReferenceIdentity {
    /// Timescale its seconds are counted in.
    pub epoch: Epoch,
    /// Session of the source, so a reboot is a new timebase.
    pub session: SessionId,
    /// Serial of the source.
    pub serial: SourceSerial,
}

impl ReferenceIdentity {
    /// An identity, truncating an oversized serial.
    pub const fn new(epoch: Epoch, session: SessionId, serial: &[u8]) -> Self {
        Self {
            epoch,
            session,
            serial: SourceSerial::new(serial),
        }
    }
}

/// A source identity and the second assigned to one particular edge.
#[derive(Debug, Clone, Copy)]
pub struct Reference {
    /// Whose timebase this is.
    pub identity: ReferenceIdentity,
    /// The second of the edge it names.
    pub second: u32,
    /// Where this device stands relative to the source's root.
    pub clock: Clock,
}

/// Equal when they name the same edge of the same source, by whatever path.
impl PartialEq for Reference {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity && self.second == other.second
    }
}

impl Eq for Reference {}

impl Reference {
    /// The same source, `seconds` later.
    pub const fn advance(self, seconds: u32) -> Self {
        Self {
            second: self.second.wrapping_add(seconds),
            ..self
        }
    }

    /// Borrow this owned reference in the SYNC packet shape.
    pub fn timeref(&self) -> Timeref<'_> {
        Timeref {
            epoch: self.identity.epoch,
            time: self.second,
            session: self.identity.session,
            serial: self.identity.serial.as_bytes(),
            clock: Some(self.clock),
        }
    }
}

/// The segment time reference whose sample zero is the edge `reference` names, its serial empty
/// where it is not UTF-8.
impl From<Reference> for crate::data::Timeref {
    fn from(reference: Reference) -> Self {
        let identity = reference.identity;
        let serial = core::str::from_utf8(identity.serial.as_bytes()).unwrap_or_default();
        Self::new(identity.epoch, reference.second, identity.session, serial).unwrap_or_default()
    }
}

/// Qualification state of packet-provided time.
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReferenceState {
    /// The device's own timeline.
    Local,
    /// A source that has been coherent for this many edges.
    Candidate {
        /// Coherent observations so far, of the three adoption needs.
        confirmations: u8,
    },
    /// A source adopted from upstream.
    Upstream,
}

#[derive(Debug, Clone, Copy)]
struct Candidate {
    identity: ReferenceIdentity,
    clock: Clock,
    base_edge: u64,
    base_second: u32,
    confirmations: u8,
    last_observed_edge: u64,
}

impl Candidate {
    fn reference_at(self, edge: u64) -> Reference {
        Reference {
            identity: self.identity,
            second: self
                .base_second
                .wrapping_add(edge.wrapping_sub(self.base_edge) as u32),
            clock: self.clock,
        }
    }

    fn is_consistent(self, edge: u64, reference: Reference) -> bool {
        self.identity == reference.identity && self.reference_at(edge).second == reference.second
    }
}

/// Qualifies packet time independently from electrical PPS qualification.
///
/// A type-0 SYNC packet labels the next edge with `time + 1`; a candidate is
/// only adopted on a qualified electrical edge.
pub(crate) struct ReferenceTracker {
    local: ReferenceIdentity,
    own: Clock,
    active: Reference,
    active_is_upstream: bool,
    edge_sequence: u64,
    candidate: Option<Candidate>,
}

impl ReferenceTracker {
    pub(crate) const fn new(local: Reference) -> Self {
        Self {
            local: local.identity,
            own: local.clock,
            active: local,
            active_is_upstream: false,
            edge_sequence: 0,
            candidate: None,
        }
    }

    pub(crate) const fn active(&self) -> Reference {
        self.active
    }

    pub(crate) fn state(&self) -> ReferenceState {
        match self.candidate {
            Some(candidate) => ReferenceState::Candidate {
                confirmations: candidate.confirmations,
            },
            None if self.active_is_upstream => ReferenceState::Upstream,
            None => ReferenceState::Local,
        }
    }

    /// Restart the local timeline at `second`, keeping the local identity.
    pub(crate) fn reset_local(&mut self, second: u32) {
        self.active.second = second;
    }

    /// Name what this device's own seconds come from and how close they are to
    /// it, for whenever it is the root.
    pub(crate) fn set_own(&mut self, own: Clock) {
        self.own = own;
        if self.is_own(
            self.active.identity.session,
            self.active.identity.serial.as_bytes(),
        ) {
            self.active.clock = self.own;
        }
    }

    /// Whether a packet is refused: one naming this device's own time, come
    /// back around a loop, or one [`MAX_STEPS_REMOVED`] steps from its root.
    /// Either returns the device to its own time, unless the loop's source
    /// orders before it, as PTP breaks a tie between clocks on their identity.
    pub(crate) fn refuses(&mut self, timeref: &Timeref<'_>) -> bool {
        let looped = self.is_own(timeref.session, timeref.serial);
        let distant = timeref
            .clock
            .is_some_and(|clock| clock.steps_removed >= MAX_STEPS_REMOVED);
        let active = self.active.identity;
        let resume = match (looped, distant) {
            (false, false) => return false,
            (true, true | false) => {
                (self.local.serial.as_bytes(), self.local.session)
                    < (active.serial.as_bytes(), active.session)
            }
            (false, true) => !self.is_own(active.session, active.serial.as_bytes()),
        };
        if resume {
            let edge = self.edge_sequence.wrapping_add(1);
            self.candidate = Some(Candidate {
                identity: ReferenceIdentity {
                    epoch: active.epoch,
                    ..self.local
                },
                clock: self.own,
                base_edge: edge,
                base_second: self.active.second.wrapping_add(1),
                confirmations: CONFIRMATIONS,
                last_observed_edge: edge,
            });
        }
        true
    }

    /// Observe a packet received after the current edge. Its timeref applies to
    /// the next edge, one step further from its root than the packet's sender;
    /// a sender that names no clock is taken for a root of unknown source.
    pub(crate) fn observe(&mut self, timeref: Timeref<'_>) {
        self.qualify(Reference {
            identity: ReferenceIdentity::new(timeref.epoch, timeref.session, timeref.serial),
            second: timeref.time.wrapping_add(1),
            clock: timeref
                .clock
                .unwrap_or(Clock::root(TimeSource::Other))
                .forwarded(),
        });
    }

    /// Observe a second the device was told by something other than a packet,
    /// a GPS receiver above all, under its own identity in `epoch`.
    pub(crate) fn observe_time_source(&mut self, second: u32, epoch: Epoch) {
        self.qualify(Reference {
            identity: ReferenceIdentity {
                epoch,
                ..self.local
            },
            second: second.wrapping_add(1),
            clock: self.own,
        });
    }

    /// Drop the source being qualified, which has proved incoherent.
    pub(crate) fn discard_candidate(&mut self) {
        self.candidate = None;
    }

    /// Advance by one second edge, reporting whether a candidate replaced the
    /// active reference. Adoption needs `pulse_qualified`.
    pub(crate) fn on_edge(&mut self, pulse_qualified: bool) -> bool {
        self.edge_sequence = self.edge_sequence.wrapping_add(1);
        self.active = self.active.advance(1);

        let Some(candidate) = self.candidate else {
            return false;
        };
        if !pulse_qualified || candidate.confirmations < CONFIRMATIONS {
            return false;
        }

        let next = candidate.reference_at(self.edge_sequence);
        self.candidate = None;
        if next == self.active {
            return false;
        }
        self.active = next;
        self.active_is_upstream = true;
        true
    }

    fn qualify(&mut self, reference: Reference) {
        let target_edge = self.edge_sequence.wrapping_add(1);

        if reference == self.active.advance(1) {
            self.active.clock = reference.clock;
            self.candidate = None;
            return;
        }

        self.candidate = Some(match self.candidate {
            Some(mut candidate) if candidate.is_consistent(target_edge, reference) => {
                if candidate.last_observed_edge != target_edge {
                    candidate.confirmations = candidate.confirmations.saturating_add(1);
                    candidate.last_observed_edge = target_edge;
                }
                candidate.clock = reference.clock;
                candidate
            }
            _ => Candidate {
                identity: reference.identity,
                clock: reference.clock,
                base_edge: target_edge,
                base_second: reference.second,
                confirmations: 1,
                last_observed_edge: target_edge,
            },
        });
    }

    fn is_own(&self, session: SessionId, serial: &[u8]) -> bool {
        session == self.local.session && serial == self.local.serial.as_bytes()
    }
}

/// Seconds the servo closes a train's estimated phase over: long enough that the
/// sample clock's frequency holds steady at the cost of a few ns of time error.
const STEERING_SECONDS: f32 = 10.0;

/// The operator's hold on a servo: whether it steers or holds a pull.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Steering {
    /// Whether the loop steers; a disabled servo holds `pull_ppm`.
    pub enabled: bool,
    /// The correction held while disabled, and until an enabled loop has an estimate.
    pub pull_ppm: f32,
}

/// A 1 Hz servo from a pulse train's estimated state to an oscillator
/// correction, in ppm: `-(y + θ / STEERING_SECONDS) / 1000`.
#[derive(Debug, Clone, Copy)]
pub struct PhaseServo {
    max_pull_ppm: f32,
    enabled: bool,
    output_ppm: f32,
    saturated: bool,
}

impl PhaseServo {
    /// Holds 0 ppm, within ±`max_pull_ppm`, until [`Self::set_steering`] enables it.
    ///
    /// # Panics
    ///
    /// On a negative or NaN pull range, a board constant.
    pub const fn new(max_pull_ppm: f32) -> Self {
        assert!(max_pull_ppm >= 0.0, "servo pull range");
        Self {
            max_pull_ppm,
            enabled: false,
            output_ppm: 0.0,
            saturated: false,
        }
    }

    /// The correction it is asking for.
    pub const fn output_ppm(&self) -> f32 {
        self.output_ppm
    }

    /// Whether that correction is against a limit.
    pub const fn saturated(&self) -> bool {
        self.saturated
    }

    /// Starts from or holds the pull, unless the loop was already steering.
    pub fn set_steering(&mut self, steering: Steering) {
        match (self.enabled, steering.enabled) {
            (true, true) => {}
            (true, false) | (false, true | false) => self.clamp(steering.pull_ppm),
        }
        self.enabled = steering.enabled;
    }

    /// Steer by one second's estimate. With none, there is no train to follow
    /// and the correction holds, as a disabled servo's does.
    pub fn observe(&mut self, estimate: Option<PhaseEstimate>) -> f32 {
        if let (true, Some(estimate)) = (self.enabled, estimate) {
            self.clamp(-(estimate.frequency_ppb + estimate.phase_ns / STEERING_SECONDS) / 1_000.0);
        }
        self.output_ppm
    }

    fn clamp(&mut self, requested_ppm: f32) {
        self.output_ppm = requested_ppm.max(-self.max_pull_ppm).min(self.max_pull_ppm);
        self.saturated = self.output_ppm != requested_ppm;
    }
}

/// The last sequence accepted from one source, and when.
#[derive(Debug, Clone, Copy)]
struct Sequence {
    identity: ReferenceIdentity,
    sequence: u8,
    seconds: u32,
}

/// The coarse state a change of status is reported for. A count of missing
/// pulses and a candidate's confirmations move every second and are not it.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Summary {
    pulse: Discriminant<PulseState>,
    reference: Discriminant<ReferenceState>,
    acquisition: AcquisitionState,
    report: TimeReport,
}

/// What the log last said of the status, so each change of it is said once.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Logged {
    announced: Option<TimeStatus>,
    acquisition: Option<AcquisitionState>,
    adopted: bool,
}

/// The monotonic clock with the whole wraps a stall lost of it put back, each reading taken
/// with the counter held to the counter's own count since the last.
#[derive(Debug, Clone, Copy)]
struct Monotonic {
    wrap_ns: Option<u32>,
    lost_ns: u64,
    last: Option<(u32, u64)>,
}

impl Monotonic {
    const fn new(wrap_ns: Option<u32>) -> Self {
        Self {
            wrap_ns,
            lost_ns: 0,
            last: None,
        }
    }

    /// `ns` with what was lost put back.
    const fn repaired(&self, ns: u64) -> u64 {
        ns.saturating_add(self.lost_ns)
    }

    /// Take `ns`, read with the counter at `counter`, putting back the fewest wraps that bring
    /// the time since the last reading onto the counter's, which wraps each second.
    fn read(&mut self, domain: CounterDomain, counter: u32, ns: u64) {
        let counter = domain.normalize(u64::from(counter));
        if let (Some(wrap), Some((last_counter, last_ns))) = (self.wrap_ns, self.last) {
            let second = NANOS_PER_SECOND as i64;
            let fold = |ns: i64| (ns + second / 2).rem_euclid(second) - second / 2;
            let drift_ns = self.repaired(ns) as i64
                - last_ns as i64
                - domain.ticks_to_ns(domain.signed_delta(counter, last_counter)) as i64;
            let wraps = (0..NANOS_PER_SECOND as u32 / gcd(wrap, NANOS_PER_SECOND as u32))
                .min_by_key(|&wraps| fold(drift_ns + i64::from(wraps) * i64::from(wrap)).abs())
                .expect("a monotonic wrap is longer than zero");
            self.lost_ns += u64::from(wraps) * u64::from(wrap);
        }
        self.last = Some((counter, self.repaired(ns)));
    }
}

/// Greatest common divisor, by Euclid.
const fn gcd(a: u32, b: u32) -> u32 {
    match b {
        0 => a,
        _ => gcd(b, a % b),
    }
}

/// Everything a device needs to follow a PPS input and schedule acquisitions.
///
/// A runtime translates its events into these calls and performs the
/// [`Actions`] that come out; it never interprets a count of elapsed seconds.
pub struct Synchronizer {
    pulses: PulseTracker,
    references: ReferenceTracker,
    servo: Option<PhaseServo>,
    acquisition: AcquisitionMachine,
    anchor: Option<u32>,
    generation: u32,
    divergences: u32,
    late_references: u32,
    refused_references: u32,
    upstream: TimeStatus,
    /// Whether a pulse train ever qualified: without one there is nothing to
    /// hold over, and a later absence is still free-run.
    qualified_once: bool,
    sequence: Option<Sequence>,
    stated: Option<Summary>,
    held: bool,
    logged: Logged,
    /// Second events processed since construction. Bootstrap happens on the
    /// first wake, so this tracks uptime closely enough to time the autostart.
    seconds: u32,
    /// Monotonic stamp of the last second event, which the arrival window for
    /// a SYNC packet is measured from.
    last_second_ns: Option<u64>,
    /// What the time source states of its time, the internal oscillator while it states none.
    source: Clock,
    /// When the time source last labelled a second; its clock lapses [`LABEL_TIMEOUT_NS`] later.
    labelled_ns: Option<u64>,
    /// The runtime's monotonic clock, which every time here is repaired from.
    monotonic: Monotonic,
}

impl Synchronizer {
    /// `servo` is `None` on a board with no frequency actuator.
    pub const fn new(
        domain: CounterDomain,
        pulses: PulseConfig,
        local: Reference,
        servo: Option<PhaseServo>,
        autostart_seconds: u8,
    ) -> Self {
        Self {
            pulses: PulseTracker::new(domain, pulses),
            references: ReferenceTracker::new(local),
            servo,
            acquisition: AcquisitionMachine::new(autostart_seconds),
            anchor: None,
            generation: 0,
            divergences: 0,
            late_references: 0,
            refused_references: 0,
            upstream: TimeStatus::Legacy,
            qualified_once: false,
            sequence: None,
            stated: None,
            held: false,
            logged: Logged {
                announced: None,
                acquisition: None,
                adopted: false,
            },
            seconds: 0,
            last_second_ns: None,
            source: local.clock,
            labelled_ns: None,
            monotonic: Monotonic::new(pulses.monotonic_wrap_ns),
        }
    }

    /// What everything here stands at.
    pub fn status(&self) -> Status {
        Status {
            pulse: self.pulses.state(),
            reference: self.references.state(),
            acquisition: self.acquisition.state(),
            active: self.references.active(),
            counter_edge: self.anchor,
            generation: self.generation,
            phase_error_ns: self.pulses.phase_error_ns(),
            time_error_ns: self
                .pulses
                .estimate()
                .map(|estimate| estimate.time_error_ns),
            holdover_seconds: self.pulses.holdover_seconds(),
            correction_ppm: self.servo.map(|servo| servo.output_ppm()),
            correction_saturated: self.servo.is_some_and(|servo| servo.saturated()),
            announced: self.announced(),
            upstream: self.upstream,
            spurs: self.pulses.spur_count(),
            late_references: self.late_references,
            refused_references: self.refused_references,
            divergences: self.divergences,
            superseded_plans: self.acquisition.superseded_plans(),
            backward_time: self.pulses.backward_time_count(),
        }
    }

    /// The counter the pulses are measured against.
    pub const fn domain(&self) -> CounterDomain {
        self.pulses.domain()
    }

    /// Earliest monotonic nanosecond at which [`Self::poll`] can advance the
    /// timeline because an expected PPS did not arrive.
    fn next_poll_deadline_ns(&self) -> Option<u64> {
        self.pulses.next_poll_deadline_ns()
    }

    /// Earliest useful wakeup for a runtime: now while unanchored, since the
    /// bootstrap defines the first second boundary. It is the one source of
    /// the wake that closes a period; nothing else advances seconds.
    pub fn next_wake_deadline_ns(&self, monotonic_ns: u64) -> u64 {
        if self.anchor.is_none() {
            return monotonic_ns;
        }
        self.next_poll_deadline_ns()
            .map(|deadline| deadline.saturating_sub(self.monotonic.lost_ns))
            .unwrap_or_else(|| monotonic_ns.saturating_add(NANOS_PER_SECOND))
    }

    /// Process the wakeup returned by [`Self::next_wake_deadline_ns`].
    pub fn wake(&mut self, counter_now: u32, monotonic_ns: u64) -> Actions {
        if self.anchor.is_none() {
            self.bootstrap(counter_now, monotonic_ns)
        } else {
            self.monotonic
                .read(self.domain(), counter_now, monotonic_ns);
            self.poll(monotonic_ns)
        }
    }

    /// Observe a parent's SYNC timeref that arrived at `arrival_ns`, labelling the
    /// second just closed. One that missed its second's window, or that names
    /// this device's own time or too distant a root, is dropped and counted; a sequence that skipped is a divergence, and discards whatever
    /// the source had qualified so far.
    pub fn observe_parent(&mut self, timeref: Timeref<'_>, pad: u8, arrival_ns: u64) {
        let arrival_ns = self.monotonic.repaired(arrival_ns);
        let status = TimeStatus::from_pad(pad);
        let holding = match self.pulses.state() {
            PulseState::Holdover { missed_pulses } => {
                self.qualified_once && missed_pulses < HOLDOVER_TIMEOUT
            }
            PulseState::FreeRunning | PulseState::Acquiring { .. } | PulseState::Locked => false,
        };
        if holding && status == TimeStatus::FreeRun {
            self.pulses.discard_tentative();
            return;
        }
        let in_window = self
            .last_second_ns
            .is_some_and(|last| arrival_ns.saturating_sub(last) < REFERENCE_WINDOW_NS);
        if !in_window {
            self.late_references = self.late_references.saturating_add(1);
            return;
        }
        if self.references.refuses(&timeref) {
            self.refused_references = self.refused_references.saturating_add(1);
            return;
        }
        let identity = ReferenceIdentity::new(timeref.epoch, timeref.session, timeref.serial);
        if !self.sequenced(identity, status, pad & SEQUENCE_MASK) {
            return;
        }
        self.upstream = status;
        self.references.observe(timeref);
    }

    /// Observe a second from the device's own time source, which `clock` describes,
    /// labelling the locked pulse just closed; before a lock it discards what was qualified.
    pub fn observe_time_source(
        &mut self,
        second: u32,
        epoch: Epoch,
        clock: Clock,
        monotonic_ns: u64,
    ) {
        self.labelled_ns = Some(self.monotonic.repaired(monotonic_ns));
        self.source = clock;
        self.set_own(self.pulses.estimate());
        match self.pulses.state().is_locked() {
            true => self.references.observe_time_source(second, epoch),
            false => self.references.discard_candidate(),
        }
    }

    /// Capture an electrical PPS rising edge, `monotonic_ns` being when it rose.
    ///
    /// Spurs return [`Actions::NONE`]: they never reach the timeline.
    pub fn capture(&mut self, pulse_edge: u32, monotonic_ns: u64) -> Actions {
        self.monotonic.read(self.domain(), pulse_edge, monotonic_ns);
        let monotonic_ns = self.monotonic.repaired(monotonic_ns);
        match self.pulses.capture(pulse_edge, monotonic_ns) {
            Some(event) => self.second(event, monotonic_ns),
            None => Actions::NONE,
        }
    }

    /// Account for PPS edges that have not arrived and advance a free-running
    /// timebase. Calling this before the deadline is safe and does nothing.
    pub fn poll(&mut self, monotonic_ns: u64) -> Actions {
        let monotonic_ns = self.monotonic.repaired(monotonic_ns);
        let mut actions = Actions::NONE;
        while let Some(event) = self.pulses.poll(monotonic_ns) {
            let next = self.second(event, monotonic_ns);
            actions.second |= next.second;
            actions.correction_ppm = next.correction_ppm.or(actions.correction_ppm);
            actions.announce = next.announce.or(actions.announce);
            actions.set_edge = next.set_edge.or(actions.set_edge);
        }
        actions
    }

    /// Establish a local timebase from the monotonic clock, so a board with no
    /// PPS input can still acquire. The calling instant is the first boundary,
    /// so `counter_now` is the edge. Does nothing once an anchor exists.
    pub fn bootstrap(&mut self, counter_now: u32, monotonic_ns: u64) -> Actions {
        if self.anchor.is_some() {
            return Actions::NONE;
        }
        self.monotonic
            .read(self.domain(), counter_now, monotonic_ns);
        let monotonic_ns = self.monotonic.repaired(monotonic_ns);

        let edge = self.pulses.domain().normalize(counter_now as u64);
        let label = ((monotonic_ns + NANOS_PER_SECOND / 2) / NANOS_PER_SECOND) as u32;
        self.references.reset_local(label.wrapping_sub(1));
        self.anchor = Some(edge);
        self.generation = self.generation.wrapping_add(1);

        let event = self.pulses.bootstrap(edge, monotonic_ns);
        let mut actions = self.second(event, monotonic_ns);
        actions.set_edge = Some(edge);
        actions
    }

    /// `dev.autostart`.
    pub fn autostart_seconds(&self) -> u8 {
        self.acquisition.autostart_seconds()
    }

    /// Set `dev.autostart`.
    pub fn set_autostart_seconds(&mut self, seconds: u8) {
        self.acquisition.set_autostart_seconds(seconds);
    }

    /// Take `delay_ns`, the delay of the wire the counter captures, off every edge.
    pub fn set_input_delay_ns(&mut self, delay_ns: f32) {
        if f64::from(delay_ns) != self.pulses.delay_ns() {
            self.pulses.set_delay_ns(f64::from(delay_ns));
        }
    }

    /// The edge acquisitions anchor to: the pulse train's, taken back by the input
    /// delay in whole ticks on a board with no servo to take it back in phase.
    fn anchor_edge(&self) -> Option<u32> {
        let edge = self.pulses.target_edge()?;
        match self.servo {
            Some(_) => Some(edge),
            None => {
                let period = i64::from(self.pulses.domain().period());
                let ticks = self.pulses.delay_ns() * period as f64 / NANOS_PER_SECOND as f64;
                let ticks = if ticks < 0.0 {
                    ticks - 0.5
                } else {
                    ticks + 0.5
                } as i64;
                Some((i64::from(edge) - ticks).rem_euclid(period) as u32)
            }
        }
    }

    /// Hand the operator's steering to the servo, on a board that has one.
    pub fn set_steering(&mut self, steering: Steering) {
        self.servo
            .iter_mut()
            .for_each(|servo| servo.set_steering(steering));
    }

    /// `dev.start`, `dev.stop` or `dev.restart`, which rebases the phase anchor onto the pulses
    /// as observed now, keeping the learned correction: deliberately no synchronization change.
    pub fn request(&mut self, request: SyncRequest) -> Result<(), AcquisitionError> {
        match request {
            SyncRequest::Start => self.acquisition.request_start(),
            SyncRequest::Stop => self.acquisition.request_stop(),
            SyncRequest::Restart => {
                self.acquisition.request_restart();
                self.pulses.rebase();
                if let Some(edge) = self.anchor_edge() {
                    self.anchor = Some(edge);
                }
                Ok(())
            }
        }
    }

    /// What the board is to do next with its counter at `counter_now` at `now_ns`, until `None`;
    /// taking an effect is the board's word that it performs it before it asks again.
    pub fn effect(&mut self, counter_now: u32, now_ns: u64) -> Option<Effect> {
        self.monotonic.read(self.domain(), counter_now, now_ns);
        let now_ns = self.monotonic.repaired(now_ns);
        let status = self.status();
        let summary = Summary {
            pulse: discriminant(&status.pulse),
            reference: discriminant(&status.reference),
            acquisition: status.acquisition,
            report: status.report(),
        };
        if self.stated.replace(summary) != Some(summary) {
            return Some(Effect::Status(status));
        }
        if self.logged.announced.replace(status.announced) != Some(status.announced) {
            let said = match status.announced {
                TimeStatus::Legacy => "sync: this device's time says nothing for itself",
                TimeStatus::FreeRun => "sync: this device's time is free-running",
                TimeStatus::Holdover => "sync: this device's time is in holdover",
                TimeStatus::Locked => "sync: this device's time is locked",
            };
            return Some(Effect::Log(LogLevel::INFO, said, None));
        }
        if self.logged.acquisition.replace(status.acquisition) != Some(status.acquisition) {
            let said = match status.acquisition {
                AcquisitionState::Autostart => "sync: acquisition is waiting to autostart",
                AcquisitionState::Idle => "sync: acquisition is idle",
                AcquisitionState::WaitingForEdge => "sync: acquisition is waiting for an edge",
                AcquisitionState::Armed => "sync: acquisition is armed",
                AcquisitionState::Starting => "sync: acquisition is starting",
                AcquisitionState::Running => "sync: acquisition is running",
                AcquisitionState::Stopping => "sync: acquisition is stopping",
            };
            return Some(Effect::Log(LogLevel::INFO, said, None));
        }
        let adopted = status.reference == ReferenceState::Upstream;
        if core::mem::replace(&mut self.logged.adopted, adopted) != adopted {
            let identity = status.active.identity;
            let said = match adopted {
                false => "sync: a new reference is being qualified",
                true => match identity.epoch {
                    Epoch::ZERO => "sync: a reference was adopted, counting from an arbitrary zero",
                    Epoch::SYSTIME => "sync: a reference was adopted, counting from its own boot",
                    Epoch::UNIX => "sync: a reference was adopted, counting from 1970",
                    _ => "sync: a reference was adopted, on a timescale it cannot name",
                },
            };
            return Some(Effect::Log(
                LogLevel::INFO,
                said,
                Some(identity.session.value()),
            ));
        }
        let held = status.announced == TimeStatus::Holdover;
        if core::mem::replace(&mut self.held, held) != held {
            return Some(Effect::Holdover(held));
        }
        self.acquisition.effect(counter_now, now_ns, self.domain())
    }

    /// The one place the reference timeline moves: one second per second event,
    /// never a measured elapsed gap, which would double-count what a
    /// [`Self::poll`] already reported. A gap no poll accounted for is counted
    /// as a divergence and drops the edge to holdover instead of anchoring it.
    fn second(&mut self, event: SecondEvent, monotonic_ns: u64) -> Actions {
        let anchored_at = self.anchor;
        let (steps, qualified) = match event {
            SecondEvent::Captured { unaccounted: 0 } => (1, self.pulses.state().is_locked()),
            SecondEvent::Captured { unaccounted } => {
                self.divergences = self.divergences.saturating_add(1);
                ((1 + unaccounted).max(0) as u32, false)
            }
            SecondEvent::Missed => (1, false),
            SecondEvent::Switched { seconds } => {
                self.references.discard_candidate();
                (seconds, false)
            }
        };
        if steps == 0 {
            return Actions::NONE;
        }

        self.qualified_once |= qualified;
        self.seconds = self.seconds.saturating_add(steps);
        self.last_second_ns = Some(monotonic_ns);
        if self
            .labelled_ns
            .is_some_and(|at| monotonic_ns.saturating_sub(at) > LABEL_TIMEOUT_NS)
        {
            self.labelled_ns = None;
            self.source = Clock::root(TimeSource::InternalOscillator);
        }
        for _ in 1..steps {
            self.references.on_edge(false);
        }
        let displaced = self.references.active().advance(1);
        let adopted = self.references.on_edge(qualified);

        if qualified && self.anchor_edge() != self.anchor {
            self.anchor = self.anchor_edge();
            self.generation = self.generation.wrapping_add(1);
            self.acquisition.synchronization_changed();
        } else if adopted {
            self.acquisition
                .reference_changed(displaced.second, self.references.active());
        } else if let Some(counter_edge) = self.anchor {
            self.acquisition.on_edge(ScheduledEdge {
                reference: self.references.active(),
                counter_edge,
                at_ns: self.pulses.closed_at_ns(),
            });
        }

        self.acquisition.advance_autostart(self.seconds);

        let estimate = self.pulses.estimate();
        self.set_own(estimate);
        let correction_ppm = self.servo.as_mut().map(|servo| servo.observe(estimate));
        if let Some(correction_ppm) = correction_ppm {
            self.pulses.steer(correction_ppm, monotonic_ns);
        }
        Actions {
            second: true,
            correction_ppm,
            announce: self.anchor.map(|_| Announce {
                timeref: self.references.active(),
                pad: self.pad(),
            }),
            set_edge: self.anchor.filter(|edge| Some(*edge) != anchored_at),
        }
    }

    /// Name this device's own time, for while it is the root, by its source's clock and how
    /// closely `estimate` says it follows the pulse.
    fn set_own(&mut self, estimate: Option<PhaseEstimate>) {
        let own_ns = estimate.map(|estimate| estimate.accuracy_ns);
        self.references.set_own(Clock {
            accuracy: root_accuracy(self.source.accuracy, own_ns),
            ..self.source
        });
    }

    /// What this device announces its time is worth: the poorer of what its
    /// own seconds are worth and what upstream said.
    fn announced(&self) -> TimeStatus {
        let own = if self.pulses.state().is_locked() {
            TimeStatus::Locked
        } else if self.qualified_once {
            TimeStatus::Holdover
        } else {
            TimeStatus::FreeRun
        };
        own.worse(self.upstream)
    }

    /// The pad byte this device announces: its own second count and status.
    fn pad(&self) -> u8 {
        (self.seconds as u8 & SEQUENCE_MASK) | self.announced().bits()
    }

    /// Whether a packet's sequence follows the last one this source sent. The
    /// count is reset whenever the source changes, so a hub reboot is not a
    /// divergence, and a legacy hub sends no sequence to check.
    fn sequenced(&mut self, identity: ReferenceIdentity, status: TimeStatus, sequence: u8) -> bool {
        let previous = self.sequence.filter(|prev| prev.identity == identity);
        self.sequence = Some(Sequence {
            identity,
            sequence,
            seconds: self.seconds,
        });
        let (Some(previous), TimeStatus::FreeRun | TimeStatus::Holdover | TimeStatus::Locked) =
            (previous, status)
        else {
            return true;
        };
        let closed = self.seconds.wrapping_sub(previous.seconds) as u8 & SEQUENCE_MASK;
        if sequence.wrapping_sub(previous.sequence) & SEQUENCE_MASK == closed {
            return true;
        }
        self.divergences = self.divergences.saturating_add(1);
        self.references.discard_candidate();
        false
    }
}
