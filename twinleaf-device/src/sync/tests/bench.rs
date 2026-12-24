//! Devices that take their time from each other, through a random history of what happens to them.
//!
//! A [`Bench`] runs each device as its board does, on one true clock. What a device may do is
//! held where it does it, in [`Device::closed`], [`Device::hear`], [`Device::ask`],
//! [`Device::look`] and [`Device::stand`], and what they all come to in [`Bench::settled`].
//! A rule agreed with the firmware's author is named by its number, as D4 or R1.

use core::iter::successors;

use proptest::test_runner::RngSeed;
use twinleaf_proto::packet::Header;
use twinleaf_proto::sync::ClockFlags;

use super::*;

const PERIOD: u32 = 1_000_000;
const SECOND: u64 = NANOS_PER_SECOND;
const MS: u64 = 1_000_000;
/// Every phase is one of the first four multiples of this in a second, to within [`WANDER`].
/// So no pulse is within the gate of another's train, nor half a second from it, and the bench
/// acts half of one from any edge.
const GRID: u64 = 125 * MS;
const START: u64 = 1_000 * SECOND - GRID / 2;
/// How far a pulse gets from its anchor by moves too small to move that.
const WANDER: u64 = MS;
/// The wrap of a board's monotonic clock.
const WRAP: u64 = 64 * MS;
/// Every source by its place among the names of `sync.source`.
const SOURCES: [TimeSource; 9] = [
    TimeSource::Unlisted(0),
    TimeSource::AtomicClock,
    TimeSource::Gnss,
    TimeSource::TerrestrialRadio,
    TimeSource::Ptp,
    TimeSource::Ntp,
    TimeSource::HandSet,
    TimeSource::Other,
    TimeSource::InternalOscillator,
];

/// Whether timelines with their second zero at `a` and `b` name the same second for an edge, the
/// seconds of both wrapping as a `u32`.
fn same(a: i64, b: i64) -> bool {
    apart(a, b) < WANDER
}

fn apart(a: i64, b: i64) -> u64 {
    let apart = a.abs_diff(b) % (SECOND << 32);
    apart.min((SECOND << 32) - apart)
}

/// The last second that began `phase` past a true one, by `at`.
fn last(phase: u64, at: u64) -> u64 {
    at - (at + SECOND - phase) % SECOND
}

/// What a device's port is wired to.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Input {
    Nothing,
    Receiver,
    Parent(usize),
}

/// What reaches a device beside the pulses of its input.
#[derive(Debug, Clone)]
enum Arrival {
    Packet(Vec<u8>),
    Label(u32),
    Stray,
}

/// What becomes of the next packet a device is sent.
#[derive(Debug, Clone, Copy)]
enum Fate {
    Lost,
    Twice,
    /// Held until this long after the device last closed a second.
    Held(u64),
}

/// Until how many grids on a board is late to its synchronizer's effects, or, where it freezes,
/// to everything, and how many whole wraps its monotonic clock then loses at most.
type Stall = (u64, Option<u64>);

#[derive(Debug, Clone)]
enum Op {
    /// Requests, and a stall as the next second closes.
    Ask(usize, Vec<SyncRequest>, Option<Stall>),
    Reboot(usize, u64),
    Plug(usize, Input),
    Stray(usize, u64),
    Packet(usize, Fate),
    /// The receiver has its pulse, and labels it.
    Receiver(bool, bool),
    /// The receiver's pulse moves to this many grids past the second, and ns past that.
    Phase(u64, i64),
    /// The receiver's seconds jump by this many.
    Jump(u32),
}

/// How a device was made and wired.
#[derive(Debug, Clone, Copy)]
struct Make {
    input: Input,
    /// How many grids it takes to boot.
    down: u64,
    autostart: u8,
    wire_ns: i64,
    latency: u64,
    /// Whether its packets carry neither clock nor status, as an old hub's do.
    legacy: bool,
}

#[derive(Debug, Clone)]
struct Setup {
    /// Whether one pulse reaches every device, so packets alone say who follows whom, and may
    /// go round a ring. Otherwise a device's pulses come from its parent too.
    common: bool,
    phase: u64,
    /// The receiver's second at the start, and what it says of its time.
    second: u32,
    clock: Clock,
    devices: Vec<Make>,
}

/// What a board holds as it takes effects.
#[derive(Default)]
struct Board {
    /// When its compare fires.
    armed: Option<u64>,
    /// Its segment's time reference, and when second zero of it was.
    running: Option<(crate::data::Timeref, i64)>,
    stated: Option<Status>,
    held: bool,
    /// Whether its segment is to end, as it was asked to or the anchor slipped.
    ends: bool,
    /// Which changes of the last status its log has yet to say, of the acquisition, the
    /// announced time and the adopted reference.
    unsaid: [bool; 3],
}

/// One device, its board, and what was seen of it from outside.
struct Device {
    make: Make,
    sync: Synchronizer,
    board: Board,
    own: ReferenceIdentity,
    /// When its clocks started, and how much its monotonic clock has lost.
    booted: u64,
    lost: u64,
    asleep: u64,
    /// When its board next takes effects, and until when they show a stall of over a second.
    look: Option<u64>,
    hindered: u64,
    stall: Option<Stall>,
    fate: Option<Fate>,
    inbox: Vec<(u64, Arrival)>,
    /// The phase of the pulses it sends its children.
    out: Option<u64>,
    /// When its input last had a pulse, when each edge came, and which it last took.
    pulsed: u64,
    edges: Vec<u64>,
    taken: Option<u64>,
    /// How many strays it was sent.
    strays: u32,
    /// How many seconds it closed, and when the last.
    seconds: u32,
    closed: Option<u64>,
    /// Whether a pulse closed its last second, alone, on a train that locked, and whether one
    /// ever did.
    tracking: bool,
    locked: bool,
    /// The last label it was to believe, by whose timeline and when second zero of it was.
    label: Option<(ReferenceIdentity, i64)>,
    /// The last sender it heard, and how far ahead of its own that one's count of seconds was.
    heard: Option<(ReferenceIdentity, u8)>,
    /// The second it last confirmed a candidate in, and whether it ever adopted one.
    confirmed: Option<u32>,
    adopted: bool,
    /// When it last held out against a parent that runs free.
    held_out: u64,
    /// When a receiver last labelled its pulse, and what it said of its time.
    labelled: Option<(u64, Clock)>,
    /// When second zero was as last seen.
    zero: i64,
    /// Whether it is to acquire, once that is decided.
    wanted: Option<bool>,
}

impl Device {
    fn new(make: Make, index: usize, session: u32, now: u64) -> Self {
        let serial = [b'h', b'0' + index as u8];
        let own = ReferenceIdentity::new(Epoch::SYSTIME, SessionId::new(session), &serial);
        let local = Reference {
            identity: own,
            second: 0,
            clock: Clock::root(TimeSource::InternalOscillator),
        };
        let config = PulseConfig {
            monotonic_wrap_ns: Some(WRAP as u32),
            ..PulseConfig::DEFAULT
        };
        let domain = CounterDomain::new(PERIOD);
        let mut sync = Synchronizer::new(domain, config, local, None, 0);
        sync.set_autostart_seconds(make.autostart);
        assert_eq!(sync.autostart_seconds(), make.autostart);
        sync.set_input_delay_ns(make.wire_ns as f32 + 400.0);
        let start = now + GRID / 2;
        Self {
            make,
            sync,
            board: Board::default(),
            own,
            booted: start - 11 * GRID,
            lost: 0,
            asleep: start + make.down * GRID,
            look: None,
            hindered: 0,
            stall: None,
            fate: None,
            inbox: Vec::new(),
            out: None,
            pulsed: start,
            edges: Vec::new(),
            taken: None,
            strays: 0,
            seconds: 0,
            closed: None,
            tracking: false,
            locked: false,
            label: None,
            heard: None,
            confirmed: None,
            adopted: false,
            held_out: 0,
            labelled: None,
            zero: (start - 11 * GRID) as i64,
            wanted: None,
        }
    }

    fn counter(&self, at: u64) -> u32 {
        ((at - self.booted) / 1_000 % u64::from(PERIOD)) as u32
    }

    fn mono(&self, at: u64) -> u64 {
        at - self.booted - self.lost
    }

    /// The phase of a compare at `edge`.
    fn phase(&self, edge: u32) -> u64 {
        (self.booted + u64::from(edge) * 1_000) % SECOND
    }

    /// When the second it closed last was due.
    fn edge(&self) -> u64 {
        self.booted + self.sync.pulses.closed_at_ns()
    }

    /// When second zero was if the edge closed last is second `second`.
    fn zero_at(&self, second: u32) -> i64 {
        self.edge() as i64 - i64::from(second) * SECOND as i64
    }

    /// How far its anchor is from the edges its timeline counts, in ns. One that just moved onto
    /// a new train keeps its old anchor until it locks.
    fn off_anchor(&self) -> u64 {
        let anchor = self.phase(self.sync.status().counter_edge.expect("anchored"));
        let since = self.edge() - last(anchor, self.edge());
        since.min(SECOND - since)
    }

    /// Its second zero has moved by `most` ns at most.
    fn moved(&mut self, most: u64) {
        let zero = self.zero_at(self.sync.status().active.second);
        let was = core::mem::replace(&mut self.zero, zero);
        assert!(apart(zero, was) <= most, "{was} moved to {zero}");
    }

    fn is_own(&self, identity: ReferenceIdentity) -> bool {
        (identity.session, identity.serial) == (self.own.session, self.own.serial)
    }

    /// Captures an edge that rose at `at`, and is a spur or closes a second. One that closes
    /// another count than one is a divergence, and starts nothing staged for a second it skips.
    fn capture(&mut self, at: u64) -> Option<Announce> {
        let (before, seconds) = (self.sync.status(), self.seconds);
        let actions = self.sync.capture(self.counter(at), self.mono(at));
        self.edges.push(at);
        let after = self.sync.status();
        let spur = after.spurs != before.spurs;
        self.taken = if spur { self.taken } else { Some(at) };
        let announce = self.closed(before, actions, at);
        let diverged = !spur && self.seconds != seconds + 1;
        assert_eq!(after.divergences - before.divergences, u32::from(diverged));
        let starts = |status: Status| status.acquisition == AcquisitionState::Starting;
        assert!(self.seconds <= seconds + 1 || !starts(after) || starts(before));
        announce
    }

    /// Captures an edge of no train, and once more as a clock that steps back reads it, which
    /// closes nothing.
    fn stray(&mut self, at: u64) -> Option<Announce> {
        let announce = self.capture(at);
        let again = self.sync.capture(self.counter(at), self.mono(at) - 1);
        assert_eq!(again, Actions::NONE);
        self.strays += 1;
        announce
    }

    /// Wakes at its deadline, before which nothing is due. A pulse is not missed until 10 ms
    /// after it was. It may move onto the train of the edges it called spurs, three of them since
    /// it last held out against their sender.
    fn wake(&mut self, now: u64) -> Option<Announce> {
        let (before, mono) = (self.sync.status(), self.mono(now));
        if before.counter_edge.is_some() && self.sync.next_wake_deadline_ns(mono) == mono {
            assert_eq!(self.sync.poll(mono - 1), Actions::NONE);
        }
        let was = before.counter_edge.map(|_| self.edge());
        let actions = self.sync.wake(self.counter(now), mono);
        let announce = self.closed(before, actions, now);
        assert!(self.sync.next_wake_deadline_ns(mono) > mono);
        let missed = announce.is_none() || was.is_none_or(|was| now > was + SECOND + 10 * MS);
        assert!(missed, "too soon");
        let edge = self.edge();
        if was.is_none_or(|was| edge.abs_diff(was) % SECOND != 0) {
            assert!(now - self.held_out > 2 * SECOND);
            self.taken = was.and_then(|_| self.last_like(edge));
            self.moved(SECOND / 2);
        }
        announce
    }

    /// Is sent a SYNC packet, and hears it as its fate has it.
    fn receive(&mut self, payload: Vec<u8>, now: u64) -> Option<Announce> {
        match self.fate.take() {
            None => self.hear(&payload, now),
            Some(Fate::Lost) => {}
            Some(Fate::Twice) => (0..2).for_each(|_| self.hear(&payload, now)),
            Some(Fate::Held(ns)) => {
                let at = self.closed.map_or(now, |closed| closed + ns);
                self.inbox.push((at.max(now), Arrival::Packet(payload)));
            }
        }
        None
    }

    /// Holds what one call closed. No second, and nothing is announced or moved. Otherwise the
    /// timeline moves by as many seconds as the sequence says, through any outage (D7), unless a
    /// candidate that was coherent for three seconds is adopted on a locked pulse. The SYNC
    /// packet to send.
    fn closed(&mut self, before: Status, actions: Actions, at: u64) -> Option<Announce> {
        let after = self.sync.status();
        assert_eq!((actions.correction_ppm, after.correction_ppm), (None, None));
        if !actions.second {
            let stands = |status: Status| (status.active, status.generation);
            assert_eq!((actions, stands(after)), (Actions::NONE, stands(before)));
            return None;
        }
        self.closed = Some(at);
        let slips = u32::from(after.counter_edge != before.counter_edge);
        assert_eq!(after.generation, before.generation + slips);
        self.board.ends |= slips > 0;
        assert_eq!(actions.announce.is_some(), after.counter_edge.is_some());
        let Some(announce) = actions.announce else {
            self.seconds += 1;
            return None;
        };
        let steps = (announce.pad & 63).wrapping_sub(self.seconds as u8) & 63;
        self.seconds += u32::from(steps);
        self.tracking = steps == 1 && after.pulse.is_locked() && after.phase_error_ns.is_some();
        self.locked |= self.tracking;
        assert!(!self.tracking || confirmations(after) < 3, "not adopted");
        self.out = actions.set_edge.map(|edge| self.phase(edge)).or(self.out);

        assert_eq!(announce.timeref, after.active);
        assert_eq!(announce.timeref.clock, after.active.clock);
        assert_eq!(TimeStatus::from_pad(announce.pad), after.announced);
        if self.is_own(after.active.identity) {
            assert_eq!(after.active.clock, self.own_clock(at));
        }
        let armed = |status: Status| status.acquisition == AcquisitionState::Armed;
        match after.superseded_plans - before.superseded_plans {
            0 => assert!(!(armed(before) && armed(after)), "planned again unsaid"),
            _ => assert!(armed(before) && steps != 1, "its second came"),
        }
        let own = before.active.advance(u32::from(steps));
        if before.counter_edge.is_some() && after.active != own {
            let zero = self.zero_at(after.active.second);
            let told = self
                .label
                .is_some_and(|(whose, at)| whose == after.active.identity && same(zero, at));
            let resumed = after.active.second == own.second
                && after.active.identity.epoch == own.identity.epoch
                && self.is_own(after.active.identity);
            assert!(told || resumed, "adopted {after:?}, told {:?}", self.label);
            assert!(confirmations(before) >= 3 && self.tracking);
            (self.zero, self.adopted) = (zero, true);
        }
        Some(announce)
    }

    /// What its own time is worth, what its receiver says of it with its own error added, and
    /// nothing once the labels have stopped for three seconds.
    fn own_clock(&self, at: u64) -> Clock {
        let lately = self
            .labelled
            .filter(|label| at.saturating_sub(label.0) <= 3 * SECOND);
        let oscillator = Clock::root(TimeSource::InternalOscillator);
        let clock = lately.map_or(oscillator, |label| label.1);
        let error = self.sync.pulses.estimate().map(|own| own.accuracy_ns);
        let accuracy = match (clock.accuracy.bound_ns(), error) {
            (Some(source), Some(error)) => ClockAccuracy::within_ns(source + error),
            (None, Some(_)) if clock.accuracy == ClockAccuracy::BEYOND_10_S => clock.accuracy,
            _ => ClockAccuracy::UNKNOWN,
        };
        Clock { accuracy, ..clock }
    }

    /// Hears a SYNC packet, which changes nothing but what it says here. In holdover a parent
    /// that runs free is not heard for the first minute (D8). A packet names the second closed
    /// within 900 ms before it (D4). A sequence that skips is a slip (D5), but one that starts
    /// over in a new session is not (R7).
    fn hear(&mut self, payload: &[u8], now: u64) {
        let (timeref, pad) = (Timeref::parse(payload).unwrap(), Timeref::pad(payload));
        let status = TimeStatus::from_pad(pad);
        let whose = ReferenceIdentity::new(timeref.epoch, timeref.session, timeref.serial);
        let before = self.sync.status();
        self.sync.observe_parent(timeref, pad, self.mono(now));
        let after = self.sync.status();

        let missed = before.holdover_seconds;
        let holding = self.locked && (1..60).contains(&missed);
        let far = timeref.clock.is_some_and(|clock| clock.steps_removed >= 32);
        let mut expected = before;
        if holding && status == TimeStatus::FreeRun {
            self.held_out = now;
        } else if self.closed.is_none_or(|closed| now - closed >= 900 * MS) {
            expected.late_references += 1;
        } else if self.is_own(whose) || far {
            // It returns to its own time, but in a ring that settles on a name before its own.
            let active = before.active.identity;
            let returns = match self.is_own(whose) {
                true => order(self.own) < order(active),
                false => !self.is_own(active),
            };
            expected.refused_references += 1;
            if returns {
                expected.reference = ReferenceState::Candidate { confirmations: 3 };
            }
        } else {
            let ahead = pad.wrapping_sub(self.seconds as u8) & 63;
            let heard = self.heard.replace((whose, ahead));
            let slipped = heard.is_some_and(|heard| heard.0 == whose && heard.1 != ahead);
            expected.reference = after.reference;
            if slipped && status != TimeStatus::Legacy {
                assert_eq!(confirmations(after), 0);
                expected.divergences += 1;
            } else {
                self.confirm(before, after);
                self.label = Some((whose, self.zero_at(timeref.time)));
                (expected.upstream, expected.announced) = (status, after.announced);
            }
        }
        assert_eq!(after, expected);
    }

    /// One second confirms a candidate once.
    fn confirm(&mut self, before: Status, after: Status) {
        let (before, after) = (confirmations(before), confirmations(after));
        let again = before > 0 && self.confirmed == Some(self.seconds);
        assert!(after <= before || after == before + 1 && !again);
        if after > 0 {
            self.confirmed = Some(self.seconds);
        }
    }

    /// Hears a receiver say which second its last pulse was.
    fn labelled(&mut self, second: u32, clock: Clock, now: u64) -> Option<Announce> {
        let (epoch, before) = (Epoch::UNIX, self.sync.status());
        let mono = self.mono(now);
        self.sync.observe_time_source(second, epoch, clock, mono);
        self.confirm(before, self.sync.status());
        self.labelled = Some((now, clock));
        if before.pulse.is_locked() {
            let whose = ReferenceIdentity { epoch, ..self.own };
            self.label = Some((whose, self.zero_at(second)));
        }
        None
    }

    /// Makes a request before the board looks. It is refused only where it has nothing to do,
    /// naming the state, and closes no second.
    fn ask(&mut self, request: SyncRequest) {
        use AcquisitionState::{Autostart, Idle, Stopping};
        let before = self.sync.status();
        let allowed = match request {
            SyncRequest::Start => matches!(before.acquisition, Autostart | Idle),
            SyncRequest::Stop => before.acquisition != Stopping,
            SyncRequest::Restart => true,
        };
        let refused = Err(AcquisitionError(before.acquisition));
        let answer = if allowed { Ok(()) } else { refused };
        assert_eq!(self.sync.request(request), answer);
        if allowed || request == SyncRequest::Stop {
            self.wanted = Some(request != SyncRequest::Stop);
        }
        self.board.ends |= request != SyncRequest::Start;
        let after = self.sync.status();
        assert_eq!(
            (after.active, after.generation),
            (before.active, before.generation)
        );
        if request == SyncRequest::Restart {
            assert_eq!(after.phase_error_ns.unwrap_or(0.0), 0.0, "not rebased");
            self.out = after.counter_edge.map(|edge| self.phase(edge));
        }
    }

    /// Takes every effect as its board does. It arms only within an eighth of a second of the
    /// edge a start is staged at (R1), by its counter and its clock (R9). Every start follows an
    /// arm of its own and every stop a start, each status is the one [`Synchronizer::status`]
    /// gives, and each change of it is logged once, after it.
    fn look(&mut self, now: u64) {
        self.look = None;
        let adopted = |status: Status| status.reference == ReferenceState::Upstream;
        while let Some(effect) = self.sync.effect(self.counter(now), self.mono(now)) {
            let board = &mut self.board;
            if !matches!(effect, Effect::Log(..)) {
                assert_eq!(board.unsaid, [false; 3], "{effect:?} too early");
            }
            match effect {
                Effect::Status(status) => {
                    assert_eq!(status, self.sync.status());
                    let last = board.stated.replace(status);
                    board.unsaid = [
                        last.is_none_or(|last| last.acquisition != status.acquisition),
                        last.is_none_or(|last| last.announced != status.announced),
                        last.is_some_and(adopted) != adopted(status),
                    ];
                }
                Effect::Log(LogLevel::WARNING, ..) => {
                    let late = self.off_anchor() >= WANDER || now - self.edge() >= SECOND / 8;
                    assert!(late || now < self.hindered, "it was in time to arm");
                }
                Effect::Log(_, text, _) => {
                    let of = |words: &[&str]| words.iter().any(|&words| text.contains(words));
                    let says = [
                        of(&["acquisition is "]),
                        of(&["this device's time "]),
                        of(&["being qualified", "from 1970", "from its own boot"]),
                    ];
                    match says.iter().position(|&says| says) {
                        Some(change) => {
                            let unsaid = core::mem::take(&mut board.unsaid[change]);
                            assert!(unsaid, "{text:?} said of no change");
                        }
                        None => assert_eq!(board.unsaid, [false; 3], "{text:?} too early"),
                    }
                }
                Effect::Arm(edge) => {
                    assert_eq!(Some(edge), self.sync.status().counter_edge);
                    let last = last(self.phase(edge), now);
                    assert!(now - last < SECOND / 8, "armed {} ns late", now - last);
                    self.board.armed = Some(last + SECOND);
                }
                Effect::Disarm => assert!(board.armed.take().is_some()),
                Effect::Start(timeref) => {
                    let fired = board.armed.take().expect("an arm of its own");
                    assert!(fired <= now && board.running.is_none());
                    let zero = fired as i64 - i64::from(timeref.start_time) * SECOND as i64;
                    (board.running, board.ends) = (Some((timeref, zero)), false);
                }
                Effect::Stop => assert!(board.running.take().is_some() && board.ends),
                Effect::Holdover(held) => {
                    assert_ne!(core::mem::replace(&mut board.held, held), held);
                }
                Effect::Relabel { from, to } => {
                    let (timeref, zero) = board.running.as_mut().expect("a segment to relabel");
                    *zero += (i64::from(from) - i64::from(to.start_time)) * SECOND as i64;
                    *timeref = to;
                }
            }
        }
        let (status, board) = (self.sync.status(), &self.board);
        let stated = board.stated.expect("a status is stated first");
        assert_eq!(
            (stated.acquisition, stated.report(), adopted(stated)),
            (status.acquisition, status.report(), adopted(status))
        );
        assert_eq!(board.unsaid, [false; 3]);
        assert_eq!(board.held, status.announced == TimeStatus::Holdover);
        let is = |state: AcquisitionState| status.acquisition == state;
        assert_eq!(board.armed.is_some(), is(AcquisitionState::Armed));
        assert_eq!(board.running.is_some(), is(AcquisitionState::Running));
    }

    /// Holds how a device awake stands half a grid from any edge.
    fn stand(&mut self, now: u64) {
        let status = self.sync.status();
        let anchor = self.phase(status.counter_edge.expect("anchored"));

        // Its timeline stands, but where it adopts a reference or moves onto a new train, and so
        // do its own pulses.
        self.moved(WANDER);
        assert_eq!(self.out, Some(anchor));

        // What it says of its pulses is what came.
        assert_eq!(
            status.pulse == PulseState::FreeRunning,
            self.taken.is_none()
        );
        let without = status.holdover_seconds;
        match (status.pulse, self.taken) {
            (PulseState::Holdover { missed_pulses }, Some(taken)) => {
                assert_eq!(u32::from(missed_pulses), without.min(255));
                // It may have moved onto a train of pulses it rejected on the phase it was on.
                let last = now - (now - taken) % SECOND - u64::from(without) * SECOND;
                assert!(last == taken || Some(last) == self.last_like(taken));
            }
            // The third pulse locks a train, the edge it booted at counting as one it is on. The
            // next pulse locks a train just moved onto.
            (PulseState::Acquiring { good_pulses }, taken) => {
                assert!(good_pulses < 3 || taken != self.closed);
            }
            (PulseState::Locked, _) => assert!(self.edges.len() >= 2),
            (PulseState::Holdover { .. } | PulseState::FreeRunning, _) => {}
        }
        assert!(without == 0 || matches!(status.pulse, PulseState::Holdover { .. }));
        assert_eq!(status.backward_time, self.strays);
        assert!(self.off_anchor() < WANDER || !self.tracking && self.taken.is_some());
        if let (Some(ns), Some(taken), true) = (status.phase_error_ns, self.taken, self.tracking) {
            let sent = taken.saturating_add_signed((SECOND / 2) as i64 - self.make.wire_ns);
            let phase = (sent - last(anchor, taken)) % SECOND;
            assert_eq!((phase as i64 - (SECOND / 2) as i64) as f32, ns);
        }

        // Its own time runs free until a train locks, and is held over whenever none is locked
        // after that (D8). It is worth the poorer of that and what its parent last said (D6), a
        // hub that says nothing deferring.
        let own = match (status.pulse.is_locked(), self.locked) {
            (true, _) => TimeStatus::Locked,
            (false, true) => TimeStatus::Holdover,
            (false, false) => TimeStatus::FreeRun,
        };
        assert_eq!(status.announced, poorer(own, status.upstream));
        let (report, clock) = (status.report(), status.active.clock);
        assert_eq!(SOURCES[usize::from(report.source)], clock.time_source);
        let error = status.time_error_ns.map(ClockAccuracy::within_ns);
        let error = error.unwrap_or(ClockAccuracy::UNKNOWN);
        assert_eq!(
            [report.accuracy, report.error].map(named),
            [clock.accuracy, error]
        );
        assert_eq!(
            (report.steps, report.holdover_minutes),
            (clock.steps_removed, without / 60)
        );

        // It says whether it follows a reference, once it has settled on one.
        if !matches!(status.reference, ReferenceState::Candidate { .. }) {
            let upstream = status.reference == ReferenceState::Upstream;
            assert_eq!(upstream, self.adopted);
        }

        // It starts by itself once more than its autostart seconds have passed.
        if self.seconds > u32::from(self.make.autostart) {
            self.wanted.get_or_insert(self.make.autostart > 0);
        }
        let undecided = status.acquisition == AcquisitionState::Autostart;
        assert_eq!(undecided, self.wanted.is_none());

        // Its segment runs on its anchor, names the reference it follows, and says the same
        // second for each edge.
        if let (Some((timeref, zero)), None) = (&self.board.running, self.look) {
            let whose = status.active.identity;
            assert_eq!(
                (timeref.epoch, timeref.session),
                (whose.epoch, whose.session)
            );
            assert_eq!(timeref.serial.as_bytes(), whose.serial.as_bytes());
            assert_eq!(zero.rem_euclid(SECOND as i64) as u64, anchor);
            assert!(!self.tracking || same(*zero, self.zero));
        }
    }

    /// The last edge that came on the phase of `at`.
    fn last_like(&self, at: u64) -> Option<u64> {
        let like = |&&came: &&u64| came.abs_diff(at) % SECOND == 0;
        self.edges.iter().rfind(like).copied()
    }
}

/// The accuracy at `class` among the names of `sync.accuracy`.
fn named(class: u8) -> ClockAccuracy {
    ClockAccuracy::new(if class < 18 { 0x20 + class } else { 0xfe })
}

/// How a ring orders the names it may settle on.
fn order(of: ReferenceIdentity) -> ([u8; MAX_SERIAL_SIZE], SessionId) {
    (of.serial.bytes, of.session)
}

fn confirmations(status: Status) -> u8 {
    match status.reference {
        ReferenceState::Candidate { confirmations } => confirmations,
        ReferenceState::Local | ReferenceState::Upstream => 0,
    }
}

fn poorer(a: TimeStatus, b: TimeStatus) -> TimeStatus {
    [TimeStatus::FreeRun, TimeStatus::Holdover]
        .into_iter()
        .find(|&status| a == status || b == status)
        .unwrap_or(TimeStatus::Locked)
}

struct Bench {
    now: u64,
    common: bool,
    /// What the receiver says of its time, when second zero of it was, whether it has a pulse
    /// and whether it labels that.
    clock: Clock,
    zero: i64,
    pulsing: bool,
    labelling: bool,
    sessions: u32,
    devices: Vec<Device>,
}

impl Bench {
    fn new(setup: Setup) -> Self {
        let zero = (START + GRID / 2 + setup.phase * GRID) as i64;
        let boot = |(index, &make)| Device::new(make, index, index as u32, START);
        Self {
            now: START,
            common: setup.common,
            clock: setup.clock,
            zero: zero - i64::from(setup.second) * SECOND as i64,
            pulsing: true,
            labelling: true,
            sessions: setup.devices.len() as u32,
            devices: setup.devices.iter().enumerate().map(boot).collect(),
        }
    }

    /// The phase of the pulses at the input of a device.
    fn pulses(&self, index: usize) -> Option<u64> {
        let make = self.devices[index].make;
        let receiver = self.zero.rem_euclid(SECOND as i64) as u64;
        let receiver = self.pulsing.then_some(receiver);
        let phase = match make.input {
            Input::Receiver => receiver,
            Input::Nothing | Input::Parent(_) if self.common => receiver,
            Input::Parent(parent) => self.devices[parent].out,
            Input::Nothing => None,
        };
        phase.map(|phase| (phase as i64 + make.wire_ns).rem_euclid(SECOND as i64) as u64)
    }

    fn parent(&self, index: usize) -> Option<usize> {
        match self.devices[index].make.input {
            Input::Parent(parent) => Some(parent),
            Input::Nothing | Input::Receiver => None,
        }
    }

    /// When a device next has something to do.
    fn due(&self, index: usize) -> u64 {
        let device = &self.devices[index];
        let mono = device.mono(self.now.max(device.asleep));
        let wake = device.booted + device.lost + device.sync.next_wake_deadline_ns(mono);
        let pulse = self
            .pulses(index)
            .map(|phase| last(phase, device.pulsed) + SECOND);
        let arrival = device.inbox.iter().map(|arrival| arrival.0).min();
        let due = [device.look, pulse, arrival]
            .into_iter()
            .flatten()
            .fold(wake, u64::min);
        due.max(device.asleep)
    }

    /// Lets a true second pass, and holds every device awake to its laws.
    fn second(&mut self) {
        let until = self.now + SECOND;
        let due = |bench: &Self| (0..bench.devices.len()).map(|at| (bench.due(at), at)).min();
        while let Some((at, index)) = due(self).filter(|due| due.0 <= until) {
            self.now = self.now.max(at);
            self.serve(index);
        }
        self.now = until;
        let awake = self
            .devices
            .iter_mut()
            .filter(|device| device.asleep <= until);
        awake.for_each(|device| device.stand(until));
    }

    /// Does what is due at a device, a pulse that came first, and only the last of several, and
    /// then what its synchronizer asks of its board.
    fn serve(&mut self, index: usize) {
        let (now, pulses) = (self.now, self.pulses(index));
        let device = &mut self.devices[index];
        let (make, out) = (device.make, device.out);
        device.inbox.sort_by_key(|arrival| arrival.0);
        let pulse = pulses.map(|phase| last(phase, now));
        let pulse = pulse.filter(|&at| at > device.pulsed);
        if pulse.is_none() && device.look.is_some_and(|at| at <= now) {
            return device.look(now);
        }
        let announce = if let Some(at) = pulse {
            device.pulsed = at;
            if self.labelling && make.input == Input::Receiver {
                let second = (at as i64 - make.wire_ns - self.zero) / SECOND as i64;
                let label = Arrival::Label(second as u32);
                // With the pulse, or a while after it.
                let late = 300 * MS * (index as u64 % 2);
                device.inbox.push((at + late, label));
            }
            device.capture(at)
        } else if device.inbox.first().is_some_and(|arrival| arrival.0 <= now) {
            match device.inbox.remove(0) {
                (at, Arrival::Stray) if at > device.pulsed => device.stray(at),
                (_, Arrival::Stray) => None,
                (_, Arrival::Label(second)) => device.labelled(second, self.clock, now),
                (_, Arrival::Packet(payload)) => device.receive(payload, now),
            }
        } else {
            device.wake(now)
        };
        if let Some((stall, wraps)) = device.stall.take_if(|_| announce.is_some()) {
            let until = ((now + GRID / 2) / GRID + stall) * GRID + GRID / 2;
            device.look = Some(until);
            if until - now > SECOND || now < device.hindered {
                device.hindered = until + GRID;
            }
            if let Some(wraps) = wraps {
                device.asleep = until;
                let most = (until - now).min(device.mono(now) - 1);
                device.lost += wraps.min(most / WRAP) * WRAP;
            }
        }
        device.look.get_or_insert(now + MS);
        let Some(Announce { timeref, pad }) = announce else {
            return;
        };

        let mut packet = [0; 64];
        let (clock, pad) = match make.legacy {
            true => (None, 0),
            false => (Some(timeref.clock), pad),
        };
        let clocked = timeref.timeref();
        let timeref = Timeref { clock, ..clocked };
        let len = timeref.write_with_pad(&mut packet, pad).unwrap();
        let moved = device.out != out;
        for child in &mut self.devices {
            if child.make.input == Input::Parent(index) {
                let packet = Arrival::Packet(packet[Header::SIZE..len].to_vec());
                child.inbox.push((now + make.latency, packet));
                if moved {
                    child.pulsed = child.pulsed.max(now);
                }
            }
        }
    }

    fn act(&mut self, op: Op) {
        let (now, count) = (self.now, self.devices.len());
        match op {
            Op::Ask(index, requests, stall) => {
                let device = &mut self.devices[index % count];
                device.stall = stall;
                if device.asleep <= now {
                    requests.into_iter().for_each(|request| device.ask(request));
                    device.look(now);
                }
            }
            Op::Reboot(index, down) => {
                let index = index % count;
                let was = self.devices[index].make;
                let make = Make { down, ..was };
                self.devices[index] = Device::new(make, index, self.sessions, now);
                self.sessions += 1;
            }
            Op::Plug(index, input) => {
                let device = &mut self.devices[index % count];
                device.make.input = plugged(input, index % count, count, self.common);
                device.inbox.clear();
            }
            Op::Stray(index, grids) => {
                let stray = (now + GRID / 2 + grids * GRID, Arrival::Stray);
                self.devices[index % count].inbox.push(stray);
            }
            Op::Packet(index, fate) => self.devices[index % count].fate = Some(fate),
            Op::Receiver(pulsing, labelling) => {
                (self.pulsing, self.labelling) = (pulsing, labelling);
            }
            Op::Phase(grids, ns) => {
                let past = (self.zero + (GRID / 2) as i64).rem_euclid(SECOND as i64);
                self.zero += (grids * GRID + GRID / 2) as i64 + ns - past;
            }
            Op::Jump(seconds) => self.zero -= i64::from(seconds) * SECOND as i64,
        }
        // A train that is new to a device has no pulse for it in the past.
        for device in &mut self.devices {
            device.pulsed = device.pulsed.max(now);
        }
    }

    /// Leaves the bench alone, its receiver with a pulse, until every device has stood where its
    /// input says for ten seconds, and nothing slipped.
    fn settle(&mut self) {
        self.act(Op::Receiver(true, self.labelling));
        let slips = |device: &Device| {
            let status = device.sync.status();
            let slipped = [status.generation, status.divergences];
            (
                slipped,
                status.spurs,
                status.late_references,
                status.superseded_plans,
            )
        };
        let (mut calm, mut slipped) = (0, Vec::new());
        for _ in 0..60 + 80 * self.devices.len() {
            self.second();
            // One whose pulses stopped as it moved onto them holds an anchor off its edges.
            for index in 0..self.devices.len() {
                let device = &self.devices[index];
                if device.sync.status().holdover_seconds > 0 && device.off_anchor() > WANDER {
                    self.act(Op::Ask(index, [SyncRequest::Restart].to_vec(), None));
                }
            }
            let slips = self.devices.iter().map(slips).collect::<Vec<_>>();
            let still = (0..self.devices.len()).all(|index| self.settled(index));
            calm = usize::from(still && slips == slipped) * (calm + 1);
            slipped = slips;
            if calm == 10 {
                return;
            }
        }
        let statuses = self.devices.iter().map(|device| device.sync.status());
        panic!("not settled: {:#?}", statuses.collect::<Vec<_>>());
    }

    /// Whether a device stands where its input says. One with a parent names what the parent
    /// does, one step further from the root and worth no more. It is its own root instead where
    /// the parent names it, or a root 32 steps away. So each part joined up has one root. A
    /// receiver's device names the receiver's second.
    fn settled(&self, index: usize) -> bool {
        let device = &self.devices[index];
        let status = device.sync.status();
        let identity = status.active.identity;
        let follows = match device.make.input {
            Input::Receiver if self.labelling => {
                identity.epoch == Epoch::UNIX
                    && device.is_own(identity)
                    && same(device.zero, self.zero)
            }
            Input::Receiver | Input::Nothing => true,
            Input::Parent(parent) => {
                let parent = &self.devices[parent];
                let theirs = parent.sync.status();
                let (clock, worth) = match parent.make.legacy {
                    true => (Clock::root(TimeSource::Other), TimeStatus::Legacy),
                    false => (theirs.active.clock, theirs.announced),
                };
                let far = clock.steps_removed >= 32;
                let echoed = device.is_own(theirs.active.identity);
                if far || echoed {
                    // One that hears its own name outside a ring may keep one that orders before.
                    let up = successors(Some(index), |&at| self.parent(at));
                    let ring = up.skip(1).take(self.devices.len()).any(|at| at == index);
                    let keeps = echoed && !ring && order(identity) < order(device.own);
                    keeps || device.is_own(identity)
                } else {
                    status.active == theirs.active
                        && status.active.clock == clock.forwarded()
                        && status.announced == poorer(TimeStatus::Locked, worth)
                        && same(device.zero, parent.zero)
                }
            }
        };
        let running = status.acquisition == AcquisitionState::Running;
        follows
            && device.asleep <= self.now
            && (self.pulses(index).is_none() || status.pulse.is_locked())
            && Some(running) == device.wanted
    }
}

/// `input` as device `index` of `count` may have it. Pulses do not go round a ring.
fn plugged(input: Input, index: usize, count: usize, common: bool) -> Input {
    match input {
        Input::Parent(parent) if common && parent % count != index => Input::Parent(parent % count),
        Input::Parent(parent) if !common && index > 0 => Input::Parent(parent % index),
        Input::Nothing => Input::Nothing,
        Input::Receiver | Input::Parent(_) => Input::Receiver,
    }
}

/// How long a device is down as it boots, in grids, and so the phase it runs free at.
fn down() -> impl Strategy<Value = u64> {
    (0..3u64, 0..4u64).prop_map(|(seconds, grids)| seconds * SECOND / GRID + grids)
}

fn input() -> impl Strategy<Value = Input> {
    prop_oneof![
        1 => Just(Input::Nothing),
        1 => Just(Input::Receiver),
        4 => (0..4usize).prop_map(Input::Parent),
    ]
}

prop_compose! {
    fn make()(
        input in input(),
        down in down(),
        autostart in 0..5u8,
        wire_us in -20..=20i64,
        latency_ms in 1..500u64,
        legacy in prop::bool::weighted(0.15),
    ) -> Make {
        let (wire_ns, latency) = (wire_us * 1_000, latency_ms * MS + 500_000);
        Make { input, down, autostart, wire_ns, latency, legacy }
    }
}

prop_compose! {
    fn setup()(
        common: bool,
        phase in 0..4u64,
        second in prop_oneof![Just(1_700_000_000), Just(u32::MAX - 40)],
        steps_removed in prop_oneof![2 => Just(0), 1 => 29..33u8],
        time_source in prop::sample::select(&SOURCES[..]),
        accuracy in prop::sample::select(&[0xfe, 0x31, 0x23, 0x10][..]),
        flags: u8,
        mut devices in vec(make(), 2..5),
    ) -> Setup {
        let (accuracy, flags) = (ClockAccuracy::new(accuracy), ClockFlags::new(flags));
        let clock = Clock { steps_removed, time_source, accuracy, flags };
        let count = devices.len();
        for (index, make) in devices.iter_mut().enumerate() {
            make.input = plugged(make.input, index, count, common);
            make.legacy &= !common;
        }
        Setup { common, phase, second, clock, devices }
    }
}

fn op() -> impl Strategy<Value = Op> {
    const ASKED: &[SyncRequest] = &[SyncRequest::Start, SyncRequest::Stop, SyncRequest::Restart];
    let asked = vec(prop::sample::select(ASKED), 0..4);
    let stall = (
        prop_oneof![2 => Just(0), 1 => Just(1), 1 => Just(8), 1 => 2..64u64, 2 => Just(400)],
        prop::option::of(prop_oneof![Just(0), Just(124), 0..124u64]),
    );
    let fate = prop_oneof![
        Just(Fate::Lost),
        Just(Fate::Twice),
        prop::sample::select(&[900 * MS - 1, 900 * MS, 1_050 * MS][..]).prop_map(Fate::Held),
    ];
    let past = prop::sample::select(&[0, 0, 1_000, -3_000, 300_000][..]);
    let device = || 0..4usize;
    prop_oneof![
        7 => (device(), asked, prop::option::of(stall))
            .prop_map(|(at, asked, stall)| Op::Ask(at, asked, stall)),
        2 => (device(), down()).prop_map(|(at, down)| Op::Reboot(at, down)),
        3 => (device(), input()).prop_map(|(at, input)| Op::Plug(at, input)),
        1 => (device(), 4..8u64).prop_map(|(at, grids)| Op::Stray(at, grids)),
        2 => (device(), fate).prop_map(|(at, fate)| Op::Packet(at, fate)),
        2 => (any::<bool>(), prop::bool::weighted(0.8)).prop_map(|(on, says)| Op::Receiver(on, says)),
        3 => (0..4u64, past).prop_map(|(grids, ns)| Op::Phase(grids, ns)),
        2 => (1..5_000u32).prop_map(Op::Jump),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 96,
        rng_seed: RngSeed::Fixed(1),
        ..ProptestConfig::default()
    })]

    #[test]
    fn devices_joined_by_pulses_and_packets_keep_one_time(
        setup in setup(),
        history in vec((op(), prop_oneof![12 => 0..10u64, 1 => 60..300u64]), 0..24),
    ) {
        let mut bench = Bench::new(setup);
        (0..6).for_each(|_| bench.second());
        for (op, seconds) in history {
            bench.act(op);
            (0..seconds).for_each(|_| bench.second());
        }
        bench.settle();
    }
}
