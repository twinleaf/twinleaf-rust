//! Acquisition control and edge scheduling, free of any hardware.
//!
//! A start waits for a second edge, stages there, and schedules sample zero on
//! the following edge, so the board has nearly a second to program hardware.

use twinleaf_proto::log::LogLevel;

use super::{CounterDomain, Effect, Reference};

/// How far past the staging edge a plan may still be programmed: an eighth of
/// a second, as `tlfw_acq.c` allows.
const ARM_WINDOW_DIVISOR: u32 = 8;

/// How long after the staging second event a plan may still be programmed.
const ARM_WINDOW_NS: u64 = 125_000_000;

/// A named second edge in both the reference and hardware counter domains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ScheduledEdge {
    /// The second this edge carries.
    pub reference: Reference,
    /// Counter value of the edge.
    pub counter_edge: u32,
}

/// What a board programs for a legacy-compatible start: the compare one
/// second after the edge the plan was made at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StartPlan {
    /// The second sample zero belongs to.
    target: Reference,
    /// Counter value of the staging edge, and of the target edge a second on.
    counter_edge: u32,
    /// Monotonic nanosecond of the staging edge.
    staging_ns: u64,
}

impl StartPlan {
    /// A plan staged at `staging`, at monotonic nanosecond `staging_ns`.
    const fn staged_at(staging: ScheduledEdge, staging_ns: u64) -> Self {
        Self {
            target: staging.reference.advance(1),
            counter_edge: staging.counter_edge,
            staging_ns,
        }
    }

    /// Whether the board is still early enough in the staging second to
    /// program the target edge. The counter alone cannot tell a board an
    /// eighth of a second late from one a whole second late.
    fn armable(&self, counter_now: u32, now_ns: u64, domain: CounterDomain) -> bool {
        let since = domain.signed_delta(counter_now, self.counter_edge);
        (0..(domain.period() / ARM_WINDOW_DIVISOR) as i64).contains(&since)
            && now_ns.saturating_sub(self.staging_ns) < ARM_WINDOW_NS
    }
}

/// Acquisition lifecycle state.
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquisitionState {
    /// Boot-time delay before an automatic start or transition to idle.
    Autostart,
    /// No acquisition is requested.
    Idle,
    /// A start is requested; the next second edge will be the staging edge.
    WaitingForEdge,
    /// Hardware has a future start edge programmed.
    Armed,
    /// The target edge occurred, but the sample source has not confirmed data.
    Starting,
    /// Samples are being acquired.
    Running,
    /// Hardware is draining or otherwise completing a stop.
    Stopping,
}

/// The requested transition is not valid in the reported state. It is the only
/// runtime error here, and maps to the `State` RPC error.
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcquisitionError(pub AcquisitionState);

/// Each [`AcquisitionState`] with what it schedules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Autostart,
    Idle,
    WaitingForEdge,
    Armed(StartPlan),
    Starting(ScheduledEdge),
    Running,
    Stopping,
}

/// Pure state machine for `dev.start`, `dev.stop`, `dev.restart`, and
/// `dev.autostart`. It owns no timer: the synchronizer feeds it qualified
/// second edges, and it hands the board each [`Effect`] its state calls for.
pub(crate) struct AcquisitionMachine {
    phase: Phase,
    autostart_seconds: u8,
    restart_after_stop: bool,
    superseded_plans: u32,
    /// The target of the start compare the board holds.
    programmed: Option<Reference>,
    relabel: Option<(u32, Reference)>,
    said: Option<(&'static str, Option<u32>)>,
}

impl AcquisitionMachine {
    /// A machine in its boot-time autostart delay.
    pub const fn new(autostart_seconds: u8) -> Self {
        Self {
            phase: Phase::Autostart,
            autostart_seconds,
            restart_after_stop: false,
            superseded_plans: 0,
            programmed: None,
            relabel: None,
            said: None,
        }
    }

    /// Where the acquisition stands.
    pub const fn state(&self) -> AcquisitionState {
        match self.phase {
            Phase::Autostart => AcquisitionState::Autostart,
            Phase::Idle => AcquisitionState::Idle,
            Phase::WaitingForEdge => AcquisitionState::WaitingForEdge,
            Phase::Armed(_) => AcquisitionState::Armed,
            Phase::Starting(_) => AcquisitionState::Starting,
            Phase::Running => AcquisitionState::Running,
            Phase::Stopping => AcquisitionState::Stopping,
        }
    }

    /// `dev.autostart`.
    pub const fn autostart_seconds(&self) -> u8 {
        self.autostart_seconds
    }

    /// Staged starts whose target second never arrived.
    pub const fn superseded_plans(&self) -> u32 {
        self.superseded_plans
    }

    /// Update the persistent autostart value. Changing it after the boot-time
    /// [`AcquisitionState::Autostart`] phase does not itself start a run.
    pub fn set_autostart_seconds(&mut self, seconds: u8) {
        self.autostart_seconds = seconds;
    }

    /// Advance the boot-time autostart from a count of elapsed seconds. The
    /// comparison is strict: a value of four starts after four whole seconds.
    pub fn advance_autostart(&mut self, seconds: u32) {
        if self.phase != Phase::Autostart {
            return;
        }
        if self.autostart_seconds == 0 {
            self.phase = Phase::Idle;
        } else if seconds > self.autostart_seconds as u32 {
            self.phase = Phase::WaitingForEdge;
        }
    }

    /// Handle `dev.start`.
    pub fn request_start(&mut self) -> Result<(), AcquisitionError> {
        match self.phase {
            Phase::Autostart | Phase::Idle => {
                self.restart_after_stop = false;
                self.phase = Phase::WaitingForEdge;
                Ok(())
            }
            Phase::WaitingForEdge
            | Phase::Armed(_)
            | Phase::Starting(_)
            | Phase::Running
            | Phase::Stopping => Err(AcquisitionError(self.state())),
        }
    }

    /// Feed one qualified second edge to the scheduler.
    pub fn on_edge(&mut self, edge: ScheduledEdge, staging_ns: u64) {
        match self.phase {
            Phase::WaitingForEdge => {
                self.phase = Phase::Armed(StartPlan::staged_at(edge, staging_ns))
            }
            Phase::Armed(plan) if plan.target == edge.reference => {
                self.phase = Phase::Starting(edge)
            }
            Phase::Armed(_) => {
                self.superseded_plans = self.superseded_plans.saturating_add(1);
                self.phase = Phase::Armed(StartPlan::staged_at(edge, staging_ns));
            }
            Phase::Autostart
            | Phase::Idle
            | Phase::Starting(_)
            | Phase::Running
            | Phase::Stopping => {}
        }
    }

    /// Handle `dev.stop`.
    pub fn request_stop(&mut self) -> Result<(), AcquisitionError> {
        self.restart_after_stop = false;
        match self.phase {
            Phase::Autostart
            | Phase::Idle
            | Phase::WaitingForEdge
            | Phase::Armed(_)
            | Phase::Starting(_) => {
                self.phase = Phase::Idle;
                Ok(())
            }
            Phase::Running => {
                self.phase = Phase::Stopping;
                Ok(())
            }
            Phase::Stopping => Err(AcquisitionError(self.state())),
        }
    }

    /// Handle `dev.restart`.
    pub fn request_restart(&mut self) {
        match self.phase {
            Phase::Running | Phase::Stopping => {
                self.restart_after_stop = true;
                self.phase = Phase::Stopping;
            }
            Phase::Autostart
            | Phase::Idle
            | Phase::WaitingForEdge
            | Phase::Armed(_)
            | Phase::Starting(_) => {
                self.restart_after_stop = false;
                self.phase = Phase::WaitingForEdge;
            }
        }
    }

    /// React to a phase-anchor change: a start not yet begun is re-planned, and
    /// a running acquisition stops and stages a new segment.
    pub fn synchronization_changed(&mut self) {
        match self.phase {
            Phase::Armed(_) | Phase::Starting(_) => self.phase = Phase::WaitingForEdge,
            Phase::Running | Phase::Stopping => {
                self.restart_after_stop = true;
                self.phase = Phase::Stopping;
            }
            Phase::Autostart | Phase::Idle | Phase::WaitingForEdge => {}
        }
    }

    /// React to a new reference naming the same edges, `from` becoming `to`: a
    /// start not yet begun is re-planned, and a running acquisition relabels.
    pub fn reference_changed(&mut self, from: u32, to: Reference) {
        match self.phase {
            Phase::Armed(_) | Phase::Starting(_) => self.synchronization_changed(),
            Phase::Running => {
                self.relabel = Some(match self.relabel.take() {
                    Some((first, then)) => (first, to.advance(then.second.wrapping_sub(from))),
                    None => (from, to),
                })
            }
            Phase::Autostart | Phase::Idle | Phase::WaitingForEdge | Phase::Stopping => {}
        }
    }

    /// What the board is to do next with its counter at `counter_now` at `now_ns`; taking an
    /// effect is the board's word that it performs it before it asks again.
    pub fn effect(
        &mut self,
        counter_now: u32,
        now_ns: u64,
        domain: CounterDomain,
    ) -> Option<Effect> {
        if let Some((message, data)) = self.said.take() {
            return Some(Effect::Log(LogLevel::INFO, message, data));
        }
        match self.phase {
            Phase::Autostart | Phase::Idle | Phase::WaitingForEdge => {
                self.programmed.take().map(|_| Effect::Disarm)
            }
            Phase::Armed(plan) if self.programmed == Some(plan.target) => None,
            Phase::Armed(plan) if plan.armable(counter_now, now_ns, domain) => {
                self.programmed = Some(plan.target);
                Some(Effect::Arm(plan.counter_edge))
            }
            Phase::Armed(_) => {
                self.phase = Phase::WaitingForEdge;
                Some(Effect::Log(
                    LogLevel::WARNING,
                    "sync: a start was staged too late to program",
                    None,
                ))
            }
            Phase::Starting(edge) if self.programmed == Some(edge.reference) => {
                self.programmed = None;
                self.phase = Phase::Running;
                self.said = Some(("sync: acquisition started", Some(edge.reference.second)));
                Some(Effect::Start(edge.reference.into()))
            }
            Phase::Starting(edge) => {
                self.phase = Phase::Armed(StartPlan::staged_at(edge, now_ns));
                self.effect(counter_now, now_ns, domain)
            }
            Phase::Running => self.relabel.take().map(Effect::relabel),
            Phase::Stopping => match self.relabel.take() {
                Some(relabel) => Some(Effect::relabel(relabel)),
                None => {
                    self.phase = match self.restart_after_stop {
                        true => Phase::WaitingForEdge,
                        false => Phase::Idle,
                    };
                    self.restart_after_stop = false;
                    self.said = Some(("sync: acquisition stopped", None));
                    Some(Effect::Stop)
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    extern crate std;

    use std::vec::Vec;

    use super::*;
    use crate::sync::ReferenceIdentity;
    use twinleaf_proto::sync::{Clock, Epoch, TimeSource};
    use twinleaf_proto::SessionId;

    const PERIOD: u32 = 1_000_000;
    const DOMAIN: CounterDomain = CounterDomain::new(PERIOD);

    fn at(second: u32, counter_edge: u32) -> ScheduledEdge {
        ScheduledEdge {
            reference: Reference {
                identity: ReferenceIdentity::new(Epoch::UNIX, SessionId::new(42), b"parent"),
                second,
                clock: Clock::root(TimeSource::InternalOscillator),
            },
            counter_edge,
        }
    }

    fn edge(second: u32) -> ScheduledEdge {
        at(second, 1234)
    }

    /// Every effect the machine has for a board on time at the counter edge.
    fn drain(machine: &mut AcquisitionMachine) -> Vec<Effect> {
        core::iter::from_fn(|| machine.effect(1234, 0, DOMAIN)).collect()
    }

    #[test]
    fn an_anchor_moving_by_a_tick_still_starts_on_time() {
        let mut machine = AcquisitionMachine::new(0);
        machine.request_start().unwrap();
        machine.on_edge(at(100, 1234), 0);
        assert_eq!(drain(&mut machine), [Effect::Arm(1234)]);
        machine.on_edge(at(101, 1235), 0);
        assert_eq!(
            drain(&mut machine)[0],
            Effect::Start(at(101, 1235).reference.into())
        );
    }

    #[test]
    fn a_skipped_target_second_arms_its_replacement() {
        let mut machine = AcquisitionMachine::new(0);
        machine.request_start().unwrap();
        machine.on_edge(edge(10), 0);
        drain(&mut machine);
        machine.on_edge(at(50, 4321), 0);
        assert_eq!(machine.effect(4321, 0, DOMAIN), Some(Effect::Arm(4321)));
        assert_eq!(machine.superseded_plans(), 1);
    }

    #[test]
    fn a_wrong_state_transition_reports_the_state() {
        let mut machine = AcquisitionMachine::new(0);
        machine.request_start().unwrap();
        assert_eq!(
            machine.request_start(),
            Err(AcquisitionError(AcquisitionState::WaitingForEdge))
        );
    }

    /// A stop from idle succeeds, a restart from idle starts, and a restart
    /// while stopping is remembered.
    #[test]
    fn stop_and_restart_answer_from_every_resting_state() {
        let mut machine = AcquisitionMachine::new(0);
        machine.advance_autostart(1);
        assert_eq!(machine.state(), AcquisitionState::Idle);
        assert_eq!(machine.request_stop(), Ok(()));
        assert_eq!(machine.state(), AcquisitionState::Idle);

        machine.request_restart();
        assert_eq!(machine.state(), AcquisitionState::WaitingForEdge);
        machine.on_edge(edge(10), 0);
        drain(&mut machine);
        machine.on_edge(edge(11), 0);
        drain(&mut machine);

        machine.request_stop().unwrap();
        assert_eq!(machine.state(), AcquisitionState::Stopping);
        assert_eq!(
            machine.request_stop(),
            Err(AcquisitionError(AcquisitionState::Stopping))
        );
        machine.request_restart();
        drain(&mut machine);
        assert_eq!(machine.state(), AcquisitionState::WaitingForEdge);
    }

    /// R1: a board that programmed a compare at `Arm` is told to cancel it.
    #[test]
    fn every_way_out_of_armed_disarms_the_board() {
        let leaving: [fn(&mut AcquisitionMachine); 4] = [
            |machine| machine.request_stop().unwrap(),
            AcquisitionMachine::request_restart,
            AcquisitionMachine::synchronization_changed,
            |machine| machine.reference_changed(10, edge(500).reference),
        ];
        for leave in leaving {
            let mut machine = AcquisitionMachine::new(0);
            machine.request_start().unwrap();
            machine.on_edge(edge(10), 0);
            drain(&mut machine);
            leave(&mut machine);
            assert_eq!(drain(&mut machine), [Effect::Disarm]);
        }
    }

    /// R1: a plan the board finds too late is never programmed, and the next edge stages
    /// another it is in time for.
    #[test]
    fn a_plan_too_late_to_program_is_staged_again_on_the_next_edge() {
        let mut machine = AcquisitionMachine::new(0);
        machine.request_start().unwrap();
        machine.on_edge(edge(10), 0);
        assert_eq!(
            machine.effect(1234 + PERIOD / 2, 0, DOMAIN),
            Some(Effect::Log(
                LogLevel::WARNING,
                "sync: a start was staged too late to program",
                None
            ))
        );
        assert_eq!(drain(&mut machine), []);
        machine.on_edge(edge(11), 0);
        assert_eq!(drain(&mut machine), [Effect::Arm(1234)]);
    }

    /// R9: the counter alone cannot tell an eighth of a second late from a
    /// whole second late, so the plan carries its wall time too.
    #[test]
    fn a_plan_is_armable_only_just_after_its_staging_edge() {
        let plan = StartPlan {
            target: at(11, PERIOD - 10).reference,
            counter_edge: PERIOD - 10,
            staging_ns: 5_000_000_000,
        };
        assert!(plan.armable(PERIOD - 10, 5_000_000_000, DOMAIN));
        assert!(plan.armable(PERIOD / 16, 5_060_000_000, DOMAIN));
        assert!(!plan.armable(PERIOD / 4, 5_060_000_000, DOMAIN));
        assert!(!plan.armable(PERIOD - 11, 5_000_000_000, DOMAIN));
        assert!(!plan.armable(PERIOD - 10, 6_000_000_000, DOMAIN));
    }

    proptest::proptest! {
        /// A board that takes the relabels of two reference changes together labels its segment
        /// as one that took each as it came.
        #[test]
        fn relabels_taken_together_label_as_each_taken_in_turn(
            start: u32, a: u32, b: u32, b2: u32, c: u32,
        ) {
            let running = || {
                let mut machine = AcquisitionMachine::new(0);
                machine.request_start().unwrap();
                machine.on_edge(edge(10), 0);
                drain(&mut machine);
                machine.on_edge(edge(11), 0);
                drain(&mut machine);
                machine
            };
            let (mut together, mut in_turn) = (running(), running());
            together.reference_changed(a, edge(b).reference);
            together.reference_changed(b2, edge(c).reference);
            in_turn.reference_changed(a, edge(b).reference);
            let mut taken = drain(&mut in_turn);
            in_turn.reference_changed(b2, edge(c).reference);
            taken.extend(drain(&mut in_turn));
            let labelled = |effects: Vec<Effect>| {
                let mut segments = crate::data::Segments::<4>::new(crate::data::Params {
                    rate: core::num::NonZeroU32::MIN,
                    decimation: core::num::NonZeroU32::MIN,
                    enabled: true,
                });
                segments.start(edge(start).reference.into()).unwrap();
                segments.issue();
                effects.into_iter().for_each(|effect| match effect {
                    Effect::Relabel { from, to } => segments.relabel(from, to),
                    effect => panic!("a running machine only relabels, not {effect:?}"),
                });
                segments.issue();
                segments.current().timeref().start_time
            };
            proptest::prop_assert_eq!(labelled(drain(&mut together)), labelled(taken));
        }
    }
}
