//! How close a device that steers its oscillator stays to its pulse, in numbers.

use core::f64::consts::TAU;

use super::*;

/// The rate of a board's sample counter.
const COUNTER_HZ: u32 = 147_456_000;
/// The tuning step of its oscillator, one part in 2^25 of ±50 ppm, and how late it takes one.
const STEP_PPM: f64 = 50.0 / (1u64 << 25) as f64;
const LATENCY_NS: u64 = 5_000_000;

/// What a device goes through, and what is asked of it, times in ns.
#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    /// How fast its oscillator runs by itself in each true second, in ppm.
    own_ppm: fn(u64) -> f64,
    /// How late its pulse is, out of a standard normal draw. `None` where there is none.
    pulse: fn(u64, f64) -> Option<f64>,
    /// The delay of its input wire, which it is told after thirty seconds.
    delay: f64,
    /// The seconds it may take to lock.
    lock: usize,
    /// The seconds in which its anchor never slips and the rest holds, each a most.
    from: usize,
    to: usize,
    unlocked: u32,
    spurs: u32,
    phase_rms: f64,
    error_rms: f64,
    error_max: f64,
    estimate_rms: f64,
}

/// A pulse of 20 ns on an oscillator that keeps true time.
const GPS: Case = Case {
    name: "a pulse of 20 ns",
    own_ppm: |_| 0.0,
    pulse: |_, noise| Some(20.0 * noise),
    delay: 0.0,
    lock: 5,
    from: 60,
    to: 300,
    unlocked: 0,
    spurs: 4,
    phase_rms: 20.6,
    error_rms: 6.6,
    error_max: 30.0,
    estimate_rms: 10.0,
};

/// One that goes away for thirty seconds, on an oscillator far off.
const AWAY: Case = Case {
    name: "a pulse that goes away",
    own_ppm: |_| 20.0,
    pulse: |second, noise| (!(91..=120).contains(&second)).then_some(20.0 * noise),
    to: 180,
    ..GPS
};

/// A counter on an oscillator that takes corrections.
#[derive(Clone, Copy)]
struct Oscillator {
    own_ppm: fn(u64) -> f64,
    correction_ppm: f64,
    pending: Option<(u64, f64)>,
    at_ns: u64,
    ticks: f64,
}

impl Oscillator {
    fn counter(&mut self, ns: u64) -> f64 {
        while self.at_ns < ns {
            if let Some((_, ppm)) = self.pending.take_if(|pending| pending.0 <= self.at_ns) {
                self.correction_ppm = ppm;
            }
            let second = self.at_ns / NANOS_PER_SECOND;
            let until = ns
                .min((second + 1) * NANOS_PER_SECOND)
                .min(self.pending.map_or(ns, |pending| pending.0));
            let ppm = (self.own_ppm)(second) + self.correction_ppm;
            let ticks = (until - self.at_ns) as f64 * 1e-9 * f64::from(COUNTER_HZ);
            self.ticks = (self.ticks + ticks * (1.0 + ppm * 1e-6)) % f64::from(COUNTER_HZ);
            self.at_ns = until;
        }
        self.ticks
    }

    fn steer(&mut self, ns: u64, actions: Actions) {
        if let Some(ppm) = actions.correction_ppm {
            let ppm = (f64::from(ppm) / STEP_PPM).round() * STEP_PPM;
            self.pending = Some((ns + LATENCY_NS, ppm));
        }
    }
}

/// Standard normal draws, by xorshift and Box-Muller.
struct Noise(u64);

impl Noise {
    fn draw(&mut self) -> f64 {
        let mut uniform = || {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 11) as f64 / (1u64 << 53) as f64
        };
        let (u, v) = (1.0 - uniform(), uniform());
        (-2.0 * u.ln()).sqrt() * (TAU * v).cos()
    }
}

/// A device through each true second, with its status and how far its anchor is from that second,
/// in ns.
fn device(case: Case) -> impl Iterator<Item = (Status, f64)> {
    let local = Reference {
        identity: ReferenceIdentity::new(Epoch::SYSTIME, SessionId::new(1), b"hub"),
        second: 0,
        clock: Clock::root(TimeSource::InternalOscillator),
    };
    let mut oscillator = Oscillator {
        own_ppm: case.own_ppm,
        correction_ppm: 0.0,
        pending: None,
        at_ns: 0,
        ticks: 0.0,
    };
    let mut sync = Synchronizer::new(
        CounterDomain::new(COUNTER_HZ),
        PulseConfig::DEFAULT,
        local,
        Some(PhaseServo::new(50.0)),
        0,
    );
    sync.set_steering(Steering {
        enabled: true,
        pull_ppm: 0.0,
    });
    oscillator.steer(0, sync.wake(0, 0));
    let mut noise = Noise(7u64.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    (1..).map(move |second| {
        let true_ns = second * NANOS_PER_SECOND + 300_000_000;
        let true_ticks = { oscillator }.counter(true_ns);
        if second == 30 {
            sync.set_input_delay_ns(case.delay as f32);
        }
        let late = (case.pulse)(second, noise.draw());
        let edge_ns = true_ns.saturating_add_signed((case.delay + late.unwrap_or(0.0)) as i64);
        while let Some(deadline) = Some(sync.next_wake_deadline_ns(0)).filter(|&at| at <= edge_ns) {
            let counter = oscillator.counter(deadline) as u32;
            oscillator.steer(deadline, sync.wake(counter, deadline));
        }
        if late.is_some() {
            let counter = oscillator.counter(edge_ns) as u32;
            oscillator.steer(edge_ns, sync.capture(counter, edge_ns));
        }
        let status = sync.status();
        let period = f64::from(COUNTER_HZ);
        let anchor = f64::from(status.counter_edge.unwrap());
        let off = (true_ticks - anchor + period / 2.0).rem_euclid(period) - period / 2.0;
        (status, off * 1e9 / period)
    })
}

/// What some seconds of a device come to, times in ns.
#[derive(Debug, Default)]
struct Measured {
    unlocked: u32,
    spurs: u32,
    slips: u32,
    phase_rms: f64,
    error_rms: f64,
    error_max: f64,
    estimate_rms: f64,
}

/// Measures `seconds`, through which each estimate of the error without a pulse is poorer than
/// the last.
fn measured(seconds: impl Iterator<Item = (Status, f64)>) -> Measured {
    let mut measured = Measured::default();
    let (mut count, mut phases, mut last) = (0.0, 0.0, None::<Status>);
    for (status, error) in seconds {
        let estimate = status.time_error_ns.unwrap();
        if let Some(last) = last.replace(status) {
            measured.spurs += status.spurs - last.spurs;
            measured.slips += status.generation - last.generation;
            let held = status.holdover_seconds > last.holdover_seconds;
            assert!(
                !held || Some(estimate) > last.time_error_ns,
                "surer without a pulse"
            );
        }
        if let Some(phase) = status.phase_error_ns {
            phases += 1.0;
            measured.phase_rms += f64::from(phase).powi(2);
        }
        count += 1.0;
        measured.unlocked += u32::from(!status.pulse.is_locked());
        measured.error_rms += error.powi(2);
        measured.error_max = measured.error_max.max(error.abs());
        measured.estimate_rms += (estimate as f64).powi(2);
    }
    measured.phase_rms = (measured.phase_rms / phases).sqrt();
    measured.error_rms = (measured.error_rms / count).sqrt();
    measured.estimate_rms = (measured.estimate_rms / count).sqrt();
    measured
}

#[test]
fn a_device_stays_as_close_to_its_pulse_as_asked() {
    let hour = Case {
        name: "an hour of it",
        from: 600,
        to: 3_600,
        ..GPS
    };
    let micros = Case {
        lock: 60,
        phase_rms: 2_000.0,
        error_rms: 1_000.0,
        error_max: 3_000.0,
        estimate_rms: 1_000.0,
        ..hour
    };
    let told = Case {
        name: "a wire of 2 µs that it is told of",
        delay: 2_000.0,
        from: 120,
        phase_rms: 2_030.0,
        ..GPS
    };
    let cases = [
        GPS,
        hour,
        Case {
            name: "an oscillator warming by 0.2 ppm a minute",
            own_ppm: |second| 0.5 + 0.2 * second as f64 / 60.0,
            ..hour
        },
        Case {
            name: "an air conditioner's cycle under a pulse of 1 µs",
            own_ppm: |second| 0.5 + 0.5 * (TAU * second as f64 / 1_200.0).sin(),
            pulse: |_, noise| Some(1_000.0 * noise),
            ..micros
        },
        Case {
            name: "a pulse of 3 µs",
            pulse: |_, noise| Some(3_000.0 * noise),
            from: 60,
            to: 600,
            unlocked: 54,
            spurs: 54,
            phase_rms: 6_000.0,
            ..micros
        },
        Case {
            name: "a pulse 50 µs off every hundred seconds",
            pulse: |second, noise| {
                Some(match second % 200 {
                    50 => 50_000.0,
                    150 => -50_000.0,
                    _ => 20.0 * noise,
                })
            },
            to: 600,
            spurs: 5,
            phase_rms: 25.0,
            ..GPS
        },
        Case {
            name: "ten seconds after a step of 100 µs",
            pulse: |second, noise| Some(20.0 * noise - if second > 100 { 0.0 } else { 100_000.0 }),
            from: 110,
            phase_rms: 40.0,
            error_rms: 30.0,
            error_max: 140.0,
            estimate_rms: 30.0,
            ..GPS
        },
        Case {
            name: "thirty seconds without a pulse",
            unlocked: 33,
            phase_rms: 60.0,
            error_rms: 60.0,
            error_max: 300.0,
            estimate_rms: 400.0,
            ..AWAY
        },
        Case {
            name: "five seconds after them",
            from: 125,
            phase_rms: 35.0,
            error_rms: 30.0,
            error_max: 70.0,
            estimate_rms: 120.0,
            ..AWAY
        },
        told,
        Case {
            name: "the minute in which it is told",
            from: 28,
            to: 90,
            spurs: 0,
            error_rms: 1_000.0,
            error_max: 2_030.0,
            estimate_rms: 1_000.0,
            ..told
        },
    ];
    for case in cases {
        let mut run = device(case);
        let settling: Vec<Status> = run
            .by_ref()
            .take(case.from)
            .map(|second| second.0)
            .collect();
        let lock = settling.iter().position(|status| status.pulse.is_locked());
        let is = measured(run.take(case.to - case.from));
        assert!(
            lock.is_some_and(|second| second < case.lock)
                && is.slips == 0
                && is.unlocked <= case.unlocked
                && is.spurs <= case.spurs
                && is.phase_rms <= case.phase_rms
                && is.error_rms <= case.error_rms
                && is.error_max <= case.error_max
                && is.estimate_rms <= case.estimate_rms,
            "{}: locked after {lock:?} s, then {is:.1?}",
            case.name
        );
    }
}

/// The steering integrates past 10¹¹ ns, and the last day is no worse than the first.
#[test]
#[ignore = "thirty simulated days, for a release build"]
fn thirty_days_forty_three_ppm_off_hold_their_precision() {
    const DAY: usize = 86_400;
    let mut run = device(Case {
        own_ppm: |second| 43.0 + 0.5 * (TAU * second as f64 / DAY as f64).sin(),
        ..GPS
    })
    .skip(600);
    let days: Vec<Measured> = (0..30).map(|_| measured(run.by_ref().take(DAY))).collect();
    let (first, last) = (&days[0], &days[29]);
    assert!(
        days.iter().all(|day| day.unlocked == 0)
            && last.error_rms <= 1.2 * first.error_rms
            && last.error_max <= 1.5 * first.error_max
            && last.estimate_rms <= 1.2 * first.estimate_rms,
        "{days:.1?}"
    );
}
