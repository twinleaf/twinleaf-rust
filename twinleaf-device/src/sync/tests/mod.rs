//! The tests of how a device keeps time.

extern crate std;

use std::prelude::rust_2021::*;

use proptest::collection::vec;
use proptest::prelude::*;
use proptest::sample::Index;

use super::*;

mod bench;
mod oscillator;

#[test]
#[should_panic(expected = "counter period must be nonzero")]
fn a_zero_period_is_a_build_error() {
    CounterDomain::new(0);
}

#[test]
#[should_panic(expected = "servo pull range")]
fn a_negative_pull_range_is_a_build_error() {
    PhaseServo::new(-1.0);
}

#[test]
fn an_oversized_serial_is_truncated_like_the_c_timeref() {
    let serial = SourceSerial::new(&[7; MAX_SERIAL_SIZE + 4]);
    assert_eq!(serial.as_bytes(), [7; MAX_SERIAL_SIZE]);
}

#[test]
fn conversions_stay_inside_the_period() {
    let domain = CounterDomain::new(1_000_000);
    assert_eq!(domain.normalize(2_500_000), 500_000);
    assert_eq!(domain.ticks_to_ns(20), 20_000.0);
    assert_eq!(ticks(125_000, 170_000_000), 21_250);
    assert_eq!([50, 1_000].map(|ns| ticks(ns, 98_304_000)), [4, 98]);
}

/// One call to a servo.
#[derive(Debug, Clone)]
enum Call {
    Steering(Steering),
    /// An estimate's phase in ns and frequency in ppb, or none.
    Observe(Option<(f32, f32)>),
}

fn call() -> impl Strategy<Value = Call> {
    let steering = (any::<bool>(), -80.0..80f32)
        .prop_map(|(enabled, pull_ppm)| Call::Steering(Steering { enabled, pull_ppm }));
    let estimate = prop::option::of((-1e5..1e5f32, -8e4..8e4f32)).prop_map(Call::Observe);
    prop_oneof![steering, estimate]
}

proptest! {
    /// The delta leads from `expected` to `observed` around the period, and is the shortest such
    /// step, the negative one at exactly half a period. Any period, odd or even, up to
    /// `u32::MAX`. `observed` lies anywhere, or within two counts of `expected` or of the point
    /// half a period away, where the shortest step changes sign.
    #[test]
    fn signed_delta_is_the_shortest_step_around_the_period(
        period in prop_oneof![1..=16u32, 1..=u32::MAX],
        expected in any::<Index>(),
        aim in 0..3u8,
        anywhere in any::<Index>(),
        offset in -2i64..=2,
    ) {
        let domain = CounterDomain::new(period);
        let expected = expected.index(period as usize) as i64;
        let period = i64::from(period);
        let step = match aim {
            0 => anywhere.index(period as usize) as i64,
            1 => offset,
            _ => period / 2 + offset,
        };
        let observed = (expected + step).rem_euclid(period);
        let delta = domain.signed_delta(observed as u32, expected as u32);
        prop_assert_eq!((expected + delta).rem_euclid(period), observed);
        prop_assert!(-period <= 2 * delta && 2 * delta < period, "delta {}", delta);
    }

    /// The correction takes off the frequency and a tenth of the phase each second, within the
    /// pull range, and says when it is held to that. A disabled servo holds its pull, and an
    /// enabled one starts from it and is not moved by it again.
    #[test]
    fn a_servo_steers_within_its_pull_range(limit in 0.0..60f32, calls in vec(call(), 1..12)) {
        let mut servo = PhaseServo::new(limit);
        let (mut steers, mut asked) = (false, 0.0);
        for call in calls {
            match call {
                Call::Steering(steering) => {
                    servo.set_steering(steering);
                    if !(steers && steering.enabled) {
                        asked = steering.pull_ppm;
                    }
                    steers = steering.enabled;
                }
                Call::Observe(estimate) => {
                    let output = servo.observe(estimate.map(|(phase_ns, frequency_ppb)| {
                        PhaseEstimate { phase_ns, frequency_ppb, time_error_ns: 0, accuracy_ns: 0 }
                    }));
                    if let (true, Some((phase, frequency))) = (steers, estimate) {
                        asked = -frequency / 1e3 - phase / 1e4;
                    }
                    prop_assert_eq!(output, servo.output_ppm());
                }
            }
            prop_assert!((servo.output_ppm() - asked.clamp(-limit, limit)).abs() < 1e-3);
            if (asked.abs() - limit).abs() > 1e-3 {
                prop_assert_eq!(servo.saturated(), asked.abs() > limit);
            }
        }
    }
}
