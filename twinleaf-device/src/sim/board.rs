//! The entries a simulated device adds after the standard table, declared as a firmware board
//! declares its own, and the task that moves the ramp.

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use twinleaf_proto::rpc::RpcError;

use super::simulated::{Config, STREAMS};
use crate::device::Refusal;
use crate::rpc::{finite, Publish};
use crate::timeline::clock::{self, Clocks, Period};
use crate::{diagnostics, plan, report, settings, timeline};

/// Timer clocks in a second.
const CLOCK: Clocks = Clocks(10_000);
/// Nanoseconds between the ramp's steps at each `ramp.pace`, none where it stands still.
const PACES: [Option<u64>; 3] = [None, Some(1_000_000_000), Some(250_000_000)];
/// Nanoseconds between the thermostat's steps.
const HEAT_STEP_NS: u64 = 100_000_000;
/// Seconds in each of its steps.
const HEAT_STEP_S: f32 = 0.1;
/// The most steps it catches up at once, an hour's.
const HEAT_STEPS: u64 = 36_000;
/// The plant's temperature unheated, in °C.
const AMBIENT: f32 = 20.0;
/// Degrees each mW holds the plant above ambient.
const HEAT_GAIN: f32 = 0.05;
/// Seconds the plant takes to come within 1/e of where its drive holds it.
const HEAT_LAG_S: f32 = 30.0;
/// Degrees from its setpoint within which the thermostat's loop is locked.
const LOCK_BAND: f32 = 0.5;
/// Timer clocks in a second, as the board reports them.
fn clock_rate() -> u32 {
    CLOCK.0 as u32
}

/// Devices this process has simulated.
pub(super) static DEVICES: AtomicU32 = AtomicU32::new(0);

/// Refuses a value that is negative or not finite.
fn nonnegative(value: f64) -> Result<f64, RpcError> {
    match value.is_finite() && value >= 0.0 {
        true => Ok(value),
        false => Err(RpcError::Range),
    }
}

/// Refuses a value that is not finite or not above zero.
fn positive(value: f64) -> Result<f64, RpcError> {
    match value.is_finite() && value > 0.0 {
        true => Ok(value),
        false => Err(RpcError::Range),
    }
}

plan! {
    /// The waves the streams carry.
    pub(super) struct Test(samplerate: u32, aux_rate: u32, amplitude: f64, frequency: f64, noise: f64) {
        /// Volts at the crest.
        request amplitude as "test.amplitude": f64 = *amplitude, checked(nonnegative);
        /// Its frequency, in Hz.
        request frequency as "test.frequency": f64 = *frequency, checked(nonnegative);
        /// Volts of noise.
        request noise as "test.noise": f64 = *noise, checked(nonnegative);
        /// The status the status stream carries.
        request status as "test.status": u8 = 0;
        /// Whether the waves run.
        request enable as "test.enable": bool = true;
    }
}

plan! {
    /// How the status stream decimates, so that a host sees its rows hold its samples.
    pub(super) struct Rows {
        /// Status samples each row stands for.
        request decimation as "status.data.decimation": u32 = 1, 1..=1000, persistent;
    }
}

plan! {
    /// `test.go`, which moves nothing.
    pub(super) struct Go {
        /// Runs.
        action go as "test.go" resets;
    }
}

plan! {
    /// The decay each captured shot follows.
    pub(super) struct Fid(frequency: f64, t2: f64, amplitude: f64, noise: f64) {
        /// The precession frequency, in Hz.
        request frequency as "fid.frequency": f64 = *frequency, checked(nonnegative);
        /// Seconds the envelope takes to fall to 1/e.
        request t2 as "fid.t2": f64 = *t2, checked(positive);
        /// Volts at the start of the shot.
        request amplitude as "fid.amplitude": f64 = *amplitude, checked(nonnegative);
        /// Volts of noise in each sample.
        request noise as "fid.noise": f64 = *noise, checked(nonnegative);
    }
}

/// One shot's decay as the board's entries set it.
#[derive(Clone, Copy)]
pub struct Decay {
    /// Volts at the start of the shot.
    pub amplitude: f64,
    /// Seconds the envelope takes to fall to 1/e.
    pub t2: f64,
    /// Volts of noise in each sample, one standard deviation.
    pub noise: f64,
}

impl Decay {
    /// The envelope `t` seconds into the shot, in volts.
    pub(super) fn envelope(&self, t: f64) -> f64 {
        self.amplitude * (-t / self.t2).exp()
    }
}

plan! {
    /// A load driven at a current.
    pub(super) struct Load as "load" refuse {
        /// The current through it.
        request current: f32 ["mA", step 0.5] = 10.0, 0.0..=100.0, persistent;
        /// Its resistance.
        request resistance: f32 ["ohm"] = 20.0, 1.0..=1000.0;
        /// The power it takes. A write moves the current.
        view power: f32 ["mW"] = current * current * resistance / 1000.0,
            put current = |power| (power * 1000.0 / resistance).sqrt();
    }
}

/// Whether the ramp's task runs, between which levels and how fast.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Sweep {
    enable: bool,
    most: u32,
    least: u32,
    pace: u8,
}

impl Sweep {
    /// `level` held between the least and the most, the least winning.
    fn holds(self, level: u32) -> u32 {
        level.min(self.most).max(self.least)
    }
}

/// The ramp's sweep and its level, which the task steps while the sweep is enabled and a host
/// sets while it stands, held within the sweep's limits either way.
#[derive(Default)]
pub(super) struct Sweeping(Mutex<(Sweep, u32)>);

impl Sweeping {
    /// The sweep and the level, held while the guard lives.
    fn held(&self) -> MutexGuard<'_, (Sweep, u32)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Publish<Sweep> for Sweeping {
    fn publish(&self, sweep: Sweep) {
        let mut held = self.held();
        *held = (sweep, sweep.holds(held.1));
    }
}

impl Sweeping {
    /// Set the level by hand within the limits, which the sweep refuses while it runs.
    fn set(&self, level: u32) -> Result<(), Refusal> {
        let mut held = self.held();
        if held.0.enable {
            return Err(Refusal::new(RpcError::ReadOnly, "ramp.enable"));
        }
        held.1 = held.0.holds(level);
        Ok(())
    }
}

plan! {
    /// The limits and pace of a level a task sweeps while it is enabled.
    pub(super) struct Ramp(sweeping: Arc<Sweeping>) as "ramp" refuse {
        /// Whether the task sweeps the level.
        request enable: bool [confirm true] = false;
        /// The most the level takes.
        request most: u32 ["V", caps "ramp.level"] = 8, 0..=10;
        /// The least it takes.
        request least: u32 ["V", floors "ramp.level"] = 2, 0..=10;
        /// How fast the task steps it.
        request pace: u8 [choice("still", "slow", "fast")] = 1, 0..=2;
        /// The sweep the task runs.
        output sweep: Sweep { enable, most, least, pace } => sweeping;
    }
}

report! {
    /// The level the ramp's task sweeps, and the task as it reports itself.
    pub(super) struct Swept(sweeping: Arc<Sweeping>, counted: AtomicU32) as "ramp" {
        let now = *sweeping.held();
        /// Which limits of its sweep the level is at.
        limits: u8 [bits("at the least", "at the most"), derived] =
            u8::from(now.1 == now.0.least) | u8::from(now.1 == now.0.most) << 1,
        /// The level, the task's while the sweep is enabled.
        level: u32 ["V", 0..=10, owned by "ramp.enable"] = now.1 => |level| sweeping.set(level),
        /// Times the sweep it runs has turned round at a limit, none at rest.
        turns: u32 = counted,
    }
}

/// How the thermostat drives the heater.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) enum Mode {
    /// Off, at no drive.
    #[default]
    Off,
    /// Its loop drives the heater toward the setpoint.
    Auto,
    /// A host drives the heater by hand.
    Manual,
    /// Its sensor is unplugged, so nothing drives the heater whatever a host asks.
    Inhibited,
}

/// The loop the thermostat runs.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Control {
    mode: Mode,
    setpoint: f32,
    kp: f32,
    ki: f32,
    max: f32,
}

/// The heater's drive under its loop, its integrator, and how far it holds the plant above
/// ambient, as of its last step.
#[derive(Clone, Copy, Default)]
pub(super) struct Heater {
    control: Control,
    power: f32,
    integral: f32,
    rise: f32,
    stepped_ns: Option<u64>,
}

impl Heater {
    /// The plant's temperature, in °C.
    fn temperature(&self) -> f32 {
        AMBIENT + self.rise
    }

    /// One step of the loop, the drive within its most and the integrator tracking it, and of
    /// the plant the drive warms.
    fn stepped(self) -> Self {
        let Control {
            mode,
            setpoint,
            kp,
            ki,
            max,
        } = self.control;
        let error = setpoint - self.temperature();
        let (power, integral) = match mode {
            Mode::Off | Mode::Inhibited => (0.0, self.integral),
            Mode::Manual => (self.power, self.integral),
            Mode::Auto => {
                let power = (kp * error + self.integral + ki * error * HEAT_STEP_S).clamp(0.0, max);
                (power, power - kp * error)
            }
        };
        let rise = self.rise + HEAT_STEP_S * (HEAT_GAIN * power - self.rise) / HEAT_LAG_S;
        Self {
            power,
            integral,
            rise,
            ..self
        }
    }
}

/// The heater, which a host drives by hand in manual, its loop in auto, and nothing while off,
/// pegged at its most either way.
#[derive(Default)]
pub(super) struct Heating(Mutex<Heater>);

impl Heating {
    /// The heater, held while the guard lives.
    fn held(&self) -> MutexGuard<'_, Heater> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Publish<Control> for Heating {
    fn publish(&self, control: Control) {
        let mut heater = self.held();
        let power = match control.mode {
            Mode::Off | Mode::Inhibited => 0.0,
            Mode::Auto | Mode::Manual => heater.power.min(control.max),
        };
        let integral = match control.mode == heater.control.mode {
            true => heater.integral,
            false => power - control.kp * (control.setpoint - heater.temperature()),
        };
        *heater = Heater {
            control,
            power,
            integral,
            ..*heater
        };
    }
}

impl Heating {
    /// Drive the heater by hand within its most, which only manual takes.
    fn set(&self, power: f32) -> Result<(), Refusal> {
        let power = finite(power)?;
        let mut heater = self.held();
        match heater.control.mode {
            Mode::Manual => {
                heater.power = power.max(0.0).min(heater.control.max);
                Ok(())
            }
            Mode::Off | Mode::Auto => Err(Refusal::new(RpcError::ReadOnly, "therm.control.manual")),
            Mode::Inhibited => Err(Refusal::new(RpcError::ReadOnly, "therm.sensor.unplugged")),
        }
    }
}

plan! {
    /// The loop that holds the heater's plant at a setpoint, by its controls' familiar names.
    pub(super) struct Thermostat(heating: Arc<Heating>) as "therm" refuse {
        /// Whether its loop runs.
        request enable as "control.enable": bool = false;
        /// Whether a host drives the heater by hand, loop or no loop.
        request manual as "control.manual": bool = false;
        /// The temperature its loop holds.
        request setpoint as "control.setpoint": f32 ["°C"] = 40.0, checked(finite), persistent;
        /// The drive each degree short of the setpoint adds.
        request kp as "control.Kp": f32 ["mW/°C"] = 20.0, checked(finite), persistent;
        /// The drive each degree short adds each second.
        request ki as "control.Ki": f32 ["mW/°C/s"] = 2.0, checked(finite), persistent;
        /// The most the heater is driven.
        request max as "heater.power.max": f32 ["mW", caps "therm.heater.power"] = 1000.0, 0.0..=1000.0, persistent;
        /// Whether its sensor is unplugged, which stops the heater in every mode.
        request unplugged as "sensor.unplugged": bool = false;
        mode = match (unplugged, manual, enable) {
            (true, true | false, true | false) => Mode::Inhibited,
            (false, true, true | false) => Mode::Manual,
            (false, false, true) => Mode::Auto,
            (false, false, false) => Mode::Off,
        };
        /// The loop its task runs.
        output control: Control { mode, setpoint, kp, ki, max } => heating;
    }
}

report! {
    /// The heater's drive and the temperature it warms its plant to.
    pub(super) struct Heated(heating: Arc<Heating>) as "therm" {
        let heater = *heating.held();
        /// The drive, a host's in manual and the loop's in auto.
        power as "heater.power": f32 ["mW", 0.0..=1000.0] = heater.power => |power| heating.set(power),
        /// The plant's temperature, which an unplugged sensor reads as not a number.
        temperature: f32 ["°C", derived] = match heater.control.mode {
            Mode::Inhibited => f32::NAN,
            Mode::Off | Mode::Auto | Mode::Manual => heater.temperature(),
        },
    }
}

timeline! {
    /// Two pulses a gap apart, and what the shot leaves after them.
    pub(super) struct Shot (first: Clocks, gap: Clocks, second: Clocks) {
        first:  from start, lasting first;
        second: from first.end + gap, lasting second;
        rest:   from second.end, to end, fills;
    }
}

plan! {
    /// Two pulses in each shot.
    pub(super) struct Timed as "shot" hold {
        /// Shots a second.
        request rate: u32 ["Hz"] = 100, 1..=1000;
        /// The first pulse's length, in clocks.
        request first: Clocks = Clocks(40);
        /// The second pulse's length, in clocks.
        request second: Clocks = Clocks(20);
        /// The clocks between the pulses, for developers.
        request gap: Clocks = Clocks(2), privileged;
        period = clock::exact(Period::root(CLOCK), rate).map_err(|_| "shot.rate does not divide the clock")?;
        schedule = Shot::solve(period, first, gap, second)?;
        /// When the second pulse starts, in clocks.
        view second_start as "second.start": i32 = schedule.second.start().0;
        /// The clocks the pulses leave of the shot.
        view rest: i32 = schedule.rest.length().0;
    }
}

report! {
    /// The timer the shot counts in.
    pub(super) struct Timer as "timer" {
        /// Clocks it counts a second.
        rate: u32 ["Hz"] = clock_rate,
    }
}

diagnostics! {
    /// The simulator's counters, for developers.
    pub(super) struct Counters as "sim" {
        /// Devices the process has simulated.
        devices: u32 = &DEVICES,
    }
}

settings! {
    /// Every entry the board adds, in table order.
    pub struct Board(config: &Config, sweeping: Arc<Sweeping>, heating: Arc<Heating>) streams(STREAMS) {
        test: Test = Test::new(config.samplerate, config.aux_rate, config.amplitude, config.frequency, config.noise),
        rows: Rows = Rows::new(),
        go: Go = Go::new(),
        fid: Fid = Fid::new(config.fid_frequency, config.fid_t2, config.fid_amplitude, config.fid_noise),
        load: Load = Load::new(),
        ramp: Ramp = Ramp::new(sweeping.clone()),
        swept: Swept = Swept::new(sweeping, AtomicU32::new(0)),
        shot: Timed = Timed::new(),
        therm: Thermostat = Thermostat::new(heating.clone()),
        heated: Heated = Heated::new(heating),
        timer: Timer = Timer::new(),
        counters: Counters = Counters::new(),
    }
}

impl Board {
    /// Samples a second the sine and status streams take.
    pub fn samplerate(&self) -> u32 {
        self.test.samplerate
    }

    /// Status samples each row of the status stream stands for.
    pub fn status_decimation(&self) -> NonZeroU32 {
        NonZeroU32::new(self.rows.decimation()).expect("a decimation is at least one")
    }

    /// Samples a second the aux stream takes.
    pub fn aux_rate(&self) -> u32 {
        self.test.aux_rate
    }

    /// The sine's amplitude, in V.
    pub fn amplitude(&self) -> f64 {
        self.test.amplitude()
    }

    /// The sine's frequency, in Hz.
    pub fn frequency(&self) -> f64 {
        self.test.frequency()
    }

    /// White noise on the sine, in V/sqrt(Hz).
    pub fn noise(&self) -> f64 {
        self.test.noise()
    }

    /// The status the status stream carries.
    pub fn status(&self) -> u8 {
        self.test.status()
    }

    /// The thermostat's state and faults, as the status stream's named columns hold them.
    pub fn thermostat(&self) -> [u8; 2] {
        let heater = *self.heated.heating.held();
        let locked = (heater.control.setpoint - heater.temperature()).abs() <= LOCK_BAND;
        let state = match (heater.control.mode, locked) {
            (Mode::Auto, true) => 2,
            (Mode::Auto, false) => 1,
            (Mode::Off | Mode::Manual | Mode::Inhibited, true | false) => 0,
        };
        [state, u8::from(heater.control.mode == Mode::Inhibited)]
    }

    /// The precession frequency the shots wander about, in Hz.
    pub fn fid_frequency(&self) -> f64 {
        self.fid.frequency()
    }

    /// One shot's decay as the entries set it.
    pub fn decay(&self) -> Decay {
        Decay {
            amplitude: self.fid.amplitude(),
            t2: self.fid.t2(),
            noise: self.fid.noise(),
        }
    }

    /// Steps the thermostat's loop and the plant it warms to `now_ns`, a step a period from its
    /// first, catching up at most [`HEAT_STEPS`] at once.
    pub(super) fn warm(&self, now_ns: u64) {
        let mut heater = self.heated.heating.held();
        let since = heater.stepped_ns.unwrap_or(now_ns);
        let steps = ((now_ns - since) / HEAT_STEP_NS).min(HEAT_STEPS);
        *heater = (0..steps).fold(*heater, |heater, _| heater.stepped());
        heater.stepped_ns = Some(now_ns - (now_ns - since) % HEAT_STEP_NS);
    }
}

/// The task that sweeps `ramp.level` a step a period from the least to the most and back, counting its turns.
#[derive(Default)]
pub(super) struct Ramping {
    enabled: bool,
    started_ns: u64,
}

impl Ramping {
    /// Steps the level of `board`'s sweep to where it is by `now_ns`, counting its turns from
    /// when the sweep was enabled.
    pub(super) fn run(&mut self, board: &Board, now_ns: u64) {
        let (sweep, _) = *board.swept.sweeping.held();
        if !core::mem::replace(&mut self.enabled, sweep.enable) && sweep.enable {
            self.started_ns = now_ns;
        }
        let swept = sweep.enable.then_some(sweep).and_then(|sweep| {
            let period = PACES.get(usize::from(sweep.pace)).copied().flatten()?;
            let span = u64::from(sweep.most.saturating_sub(sweep.least));
            let steps = (now_ns - self.started_ns) / period;
            let at = steps.checked_rem(2 * span).unwrap_or(0);
            let level = sweep.least + at.min(2 * span - at) as u32;
            Some((level, steps.checked_div(span).unwrap_or(0) as u32))
        });
        let (level, turns) = swept.unzip();
        (board.swept.counted).store(turns.unwrap_or(0), Ordering::Relaxed);
        if let Some(level) = level {
            board.swept.sweeping.held().1 = level;
        }
    }
}
