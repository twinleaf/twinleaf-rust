//! The entries a simulated device adds after the standard table, declared as a firmware board
//! declares its own, and the task that moves the ramp.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;

use twinleaf::proto::rpc::RpcError;
use twinleaf_device::declare::{Counted, Take};
use twinleaf_device::device::{Action, Announcer, Entry, Group};
use twinleaf_device::rpc::{Publish, RpcSpec, Setting};
use twinleaf_device::timeline::clock::{self, Clocks, Period};
use twinleaf_device::{diagnostics, plan, report, settings, timeline};

use crate::SimulateCli;

/// Timer clocks in a second.
const CLOCK: Clocks = Clocks(10_000);
/// Nanoseconds between the ramp's steps at each `ramp.pace`, none where it stands still.
const PACES: [Option<u64>; 3] = [None, Some(1_000_000_000), Some(250_000_000)];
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

settings! {
    /// The waves the streams carry.
    pub(super) struct Test(cli: &SimulateCli) {
        amplitude: Setting<f64> = Setting::new("test.amplitude", cli.amplitude).checked(nonnegative),
        frequency: Setting<f64> = Setting::new("test.frequency", cli.frequency).checked(nonnegative),
        noise: Setting<f64> = Setting::new("test.noise", cli.noise).checked(nonnegative),
        status: Setting<u8> = Setting::new("test.status", 0),
        enable: Setting<bool> = Setting::new("test.enable", true),
    }
    keeps {
        samplerate: u32 = cli.samplerate,
    }
}

/// `test.go`, which only says it ran.
pub(super) struct Go;

impl Action for Go {
    fn spec(&self) -> RpcSpec {
        RpcSpec::action("test.go")
    }

    fn run(&mut self, _to: &mut Announcer<'_>) -> Result<(), RpcError> {
        terminal_println!("test.go action invoked");
        Ok(())
    }
}

impl Group for Go {
    fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
        visit(Entry::Action(self));
    }
}

impl Counted for Go {
    const ENTRIES: usize = 1;
}

settings! {
    /// The decay each captured shot follows.
    pub(super) struct Fid(cli: &SimulateCli) {
        frequency: Setting<f64> = Setting::new("fid.frequency", cli.fid_frequency).checked(nonnegative),
        t2: Setting<f64> = Setting::new("fid.t2", cli.fid_t2).checked(positive),
        amplitude: Setting<f64> = Setting::new("fid.amplitude", cli.fid_amplitude).checked(nonnegative),
        noise: Setting<f64> = Setting::new("fid.noise", cli.fid_noise).checked(nonnegative),
    }
}

/// One shot's decay as the board's entries set it.
#[derive(Clone, Copy)]
pub(super) struct Decay {
    /// Volts at the start of the shot.
    pub(super) amplitude: f64,
    /// Seconds the envelope takes to fall to 1/e.
    pub(super) t2: f64,
    /// Volts of noise in each sample, one standard deviation.
    pub(super) noise: f64,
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
        request current: f32 ["mA"] = 10.0, 0.0..=100.0, persistent;
        /// Its resistance.
        request resistance: f32 ["ohm"] = 20.0, 1.0..=1000.0;
        /// The power it takes. A write moves the current.
        view power: f32 ["mW"] (current, resistance) = current * current * resistance / 1000.0,
            put current (resistance) = |power| (power * 1000.0 / resistance).sqrt();
    }
}

/// Whether the ramp's task runs, between which levels and how fast, as it is signalled.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Sweep {
    enable: bool,
    most: u32,
    least: u32,
    pace: u8,
}

plan! {
    /// A level a task sweeps between two limits while it is enabled.
    pub(super) struct Ramp(stepped: Mutex<Option<u32>>, swept: Mutex<Option<Sweep>>) as "ramp" refuse {
        /// Whether the task sweeps the level.
        request enable: bool [confirm true] = false;
        /// The level, the task's while it is enabled.
        request level: u32 ["V", owned by "ramp.enable"] = 2, 0..=10;
        /// The most the level takes.
        request most: u32 ["V", caps level] = 8, 0..=10;
        /// The least it takes.
        request least: u32 ["V", floors level] = 2, 0..=10;
        /// How fast the task steps it.
        request pace: u8 [choice("still", "slow", "fast")] = 1, 0..=2;
        /// The sweep the task runs.
        output sweep: Sweep (enable, most, least, pace) => swept;
        input stepped => level;
    }
}

report! {
    /// The ramp's task, as it reports itself.
    pub(super) struct Swept(counted: AtomicU32) as "ramp" {
        /// Times the sweep it runs has turned round at a limit, none at rest.
        turns: u32 = counted,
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
        period (rate) = clock::exact(Period::root(CLOCK), rate).map_err(|_| "shot.rate does not divide the clock")?;
        schedule (period, first, gap, second) = Shot::solve(period, first, gap, second)?;
        /// When the second pulse starts, in clocks.
        view second_start as "second.start": i32 (schedule) = schedule.second.start().0;
        /// The clocks the pulses leave of the shot.
        view rest: i32 (schedule) = schedule.rest.length().0;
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
    pub(super) struct Board(cli: &SimulateCli) {
        test: Test = Test::new(cli),
        go: Go = Go,
        fid: Fid = Fid::new(cli),
        load: Load = Load::new(),
        ramp: Ramp = Ramp::new(Mutex::new(None), Mutex::new(None)),
        swept: Swept = Swept::new(AtomicU32::new(0)),
        shot: Timed = Timed::new(),
        timer: Timer = Timer::new(),
        counters: Counters = Counters::new(),
    }
}

impl Board {
    /// Samples a second the sine and status streams take.
    pub(super) fn samplerate(&self) -> u32 {
        self.test.samplerate
    }

    pub(super) fn amplitude(&self) -> f64 {
        self.test.amplitude.get()
    }

    pub(super) fn frequency(&self) -> f64 {
        self.test.frequency.get()
    }

    pub(super) fn noise(&self) -> f64 {
        self.test.noise.get()
    }

    pub(super) fn status(&self) -> u8 {
        self.test.status.get()
    }

    /// The precession frequency the shots wander about, in Hz.
    pub(super) fn fid_frequency(&self) -> f64 {
        self.fid.frequency.get()
    }

    pub(super) fn decay(&self) -> Decay {
        Decay {
            amplitude: self.fid.amplitude.get(),
            t2: self.fid.t2.get(),
            noise: self.fid.noise.get(),
        }
    }
}

/// The task that sweeps `ramp.level` a step a period from the least to the most and back, counting its turns.
#[derive(Default)]
pub(super) struct Ramping {
    sweep: Option<Sweep>,
    started_ns: u64,
    level: Option<u32>,
}

impl Ramping {
    /// Takes the sweep `board` last signalled, and signals the level and turns it is at by `now_ns`.
    pub(super) fn run(&mut self, board: &Board, now_ns: u64) {
        if let Some(sweep) = board.ramp.swept.try_take() {
            if !self.sweep.is_some_and(|was| was.enable) {
                (self.started_ns, self.level) = (now_ns, None);
            }
            self.sweep = Some(sweep);
        }
        let swept = self.sweep.filter(|sweep| sweep.enable).and_then(|sweep| {
            let period = PACES.get(usize::from(sweep.pace)).copied().flatten()?;
            let span = u64::from(sweep.most.saturating_sub(sweep.least));
            let steps = (now_ns - self.started_ns) / period;
            let at = steps.checked_rem(2 * span).unwrap_or(0);
            let level = sweep.least + at.min(2 * span - at) as u32;
            Some((level, steps.checked_div(span).unwrap_or(0) as u32))
        });
        let (level, turns) = swept.unzip();
        (board.swept.counted).store(turns.unwrap_or(0), Ordering::Relaxed);
        if let Some(level) = level.filter(|&level| self.level.replace(level) != Some(level)) {
            board.ramp.stepped.publish(level);
        }
    }
}
