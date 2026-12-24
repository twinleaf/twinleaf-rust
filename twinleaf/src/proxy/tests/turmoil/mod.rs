//! Scenarios over turmoil's simulated network. A device, the proxy and an
//! app each run on a host of their own, on a virtual clock, and the test
//! cuts, delays and restarts the links between them. The device is the
//! one `tio simulate` runs, over TCP, and samples once a second. The scenarios
//! are in `scenarios`, and the generated fault schedules in `faults`. In
//! `settings` the device is on UDP, which loses single packets.
//!
//! Each scenario runs with several seeds, each on a thread of its own. A
//! seed sets its messages' delays and every random number the run draws, as
//! `seam/turmoil` says, so a run with one seed goes the same way each time,
//! as one test of `faults` checks. `TWINLEAF_TURMOIL_SEED` runs one seed alone.

#[cfg(not(tokio_unstable))]
compile_error!(
    "the turmoil tests need `--cfg tokio_unstable`, under which turmoil seeds each host's runtime"
);

mod cases;
mod faults;
mod recorder;
mod scenarios;
mod settings;
mod trace;

use recorder::{Did, Recorder, STATUS};
use trace::{traced, Traced, Tracer};

use crate::device::Connection;
use crate::proto::DeviceRoute;
use crate::proxy::{server, HostOptions, Listen};
use crate::seam::turmoil::{packets_take, polls, seeded};
use crate::session::ProxyAddress;
use crate::session::Purpose;
use crate::session::{Presence, Receiver, RecvError};
use crate::sim::{Bench, Config};
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{sleep, timeout, Instant};

const DEVICE_PORT: u16 = 7855;
const PROXY_PORT: u16 = 7856;

/// How long one step of a simulation may take in real time. A step takes
/// well under a millisecond. A spawned task that spins fails a run at once,
/// as [`polls`] says, and a host's own future that spins never returns from
/// its step.
const SPIN_LIMIT: Duration = Duration::from_secs(60);

/// What the hosts of one scenario share.
struct World {
    /// What the device was seen to do across its boots, and what reaches into it.
    device: Arc<Recorder>,
    /// Whether a hub child stands at `/1`, read as the device boots.
    child: AtomicBool,
    /// Whether each device withholds its metadata, so a host keeps asking for it, read as it boots.
    withheld: AtomicBool,
    /// How many samples a second the root's status stream takes, read as the device boots.
    rate: AtomicU32,
    /// Whether the hub child is silent.
    silent: AtomicBool,
    boots: AtomicU32,
    /// What the app has reached, for the test to act on between steps.
    phase: AtomicU8,
    /// Set once the proxy listens, which the app waits for before it opens.
    proxy_listens: AtomicBool,
    /// What the hosts and the driver of a case saw, in the order they saw
    /// it, as the checker of `faults` reads it.
    log: Arc<Mutex<Vec<faults::Logged>>>,
}

impl Default for World {
    fn default() -> World {
        let log: Arc<Mutex<Vec<faults::Logged>>> = Arc::default();
        let device = Arc::new(Recorder::default());
        let logging = log.clone();
        device.log(move |boot, did| written(&logging, elapsed(), faults::Event::Device(boot, did)));
        World {
            device,
            child: AtomicBool::default(),
            withheld: AtomicBool::default(),
            rate: AtomicU32::new(1),
            silent: AtomicBool::default(),
            boots: AtomicU32::default(),
            phase: AtomicU8::default(),
            proxy_listens: AtomicBool::default(),
            log,
        }
    }
}

/// The virtual time of the host that runs.
fn elapsed() -> Duration {
    ::turmoil::sim_elapsed().unwrap_or_default()
}

/// Writes `event` to `log` at `at`.
fn written(log: &Mutex<Vec<faults::Logged>>, at: Duration, event: faults::Event) {
    let at = at.as_millis() as u64;
    crate::chan::lock(log).push(faults::Logged { at, event });
}

impl World {
    fn reach(&self, phase: u8) {
        self.phase.store(phase, Ordering::SeqCst);
    }

    /// Writes `event` to the log at the virtual time of the host that saw
    /// it.
    fn write(&self, event: faults::Event) {
        written(&self.log, elapsed(), event);
    }

    /// Writes `event` to the log at `at`, as the driver does between steps.
    fn write_at(&self, at: Duration, event: faults::Event) {
        written(&self.log, at, event);
    }

    /// Silences the hub child, or reboots it to be heard again once it was silent.
    fn silence_child(&self, silent: bool) {
        match (self.silent.swap(silent, Ordering::SeqCst), silent) {
            (false, true) => self.device.ask(child(), "test.silence", &[1]),
            (true, false) => self.device.ask(child(), "dev.reboot", &[]),
            (false, false) | (true, true) => {}
        }
    }
}

fn child() -> DeviceRoute {
    "/1".parse().expect("a route")
}

/// Serves the device on [`DEVICE_PORT`] until its host stops, a boot of its own each time the
/// host starts. What reached into it while it was down is dropped.
async fn device(world: Arc<World>) -> ::turmoil::Result {
    let boot = world.boots.fetch_add(1, Ordering::SeqCst);
    let layout = match world.child.load(Ordering::SeqCst) {
        true => vec![DeviceRoute::root(), child()],
        false => vec![DeviceRoute::root()],
    };
    let config = Config {
        layout: layout.clone(),
        samplerate: world.rate.load(Ordering::SeqCst),
        ..Config::quiet(u64::from(boot) * 2 + 1)
    };
    let mut bench = Bench::new(&config, boot, world.device.clone())?;
    crate::sim::Watch::inject(&*world.device);
    if world.withheld.load(Ordering::SeqCst) {
        layout
            .iter()
            .for_each(|&route| bench.ask(route, "test.metadata.withhold", &[1]));
    }
    if world.silent.load(Ordering::SeqCst) {
        bench.ask(child(), "test.silence", &[1]);
    }
    let listener = crate::sim::Listen::Tcp((Ipv4Addr::UNSPECIFIED, DEVICE_PORT).into())
        .bind()
        .await?;
    crate::sim::serve(bench, listener).await;
    Ok(())
}

/// Hosts the proxy on [`PROXY_PORT`] until its host stops.
async fn proxy(world: Arc<World>) -> ::turmoil::Result {
    let options = HostOptions {
        listen: Listen::AllInterfaces,
        port: PROXY_PORT,
        name: "simulated".to_string(),
        ..HostOptions::default()
    };
    let _proxy = server::host(options).await?;
    world.proxy_listens.store(true, Ordering::SeqCst);
    std::future::pending::<()>().await;
    Ok(())
}

/// How many seeds each scenario runs with.
const SEEDS: u64 = 8;

/// The seeds a scenario runs with, `TWINLEAF_TURMOIL_SEED` alone when it is
/// set, and otherwise 1 to [`SEEDS`].
fn seeds() -> Vec<u64> {
    match std::env::var("TWINLEAF_TURMOIL_SEED") {
        Ok(seed) => vec![seed.parse().expect("a seed")],
        Err(_) => (1..=SEEDS).collect(),
    }
}

/// Runs `scenario` with each of the [`seeds`], each run on a thread of its
/// own whose randomness follows its seed. A run that fails names its seed.
fn each_seed(scenario: impl Fn(u64) + Sync) {
    for seed in seeds() {
        let _seed = Seed(seed);
        seeded(seed, || scenario(seed));
    }
}

/// Names the seed of a scenario that fails, so it can be run alone.
struct Seed(u64);

impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("the scenario failed with TWINLEAF_TURMOIL_SEED={}", self.0);
        }
    }
}

/// A simulation of `world` with the device and the proxy on their hosts,
/// whose network follows `seed`. It installs the [`Tracer`].
fn simulation(world: &Arc<World>, seed: u64) -> ::turmoil::Sim<'static> {
    Tracer::install();
    let mut sim = ::turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .rng_seed(seed)
        .build();
    let serving = world.clone();
    sim.host("device", move || device(serving.clone()));
    let hosting = world.clone();
    sim.host("proxy", move || proxy(hosting.clone()));
    sim
}

/// Steps `sim` until the app reaches `phase`.
fn step_until(sim: &mut ::turmoil::Sim<'_>, world: &World, phase: u8) {
    while world.phase.load(Ordering::SeqCst) < phase {
        assert!(
            !sim.step().expect("a step"),
            "the app finished before phase {phase}"
        );
    }
}

/// A watch from a thread of its own on the steps of a simulation. It ends
/// the test process when one step takes longer than [`SPIN_LIMIT`] of real
/// time, as a host's own future that spins never gives its step back, and
/// says how to run the simulation alone. A run is as slow as the machine it
/// runs on, so the watch bounds each step and not the run. Dropping it ends
/// the watch.
struct Watchdog {
    stepped: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watchdog {
    /// Watches a simulation that `rerun`, set in the environment, runs alone.
    fn new(rerun: String) -> Watchdog {
        let (stepped, steps) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::spawn(move || loop {
            match steps.recv_timeout(SPIN_LIMIT) {
                Ok(()) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    // The test harness captures `eprintln!`, and loses what
                    // it holds when the process exits.
                    use std::io::Write;
                    let spun = format!(
                        "a turmoil step spun for {SPIN_LIMIT:?} of real time, run it alone with {rerun}"
                    );
                    let _ = writeln!(std::io::stderr(), "{spun}");
                    std::process::exit(101);
                }
            }
        });
        Watchdog {
            stepped: Some(stepped),
            thread: Some(thread),
        }
    }

    /// Takes one step of `sim`, and returns whether the simulation ended.
    fn step(&self, sim: &mut ::turmoil::Sim<'_>) -> ::turmoil::Result<bool> {
        let ended = sim.step();
        if let Some(stepped) = &self.stepped {
            let _ = stepped.send(());
        }
        ended
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        drop(self.stepped.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Runs `sim`, the scenario of `seed`, to its end under a [`Watchdog`].
fn run_to_end(sim: &mut ::turmoil::Sim<'_>, seed: u64) {
    let watchdog = Watchdog::new(format!("TWINLEAF_TURMOIL_SEED={seed}"));
    while !watchdog.step(sim).expect("a step") {}
}

/// Opens the device over TCP as [`open_at`] does.
async fn open(world: &World) -> std::io::Result<Connection> {
    open_at(world, &format!("tcp://device:{DEVICE_PORT}")).await
}

/// Opens the device at `url` through the proxy, as an app does, once the
/// proxy listens.
async fn open_at(world: &World, url: &str) -> std::io::Result<Connection> {
    while !world.proxy_listens.load(Ordering::SeqCst) {
        sleep(Duration::from_millis(10)).await;
    }
    let proxy = ProxyAddress {
        url: format!("tcp://proxy:{PROXY_PORT}"),
        ensure: None,
    };
    Connection::open_at_async(&proxy, url, Purpose::Use, Duration::from_secs(10)).await
}

/// Waits up to `within` for a presence `matches` accepts, and returns how
/// long it took.
async fn wait_for(
    presence: &Receiver<Presence>,
    within: Duration,
    matches: impl Fn(&Presence) -> bool,
) -> Duration {
    let started = Instant::now();
    let waiting = async {
        loop {
            match presence.recv_async().await {
                Ok(seen) if matches(&seen) => return,
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(error) => panic!("the presence ended with {error:?}"),
            }
        }
    };
    match timeout(within, waiting).await {
        Ok(()) => started.elapsed(),
        Err(_) => panic!("no matching presence within {within:?}"),
    }
}

fn alive(presence: &Presence) -> bool {
    matches!(presence, Presence::Alive { .. })
}

fn lost(presence: &Presence) -> bool {
    matches!(presence, Presence::Lost { .. })
}

/// How many cases the determinism check of `faults` runs twice.
const REPLAYED: usize = 4;
