//! A device's settings as two apps of one proxy hold them, while single
//! packets between the device and the proxy are lost, delayed and overtaken.
//!
//! What the apps hold is compared with what the device sent before the
//! network touched it, so nothing here models the device or the proxy. A
//! [`Boot`] keeps what the entries held as the device came up, and every
//! packet after.
//!
//! # Laws
//!
//! 1. The settings an app holds at a version are those the device held at
//!    it, with every entry a host may cache that their table lists and no
//!    other. The version ends a commit. An entry may hold a later value, as
//!    the host keeps a read of a device that never held still at the version
//!    the read began at.
//! 2. The version an app holds never goes back within a session.
//! 3. Each change an app hears is one the device announced.
//! 4. Over a link that keeps every packet and their order, an app whose
//!    write returns holds settings as new as the write, and the reply is
//!    their value of the entry.
//! 5. Once the link is whole, each app comes to hold what the device holds,
//!    read with the table the device has now, and stream metadata of the
//!    device's session.
//! 6. What the device and the proxy say to each other keeps the contract of
//!    [`contract::check`].
//!
//! An announcement does not name its session, so a host takes one of a new
//! boot that comes ahead of the boot's first heartbeat for one of the boot
//! before. Laws 1 and 2 judge no settings of a boot that has ended.

use super::cases::{case_seeds, on_threads, runner, shrinks};
use super::*;
use crate::proto::rpc::RpcMetaFlags;
use crate::session::{MetadataState, SettingChange, Settings};
use crate::sim::{Asks, Event, Watch};
use crate::tio::packet::{Packet, Payload};
use futures_util::stream::{FuturesUnordered, StreamExt};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use twinleaf_device::sim::simulated::PASSWORD;
use twinleaf_proto::contract::{self, Observed, Sender};

/// How many cases a run takes unless `TWINLEAF_TURMOIL_CASES` says.
const CASES: u64 = 64;

/// How long the apps may take to catch up once the link is whole, in milliseconds.
const CATCH_UP: u64 = 60_000;

/// Longer than an app waits for a reply, in milliseconds.
const CALLS_END: u64 = 3_500;

type Values = BTreeMap<String, Vec<u8>>;

/// An announcement the device sent.
struct Announced {
    version: u32,
    name: String,
    value: Vec<u8>,
    ends: bool,
}

/// One boot of the device, from the moment its port opens.
#[derive(Default)]
struct Boot {
    session: u32,
    /// Its `settings.version` then.
    version: u32,
    /// What each entry a host may cache and read held then.
    held: Values,
    announced: Vec<Announced>,
    said: Vec<(Sender, Packet)>,
}

impl Boot {
    /// What the entries held at `version`, or `None` unless a commit ended there.
    fn at(&self, version: u32) -> Option<Values> {
        let mut held = self.held.clone();
        let mut ended = version == self.version;
        for announced in &self.announced {
            if announced.version > version {
                break;
            }
            if let Some(value) = held.get_mut(&announced.name) {
                value.clone_from(&announced.value);
            }
            ended = announced.version == version && announced.ends;
        }
        ended.then_some(held)
    }

    fn latest(&self) -> u32 {
        self.announced
            .last()
            .map_or(self.version, |last| last.version)
    }

    /// Every way what was said breaks the contract.
    fn broken(&self) -> Vec<contract::Violation> {
        let said = self.said.iter().map(|(sender, packet)| Observed {
            arrival_ns: 0,
            route: packet.route(),
            sender: *sender,
            packet: packet.framing(),
        });
        contract::check(&said.collect::<Vec<_>>())
    }
}

/// Every boot of the device, the last one running, and what it is asked from within.
#[derive(Default)]
struct Truth {
    boots: Mutex<Vec<Boot>>,
    asks: Asks,
}

impl Watch for Truth {
    fn saw(&self, _boot: u32, event: Event<'_>) {
        let (sender, packet) = match event {
            Event::Received(packet) => (Sender::Host, packet),
            Event::Sent(packet) => (Sender::Device, packet),
            _ => return,
        };
        let mut boots = crate::chan::lock(&self.boots);
        let boot = boots.last_mut().expect("a boot");
        if let Payload::Setting(setting) = packet.payload() {
            boot.announced.push(Announced {
                version: setting.seq.expect("a numbered announcement"),
                name: setting.name_str().expect("a name").to_string(),
                value: setting.reply.to_vec(),
                ends: setting.ends,
            });
        }
        boot.said.push((sender, packet.clone()));
    }

    fn inject(&self) -> Vec<Packet> {
        self.asks.inject()
    }
}

/// Serves the device over UDP, a boot of its own each time its host starts.
async fn device(truth: Arc<Truth>) -> ::turmoil::Result {
    let number = {
        let mut boots = crate::chan::lock(&truth.boots);
        boots.push(Boot::default());
        boots.len() as u32
    };
    let config = Config {
        samplerate: 100,
        ..Config::quiet(u64::from(number) * 2 + 1)
    };
    let mut bench = Bench::new(&config, number, truth.clone())?;
    let board = bench.devices()[0];
    let session = board.session().value();
    let cached = |bits| {
        let flags = RpcMetaFlags::from_meta(bits);
        flags.contains(RpcMetaFlags::READABLE | RpcMetaFlags::ANNOUNCED)
            && !flags.contains(RpcMetaFlags::CAPTURE)
    };
    let table = board.sim.device().table().iter();
    let names = table.filter(|spec| cached(spec.metadata()));
    let names: Vec<&str> = names.map(|spec| spec.name).collect();
    let mut call = |name: &str, args: &[u8]| bench.call(DeviceRoute::root(), name, args).ok();
    call("dev.priv", PASSWORD.as_bytes()).expect("an unlock");
    let mut read = |name: &str| call(name, &[]);
    let held = names
        .iter()
        .filter_map(|name| Some((name.to_string(), read(name)?)));
    let mut held: Values = held.collect();
    call("dev.priv.lock", &[]).expect("a lock");
    let mut read = |name: &str| call(name, &[]);
    held.insert("rpc.hash".to_string(), read("rpc.hash").expect("a hash"));
    let version = read("settings.version").expect("a count");
    let version = version.try_into().expect("four bytes");
    bench.up.clear();
    *crate::chan::lock(&truth.boots).last_mut().expect("a boot") = Boot {
        session,
        version: u32::from_le_bytes(version),
        held,
        ..Boot::default()
    };
    let address = (Ipv4Addr::UNSPECIFIED, DEVICE_PORT).into();
    let listener = crate::sim::Listen::Udp(address).bind().await?;
    crate::sim::serve(bench, listener).await;
    Ok(())
}

/// Something an app saw.
enum Seen {
    /// Settings, and the session of the device as they came.
    Settings(Arc<Settings>, u32),
    Change(SettingChange),
    /// Its write of `value` to `name` returned `reply`.
    Wrote {
        name: &'static str,
        value: Vec<u8>,
        reply: Vec<u8>,
    },
}

/// An app, the writes it has yet to send and what it saw, in order.
#[derive(Default)]
struct Client {
    writes: Mutex<Vec<(&'static str, Vec<u8>)>>,
    seen: Mutex<Vec<Seen>>,
    /// The session its stream metadata is of.
    described: AtomicU32,
}

impl Client {
    /// The settings it holds now.
    fn holds(&self) -> Option<Arc<Settings>> {
        let seen = crate::chan::lock(&self.seen);
        seen.iter().rev().find_map(|seen| match seen {
            Seen::Settings(settings, _) => Some(settings.clone()),
            _ => None,
        })
    }

    async fn run(self: Arc<Self>, world: Arc<World>, truth: Arc<Truth>) -> ::turmoil::Result {
        let connection = open_at(&world, &format!("udp://device:{DEVICE_PORT}")).await?;
        let device = connection.device(DeviceRoute::root());
        let (settings, changes) = (device.settings_updates(), device.setting_changes());
        let metadata = device.metadata_updates();
        let mut calls = FuturesUnordered::new();
        let mut look = tokio::time::interval(Duration::from_millis(5));
        let saw = |seen| crate::chan::lock(&self.seen).push(seen);
        let holds = |settings| {
            let boots = crate::chan::lock(&truth.boots);
            saw(Seen::Settings(
                settings,
                boots.last().expect("a boot").session,
            ));
        };
        loop {
            tokio::select! {
                biased;
                held = settings.recv_async() => holds(held?),
                change = changes.recv_async() => saw(Seen::Change(change?)),
                state = metadata.recv_async() => {
                    if let MetadataState::Ready(metadata) = state? {
                        let session = metadata.device().session().value();
                        self.described.store(session, Ordering::SeqCst);
                    }
                }
                Some((name, value, reply)) = calls.next() => {
                    while let Some(held) = settings.try_recv()? {
                        holds(held);
                    }
                    if let Ok(reply) = reply {
                        saw(Seen::Wrote { name, value, reply });
                    }
                }
                _ = look.tick() => {
                    for (name, value) in std::mem::take(&mut *crate::chan::lock(&self.writes)) {
                        let call = device.submit(name, &value);
                        calls.push(async move { (name, value, call.await) });
                    }
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
enum Step {
    /// An app writes.
    Write {
        app: usize,
        which: u8,
    },
    /// The device's own board, or another host, writes.
    Board {
        which: u8,
    },
    /// Another host unlocks the device, or locks it again.
    Privilege {
        unlock: bool,
    },
    /// It writes `count` times at once.
    Burst {
        count: u8,
    },
    /// The packets sent one way in the next `ms` are lost.
    Lose {
        up: bool,
        ms: u64,
    },
    Reboot,
}

#[derive(Clone, Debug)]
struct Case {
    seed: u64,
    /// The longest a packet takes, in milliseconds. One millisecond keeps their order.
    delay: u64,
    /// Each step, with the time that passes before it.
    steps: Vec<(u64, Step)>,
}

fn case() -> impl Strategy<Value = Case> {
    let gap = prop_oneof![6 => 0..30u64, 1 => 300..3_000u64];
    let step = prop_oneof![
        4 => (0..2usize, 0..3u8).prop_map(|(app, which)| Step::Write { app, which }),
        3 => (0..3u8).prop_map(|which| Step::Board { which }),
        2 => any::<bool>().prop_map(|unlock| Step::Privilege { unlock }),
        1 => (2..40u8).prop_map(|count| Step::Burst { count }),
        3 => (any::<bool>(), 1..60u64).prop_map(|(up, ms)| Step::Lose { up, ms }),
        1 => Just(Step::Reboot),
    ];
    let steps = prop::collection::vec((gap, step), 1..40);
    let delay = prop_oneof![Just(1), 2..25u64];
    let seed = any::<u64>().no_shrink();
    (steps, delay, seed).prop_map(|(steps, delay, seed)| Case { seed, delay, steps })
}

/// The simulation of a case, with the ways it loses packets and when each is whole again.
struct Driver {
    sim: ::turmoil::Sim<'static>,
    watchdog: Watchdog,
    lossy: Vec<(u64, [&'static str; 2])>,
}

impl Driver {
    fn now(&self) -> u64 {
        self.sim.elapsed().as_millis() as u64
    }

    /// Makes each way whole that is due by `now`.
    fn repair(&mut self, now: u64) {
        for (_, [from, to]) in self.lossy.extract_if(.., |(until, _)| *until <= now) {
            self.sim.repair_oneway(from, to);
        }
    }

    fn heal(&mut self) {
        self.repair(u64::MAX);
    }

    fn advance(&mut self, ms: u64) {
        let until = self.now() + ms;
        while self.now() < until {
            self.watchdog.step(&mut self.sim).expect("a step");
            self.repair(self.now());
        }
    }
}

/// Runs `case`, and returns the device's boots and each app.
fn run(case: &Case) -> (Arc<Truth>, [Arc<Client>; 2]) {
    let (world, truth) = (Arc::new(World::default()), Arc::new(Truth::default()));
    let apps = [Arc::<Client>::default(), Arc::default()];
    let mut sim = ::turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(600))
        .rng_seed(case.seed)
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(case.delay))
        .build();
    let serving = truth.clone();
    sim.host("device", move || device(serving.clone()));
    let hosting = world.clone();
    sim.host("proxy", move || proxy(hosting.clone()));
    for (name, app) in ["app0", "app1"].into_iter().zip(&apps) {
        let (app, world, truth) = (app.clone(), world.clone(), truth.clone());
        sim.host(name, move || app.clone().run(world.clone(), truth.clone()));
    }
    let watchdog = Watchdog::new(format!("the seed of {case:?}"));
    let lossy = Vec::new();
    let mut driver = Driver {
        sim,
        watchdog,
        lossy,
    };
    for (number, (gap, step)) in (1u8..).zip(&case.steps) {
        driver.advance(*gap);
        let write = |which| match which {
            0 => ("test.amplitude", f64::from(number).to_le_bytes().to_vec()),
            1 => ("load.current", f32::from(number).to_le_bytes().to_vec()),
            _ => ("shot.gap", i32::from(number).to_le_bytes().to_vec()),
        };
        let ask = |name: &str, value: &[u8]| truth.asks.ask(DeviceRoute::root(), name, value);
        match *step {
            Step::Write { app, which } => crate::chan::lock(&apps[app].writes).push(write(which)),
            Step::Board { which } => {
                let (name, value) = write(which);
                ask(name, &value);
            }
            Step::Privilege { unlock: true } => ask("dev.priv", PASSWORD.as_bytes()),
            Step::Privilege { unlock: false } => ask("dev.priv.lock", &[]),
            Step::Burst { count } => ask("test.burst", &[count]),
            Step::Lose { up, ms } => {
                let way = if up {
                    ["device", "proxy"]
                } else {
                    ["proxy", "device"]
                };
                driver.sim.partition_oneway(way[0], way[1]);
                driver.lossy.retain(|(_, lossy)| *lossy != way);
                driver.lossy.push((driver.now() + ms, way));
            }
            Step::Reboot => {
                driver.sim.crash("device");
                driver.advance(case.delay + 1);
                driver.sim.bounce("device");
            }
        }
    }
    driver.heal();
    driver.advance(CALLS_END);
    let current = |app: &Arc<Client>| {
        let boots = crate::chan::lock(&truth.boots);
        let boot = boots.last().expect("a boot");
        let described = app.described.load(Ordering::SeqCst) == boot.session;
        described
            && app.holds().is_some_and(|held| {
                let session = held.rpc_registry().session.map(|session| session.value());
                let hash = held
                    .rpc_registry()
                    .hash
                    .map(|hash| hash.to_le_bytes().to_vec());
                (session, held.version()) == (Some(boot.session), Some(boot.latest()))
                    && hash
                        == boot
                            .at(boot.latest())
                            .and_then(|held| held.get("rpc.hash").cloned())
            })
    };
    let end = driver.now() + CATCH_UP;
    while !apps.iter().all(current) && driver.now() < end {
        driver.advance(10);
    }
    assert!(apps.iter().all(current), "law 5, an app never caught up");
    drop(driver);
    (truth, apps)
}

/// Checks what `app` saw against `boots`. `orderly` says the link kept every packet in order.
fn judge(app: &Client, boots: &[Boot], orderly: bool) -> Result<(), TestCaseError> {
    let mut last: Option<(&Boot, &Settings)> = None;
    for seen in &*crate::chan::lock(&app.seen) {
        match seen {
            Seen::Settings(settings, now) => {
                let session = settings.rpc_registry().session.map(|s| s.value());
                let boot = boots.iter().find(|boot| Some(boot.session) == session);
                let boot = boot.expect("the settings of a boot");
                if boot.session != *now {
                    continue;
                }
                let held: Values = (settings.iter())
                    .map(|(name, value)| (name.to_string(), value.to_vec()))
                    .collect();
                let Some(version) = settings.version() else {
                    prop_assert!(held.is_empty(), "law 1, values at no version");
                    continue;
                };
                let Some(mut truth) = boot.at(version) else {
                    let latest = boot.latest();
                    return Err(TestCaseError::fail(format!(
                        "law 1, no commit of session {} ended at {version} of {latest}",
                        boot.session
                    )));
                };
                truth.retain(|name, _| settings.rpc_registry().find(name).is_some());
                let later = |name: &str| {
                    let mut later = boot.announced.iter().filter(|sent| sent.version > version);
                    later.any(|sent| sent.name == name && Some(&sent.value) == held.get(name))
                };
                let names: BTreeSet<_> = held.keys().chain(truth.keys()).collect();
                let wrong: Vec<_> = (names.into_iter())
                    .map(|name| (name, held.get(name), truth.get(name)))
                    .filter(|(name, held, truth)| held != truth && !later(name))
                    .collect();
                prop_assert!(
                    wrong.is_empty(),
                    "law 1, at {version}, held and true {wrong:?}"
                );
                if let Some((before, held)) = last.filter(|(at, _)| at.session == boot.session) {
                    prop_assert!(
                        held.version() <= Some(version),
                        "law 2, {:?} to {} of {}",
                        held.version(),
                        version,
                        before.session
                    );
                }
                last = Some((boot, settings));
            }
            Seen::Change(change) => {
                let announced = boots.iter().flat_map(|boot| &boot.announced).any(|sent| {
                    (Some(sent.version), &sent.name, &sent.value)
                        == (change.seq, &change.name, &change.reply)
                });
                prop_assert!(announced, "law 3, {change:?}");
            }
            Seen::Wrote { name, value, reply } => {
                let listed = |held: &Settings| held.rpc_registry().find(name).is_some();
                let Some((boot, held)) = last.filter(|(_, held)| orderly && listed(held)) else {
                    continue;
                };
                let mut announced = boot.announced.iter();
                let wrote = announced.find(|sent| (&*sent.name, &sent.value) == (*name, value));
                let wrote = wrote.map(|sent| sent.version);
                prop_assert!(held.version() >= wrote, "law 4, {name} ahead of {wrote:?}");
                prop_assert_eq!(held.get(name), Some(&reply[..]), "law 4, {}", name);
            }
        }
    }
    Ok(())
}

/// Runs `case` and checks every law.
fn check(case: Case) -> Result<(), TestCaseError> {
    let (truth, apps) = seeded(case.seed, || run(&case));
    let boots = crate::chan::lock(&truth.boots);
    let kept = |(_, step): &(u64, Step)| !matches!(step, Step::Lose { .. } | Step::Reboot);
    let orderly = case.delay == 1 && case.steps.iter().all(kept);
    for app in &apps {
        judge(app, &boots, orderly)?;
    }
    for boot in &*boots {
        prop_assert_eq!(boot.broken(), [], "law 6, in session {}", boot.session);
    }
    Ok(())
}

#[test]
fn apps_hold_the_settings_the_device_announced() {
    let failed = on_threads(&case_seeds(CASES), false, |seed| {
        let outcome = runner(seed, shrinks()).run(&case(), check);
        outcome.err().map(|failure| failure.to_string())
    });
    if let Some((seed, failure)) = failed.first() {
        panic!("the case of seed {seed}: {failure}");
    }
}
