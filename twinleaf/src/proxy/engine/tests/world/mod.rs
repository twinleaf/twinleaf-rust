//! The [`World`] an [`Engine`] runs in, a simulated layout on one side and its clients on the
//! other. It feeds the engine as the task of a link does, and holds what it asks, when, against
//! the laws of the module above. The laws of what the clients are told are in [`laws`].

use super::*;
use crate::data::MetadataQuery;
use crate::proto::rpc::{Method, RpcError, RpcMetaFlags};
use crate::proxy::outbox::Outbox;
use crate::session::rpc::RpcErrorPayload;
use crate::session::{call_outcome, Calls, Joined, DEFAULT_RPC_TIMEOUT};
use crate::sim::tests::{bench, route};
use crate::sim::{Bench, Config};
use crate::tio::packet::Payload;
use std::sync::Arc;
use twinleaf_device::rpc::RpcSpec;

mod laws;

/// The URL of the engine's link.
const URL: &str = "tcp://device";
/// A hub, its child, the child's own, and a route with no device.
pub(super) const ROUTES: [&str; 4] = ["/", "/1", "/1/0", "/2"];
/// What a client may see of the link, each mount a subtree and where it is seen.
pub(super) const PLACES: [&[(&str, &str)]; 4] = [
    &[("/", "/")],
    &[("/", "/3")],
    &[("/1", "/2")],
    &[("/1", "/4"), ("/", "/5")],
];
/// The entries a device is asked. The first moves one entry and the second two in one commit, the
/// next two give it another table and back, and it does not have the last.
pub(super) const NAMES: [&str; 6] = [
    "test.amplitude",
    "load.current",
    "dev.priv",
    "dev.priv.lock",
    "dev.reboot",
    "test.nothing",
];
/// How often the layout runs.
const TICK: Duration = Duration::from_millis(100);

type Values = BTreeMap<String, Vec<u8>>;
/// A session, and in it the hash of a table or a count of announcements.
type Of = (u32, u32);
/// The session of the last heartbeat, and what is asked of the metadata.
type Asked = (Option<u32>, Vec<u8>);
/// A presence as an update carries it, a loss by its moment and the code of its cause.
type Told = Result<Option<u32>, Option<(Instant, Option<u8>)>>;

/// One step of a run. A client is picked by the order they came in.
#[derive(Debug, Clone, Copy)]
pub(super) enum Step {
    /// A client comes to one of [`PLACES`].
    Open(usize),
    Close(usize),
    /// A client watches a device, or with the flag its table, and may end a watch of its own.
    Watch(usize, &'static str, bool),
    Unwatch(usize, usize),
    /// A device is asked one of [`NAMES`], by a client or from within.
    Ask(&'static str, &'static str, Option<usize>),
    /// A device and all below it fall silent for so many milliseconds. The link tells the status
    /// ahead, if any, and that they are back after, if the flag is set.
    Cut(&'static str, Option<LinkStatus>, u64, bool),
    /// Replies take so many milliseconds more for a second, and errors do not.
    Late(u64),
    /// A fault befalls the next so many it can.
    Fail(Fault, usize),
    /// A packet of a type no one knows comes from a route.
    Stray(&'static str),
    /// So many milliseconds pass.
    Wait(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Fault {
    /// Every other packet is lost, and always the last one.
    Loss,
    /// A packet comes twice.
    Twice,
    /// A proxy between gives up on a call.
    GiveUp,
    /// An answer to `dev.metadata` holds nothing.
    Blank,
    /// `dev.metadata` is refused, as by firmware without it.
    Without,
}

/// A packet on its way up, with the session, the table and the count of announcements that its
/// device had as it sent it.
#[derive(Clone)]
struct Flight {
    packet: Packet,
    from: Of,
    count: u32,
}

/// Who made a call, the engine by the number of its request or a client by its own id.
enum Caller {
    Engine(u64, Asker),
    Client(u16),
}

/// A call a client waits on.
struct Waiting {
    /// The client's port and that of the mount it called through.
    ports: (u64, u64),
    device: DeviceRoute,
    name: &'static str,
    /// Once its reply came up, when, the device's count as heard then, and its session and count
    /// as it replied.
    replied: Option<(Instant, Option<u32>, Of)>,
    /// Whether the link said its device is back while the engine held the reply, or one ahead of
    /// it. The engine holds such a reply until its time is up, whatever the settings cover.
    stale: bool,
}

/// What a device or its link said of its presence.
#[derive(Debug, Clone, Copy)]
enum Said {
    /// The link says that it is back.
    Back,
    /// It spoke, and in which session.
    Alive(Option<u32>),
    Lost(Option<u8>),
}

/// Whether the engine keeps the value of `rpc` while a session is listed it.
fn is_kept(rpc: &RpcSpec) -> bool {
    let flags = (RpcMetaFlags::READABLE | RpcMetaFlags::ANNOUNCED).bits();
    rpc.metadata() & (flags | RpcMetaFlags::CAPTURE.bits()) == flags
}

/// One device, as it is and as the engine heard of it.
#[derive(Default)]
struct Device {
    /// All its entries, and the hash of its table while it is locked.
    entries: (&'static [RpcSpec], u32),
    /// Its session and table, and each it had.
    is: Of,
    had: BTreeSet<Of>,
    count: u32,
    /// What each entry a client may hold is, and was as each commit ended.
    values: Values,
    commits: BTreeMap<Of, Values>,
    heard: bool,
    said: Option<(Instant, Said)>,
    /// The session of its last heartbeat, and when it connected, with its last count since and
    /// whether its settings were told since and since its table was last asked for.
    beat: Option<u32>,
    connected: Option<Instant>,
    newest: Option<u32>,
    settled: bool,
    /// When it was last watched, and its table was.
    watched: [Option<Instant>; 2],
    /// The table told last, and the session it was in as it was last asked for its table.
    table: Option<Of>,
    asked_in: Option<u32>,
    /// How many reasons there are to load its table, and when it may load after a failure, and how
    /// many announcements of another table were lost, each of which a read of the settings may show.
    loads: usize,
    failed: Option<Instant>,
    unheard: usize,
    /// The number under which its settings were last read.
    snapshot: u64,
    /// Since when it is heard, watched and within reach.
    askable: Option<Instant>,
    /// What it is asked of its metadata and the session it was in by then, by the number of the
    /// request.
    asked: BTreeMap<u64, Asked>,
    /// When it last answered in vain, how often in a row, and to what if it answered at all.
    vain: Option<(Instant, u32, Option<Asked>)>,
    /// Whether no one knows how often, as when it restarted ahead of an answer.
    unclear: bool,
    /// Whether it said that it has no metadata.
    without: bool,
    /// The session in which something it sent did not come up, or came twice.
    unsure: Option<u32>,
    /// The hash of its table, if it told that ahead of its session. The engine keeps it until the
    /// device connects, though the device may have restarted since, and takes no other table.
    early: Option<u32>,
}

impl Device {
    /// Takes it as connected at `now`.
    fn connect(&mut self, now: Instant) {
        (self.connected, self.newest, self.settled) = (Some(now), None, false);
        self.early = None;
    }

    /// Whether `told`, a watch of its table, shows settings of it as of count `newest` or later.
    fn covers(&self, told: &Watched, newest: Option<u32>) -> bool {
        let settings = told.settings.as_ref().filter(|_| self.settled);
        settings.is_some_and(|of| of.0 >= newest)
    }

    /// Its presence at `now`, lost if it said nothing for [`QUIET`].
    fn presence(&self, now: Instant) -> Told {
        match self.said {
            None => Err(None),
            Some((at, Said::Lost(cause))) => Err(Some((at, cause))),
            Some((at, _)) if at + QUIET <= now => Err(Some((at + QUIET, LostCause::Quiet.code()))),
            Some((_, Said::Back)) => Err(None),
            Some((_, Said::Alive(session))) => Ok(session),
        }
    }
}

/// A watch of a client and what it told.
#[derive(Default)]
struct Watched {
    /// Whether it follows the table, and what as the client and as the link route it.
    table: bool,
    at: DeviceRoute,
    device: Option<DeviceRoute>,
    /// Whether it just started, and is told what there was.
    new: bool,
    joined: Joined,
    presence: Option<Told>,
    /// Its records, none until they are complete, or `None` if its device has none.
    metadata: Option<Vec<Vec<u8>>>,
    /// The table it holds, or why there is none, and the settings under it.
    loaded: Option<Result<Of, u16>>,
    settings: Option<(Option<u32>, Values)>,
    /// The last sessions of the metadata and the settings it held, with the count of these.
    held: (u32, Of),
    /// The table it named last for the settings announced after.
    named: Option<Option<Of>>,
    routes: Option<Vec<DeviceRoute>>,
    /// How many announced settings it told in this step.
    news: usize,
}

struct Client {
    places: Vec<Place>,
    outbox: Arc<Outbox>,
    watches: BTreeMap<u16, Watched>,
    parser: PacketParser,
    /// When it last read a sample.
    read: Option<Instant>,
}

pub(super) struct World {
    engine: Engine,
    bench: Bench,
    ticked: Instant,
    devices: BTreeMap<DeviceRoute, Device>,
    /// By the port of each one's first mount. Those after it are of its other ones.
    clients: BTreeMap<u64, Client>,
    gone: Vec<Arc<Outbox>>,
    waiting: BTreeMap<u16, Waiting>,
    calls: Calls<Caller>,
    air: BTreeMap<(Instant, u64), Flight>,
    latency: Duration,
    /// Each part of the link that is cut, until when, and whether the link tells its end.
    cuts: Vec<(DeviceRoute, Instant, bool)>,
    late: (Instant, Duration),
    faults: BTreeMap<Fault, usize>,
    /// The last status of the whole link, and whether requests the engine made while the link was
    /// down are still to be sent.
    status: Option<LinkStatus>,
    backlog: bool,
    /// Each device that an answer on metadata came for since a watch last came or went. The
    /// engine knows it until one does, though it is not heard and no one watches.
    answered: BTreeSet<DeviceRoute>,
    /// The last number given to a port, a call or a packet.
    next: u64,
    /// The cases the laws are about that came up.
    met: BTreeSet<&'static str>,
}

impl World {
    /// A link that takes `latency` milliseconds to a layout of `seed`, with no client yet.
    pub(super) fn new(seed: u64, latency: u64) -> World {
        let now = Instant::now();
        let config = Config {
            layout: ROUTES[..3].iter().map(|at| route(at)).collect(),
            segment_seconds: 2,
            ..Config::quiet(seed)
        };
        let devices = ROUTES.map(|at| (route(at), Device::default()));
        let mut world = World {
            engine: Engine::new(URL, &Supervisor::current()),
            bench: bench(config),
            ticked: now,
            devices: devices.into(),
            clients: BTreeMap::new(),
            gone: Vec::new(),
            waiting: BTreeMap::new(),
            calls: Calls::new(),
            air: BTreeMap::new(),
            latency: Duration::from_millis(latency),
            cuts: Vec::new(),
            late: (now, Duration::ZERO),
            faults: BTreeMap::new(),
            status: None,
            backlog: false,
            answered: BTreeSet::new(),
            next: 0,
            met: BTreeSet::new(),
        };
        world.collect();
        world
    }

    /// Whether `fault` befalls this one.
    fn fault(&mut self, fault: Fault) -> bool {
        let left = self.faults.get_mut(&fault).filter(|left| **left > 0);
        left.map(|left| *left -= 1).is_some()
    }

    pub(super) async fn take(&mut self, step: &Step) {
        let until = |millis| Instant::now() + Duration::from_millis(millis);
        let mut ports = self.clients.keys().copied().cycle();
        match *step {
            Step::Open(place) => self.open(PLACES[place]),
            Step::Close(nth) => {
                let Some(port) = ports.nth(nth) else { return };
                let client = self.clients.remove(&port).unwrap();
                let ports = (port..).zip(&client.places);
                ports.for_each(|(port, _)| self.engine.close(port));
                self.answered.clear();
                self.waiting.retain(|_, call| call.ports.0 != port);
                self.gone.push(client.outbox);
            }
            Step::Watch(nth, at, table) => {
                let Some(port) = ports.nth(nth) else { return };
                self.watch(port, route(at), table);
            }
            Step::Unwatch(nth, watch) => {
                let Some(port) = ports.nth(nth) else { return };
                let client = self.clients.get_mut(&port).unwrap();
                let id = client.watches.keys().copied().cycle().nth(watch);
                let Some(id) = id else { return };
                client.watches.remove(&id);
                for (port, _) in (port..).zip(&client.places) {
                    self.engine.watch(port, id, Follow::default());
                }
                self.answered.clear();
            }
            Step::Ask(at, name, None) => {
                self.bench.ask(route(at), name, &args(name, self.next));
                self.collect();
            }
            Step::Ask(at, name, Some(nth)) => {
                let Some(port) = ports.nth(nth) else { return };
                self.ask_as(port, route(at), name);
            }
            Step::Cut(at, status, millis, back) => {
                if let Some(status) = status {
                    self.say(status, route(at));
                }
                self.cuts.push((route(at), until(millis), back));
            }
            Step::Late(millis) => self.late = (until(1000), Duration::from_millis(millis)),
            Step::Fail(fault, count) => _ = self.faults.insert(fault, count),
            Step::Stray(at) => {
                let stray = Packet::from_slice_prefix(&[63, 0, 3, 0, 4, 0xAA, 0xBB]);
                self.carry(stray.unwrap().0.with_route(route(at)));
            }
            Step::Wait(millis) => self.run(until(millis)).await,
        }
        self.settle(None);
    }

    /// Runs the link until `end`, as its task does.
    async fn run(&mut self, end: Instant) {
        let mut turns = (end, 0);
        loop {
            let now = Instant::now();
            turns = (now, if turns.0 == now { turns.1 + 1 } else { 0 });
            assert!(turns.1 < 2_000, "8: the engine never rests");
            self.backlog &= !self.engine.shared.asks.1.is_empty();
            self.engine.discover();
            self.backlog |= !self.sending() && !self.engine.shared.asks.1.is_empty();
            let first = self.air.keys().next().map(|(at, _)| *at);
            let calls = self.calls.next_deadline();
            let ends = self.cuts.iter().map(|cut| cut.1);
            let due = ends.chain(first).chain(calls).chain([self.ticked + TICK]);
            let due = due.min().unwrap().min(end);
            tokio::select! {
                biased;
                asked = self.engine.work(self.sending()) => {
                    if let Some(request) = asked {
                        self.ask(request);
                    }
                }
                () = crate::chan::sleep_until(due) => match Instant::now() {
                    now if now >= end => return,
                    now => self.pass(now),
                }
            }
            self.settle(None);
        }
    }

    /// Whether the link carries requests, as it has not said that it is down.
    fn sending(&self) -> bool {
        self.status.and_then(LostCause::from_status).is_none()
    }

    /// Does the first thing due at `now`.
    fn pass(&mut self, now: Instant) {
        if self.ticked + TICK <= now {
            self.ticked += TICK;
            self.bench.now_ns += TICK.as_nanos() as u64;
            self.bench.tick();
            return self.collect();
        }
        if let Some(over) = self.cuts.iter().position(|cut| cut.1 <= now) {
            let (at, _, back) = self.cuts.remove(over);
            if back {
                self.say(LinkStatus::SensorReconnected, at);
            }
        }
        if let Some(flight) = self.air.first_entry().filter(|first| first.key().0 <= now) {
            let flight = flight.remove();
            match call_outcome(&flight.packet) {
                Some((id, outcome)) => {
                    if let Some(caller) = self.calls.answer(id) {
                        let sent = (flight.from.0, flight.count);
                        self.answer(caller, outcome, flight.packet, sent);
                    }
                }
                None => self.hear(&flight),
            }
        }
        for caller in self.calls.expire(now) {
            self.fail(caller, CallError::Timeout);
        }
    }

    /// Fails a call of the engine for `error`, and one of a client as the proxy does.
    fn fail(&mut self, caller: Caller, error: CallError) {
        let late = Packet::rpc_error(0, RpcError::Timeout, route("/"));
        self.answer(caller, Err(error), late, Of::default());
    }

    /// The link tells `status` of `at`, in the older form every other time.
    fn say(&mut self, status: LinkStatus, at: DeviceRoute) {
        let said = match self.next % 2 {
            0 => Packet::legacy_status(status),
            _ => Packet::link(status),
        };
        self.carry(said.with_route(at));
    }

    /// Whether the link is cut to the device at `at`.
    fn cut(&self, at: DeviceRoute) -> bool {
        self.cuts.iter().any(|cut| at.starts_with(&cut.0))
    }

    /// `packet` as its device sends it now.
    fn flight(&self, packet: Packet) -> Flight {
        let device = &self.devices[&packet.route()];
        let (from, count) = (device.is, device.count);
        Flight {
            packet,
            from,
            count,
        }
    }

    /// Sends `packet` up the link, unless it is lost on the way.
    ///
    /// What the link says itself always comes.
    fn carry(&mut self, packet: Packet) {
        let (now, at) = (Instant::now(), packet.route());
        let lost = packet.link_status().is_none()
            && (self.cut(at)
                || self.fault(Fault::Loss) && self.faults[&Fault::Loss].is_multiple_of(2));
        let twice = !lost && self.fault(Fault::Twice);
        let copies = usize::from(!lost) + usize::from(twice);
        if copies != 1 {
            let device = self.devices.get_mut(&at).unwrap();
            device.unsure = Some(device.is.0);
            let hash = matches!(packet.payload(), Payload::Setting(set) if set.name == b"rpc.hash");
            device.unheard += usize::from(hash && lost);
        }
        let late = matches!(packet.payload(), Payload::RpcReply(_)) && now < self.late.0;
        let arrives = now + self.latency + if late { self.late.1 } else { Duration::ZERO };
        let flight = self.flight(packet);
        for _ in 0..copies {
            self.next += 1;
            self.air.insert((arrives, self.next), flight.clone());
        }
    }

    /// Takes what the layout sent, and what its devices are now.
    fn collect(&mut self) {
        let up = std::mem::take(&mut self.bench.up);
        let sims = self.bench.devices().into_iter().map(|sim| {
            let (session, device) = (sim.session().value(), sim.sim.device());
            let entries = (device.table(), device.hash_as(false));
            (sim.route, (session, device.hash()), entries)
        });
        for (at, is, entries) in sims.collect::<Vec<_>>() {
            let before = self.devices[&at].is;
            if at.is_empty() && before.0 != 0 && before.0 != is.0 {
                // A root that restarts takes its link with it.
                self.say(LinkStatus::SensorDisconnected, at);
                let back = Instant::now() + TICK / 5;
                self.cuts.push((at, back, true));
            }
            let device = self.devices.get_mut(&at).unwrap();
            (device.is, device.entries) = (is, entries);
            device.had.insert(is);
            if before.0 != is.0 {
                let mut read = |name: &str| self.bench.call(at, name, &[]).ok();
                device.values = BTreeMap::new();
                for rpc in entries.0.iter().filter(|rpc| is_kept(rpc)) {
                    let value = read(rpc.name).map(|value| (rpc.name.to_string(), value));
                    device.values.extend(value);
                }
                let count = read("settings.version").unwrap();
                device.count = u32::from_le_bytes(count.try_into().unwrap());
                (device.commits).insert((is.0, device.count), device.values.clone());
            }
        }
        self.bench.up.clear();
        for packet in up {
            let device = self.devices.get_mut(&packet.route()).unwrap();
            if let Payload::Setting(setting) = packet.payload() {
                let count = setting.seq.expect("a numbered announcement");
                if count > device.count {
                    device.count = count;
                    let (table, locked) = device.entries;
                    let entry = |name: &str| table.iter().find(|rpc| rpc.name == name).unwrap();
                    let name = setting.name_str().unwrap();
                    if name == "rpc.hash" && setting.reply == locked.to_le_bytes() {
                        // A lock takes what an unlock had it announce.
                        let public = |name: &str| !entry(name).access.is_privileged();
                        device.values.retain(|name, _| public(name));
                    }
                    if is_kept(entry(name)) {
                        (device.values).insert(name.to_string(), setting.reply.to_vec());
                    }
                    if setting.ends {
                        (device.commits).insert((device.is.0, count), device.values.clone());
                    }
                }
            }
            self.carry(packet);
        }
    }

    /// Has the client at `port` call `name` of the device at `at`, if it sees it.
    fn ask_as(&mut self, port: u64, at: DeviceRoute, name: &'static str) {
        let mut ports = (port..).zip(&self.clients[&port].places);
        if let Some((mount, _)) = ports.find(|(_, place)| at.starts_with(&place.source)) {
            self.next += 1;
            let (id, args) = (self.next as u16, args(name, self.next));
            let waiting = Waiting {
                ports: (port, mount),
                device: at,
                name,
                replied: None,
                stale: false,
            };
            self.waiting.insert(id, waiting);
            let packet = Packet::rpc_request(name, &args, id, at).unwrap();
            self.call(&packet, Caller::Client(id), Duration::from_secs(10));
        }
    }

    /// Sends the call `packet` of `caller` down the link.
    fn call(&mut self, packet: &Packet, caller: Caller, patience: Duration) {
        let kept = self.calls.keep(caller, Instant::now() + patience);
        let (id, at) = (kept.ok().expect("a free id"), packet.route());
        if self.fault(Fault::GiveUp) {
            self.carry(Packet::rpc_error(id, RpcError::Timeout, at));
        } else if !self.cut(at) {
            self.bench.handle(&packet.with_rpc_id(id));
            self.collect();
        }
    }

    fn open(&mut self, places: &[(&str, &str)]) {
        let (port, outbox) = (self.next + 1, Arc::<Outbox>::default());
        self.next += places.len() as u64;
        let place = |(source, prefix): &(&str, &str)| Place {
            source: route(source),
            prefix: route(prefix),
        };
        let places: Vec<_> = places.iter().map(place).collect();
        for (port, place) in (port..).zip(&places) {
            self.engine.open(port, Mount::new(*place, &outbox));
        }
        let mut client = Client {
            places,
            outbox,
            watches: BTreeMap::new(),
            parser: PacketParser::new(false),
            read: None,
        };
        let lost = LinkStatus::SensorDisconnected;
        let lost = (self.status == Some(lost)).then(|| self.flight(Packet::link(lost)));
        if lost.is_some() {
            self.met.insert("a client comes while the link is lost");
        }
        self.tell(&mut client, lost.as_ref());
        self.clients.insert(port, client);
    }

    /// Has the client at `port` watch the device at `at`, or its table, as its connection does.
    fn watch(&mut self, port: u64, at: DeviceRoute, table: bool) {
        self.next += 1;
        let (now, id) = (Instant::now(), self.next as u16);
        let client = self.clients.get_mut(&port).unwrap();
        // It asks for the device where its first mount shows it.
        let first = client.places[0];
        let at = at.rerooted(&first.source, &first.prefix).unwrap_or(at);
        let subtrees = client.places.iter().map(|place| place.subtree_at(at));
        let subtrees: Vec<_> = subtrees.map(|subtree| subtree.filter(|_| !table)).collect();
        let lists = subtrees.iter().flatten().count();
        let mut parts = ListPart::of(id, &client.outbox, lists).into_iter();
        let mut watched = Watched {
            table,
            at,
            new: true,
            metadata: (!table).then(Vec::new),
            ..Watched::default()
        };
        for ((port, place), subtree) in (port..).zip(&client.places).zip(subtrees) {
            let mut device = None;
            if let (None, Some(Ok(route))) = (watched.device, place.to_device(at)) {
                watched.device = Some(route);
                device = Some(Watch { route, table });
            }
            let routes = subtree.map(|subtree| (subtree, parts.next().unwrap()));
            self.engine.watch(port, id, Follow { device, routes });
        }
        self.answered.clear();
        if let Some(device) = watched.device.filter(|_| table) {
            let device = self.devices.get_mut(&device).unwrap();
            if device.watched[1].is_none_or(|last| last + LINGER <= now) {
                // What a load before asks for while the link is down is sent once it is back.
                let unsent = if self.backlog { device.loads } else { 0 };
                (device.loads, device.table, device.asked_in) = (unsent + 1, None, None);
            } else if device.watched[1] != Some(now) {
                self.met.insert("a table is watched again soon");
            }
        }
        client.watches.insert(id, watched);
        self.settle(None);
        let client = self.clients.get_mut(&port).unwrap();
        let told = client.watches.get_mut(&id).unwrap();
        told.new = false;
        if matches!(told.loaded, Some(Ok(_))) && told.settings.is_none() {
            self.met.insert("a table is watched ahead of its settings");
        }
    }

    /// Sends a request of the engine, which it may make now.
    fn ask(&mut self, Request { packet, asker }: Request) {
        self.next += 1;
        let (now, at, number) = (Instant::now(), packet.route(), self.next);
        let pending = self.pending(at);
        let device = self.devices.get_mut(&at).unwrap();
        if let Asker::Metadata(query) = &asker {
            let wanted = device.watched.contains(&Some(now)) || self.backlog;
            assert!(wanted, "7: no one watches {at}");
            assert!(!device.without, "7: {at} has no metadata");
            let asked = (device.beat, query.args());
            let before = device.asked.len();
            device.asked.retain(|_, before| *before != asked);
            let again = device.asked.len() < before;
            assert!(!again || self.backlog, "7: {at} is asked twice");

            if let Some((answered, times, what)) = device.vain.take() {
                let wait = Duration::from_millis(250 << (times - 1).min(5));
                let due = answered + wait;
                // An answer that holds nothing counts from when the engine would ask again.
                let more = what.as_ref().map_or(Duration::ZERO, |_| wait);
                // An answer that held nothing may have come after what it was to hold, and then
                // another query is no retry. It may be one if no one watched until now.
                let other = what.is_some_and(|what| what != asked);
                device.unclear |= other && device.askable == Some(now);
                if !other || now >= due {
                    let over = |since| pending && now > due.max(since + more);
                    let late = device.askable.is_some_and(over);
                    let good = device.unclear || now >= due && !late;
                    assert!(good, "8: {at} is asked again on time");
                    device.vain = Some((answered, times, None));
                    if times > 1 {
                        self.met.insert("metadata fails twice in a row");
                    }
                }
            }

            device.asked.insert(number, asked);
        } else {
            let kept = device.watched[1].is_some_and(|last| now <= last + LINGER) || self.backlog;
            assert!(kept, "7: no one watches the table of {at}");
            assert!(device.heard, "7: nothing is heard at {at}");
            if let Asker::Snapshot(_, number, _) = asker {
                device.snapshot = number;
            }
            let name = Method::ByName(b"dev.session");
            let first = matches!(packet.payload(), Payload::RpcRequest(ask) if ask.method == name);
            if first && matches!(asker, Asker::Table(_)) {
                device.settled = false;
                let was = device.asked_in.replace(device.is.0);
                if was.is_some_and(|was| device.beat.is_some_and(|beat| beat != was)) {
                    self.met.insert("a table is read in another session");
                } else if device.loads > 0 {
                    // One that failed may have loaded again as the link went down.
                    let two = self.backlog && device.failed.is_some_and(|due| due <= now);
                    (device.loads, device.failed) = (device.loads - usize::from(!two), None);
                } else if device.unheard > 0 {
                    device.unheard -= 1;
                    self.met
                        .insert("a read of the settings shows another table");
                } else {
                    let due = device.failed.take().expect("8: a reason to load the table");
                    let heard = matches!(device.said, Some((at, Said::Alive(_))) if at == now);
                    assert!(due <= now && heard, "8: the table of {at} loads too soon");
                }
            }
        }
        self.call(&packet, Caller::Engine(number, asker), DEFAULT_RPC_TIMEOUT);
    }

    /// Hands the engine what came of a call, for a client's the `packet` that says so, which its
    /// device `sent` in a session and at a count.
    fn answer(&mut self, caller: Caller, outcome: RawCallResult, packet: Packet, sent: Of) {
        let id = match caller {
            Caller::Engine(number, Asker::Metadata(query)) => {
                return self.answer_metadata(number, query, outcome);
            }
            Caller::Engine(_, asker) => {
                if let Asker::Snapshot(at, number, _) = &asker {
                    let given_up = |of: &RpcErrorPayload| of.error == RpcError::Timeout;
                    if self.devices[at].snapshot != *number {
                        self.met.insert("a value of an older read of the settings");
                    } else if matches!(&outcome, Err(CallError::DeviceError(of)) if given_up(of)) {
                        self.met.insert("a read of the settings is given up on");
                    }
                }
                return self.engine.complete(asker, outcome);
            }
            Caller::Client(id) => id,
        };
        let calls = self.waiting.values().filter(|call| call.stale);
        let stale: Vec<_> = calls.map(|call| call.device).collect();
        let Some(call) = self.waiting.get_mut(&id) else {
            return;
        };
        call.stale = stale.contains(&call.device);
        let newest = self.devices[&call.device].newest;
        call.replied = (outcome.is_ok()).then_some((Instant::now(), newest, sent));
        let answer = packet.with_rpc_id(id).with_route(call.device);
        (self.engine).answer(call.ports.1, answer, Some(call.name.to_string()));
        self.settle(None);
        let held = self.waiting.contains_key(&id);
        assert!(!held || outcome.is_ok(), "6: an error is held");
    }

    /// Hands the engine what came of its request `number` for metadata, or of a fault there.
    fn answer_metadata(&mut self, number: u64, query: MetadataQuery, mut outcome: RawCallResult) {
        let (now, at) = (Instant::now(), query.route);
        let without = outcome.is_ok() && self.fault(Fault::Without);
        if without {
            let (error, extra) = (RpcError::NotFound, Vec::new());
            outcome = Err(CallError::DeviceError(RpcErrorPayload { error, extra }));
        } else if outcome.is_ok() && self.fault(Fault::Blank) {
            outcome = Ok(Vec::new());
        }
        let device = self.devices.get_mut(&at).unwrap();
        let asked = device.asked.remove(&number);
        let current = asked.as_ref().is_some_and(|asked| asked.0 == device.beat);
        if let Some(asked) = asked {
            device.without = without;
            let times = device.vain.take().map_or(1, |vain| vain.1 + 1);
            device.vain = match &outcome {
                Ok(reply) if reply.is_empty() => Some((now, times, Some(asked))),
                Ok(_) => None,
                Err(_) => Some((now, times, None)),
            };
            device.unclear = !current || device.unclear && device.vain.is_some();
        } else if without {
            self.met.insert("a refusal comes too late to count");
        }
        self.engine.complete(Asker::Metadata(query), outcome);
        self.answered.insert(at);
        self.engine.discover();
        self.settle(None);
        let device = &self.devices[&at];
        let more = !device.asked.is_empty() || !self.engine.shared.asks.1.is_empty();
        let more = more || device.vain.is_some() || device.askable.is_none();
        let told = more || !current || !self.pending(at);
        assert!(told, "2: {at} is described, and no client told");
    }

    /// Whether a client that watches the device at `at` has yet to be told its metadata.
    fn pending(&self, at: DeviceRoute) -> bool {
        let pending = |told: &Watched| told.device == Some(at) && told.metadata == Some(Vec::new());
        watches(&self.clients).any(pending)
    }

    /// Hands the engine a packet of a device or of the link itself.
    fn hear(&mut self, flight: &Flight) {
        let (now, at) = (Instant::now(), flight.packet.route());
        if let Some(status) = flight.packet.link_status() {
            self.hear_status(status, at);
            self.engine.hear(&flight.packet);
            self.settle(Some(flight));
            let forgot = watches(&self.clients).all(|told| {
                let above = told.device.is_none_or(|device| !device.starts_with(&at));
                above || told.table || told.metadata == Some(Vec::new())
            });
            let kept = status.forgets_device() && !forgot;
            assert!(!kept, "2: it is gone with {at}");
            if at.is_empty() {
                self.backlog |= !self.engine.shared.asks.1.is_empty();
                self.status = Some(status);
                if !self.sending() {
                    let calls: Vec<_> = self.calls.drain().collect();
                    let lost = |call| self.fail(call, CallError::ResponseLost);
                    calls.into_iter().for_each(lost);
                }
            }
            return;
        }
        let device = self.devices.get_mut(&at).unwrap();
        let (beat, count, hash) = match flight.packet.payload() {
            Payload::Heartbeat(is) => (is.session().map(SessionId::value), is.settings(), false),
            Payload::Setting(setting) => (None, setting.seq, setting.name == b"rpc.hash"),
            _ => (None, None, false),
        };
        let before = device.presence(now);
        let (held, lost) = (before.ok().flatten(), matches!(before, Err(Some(_))));
        let other = |was: Option<u32>| beat.is_some() && was.is_some() && was != beat;
        let taken = |table: &Of| device.early.is_none_or(|hash| hash == table.1);
        let table = device.table.filter(taken);
        if lost || other(held) || other(table.map(|table| table.0)) {
            device.connect(now);
        }
        if lost || other(held) {
            device.loads += 1;
            device.asked_in = None;
        }
        device.loads += usize::from(hash);
        if hash {
            device.early = held.is_none().then_some(flight.from.1);
        }
        device.beat = beat.or(device.beat);
        if device.newest.is_some_and(|newest| count > Some(newest + 1)) {
            self.met.insert("an announcement is missed");
        }
        device.newest = count.or(device.newest);
        (device.said, device.heard) = (Some((now, Said::Alive(beat.or(held)))), true);
        self.engine.hear(&flight.packet);
        self.settle(Some(flight));
    }

    /// Notes what `status` says of each device from `subtree` down that was heard or is watched.
    fn hear_status(&mut self, status: LinkStatus, subtree: DeviceRoute) {
        let (now, cause) = (Instant::now(), LostCause::from_status(status));
        for (&at, device) in &mut self.devices {
            if !at.starts_with(&subtree) {
                continue;
            }
            if status.forgets_device() {
                device.asked.clear();
                (device.vain, device.beat) = (None, None);
                (device.without, device.unclear) = (false, false);
            }
            let known = device.heard || self.answered.contains(&at);
            if !known && watches(&self.clients).all(|told| told.device != Some(at)) {
                continue;
            }
            match (cause, device.presence(now)) {
                (Some(_), Err(Some((since, cause)))) => {
                    device.said = Some((since, Said::Lost(cause)));
                    self.met.insert("the link of a lost device is lost");
                }
                (Some(cause), _) => {
                    device.said = Some((now, Said::Lost(cause.code())));
                    if !device.heard {
                        self.met.insert("a device never heard is lost");
                    }
                }
                (None, _) if status == LinkStatus::SensorReconnected => {
                    device.said = Some((now, Said::Back));
                    device.connect(now);
                    device.loads += 1;
                    let held = self.waiting.values_mut();
                    held.filter(|call| call.device == at && call.replied.is_some())
                        .for_each(|call| call.stale = true);
                }
                (None, _) => {}
            }
        }
    }
}

/// Every watch of `clients`.
fn watches(clients: &BTreeMap<u64, Client>) -> impl Iterator<Item = &Watched> {
    clients.values().flat_map(|client| client.watches.values())
}

/// What `name` is asked with, a number for one it sets.
fn args(name: &str, number: u64) -> Vec<u8> {
    let value = (number % 90 + 1) as f32;
    match name {
        "test.amplitude" => f64::from(value).to_le_bytes().to_vec(),
        "load.current" => value.to_le_bytes().to_vec(),
        "dev.priv" => twinleaf_device::sim::simulated::PASSWORD.into(),
        _ => Vec::new(),
    }
}
