//! What the proxy says of its devices, beside what each follower of one gets.
//!
//! The test plays the proxy at the far end of a session. It answers each
//! watch the stream asks for, keeps what it said last on each, and holds the
//! stream to it. The stream watches what someone follows and nothing else, a
//! follower gets each thing said once and the last one said before it came,
//! and what the proxy said on a watch that stopped is forgotten.

use super::*;
use crate::device::connection::Connection;
use crate::device::record::{RecordMode, Recorder};
use crate::session::LINK;
use proptest::prelude::*;
use std::collections::BTreeSet;

/// What there is to follow of a device.
const FIELDS: [&str; 7] = [
    "presence", "link", "metadata", "table", "settings", "changes", "routes",
];
/// The steps, each as likely as it is listed.
const STEPS: &str = "follow follow follow follow follow follow leave leave batches record packets \
    presence presence metadata metadata table table settings settings settings change change \
    name lag refuse refuse deny noise";

/// Reads the next thing a follower got, as text.
type Reader = Box<dyn Fn() -> Result<Option<String>, RecvError>>;

/// Reads what is left, and returns how it ended, if it did.
fn last<T>(read: impl Fn() -> Result<Option<T>, RecvError>) -> Option<RecvError> {
    std::iter::from_fn(|| read().transpose()).find_map(Result::err)
}

struct Follower {
    of: usize,
    field: &'static str,
    read: Reader,
    due: Vec<String>,
}

/// Follows `field` of the device at `route`.
fn follow(stream: &Arc<Stream>, route: DeviceRoute, field: &str) -> Reader {
    fn reader<T: 'static>(items: Receiver<T>, text: impl Fn(T) -> String + 'static) -> Reader {
        Box::new(move || match items.try_recv() {
            Err(RecvError::Lagged(missed)) => Ok(Some(format!("missed {missed}"))),
            read => read.map(|item| item.map(&text)),
        })
    }
    let store = Arc::clone(&stream.store);
    match field {
        "presence" => reader(stream.state(route, PRESENCE), |now| format!("{now:?}")),
        "link" => reader(stream.state(route, LINK), |link| link.url),
        "metadata" => reader(stream.state(route, METADATA), |state| match state {
            MetadataState::Ready(held) => held.device().session().value().to_string(),
            state => format!("{state:?}"),
        }),
        "table" => reader(stream.state(route, REGISTRY), |table| match table {
            Ok(table) => format!("{:?}", table.hash),
            Err(_) => "refused".to_string(),
        }),
        "settings" => reader(stream.state(route, SETTINGS), |settings| {
            let (version, table) = (settings.version(), settings.rpc_registry());
            format!("{version:?} of {:?}", table.hash)
        }),
        "changes" => reader(stream.state(route, CHANGES), move |change| {
            let (table, own) = (change.rpc_registry(), lock(&store).value(route, REGISTRY));
            if let (Some(table), Some(Ok(own))) = (table, own) {
                let same = Arc::ptr_eq(table, &own);
                assert_eq!(same, table.hash == own.hash, "a table is held once");
            }
            format!("{:?} of {:?}", change.seq, table.map(|table| table.hash))
        }),
        _ => reader(stream.routes(Scope::subtree(route)), |routes| {
            format!("{routes:?}")
        }),
    }
}

struct World {
    routes: [DeviceRoute; 2],
    stream: Arc<Stream>,
    proxy: TestProxy,
    /// The watches the proxy holds, by the id of their request.
    watches: BTreeMap<u16, Watch>,
    /// The device whose next watch the proxy refuses.
    refuses: Option<usize>,
    /// What the proxy said last on the watches it holds.
    said: BTreeMap<(usize, &'static str), String>,
    followers: Vec<Follower>,
    batches: Vec<(Scope, Receiver<SampleBatch>)>,
    recorders: Vec<(Scope, Receiver<Tapped>)>,
    packets: Vec<Receiver<Packet>>,
}

impl World {
    /// Returns the watches of `field` of a device.
    fn watches_of(&self, of: usize, field: &str) -> Vec<Watch> {
        let route = self.routes[of];
        match field {
            "table" | "settings" => vec![table(route)],
            "changes" => vec![device(route), table(route)],
            _ => vec![device(route)],
        }
    }

    /// Returns the watches that what is followed and tapped asks for.
    fn wanted(&self) -> BTreeSet<Watch> {
        let followers = self.followers.iter();
        let followed = followers.flat_map(|one| self.watches_of(one.of, one.field));
        let batches = (self.batches.iter()).map(|(scope, _)| (*scope, "routes"));
        let recorders = (self.recorders.iter()).map(|(scope, _)| (*scope, "changes"));
        let tapped = batches.chain(recorders).flat_map(|(scope, field)| {
            let covered = [0, 1].into_iter().filter(move |of| {
                let heard = self.said.contains_key(&(*of, "routes"));
                scope.route == self.routes[*of] || heard && scope.covers(self.routes[*of])
            });
            covered.flat_map(move |of| self.watches_of(of, field))
        });
        followed.chain(tapped).collect()
    }

    /// Sends `update` on the watch `of`, if there is one.
    fn update(&self, of: Watch, update: &Update) -> bool {
        let watch = self.watches.iter().find(|(_, watch)| **watch == of);
        if let Some((id, _)) = watch {
            reply_update(&self.proxy, *id, update);
        }
        watch.is_some()
    }

    /// Notes that `text` was said of a field. Each of its followers gets it,
    /// in place of what it did not read yet of any field but the changes.
    fn tell(&mut self, of: usize, field: &'static str, text: String) {
        for one in &mut self.followers {
            if (one.of, one.field) == (of, field) {
                if field != "changes" {
                    one.due.clear();
                }
                one.due.push(text.clone());
            }
        }
        if field != "changes" {
            self.said.insert((of, field), text);
        }
    }

    fn refuse(&self, id: u16) {
        let refusal = Packet::proxy_error(id, crate::proto::rpc::RpcError::Invalid, "no mount");
        self.proxy.send(refusal.unwrap());
    }

    /// Lets the stream run until it waits, answering its requests, and holds
    /// it to the watches that are due.
    async fn settle(&mut self) {
        loop {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if self.proxy.sent.is_empty() {
                break;
            }
            let (name, id, args) = request(&self.proxy);
            if name == UNWATCH {
                let stopped = self.watches.remove(&decode(&args).unwrap());
                assert!(stopped.is_some(), "it stops a watch it has");
                let live: Vec<_> = self.watches.values().copied().collect();
                let root = live.contains(&device(self.routes[0]));
                let routes = self.routes;
                self.said.retain(|(of, field), _| match *field {
                    "table" | "settings" => live.contains(&table(routes[*of])),
                    field => live.contains(&device(routes[*of])) || root && field == "routes",
                });
                continue;
            }
            assert_eq!(name, WATCH);
            let watch: Watch = decode(&args).unwrap();
            assert_eq!(self.watches.insert(id, watch), None);
            let of = (self.routes.iter().position(|route| *route == watch.route)).unwrap();
            if watch.table {
                continue;
            }
            if self.refuses.take_if(|refused| *refused == of).is_some() {
                self.watches.remove(&id);
                self.refuse(id);
                tokio::time::sleep(Duration::from_millis(1)).await;
                self.end_device(of);
                continue;
            }
            // The proxy answers with the presence and the routes at once.
            self.update(watch, &Update::Presence(Err(None), None, None));
            self.tell(of, "presence", format!("{:?}", Presence::Connecting));
            self.update(watch, &routes_update(&self.routes[of..]));
            for of in of..2 {
                self.tell(of, "routes", format!("{:?}", &self.routes[of..]));
            }
        }
        let live: BTreeSet<_> = self.watches.values().copied().collect();
        assert_eq!(
            (live, self.watches.len()),
            (self.wanted(), self.wanted().len())
        );
        for one in &mut self.followers {
            let got: Vec<_> = std::iter::from_fn(|| (one.read)().unwrap()).collect();
            assert_eq!(got, std::mem::take(&mut one.due), "the {}", one.field);
        }
    }

    /// Holds what followed a device the proxy refused to have ended.
    fn end_device(&mut self, of: usize) {
        let route = self.routes[of];
        for one in self.followers.extract_if(.., |one| one.of == of) {
            assert_eq!(last(&one.read), Some(RecvError::Disconnected));
        }
        let batches = &mut self.batches;
        for (_, items) in batches.extract_if(.., |(scope, _)| scope.route == route) {
            assert_eq!(last(|| items.try_recv()), Some(RecvError::Disconnected));
        }
    }

    async fn take(&mut self, step: &str, of: usize, n: u32) {
        let route = self.routes[of];
        let scope = [everything(), exactly("/"), exactly("/1")][n as usize % 3];
        let (own, own_table) = (device(route), table(route));
        let hash = n % 3;
        match step {
            "follow" => {
                let field = FIELDS[n as usize % 7];
                let due = self.said.get(&(of, field)).cloned();
                self.followers.push(Follower {
                    of,
                    field,
                    read: follow(&self.stream, route, field),
                    due: Vec::from_iter(due),
                });
            }
            "leave" => {
                let gone = n as usize % 8;
                match of {
                    0 if gone < self.followers.len() => drop(self.followers.remove(gone)),
                    0 => {}
                    _ if n & 1 > 0 => drop(self.batches.pop()),
                    _ => drop(self.recorders.pop()),
                }
            }
            "batches" => self.batches.push((scope, self.stream.batches(scope))),
            "record" => self.recorders.push((scope, self.stream.recorded(scope))),
            "packets" => self.packets.push(self.stream.packets(scope)),
            "presence" => {
                let now = tokio::time::Instant::now().into_std();
                let (said, presence) = match n % 4 {
                    0 => (Ok(None), Presence::Alive { session: None }),
                    1 => {
                        let session = Some(WireSessionId::new(n));
                        (Ok(Some(n)), Presence::Alive { session })
                    }
                    2 => (Err(None), Presence::Connecting),
                    _ => {
                        let since = now - Duration::from_millis(n.into());
                        (Err(Some(n.into())), Presence::Lost { since, cause: None })
                    }
                };
                let url = (n & 4 > 0).then(|| format!("url {n}"));
                if self.update(own, &Update::Presence(said, None, url.clone())) {
                    url.into_iter().for_each(|url| self.tell(of, "link", url));
                    self.tell(of, "presence", format!("{presence:?}"));
                }
            }
            "metadata" => {
                let (update, state) = match n % 4 {
                    0 => (Update::Metadata(None), "Unsupported".to_string()),
                    1 => (Update::Metadata(Some(Vec::new())), "Pending".to_string()),
                    _ => (metadata_update(n), n.to_string()),
                };
                if self.update(own, &update) {
                    self.tell(of, "metadata", state);
                }
            }
            "table" if self.update(own_table, &table_update(hash)) => {
                let text = format!("{:?}", Some(hash));
                // The same table again keeps the settings read with it.
                if self.said.get(&(of, "table")) != Some(&text) {
                    self.said.remove(&(of, "settings"));
                    self.tell(of, "table", text);
                }
            }
            "settings" if self.update(own_table, &settings_update(hash, n)) => {
                let read_with = format!("{:?}", Some(hash));
                if self.said.get(&(of, "table")) == Some(&read_with) {
                    self.tell(of, "settings", format!("{:?} of {read_with}", Some(n)));
                }
            }
            "change" => {
                let change = Update::Setting("test.gain".to_string(), Some(n), vec![1].into());
                if self.update(own, &change) {
                    let named = self.said.get(&(of, "name")).cloned();
                    let named = named.unwrap_or("None".to_string());
                    self.tell(of, "changes", format!("{:?} of {named}", Some(n)));
                }
            }
            "name" => {
                let Update::Table(Ok(entries), None) = table_update(hash) else {
                    unreachable!("a table update holds a table");
                };
                if self.update(own, &Update::Recorded(Some(entries), None)) {
                    self.tell(of, "name", format!("Some({:?})", Some(hash)));
                }
            }
            "lag" if self.update(own, &Update::Lagged(5)) => {
                self.tell(of, "changes", "missed 5".to_string());
            }
            "refuse" => self.refuses = Some(of),
            "deny" => {
                let watch = self.watches.iter().find(|(_, watch)| **watch == own_table);
                if let Some((id, _)) = watch {
                    self.refuse(*id);
                    self.said.remove(&(of, "settings"));
                    self.tell(of, "table", "refused".to_string());
                }
            }
            // What a device says itself changes nothing the proxy said.
            "noise" => {
                self.proxy.send(Packet::heartbeat_session(9, route));
                self.proxy
                    .send(announcement("test.gain", Some(1), &[1], route));
                self.proxy
                    .send(Packet::link(LinkStatus::SensorDisconnected));
                description(route, 9)
                    .into_iter()
                    .for_each(|record| self.proxy.send(record));
            }
            _ => {}
        }
        self.settle().await;
    }

    /// Ends the session after one more packet, as the proxy stops, the owner
    /// closes it or the socket goes. Each device is lost first, and then
    /// everything that takes from the stream ends, with those who come late.
    async fn end(self, end: usize) {
        let World { stream, proxy, .. } = self;
        let packets = stream.packets(everything());
        let batches = stream.batches(everything());
        let recorded = stream.recorded(everything());
        tokio::time::sleep(Duration::from_millis(1)).await;
        proxy.send(Packet::heartbeat(self.routes[1]));
        let why = match end {
            0 => {
                proxy.send(Packet::link(LinkStatus::Stopped));
                RecvError::Stopped
            }
            1 => {
                tokio::time::sleep(Duration::from_millis(1)).await;
                stream.root.session().close();
                RecvError::Closed
            }
            _ => {
                drop(proxy);
                RecvError::Disconnected
            }
        };
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(packets.try_recv().is_ok_and(|last| last.is_some()));
        for one in &self.followers {
            let said = self.said.get(&(one.of, one.field));
            if one.field == "presence" && !said.is_some_and(|said| said.starts_with("Lost")) {
                let lost = (one.read)().unwrap().unwrap();
                assert!(lost.starts_with("Lost") && lost.contains("ProxyLost"));
            }
            assert_eq!((one.read)(), Err(why), "a follower of the {}", one.field);
        }
        let late = FIELDS.map(|field| follow(&stream, self.routes[0], field));
        let taps = [packets, stream.packets(everything())];
        let batches = [batches, stream.batches(everything())];
        let recorded = [recorded, stream.recorded(everything())];
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(late.iter().all(|late| last(late) == Some(why)));
        assert!((taps.iter()).all(|items| last(|| items.try_recv()) == Some(why)));
        assert!((batches.iter()).all(|items| last(|| items.try_recv()) == Some(why)));
        assert!((recorded.iter()).all(|items| last(|| items.try_recv()) == Some(why)));
    }
}

/// Whoever follows a device gets what the proxy says of it, and the stream
/// asks the proxy for that alone.
#[test]
fn followers_get_what_the_proxy_says() {
    let step = prop::sample::select(STEPS.split(' ').collect::<Vec<_>>());
    let steps = prop::collection::vec((step, 0..2usize, 0..64u32), 0..50);
    proptest!(|(steps in steps, end in 0..3usize)| paused(async {
        let (session, proxy) = Session::test_pair_on(&Supervisor::current());
        let mut world = World {
            routes: [DeviceRoute::root(), "/1".parse().unwrap()],
            stream: Arc::new(Stream::new(Handle::root(session))),
            proxy,
            watches: BTreeMap::new(),
            refuses: None,
            said: BTreeMap::new(),
            followers: Vec::new(),
            batches: Vec::new(),
            recorders: Vec::new(),
            packets: Vec::new(),
        };
        for (step, of, n) in steps {
            world.take(step, of, n).await;
        }
        world.end(end).await;
    }));
}

/// A receiver keeps the stream running without the view it came from, and
/// once the last is gone the session's socket closes. A raw recording is one
/// that asks the proxy for nothing. A stream over a session
/// that ended says so to those who follow it.
#[tokio::test(start_paused = true)]
async fn a_stream_runs_while_something_takes_from_it() {
    let route = DeviceRoute::root();
    let (session, proxy) = Session::test_pair_on(&Supervisor::current());
    let connection = Connection::over(session);
    let raw = Recorder::new(&connection.tree(route), Vec::new(), RecordMode::Raw);
    let presence = connection.device(route).presence_updates();
    drop(connection);
    tokio::time::sleep(Duration::from_millis(1)).await;
    let (id, watch) = watch_request(&proxy);
    assert!(watch == device(route) && proxy.sent.is_empty());
    reply_update(&proxy, id, &Update::Presence(Ok(None), None, None));
    let alive = Presence::Alive { session: None };
    assert_eq!(presence.recv_async().await, Ok(alive));
    drop((presence, raw));
    tokio::time::sleep(Duration::from_millis(1)).await;
    let left = std::iter::repeat_with(|| proxy.sent.try_recv().err());
    let gone = Some(crate::chan::TryRecvError::Disconnected);
    assert_eq!(left.flatten().next(), gone);

    let (session, proxy) = Session::test_pair_on(&Supervisor::current());
    drop(proxy);
    let stream = Arc::new(Stream::new(Handle::root(session)));
    let batches = stream.batches(everything());
    assert_eq!(
        batches.recv_async().await.err(),
        Some(RecvError::Disconnected)
    );
}
