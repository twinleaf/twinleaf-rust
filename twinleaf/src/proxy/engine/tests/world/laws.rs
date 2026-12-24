//! What each client of a [`World`] is told, held against the laws.

use super::*;
use crate::proto::data::Metadata;
use crate::proxy::engine::tracker::RELOAD_DELAY;
use crate::tio::packet::ProxyRx;

impl World {
    /// Has each client take what the engine queued for it, as it heard `hearing` if it did, and
    /// checks what they all hold.
    pub(super) fn settle(&mut self, hearing: Option<&Flight>) {
        let mut clients = std::mem::take(&mut self.clients);
        for client in clients.values_mut() {
            self.tell(client, hearing);
        }
        self.clients = clients;
        let mut gone = self.gone.iter();
        let quiet = gone.all(|outbox| outbox.take().packets.is_empty());
        assert!(quiet, "1: a client that left is told more");
        self.check();
    }

    /// Has `client` take what the engine queued for it, as it heard `hearing` if it did.
    pub(super) fn tell(&mut self, client: &mut Client, hearing: Option<&Flight>) {
        let taken = client.outbox.take();
        assert!(taken.end.is_none(), "1: a client is let go");
        let places = client.places.clone();
        let shown = |place: Place| {
            // A status of more than the client sees is of all it sees.
            let (packet, source) = (&hearing?.packet, place.source);
            let above = packet.link_status().is_some() && source.starts_with(&packet.route());
            let at = if above { source } else { packet.route() };
            Some(packet.with_route(at.rerooted(&source, &place.prefix).ok()?))
        };
        let mut due = places.into_iter().filter_map(shown);
        let mut heard = false;
        for told in client.watches.values_mut() {
            told.news = 0;
        }
        for packet in taken.packets {
            match packet.payload() {
                Payload::ProxyRx(ProxyRx::Reply(part)) => {
                    assert!(!heard, "1: a packet ahead of what it changes");
                    let told = client.watches.get_mut(&part.req_id.value());
                    let told = told.expect("1: a watch it has");
                    if let Some(update) = told.joined.join(part.value) {
                        self.update(told, &mut client.parser, update, hearing);
                    }
                }
                Payload::RpcReply(reply) => {
                    self.replied(client, reply.req_id.value(), Ok(reply.value));
                }
                Payload::RpcError(error) => {
                    self.replied(client, error.req_id.value(), Err(error.code));
                }
                payload => {
                    heard = true;
                    let due = due.next().map(Packet::into_bytes);
                    assert_eq!(due.as_deref(), Some(packet.as_bytes()), "1: what it hears");
                    // It learns metadata from its watches alone.
                    if !matches!(payload, Payload::Metadata(..)) {
                        client.parser.push_packet(&packet).unwrap();
                    }
                }
            }
        }
        assert!(due.next().is_none(), "1: a packet it does not hear");
        let samples = |heard: &&Flight| matches!(heard.packet.payload(), Payload::Samples(_));
        let mut unread = hearing.filter(samples).is_some_and(|heard| {
            let (at, session) = (heard.packet.route(), heard.from.0);
            let held = |told: &Watched| told.device == Some(at) && told.held.0 == session;
            let some = |told: &Watched| told.metadata.as_ref().is_some_and(|held| !held.is_empty());
            let held = client.watches.values().any(|told| held(told) && some(told));
            held && self.devices[&at].unsure != Some(session)
        });
        while let Some(batch) = client.parser.pop_batch() {
            (unread, client.read) = (false, Some(Instant::now()));
            let session = batch.metadata().segment().timeref_session().value();
            let its = hearing.unwrap().from.0;
            assert_eq!(session, its, "2: the session of a sample");
        }
        assert!(!unread, "2: a sample ahead of its records");
        let setting = hearing.map(|heard| &heard.packet);
        let setting = setting.filter(|packet| matches!(packet.payload(), Payload::Setting(_)));
        for told in client.watches.values() {
            let from = |packet: &Packet| !told.table && told.device == Some(packet.route());
            let due = usize::from(setting.is_some_and(from));
            assert_eq!(told.news, due, "4: an announced setting, once");
        }
    }

    /// Has a client take `update` of one of its watches, whose metadata goes to its `parser`.
    fn update(
        &mut self,
        told: &mut Watched,
        parser: &mut PacketParser,
        update: Update,
        hearing: Option<&Flight>,
    ) {
        let now = Instant::now();
        let mut nowhere = Device::default();
        let device = told.device.and_then(|at| self.devices.get_mut(&at));
        let device = device.unwrap_or(&mut nowhere);
        let table = |hash: Option<u32>, session: Option<u32>| {
            let table = (session.unwrap(), hash.unwrap());
            // One read as its device restarts is told under the session before.
            let over = device.asked_in == Some(table.0) && device.is.0 != table.0;
            let its = |had: &Of| had.1 == table.1 && (had.0 == table.0 || over);
            assert!(device.had.iter().any(its), "5: a table its device had");
            table
        };
        match update {
            Update::Presence(presence, cause, url) => {
                let lost = |ago| Some((now - Duration::from_millis(ago?), cause));
                let presence = presence.map_err(lost);
                told.presence = Some(presence);
                assert_eq!(url.as_deref(), Some(URL), "3: the link that serves it");
            }
            Update::Metadata(records) => {
                let records = records.map(|records| records.into_iter().map(Vec::from));
                told.metadata = records.map(Iterator::collect);
                if told.metadata.as_ref().is_none_or(Vec::is_empty) {
                    parser.relearn_route(told.at);
                }
                for record in told.metadata.iter().flatten() {
                    let record = Packet::from_slice_prefix(record).unwrap().0;
                    let Payload::Metadata(read, _) = record.payload() else {
                        panic!("2: a packet that is no record");
                    };
                    if let Some(Metadata::Device(read)) = read.read() {
                        let session = read.session.value();
                        // An answer that a restart overtook brings back what it describes.
                        let newer = session >= told.held.0 || device.unclear;
                        assert!(newer, "2: metadata of an older session");
                        told.held.0 = session;
                    }
                    parser.push_packet(&record.with_route(told.at)).unwrap();
                }
            }
            Update::Table(loaded, _) => {
                let failed = matches!(told.loaded, Some(Err(_)));
                let loaded = loaded.map(|(hash, session, _)| table(hash, session));
                let loaded = loaded.map_err(|(code, _)| code);
                (told.loaded, told.settings, device.table) = (Some(loaded), None, loaded.ok());
                if loaded.is_err() {
                    let since = if told.new { now } else { now + RELOAD_DELAY };
                    device.failed = device.failed.or(Some(since));
                } else if failed {
                    self.met.insert("a table that failed loads again");
                }
            }
            Update::Settings(hash, count, values) => {
                let table = told.loaded.and_then(Result::ok).expect("5: a table first");
                assert_eq!(hash, Some(table.1), "5: the table it holds");
                let values: Values = (values.into_iter()).map(|(k, v)| (k, v.into())).collect();
                let counted = count.is_some() || values.is_empty();
                assert!(counted, "5: values as of no count");
                if let Some(count) = count.filter(|_| table.0 == device.is.0) {
                    let commit = (table.0, count);
                    let held = device.commits.get(&commit);
                    let held = held.expect("5: a count at which a commit ended");
                    assert!(*held == values, "5: every value as of {count}");
                    let before = std::mem::replace(&mut told.held.1, commit);
                    assert!(before.0 != table.0 || count >= before.1, "5: back in time");
                }
                // Each read that fails says that none are known.
                let (none, settings) = (count.is_none(), Some((count, values)));
                assert!(none || told.settings != settings, "5: settings told again");
                told.settings = settings;
                device.settled |= !told.new;
            }
            Update::Setting(name, count, value) => {
                let hearing = hearing.expect("4: a setting it hears");
                let Payload::Setting(setting) = hearing.packet.payload() else {
                    panic!("4: a setting no device announced");
                };
                let announced = (setting.name_str(), setting.seq, setting.reply);
                assert_eq!((Some(&*name), count, &value[..]), announced, "4: as it was");
                let named = told.named.expect("4: a table, or none, named first");
                let its = named.is_none_or(|named| named == hearing.from);
                // The engine may have missed that it restarted, or that it has another table.
                let missed = device.beat != Some(hearing.from.0) || device.unheard > 0;
                assert!(its || missed, "4: its table");
                told.news += 1;
            }
            Update::Recorded(named, _) => {
                let named = named.map(|(hash, session, _)| table(hash, session));
                assert_ne!(told.named, Some(named), "4: named again");
                told.named = Some(named);
            }
            Update::Routes(routes) => {
                let routes = routes.iter().map(|hops| DeviceRoute::from_hops(hops));
                told.routes = Some(routes.map(Result::unwrap).collect());
            }
            Update::Lagged(_) => panic!("4: a setting is missed"),
        }
    }

    /// Has `client` take what came of its call `id`, a value or the code of an error.
    fn replied(&mut self, client: &mut Client, id: u16, reply: Result<&[u8], u16>) {
        let now = Instant::now();
        let call = self.waiting.remove(&id);
        let call = call.expect("6: one answer to a call it made");
        let Some((since, newest, sent)) = call.replied else {
            return assert!(reply.is_err(), "6: a reply its device did not send");
        };
        let device = &self.devices[&call.device];
        // A table that failed has no settings to wait for.
        let shows = |told: &&Watched| {
            let once = told.held.1 != Of::default() && !matches!(told.loaded, Some(Err(_)));
            told.device == Some(call.device) && once && !call.stale
        };
        if let Ok(value) = reply {
            for told in client.watches.values().filter(shows) {
                let covered = device.covers(told, newest);
                assert!(covered, "6: ahead of the settings at {newest:?}");
                // The engine may have heard more by now, or not what it changed.
                let held = told.settings.as_ref().and_then(|of| of.1.get(call.name));
                let its = (told.held.1 .0, newest) == (sent.0, Some(sent.1));
                let held = held.filter(|_| its);
                assert!(held.is_none_or(|held| held == value), "6: as they say");
            }
            if now > since {
                self.met.insert("a held reply goes with the settings");
            }
            return;
        }
        assert_eq!(reply, Err(RpcError::Timeout.value()), "6: it is not known");
        let idle = device.watched[1].is_none_or(|last| last + LINGER <= now);
        self.met.insert(if now == since + DEFAULT_RPC_TIMEOUT {
            "a held reply runs out of time"
        } else if device.connected == Some(now) {
            "a held reply is cut off"
        } else {
            assert!(idle, "6: a reply fails for nothing");
            "a held reply loses its last watch"
        });
    }

    /// Checks what the clients hold now.
    fn check(&mut self) {
        let (now, sending) = (Instant::now(), self.sending());
        for (&at, device) in &mut self.devices {
            let its = || watches(&self.clients).filter(|told| told.device == Some(at));
            let any = its().next().is_some();
            for told in its() {
                device.watched[usize::from(told.table)] = Some(now);
            }
            let lost = device.said.is_none() || matches!(device.presence(now), Err(Some(_)));
            let askable = any && sending && !lost;
            device.askable = askable.then(|| device.askable.unwrap_or(now));
            if !device.heard && !any && !self.answered.contains(&at) {
                (device.said, device.vain) = (None, None);
            }
            let failed = device.failed == Some(now + RELOAD_DELAY);
            let calls = self.waiting.values();
            for call in calls.filter(|call| call.device == at && !call.stale) {
                let covers = |newest| its().any(|told| device.covers(told, newest));
                let due = |(_, newest, _)| failed || covers(newest);
                let due = call.replied.is_some_and(due);
                assert!(!due, "6: held though the settings cover it");
            }
        }
        let heard = self.devices.iter().filter(|(_, device)| device.heard);
        let heard: Vec<DeviceRoute> = heard.map(|(at, _)| *at).collect();
        let mut same: BTreeMap<(DeviceRoute, bool), &Watched> = BTreeMap::new();
        for client in self.clients.values() {
            for told in client.watches.values() {
                if !told.table {
                    let seen = client.places.iter().flat_map(|place| {
                        let seen = |at: &DeviceRoute| at.rerooted(&place.source, &place.prefix);
                        heard.iter().filter_map(move |at| seen(at).ok())
                    });
                    let seen: Vec<_> = seen.filter(|at| at.starts_with(&told.at)).collect();
                    let routes = told.routes.as_deref().unwrap_or_default();
                    assert_eq!(routes, seen, "3: the routes heard at {}", told.at);
                }
                let Some(at) = told.device else { continue };
                let none = !told.table && told.metadata.is_none();
                assert!(!none || self.devices[&at].without, "2: {at} has metadata");
                let one = same.entry((at, told.table)).or_insert(told);
                assert_eq!(one.metadata, told.metadata, "2: two watches of {at}");
                assert_eq!(one.loaded, told.loaded, "5: two watches of {at}");
                // One that comes while the table loads again is told no settings until it has.
                let device = &self.devices[&at];
                let loading = !device.settled || device.table != Some(device.is);
                let later = loading && (one.settings.is_none() || told.settings.is_none());
                assert!(
                    later || one.settings == told.settings,
                    "5: two watches of {at}"
                );
                let presence = (!told.table).then(|| self.devices[&at].presence(now));
                assert_eq!(told.presence, presence, "3: the presence of {at}");
            }
        }
    }

    /// Mends the link, and holds what each client comes to against what the devices are.
    pub(in super::super) async fn finish(mut self) -> BTreeSet<&'static str> {
        let mended = Instant::now();
        (self.late.0, self.faults) = (mended, BTreeMap::new());
        for cut in &mut self.cuts {
            (cut.1, cut.2) = (mended, true);
        }
        self.take(&Step::Wait(12_000)).await;
        self.end(mended, false);
        for nth in 0..self.clients.len() {
            for at in &ROUTES[..3] {
                self.take(&Step::Ask(at, "load.current", Some(nth))).await;
            }
        }
        // Twice, as a value that it has already is not announced.
        for at in ROUTES[..3].iter().cycle().take(6) {
            self.take(&Step::Ask(at, "test.amplitude", None)).await;
        }
        self.take(&Step::Wait(200)).await;
        self.end(mended, true);
        self.met
    }

    /// Checks that each client holds what the devices are, as all came through since `mended`,
    /// a setting of each among it if they `announced` one.
    fn end(&self, mended: Instant, announced: bool) {
        assert!(self.waiting.is_empty(), "9: a call is not answered");
        for client in self.clients.values() {
            for told in client.watches.values() {
                let Some(at) = told.device else { continue };
                let device = &self.devices[&at];
                if device.had.is_empty() {
                    continue;
                }
                if told.table {
                    let settings = Some((Some(device.count), device.values.clone()));
                    assert_eq!(told.loaded, Some(Ok(device.is)), "9: the table of {at}");
                    assert!(told.settings == settings, "9: the settings of {at}");
                    let again = device.asked_in.is_some();
                    assert!(again, "9: {at} came back, and its table stays");
                } else {
                    assert_eq!(told.presence, Some(Ok(Some(device.is.0))), "9: {at}");
                    // What a device that refuses broadcasts may be told under its record of the
                    // session before.
                    let its = told.held.0 == device.is.0 || device.without;
                    let whole = |held: &Vec<_>| !held.is_empty() && its;
                    let described = told.metadata.as_ref().map_or(device.without, whole);
                    assert!(described, "9: the metadata of {at}");
                    let mut tables = watches(&self.clients).filter(|told| told.table);
                    let table = tables.any(|told| told.device == Some(at));
                    let named = Some(table.then_some(device.is));
                    let early = device.early.is_some_and(|hash| hash != device.is.1);
                    let none = early && told.named == Some(None);
                    let its = !announced || none || told.named == named;
                    assert!(its, "9: the table settings are under");
                    let samples = at.is_empty() && !device.without;
                    let read = client.read > Some(mended);
                    assert!(read || !samples, "9: samples of {at}");
                }
            }
        }
    }
}
