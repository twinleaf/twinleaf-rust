//! The [`SettingsCache`] of setting values a device announces, and the
//! [`Snapshot`] that fills it.

use crate::proto::rpc::{RpcError, RpcMetaFlags};
use crate::proto::SessionId;
use crate::session::rpc::{CallError, Next, ReadWindow, RpcRegistry, READ_WINDOW};
use crate::session::SettingChange;
use crate::tio::rpc::RpcReply;
use std::collections::{BTreeMap, BTreeSet};

/// A fact about one device, which the engine takes to keep the device's RPC
/// table and settings current.
#[derive(Debug, Clone)]
pub(crate) enum DeviceEvent {
    /// A heartbeat from the device.
    Heartbeat {
        /// The session the device reports, when its heartbeat carries one.
        session_id: Option<SessionId>,
        /// The sequence number of the device's last setting announcement, when
        /// its heartbeat carries one.
        settings: Option<u32>,
    },
    /// The hash of the RPC table the device has now, from the `rpc.hash`
    /// announcement that firmware whose table changes with `dev.priv` sends.
    NewHash(u32),
    /// A setting the device announced. An `rpc.hash` announcement arrives
    /// here as well as in [`NewHash`](Self::NewHash), and one whose name is
    /// not UTF-8 never arrives.
    Setting {
        /// The change it announced.
        change: SettingChange,
        /// Whether it ends its commit.
        ends: bool,
    },
}

/// The counter a device raises on every setting announcement, numbering each.
const SETTINGS_VERSION: &str = "settings.version";

/// The most snapshots one call takes of values that keep moving.
const SNAPSHOT_ATTEMPTS: usize = 3;

/// What a host does next to keep a [`SettingsCache`] exact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheAction {
    /// Nothing, as the cache is as exact as the events so far show.
    Keep,
    /// Take a snapshot with [`SettingsCache::snapshot`], since an
    /// announcement was missed.
    Snapshot,
}

/// The values of a device's announced settings and reports, exactly as the
/// device announced them.
///
/// It holds every readable, announced entry that is not a capture, as the
/// registry describes them, read in one snapshot and kept by the numbered
/// announcements after it, each commit's applied together at the one that
/// ends it. An announcement numbered at or before the last one heard is
/// already held and changes nothing. One numbered past the next, or a
/// heartbeat ahead of the last one applied, drops every value and the commit
/// heard so far until the next snapshot. While it waits for a snapshot, every
/// numbered announcement and every heartbeat that carries the count asks for
/// one. A value it holds is at most one heartbeat old. A device without
/// `settings.version`, or one that does not number its announcements, is never
/// cached.
#[derive(Debug)]
pub(crate) struct SettingsCache {
    cached: BTreeSet<String>,
    values: BTreeMap<String, Vec<u8>>,
    applied: Option<u32>,
    /// The announcements heard since the last one applied, each of an entry held with its value,
    /// which the one that ends their commit applies.
    commit: Vec<Option<(String, Vec<u8>)>>,
}

impl SettingsCache {
    /// Creates an empty cache for the device `registry` describes, to be
    /// filled by a snapshot.
    pub(crate) fn new(registry: &RpcRegistry) -> SettingsCache {
        let cached = match registry.find(SETTINGS_VERSION) {
            None => BTreeSet::new(),
            Some(_) => registry
                .iter()
                .filter(|rpc| {
                    let flags = rpc.meta.flags();
                    flags.contains(RpcMetaFlags::READABLE | RpcMetaFlags::ANNOUNCED)
                        && !flags.contains(RpcMetaFlags::CAPTURE)
                })
                .map(|rpc| rpc.full_name.clone())
                .collect(),
        };
        SettingsCache {
            cached,
            values: BTreeMap::new(),
            applied: None,
            commit: Vec::new(),
        }
    }

    /// Takes one event from the device, applying an announcement in sequence
    /// and checking a heartbeat against the last one applied, and says what
    /// the host does next.
    pub(crate) fn observe(&mut self, event: &DeviceEvent) -> CacheAction {
        if self.cached.is_empty() {
            return CacheAction::Keep;
        }
        match event {
            DeviceEvent::Heartbeat {
                session_id: Some(_),
                settings,
            } => {
                let Some(settings) = settings else {
                    self.forget();
                    return CacheAction::Keep;
                };
                match self.applied {
                    Some(applied) if ahead(*settings, applied) => self.drop_values(),
                    Some(_) => CacheAction::Keep,
                    None => CacheAction::Snapshot,
                }
            }
            DeviceEvent::Setting {
                change: SettingChange { seq: None, .. },
                ..
            } => {
                self.forget();
                CacheAction::Keep
            }
            DeviceEvent::Setting {
                change: change @ SettingChange { seq: Some(seq), .. },
                ends,
            } => match self
                .applied
                .map(|at| at.wrapping_add(self.commit.len() as u32))
            {
                None => CacheAction::Snapshot,
                Some(heard) if *seq == heard.wrapping_add(1) => {
                    let held = (change.name.clone(), change.reply.clone());
                    self.commit
                        .push(self.cached.contains(&change.name).then_some(held));
                    if *ends {
                        self.values.extend(self.commit.drain(..).flatten());
                        self.applied = Some(*seq);
                    }
                    CacheAction::Keep
                }
                Some(heard) if ahead(*seq, heard) => self.drop_values(),
                Some(_) => CacheAction::Keep,
            },
            DeviceEvent::Heartbeat {
                session_id: None, ..
            }
            | DeviceEvent::NewHash(_) => CacheAction::Keep,
        }
    }

    /// Returns the sequence number of the last announcement applied, or
    /// `None` while the cache waits for a snapshot.
    pub(crate) fn version(&self) -> Option<u32> {
        self.applied
    }

    /// Returns every value held, by name.
    pub(crate) fn values(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.values
    }

    /// Whether the values held are as of announcement `seq` or later, as a cache that caches
    /// nothing always is.
    pub(crate) fn covers(&self, seq: u32) -> bool {
        self.cached.is_empty() || self.applied.is_some_and(|applied| !ahead(seq, applied))
    }

    /// Returns a snapshot of every cached value to take, or `None` for a
    /// cache that caches nothing, which takes none.
    pub(crate) fn snapshot(&self) -> Option<Snapshot> {
        (!self.cached.is_empty()).then(|| Snapshot {
            cached: self.cached.iter().cloned().collect(),
            phase: Phase::Count(None),
        })
    }

    /// Holds `values`, which a snapshot read at count `at`, in place of every
    /// value held.
    pub(crate) fn settle(&mut self, (at, values): Settled) {
        self.values = values;
        self.applied = Some(at);
    }

    /// Drops every value until the next snapshot.
    fn drop_values(&mut self) -> CacheAction {
        self.values.clear();
        self.commit.clear();
        self.applied = None;
        CacheAction::Snapshot
    }

    /// Stops caching for good, as the device cannot be kept exact.
    fn forget(&mut self) {
        self.cached.clear();
        self.drop_values();
    }
}

/// The count a snapshot holds its values at, and the values by name.
pub(crate) type Settled = (u32, BTreeMap<String, Vec<u8>>);

/// A snapshot of every value a [`SettingsCache`] caches, which
/// [`SettingsCache::snapshot`] starts. It sends nothing itself.
/// [`poll`](Self::poll) names each read to ask, and [`answer`](Self::answer)
/// takes each answer.
///
/// It reads `settings.version`, then every cached value and
/// `settings.version` again, until both reads agree. If they never do, the
/// last read is kept at the first version, and the announcements between
/// the two, still to be observed, bring it up to date. A value the device
/// refuses to read, for any reason but a timeout, is not held. A
/// read that times out is asked again as [`ReadWindow`] does. The third
/// timeout of one read, or any other error, ends the snapshot.
pub(crate) struct Snapshot {
    cached: Vec<String>,
    phase: Phase,
}

/// Names a read a [`Snapshot`] asked for, to hand its answer back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ticket {
    /// The read of `settings.version`.
    Count,
    /// The read of a cached value, by the number of its ask.
    Value(u32),
}

/// What a [`Snapshot`] does next.
#[derive(Debug)]
pub(crate) enum Step {
    /// Ask for the read of the entry, whose answer goes back with the ticket.
    Read(Ticket, String),
    /// Wait for an answer.
    Wait,
    /// The snapshot ended, with what it read or why it failed. It waits on
    /// nothing after.
    Done(Result<Settled, CallError>),
}

/// Where a [`Snapshot`] is, and the last walk over the cached values it
/// took, if any.
enum Phase {
    /// The count is to be read.
    Count(Option<Walk>),
    /// The count is asked for, and its reply once it comes.
    Counting(Option<Walk>, Option<Result<Vec<u8>, CallError>>),
    /// The cached values are read.
    Walking(Walk, ReadWindow<std::vec::IntoIter<String>>),
    /// The snapshot ended.
    Ended,
}

/// One walk of a [`Snapshot`] over the cached values, its number, the count
/// it began at and what it read.
struct Walk {
    walks: usize,
    at: u32,
    values: BTreeMap<String, Vec<u8>>,
}

impl Snapshot {
    /// Returns what the snapshot does next. It names one read at a time, so
    /// the caller polls again until it waits or is done.
    pub(crate) fn poll(&mut self) -> Step {
        loop {
            self.phase = match std::mem::replace(&mut self.phase, Phase::Ended) {
                Phase::Count(walked) => {
                    self.phase = Phase::Counting(walked, None);
                    return Step::Read(Ticket::Count, SETTINGS_VERSION.to_string());
                }
                Phase::Counting(walked, None) => {
                    self.phase = Phase::Counting(walked, None);
                    return Step::Wait;
                }
                Phase::Counting(walked, Some(reply)) => {
                    let at = match version(reply) {
                        Ok(at) => at,
                        Err(error) => return Step::Done(Err(error)),
                    };
                    let walks = match walked {
                        Some(walk) if at == walk.at || walk.walks == SNAPSHOT_ATTEMPTS => {
                            return Step::Done(Ok((walk.at, walk.values)));
                        }
                        Some(walk) => walk.walks + 1,
                        None => 1,
                    };
                    let values = BTreeMap::new();
                    let reads = ReadWindow::new(self.cached.clone(), READ_WINDOW);
                    Phase::Walking(Walk { walks, at, values }, reads)
                }
                Phase::Walking(mut walk, mut reads) => match reads.poll() {
                    Next::Ask(ask, name) => {
                        let name = name.clone();
                        self.phase = Phase::Walking(walk, reads);
                        return Step::Read(Ticket::Value(ask), name);
                    }
                    Next::Wait => {
                        self.phase = Phase::Walking(walk, reads);
                        return Step::Wait;
                    }
                    Next::Reply(name, Ok(value)) => {
                        walk.values.insert(name, value);
                        Phase::Walking(walk, reads)
                    }
                    Next::Reply(_, Err(CallError::DeviceError(refusal)))
                        if refusal.error != RpcError::Timeout =>
                    {
                        Phase::Walking(walk, reads)
                    }
                    Next::Reply(_, Err(error)) => return Step::Done(Err(error)),
                    Next::Done => Phase::Count(Some(walk)),
                },
                Phase::Ended => return Step::Wait,
            };
        }
    }

    /// Takes `reply`, the answer to the read `ticket` names. An answer no
    /// read awaits changes nothing.
    pub(crate) fn answer(&mut self, ticket: Ticket, reply: Result<Vec<u8>, CallError>) {
        match &mut self.phase {
            Phase::Counting(_, awaited @ None) if ticket == Ticket::Count => *awaited = Some(reply),
            Phase::Walking(_, reads) => {
                if let Ticket::Value(ask) = ticket {
                    reads.answer(ask, reply);
                }
            }
            Phase::Count(_) | Phase::Counting(..) | Phase::Ended => {}
        }
    }
}

/// Returns the RPC table hash an announcement of `name` with `reply` gives,
/// a little endian `u32` from `rpc.hash`, or `None` for any other setting.
pub(super) fn rpc_hash(name: &[u8], reply: &[u8]) -> Option<u32> {
    let value = reply.get(..4).filter(|_| name == b"rpc.hash")?;
    Some(u32::from_le_bytes(value.try_into().ok()?))
}

/// Decodes the reply to a read of `settings.version`.
fn version(reply: Result<Vec<u8>, CallError>) -> Result<u32, CallError> {
    u32::decode_reply(&reply?).map_err(|error| CallError::InvalidReply(error.into()))
}

/// Whether sequence number `seq` comes after `applied`, across a wrap.
fn ahead(seq: u32, applied: u32) -> bool {
    (seq.wrapping_sub(applied) as i32) > 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::rpc::{RpcDescriptor, RpcErrorPayload};

    /// Answers to reads that are no value, as none came in time, it was refused or a proxy gave up.
    const LATE: i32 = -1;
    const REFUSED: i32 = -2;
    const GIVEN_UP: i32 = -3;

    /// The cache of a device that keeps count if `counted`, with a setting and a report to hold,
    /// and a clock and a capture that it does not.
    fn cache(counted: bool) -> SettingsCache {
        let kept = [("setting", 0xA310), ("status", 0xA110)];
        let others = [("clock", 0x8140), ("capture", 0xB110)];
        let counter = counted.then_some((SETTINGS_VERSION, 0x8140));
        let entries = kept.into_iter().chain(others).chain(counter);
        let entries = entries.map(|(name, meta)| RpcDescriptor::from_meta(meta, name.to_string()));
        SettingsCache::new(&RpcRegistry::new(entries.collect()))
    }

    /// Fills `cache` by a snapshot that `replies` answer in order, and returns what it asked.
    fn fill(cache: &mut SettingsCache, replies: &[i32]) -> Vec<String> {
        let (mut replies, mut asked) = (replies.iter(), Vec::new());
        let mut snapshot = cache.snapshot().expect("a cache that holds values");
        let refused = |error| {
            let extra = Vec::new();
            Err(CallError::DeviceError(RpcErrorPayload { error, extra }))
        };
        loop {
            match snapshot.poll() {
                Step::Read(ticket, name) => {
                    let reply = match *replies.next().expect("no more reads") {
                        LATE => Err(CallError::Timeout),
                        REFUSED => refused(RpcError::State),
                        GIVEN_UP => refused(RpcError::Timeout),
                        value => Ok(value.to_le_bytes().to_vec()),
                    };
                    snapshot.answer(ticket, reply);
                    asked.push(name);
                }
                Step::Wait => panic!("the snapshot waits on reads already answered"),
                Step::Done(taken) => {
                    taken.into_iter().for_each(|taken| cache.settle(taken));
                    return asked;
                }
            }
        }
    }

    /// A snapshot reads each value between two reads of the count, over again while the count
    /// moves and three times at most, asks again what timed out and leaves out what is refused.
    #[test]
    fn a_snapshot_holds_every_value_that_its_device_gives_as_of_one_count() {
        for (replies, held) in [
            (&[4, 7, 2, 4][..], [Some(4), Some(7), Some(2)]),
            (&[4, 7, REFUSED, 4], [Some(4), Some(7), None]),
            (&[4, LATE, 2, 2, 4], [Some(4), Some(2), Some(2)]),
            (&[1, 1, 1, 2, 2, 2, 2], [Some(2); 3]),
            (&[0, 1, 1, 1, 2, 2, 2, 3, 3, 3], [Some(2), Some(3), Some(3)]),
            (&[4, 7, GIVEN_UP], [None; 3]),
        ] {
            let mut cache = cache(true);
            let asked = fill(&mut cache, replies);
            let order = [SETTINGS_VERSION, "setting", "status", SETTINGS_VERSION];
            assert_eq!(asked.len(), replies.len(), "{replies:?} are what is read");
            assert!(asked.len() != 4 || asked == order, "{asked:?} in order");
            let value = |name| cache.values.get(name).map(|value| value[0].into());
            let now = [cache.version(), value("setting"), value("status")];
            assert_eq!(now, held, "{replies:?} leave this");
        }
    }

    /// The count of announcements wraps, and the values go once one was missed. A device that
    /// stops counting, or never did, is not cached.
    #[test]
    fn a_device_is_cached_as_long_as_it_counts_its_announcements() {
        let setting = |seq| {
            let change = SettingChange::new("setting".to_string(), seq, vec![2], None);
            DeviceEvent::Setting { change, ends: true }
        };
        let session_id = Some(SessionId::new(1));
        let heartbeat = |settings| DeviceEvent::Heartbeat {
            session_id,
            settings,
        };
        for (event, action, count, cached) in [
            (setting(Some(0)), CacheAction::Keep, Some(0), true),
            (setting(Some(1)), CacheAction::Snapshot, None, true),
            (heartbeat(Some(0)), CacheAction::Snapshot, None, true),
            (setting(None), CacheAction::Keep, None, false),
            (heartbeat(None), CacheAction::Keep, None, false),
        ] {
            let mut cache = cache(true);
            fill(&mut cache, &[7, 1, 1, 7]);
            cache.applied = Some(u32::MAX);
            assert_eq!(cache.observe(&event), action, "{event:?}");
            assert_eq!(cache.version(), count, "{event:?}");
            assert_eq!(cache.values.is_empty(), count.is_none(), "{event:?}");
            assert_eq!(cache.snapshot().is_some(), cached, "{event:?}");
            assert_eq!(cache.covers(1), !cached, "{event:?}");
        }
        let mut never = cache(false);
        assert_eq!(never.observe(&setting(Some(1))), CacheAction::Keep);
        assert!(never.snapshot().is_none() && never.covers(1));
    }
}
