//! The [`SettingsCache`] of setting values a device announces.

use crate::proto::rpc::{RpcMetaFlags, RpcValueType};
use crate::proto::SessionId;
use crate::session::rpc::{
    until_settled, CallError, Outcome, PendingReply, ReadPipeline, RpcRegistry, READ_WINDOW,
};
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
    /// A new RPC table hash. `Some(hash)` comes from the `rpc.hash`
    /// announcement firmware whose table changes with `dev.priv` sends.
    /// `None` follows a reconnection and asks for a refresh.
    NewHash(Option<u32>),
    /// A setting the device announced. An `rpc.hash` announcement arrives
    /// here as well as in [`NewHash`](Self::NewHash), and one whose name is
    /// not UTF-8 never arrives.
    Setting {
        /// The change it announced.
        change: SettingChange,
        /// Whether it ends its commit, as each does of a device that does not mark where one ends.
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
    /// Take a snapshot with [`SettingsCache::snapshot_with`], since an
    /// announcement was missed.
    Snapshot,
}

/// The values of a device's announced settings and reports, exactly as the
/// device announced them.
///
/// It holds every readable, announced entry that is neither a capture nor
/// privileged, as the registry describes them, read in one snapshot and kept
/// by the numbered announcements after it, each commit's applied together
/// at the one that ends it. An announcement numbered at or before the last
/// one heard is already held and changes nothing. One numbered past the
/// next, or a heartbeat ahead of the last one applied, drops every value
/// and the commit heard so far until the next snapshot. While it waits for
/// a snapshot, every numbered announcement and every heartbeat that carries
/// the count asks for one. A
/// value it holds is at most one heartbeat old. A device without
/// `settings.version`, or one that does not number its announcements, is
/// never cached.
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
                        && !flags.contains(RpcMetaFlags::PRIVILEGED)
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

    /// Returns the value the device last announced for `name`, or `None` for
    /// an entry the cache does not hold or while it waits for a snapshot.
    #[cfg(test)]
    pub(crate) fn get(&self, name: &str) -> Option<&[u8]> {
        self.values.get(name).map(Vec::as_slice)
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

    /// Reads `settings.version`, then every cached value and `settings.version`
    /// again through `submit`, until both reads agree. If they never do, the
    /// last read is kept at the first version, and the announcements between
    /// the two, still to be observed, bring it up to date. A value the device
    /// refuses to read, which [`Outcome`] classes as an error, is not held. A
    /// read that times out is asked again as [`ReadPipeline`] does. The third
    /// timeout of one read, or any other error, ends the snapshot.
    pub(crate) async fn snapshot_with(
        &mut self,
        submit: impl Fn(&str, &[u8]) -> PendingReply,
    ) -> Result<(), CallError> {
        if self.cached.is_empty() {
            return Ok(());
        }
        let (submit, cached) = (&submit, &self.cached);
        let first = version(submit(SETTINGS_VERSION, &[]).await)?;
        let (at, values, _) = until_settled(first, SNAPSHOT_ATTEMPTS, |_| async move {
            let mut values = BTreeMap::new();
            let mut replies =
                ReadPipeline::new(cached, |name: &&String| submit(name, &[]), READ_WINDOW);
            for name in cached {
                let Some(reply) = replies.next().await else {
                    break;
                };
                match reply {
                    Ok(value) => {
                        values.insert(name.clone(), value);
                    }
                    Err(error) => match Outcome::of_reply(RpcValueType::Unit, Err(error)) {
                        Outcome::Error(CallError::DeviceError(_)) => {}
                        Outcome::Error(error) | Outcome::Unknown(error) => return Err(error),
                        _ => unreachable!("a call that failed is an error or unknown"),
                    },
                }
            }
            Ok((values, version(submit(SETTINGS_VERSION, &[]).await)?))
        })
        .await?;
        self.values = values;
        self.applied = Some(at);
        Ok(())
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
    use crate::proto::rpc::RpcError;
    use crate::session::rpc::{poll_once, resolved, timed_out, RpcDescriptor, RpcErrorPayload};
    use std::cell::{Cell, RefCell};
    use std::task::Poll;

    /// The metadata words of an announced read-write byte, an announced
    /// read-only one, a clock, a privileged announced byte, an announced
    /// capture, and the counter.
    const SETTING: u16 = 0xA310;
    const REPORT: u16 = 0xA110;
    const CLOCK: u16 = 0x8140;
    const PRIVILEGED: u16 = 0xE310;
    const CAPTURE: u16 = 0xB110;
    const COUNTER: u16 = 0x8140;

    const SESSION: SessionId = SessionId::new(1);

    fn registry(counter: bool) -> RpcRegistry {
        let mut registry = RpcRegistry::new(
            [
                ("test.amplitude", SETTING),
                ("test.status", REPORT),
                ("dev.uptime", CLOCK),
                ("test.secret", PRIVILEGED),
                ("test.capture", CAPTURE),
            ]
            .into_iter()
            .chain(counter.then_some((SETTINGS_VERSION, COUNTER)))
            .map(|(name, meta)| RpcDescriptor::from_meta(meta, name.to_string()))
            .collect(),
        );
        registry.session = Some(SESSION);
        registry
    }

    /// Answer `replies` in order, recording what was asked.
    fn snapshot(
        cache: &mut SettingsCache,
        replies: &[&[u8]],
    ) -> (Vec<String>, Result<(), CallError>) {
        let asked = RefCell::new(Vec::new());
        let replies = RefCell::new(replies.iter().map(|reply| reply.to_vec()));
        let taken = poll_once(std::pin::pin!(cache.snapshot_with(|name, _| {
            asked.borrow_mut().push(name.to_string());
            resolved(replies.borrow_mut().next())
        })));
        let Poll::Ready(taken) = taken else {
            panic!("the snapshot waits on replies already resolved");
        };
        (asked.into_inner(), taken)
    }

    /// A cache snapshotted at `version` with both values at 1.
    fn snapshotted(version: u32) -> SettingsCache {
        let mut cache = SettingsCache::new(&registry(true));
        let v = version.to_le_bytes();
        snapshot(&mut cache, &[&v, &[1], &[1], &v]).1.unwrap();
        cache
    }

    fn setting(name: &str, seq: Option<u32>, reply: u8) -> DeviceEvent {
        let change = SettingChange::new(name.to_string(), seq, vec![reply], None);
        DeviceEvent::Setting { change, ends: true }
    }

    fn heartbeat(session: SessionId, settings: Option<u32>) -> DeviceEvent {
        DeviceEvent::Heartbeat {
            session_id: Some(session),
            settings,
        }
    }

    /// Only what is readable, announced, and neither privileged nor a
    /// capture is read, between two reads of the counter.
    #[test]
    fn a_snapshot_reads_the_announced_values_between_two_counter_reads() {
        let mut cache = SettingsCache::new(&registry(true));
        let (asked, taken) = snapshot(&mut cache, &[&[4, 0, 0, 0], &[7], &[2], &[4, 0, 0, 0]]);

        assert!(taken.is_ok());
        assert_eq!(
            asked,
            [
                SETTINGS_VERSION,
                "test.amplitude",
                "test.status",
                SETTINGS_VERSION
            ]
        );
        assert_eq!(cache.get("test.amplitude"), Some(&[7][..]));
        assert_eq!(cache.get("test.status"), Some(&[2][..]));
        assert_eq!(cache.version(), Some(4));
    }

    /// A value the device refuses, as a platform without that hardware fact
    /// refuses `dev.model`, is not held, and the rest of the snapshot stands.
    #[test]
    fn a_refused_read_is_not_held() {
        let mut cache = SettingsCache::new(&registry(true));
        let refused = CallError::DeviceError(RpcErrorPayload {
            error: RpcError::State,
            extra: Vec::new(),
        });
        let replies = RefCell::new(
            [
                Ok(vec![4, 0, 0, 0]),
                Ok(vec![7]),
                Err(refused),
                Ok(vec![4, 0, 0, 0]),
            ]
            .into_iter(),
        );
        let taken = poll_once(std::pin::pin!(cache.snapshot_with(|_, _| {
            let (resolve, reply) = crate::chan::bounded(1);
            let next = replies.borrow_mut().next();
            resolve.send(next.expect("four reads")).unwrap();
            PendingReply { reply }
        })));

        assert!(matches!(taken, Poll::Ready(Ok(()))));
        assert_eq!(cache.get("test.amplitude"), Some(&[7][..]));
        assert_eq!(cache.get("test.status"), None);
        assert_eq!(cache.version(), Some(4));
    }

    /// A read that times out once is asked again, and the snapshot holds
    /// every value.
    #[test]
    fn a_snapshot_in_which_one_read_times_out_once_holds_every_value() {
        let mut cache = SettingsCache::new(&registry(true));
        let first_ask = Cell::new(true);
        let taken = poll_once(std::pin::pin!(cache.snapshot_with(|name, _| {
            match name {
                SETTINGS_VERSION => resolved(Some(vec![4, 0, 0, 0])),
                "test.amplitude" if first_ask.replace(false) => timed_out(),
                "test.amplitude" => resolved(Some(vec![7])),
                "test.status" => resolved(Some(vec![2])),
                _ => resolved(None),
            }
        })));

        assert!(matches!(taken, Poll::Ready(Ok(()))), "{taken:?}");
        assert_eq!(cache.get("test.amplitude"), Some(&[7][..]));
        assert_eq!(cache.get("test.status"), Some(&[2][..]));
        assert_eq!(cache.version(), Some(4));
    }

    /// A counter that moves during a read is read again. One that never
    /// settles keeps the last read at its first count, for the announcements
    /// between to finish.
    #[test]
    fn a_counter_that_moves_during_a_snapshot_takes_it_again() {
        let mut cache = SettingsCache::new(&registry(true));
        let (asked, taken) = snapshot(
            &mut cache,
            &[
                &[1, 0, 0, 0],
                &[1],
                &[1],
                &[2, 0, 0, 0],
                &[2],
                &[2],
                &[2, 0, 0, 0],
            ],
        );
        assert!(taken.is_ok());
        assert_eq!(
            asked.len(),
            7,
            "the count read after one try opens the next"
        );
        assert_eq!(cache.get("test.amplitude"), Some(&[2][..]));
        assert_eq!(cache.version(), Some(2));

        let mut cache = SettingsCache::new(&registry(true));
        let counts: Vec<[u8; 4]> = (0..=SNAPSHOT_ATTEMPTS as u32)
            .map(u32::to_le_bytes)
            .collect();
        let replies: Vec<&[u8]> = [&counts[0][..]]
            .into_iter()
            .chain(
                counts[1..]
                    .iter()
                    .flat_map(|count| [&[3], &[3], &count[..]]),
            )
            .collect();
        assert!(snapshot(&mut cache, &replies).1.is_ok());
        assert_eq!(cache.version(), Some(SNAPSHOT_ATTEMPTS as u32 - 1));
        assert_eq!(
            cache.observe(&setting(
                "test.amplitude",
                Some(SNAPSHOT_ATTEMPTS as u32),
                9
            )),
            CacheAction::Keep
        );
        assert_eq!(cache.get("test.amplitude"), Some(&[9][..]));
    }

    /// The next announcement is applied, one the snapshot already holds is
    /// skipped, and one past a gap drops every value.
    #[test]
    fn announcements_apply_in_sequence_and_a_gap_drops_the_values() {
        let mut cache = snapshotted(4);
        assert_eq!(
            cache.observe(&setting("test.amplitude", Some(4), 8)),
            CacheAction::Keep
        );
        assert_eq!(cache.get("test.amplitude"), Some(&[1][..]), "already held");
        assert_eq!(
            cache.observe(&setting("test.amplitude", Some(5), 8)),
            CacheAction::Keep
        );
        assert_eq!(
            cache.observe(&setting("dev.reboot", Some(6), 0)),
            CacheAction::Keep
        );
        assert_eq!(cache.get("test.amplitude"), Some(&[8][..]));
        assert_eq!(cache.get("dev.reboot"), None, "counted but not held");
        assert_eq!(cache.version(), Some(6));

        assert_eq!(
            cache.observe(&setting("test.status", Some(8), 3)),
            CacheAction::Snapshot
        );
        assert_eq!(cache.get("test.amplitude"), None);
        assert_eq!(cache.version(), None);
        assert_eq!(
            cache.observe(&setting("test.status", Some(9), 3)),
            CacheAction::Snapshot,
            "still waiting"
        );
    }

    /// A heartbeat ahead of the last announcement applied shows one was
    /// missed, and one behind or level does not.
    #[test]
    fn a_heartbeat_ahead_of_the_cache_drops_the_values() {
        let mut cache = snapshotted(4);
        assert_eq!(
            cache.observe(&heartbeat(SESSION, Some(4))),
            CacheAction::Keep
        );
        assert_eq!(
            cache.observe(&heartbeat(SESSION, Some(3))),
            CacheAction::Keep
        );
        assert_eq!(
            cache.observe(&heartbeat(SESSION, Some(5))),
            CacheAction::Snapshot
        );
        assert_eq!(cache.get("test.amplitude"), None);

        let mut cache = snapshotted(u32::MAX);
        assert_eq!(
            cache.observe(&setting("test.amplitude", Some(0), 2)),
            CacheAction::Keep,
            "the count wraps"
        );
        assert_eq!(
            cache.observe(&heartbeat(SESSION, Some(1))),
            CacheAction::Snapshot
        );
    }

    /// Firmware without the counter, or that does not number what it
    /// announces, cannot be kept exact, and is never read or cached.
    #[test]
    fn a_device_that_cannot_be_kept_exact_is_never_cached() {
        let mut cache = SettingsCache::new(&registry(false));
        let (asked, taken) = snapshot(&mut cache, &[]);
        assert!(asked.is_empty() && taken.is_ok());
        assert_eq!(
            cache.observe(&setting("test.amplitude", Some(1), 1)),
            CacheAction::Keep
        );
        assert_eq!(cache.get("test.amplitude"), None);

        for legacy in [heartbeat(SESSION, None), setting("test.amplitude", None, 1)] {
            let mut cache = snapshotted(4);
            assert_eq!(cache.observe(&legacy), CacheAction::Keep);
            assert_eq!(cache.get("test.amplitude"), None);
            let (asked, _) = snapshot(&mut cache, &[]);
            assert!(asked.is_empty(), "{legacy:?} is never read again");
        }
    }
}
