//! The captures of the hub's devices, taken for the pages that ask.
//!
//! A capture RPC is one its device flags as a capture, or names with
//! `.capture` at its end. A page asks for one capture of it, or for captures
//! again and again with a delay between them, and takes its asks back. The
//! hub takes a capture a step at a time, as `twinleaf::device::capture`
//! lays the steps out. It triggers, asks the status until the device is
//! done, at once and then after waits that double from 2 ms to 100 ms,
//! reads the metadata, and reads the blocks one after another. One
//! call is in flight at a time, so a capture shares the device with the
//! stream and with every other call.
//!
//! One task runs each capture RPC some page wants, and ends once none does
//! or its device is lost. While pages want it again and again it waits the
//! shortest delay any of them asked after each capture it read, and at least
//! [`RETRY`] after one that failed. Between two steps it gives up a capture
//! no page wants any more.
//!
//! The capture RPCs a device lists are those of its newest table, each with
//! what its metadata, or the newest capture read of it, says it is of.
//!
//! Where a capture stands is a state every page hears, as [`Message::Capture`]
//! says, and a snapshot holds the newest. The capture itself goes only to
//! the pages that asked, as the capture frame `wire` lays out. Each is
//! numbered per RPC from 1, in the order the hub read them. A page's
//! [`Outbox`] keeps the newest capture of each RPC the page has not been
//! sent and drops the one it replaces, so a page that reads slowly is sent
//! fewer captures and holds up no other.

use crate::board::Board;
use crate::protocol::{CaptureInfo, CaptureLabel, CaptureState, Frame, Message};
use crate::wire;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;
use twinleaf::data::ops::Welch;
use twinleaf::data::{ColumnArray, ColumnOp};
use twinleaf::device::capture::{
    Capture, CaptureError, CaptureMetadata, CaptureReadout, CaptureStatus,
};
use twinleaf::device::rpc::{CallError, RpcDescriptor, RpcMetaFlags, RpcRegistry};
use twinleaf::device::{Presence, Receiver};
use twinleaf::{Device, DeviceRoute, DeviceTree};

/// The delays between two captures a page may ask for, in seconds.
const DELAY: (f64, f64) = (0.05, 10.0);
/// The delay of a page that asks for one that is no number.
const DEFAULT_DELAY: f64 = 0.5;
/// How long a repeating capture waits after one that failed, at least.
const RETRY: Duration = Duration::from_secs(1);
/// How long a device may take to finish a capture after its trigger.
const PATIENCE: Duration = Duration::from_secs(10);
/// How long the hub waits before it asks again whether a capture is done,
/// after the first ask, which follows the trigger at once. Each wait after
/// is twice the last, up to [`POLL_MAX`].
const POLL_FIRST: Duration = Duration::from_millis(2);
const POLL_MAX: Duration = Duration::from_millis(100);
/// How often a capture being read says how far it is.
const PROGRESS_EVERY: Duration = Duration::from_millis(100);

/// The amplitude spectral density of the capture `readout` holds, as the
/// hub estimates a signal's, by [`Welch`] over all its values, along the
/// reciprocal of its x: its `(frequency, density)` bins, frequency in
/// cycles per x unit and density in its units per root cycle per x unit.
/// None where its values do not decode, its x step is not a positive
/// number, or it has fewer values than an estimate needs.
pub(crate) fn spectrum_of(readout: &CaptureReadout) -> Vec<(f64, f64)> {
    let Ok(values) = readout.values_f64() else {
        return Vec::new();
    };
    let mut welch = Welch::new(values.len(), 1.0 / f64::from(readout.metadata.x_stride));
    welch.update_batch(&[], &ColumnArray::F64(values.into()));
    welch
        .output()
        .as_ref()
        .map(|estimate| estimate.points.clone())
        .unwrap_or_default()
}

/// Whether `desc` is a capture RPC, by its flag or by its name.
fn is_capture(desc: &RpcDescriptor) -> bool {
    desc.meta.flags().contains(RpcMetaFlags::CAPTURE) || desc.full_name.ends_with(".capture")
}

/// One capture RPC of one device.
type Key = (DeviceRoute, String);

/// What the pages are told of the capture `key`: it stands as `state`, the
/// last capture read of it is `number`, and its repeats wait `delay`.
fn message(key: &Key, state: CaptureState, number: u64, delay: Option<Duration>) -> Message {
    Message::Capture {
        route: key.0.to_string(),
        rpc: key.1.clone(),
        state,
        number,
        repeat: delay.map(|delay| delay.as_secs_f64()),
    }
}

/// Where a capture stands once its device is lost.
fn device_gone() -> CaptureState {
    CaptureState::Error {
        error: "the device is gone".to_string(),
        gone: true,
    }
}

impl From<&CaptureMetadata> for CaptureLabel {
    fn from(metadata: &CaptureMetadata) -> CaptureLabel {
        CaptureLabel {
            name: metadata.name.clone(),
            units: metadata.units.clone(),
            x_name: metadata.x_name.clone(),
            x_units: metadata.x_units.clone(),
        }
    }
}

/// What a page asks of a capture RPC.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Want {
    /// One capture, now.
    Once,
    /// Captures again and again, this many seconds after each.
    Repeat(f64),
    /// Nothing more.
    Stop,
}

/// The captures a page has not been sent yet, the newest of each RPC.
#[derive(Default)]
pub(crate) struct Outbox {
    newest: Mutex<BTreeMap<Key, Arc<Frame>>>,
    ready: Notify,
}

impl Outbox {
    /// Keeps `frame` as the newest capture of `key`, in place of one the
    /// page has not taken.
    fn put(&self, key: Key, frame: Arc<Frame>) {
        self.newest.lock().unwrap().insert(key, frame);
        self.ready.notify_one();
    }

    /// Waits until there is a capture, and takes them all.
    pub(crate) async fn take(&self) -> Vec<Arc<Frame>> {
        loop {
            let taken = std::mem::take(&mut *self.newest.lock().unwrap());
            if !taken.is_empty() {
                return taken.into_values().collect();
            }
            self.ready.notified().await;
        }
    }
}

/// One capture RPC, and the pages that want it.
#[derive(Default)]
struct Slot {
    /// What the pages are told it is, while its device's newest table has it.
    listed: Option<CaptureInfo>,
    /// The pages that asked for one capture, which the next one read
    /// answers.
    once: BTreeMap<u64, Arc<Outbox>>,
    /// The pages that asked for captures again and again, each with its
    /// delay.
    repeat: BTreeMap<u64, (Duration, Arc<Outbox>)>,
    /// The number of the last capture read.
    number: u64,
    /// Whether a task runs the captures. It ends only as it finds no page
    /// wants one, under the lock an ask starts another under.
    running: bool,
    /// Wakes the task as what the pages want changes.
    wake: Arc<Notify>,
}

impl Slot {
    /// The shortest delay a page asked for, or `None` when no page wants
    /// captures again and again.
    fn delay(&self) -> Option<Duration> {
        self.repeat.values().map(|(delay, _)| *delay).min()
    }

    fn wanted(&self) -> bool {
        !self.once.is_empty() || !self.repeat.is_empty()
    }
}

/// Why a capture was not read.
#[derive(Debug, PartialEq)]
enum Failure {
    /// No page wants it any more.
    Abandoned,
    /// Its device is lost, or the hub's connection ended.
    Gone,
    /// It failed, and stands as this state says.
    Stands(CaptureState),
}

impl Failure {
    fn error(text: impl ToString) -> Failure {
        Failure::Stands(CaptureState::Error {
            error: text.to_string(),
            gone: false,
        })
    }
}

impl From<CaptureError> for Failure {
    fn from(error: CaptureError) -> Failure {
        match error {
            busy if busy.is_busy() => Failure::Stands(CaptureState::Busy),
            CaptureError::Rpc(CallError::Timeout) => Failure::Stands(CaptureState::Timeout),
            other => Failure::error(other),
        }
    }
}

/// Whether a capture whose device reports `status` is done, `waited` after
/// its trigger, or why it never will be.
fn done(status: CaptureStatus, waited: Duration) -> Result<bool, Failure> {
    match status.finished()? {
        false if waited >= PATIENCE => Err(Failure::Stands(CaptureState::Timeout)),
        finished => Ok(finished),
    }
}

/// The capture `readout` holds as a page is sent it, cut to its elements,
/// or why a page cannot read it.
fn checked(mut readout: CaptureReadout) -> Result<CaptureReadout, Failure> {
    let meta = &readout.metadata;
    if !twinleaf::data::decodes(meta.data_type) {
        return Err(Failure::error(format!(
            "its elements are of type 0x{:02x}, which this proxy does not send",
            meta.data_type.value()
        )));
    }
    let bytes = meta.length as usize * meta.data_type.size();
    if readout.data.len() < bytes {
        return Err(Failure::error(format!(
            "it holds {} bytes, fewer than the {bytes} of its {} elements",
            readout.data.len(),
            meta.length
        )));
    }
    readout.data.truncate(bytes);
    Ok(readout)
}

/// Resolves once the device `presence` follows is lost, or the hub's
/// connection ends.
async fn lost(presence: &Receiver<Presence>) {
    loop {
        match presence.recv_async().await {
            Ok(Presence::Lost { .. }) => return,
            Ok(_) | Err(twinleaf::RecvError::Lagged(_)) => {}
            Err(_) => return,
        }
    }
}

/// What the task of a capture RPC does next.
enum Next {
    /// Takes a capture now.
    Now,
    /// Takes one at this time, unless what the pages want changes first.
    At(Instant),
    /// Ends, as no page wants one.
    Stop,
}

/// Every capture RPC of the hub's devices, and the tasks that take the
/// captures.
pub(crate) struct Captures {
    board: Arc<Board>,
    tree: DeviceTree,
    runtime: tokio::runtime::Handle,
    slots: Mutex<BTreeMap<Key, Slot>>,
}

impl Captures {
    /// The captures of the devices `tree` sees, whose tasks run on
    /// `runtime` and say on `board` how each stands.
    pub(crate) fn new(
        board: Arc<Board>,
        tree: &DeviceTree,
        runtime: &tokio::runtime::Handle,
    ) -> Arc<Captures> {
        Arc::new(Captures {
            board,
            tree: tree.clone(),
            runtime: runtime.clone(),
            slots: Mutex::new(BTreeMap::new()),
        })
    }

    /// Lists the capture RPCs of `table`, which `device` at `route` loaded,
    /// each with what its metadata says a capture of it is of. It asks each
    /// for its metadata once, all at once, and takes no capture. A device
    /// that does not answer one, or answers what is no metadata, has no
    /// label for it. A table the device has replaced by then lists nothing.
    pub(crate) fn list(
        self: &Arc<Self>,
        device: Device,
        route: DeviceRoute,
        table: Arc<RpcRegistry>,
    ) {
        let captures = self.clone();
        self.runtime.spawn(async move {
            let asked: Vec<_> = (table.iter())
                .filter(|desc| !desc.is_protocol() && is_capture(desc))
                .map(|desc| {
                    let metadata = Capture::new(&device, &desc.full_name).metadata();
                    (desc.full_name.clone(), metadata)
                })
                .collect();
            let mut listed = Vec::new();
            for (rpc, metadata) in asked {
                let label = metadata.await.ok().as_ref().map(CaptureLabel::from);
                listed.push(CaptureInfo { rpc, label });
            }
            let mut slots = captures.slots.lock().unwrap();
            let newest = device.rpc_registry_updates().try_recv();
            if !matches!(newest, Ok(Some(Ok(newest))) if Arc::ptr_eq(&newest, &table)) {
                return;
            }
            for ((at, _), slot) in slots.iter_mut() {
                if *at == route {
                    slot.listed = None;
                }
            }
            for info in listed {
                let slot = slots.entry((route, info.rpc.clone())).or_default();
                slot.listed = Some(info);
            }
            captures.tell_list(route, &slots);
        });
    }

    /// Tells every page which capture RPCs the device at `route` lists.
    fn tell_list(&self, route: DeviceRoute, slots: &BTreeMap<Key, Slot>) {
        let of_device = slots.iter().filter(|((at, _), _)| *at == route);
        self.board.say(Message::Captures {
            route: route.to_string(),
            captures: (of_device.filter_map(|(_, slot)| slot.listed.clone())).collect(),
        });
    }

    /// Takes what page `page` asks of the capture `rpc` of the device at
    /// `route`, whose captures go to `outbox`. An ask of what the hub does
    /// not list among the device's captures is dropped.
    pub(crate) fn ask(
        self: &Arc<Self>,
        page: u64,
        outbox: &Arc<Outbox>,
        route: &str,
        rpc: &str,
        want: Want,
    ) {
        let mut slots = self.slots.lock().unwrap();
        let listed = (route.parse().ok()).and_then(|route| {
            let key = (route, rpc.to_string());
            let slot = slots.get_mut(&key).filter(|slot| slot.listed.is_some())?;
            Some((key, slot))
        });
        let Some((key, slot)) = listed else {
            log::debug!("A page asked for {rpc} of {route}, which is no capture the hub lists");
            return;
        };
        match want {
            Want::Once => {
                slot.once.insert(page, outbox.clone());
            }
            Want::Repeat(delay) => {
                let delay = match delay.is_finite() {
                    true => delay.clamp(DELAY.0, DELAY.1),
                    false => DEFAULT_DELAY,
                };
                let delay = Duration::from_secs_f64(delay);
                slot.repeat.insert(page, (delay, outbox.clone()));
            }
            Want::Stop => {
                slot.once.remove(&page);
                slot.repeat.remove(&page);
            }
        }
        slot.wake.notify_one();
        if slot.wanted() && !slot.running {
            slot.running = true;
            self.runtime.spawn(self.clone().run(key));
        }
    }

    /// Takes back all that page `page` asked, as the page goes.
    pub(crate) fn forget(&self, page: u64) {
        for slot in self.slots.lock().unwrap().values_mut() {
            let asked = slot.once.remove(&page).is_some();
            if slot.repeat.remove(&page).is_some() || asked {
                slot.wake.notify_one();
            }
        }
    }

    /// Tells every page that the capture `key` stands as `state`.
    fn tell(&self, key: &Key, slot: &Slot, state: CaptureState) {
        self.board
            .say(message(key, state, slot.number, slot.delay()));
    }

    fn say(&self, key: &Key, state: CaptureState) {
        self.tell(key, &self.slots.lock().unwrap()[key], state);
    }

    /// Whether any page still wants the capture `key`.
    fn wanted(&self, key: &Key) -> bool {
        self.slots.lock().unwrap()[key].wanted()
    }

    /// What the task of `key` does next, after an attempt that ended at
    /// `ended` and left the capture as `last`, [`CaptureState::Idle`] for
    /// one that was read. It tells the pages how the capture stands
    /// meanwhile.
    fn next(&self, key: &Key, last: &CaptureState, ended: Option<Instant>) -> Next {
        let mut slots = self.slots.lock().unwrap();
        let slot = slots.get_mut(key).expect("a running capture has a slot");
        if !slot.once.is_empty() {
            return Next::Now;
        }
        match (slot.delay(), ended) {
            (None, _) => {
                slot.running = false;
                self.tell(key, slot, last.clone());
                Next::Stop
            }
            (Some(_), None) => Next::Now,
            (Some(delay), Some(ended)) if *last == CaptureState::Idle => {
                self.tell(key, slot, CaptureState::Waiting);
                Next::At(ended + delay)
            }
            (Some(delay), Some(ended)) => {
                self.tell(key, slot, last.clone());
                Next::At(ended + delay.max(RETRY))
            }
        }
    }

    /// Ends the capture `key` as its device is lost. No page wants it any
    /// more, and it stands as an error that says so.
    fn gone(&self, key: &Key) {
        let mut slots = self.slots.lock().unwrap();
        let slot = slots.get_mut(key).expect("a running capture has a slot");
        slot.once.clear();
        slot.repeat.clear();
        slot.running = false;
        self.tell(key, slot, device_gone());
    }

    /// Numbers the capture `readout` holds and gives it to every page that
    /// asked for `key`. The pages that asked for one have theirs. What the
    /// capture says it is of labels its RPC in the device's list.
    fn deliver(&self, key: &Key, readout: &CaptureReadout) {
        let mut slots = self.slots.lock().unwrap();
        let slot = slots.get_mut(key).expect("a running capture has a slot");
        if let Some(info) = &mut slot.listed {
            info.label = Some(CaptureLabel::from(&readout.metadata));
        }
        slot.number += 1;
        let route = key.0.to_string();
        let bytes =
            wire::encode_capture(&route, &key.1, slot.number, readout, &spectrum_of(readout));
        let frame = Arc::new(Frame::Binary(bytes));
        let once = std::mem::take(&mut slot.once);
        let asked = once.iter().chain(
            slot.repeat
                .iter()
                .filter(|(page, _)| !once.contains_key(page))
                .map(|(page, (_, outbox))| (page, outbox)),
        );
        for (_, outbox) in asked {
            outbox.put(key.clone(), frame.clone());
        }
        self.tell_list(key.0, &slots);
    }

    /// Takes the captures of `key` while a page wants them.
    async fn run(self: Arc<Self>, key: Key) {
        let Ok(device) = self.tree.device(key.0) else {
            return self.gone(&key);
        };
        let capture = Capture::new(&device, &key.1);
        let presence = device.presence_updates();
        let wake = self.slots.lock().unwrap()[&key].wake.clone();
        let mut last = CaptureState::Idle;
        let mut ended = None;
        loop {
            loop {
                match self.next(&key, &last, ended) {
                    Next::Now => break,
                    Next::Stop => return,
                    Next::At(due) => tokio::select! {
                        _ = tokio::time::sleep_until(due) => break,
                        _ = wake.notified() => {}
                        _ = lost(&presence) => return self.gone(&key),
                    },
                }
            }
            // The attempt is polled first, so the pages hear of it even when
            // the device is found lost at once.
            let attempt = tokio::select! {
                biased;
                attempt = self.take(&key, &capture) => attempt,
                _ = lost(&presence) => Err(Failure::Gone),
            };
            ended = Some(Instant::now());
            last = match attempt {
                Ok(readout) => {
                    self.deliver(&key, &readout);
                    CaptureState::Idle
                }
                Err(Failure::Abandoned) => CaptureState::Idle,
                Err(Failure::Gone) => return self.gone(&key),
                Err(Failure::Stands(state)) => {
                    // The pages that asked for one capture have their answer.
                    let mut slots = self.slots.lock().unwrap();
                    slots.get_mut(&key).expect("it is running").once.clear();
                    state
                }
            };
        }
    }

    /// Takes one capture of `key`, a step at a time, and says how it
    /// stands as it goes.
    async fn take(&self, key: &Key, capture: &Capture) -> Result<CaptureReadout, Failure> {
        self.say(key, CaptureState::Capturing);
        capture.trigger().await?;
        let triggered = Instant::now();
        let mut poll = POLL_FIRST;
        loop {
            let status = capture.status().await?;
            if done(status, triggered.elapsed())? {
                break;
            }
            if !self.wanted(key) {
                return Err(Failure::Abandoned);
            }
            tokio::time::sleep(poll).await;
            poll = (poll * 2).min(POLL_MAX);
        }
        let metadata: CaptureMetadata = capture.metadata().await?;
        let mut data = Vec::with_capacity(metadata.size as usize);
        let mut told = Instant::now();
        for index in 0..metadata.block_count()? {
            if !self.wanted(key) {
                return Err(Failure::Abandoned);
            }
            data.extend(capture.block(index).await?);
            if told.elapsed() >= PROGRESS_EVERY {
                told = Instant::now();
                let read = data.len().min(metadata.size as usize) as u32;
                let size = metadata.size;
                self.say(key, CaptureState::Reading { read, size });
            }
        }
        checked(CaptureReadout::new(metadata, data))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::board::tests::Ear;
    use crate::hub::tests::Fed;
    use crate::hub::Page;
    use crate::wire::{decode_capture, Captured};
    use serde_json::Value;
    use twinleaf::device::rpc::{RpcMeta, RpcValueType};
    use twinleaf::proto::capture::Selector;
    use twinleaf::proto::data::DataType;
    use twinleaf::sim::{Config, Listen};

    /// How long a test waits for what must come, on a machine however busy.
    const WAIT: Duration = Duration::from_secs(30);
    /// How long a test waits to see that nothing comes.
    const QUIET: Duration = Duration::from_millis(400);

    /// Records what the pages are told of a capture RPC in each state it
    /// stands in.
    pub(crate) fn record(recorded: &mut crate::recorded::Recorded) {
        let key = (DeviceRoute::root(), "fid.capture".to_string());
        let repeat = Some(Duration::from_millis(500));
        for (state, number, delay) in [
            (CaptureState::Idle, 1, None),
            (CaptureState::Capturing, 1, None),
            (
                CaptureState::Reading {
                    read: 1024,
                    size: 4096,
                },
                1,
                None,
            ),
            (CaptureState::Waiting, 2, repeat),
            (CaptureState::Busy, 2, None),
            (CaptureState::Timeout, 2, None),
            (device_gone(), 2, None),
        ] {
            recorded.frame(&message(&key, state, number, delay).frame());
        }
    }

    /// The simulated device and a hub that lists its captures, from when a
    /// page may ask for them, and what every page hears.
    async fn start() -> (Fed, Ear) {
        let fed = Fed::serving(Config::default(), Listen::Process, None);
        let mut ear = Ear::join(&fed.live).await;
        ear.next("captures", |_| true).await;
        (fed, ear)
    }

    /// The captures `page` is sent next.
    async fn sent(page: &Page) -> Vec<Captured> {
        let frames = tokio::time::timeout(WAIT, page.captures()).await;
        let frames = frames.expect("a capture comes");
        let decoded = frames.iter().map(|frame| match &**frame {
            Frame::Binary(bytes) => decode_capture(bytes),
            Frame::Text(_) => panic!("a capture is a binary frame"),
        });
        decoded.collect()
    }

    /// The one capture `page` is sent next.
    async fn one(page: &Page) -> Captured {
        let mut captures = sent(page).await;
        assert_eq!(captures.len(), 1, "one capture");
        captures.remove(0)
    }

    /// Checks that `page` is sent no capture in the next [`QUIET`], but for
    /// one that was read before.
    async fn no_more(page: &Page) {
        let _ = tokio::time::timeout(QUIET, page.captures()).await;
        let more = tokio::time::timeout(QUIET, page.captures()).await;
        assert!(more.is_err(), "a capture came");
    }

    /// A page is sent what it asks for and no other page is, one capture or
    /// one after another, numbered by RPC in the order they were read. Every
    /// page hears how each stands. The shortest delay of the pages that want
    /// a capture holds, and a page that does not read is kept the newest of
    /// each RPC. The captures end as the last page stops or goes, and one
    /// the device has not finished is then given up. An ask for what the
    /// device does not list, or of a device there is not, is dropped.
    #[tokio::test]
    async fn a_page_is_sent_the_captures_it_asks_for_while_it_wants_them() {
        let (fed, mut ear) = start().await;
        let page = || fed.live.page();
        let (asker, other) = (page(), page());
        let root = DeviceRoute::root();
        // The device lists an RPC whose metadata it did not answer for, and
        // one its table no longer has.
        {
            let mut slots = fed.live.captures.slots.lock().unwrap();
            let slot = slots.get_mut(&(root, "fid.capture".to_string())).unwrap();
            slot.listed.as_mut().unwrap().label = None;
            let (label, rpc) = (None, "old.capture".to_string());
            let old = slots.entry((root, rpc.clone())).or_default();
            old.listed = Some(CaptureInfo { rpc, label });
            fed.live.captures.tell_list(root, &slots);
        }
        asker.capture("/", "fid.capture", Want::Once);
        let told = ear.until("capture", |told| told["state"] == "idle").await;
        // A read that a busy machine stretches past 0.1 s says how far it is.
        let (first, rest) = told.split_first().unwrap();
        let (last, between) = rest.split_last().unwrap();
        assert_eq!(first["state"], "capturing");
        assert!(between.iter().all(|told| told["state"] == "reading"));
        assert_eq!((&first["number"], &last["number"]), (&0.into(), &1.into()));
        let shot = one(&asker).await;
        assert_eq!(
            (shot.number, &*shot.rpc, &*shot.name),
            (1, "fid.capture", "FID")
        );
        assert_eq!(shot.data.len(), 1500 * 2);
        // What was read says what the RPC is of.
        let labelled = |list: &Value| list["captures"][0]["label"]["name"] == "FID";
        Ear::join(&fed.live).await.next("captures", labelled).await;
        asker.capture("/", "fid.capture", Want::Once);
        let next = one(&asker).await;
        assert!(next.number == 2 && next.data != shot.data, "a new shot");

        let (fast, slow) = (page(), page());
        let rpcs = ["fid.capture", "phase.capture"];
        let waits = |told: &Value| told["state"] == "waiting" && told["repeat"] == DELAY.1;
        slow.capture("/", rpcs[0], Want::Repeat(1e9));
        ear.next("capture", waits).await;
        let started = Instant::now();
        for rpc in rpcs {
            fast.capture("/", rpc, Want::Repeat(0.0));
        }
        let taken = |told: &Value| told["rpc"] == rpcs[0] && told["state"] == "capturing";
        ear.next("capture", taken).await;
        let waited = started.elapsed().as_secs_f64();
        assert!(waited < DELAY.1 / 2.0, "the old delay ran on: {waited} s");
        for rpc in rpcs {
            let read = |told: &Value| told["rpc"] == rpc && told["number"].as_u64() >= Some(7);
            let told = ear.next("capture", read).await;
            assert_eq!(told["repeat"], 0.05, "the shortest delay there is");
        }
        // Nothing but the clock tells the delay the hub waits.
        assert!(started.elapsed().as_secs_f64() < 3.0 * DELAY.1);
        let kept = sent(&fast).await;
        assert!(kept.iter().map(|capture| &*capture.rpc).eq(rpcs));
        assert!(kept.iter().all(|capture| capture.number >= 7));
        for later in sent(&fast).await {
            let kept = kept.iter().find(|kept| kept.rpc == later.rpc).unwrap();
            assert!(later.number > kept.number);
        }
        assert!(one(&slow).await.number >= 7);
        for rpc in rpcs {
            fast.capture("/", rpc, Want::Stop);
        }
        ear.next("capture", waits).await;
        no_more(&fast).await;
        drop(slow);
        let ended = |told: &Value| told["rpc"] == rpcs[0] && told["repeat"].is_null();
        assert_eq!(ear.next("capture", ended).await["state"], "idle");

        // The device takes half a second over `test.capture`. A machine
        // too busy to drop the page within it reads the capture, and the
        // test asks again.
        let mut given_up = false;
        for _ in 0..5 {
            let page = page();
            page.capture("/", "test.capture", Want::Once);
            let of_test = |told: &Value| told["rpc"] == "test.capture";
            let asked = ear.next("capture", of_test).await;
            drop(page);
            let ended = ear.next("capture", |told| told["state"] == "idle").await;
            given_up = ended["number"] == asked["number"];
            if given_up {
                break;
            }
        }
        assert!(given_up, "a capture no page wants is given up unread");

        for (route, rpc) in [
            ("/", "dev.name"),
            ("/", "nothing.capture"),
            ("/7", "fid.capture"),
            ("nowhere", "fid.capture"),
        ] {
            asker.capture(route, rpc, Want::Repeat(0.05));
        }
        ear.hears_no("capture").await;
        for page in [&asker, &other] {
            assert!(tokio::time::timeout(QUIET, page.captures()).await.is_err());
        }
        // A table the device no longer has lists nothing, and its newest
        // lists what it has.
        let device = fed.connection.device(root);
        let Ok(Some(Ok(newest))) = device.rpc_registry_updates().try_recv() else {
            panic!("the hub listed the captures of a table");
        };
        let replaced = Arc::new(RpcRegistry::new(Vec::new()));
        fed.live.captures.list(device.clone(), root, replaced);
        ear.hears_no("captures").await;
        fed.live.captures.list(device, root, newest);
        let told = ear.next("captures", |_| true).await;
        assert!(!told.to_string().contains("old.capture"), "{told}");
        asker.capture("/", "old.capture", Want::Once);
        let old = (root, "old.capture".to_string());
        assert!(!fed.live.captures.wanted(&old), "it asks for what is gone");
    }

    /// A device that goes while it captures ends the capture, repeating
    /// or not, as an error that says the device is gone, and the pages that
    /// wanted it are sent nothing more. A call the proxy refused for the
    /// lost device may stand as an error of its own first.
    #[tokio::test]
    async fn a_device_that_goes_while_it_captures_ends_the_capture() {
        let (mut fed, mut ear) = start().await;
        let page = fed.live.page();
        page.capture("/", "test.capture", Want::Repeat(0.05));
        ear.next("capture", |told| told["state"] == "capturing")
            .await;
        fed.served = None;
        let gone = ear.next("capture", |told| told["repeat"].is_null()).await;
        assert_eq!(gone["state"], "error");
        assert_eq!(gone["error"], "the device is gone");
        assert_eq!(gone["gone"], true);
        no_more(&page).await;
        ear.hears_no("capture").await;
    }

    /// A capture another host started makes the device refuse the hub's
    /// trigger, which the pages hear as busy. One capture asked for ends
    /// there, and a repeating one tries again after a second. The other
    /// host's capture takes half a second, and on a machine too busy to
    /// ask within it the test has the other host trigger again.
    #[tokio::test]
    async fn a_capture_another_host_holds_is_busy() {
        let (fed, mut ear) = start().await;
        let page = fed.live.page();
        let device = fed.connection.device(DeviceRoute::root());
        let settled =
            |told: &Value| !matches!(told["state"].as_str(), Some("capturing" | "reading"));
        for _ in 0..5 {
            // Refused while the other host's last capture is in progress.
            let trigger = Selector::Trigger.arg().unwrap();
            let _ = device.submit("test.capture", &trigger).await;
            page.capture("/", "test.capture", Want::Once);
            let once = ear.next("capture", settled).await;
            if once["state"] != "busy" {
                continue;
            }
            assert!(once["repeat"].is_null(), "one capture ends as busy");
            let asked = Instant::now();
            page.capture("/", "test.capture", Want::Repeat(0.05));
            let again = ear.next("capture", settled).await;
            if again["state"] == "busy" {
                assert_eq!(again["repeat"], 0.05, "a repeating one goes on");
                let _ = tokio::time::timeout(Duration::ZERO, page.captures()).await;
                one(&page).await;
                assert!(asked.elapsed() >= RETRY, "{:?}", asked.elapsed());
                return;
            }
            page.capture("/", "test.capture", Want::Stop);
            ear.next("capture", |told| told["repeat"].is_null()).await;
        }
        panic!("the hub never found the device busy");
    }

    /// An RPC is a capture by its flag, or by a name that ends `.capture`
    /// on a device that does not flag it.
    #[test]
    fn a_capture_is_flagged_or_named_one() {
        let (readable, capture) = (RpcMetaFlags::READABLE, RpcMetaFlags::CAPTURE);
        for (name, flags, is) in [
            ("adc.dump", readable | capture, true),
            ("fid.capture", readable, true),
            ("fid.capture.rate", readable, false),
            ("capture", readable, false),
        ] {
            let meta = RpcMeta::typed(RpcValueType::Unit, flags);
            let desc = RpcDescriptor::from_meta(meta.bits(), name.to_string());
            assert_eq!(is_capture(&desc), is, "{name}");
        }
    }

    /// A capture still coming while the hub has patience times out once it
    /// has none, and a done one is done however late. A call that timed out
    /// stands as a timeout, and any other failure as an error that says what
    /// failed.
    #[test]
    fn a_capture_that_fails_stands_as_what_failed() {
        let (soon, late) = (PATIENCE - Duration::from_millis(1), PATIENCE);
        let timeout = || Failure::Stands(CaptureState::Timeout);
        assert_eq!(done(CaptureStatus::Done, late), Ok(true));
        assert_eq!(done(CaptureStatus::Capturing, soon), Ok(false));
        assert_eq!(done(CaptureStatus::Capturing, late), Err(timeout()));
        let timed_out = CaptureError::Rpc(CallError::Timeout);
        assert_eq!(Failure::from(timed_out), timeout());
        assert_eq!(
            Failure::from(CaptureError::ZeroBlocksize),
            Failure::error("capture metadata reported blocksize 0")
        );
    }

    fn readout(data_type: DataType, length: u32, bytes: usize) -> CaptureReadout {
        CaptureReadout {
            metadata: CaptureMetadata {
                size: bytes as u32,
                blocksize: 64,
                data_type,
                length,
                y_calibration: 1.0,
                x_offset: 0.0,
                x_stride: 1.0,
                name: String::new(),
                units: String::new(),
                x_name: String::new(),
                x_units: String::new(),
            },
            data: vec![7; bytes],
        }
    }

    /// A capture is sent as its elements and no byte more. One of a type a
    /// page reads no array of, or with fewer bytes than its elements, is an
    /// error and is not sent.
    #[test]
    fn a_capture_is_sent_as_its_elements_or_not_at_all() {
        let cut = checked(readout(DataType::I16, 3, 8)).unwrap();
        assert_eq!(cut.data.len(), 6);
        for (data_type, length, bytes) in [
            (DataType::I24, 2, 6),
            (DataType::new(0x00), 2, 6),
            (DataType::F32, 3, 11),
        ] {
            assert!(matches!(
                checked(readout(data_type, length, bytes)),
                Err(Failure::Stands(CaptureState::Error { .. }))
            ));
        }
    }

    /// A capture of `n` 32-bit floats `dx` seconds apart, a sine of `amplitude`
    /// volts at `hz`, times `calibration`.
    fn sine(n: usize, dx: f32, hz: f64, amplitude: f64, calibration: f32) -> CaptureReadout {
        let mut sine = readout(DataType::F32, n as u32, n * 4);
        sine.metadata.x_stride = dx;
        sine.metadata.y_calibration = calibration;
        for (i, element) in sine.data.chunks_mut(4).enumerate() {
            let phase = 2.0 * std::f64::consts::PI * hz * i as f64 * f64::from(dx);
            let value = amplitude * phase.sin() / f64::from(calibration);
            element.copy_from_slice(&(value as f32).to_le_bytes());
        }
        sine
    }

    /// Where the spectrum of a sine of `amplitude` at `hz`, `n` values `dx`
    /// apart, peaks, and how its peak's density stands to the density a sine
    /// exactly on a bin has. The estimate is four Hann windowed segments of
    /// `n / 2.5` values each, half overlapped, each zero padded to a power of
    /// two (twinleaf `Welch`). A Hann window of N values, sin²(πi / (N - 1)),
    /// sums to (N - 1) / 2, its squares to 3(N - 1) / 8, so its equivalent
    /// noise bandwidth is 1.5 / (N - 1) of the sample rate, and a sine on a
    /// bin has the one sided density amplitude / √(2 × bandwidth).
    fn peak(n: usize, dx: f32, hz: f64, amplitude: f64) -> (f64, f64, f64) {
        let bins = spectrum_of(&sine(n, dx, hz, amplitude, 0.5));
        let rate = 1.0 / f64::from(dx);
        let segment = (n as f64 / 2.5) as usize;
        let spacing = rate / segment.next_power_of_two() as f64;
        let bandwidth = 1.5 * rate / (segment - 1) as f64;
        let (f, density) =
            bins.iter().copied().fold(
                (0.0, 0.0),
                |best, bin| if bin.1 > best.1 { bin } else { best },
            );
        (f, density / (amplitude / (2.0 * bandwidth).sqrt()), spacing)
    }

    /// The worst a Hann window reads a sine between two bins, 1.42 dB low,
    /// at half a bin of its unpadded DFT; padding only brings a bin nearer.
    const HANN_SCALLOPING: f64 = 0.849;

    proptest::proptest! {
        /// A sine at any frequency clear of zero and of Nyquist, in a capture
        /// of any length an estimate takes, peaks at the bin nearest it, its
        /// density within the window's scalloping of a sine on a bin.
        #[test]
        fn a_sine_s_spectrum_peaks_at_its_bin(n in 200usize..10_000, at in 0.05f64..0.45, amplitude in 0.01f64..10.0) {
            let dx = 5e-7f32;
            let hz = at / f64::from(dx);
            let (f, ratio, spacing) = peak(n, dx, hz, amplitude);
            proptest::prop_assert!((f - hz).abs() <= spacing / 2.0 + 1e-6, "peak at {} Hz for {} Hz, bins {} Hz apart", f, hz, spacing);
            proptest::prop_assert!((HANN_SCALLOPING..=1.02).contains(&ratio), "peak density {} of a sine on a bin", ratio);
        }
    }

    /// A capture too short for an estimate, of no positive x step or whose
    /// values do not decode has no spectrum.
    #[test]
    fn a_capture_with_no_estimate_has_no_spectrum() {
        assert!(spectrum_of(&sine(59, 5e-7, 175e3, 1.0, 1.0)).is_empty());
        assert!(spectrum_of(&sine(1500, 0.0, 175e3, 1.0, 1.0)).is_empty());
        assert!(spectrum_of(&readout(DataType::F32, 100, 8)).is_empty());
    }
}
