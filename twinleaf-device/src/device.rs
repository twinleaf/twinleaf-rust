//! A device: who it is, the table it answers, and the machine that answers it.
//!
//! [`Device`] owns its identity, its RPC table, and the board's own entries,
//! and nothing else: no clock, no executor, no lanes. A platform hands it one
//! [`Input`] with the monotonic nanosecond it happened at, and gets back the
//! packets it wrote into the two sinks — the lane of the port that asked, and
//! the lane every port drains — and an [`Actions`] naming every decision it
//! cannot carry out itself.
//!
//! A request is resolved to a table position once. A position the standard
//! table holds is a [`Std`], a standard setting answered by the board's standard
//! group and the rest by the device; a position past it is the board's own, and
//! its [`Board`] is walked to it. A board's own entries are
//! one ordered list read three ways: as the table's order, as the persist
//! list, and as the position a request reaches.

use heapless::String;
use twinleaf_proto::data::{self, Metadata, MetadataFlags};
use twinleaf_proto::description::{Length, Sink as Described, Window};
use twinleaf_proto::heartbeat::{self, Heartbeat};
use twinleaf_proto::log::{LogLevel, LogMessage, LOG_HEADER_SIZE, MAX_MESSAGE_SIZE};
use twinleaf_proto::packet::{Header, Packet, PacketType, PacketView, WriteError};
use twinleaf_proto::route;
use twinleaf_proto::rpc::{self, Method, Request, RpcError};
use twinleaf_proto::settings::Setting as Announcement;
use twinleaf_proto::{RpcRequestId, SessionId};

use crate::data::metadata::{self, Streams};
use crate::declare::{entry, update, Board, Found, Place, Reached, Sample};
use crate::host::Losses;
use crate::rpc::{self as table, put, read, Access, Kind, Reply, RpcSpec, Std, STANDARD};
use crate::rpc::{describe, finite, hash_with, GroupFacts};
use crate::rpc::{Scalar, Text, REPLY_MAX, UID_SIZE};
use crate::storage::conf::{self, Image};
use crate::Sink;

/// Nanoseconds between heartbeats, and so the longest a setting or report that moved takes
/// to reach every host at its latest value; a value it held in between may never be sent.
pub const HEARTBEAT_INTERVAL: u64 = heartbeat::PERIOD.as_nanos() as u64;

/// Nanoseconds a changed configuration waits before it saves itself.
pub const AUTOSAVE_INTERVAL: u64 = 60_000_000_000;

/// The level `dev.loglevel` boots at.
pub const DEFAULT_LOGLEVEL: LogLevel = LogLevel::INFO;

/// Seconds `dev.autostart` waits at boot before acquiring.
pub const DEFAULT_AUTOSTART: u8 = 5;

/// Milliseconds `dev.metadata.broadcast.period` boots at for a pass of the description.
pub const DEFAULT_BROADCAST_PERIOD: u16 = 5_000;

/// As much flash as a stored configuration may take.
pub const IMAGE_MAX: usize = 1024;

/// As big a cell as `dev.priv.password` keeps, NUL and all.
pub const PASSWORD_MAX: usize = 16;

/// The bytes a stored configuration is built in and read back into.
pub type Entries = Image<IMAGE_MAX>;

/// As many entries as a device's table holds, each a bit of what moved since boot.
pub const TABLE_MAX: usize = 512;

/// A bit for each table entry that moved.
type Moved = [u32; TABLE_MAX / 32];

/// Nanoseconds in the second `dev.uptime` counts.
const NANOS_PER_SECOND: u64 = 1_000_000_000;
/// Nanoseconds in the millisecond `dev.metadata.broadcast.period` counts.
const NANOS_PER_MILLI: u64 = 1_000_000;
/// Nanoseconds in the hour `dev.lifetime` counts.
const NANOS_PER_HOUR: u64 = 3_600 * NANOS_PER_SECOND;

/// What a device says it is: every `dev.*` identity RPC, and the device record.
///
/// A hardware fact left `None` answers [`RpcError::State`], as any standard
/// RPC a platform does not implement does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    /// Model name.
    pub name: String<32>,
    /// Human readable description with revision, serial, and build.
    pub desc: String<96>,
    /// Serial number.
    pub serial: String<32>,
    /// Firmware build identifier.
    pub firmware: String<32>,
    /// `dev.model`.
    pub model: Option<&'static str>,
    /// `dev.mcu.model`.
    pub mcu: Option<&'static str>,
    /// `dev.uid`.
    pub uid: Option<&'static [u8; UID_SIZE]>,
    /// `dev.revision`.
    pub hw_rev: Option<u16>,
}

impl Identity {
    /// An identity naming no hardware, if every string fits its field.
    pub fn new(name: &str, desc: &str, serial: &str, firmware: &str) -> Option<Self> {
        Some(Self {
            name: name.try_into().ok()?,
            desc: desc.try_into().ok()?,
            serial: serial.try_into().ok()?,
            firmware: firmware.try_into().ok()?,
            model: None,
            mcu: None,
            uid: None,
            hw_rev: None,
        })
    }

    /// The same identity, with the hardware a platform reads out of its board.
    pub fn hardware(
        self,
        model: &'static str,
        mcu: &'static str,
        uid: &'static [u8; UID_SIZE],
        hw_rev: u16,
    ) -> Self {
        Self {
            model: Some(model),
            mcu: Some(mcu),
            uid: Some(uid),
            hw_rev: Some(hw_rev),
            ..self
        }
    }
}

/// One thing that happens to a device.
pub enum Input<'p> {
    /// A packet a control port framed, addressed to this device.
    Packet(PacketView<'p>),
    /// The stored configuration, and what it was read for.
    Loaded(Load<'p>, Result<&'p [u8], RpcError>),
}

/// What the stored configuration was read for.
#[derive(Clone, Copy)]
pub enum Load<'p> {
    /// The restore a boot does unasked, after the device restarted for this cause.
    Boot(Restart),
    /// A `dev.conf.load`, answered to the request waiting for it, if one still is.
    Asked(Option<Pending<'p>>),
}

/// Why the device last restarted, as its platform reads it at boot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Restart {
    /// Power came up.
    Power,
    /// Software asked for it, as `dev.reboot` does.
    Software,
    /// A watchdog fired.
    Watchdog,
    /// A panic or fault handler reset it.
    Fault,
    /// Another cause, or one the platform cannot tell.
    Other,
}

/// An RPC whose answer comes from somewhere else, and where that answer goes.
#[derive(Clone, Copy)]
pub struct Pending<'p> {
    /// The request id the answer carries.
    pub id: RpcRequestId,
    routing: &'p [u8],
}

impl Pending<'_> {
    /// The answer to a request that carried no route, which every request a
    /// platform holds across an await is.
    pub const fn local(id: RpcRequestId) -> Self {
        Self { id, routing: &[] }
    }
}

/// What a platform's flash answers.
#[allow(clippy::large_enum_variant)]
pub enum FlashOp {
    /// One chunk of the update package, or, when empty, a read of the offset.
    Upload(Reply),
    /// `dev.firmware.upgrade`.
    Upgrade,
    /// `dev.firmware.abort`.
    Abort,
    /// `dev.conf.save`, with the image the flash is to store.
    ConfSave(Entries),
    /// `dev.conf.load`, answered with [`Input::Loaded`].
    ConfLoad,
    /// `dev.conf.reset`.
    ConfReset,
}

/// What a host asked of the acquisition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncRequest {
    /// `dev.start`: begin acquiring on the next scheduled edge.
    Start,
    /// `dev.stop`: stop acquiring.
    Stop,
    /// `dev.restart`: stop and stage a new segment.
    Restart,
}

/// What a flash request asks, kept as its tag until the flash serves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlashWork {
    /// `dev.firmware.upload`.
    Upload,
    /// `dev.firmware.upgrade`.
    Upgrade,
    /// `dev.firmware.abort`.
    Abort,
    /// `dev.conf.save`.
    ConfSave,
    /// `dev.conf.load`.
    ConfLoad,
    /// `dev.conf.reset`.
    ConfReset,
}

/// An RPC whose answer comes from something the device does not own, as the tag it waits under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deferred {
    /// The flash: `dev.firmware.*` and `dev.conf.*`.
    Flash(FlashWork),
    /// The acquisition: `dev.start`, `dev.stop`, and `dev.restart`.
    Acquire(SyncRequest),
}

/// What the device decided and the platform carries out.
///
/// Every field is consumed once, so a platform takes it apart in one `let`
/// rather than reaching into it.
pub struct Actions<'p> {
    /// An RPC no table entry answers, for the platform to answer itself: who
    /// to answer, the name the table declares, and the argument bytes.
    pub call: Option<(Pending<'p>, &'static str, &'p [u8])>,
    /// An RPC handed to whoever answers it, with who to answer and its argument bytes.
    pub deferred: Option<(Pending<'p>, Deferred, &'p [u8])>,
    /// The reply is written: flush the port that asked, then reset.
    pub reboot: bool,
    /// What the device has to say on the platform's own log.
    pub log: Option<(LogLevel, &'static str)>,
}

impl<'p> Actions<'p> {
    fn defer<T>(&mut self, pending: Pending<'p>, work: Deferred, args: &'p [u8]) -> Option<T> {
        self.deferred = Some((pending, work, args));
        None
    }
}

/// Where a device's control and event packets go, each on the lane
/// [`lane_of`](twinleaf_proto::lane_of) names. A stream sends its data through a [`Sink`] of its
/// own.
///
/// Control is every port's announcements, heartbeats and device, stream and column records in one
/// write order, with each port's own replies merged in so that an announcement written before a
/// reply leaves ahead of it. A port that falls behind is cut off, with a counted drop and a gap in the sequence, and
/// resynchronises from a snapshot, so no port delays the device or another port. Events are
/// logs, in no order against anything. A platform with one port is [`OneLane`].
pub trait Lanes {
    /// The control lane of the port that asked: its replies.
    fn reply(&mut self, packet: &[u8]);

    /// Every port's control lane: an announcement, a heartbeat or a device, stream or column
    /// record, behind every one before it.
    fn announce(&mut self, packet: &[u8]);

    /// Every port's event lane: a log.
    fn event(&mut self, packet: &[u8]);
}

/// Both lanes over one sink, for a platform that has one port.
pub struct OneLane<S: Sink>(pub S);

impl<S: Sink> Lanes for OneLane<S> {
    fn reply(&mut self, packet: &[u8]) {
        self.0.send(packet);
    }

    fn announce(&mut self, packet: &[u8]) {
        self.0.send(packet);
    }

    fn event(&mut self, packet: &[u8]) {
        self.0.send(packet);
    }
}

/// Which of [`Lanes`] a [`Lane`] writes into.
#[derive(Clone, Copy)]
enum Route {
    Reply,
    Announce,
    Event,
}

/// One lane, as the device writes packets into it.
struct Lane<'a, L: Lanes + ?Sized> {
    lanes: &'a mut L,
    route: Route,
}

impl<L: Lanes + ?Sized> Sink for Lane<'_, L> {
    fn send(&mut self, packet: &[u8]) {
        match self.route {
            Route::Reply => self.lanes.reply(packet),
            Route::Announce => self.lanes.announce(packet),
            Route::Event => self.lanes.event(packet),
        }
    }
}

/// The lane of the port that asked.
fn to<L: Lanes + ?Sized>(lanes: &mut L) -> Lane<'_, L> {
    Lane {
        lanes,
        route: Route::Reply,
    }
}

/// Every port's control lane.
fn announcements<L: Lanes + ?Sized>(lanes: &mut L) -> Lane<'_, L> {
    Lane {
        lanes,
        route: Route::Announce,
    }
}

/// Every port's event lane.
fn events<L: Lanes + ?Sized>(lanes: &mut L) -> Lane<'_, L> {
    Lane {
        lanes,
        route: Route::Event,
    }
}

crate::plan! {
    crate crate;
    /// The standard settings a host writes, which every board holds ahead of its own.
    pub struct Standard {
        /// Seconds after boot the acquisition starts on its own, or never at zero.
        request autostart as "dev.autostart": u8 = DEFAULT_AUTOSTART, persistent;
        /// The level a log is sent at or under.
        request loglevel as "dev.loglevel": u8 = DEFAULT_LOGLEVEL.value();
        /// Nanoseconds the wire carrying a parent's PPS delays it.
        request sync_delay as "sync.delay": f32 = 0.0, checked(finite), persistent;
        /// Milliseconds the carousel takes for a pass, or never at zero.
        request broadcast_period as "dev.metadata.broadcast.period": u16 =
            DEFAULT_BROADCAST_PERIOD, persistent;
    }
}

/// Where every board keeps its [`Standard`] settings among its plans, which every save stores.
const STANDARD_PLAN: u8 = 0;

crate::settings! {
    crate crate;
    /// A device that adds nothing to the standard table and the streams'.
    pub struct NoSettings {}
}

/// The one owner of a device and its settings.
pub struct Device<S: Board> {
    /// Who the device is.
    pub identity: Identity,
    /// Which boot this is.
    pub session: SessionId,
    table: &'static [RpcSpec],
    /// Whether `dev.priv` has unlocked this session: not persisted, and false
    /// at every boot.
    privileged: bool,
    /// The password `dev.priv` takes, which is never announced or broadcast.
    password: Text<PASSWORD_MAX>,
    carousel: metadata::Carousel,
    settings: S,
    next_beat: u64,
    /// The nanosecond the device came up, which `dev.systime`, `dev.uptime`
    /// and `dev.lifetime` count from.
    booted_ns: u64,
    /// Whole powered-on hours restored once at boot.
    lifetime_hours: u32,
    /// `dev.lifetime`, moved to the restored hours plus this boot's at each refresh.
    lifetime: u32,
    settings_version: u32,
    /// When a persistent cell last moved with no save since.
    dirty_since: Option<u64>,
    /// The persistent entries a host moved since boot.
    stores: Moved,
    /// What the platform last published for `sync.status`.
    time_status: u8,
    /// `sync.status`, moved to what the platform published at each refresh.
    sync_status: u8,
    /// What its host last counted its ports lost.
    lost: Losses,
    /// `dev.egress.*`, moved to what the host counted at each refresh.
    egress: Losses,
}

impl<S: Board> Device<S> {
    /// A device come up at `now_ns`, answering `table`: [`STANDARD`] first,
    /// then what `settings` declares, and `dev.priv` taking `password` until
    /// `dev.priv.password` overrides it. Its session opens on control with a
    /// heartbeat and then the device record.
    ///
    /// # Panics
    ///
    /// Panics if the ids of `streams` are not 1, 2 and on up to their count, in order, which is
    /// how a host asks for each stream the device record counts.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        identity: Identity,
        session: SessionId,
        table: &'static [RpcSpec],
        settings: S,
        password: &str,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
        lanes: &mut (impl Lanes + ?Sized),
    ) -> Self {
        assert!(
            streams.ids().map(usize::from).eq(1..=streams.ids().count()),
            "a device's streams are numbered 1 to their count, in order"
        );
        assert!(
            table.len() <= TABLE_MAX,
            "a device's table fits its bitmask"
        );
        let mut device = Self {
            identity,
            session,
            table,
            privileged: false,
            password: Text::from(password),
            carousel: metadata::Carousel::default(),
            settings,
            next_beat: 0,
            booted_ns: now_ns,
            lifetime_hours: 0,
            lifetime: 0,
            settings_version: 0,
            dirty_since: None,
            stores: [0; TABLE_MAX / 32],
            time_status: 0,
            sync_status: 0,
            lost: Losses::default(),
            egress: Losses::default(),
        };
        let mut control = announcements(lanes);
        device.beat(now_ns, &mut control);
        send(&mut control, &[], |buf| {
            Metadata::Device(device.record(streams)).write(MetadataFlags::UPDATE, buf)
        });
        device.carousel =
            metadata::Carousel::new(now_ns, device.pass_ns(), device.record(streams), streams);
        let mut nowhere = ();
        let mut quiet = device.announcer(&mut nowhere);
        device.pass(Ask::Settle, &mut quiet);
        device
    }

    /// Restores lifetime powered-on hours without changing the current boot clock.
    pub fn restore_lifetime(&mut self, hours: u32) {
        self.lifetime_hours = hours;
    }

    /// `dev.lifetime` at `now_ns`: the hours restored and this boot's whole hours since.
    pub fn lifetime(&self, now_ns: u64) -> u32 {
        u32::try_from(now_ns.saturating_sub(self.booted_ns) / NANOS_PER_HOUR)
            .unwrap_or(u32::MAX)
            .saturating_add(self.lifetime_hours)
    }

    /// The RPC table.
    pub fn table(&self) -> &'static [RpcSpec] {
        self.table
    }

    /// `rpc.hash`, which the table, its description and whether the session is unlocked fix.
    pub fn hash(&self) -> u32 {
        /// Hands a description's bytes on to a digest.
        struct Fed<'a>(&'a mut dyn FnMut(&[u8]));

        impl Described for Fed<'_> {
            fn put(&mut self, bytes: &[u8]) {
                (self.0)(bytes);
            }
        }

        hash_with(self.table, self.privileged, |update| {
            self.describe(&mut Fed(update));
        })
    }

    /// Write the description of the table as this session sees it, locked or unlocked.
    pub fn describe(&self, sink: &mut impl Described) {
        let groups = |visit: &mut dyn FnMut(&'static GroupFacts)| self.settings.groups(visit);
        describe::<S>(self.table, self.privileged, &groups, sink);
    }

    /// `rpc.description`: no argument reads the length of the description in bytes, and a
    /// four-byte offset reads the bytes from there on that fit a reply, none at or past its end.
    fn description(&self, args: &[u8], out: &mut Reply) -> Result<(), RpcError> {
        if args.is_empty() {
            let mut length = Length::default();
            self.describe(&mut length);
            return put(
                out,
                &u32::try_from(length.0).unwrap_or(u32::MAX).to_le_bytes(),
            );
        }
        let offset = u32::from_le_bytes(args.try_into().map_err(|_| RpcError::ArgsSize)?);
        out.resize_default(REPLY_MAX)
            .map_err(|_| RpcError::NoBufs)?;
        let mut window = Window::new(offset as usize, out);
        self.describe(&mut window);
        let kept = window.kept();
        out.truncate(kept);
        Ok(())
    }

    /// The board's own entries, for the tasks that read them.
    pub fn settings(&self) -> &S {
        &self.settings
    }

    /// The same, for a platform that resets them at a reboot.
    pub fn settings_mut(&mut self) -> &mut S {
        &mut self.settings
    }

    /// The threshold `dev.loglevel` holds, for a runtime that gates its own logging on it.
    pub fn loglevel(&self) -> LogLevel {
        LogLevel::new(self.settings.standard().loglevel())
    }

    /// `dev.autostart`, for the platform's acquisition to wait out.
    pub fn autostart(&self) -> u8 {
        self.settings.standard().autostart()
    }

    /// `sync.delay`, for the platform's synchronizer to take off a parent's edges.
    pub fn sync_delay_ns(&self) -> f32 {
        self.settings.standard().sync_delay()
    }

    /// Publish what this device's own time is now worth, for `sync.status`
    /// to announce at the next refresh.
    pub fn set_time_status(&mut self, code: u8) {
        self.time_status = code;
    }

    /// Records what the host counts its ports lost, which `dev.egress.*` reports at the next
    /// refresh.
    pub fn set_losses(&mut self, lost: Losses) {
        self.lost = lost;
    }

    /// The device record: identity, session, and how many streams.
    pub fn record(&self, streams: &(impl Streams + ?Sized)) -> data::Device<'_> {
        data::Device {
            session: self.session,
            n_streams: streams.ids().count() as u8,
            name: &self.identity.name,
            serial: &self.identity.serial,
            firmware: &self.identity.firmware,
            protocol: twinleaf_proto::PROTOCOL,
        }
    }

    /// Act on one input, writing what it answers into the lane of the port
    /// that asked and what it announces into the lane every port drains.
    pub fn handle<'p>(
        &mut self,
        streams: &(impl Streams + ?Sized),
        input: Input<'p>,
        now_ns: u64,
        lanes: &mut (impl Lanes + ?Sized),
    ) -> Actions<'p> {
        let mut actions = Actions {
            call: None,
            deferred: None,
            reboot: false,
            log: None,
        };
        match input {
            Input::Loaded(load, image) => {
                let (restart, pending) = match load {
                    Load::Boot(restart) => (Some(restart), None),
                    Load::Asked(pending) => (None, pending),
                };
                let mut lane = announcements(&mut *lanes);
                let mut commit = self.announcer(&mut lane);
                commit.owes = false;
                let (outcome, repaired) = self.restore(image, restart, &mut commit);
                self.end(&mut commit, now_ns);
                actions.log = Some(match (outcome, repaired) {
                    (Ok(()), Some(Refusal { why, .. })) => match why.pieces().next() {
                        None => (
                            LogLevel::WARNING,
                            "a saved group broke its rule and is back at its defaults",
                        ),
                        Some(first) => (LogLevel::WARNING, first),
                    },
                    (Ok(()), None) => (LogLevel::INFO, "restored the saved configuration"),
                    (Err(RpcError::State), _) => (
                        LogLevel::INFO,
                        "no saved configuration; using compiled defaults",
                    ),
                    (Err(_), _) => (
                        LogLevel::WARNING,
                        "some saved settings could not be restored",
                    ),
                });
                if let Some(pending) = pending {
                    answer(pending, outcome.map(|()| &[][..]), &mut to(lanes));
                }
            }
            Input::Packet(packet) if packet.header.ptype == PacketType::RPC_REQ => {
                let mut lane = announcements(&mut *lanes);
                let mut commit = self.announcer(&mut lane);
                let answered = self.request(streams, packet, now_ns, &mut commit, &mut actions);
                self.end(&mut commit, now_ns);
                if actions.reboot {
                    let why = "rebooting at a host's request";
                    log(LogLevel::WARNING, 0, why, &mut events(&mut *lanes));
                }
                if let Some((pending, reply, result)) = answered {
                    answer(pending, result.map(|()| reply.as_slice()), &mut to(lanes));
                }
            }
            Input::Packet(_) => {}
        }
        actions
    }

    /// Answer one request in `commit`, resolved to a table position once, handing back who to
    /// answer and with what. A method the table declares an action refuses an argument, as libtio
    /// firmware does.
    fn request<'p>(
        &mut self,
        streams: &(impl Streams + ?Sized),
        packet: PacketView<'p>,
        now_ns: u64,
        commit: &mut Announcer<'_>,
        actions: &mut Actions<'p>,
    ) -> Option<(Pending<'p>, Reply, Result<(), Refusal>)> {
        let routing = packet.routing;
        let Some(request) = Request::parse(packet.payload) else {
            let pending = Pending {
                id: RpcRequestId::new(0),
                routing,
            };
            return Some((pending, Reply::new(), Err(RpcError::Malformed.into())));
        };
        let pending = Pending {
            id: request.id,
            routing,
        };
        let table = self.table;
        let mut listed = table::listed(table, self.privileged);
        let found = match request.method {
            Method::ById(id) => listed.nth(usize::from(id.value())),
            Method::ByName(name) => listed.find(|(_, spec)| spec.name.as_bytes() == name),
        };
        let Some((index, spec)) = found else {
            return Some((pending, Reply::new(), Err(RpcError::NotFound.into())));
        };
        let args = request.args;
        if spec.method == table::Method::Action && !args.is_empty() {
            return Some((pending, Reply::new(), Err(RpcError::ArgsSize.into())));
        }
        if args.is_empty() {
            self.sample(Sample::Read(spec.name), now_ns, commit);
        }
        let since_boot_ns = now_ns.saturating_sub(self.booted_ns);
        let hw_rev = self.identity.hw_rev.map(u16::to_le_bytes);
        let mut reply = Reply::new();
        let result = match Std::at(index) {
            None | Some(Std::Loglevel | Std::Autostart | Std::SyncDelay | Std::BroadcastPeriod) => {
                return match self.entry(index, args, now_ns, &mut reply, commit) {
                    Some(result) => Some((pending, reply, result)),
                    None => {
                        actions.call = Some((pending, spec.name, args));
                        None
                    }
                };
            }
            Some(Std::Metadata) => metadata::reply(self.record(streams), streams, args, &mut reply),
            Some(Std::Systime) => read(&mut reply, args, &since_boot_ns.to_le_bytes()),
            Some(Std::Reboot) => {
                actions.reboot = true;
                actions.log = Some((LogLevel::INFO, "reboot requested"));
                Ok(())
            }
            Some(Std::Name) => read(&mut reply, args, self.identity.name.as_bytes()),
            Some(Std::Model) => declared(&mut reply, args, self.identity.model.map(str::as_bytes)),
            Some(Std::Uid) => declared(&mut reply, args, self.identity.uid.map(|uid| &uid[..])),
            Some(Std::Serial) => read(&mut reply, args, self.identity.serial.as_bytes()),
            Some(Std::Revision) => {
                declared(&mut reply, args, hw_rev.as_ref().map(|bytes| &bytes[..]))
            }
            Some(Std::Desc) => read(&mut reply, args, self.identity.desc.as_bytes()),
            Some(Std::Session) => read(&mut reply, args, &self.session.to_le_bytes()),
            Some(Std::Mcu) => declared(&mut reply, args, self.identity.mcu.map(str::as_bytes)),
            Some(Std::FirmwareSerial) => read(&mut reply, args, self.identity.firmware.as_bytes()),
            Some(Std::ConfLoad) => {
                return actions.defer(pending, Deferred::Flash(FlashWork::ConfLoad), args)
            }
            Some(Std::ConfSave) => {
                return actions.defer(pending, Deferred::Flash(FlashWork::ConfSave), args)
            }
            Some(Std::ConfReset) => {
                return actions.defer(pending, Deferred::Flash(FlashWork::ConfReset), args);
            }
            Some(Std::Uptime) => read(
                &mut reply,
                args,
                &u32::try_from(since_boot_ns / NANOS_PER_SECOND)
                    .unwrap_or(u32::MAX)
                    .to_le_bytes(),
            ),
            Some(Std::Lifetime) => read(&mut reply, args, &self.lifetime.to_le_bytes()),
            Some(Std::AnnounceDrops) => {
                read(&mut reply, args, &self.egress.announcements.to_le_bytes())
            }
            Some(Std::EventDrops) => read(&mut reply, args, &self.egress.events.to_le_bytes()),
            Some(Std::DataLag) => read(&mut reply, args, &self.egress.data.to_le_bytes()),
            Some(Std::ReplyDrops) => read(&mut reply, args, &self.egress.replies.to_le_bytes()),
            Some(Std::Upload) => match Reply::from_slice(args) {
                Ok(_) => return actions.defer(pending, Deferred::Flash(FlashWork::Upload), args),
                Err(_) => Err(RpcError::ArgsSize),
            },
            Some(Std::Upgrade) => {
                return actions.defer(pending, Deferred::Flash(FlashWork::Upgrade), args)
            }
            Some(Std::RpcName) => table::name(table, self.privileged, args, &mut reply),
            Some(Std::RpcId) => table::id(table, self.privileged, args, &mut reply),
            Some(Std::RpcInfo) => table::info(table, self.privileged, args, &mut reply),
            Some(Std::RpcList) => table::list(table, self.privileged, args, false, &mut reply),
            Some(Std::RpcListInfo) => table::list(table, self.privileged, args, true, &mut reply),
            Some(Std::RpcMatch) => table::match_name(table, self.privileged, args, &mut reply),
            Some(Std::RpcHash) => read(&mut reply, args, &self.hash().to_le_bytes()),
            Some(Std::Description) => self.description(args, &mut reply),
            Some(Std::Start) => {
                return actions.defer(pending, Deferred::Acquire(SyncRequest::Start), args)
            }
            Some(Std::Stop) => {
                return actions.defer(pending, Deferred::Acquire(SyncRequest::Stop), args)
            }
            Some(Std::Restart) => {
                return actions.defer(pending, Deferred::Acquire(SyncRequest::Restart), args);
            }
            Some(Std::Abort) => {
                return actions.defer(pending, Deferred::Flash(FlashWork::Abort), args)
            }
            Some(Std::SettingsVersion) => {
                self.end(commit, now_ns);
                read(&mut reply, args, &self.settings_version.to_le_bytes())
            }
            Some(Std::SyncStatus) => read(&mut reply, args, &[self.sync_status]),
            Some(Std::Priv) => self.unlock(args, &mut reply, commit),
            Some(Std::PrivLock) => {
                self.privilege(false, commit);
                Ok(())
            }
            Some(Std::PrivPassword) => match args {
                [] => Err(RpcError::WriteOnly),
                _ => Text::decode(args).map(|password| {
                    if password != core::mem::replace(&mut self.password, password) {
                        commit.mark(spec.name);
                    }
                }),
            },
        };
        Some((pending, reply, result.map_err(Refusal::from)))
    }

    /// `dev.priv`: a read says whether the session is unlocked, and a write
    /// takes the password. A board that names no password opens no session. An unlock announces
    /// `rpc.hash` and then every privileged entry's value, ahead of its reply.
    fn unlock(
        &mut self,
        args: &[u8],
        out: &mut Reply,
        commit: &mut Announcer<'_>,
    ) -> Result<(), RpcError> {
        let password = self.password;
        if args.is_empty() {
            return put(out, &[u8::from(self.privileged)]);
        }
        if password.as_bytes().is_empty() {
            return Err(RpcError::State);
        }
        if args != password.as_bytes() {
            return Err(RpcError::Invalid);
        }
        if !self.privileged {
            self.privilege(true, commit);
        }
        Ok(())
    }

    /// Lock or unlock the session in `commit`, which moves `rpc.hash` and settles the settings on
    /// what the session now reads of them.
    fn privilege(&mut self, unlocked: bool, commit: &mut Announcer<'_>) {
        (self.privileged, commit.unlocked) = (unlocked, unlocked);
        flag(&mut commit.dirty, Std::RpcHash as usize);
        self.pass(Ask::Settle, commit);
    }

    /// Where the entry at table position `at` lies among the board's parts, if one holds it.
    fn place(&mut self, at: usize) -> Option<Place> {
        let Some(name) = STANDARD.get(at).map(|spec| spec.name) else {
            return S::place(at - STANDARD.len());
        };
        let fields = S::PLANS[usize::from(STANDARD_PLAN)](&mut self.settings)
            .parts()
            .fields;
        let field = fields.iter().position(|field| field.spec.name == name)?;
        Some(Place::Group(STANDARD_PLAN, field as u8))
    }

    /// What a request with `args` does to the entry at table position `at`, staging into `staged`
    /// what it writes.
    fn reach(
        &mut self,
        at: usize,
        args: &[u8],
        staged: &mut Reply,
    ) -> Option<Result<Reached, RpcError>> {
        Some(match (self.place(at)?, args) {
            (Place::Group(plan, field), _) => S::PLANS[usize::from(plan)](&mut self.settings)
                .parts()
                .reach(usize::from(field), args, staged),
            (Place::Readout(..), []) => Ok(Reached::Read),
            (Place::Readout(readout, _), [_, ..]) => Ok(Reached::Set(readout)),
        })
    }

    /// Answer the board's entry at table position `at` in `commit` at `now_ns`. `None` is a
    /// position it does not reach. A write a group or a source refuses moves nothing.
    fn entry(
        &mut self,
        at: usize,
        args: &[u8],
        now_ns: u64,
        out: &mut Reply,
        commit: &mut Announcer<'_>,
    ) -> Option<Result<(), Refusal>> {
        let mut staged = Reply::new();
        let ask = match self.reach(at, args, &mut staged)? {
            Err(error) => return Some(Err(error.into())),
            Ok(Reached::Read) => {
                let read = self.value(at, out);
                return Some(read.map_err(Refusal::from));
            }
            Ok(Reached::Written(request)) => Ask::Write(request, &staged),
            Ok(Reached::Run(action)) => Ask::Run(action),
            Ok(Reached::Set(readout)) => {
                let name = self.table[at].name;
                let readout = S::READOUTS[usize::from(readout)](&mut self.settings);
                if let Err(refusal) = readout.write(name, args) {
                    let why = commit.shown(refusal);
                    return Some(Err(Refusal { why, ..refusal }));
                }
                self.sample(Sample::Consequences, now_ns, commit);
                return Some(self.value(at, out).map_err(Refusal::from));
            }
        };
        let committed = self.pass(ask, commit).blocked.map_or(Ok(()), Err);
        let read = match ask {
            Ask::Write(..) => self.value(at, out),
            Ask::Run(_) | Ask::Settle | Ask::Restore(..) => Ok(()),
        };
        Some(committed.and(read.map_err(Refusal::from)))
    }

    /// What `dev.conf.save` hands the flash to merge into what it stores: the password if it moved,
    /// and every persistent request of the standard settings and of each group a host moved an
    /// entry of since boot.
    fn save(&mut self) -> Result<Entries, RpcError> {
        let (table, stores) = (self.table, self.stores);
        let stored = |name: &str| {
            let at = table.iter().position(|spec| spec.name == name);
            at.is_some_and(|at| stores[at / 32] & 1 << (at % 32) != 0)
        };
        let mut image = Entries::new();
        let password = STANDARD[Std::PrivPassword as usize].name;
        let outcome = match stored(password) {
            true => conf::put(&mut image, password.as_bytes(), self.password.as_bytes()),
            false => Ok(()),
        };
        let plans = S::PLANS.iter().enumerate().try_for_each(|(at, plan)| {
            let always = at == usize::from(STANDARD_PLAN);
            plan(&mut self.settings)
                .parts()
                .save(always, stored, &mut image)
        });
        outcome.and(plans).map(|()| image)
    }

    /// What the flash is to do for a request of `work` with `args`, as it serves it: a save's
    /// image is taken now, and leaves nothing owed.
    pub fn op(&mut self, work: FlashWork, args: Reply) -> Result<FlashOp, RpcError> {
        Ok(match work {
            FlashWork::Upload => FlashOp::Upload(args),
            FlashWork::Upgrade => FlashOp::Upgrade,
            FlashWork::Abort => FlashOp::Abort,
            FlashWork::ConfSave => {
                let image = self.save()?;
                self.dirty_since = None;
                FlashOp::ConfSave(image)
            }
            FlashWork::ConfLoad => FlashOp::ConfLoad,
            FlashWork::ConfReset => FlashOp::ConfReset,
        })
    }

    /// Give each persistent setting what `image` stores under its name in `commit`, then each boot
    /// rule at a boot's `restart`, a group whose plan refuses it back at its defaults, saying why.
    fn restore(
        &mut self,
        image: Result<&[u8], RpcError>,
        restart: Option<Restart>,
        commit: &mut Announcer<'_>,
    ) -> (Result<(), RpcError>, Option<Refusal>) {
        let read = image.and_then(|image| {
            (conf::entries(image).try_for_each(|entry| entry.map(drop))).map(|()| image)
        });
        let stored = read.unwrap_or(&[]);
        let name = STANDARD[Std::PrivPassword as usize].name;
        let password = conf::stored(stored, name).map_or(Ok(()), |value| {
            let password = Text::decode(value).map_err(|_| RpcError::Load)?;
            if password != core::mem::replace(&mut self.password, password) {
                commit.mark(name);
            }
            Ok(())
        });
        let pass = self.pass(Ask::Restore(stored, restart), commit);
        (read.and(password).and(pass.outcome), pass.repaired)
    }

    /// Nanoseconds the carousel takes for a pass, or zero for none.
    fn pass_ns(&self) -> u64 {
        u64::from(self.settings.standard().broadcast_period()) * NANOS_PER_MILLI
    }

    /// Send whatever is due at `now_ns`, the reports that moved as announcements, a heartbeat
    /// and the carousel's records, and hand back the configuration a change left unsaved for a
    /// period, owed until [`Device::saved`].
    pub fn tick(
        &mut self,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
        lanes: &mut (impl Lanes + ?Sized),
    ) -> Option<Entries> {
        let mut control = announcements(lanes);
        if now_ns >= self.next_beat {
            self.refresh(now_ns, &mut control);
            self.beat(now_ns, &mut control);
        }
        let mut carousel = self.carousel;
        carousel.turn(
            now_ns,
            self.pass_ns(),
            self.record(streams),
            streams,
            &mut |record, flags| send(&mut control, &[], |buf| record.write(flags, buf)),
        );
        self.carousel = carousel;
        if now_ns < self.dirty_since? + AUTOSAVE_INTERVAL {
            return None;
        }
        match self.save() {
            Ok(image) => Some(image),
            Err(_) => {
                self.dirty_since = Some(now_ns);
                None
            }
        }
    }

    /// The configuration reached the flash, so nothing is owed until a cell
    /// moves again.
    pub fn saved(&mut self) {
        self.dirty_since = None;
    }

    /// A save the flash took failed at `now_ns`, so the configuration is owed from then.
    pub fn unsaved(&mut self, now_ns: u64) {
        self.dirty_since = Some(now_ns);
    }

    /// When [`Device::tick`] next has something to send, or to save while `saving` a save may
    /// start.
    pub fn deadline(&self, saving: bool) -> u64 {
        let save = (self.dirty_since)
            .filter(|_| saving)
            .map_or(u64::MAX, |at| at + AUTOSAVE_INTERVAL);
        self.next_beat
            .min(save)
            .min(self.carousel.deadline(self.pass_ns()))
    }

    /// Bring the reports up to date in a commit of their own, announcing into `out` what moved.
    pub(crate) fn refresh(&mut self, now_ns: u64, out: &mut dyn Sink) {
        let mut commit = self.announcer(out);
        self.sample(Sample::Every, now_ns, &mut commit);
        self.end(&mut commit, now_ns);
    }

    /// Take into `commit` what `which` picks of the device's own reports at `now_ns` and of the
    /// board's readouts, marking each that moved.
    fn sample(&mut self, which: Sample<'_>, now_ns: u64, commit: &mut Announcer<'_>) {
        let picked = |std: Std| which.picks(STANDARD[std as usize].name, false);
        let (hours, status, lost) = (self.lifetime(now_ns), self.time_status, self.lost);
        let egress = &mut self.egress;
        [
            (
                Std::Lifetime,
                picked(Std::Lifetime) && core::mem::replace(&mut self.lifetime, hours) != hours,
            ),
            (
                Std::SyncStatus,
                picked(Std::SyncStatus)
                    && core::mem::replace(&mut self.sync_status, status) != status,
            ),
            (
                Std::AnnounceDrops,
                picked(Std::AnnounceDrops)
                    && core::mem::replace(&mut egress.announcements, lost.announcements)
                        != lost.announcements,
            ),
            (
                Std::EventDrops,
                picked(Std::EventDrops)
                    && core::mem::replace(&mut egress.events, lost.events) != lost.events,
            ),
            (
                Std::DataLag,
                picked(Std::DataLag)
                    && core::mem::replace(&mut egress.data, lost.data) != lost.data,
            ),
            (
                Std::ReplyDrops,
                picked(Std::ReplyDrops)
                    && core::mem::replace(&mut egress.replies, lost.replies) != lost.replies,
            ),
        ]
        .into_iter()
        .filter(|&(_, moved)| moved)
        .for_each(|(std, _)| flag(&mut commit.dirty, std as usize));
        (S::READOUTS.iter())
            .for_each(|at| at(&mut self.settings).sample(which, &mut |name| commit.mark(name)));
    }

    /// A commit whose announcements go to `events`, owing a save of what moves.
    fn announcer<'a>(&self, events: &'a mut dyn Sink) -> Announcer<'a> {
        Announcer {
            dirty: Moved::default(),
            table: self.table,
            unlocked: self.privileged,
            was: self.privileged,
            events,
            owes: true,
            consequences: false,
        }
    }

    /// Run the board's groups through a pass asking `ask` in `commit`.
    fn pass<'p, 'a>(&mut self, ask: Ask<'p>, commit: &'p mut Announcer<'a>) -> Pass<'p, 'a> {
        let mut pass = Pass::new(ask, commit);
        update(&mut self.settings, &mut pass);
        pass
    }

    /// End `commit`: announce, in table order and at the value it settled on, each announced
    /// entry it moved that the session hears and each an unlock shows, the last ending the
    /// commit; and owe a save of each persistent one.
    fn end(&mut self, commit: &mut Announcer<'_>, now_ns: u64) {
        if core::mem::take(&mut commit.consequences) {
            self.sample(Sample::Consequences, now_ns, commit);
        }
        let dirty = core::mem::take(&mut commit.dirty);
        let (table, privileged) = (self.table, self.privileged);
        let moved = |at: usize| dirty[at / 32] & 1 << (at % 32) != 0;
        let unlocked = privileged && moved(Std::RpcHash as usize);
        let heard = |&at: &usize| {
            let access = table[at].access;
            let shown = privileged || !access.is_privileged();
            access.contains(Access::ANNOUNCED)
                && shown
                && (moved(at) || (unlocked && access.is_privileged()))
        };
        let (events, mut last) = (&mut commit.events, None::<(&str, Reply)>);
        for at in (0..table.len()).filter(heard) {
            let mut value = Reply::new();
            if self.value(at, &mut value).is_ok() {
                if let Some((name, value)) = last.replace((table[at].name, value)) {
                    announce(&mut self.settings_version, events, name, &value, false);
                }
            }
        }
        if let Some((name, value)) = last {
            announce(&mut self.settings_version, events, name, &value, true);
        }
        (0..table.len())
            .filter(|&at| commit.owes && moved(at) && table[at].access.contains(Access::PERSISTENT))
            .for_each(|at| {
                flag(&mut self.stores, at);
                self.dirty_since = Some(now_ns);
            });
    }

    /// What the entry at table position `at` reads now, into `out`.
    pub(crate) fn value(&mut self, at: usize, out: &mut Reply) -> Result<(), RpcError> {
        let (unlocked, name) = (self.privileged, self.table[at].name);
        let mut read = Err(RpcError::NotFound);
        let mut found = |spec: &RpcSpec, found: Found<'_, '_>| {
            if spec.name == name {
                read = match found {
                    Found::Field(parts, field) => parts.read(field, unlocked, out),
                    Found::Value(value) => value.write(out),
                }
            }
        };
        match Std::at(at) {
            Some(Std::RpcHash) => return put(out, &self.hash().to_le_bytes()),
            Some(Std::Lifetime) => return self.lifetime.encode(out),
            Some(Std::SyncStatus) => return self.sync_status.encode(out),
            Some(Std::AnnounceDrops) => return self.egress.announcements.encode(out),
            Some(Std::EventDrops) => return self.egress.events.encode(out),
            Some(Std::DataLag) => return self.egress.data.encode(out),
            Some(Std::ReplyDrops) => return self.egress.replies.encode(out),
            Some(_) | None => (self.place(at).into_iter())
                .for_each(|place| entry(&mut self.settings, place, &mut found)),
        }
        read
    }

    fn beat(&mut self, now_ns: u64, out: &mut impl Sink) {
        let beat = Heartbeat::Session {
            session: self.session,
            settings: Some(self.settings_version),
        };
        send(out, &[], |buf| beat.write(buf));
        self.next_beat = now_ns + HEARTBEAT_INTERVAL;
    }
}

/// Answer a request where the request that asked says.
pub fn answer(pending: Pending<'_>, result: Result<&[u8], impl Into<Refusal>>, to: &mut impl Sink) {
    match result.map_err(Into::into) {
        Ok(value) => send(to, pending.routing, |buf| {
            rpc::write_reply(buf, pending.id, value)
        }),
        Err(Refusal { error, why, .. }) => {
            let mut text = Reply::new();
            let _ = why.encode(&mut text);
            send(to, pending.routing, |buf| {
                rpc::write_error_with(buf, pending.id, error, &text)
            })
        }
    }
}

/// A read-only property a platform may not have.
fn declared(out: &mut Reply, args: &[u8], value: Option<&[u8]>) -> Result<(), RpcError> {
    read(out, args, value.ok_or(RpcError::State)?)
}

/// Set the bit of table position `at`.
fn flag(bits: &mut Moved, at: usize) {
    bits[at / 32] |= 1 << (at % 32);
}

/// Set the bit of the entry of `table` called `name`.
fn mark(bits: &mut Moved, table: &[RpcSpec], name: &str) {
    if let Some(at) = table.iter().position(|spec| spec.name == name) {
        flag(bits, at);
    }
}

/// Count a change and send it as a SETTING packet numbered with the count, carrying the value as
/// the RPC of `name` replies it, and whether it `ends` its commit.
fn announce(version: &mut u32, out: &mut impl Sink, name: &str, reply: &[u8], ends: bool) {
    *version = version.wrapping_add(1);
    let setting = Announcement {
        name: name.as_bytes(),
        seq: Some(*version),
        reply,
        ends,
    };
    send(out, &[], |buf| setting.write(buf));
}

/// Writes a LOG packet of `message` into `buf`, cut at a character boundary to what `buf` and a
/// packet hold, and returns its length.
pub fn log_packet(level: LogLevel, data: u32, message: &str, buf: &mut [u8]) -> usize {
    let room = (buf.len() - Header::SIZE - LOG_HEADER_SIZE).min(MAX_MESSAGE_SIZE);
    let end = (0..=room.min(message.len())).rfind(|&end| message.is_char_boundary(end));
    let message = &message.as_bytes()[..end.expect("zero is a character boundary")];
    let entry = LogMessage {
        level,
        data,
        message,
    };
    entry.write(buf).expect("a buffer that holds a LOG head")
}

/// Send `message` as a LOG packet, cut to what one packet carries.
pub(crate) fn log(level: LogLevel, data: u32, message: &str, out: &mut impl Sink) {
    send(out, &[], |buf| Ok(log_packet(level, data, message, buf)));
}

/// Send one packet back along `routing`. Every writer is bounded by the
/// packet, so a packet that does not fit is a bug.
fn send(
    out: &mut impl Sink,
    routing: &[u8],
    write: impl FnOnce(&mut [u8]) -> Result<usize, WriteError>,
) {
    let mut buf = [0u8; Packet::MAX_SIZE];
    let mut len = write(&mut buf).expect("a device packet fits a packet");
    for &hop in routing {
        len = route::push_hop(&mut buf, hop).expect("a request's route fits its reply");
    }
    out.send(&buf[..len]);
}

/// What a pass asks of the groups it walks.
#[derive(Clone, Copy)]
pub enum Ask<'a> {
    /// Carry out the action called this.
    Run(&'a str),
    /// Settle every group on what its requests and the session now read.
    Settle,
    /// Write these bytes to the request called this.
    Write(&'a str, &'a [u8]),
    /// Take what this image stores, then each boot rule at a boot's restart, a group whose plan
    /// refuses it back at its defaults.
    Restore(&'a [u8], Option<Restart>),
}

/// One pass over the groups in `commit`: what it asks, whether a group took it, and how it ended.
pub struct Pass<'p, 'a> {
    /// What it asks.
    pub ask: Ask<'p>,
    /// The commit it moves.
    pub commit: &'p mut Announcer<'a>,
    /// Why a group refused it, so no group takes it.
    pub blocked: Option<Refusal>,
    /// Why a restored group is back at its defaults.
    pub repaired: Option<Refusal>,
    /// Whether every value it read or restored decoded.
    pub outcome: Result<(), RpcError>,
}

impl<'p, 'a> Pass<'p, 'a> {
    /// A pass asking `ask` in `commit`.
    pub fn new(ask: Ask<'p>, commit: &'p mut Announcer<'a>) -> Self {
        Self {
            ask,
            commit,
            blocked: None,
            repaired: None,
            outcome: Ok(()),
        }
    }

    /// Refuse it for `refusal`, as this session reads why.
    pub fn block(&mut self, refusal: Refusal) {
        let why = self.commit.shown(refusal);
        self.blocked.get_or_insert(Refusal { why, ..refusal });
    }

    /// Note the entry called `name` as moved.
    pub fn mark(&mut self, name: &str) {
        self.commit.mark(name);
    }
}

/// How many names a [`Reason`] holds, the last a mark if it left some out.
pub const REASON_NAMES: usize = 6;

/// The mark in a [`Reason`]'s last place when it left names out.
pub const MORE: &str = "\u{2026}";

/// What a locked session reads in place of a privileged name or a [`Refusal`] that depends on a
/// privileged request.
pub const PRIVILEGED: &str = "a privileged setting";

/// Why settings break a constraint: its name, or the names of constraints that contradict each
/// other and what they do, joined into one text only as it is sent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Reason {
    /// The names, each once, then `None`s.
    names: [Option<&'static str>; REASON_NAMES],
    /// What the names do together, such as `"conflict"`, empty after a single name.
    then: &'static str,
}

impl Reason {
    /// Nothing broken.
    pub const NONE: Self = Self {
        names: [None; REASON_NAMES],
        then: "",
    };

    /// The `names` that break together, in order, each once, empty ones left out, and what they do.
    pub fn of(names: impl IntoIterator<Item = &'static str>, then: &'static str) -> Self {
        names.into_iter().filter(|name| !name.is_empty()).fold(
            Self { then, ..Self::NONE },
            |reason, name| {
                if reason.names.contains(&Some(name)) {
                    return reason;
                }
                let mut names = reason.names;
                match names.iter().position(Option::is_none) {
                    Some(free) => names[free] = Some(name),
                    None => names[REASON_NAMES - 1] = Some(MORE),
                }
                Self { names, ..reason }
            },
        )
    }

    /// Its text in pieces: the names joined, then what they do.
    pub fn pieces(self) -> impl Iterator<Item = &'static str> {
        self.names
            .into_iter()
            .flatten()
            .enumerate()
            .flat_map(|(at, name)| {
                [(at > 0).then_some(" + "), Some(name)]
                    .into_iter()
                    .flatten()
            })
            .chain(
                (!self.then.is_empty())
                    .then_some([" ", self.then])
                    .into_iter()
                    .flatten(),
            )
    }
}

impl From<&'static str> for Reason {
    fn from(name: &'static str) -> Self {
        Self::of([name], "")
    }
}

/// A reason a host only reads, such as a held conflict's.
impl Scalar for Reason {
    const KIND: Kind = Kind::String;

    fn decode(_: &[u8]) -> Result<Self, RpcError> {
        Err(RpcError::ReadOnly)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        self.pieces()
            .try_for_each(|piece| put(out, piece.as_bytes()))
    }
}

/// Why a write was refused, as its error reply carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// The code a host matches on.
    pub error: RpcError,
    /// The reason a host shows beside it, naming the settings that limit it.
    pub why: Reason,
    /// Whether the reason depends on a privileged request, which a locked session reads as
    /// [`PRIVILEGED`].
    pub privileged: bool,
}

impl Refusal {
    /// `error` for `why`, which a locked session reads as it is.
    pub fn new(error: RpcError, why: impl Into<Reason>) -> Self {
        Self {
            error,
            why: why.into(),
            privileged: false,
        }
    }
}

impl From<RpcError> for Refusal {
    fn from(error: RpcError) -> Self {
        Self::new(error, Reason::NONE)
    }
}

/// Constraints the settings break, named: out of range together.
impl From<Reason> for Refusal {
    fn from(why: Reason) -> Self {
        Self::new(RpcError::Range, why)
    }
}

/// A constraint the settings break, named.
impl From<&'static str> for Refusal {
    fn from(why: &'static str) -> Self {
        Reason::from(why).into()
    }
}

/// One commit: a bit for each table entry that moved in it, which its end announces and owes a
/// save of, and the lane it announces to.
pub struct Announcer<'a> {
    dirty: Moved,
    table: &'static [RpcSpec],
    /// Whether the session hears privileged entries.
    unlocked: bool,
    /// Whether it heard them as the commit began.
    was: bool,
    events: &'a mut dyn Sink,
    /// Whether a persistent move owes a save, which the repair of a restore does not.
    owes: bool,
    /// Whether it published outputs, so it ends sampling what they move.
    pub(crate) consequences: bool,
}

impl Announcer<'_> {
    /// What this session reads of why `refusal` refuses, `before` the commit or now:
    /// [`PRIVILEGED`] for one that depends on a privileged request, locked.
    pub fn shown_at(&self, refusal: Refusal, before: bool) -> Reason {
        match refusal.privileged && ![self.unlocked, self.was][usize::from(before)] {
            true => PRIVILEGED.into(),
            false => refusal.why,
        }
    }

    /// What this session reads now of why `refusal` refuses.
    pub fn shown(&self, refusal: Refusal) -> Reason {
        self.shown_at(refusal, false)
    }

    /// Mark the entry called `name` as moved.
    fn mark(&mut self, name: &str) {
        mark(&mut self.dirty, self.table, name);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::data::filter::Butterworth4;
    use crate::data::Params;
    use crate::data::{ColumnDef, DataStream, StreamDef};
    use crate::declare::{self, Field, Has, Member, Place, Plan, Reach, Readout, Step};
    use crate::rpc::{Edge, End, Facts, Relation, Role};
    use core::num::NonZeroU32;
    use std::string::String;
    use twinleaf_proto::data::{MetadataReply, MetadataType};
    use twinleaf_proto::description::{self as wire, Description, Target};
    use twinleaf_proto::packet::{Header, PacketType};
    use twinleaf_proto::rpc::{Answer, Method};
    use twinleaf_proto::settings::Setting as Announcement;
    use twinleaf_proto::StreamId;

    const SESSION: SessionId = SessionId::new(0xBAE5_B410);
    /// A round second, so `dev.systime` counts from something visible.
    pub(crate) const BOOT: u64 = 1_800_000_000_000_000_000;
    /// The restore of a boot after power came up.
    pub(crate) const POWERED: Load<'static> = Load::Boot(Restart::Power);

    static AUX: StreamDef = StreamDef {
        name: "aux",
        columns: &[ColumnDef {
            name: "vbus",
            units: "V",
            data_type: twinleaf_proto::data::DataType::F32,
            description: "Input voltage",
            names: crate::rpc::Named::None,
        }],
    };

    /// A group the tests build over `fields` by hand, for facts a plan does not state, which
    /// hands what it runs to `publish` once it moves.
    pub(crate) struct Cells<const N: usize, const D: usize, const E: usize> {
        state: declare::Planned<(), N, D, 0>,
        publish: fn(&declare::Planned<(), N, D, 0>),
        groups: &'static [&'static GroupFacts],
    }

    impl<const N: usize, const D: usize, const E: usize> Cells<N, D, E> {
        pub(crate) fn new(
            fields: &'static [Field; E],
            defaults: [u8; D],
            publish: fn(&declare::Planned<(), N, D, 0>),
        ) -> Self {
            Self {
                state: declare::Planned::new(fields, defaults),
                publish,
                groups: &[],
            }
        }

        /// The same group, stating `groups`.
        fn stating(self, groups: &'static [&'static GroupFacts]) -> Self {
            Self { groups, ..self }
        }
    }

    impl<S, A, const N: usize, const D: usize, const E: usize> declare::Part<S, A> for Cells<N, D, E>
    where
        A: declare::At<S, Group = Self>,
    {
        const MEMBER: Member<S> = Member::Group(Step {
            state: |s| &mut A::at(s).state,
            boot: None,
            plan: |_, _| Ok(()),
            show: None,
            publish: Some(|s| {
                let cells = A::at(s);
                (cells.publish)(&cells.state)
            }),
        });

        fn groups(&self, visit: &mut dyn FnMut(&'static GroupFacts)) {
            self.groups.iter().for_each(|group| visit(group))
        }
    }

    impl<const N: usize, const D: usize, const E: usize> declare::Counted for Cells<N, D, E> {
        const ENTRIES: usize = E;
    }

    /// One `u32` request of the board's.
    type Cell = Cells<8, 4, 1>;

    /// The board's `u32` request `name`, described by `facts`.
    const fn cell(name: &'static str, access: Access, facts: &'static Facts) -> Field {
        Field {
            spec: RpcSpec::prop(name, Kind::Uint(4), access)
                .announced()
                .described(facts),
            at: 0,
            holds: declare::Holds::Request(declare::admit::<u32>, None),
        }
    }

    /// Read and written, and stored.
    const STORED: Access = Access::RW.union(Access::PERSISTENT);

    static FIRST_CELL: [Field; 1] = [cell("board.first", STORED, &FIRST)];
    static SECOND_CELL: [Field; 1] = [cell("board.second", STORED, &Facts::UNSTATED)];
    static SECRET_CELL: [Field; 1] = [cell("board.secret", STORED.privileged(), &SECRET)];
    /// The count, which takes only a hundred or less, then the action that puts it back.
    static COUNT_CELLS: [Field; 2] = [
        Field {
            holds: declare::Holds::Request(
                |args, range, out| {
                    declare::checked::<u32>(args, range, out, |count| match count {
                        0..=100 => Ok(count),
                        _ => Err(RpcError::Range),
                    })
                },
                None,
            ),
            ..cell("board.count", STORED, &Facts::UNSTATED)
        },
        Field {
            spec: RpcSpec::action("board.rewind"),
            at: 0,
            holds: declare::Holds::Reset(Some(0)),
        },
    ];

    std::thread_local! {
        /// The board's task's measurement, behind `board.live`, one per test thread.
        static LIVE: core::cell::Cell<u32> = const { core::cell::Cell::new(3) };
        /// How many times the count was published, one per test thread.
        static MOVES: core::cell::Cell<u32> = const { core::cell::Cell::new(0) };
        /// The count as its task last heard it.
        static COUNTED: core::cell::Cell<u32> = const { core::cell::Cell::new(5) };
    }

    /// What the board's task measured.
    fn live() -> u32 {
        LIVE.get()
    }

    crate::report! {
        /// What the board's own task last measured, which hosts only read.
        struct Live as "board" {
            /// The measurement.
            live: u32 = live,
        }
    }

    crate::settings! {
        crate crate;
        /// Two plain settings, a count with its action and a diagnostic, then a developer's
        /// privileged setting and a report.
        pub(crate) struct Board {
            first: Cell = Cell::new(&FIRST_CELL, 7u32.to_le_bytes(), |_| {})
                .stating(&const { [&BOARD, &LAB] }),
            second: Cell = Cell::new(&SECOND_CELL, [0; 4], |_| {}),
            counter: Cells<8, 4, 2> = Cells::new(&COUNT_CELLS, 5u32.to_le_bytes(), |cells| {
                MOVES.set(MOVES.get() + 1);
                COUNTED.set(cells.get(0));
            }),
            doubled: declare::Probe<u32> = declare::Probe::new("board.doubled", || COUNTED.get().wrapping_mul(2)),
            secret: Cell = Cell::new(&SECRET_CELL, 11u32.to_le_bytes(), |_| {}),
            live: Live = Live::new(),
        }
    }

    /// The board's group, whose edges end at a privileged entry and at an output.
    static BOARD: GroupFacts = GroupFacts::new("board").edges(
        &[
            Edge {
                from: End::Entry("board.first"),
                to: End::Entry("board.secret"),
            },
            Edge {
                from: End::Entry("board.second"),
                to: End::Output("timer"),
            },
            Edge {
                from: End::Entry("board.second"),
                to: End::Entry("board.absent"),
            },
        ],
        &["timer"],
    );
    /// A group inside it that holds nothing but a privileged entry.
    static LAB: GroupFacts = GroupFacts::new("lab").within(&BOARD);
    static FIRST: Facts = Facts::new(Role::Request)
        .unit("V")
        .relation(Relation::OwnedBy("board.secret"))
        .group(&BOARD);
    static SECRET: Facts = Facts::new(Role::Request).group(&LAB);

    /// A board of the one plan `G`, beside the standard settings.
    pub(crate) struct Alone<G>(pub(crate) G, Standard);

    impl<G> Alone<G> {
        pub(crate) fn new(group: G) -> Self {
            Self(group, Standard::new())
        }
    }

    /// Where a board of one plan keeps it.
    pub(crate) enum Only {}

    /// Where a board of one plan keeps its standard settings.
    enum Kept {}

    impl<G> declare::At<Alone<G>> for Only {
        type Group = G;
        fn at(s: &mut Alone<G>) -> &mut G {
            &mut s.0
        }
    }

    impl<G> declare::At<Alone<G>> for Kept {
        type Group = Standard;
        fn at(s: &mut Alone<G>) -> &mut Standard {
            &mut s.1
        }
    }

    impl<G> Has<Standard> for Alone<G> {
        fn get(&mut self) -> &mut Standard {
            &mut self.1
        }
    }

    impl<G> Alone<G> {
        /// The step a commit runs of its standard settings.
        const STANDARD: Step<Self> = match <Standard as declare::Part<Self, Kept>>::MEMBER {
            Member::Group(step) => step,
            Member::Readout(_) => panic!("the standard settings are a group"),
        };
    }

    impl<G> crate::rpc::Columns for Alone<G> {}

    impl<G: declare::Part<Self, Only> + declare::Counted + 'static> declare::Board for Alone<G> {
        const ORDER: &'static [Option<Step<Self>>] = match G::MEMBER {
            Member::Group(step) => &[Some(Self::STANDARD), Some(step)],
            Member::Readout(_) => &[Some(Self::STANDARD), None],
        };
        const UP: &'static [u64] = &[0, 0];
        const PLANS: &'static [Reach<Self, dyn Plan>] = match G::MEMBER {
            Member::Group(step) => &[Self::STANDARD.state, step.state],
            Member::Readout(_) => &[Self::STANDARD.state],
        };
        const READOUTS: &'static [Reach<Self, dyn Readout>] = match G::MEMBER {
            Member::Group(_) => &[],
            Member::Readout(readout) => &[readout],
        };

        fn place(at: usize) -> Option<Place> {
            let at = u8::try_from(at)
                .ok()
                .filter(|&at| usize::from(at) < G::ENTRIES)?;
            Some(match G::MEMBER {
                Member::Group(_) => Place::Group(1, at),
                Member::Readout(_) => Place::Readout(0, at),
            })
        }

        fn standard(&self) -> &Standard {
            &self.1
        }

        fn groups(&self, visit: &mut dyn FnMut(&'static GroupFacts)) {
            self.0.groups(visit)
        }
    }

    /// The names a board adds after the standard table.
    const BOARD_NAMES: &[&str] = &[
        "board.first",
        "board.second",
        "board.count",
        "board.rewind",
        "board.doubled",
        "board.secret",
        "board.live",
    ];

    /// Every packet one lane took.
    #[derive(Default)]
    pub(crate) struct Sent(Vec<Vec<u8>>);

    impl Sink for Sent {
        fn send(&mut self, packet: &[u8]) {
            self.0.push(packet.to_vec());
        }
    }

    impl Sent {
        pub(crate) fn views(&self) -> Vec<PacketView<'_>> {
            self.0
                .iter()
                .map(|packet| PacketView::parse_prefix(packet).unwrap().0)
                .collect()
        }

        /// What the last packet said, as a host reads it.
        fn answer(&self) -> Result<&[u8], RpcError> {
            let [.., reply] = &self.0[..] else {
                panic!("nothing was answered");
            };
            let header = Header::parse_prefix(reply).unwrap();
            match Answer::parse(header.ptype, &reply[header.payload_range()]) {
                Some(Answer::Reply(reply)) => Ok(reply.value),
                Some(Answer::Error(error)) => Err(error.error()),
                None => panic!("neither a reply nor an error"),
            }
        }

        pub(crate) fn value(&self) -> &[u8] {
            self.answer().expect("a reply, not an error")
        }

        pub(crate) fn error(&self) -> RpcError {
            self.answer().expect_err("an error, not a reply")
        }

        /// What each packet says, as a host hears it, in arrival order.
        pub(crate) fn heard(&self) -> Vec<Heard> {
            self.views()
                .into_iter()
                .map(
                    |view| match Answer::parse(view.header.ptype, view.payload) {
                        Some(Answer::Reply(reply)) => Heard::Answered(Ok(reply.value.to_vec())),
                        Some(Answer::Error(error)) => {
                            Heard::Answered(Err((error.error(), error.message.to_vec())))
                        }
                        None if view.header.ptype == PacketType::SETTING => {
                            let setting = Announcement::parse(view.payload).unwrap();
                            let name = setting.name_str().unwrap().to_owned();
                            Heard::Announced(name, setting.reply.to_vec(), setting.seq.unwrap())
                        }
                        None if view.header.ptype == PacketType::LOG => {
                            Heard::Logged(LogMessage::parse(view.payload).unwrap().message.to_vec())
                        }
                        None => panic!("a host hears {:?} of no step", view.header.ptype),
                    },
                )
                .collect()
        }

        /// The settings announced, in order.
        pub(crate) fn announced(&self) -> Vec<(String, Vec<u8>)> {
            self.announcements()
                .map(|setting| {
                    (
                        setting.name_str().unwrap().to_owned(),
                        setting.reply.to_vec(),
                    )
                })
                .collect()
        }

        /// Whether each setting announced, in order, ends its commit.
        pub(crate) fn ends(&self) -> Vec<bool> {
            self.announcements().map(|setting| setting.ends).collect()
        }

        /// Each SETTING packet taken, parsed.
        fn announcements(&self) -> impl Iterator<Item = Announcement<'_>> {
            self.0
                .iter()
                .map(|packet| (Header::parse_prefix(packet).unwrap(), packet))
                .filter(|(header, _)| header.ptype == PacketType::SETTING)
                .map(|(header, packet)| {
                    Announcement::parse(&packet[header.payload_range()]).unwrap()
                })
        }
    }

    /// What one packet tells a host.
    #[derive(Debug, PartialEq)]
    pub(crate) enum Heard {
        /// A setting, the value it moved to, and its number.
        Announced(String, Vec<u8>, u32),
        /// A log's message.
        Logged(Vec<u8>),
        /// A reply's value, or an error and its reason.
        Answered(Result<Vec<u8>, (RpcError, Vec<u8>)>),
    }

    /// The two lanes a port has.
    #[derive(Default)]
    pub(crate) struct Both {
        to: Sent,
        pub(crate) events: Sent,
        /// Every packet of the asking port's lanes, in arrival order.
        asker: Sent,
    }

    impl Lanes for Both {
        fn reply(&mut self, packet: &[u8]) {
            self.to.send(packet);
            self.asker.send(packet);
        }

        fn announce(&mut self, packet: &[u8]) {
            self.to.send(packet);
            self.events.send(packet);
            self.asker.send(packet);
        }

        fn event(&mut self, packet: &[u8]) {
            self.events.send(packet);
            self.asker.send(packet);
        }
    }

    /// A name asked with these argument bytes, and what it answers.
    type Row<'a> = (&'a str, &'a [u8], Result<&'a [u8], RpcError>);

    /// One device, the streams it describes, and the two lanes.
    pub(crate) struct Harness<S: declare::Board = Board> {
        pub(crate) device: Device<S>,
        streams: [DataStream<4>; 1],
        pub(crate) lanes: Both,
        reboot: bool,
        pub(crate) deferred: Option<(RpcRequestId, Deferred)>,
        pub(crate) logged: Vec<(LogLevel, &'static str)>,
    }

    pub(crate) fn table(mut settings: impl declare::Board) -> &'static [RpcSpec] {
        let mut specs: Vec<RpcSpec> = STANDARD.to_vec();
        settings.specs(&mut |spec| specs.push(spec));
        Box::leak(specs.into_boxed_slice())
    }

    /// The developer password the tests' board names.
    pub(crate) const PASSWORD: &str = "test-password";

    pub(crate) fn identity() -> Identity {
        Identity::new(
            "COMM-USB",
            "Twinleaf COMM-USB R8 (52373720) [2026-07-24/abc123-DEV]",
            "52373720",
            "2026-07-24/abc123-DEV",
        )
        .unwrap()
    }

    /// A device come up at boot with no streams, its session opened where no port hears it.
    pub(crate) fn opened<S: declare::Board>(
        identity: Identity,
        table: &'static [RpcSpec],
        settings: S,
        password: &str,
    ) -> Device<S> {
        let none: [DataStream<4>; 0] = [];
        let mut nowhere = OneLane(Sent::default());
        Device::new(
            identity,
            SESSION,
            table,
            settings,
            password,
            BOOT,
            &none[..],
            &mut nowhere,
        )
    }

    fn device(table: &'static [RpcSpec]) -> Device<Board> {
        let identity = identity().hardware("COMM-USB", "STM32G484xE", &[0xAB; 12], 8);
        opened(identity, table, Board::new(), PASSWORD)
    }

    fn harness() -> Harness {
        harnessed(device(table(Board::new())))
    }

    /// `device`, describing one stream, on two lanes no one has read.
    pub(crate) fn harnessed<S: declare::Board>(device: Device<S>) -> Harness<S> {
        let params = Params {
            rate: NonZeroU32::new(10).unwrap(),
            decimation: NonZeroU32::new(4).unwrap(),
            enabled: true,
        };
        Harness {
            device,
            streams: [DataStream::new(
                StreamId::new(1),
                &AUX,
                Box::leak(Box::new(Butterworth4::<1>::new())),
                params,
            )
            .unwrap()],
            lanes: Both::default(),
            reboot: false,
            deferred: None,
            logged: Vec::new(),
        }
    }

    /// A device comes up only with streams numbered 1 to their count, in order.
    #[test]
    fn a_device_takes_only_streams_numbered_one_to_their_count() {
        let numbered = |ids: &[u8]| {
            let streams: Vec<DataStream<4>> = ids
                .iter()
                .map(|&id| {
                    let params = Params {
                        rate: NonZeroU32::new(10).unwrap(),
                        decimation: NonZeroU32::MIN,
                        enabled: true,
                    };
                    let filter = Box::leak(Box::new(Butterworth4::<1>::new()));
                    DataStream::new(StreamId::new(id), &AUX, filter, params).unwrap()
                })
                .collect();
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let identity = identity().hardware("COMM-USB", "STM32G484xE", &[0xAB; 12], 8);
                let mut nowhere = OneLane(Sent::default());
                Device::new(
                    identity,
                    SESSION,
                    table(Board::new()),
                    Board::new(),
                    PASSWORD,
                    BOOT,
                    &streams[..],
                    &mut nowhere,
                );
            }))
            .is_ok()
        };
        assert!(numbered(&[]));
        assert!(numbered(&[1, 2, 3]));
        assert!(!numbered(&[2]));
        assert!(!numbered(&[1, 3]));
        assert!(!numbered(&[2, 1]));
    }

    /// One request, as `tio-tool` sends it.
    pub(crate) fn asking(method: Method<'_>, args: &[u8], routing: &[u8]) -> Vec<u8> {
        let mut buf = [0u8; Packet::MAX_SIZE];
        let mut len = rpc::write_request(&mut buf, RpcRequestId::new(7), method, args).unwrap();
        for &hop in routing {
            len = route::push_hop(&mut buf, hop).unwrap();
        }
        buf[..len].to_vec()
    }

    impl<S: declare::Board> Harness<S> {
        /// Drive one input, carrying out what comes back the way a platform
        /// does: a name no entry answers is `NotFound`.
        pub(crate) fn drive(&mut self, input: Input<'_>, now_ns: u64) {
            let Harness {
                device,
                streams,
                lanes,
                reboot,
                deferred,
                logged,
            } = self;
            let Actions {
                call,
                deferred: handed,
                reboot: restart,
                log,
            } = device.handle(&streams[..], input, now_ns, lanes);
            if let Some((pending, _, _)) = call {
                answer(pending, Err(RpcError::NotFound), &mut lanes.to);
            }
            *deferred = handed.map(|(pending, work, _)| (pending.id, work));
            *reboot = restart;
            logged.extend(log);
        }

        /// Ask by name, and collect what came back on the port's own lane.
        pub(crate) fn ask(&mut self, name: &str, args: &[u8]) -> &Sent {
            self.ask_at(name, args, BOOT)
        }

        /// Ask at `now_ns`.
        pub(crate) fn ask_at(&mut self, name: &str, args: &[u8], now_ns: u64) -> &Sent {
            self.send(&asking(Method::ByName(name.as_bytes()), args, &[]), now_ns);
            &self.lanes.to
        }

        /// Ask each of `rows` in turn, a name and its argument bytes, answered as the row says.
        fn answers(&mut self, rows: &[Row<'_>]) {
            for &(name, args, answer) in rows {
                assert_eq!(self.ask(name, args).answer(), answer, "{name} {args:?}");
            }
        }

        /// Hand the device one packet, and collect what came back on the
        /// port's own lane.
        pub(crate) fn send(&mut self, packet: &[u8], now_ns: u64) -> &Sent {
            self.lanes.to = Sent::default();
            let (view, _) = PacketView::parse_prefix(packet).unwrap();
            self.drive(Input::Packet(view), now_ns);
            &self.lanes.to
        }

        fn table(&self) -> &'static [RpcSpec] {
            self.device.table()
        }

        /// How many entries `rpc.list` says this session has.
        fn listed(&mut self) -> usize {
            let count = self.ask("rpc.list", &[]).value().try_into().unwrap();
            usize::from(u16::from_le_bytes(count))
        }

        /// Every name `rpc.list` enumerates for this session.
        pub(crate) fn listing(&mut self) -> Vec<String> {
            let mut names = Vec::new();
            for at in 0..self.listed() as u16 {
                let name = self.ask("rpc.list", &at.to_le_bytes()).value().to_vec();
                names.push(String::from_utf8(name).unwrap());
            }
            names
        }

        /// What the asking port and a port that only listens each heard since this was last
        /// asked, in arrival order.
        pub(crate) fn heard(&mut self) -> [Vec<Heard>; 2] {
            let Both { asker, events, .. } = &mut self.lanes;
            [asker, events].map(|port| core::mem::take(port).heard())
        }

        /// Drive the clock to `now_ns` and store what the device decided to
        /// save on its own account, as a platform whose flash took it does.
        pub(crate) fn tick(&mut self, now_ns: u64) -> Option<Entries> {
            let image =
                self.device
                    .tick(now_ns, &self.streams[..], &mut OneLane(Sent::default()))?;
            self.device.saved();
            Some(image)
        }
    }

    /// What a session answers from boot, through an unlock and a lock, none of it owing a save.
    #[test]
    fn each_request_is_answered_as_its_entry_and_the_session_allow() {
        use RpcError::*;
        let mut device = harness();
        let debug = [LogLevel::DEBUG.value()];
        device.answers(&[
            ("dev.uid", &[], Ok(&[0xAB; 12])),
            ("dev.model", &[], Ok(b"COMM-USB")),
            ("dev.revision", &[], Ok(&[8, 0])),
            ("dev.mcu.model", &[], Ok(b"STM32G484xE")),
            ("dev.mcu.model", b"STM32F4", Err(ReadOnly)),
            ("dev.name", b"nope", Err(ReadOnly)),
            ("dev.nonsense", &[], Err(NotFound)),
            ("dev.systime", &[], Ok(&[0; 8])),
            ("dev.systime", b"0", Err(ReadOnly)),
            ("dev.uptime", b"0", Err(ReadOnly)),
            ("dev.lifetime", b"0", Err(ReadOnly)),
            ("sync.status", &[], Ok(&[0])),
            ("sync.status", &[1], Err(ReadOnly)),
            ("board.live", &[], Ok(&[3, 0, 0, 0])),
            ("board.live", &[9, 0, 0, 0], Err(ReadOnly)),
            ("board.rewind", &[1], Err(ArgsSize)),
            ("dev.loglevel", &debug, Ok(&debug)),
            ("settings.version", &[], Ok(&[1, 0, 0, 0])),
            ("board.secret", &[], Err(NotFound)),
            ("board.doubled", &[], Err(NotFound)),
            ("dev.priv.lock", &[], Err(NotFound)),
            ("dev.priv.password", &[], Err(NotFound)),
            ("dev.priv", b"wrong", Err(Invalid)),
            ("dev.priv", &[], Ok(&[0])),
            ("dev.priv", PASSWORD.as_bytes(), Ok(&[])),
            ("dev.priv", &[], Ok(&[1])),
            ("board.secret", &[], Ok(&[11, 0, 0, 0])),
            ("board.doubled", &[], Ok(&[10, 0, 0, 0])),
            ("board.doubled", &[1], Err(ReadOnly)),
            ("dev.priv.password", &[], Err(WriteOnly)),
            ("dev.priv.lock", &[], Ok(&[])),
            ("dev.priv", &[], Ok(&[0])),
            ("board.secret", &[], Err(NotFound)),
        ]);
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());
    }

    /// A device that names neither its hardware nor a password answers the state error for each.
    #[test]
    fn what_a_platform_does_not_name_is_the_state_error() {
        use RpcError::State;
        harnessed(opened(identity(), table(Board::new()), Board::new(), "")).answers(&[
            ("dev.uid", &[], Err(State)),
            ("dev.model", &[], Err(State)),
            ("dev.mcu.model", &[], Err(State)),
            ("dev.revision", &[], Err(State)),
            ("dev.priv", PASSWORD.as_bytes(), Err(State)),
            ("dev.priv", &[], Ok(&[0])),
        ]);
    }

    /// A diagnostic is computed as it is asked, and a report its task moved is announced once, to
    /// every port, and publishes nothing.
    #[test]
    fn a_report_a_task_moved_is_announced_once_and_publishes_nothing() {
        let mut device = harness();
        device.answers(&[
            ("dev.priv", PASSWORD.as_bytes(), Ok(&[])),
            ("board.count", &[21, 0, 0, 0], Ok(&[21, 0, 0, 0])),
            ("board.doubled", &[], Ok(&[42, 0, 0, 0])),
        ]);
        device.lanes.events = Sent::default();
        LIVE.set(4);
        device.answers(&[
            ("board.live", &[], Ok(&[4, 0, 0, 0])),
            ("board.live", &[], Ok(&[4, 0, 0, 0])),
        ]);
        assert_eq!(
            device.lanes.events.announced(),
            [("board.live".to_owned(), vec![4, 0, 0, 0])]
        );
        assert_eq!(MOVES.get(), 1);
    }

    /// An entry the flash or the acquisition serves is handed over with the request that asked,
    /// nothing answered or announced here.
    #[test]
    fn flash_and_acquisition_entries_are_handed_to_the_platform() {
        let mut device = harness();
        for (name, work) in [
            ("dev.firmware.upload", Deferred::Flash(FlashWork::Upload)),
            ("dev.firmware.upgrade", Deferred::Flash(FlashWork::Upgrade)),
            ("dev.firmware.abort", Deferred::Flash(FlashWork::Abort)),
            ("dev.conf.save", Deferred::Flash(FlashWork::ConfSave)),
            ("dev.conf.load", Deferred::Flash(FlashWork::ConfLoad)),
            ("dev.conf.reset", Deferred::Flash(FlashWork::ConfReset)),
            ("dev.start", Deferred::Acquire(SyncRequest::Start)),
            ("dev.stop", Deferred::Acquire(SyncRequest::Stop)),
            ("dev.restart", Deferred::Acquire(SyncRequest::Restart)),
        ] {
            assert!(device.ask(name, &[]).0.is_empty(), "{name}");
            let handed = device.deferred.take();
            assert_eq!(handed, Some((RpcRequestId::new(7), work)), "{name}");
        }
    }

    /// A reboot is answered, and logged for every port, before the platform is asked for it.
    #[test]
    fn reboot_replies_before_asking_the_port_to_restart() {
        let mut device = harness();
        device.answers(&[("dev.reboot", b"now", Err(RpcError::ArgsSize))]);
        assert!(!device.reboot);
        device.answers(&[("dev.reboot", &[], Ok(&[]))]);
        assert!(device.reboot);
        assert_eq!(device.lanes.events.0.len(), 1);
    }

    /// A request that does not parse is refused, and a packet that is no request goes unanswered.
    #[test]
    fn a_malformed_request_is_refused_and_other_traffic_ignored() {
        let mut device = harness();
        let mut packet = asking(Method::ByName(b"dev.name"), &[], &[]);
        packet.truncate(6);
        packet[2..4].copy_from_slice(&2u16.to_le_bytes());
        assert_eq!(device.send(&packet, BOOT).error(), RpcError::Malformed);
        let mut beat = [0u8; Packet::MAX_SIZE];
        let session = Heartbeat::Session {
            session: SESSION,
            settings: Some(0),
        };
        session.write(&mut beat).unwrap();
        assert!(device.send(&beat, BOOT).0.is_empty());
    }

    #[test]
    fn restored_lifetime_hours_keep_the_boot_clock_separate_and_saturate() {
        let mut device = harness();
        device.device.restore_lifetime(123);
        let later = BOOT + 2 * NANOS_PER_HOUR + 1;
        assert_eq!(
            device.ask_at("dev.lifetime", &[], later).value(),
            &125u32.to_le_bytes()
        );
        assert_eq!(
            device.ask_at("dev.systime", &[], later).value(),
            &(later - BOOT).to_le_bytes()
        );
        assert_eq!(
            device.ask_at("dev.uptime", &[], later).value(),
            &7200u32.to_le_bytes()
        );
        device.device.restore_lifetime(u32::MAX);
        assert_eq!(
            device.ask_at("dev.lifetime", &[], later).value(),
            &u32::MAX.to_le_bytes()
        );
        let mut rebooted = harness();
        rebooted.device.restore_lifetime(125);
        assert_eq!(
            rebooted.ask("dev.lifetime", &[]).value(),
            &125u32.to_le_bytes()
        );
    }

    /// A locked session lists, matches and hashes only the public entries, and
    /// an unlock lists the privileged ones after them under a hash of their own.
    #[test]
    fn a_locked_session_sees_only_the_public_table() {
        let mut device = harness();
        let by_id = |id: usize| {
            let id = twinleaf_proto::RpcMethodId::new(id as u16);
            asking(Method::ById(id), &[], &[])
        };
        let hash = STANDARD.iter().position(|spec| spec.name == "rpc.hash");
        let public = table::listed(device.table(), false).count();
        assert!(public < device.table().len());
        assert_eq!(device.listed(), public);
        assert!(!device.listing().contains(&"board.secret".to_string()));
        assert_eq!(
            device.ask("rpc.info", b"board.secret").error(),
            RpcError::Invalid
        );
        assert_eq!(device.ask("rpc.match", b"dev.priv").value(), b"dev.priv");
        let locked = device.ask("rpc.hash", &[]).value().to_vec();
        let hashed = device.send(&by_id(hash.unwrap()), BOOT);
        assert_eq!(hashed.value(), locked, "an id is a place in the table");
        let hidden = device.send(&by_id(public), BOOT);
        assert_eq!(hidden.error(), RpcError::NotFound);

        device.ask("dev.priv", PASSWORD.as_bytes());
        assert_eq!(device.listed(), device.table().len());
        assert!(device.listing()[public..].contains(&"board.secret".to_string()));
        let info = device.ask("rpc.info", b"board.secret").value().to_vec();
        assert_eq!(
            u16::from_le_bytes(info.try_into().unwrap()),
            0x8000 | (4 << 4) | 0x0100 | 0x0200 | 0x0400 | 0x2000 | 0x4000,
            "a board's privileged setting says so and is announced"
        );
        assert_ne!(device.ask("rpc.hash", &[]).value(), locked.as_slice());
    }

    /// The description a session reads through `rpc.description`, block after block, which is
    /// as long as the call with no argument says.
    pub(crate) fn described<S: declare::Board>(device: &mut Harness<S>) -> Vec<u8> {
        let length = device.ask("rpc.description", &[]).value().to_vec();
        let mut bytes = Vec::new();
        loop {
            let offset = (bytes.len() as u32).to_le_bytes();
            let block = device.ask("rpc.description", &offset).value().to_vec();
            if block.is_empty() {
                break;
            }
            bytes.extend(block);
        }
        assert_eq!(length, (bytes.len() as u32).to_le_bytes());
        bytes
    }

    /// The listed id of `name`.
    pub(crate) fn id_of<S: declare::Board>(device: &mut Harness<S>, name: &str) -> u16 {
        let listing = device.listing();
        listing.iter().position(|listed| listed == name).unwrap() as u16
    }

    /// A description reads from any offset, holds a record for each entry the session is
    /// listed, and carries what the standard table states.
    #[test]
    fn a_description_reads_in_blocks_and_holds_a_record_for_each_listed_entry() {
        let mut device = harness();
        let bytes = described(&mut device);
        let half = bytes.len() / 2;
        assert_eq!(
            device
                .ask("rpc.description", &(half as u32).to_le_bytes())
                .value(),
            &bytes[half..]
        );
        assert_eq!(
            device.ask("rpc.description", &[0]).error(),
            RpcError::ArgsSize
        );

        let read = Description::parse(&bytes).unwrap();
        assert_eq!(usize::from(read.counts().entries), device.listed());
        let reboot = id_of(&mut device, "dev.reboot");
        let reboot = read.entries().nth(reboot.into()).unwrap();
        assert_eq!(reboot.kind, Role::Action);
        assert!(reboot.marks.confirm_true && reboot.marks.confirm_false);
        let status = id_of(&mut device, "sync.status");
        let status = read.entries().nth(status.into()).unwrap();
        assert!(status.marks.choice);
        assert!(status
            .names
            .iter()
            .eq(["legacy", "free run", "holdover", "locked"]));
        let delay = id_of(&mut device, "sync.delay");
        assert_eq!(read.entries().nth(delay.into()).unwrap().unit, "ns");
    }

    /// Locked, a description holds no record and no group of what needs privilege, a link or
    /// an edge end that names it reads hidden, and an edge to a name the table lacks is left
    /// out. Unlocked it holds them, each link a listed id.
    #[test]
    fn a_locked_description_hides_what_needs_privilege() {
        let mut device = harness();
        let first = id_of(&mut device, "board.first");
        let second = id_of(&mut device, "board.second");
        let locked = described(&mut device);
        let read = Description::parse(&locked).unwrap();
        let groups: Vec<_> = read.groups().map(|group| group.name).collect();
        assert_eq!(groups, ["board"]);
        let entry = read.entries().nth(first.into()).unwrap();
        assert_eq!(
            (entry.group, entry.unit, entry.relation),
            (Some(0), "V", wire::Relation::OwnedBy(Target::Hidden))
        );
        let edges = |to| {
            [
                wire::Edge {
                    from: wire::End::Entry(first),
                    to,
                },
                wire::Edge {
                    from: wire::End::Entry(second),
                    to: wire::End::Output(0),
                },
            ]
        };
        assert!(read.edges().eq(edges(wire::End::Hidden)));
        assert!(read.outputs().eq(["timer"]));

        device.ask("dev.priv", PASSWORD.as_bytes());
        let secret = id_of(&mut device, "board.secret");
        let unlocked = described(&mut device);
        let read = Description::parse(&unlocked).unwrap();
        let groups: Vec<_> = read
            .groups()
            .map(|group| (group.name, group.parent))
            .collect();
        assert_eq!(groups, [("board", None), ("lab", Some(0))]);
        assert_eq!(
            read.entries().nth(first.into()).unwrap().relation,
            wire::Relation::OwnedBy(Target::Entry(secret))
        );
        assert_eq!(read.entries().nth(secret.into()).unwrap().group, Some(1));
        assert!(read.edges().eq(edges(wire::End::Entry(secret))));
    }

    /// A locked session hears no privileged value a restore moves, nor counts it, and an unlock
    /// announces each privileged value once after its `rpc.hash`, ahead of its reply.
    #[test]
    fn a_locked_session_hears_a_privileged_value_only_once_unlocked() {
        let mut device = harness();
        let image = image(&[("board.secret", &12u32.to_le_bytes()[..])]);
        device.drive(Input::Loaded(POWERED, Ok(&image)), BOOT);
        assert_eq!(device.lanes.events.announced(), []);
        assert_eq!(
            device.ask("settings.version", &[]).value(),
            0u32.to_le_bytes()
        );

        let unlocked = device.ask("dev.priv", PASSWORD.as_bytes());
        assert_eq!(
            unlocked.announced()[1..],
            [("board.secret".to_owned(), 12u32.to_le_bytes().to_vec())]
        );
        assert_eq!(unlocked.value(), b"", "the reply comes after");
    }

    /// The board's password is a compiled default the developer overrides,
    /// stored like any other persistent setting.
    #[test]
    fn a_written_password_is_saved_and_unlocks_the_next_boot() {
        let mut device = harness();
        device.ask("dev.priv", PASSWORD.as_bytes());
        let written = device.ask("dev.priv.password", b"hunter2");
        assert_eq!((written.value(), written.announced()), (&[][..], vec![]));
        let image = saved(&mut device);

        let mut device = harness();
        device.drive(Input::Loaded(POWERED, Ok(&image)), BOOT);
        assert_eq!(
            device.ask("dev.priv", PASSWORD.as_bytes()).error(),
            RpcError::Invalid,
            "the compiled default no longer opens it"
        );
        assert_eq!(device.ask("dev.priv", b"hunter2").value(), b"");
        assert!(
            !device
                .lanes
                .events
                .announced()
                .iter()
                .any(|(name, _)| name == "dev.priv.password"),
            "a password is never broadcast"
        );
    }

    /// The bootstrap reply a host reads a stream's shape from.
    #[test]
    fn metadata_describes_the_segment_ring() {
        let mut device = harness();
        let answered = device.ask("dev.metadata", &[]);
        let records: Vec<(MetadataType, &[u8])> = MetadataReply::parse(answered.value())
            .expect("a well-framed reply")
            .collect();
        let types: Vec<MetadataType> = records.iter().map(|(mtype, _)| *mtype).collect();
        assert_eq!(
            types,
            [
                MetadataType::Device,
                MetadataType::Stream,
                MetadataType::Segment,
                MetadataType::Column
            ]
        );

        let record = twinleaf_proto::data::Device::parse(records[0].1).unwrap();
        let declared = (record.protocol, record.n_streams);
        assert_eq!(declared, (twinleaf_proto::PROTOCOL, 1));
        let stream = twinleaf_proto::data::Stream::parse(records[1].1).unwrap();
        assert_eq!(stream.name, "aux");
        assert_eq!(stream.n_segments, 4);
        let segment = twinleaf_proto::data::Segment::parse(records[2].1).unwrap();
        assert_eq!(segment.decimation, 4, "the declared default");
        assert_eq!(segment.sampling_rate, 10);
    }

    /// Every port's control lane alone.
    #[derive(Default)]
    struct Control(Sent);

    impl Lanes for Control {
        fn reply(&mut self, _: &[u8]) {
            panic!("no request was asked");
        }

        fn announce(&mut self, packet: &[u8]) {
            self.0.send(packet);
        }

        fn event(&mut self, _: &[u8]) {
            panic!("nothing was logged");
        }
    }

    /// The carousel steps a pass of the device's and every stream's records, a stopped one too,
    /// through every port's control lane in the pass time `dev.metadata.broadcast.period` names.
    #[test]
    fn the_carousel_describes_every_stream_on_control() {
        let mut device = harness();
        device.ask("dev.metadata.broadcast.period", &300u16.to_le_bytes());
        let mut control = Control::default();
        (1..=4).for_each(|tick| {
            let now = BOOT + tick * 100 * NANOS_PER_MILLI;
            device.device.tick(now, &device.streams[..], &mut control);
        });
        let records: Vec<_> = control
            .0
            .views()
            .iter()
            .filter(|view| view.header.ptype == PacketType::METADATA)
            .map(|view| data::split_metadata(view.payload).unwrap())
            .map(|(kind, flags, _)| (MetadataType::from(kind), flags))
            .collect();
        use MetadataType::*;
        let periodic = MetadataFlags::PERIODIC;
        assert_eq!(
            records,
            [
                (Device, periodic),
                (Stream, periodic),
                (Column, periodic | MetadataFlags::LAST)
            ]
        );
    }

    /// A message is cut at a character boundary to what its buffer holds, and to what a packet
    /// carries in a larger one.
    #[test]
    fn a_message_too_long_for_its_buffer_is_truncated_at_a_character_boundary() {
        let message = "é".repeat(MAX_MESSAGE_SIZE);
        let head = Header::SIZE + LOG_HEADER_SIZE;
        for (room, kept) in [(Packet::MAX_SIZE, MAX_MESSAGE_SIZE - 1), (head + 9, 8)] {
            let mut buf = vec![0; room];
            let len = log_packet(LogLevel::ERROR, 7, &message, &mut buf);
            let entry = LogMessage::parse(&buf[Header::SIZE..len]).unwrap();
            let expected = (LogLevel::ERROR, 7, &message.as_bytes()[..kept]);
            assert_eq!((entry.level, entry.data, entry.message), expected);
        }
    }

    /// Ids are positions in the table and are on the wire, so the standard
    /// entries come first and the board's own follow.
    #[test]
    fn board_entries_follow_the_standard_table() {
        let device = harness();
        let names: Vec<&str> = device.table().iter().map(|spec| spec.name).collect();
        assert_eq!(names[0], "dev.metadata", "the standard table comes first");
        assert_eq!(names[STANDARD.len() - 1], "dev.egress.reply.drops");
        assert_eq!(&names[STANDARD.len()..], BOARD_NAMES);
    }

    /// A session opens on every port with its heartbeat and then the device record, and each
    /// interval's heartbeat shares their lane.
    #[test]
    fn a_session_opens_on_every_port_with_its_heartbeat_and_record() {
        let none: [DataStream<4>; 0] = [];
        let mut lanes = Both::default();
        let mut device = Device::new(
            identity(),
            SESSION,
            table(Board::new()),
            Board::new(),
            PASSWORD,
            BOOT,
            &none[..],
            &mut lanes,
        );
        device.tick(BOOT + HEARTBEAT_INTERVAL - 1, &none[..], &mut lanes);
        device.tick(BOOT + HEARTBEAT_INTERVAL, &none[..], &mut lanes);
        assert_eq!(device.deadline(true), BOOT + 2 * HEARTBEAT_INTERVAL);
        for port in [&lanes.asker, &lanes.events] {
            let views = port.views();
            let types: Vec<PacketType> = views.iter().map(|view| view.header.ptype).collect();
            assert_eq!(
                types,
                [
                    PacketType::HEARTBEAT,
                    PacketType::METADATA,
                    PacketType::HEARTBEAT
                ]
            );
            assert_eq!(
                Heartbeat::parse(views[0].payload),
                Some(Heartbeat::Session {
                    session: SESSION,
                    settings: Some(0),
                })
            );
            assert!(matches!(
                twinleaf_proto::data::Metadata::parse(views[1].payload),
                Some((twinleaf_proto::data::Metadata::Device(record), _)) if record.session == SESSION
            ));
        }
    }

    /// A name the table declares and no entry answers comes back for the
    /// platform to answer, which is what lets one keep an RPC of its own. It
    /// carries the route it arrived on, so the answer goes back down it.
    #[test]
    fn a_name_no_entry_answers_comes_back_to_the_platform_with_its_route() {
        let mut specs: Vec<RpcSpec> = table(Board::new()).to_vec();
        specs.push(RpcSpec::std("board.capture", Access::READ));
        let mut device = harness();
        device.device = opened(
            identity(),
            Box::leak(specs.into_boxed_slice()),
            Board::new(),
            PASSWORD,
        );

        let packet = asking(Method::ByName(b"board.capture"), &[3], &[2, 1]);
        let (view, _) = PacketView::parse_prefix(&packet).unwrap();
        let actions = device.device.handle(
            &device.streams[..],
            Input::Packet(view),
            BOOT,
            &mut device.lanes,
        );
        let Some((pending, name, args)) = actions.call else {
            panic!("an application call");
        };
        assert_eq!(
            (name, args, pending.id.value()),
            ("board.capture", &[3][..], 7)
        );
        assert!(device.lanes.to.0.is_empty(), "nothing was answered here");

        answer(pending, Err(RpcError::Busy), &mut device.lanes.to);
        let [view] = device.lanes.to.views()[..] else {
            panic!("one packet");
        };
        assert_eq!(view.routing, [2, 1]);
        assert_eq!(device.lanes.to.error(), RpcError::Busy);
    }

    /// The standard reports that move are announced as they move, at the
    /// refresh a heartbeat or a request makes, so a host may cache them.
    #[test]
    fn a_moving_standard_report_is_announced_at_the_next_refresh() {
        let mut device = harness();
        device.device.set_time_status(3);
        device.device.set_losses(Losses {
            events: 2,
            replies: 1,
            ..Losses::default()
        });
        let mut sent = Sent::default();
        device.device.tick(
            BOOT + NANOS_PER_HOUR,
            &device.streams[..],
            &mut OneLane(&mut sent),
        );
        assert_eq!(
            sent.announced(),
            [
                ("sync.status".to_owned(), vec![3]),
                ("dev.lifetime".to_owned(), 1u32.to_le_bytes().to_vec()),
                (
                    "dev.egress.event.drops".to_owned(),
                    2u32.to_le_bytes().to_vec()
                ),
                (
                    "dev.egress.reply.drops".to_owned(),
                    1u32.to_le_bytes().to_vec()
                ),
            ]
        );
        assert_eq!(
            Heartbeat::parse(sent.views()[4].payload).and_then(|beat| beat.settings()),
            Some(4),
            "the heartbeat after them counts them"
        );
        assert_eq!(
            device.ask("dev.egress.event.drops", &[]).value(),
            2u32.to_le_bytes()
        );
    }

    /// An image of each name and the value bytes it stores.
    pub(crate) fn image(entries: &[(&str, &[u8])]) -> Entries {
        let mut image = Entries::new();
        (entries.iter())
            .for_each(|(name, value)| conf::put(&mut image, name.as_bytes(), value).unwrap());
        image
    }

    /// The entries of a stored image the standard table does not name, as names and values.
    fn stored(image: &[u8]) -> Vec<(&[u8], &[u8])> {
        conf::entries(image)
            .map(|entry| entry.unwrap())
            .map(|entry| (entry.name, entry.value))
            .filter(|(name, _)| !STANDARD.iter().any(|spec| spec.name.as_bytes() == *name))
            .collect()
    }

    /// `device`'s `dev.conf.save`, as it reaches the flash.
    fn saved<S: declare::Board>(device: &mut Harness<S>) -> Entries {
        device.ask("dev.conf.save", &[]);
        let Some((_, Deferred::Flash(work))) = device.deferred.take() else {
            panic!("a save reaches the flash");
        };
        let Ok(FlashOp::ConfSave(image)) = device.device.op(work, Reply::new()) else {
            panic!("a save carries the image");
        };
        image
    }

    /// `flash` with `saved` merged in, as the flash stores a save.
    fn merged(mut flash: Entries, saved: &[u8]) -> Entries {
        conf::merge(&mut flash, saved).unwrap();
        flash
    }

    /// An image in the stored format, each entry its name's and its value's lengths, the name,
    /// then the bytes its RPC replies, restores, and a save writes the same bytes back.
    #[test]
    fn an_image_in_the_stored_format_restores_and_saves_back_byte_for_byte() {
        let flash = [
            &[11, 4][..],
            b"board.first",
            &9u32.to_le_bytes(),
            &[11, 4],
            b"board.count",
            &21u32.to_le_bytes(),
            &[12, 4],
            b"board.second",
            &3u32.to_le_bytes(),
        ]
        .concat();
        let mut device = harness();
        device.drive(Input::Loaded(POWERED, Ok(&flash)), BOOT);
        let restored = (LogLevel::INFO, "restored the saved configuration");
        assert_eq!(device.logged, [restored]);
        let asker = &device.lanes.to;
        assert_eq!(
            asker.announced().len(),
            asker.0.len(),
            "nothing is answered"
        );
        let read = ["board.first", "board.count", "board.second"]
            .map(|name| device.ask(name, &[]).value().to_vec());
        assert_eq!(
            read,
            [9u32, 21, 3].map(|value| value.to_le_bytes().to_vec())
        );
        device.ask("board.second", &[0; 4]);
        device.ask("board.second", &3u32.to_le_bytes());
        let flash_after = merged(Entries::from_slice(&flash).unwrap(), &saved(&mut device));
        assert_eq!(stored(&flash_after), stored(&flash));
        let (kept, moved) = flash.split_at(34);
        assert!(flash_after.starts_with(kept) && flash_after.ends_with(moved));
    }

    /// A store unreadable restores the compiled defaults.
    #[test]
    fn a_store_unreadable_restores_defaults() {
        let mut image = image(&[("board.first", &9u32.to_le_bytes()[..])]);
        image.push(3).unwrap();
        let mut device = harness();
        device.drive(Input::Loaded(POWERED, Ok(&image)), BOOT);
        assert_eq!(device.ask("board.first", &[]).value(), &7u32.to_le_bytes());
    }

    /// A stored value a setting refuses leaves the load error, and every
    /// other stored value is still in force.
    #[test]
    fn a_configuration_that_does_not_load_is_still_applied_as_far_as_it_goes() {
        let mut device = harness();
        let refused = [&[11u8, 1][..], b"board.second", &[3]].concat();
        device.drive(
            Input::Loaded(
                Load::Asked(Some(Pending::local(RpcRequestId::new(7)))),
                Ok(&refused),
            ),
            BOOT,
        );
        assert_eq!(device.lanes.to.error(), RpcError::Load);
        assert_eq!(
            device.logged,
            [(
                LogLevel::WARNING,
                "some saved settings could not be restored"
            )]
        );
    }

    /// The machinery of a suite whose steps are picked from the state the last one left.
    pub(crate) mod steps {
        use core::fmt::Debug;
        use core::hash::{Hash, Hasher};
        use proptest::prelude::*;
        use proptest::strategy::ValueTree;
        use proptest::test_runner::TestRunner;
        use std::hash::DefaultHasher;

        /// The numbers that pick a step, the first by weight.
        pub(crate) type Choice = [u16; 4];

        /// The states at which a law is at risk, each with whether a step reached it.
        pub(crate) type Targets<const N: usize> = [(&'static str, bool); N];

        /// The choices of a run of fewer than `most` steps.
        pub(crate) fn choices(most: usize) -> impl Strategy<Value = Vec<Choice>> {
            prop::collection::vec(any::<Choice>(), 1..most)
        }

        /// The weight of a step that is `weight` times as likely `when` the state is near its target.
        pub(crate) fn near(when: bool, weight: usize) -> usize {
            if when {
                weight
            } else {
                1
            }
        }

        /// The one of `steps` that `choice` picks, each as likely as its weight, and the same one
        /// wherever the weights that differ are not its own nor of one that would win, so a run
        /// that loses a step keeps most of those after it.
        pub(crate) fn weighted<S: Clone>(steps: &[(usize, S)], choice: u16) -> S {
            let score = |&(at, (weight, _)): &(usize, &(usize, S))| {
                let mut hasher = DefaultHasher::new();
                (choice, at).hash(&mut hasher);
                (hasher.finish() as f64 / u64::MAX as f64).ln() / *weight as f64
            };
            let scored = steps.iter().enumerate();
            let best = scored.max_by(|one, other| score(one).total_cmp(&score(other)));
            best.expect("a step to pick").1 .1.clone()
        }

        /// The steps a run took, printed if it fails.
        pub(crate) struct Taken<S: Debug>(pub(crate) Vec<S>);

        impl<S: Debug> Drop for Taken<S> {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    std::eprintln!("the run failed at the last of {:#?}", self.0);
                }
            }
        }

        /// How many of 200 fixed runs of fewer than `most` steps reach each target of `run`.
        pub(crate) fn reached<const N: usize>(
            most: usize,
            run: impl Fn(Vec<Choice>) -> Vec<Targets<N>>,
        ) -> [(&'static str, usize); N] {
            let mut runner = TestRunner::deterministic();
            let mut drawn = || choices(most).new_tree(&mut runner).unwrap().current();
            let runs: Vec<_> = (0..200).map(|_| run(drawn())).collect();
            core::array::from_fn(|at| {
                let reaches = |run: &&Vec<Targets<N>>| run.iter().any(|step| step[at].1);
                (runs[0][0][at].0, runs.iter().filter(reaches).count())
            })
        }
    }

    /// A device and its streams on a [`Sim`](crate::sim::Sim), alone or as the hub of children,
    /// read by hosts on its ports that each merge its lanes in an order of their own.
    mod contract {
        use super::*;
        use crate::data::Timeref;
        use crate::sim::{self, Link, Sim};
        use crate::{egress, hub};
        use proptest::prelude::*;
        use std::collections::VecDeque;
        use steps::{choices, near, reached, weighted, Choice, Taken, Targets};
        use twinleaf_proto::contract::{self, Observed, Sender};
        use twinleaf_proto::data::{Metadata, SegmentFlags};
        use twinleaf_proto::sync::Epoch;
        use twinleaf_proto::DeviceRoute;

        const RATE: u32 = 10;
        const SECOND: u64 = 1_000_000_000;

        impl sim::Board<4> for Board {
            fn streams(&self) -> Vec<DataStream<4>> {
                streams().into()
            }
        }

        /// What a host asks or a platform does next. A port is a host's, and a device is the hub at
        /// `/` or the child at its index.
        #[derive(Debug, Clone)]
        enum Step {
            /// A device's every stream takes this many samples, a period apart.
            Sample(usize, u32),
            /// A device's every stream loses this many samples.
            Skip(usize, u32),
            /// A host asks a device this RPC with these argument bytes, writing it onto its link
            /// with every request it kept.
            Ask(usize, usize, &'static str, Vec<u8>),
            /// A host asks a device this RPC with these argument bytes, and keeps it to write later.
            Send(usize, usize, &'static str, Vec<u8>),
            /// A host writes the request it has kept longest onto its link.
            Deliver(usize),
            /// A host asks a device `board.count` this many times without reading, writing them
            /// onto its link at once.
            Flood(usize, usize, usize),
            /// A host asks a device for `dev.restart` this many times, one after another.
            Restarts(usize, usize, usize),
            /// A device's stream acquires with this decimation, enabled or not, from its next
            /// segment, at the rate its platform samples.
            Retune(usize, usize, u32, bool),
            /// A device's stream begins a new segment.
            Rollover(usize, usize),
            /// A device's time reference is replaced by one this many seconds ahead, or behind.
            Relabel(usize, i32),
            /// The clock moves this many nanoseconds on.
            Wait(u64),
            /// A host collects this many packets from its link.
            Read(usize, usize),
            /// The hub forwards this many packets from a child's link.
            Forward(usize, usize),
            /// A host lets its port go and opens it again.
            Reconnect(usize),
            /// A device boots again into its next session.
            Reboot(usize),
        }

        fn params(decimation: u32, enabled: bool) -> Params {
            Params {
                rate: NonZeroU32::new(RATE).unwrap(),
                decimation: NonZeroU32::new(decimation).unwrap(),
                enabled,
            }
        }

        /// Two streams, one sending a packet every four samples and one only when full.
        fn streams() -> [DataStream<4>; 2] {
            let stream = |id| {
                let filter = Box::leak(Box::new(Butterworth4::<1>::new()));
                DataStream::new(StreamId::new(id), &AUX, filter, params(1, true)).unwrap()
            };
            [stream(1).batched(16), stream(2)]
        }

        fn booted(session: u32, links: &[Link]) -> Sim<Board, 4> {
            let identity = identity().hardware("COMM-USB", "STM32G484xE", &[0xAB; 12], 8);
            let mut sim = Sim::new(
                identity,
                SessionId::new(session),
                table(Board::new()),
                Board::new,
                PASSWORD,
                BOOT,
                links.iter().copied(),
            );
            sim.reference = Timeref::new(Epoch::UNIX, 0, SessionId::new(1), "REF");
            sim
        }

        /// One host on a port of the hub: what it heard and asked in the order it did, cut where
        /// it lost its link or fell behind, the requests it kept and those it wrote since the last
        /// cut, the first it asked since, the packets lost before what it heard last, and the
        /// samples the hub took since it read.
        #[derive(Default)]
        struct Host {
            heard: Vec<(Sender, Vec<u8>)>,
            cut: Vec<Vec<(Sender, Vec<u8>)>>,
            in_flight: VecDeque<(RpcRequestId, Vec<u8>)>,
            delivered: Vec<RpcRequestId>,
            first_id: u16,
            next_id: u16,
            since: u16,
            lost: u64,
            unread: u32,
        }

        impl Host {
            /// Starts a trace of its own, no request in flight or read.
            fn cut(&mut self) {
                self.cut.push(core::mem::take(&mut self.heard));
                self.in_flight.clear();
                self.delivered.clear();
                self.since = self.next_id;
                self.unread = 0;
            }
        }

        /// The hub and its children, every host, the clock, the requests each child read for the
        /// hub's ports, when each child took the first row the hub has not forwarded, the gaps the
        /// hub forwarded where a child's port lost packets, and the steps taken.
        struct World {
            devices: Vec<Sim<Board, 4>>,
            links: Vec<Link>,
            hosts: Vec<Host>,
            askers: Vec<Vec<(RpcRequestId, usize)>>,
            rows: Vec<Option<u64>>,
            gaps: u64,
            now: u64,
            reference: u32,
            /// Whether every host reads all it can after each sample and step.
            eager: bool,
            taken: Taken<Step>,
        }

        impl World {
            /// A hub with `children`, booted with a host at the end of each of its `links`.
            fn new(children: usize, links: &[Link]) -> Self {
                let devices = (0..=children)
                    .map(|at| match at {
                        0 => booted(1, links),
                        child => booted(0x100 * child as u32, &[Link::Uart]),
                    })
                    .collect();
                let hosts = (0..links.len())
                    .map(|port| Host {
                        first_id: (port as u16) << 12,
                        next_id: (port as u16) << 12,
                        since: (port as u16) << 12,
                        ..Host::default()
                    })
                    .collect();
                Self {
                    devices,
                    links: links.to_vec(),
                    hosts,
                    askers: vec![Vec::new(); children + 1],
                    rows: vec![None; children + 1],
                    gaps: 0,
                    now: BOOT,
                    reference: 1,
                    eager: false,
                    taken: Taken(Vec::new()),
                }
            }

            /// One device and one host on `link`, every host reading eagerly.
            fn alone(link: Link) -> Self {
                Self {
                    eager: true,
                    ..Self::new(0, &[link])
                }
            }

            fn take(&mut self, step: &Step) {
                let hosts = self.hosts.len();
                match *step {
                    Step::Sample(at, count) => (0..count).for_each(|_| {
                        self.now += SECOND / u64::from(RATE);
                        self.tick();
                        let device = &mut self.devices[at];
                        (0..2).for_each(|stream| device.push(stream, &1.0f32.to_le_bytes()));
                        match (device.started(), at) {
                            (None, _) => {}
                            (Some(_), 0) => self.hosts.iter_mut().for_each(|host| host.unread += 1),
                            (Some(_), child) => _ = self.rows[child].get_or_insert(self.now),
                        }
                        self.run();
                        if self.eager {
                            (0..hosts).for_each(|port| self.drain(port));
                        }
                    }),
                    Step::Skip(at, count) => {
                        self.now += u64::from(count) * SECOND / u64::from(RATE);
                        let device = &mut self.devices[at];
                        (0..2).for_each(|stream| device.skip(stream, count));
                    }
                    Step::Ask(port, at, name, ref args) => {
                        self.send(port, at, name, args);
                        while self.deliver(port) {}
                    }
                    Step::Send(port, at, name, ref args) => self.send(port, at, name, args),
                    Step::Deliver(port) => {
                        self.deliver(port);
                    }
                    Step::Flood(port, at, count) => {
                        (0..count).for_each(|_| self.send(port, at, "board.count", &[]));
                        while self.deliver(port) {}
                    }
                    Step::Restarts(port, at, count) => (0..count)
                        .for_each(|_| self.take(&Step::Ask(port, at, "dev.restart", Vec::new()))),
                    Step::Retune(at, stream, decimation, enabled) => {
                        self.devices[at].retune(stream, params(decimation, enabled))
                    }
                    Step::Rollover(at, stream) => self.devices[at].rollover(stream),
                    Step::Relabel(at, shift) => {
                        self.reference += 1;
                        let session = SessionId::new(self.reference);
                        let reference = self.devices[at].reference.as_mut().unwrap();
                        reference.start_time = reference.start_time.wrapping_add_signed(shift);
                        reference.session = session;
                    }
                    Step::Wait(ns) => {
                        self.now += ns;
                        self.tick();
                    }
                    Step::Read(port, count) => (0..count).for_each(|_| {
                        self.read(port);
                    }),
                    Step::Forward(0, _) => {}
                    Step::Forward(child, count) => (0..count).for_each(|_| {
                        self.forward(child);
                    }),
                    Step::Reconnect(port) => self.reconnect(port),
                    Step::Reboot(at) => self.reboot(at),
                }
                self.run();
                if self.eager {
                    (0..hosts).for_each(|port| self.drain(port));
                }
            }

            fn tick(&mut self) {
                let now = self.now;
                self.devices.iter_mut().for_each(|device| device.tick(now));
            }

            /// A device boots again into its next session: the hub's hosts lose their traces and
            /// its TCP hosts their links, which they open again, the hub every request it passed
            /// on, and a child's unanswered requests are excused and their credits given back.
            fn reboot(&mut self, at: usize) {
                self.rows[at] = None;
                let device = &mut self.devices[at];
                let session = SessionId::new(device.device().session.value().wrapping_add(1));
                device.reboot(session, Restart::Power, self.now);
                match at {
                    0 => {
                        self.askers.iter_mut().for_each(Vec::clear);
                        self.hosts.iter_mut().for_each(Host::cut);
                        (0..self.hosts.len()).for_each(|port| {
                            if self.links[port] == Link::Tcp {
                                self.devices[0].connect(port, self.now);
                            }
                            self.hosts[port].lost = self.lost(port);
                        });
                    }
                    child => self.askers[child].drain(..).for_each(|(id, port)| {
                        self.devices[0].refund(port);
                        self.hosts[port].delivered.retain(|&read| read != id);
                    }),
                }
            }

            /// The packets a host's port lost before it, its own and the gaps the hub forwarded.
            fn lost(&self, port: usize) -> u64 {
                self.devices[0].lost(port) + self.gaps
            }

            /// A host's request to a device, put in flight.
            fn send(&mut self, port: usize, at: usize, name: &str, args: &[u8]) {
                let host = &mut self.hosts[port];
                let mut buf = [0u8; Packet::MAX_SIZE];
                let method = Method::ByName(name.as_bytes());
                let id = RpcRequestId::new(host.next_id);
                host.next_id = host.next_id.wrapping_add(1);
                let mut len = rpc::write_request(&mut buf, id, method, args).unwrap();
                if at > 0 {
                    len = route::push_hop(&mut buf, at as u8).unwrap();
                }
                host.heard.push((Sender::Host, buf[..len].to_vec()));
                host.in_flight.push_back((id, buf[..len].to_vec()));
            }

            /// The request a host has kept longest goes onto its port's link; whether it kept one.
            fn deliver(&mut self, port: usize) -> bool {
                let Some((id, request)) = self.hosts[port].in_flight.pop_front() else {
                    return false;
                };
                self.devices[0].send(port, &request);
                self.hosts[port].delivered.push(id);
                true
            }

            /// Every device runs until it waits on its links, the hub's switch handing each child
            /// what a host sent it through the child's hop, and a call no entry answers is refused.
            fn run(&mut self) {
                loop {
                    let now = self.now;
                    self.devices.iter_mut().for_each(|device| {
                        while let Some(call) = device.run(now) {
                            device.answer(&call, Err(RpcError::NotFound));
                        }
                    });
                    let routed: Vec<_> = core::iter::from_fn(|| self.devices[0].routed()).collect();
                    if routed.is_empty() {
                        return;
                    }
                    routed.into_iter().for_each(|(port, mut packet)| {
                        let (view, _) = PacketView::parse_prefix(&packet).expect("a routed packet");
                        let request = match hub::asked(&view) {
                            hub::Asked::Request(_, request) => request,
                            hub::Asked::Nothing | hub::Asked::Malformed(_) => {
                                unreachable!("a host here routes only requests that parse")
                            }
                        };
                        let (hop, len) =
                            route::pop_hop(&mut packet).expect("a routed packet's hop");
                        packet.truncate(len);
                        let child = usize::from(hop);
                        self.askers[child].push((request, port));
                        self.devices[child].send(0, &packet);
                    });
                }
            }

            /// The hub forwards the next packet on a child's link, wearing the child's hop, a reply
            /// to the port that asked; whether there was one.
            fn forward(&mut self, child: usize) -> bool {
                self.run();
                self.rows[child] = None;
                let lost = self.devices[child].lost(0);
                let packet = self.devices[child].collect(0);
                self.gaps += u64::from(self.devices[child].lost(0) != lost);
                let Some(mut packet) = packet else {
                    return false;
                };
                let asking = answered(&packet).and_then(|id| {
                    let askers = &mut self.askers[child];
                    let at = askers.iter().position(|&(asked, _)| asked == id)?;
                    Some(askers.remove(at).1)
                });
                packet.resize(Packet::MAX_SIZE, 0);
                let len = route::push_hop(&mut packet, child as u8).unwrap();
                self.devices[0].forward(&packet[..len], asking);
                true
            }

            /// A host collects the next packet on its link, reconnecting instead when a packet
            /// before it was lost; whether there was one.
            fn read(&mut self, port: usize) -> bool {
                self.run();
                let Some(packet) = self.devices[0].collect(port) else {
                    return false;
                };
                self.hosts[port].unread = 0;
                match self.lost(port) == self.hosts[port].lost {
                    true => self.hosts[port].heard.push((Sender::Device, packet)),
                    false => self.reconnect(port),
                }
                true
            }

            /// A host collects everything its link brings.
            fn drain(&mut self, port: usize) {
                while self.read(port) {}
            }

            /// A host lets its port go and opens it again, starting a trace of its own.
            fn reconnect(&mut self, port: usize) {
                self.hosts[port].cut();
                let hub = &mut self.devices[0];
                hub.disconnect(port, self.now);
                hub.connect(port, self.now);
                self.hosts[port].lost = self.lost(port);
            }

            /// The clock moves on a period at a time until the hub's acquisition has started.
            fn started(&mut self) {
                while self.devices[0].started().is_none() {
                    self.take(&Step::Wait(SECOND / u64::from(RATE)));
                }
            }

            /// The hub forwards all its children send, and every host collects all it is sent.
            fn settle(&mut self) {
                loop {
                    let forwarded = (1..self.devices.len())
                        .filter(|&child| self.forward(child))
                        .count();
                    let read = (0..self.hosts.len())
                        .filter(|&port| self.read(port))
                        .count();
                    if forwarded + read == 0 {
                        return;
                    }
                }
            }

            /// Every host writes each request it kept, and all settles.
            fn finish(&mut self) {
                (0..self.hosts.len()).for_each(|port| while self.deliver(port) {});
                let heard = |world: &Self| world.hosts.iter().map(|host| host.heard.len()).sum();
                self.settle();
                while {
                    let before: usize = heard(self);
                    (0..2).for_each(|_| {
                        self.take(&Step::Wait(1));
                        self.settle();
                    });
                    heard(self) != before || self.devices.iter().any(Sim::busy)
                } {}
            }

            /// Every packet the first host heard, as views.
            fn views(&self) -> Vec<PacketView<'_>> {
                self.hosts[0]
                    .heard
                    .iter()
                    .map(|(_, packet)| PacketView::parse_prefix(packet).unwrap().0)
                    .collect()
            }

            /// The segment records of `stream` the first host heard, in order.
            fn records(&self, stream: u8) -> Vec<(u8, SegmentFlags)> {
                self.views()
                    .into_iter()
                    .filter_map(|view| match Metadata::parse(view.payload) {
                        Some((Metadata::Segment(record), _))
                            if view.header.ptype == PacketType::METADATA =>
                        {
                            Some(record)
                        }
                        Some(_) | None => None,
                    })
                    .filter(|record| record.stream_id.value() == stream)
                    .map(|record| (record.segment_id.value(), record.flags))
                    .collect()
            }

            /// What breaks the contract in any trace a host heard.
            fn broken(&mut self) -> Vec<contract::Violation> {
                self.settle();
                self.hosts
                    .iter()
                    .flat_map(|host| host.cut.iter().chain([&host.heard]))
                    .flat_map(|heard| contract::check(&observed(heard)))
                    .collect()
            }

            /// Each host hears at most one answer to a request, only to requests it sent, from the
            /// hub in its last trace only to those it asked there, and one to each it wrote there
            /// that no reboot excused.
            fn answers_each_request_once(&mut self) {
                self.finish();
                self.hosts.iter().for_each(|host| {
                    let ids = |heard: &[(Sender, Vec<u8>)]| {
                        heard
                            .iter()
                            .filter_map(|(_, packet)| answered(packet))
                            .collect::<Vec<_>>()
                    };
                    let all = host
                        .cut
                        .iter()
                        .chain([&host.heard])
                        .flat_map(|heard| ids(heard))
                        .collect::<Vec<_>>();
                    let sent =
                        |id: &RpcRequestId| (host.first_id..host.next_id).contains(&id.value());
                    assert!(
                        all.iter().all(sent),
                        "an answer to a request not sent: {all:?}"
                    );
                    let mut unique = all.clone();
                    unique.sort();
                    unique.dedup();
                    assert_eq!(unique.len(), all.len(), "a request answered twice: {all:?}");
                    let last = ids(&host.heard);
                    let earlier: Vec<_> = (host.heard.iter())
                        .filter(|(_, packet)| {
                            PacketView::parse_prefix(packet)
                                .unwrap()
                                .0
                                .routing
                                .is_empty()
                        })
                        .filter_map(|(_, packet)| answered(packet))
                        .filter(|id| id.value() < host.since)
                        .collect();
                    assert_eq!(
                        earlier,
                        [],
                        "the hub answered a request asked before the trace"
                    );
                    assert!(
                        host.delivered.iter().all(|id| last.contains(id)),
                        "a request written but not answered: {:?} of {last:?}",
                        host.delivered
                    );
                });
            }

            /// Every trace keeps the contract.
            fn keeps(&mut self) {
                assert_eq!(self.broken(), []);
            }

            /// The step `choice` picks, drawn toward the states at which a law is at risk that the
            /// port and the device it names are near, and those states, each with whether the step is
            /// taken there: three that hosts keeping up reach, then those that hosts falling behind do.
            fn pick(&self, [which, port, at, much]: Choice) -> (Step, Targets<9>) {
                let port = usize::from(port) % self.hosts.len();
                let at = usize::from(at) % self.devices.len();
                let (host, device) = (&self.hosts[port], &self.devices[at]);
                let on = device.started().is_some();
                let next = |stream: &DataStream<4>| {
                    let mut ring = (0..4).filter_map(|id| stream.segment(id));
                    ring.any(|segment| segment.flags == SegmentFlags::default())
                };
                let switching = on && device.streams.iter().any(next);
                let staged = device.streams.iter().any(|stream| stream.staged() > 0);
                let moved = device.device().settings().first.state.get::<u32>(0) != 7;
                let waited = self.rows[at].map(|since| self.now - since);
                let ripe = waited >= Some(HEARTBEAT_INTERVAL);
                let full = host.unread >= samples(egress::SOCKET_BYTES);
                let behind = self.hosts.iter().any(|host| host.unread > 0);

                let lazy = |when: bool, weight| near(!self.eager && when, weight);
                let below = |most: usize| usize::from(much) % most;
                let count = 1 + below(30);
                let control = ["dev.start", "dev.stop", "dev.restart"][below(3)];
                let read = ["board.first", "board.count", "board.live"][below(3)];
                let ask = |name| Step::Ask(port, at, name, Vec::new());
                let send = |name| Step::Send(port, at, name, Vec::new());
                let value = u32::from(much).to_le_bytes().to_vec();
                let (stream, decimation) = (below(2), 1 + below(6) as u32 / 2);
                let flood = sim::DEPTH / 2 + below(2 * sim::DEPTH);
                let lap = samples(egress::DATA_FLOOR) + count as u32;
                let steps = [
                    (near(!on, 4), ask(control)),
                    (2, send(control)),
                    (near(switching, 8), ask("dev.stop")),
                    (near(moved, 4), send(read)),
                    (4, Step::Ask(port, at, "board.first", value)),
                    (near(!host.in_flight.is_empty(), 6), Step::Deliver(port)),
                    (lazy(full, 8), Step::Flood(port, at, flood)),
                    (8, Step::Sample(at, count as u32)),
                    (near(switching && staged, 16), Step::Skip(at, count as u32)),
                    (
                        near(on, 3),
                        Step::Retune(at, stream, decimation, below(12) < 6),
                    ),
                    (near(on, 2), Step::Rollover(at, stream)),
                    (1, Step::Relabel(at, below(11) as i32 - 5)),
                    (1, Step::Restarts(port, at, 2 + below(4))),
                    (2, Step::Wait(HEARTBEAT_INTERVAL / 32768 * u64::from(much))),
                    (near(!on, 8), Step::Wait(2 * SECOND)),
                    (lazy(behind, 4), Step::Sample(0, lap)),
                    (lazy(true, 6), Step::Read(port, count)),
                    (lazy(true, 6), Step::Forward(at, count)),
                    (
                        lazy(waited.is_some() && !ripe, 6),
                        Step::Wait(HEARTBEAT_INTERVAL),
                    ),
                    (lazy(ripe, 10), Step::Forward(at, count)),
                    (1, Step::Reconnect(port)),
                    (lazy(waited.is_some(), 10), Step::Reboot(at)),
                ];
                let step = weighted(&steps, which);
                let stops = matches!(step, Step::Ask(_, _, "dev.stop", _));
                let writes = matches!(step, Step::Ask(_, _, "board.first", _));
                let changes = matches!(
                    step,
                    Step::Retune(..) | Step::Rollover(..) | Step::Relabel(..)
                );
                let forwards = matches!(step, Step::Forward(..));
                let reboots = matches!(step, Step::Reboot(_));
                let lapped = host.unread > samples(egress::DATA_FLOOR);
                let spends = matches!(step, Step::Flood(_, _, count) if count > sim::DEPTH);
                let targets = [
                    (
                        "a gap with rows staged and a switch due",
                        matches!(step, Step::Skip(..)) && switching && staged,
                    ),
                    ("a stop with a switch due", stops && switching),
                    ("a reply to a value already announced", writes && moved),
                    ("a change while a host is behind", changes && on && behind),
                    (
                        "a child's heartbeat forwarded ahead of rows before it",
                        forwards && ripe,
                    ),
                    ("a reboot while a host is behind", reboots && behind),
                    (
                        "a child's reboot with its rows at the hub",
                        reboots && waited.is_some(),
                    ),
                    (
                        "a read after the data ring could have lapped it",
                        matches!(step, Step::Read(..)) && lapped,
                    ),
                    (
                        "requests past a port's credits on a full link",
                        spends && full,
                    ),
                ];
                (step, targets)
            }
        }

        /// The request `packet` answers, if it is an answer.
        fn answered(packet: &[u8]) -> Option<RpcRequestId> {
            let (view, _) = PacketView::parse_prefix(packet).ok()?;
            rpc::Answer::parse(view.header.ptype, view.payload).map(|answer| answer.req_id())
        }

        /// A host's trace, each packet on the route its hops name.
        fn observed(heard: &[(Sender, Vec<u8>)]) -> Vec<Observed<'_>> {
            heard
                .iter()
                .map(|(sender, packet)| {
                    let packet = PacketView::parse_prefix(packet).unwrap().0;
                    Observed {
                        arrival_ns: 0,
                        route: DeviceRoute::from_wire(packet.routing).unwrap(),
                        sender: *sender,
                        packet,
                    }
                })
                .collect()
        }

        /// The samples a hub takes that fill `bytes`, at the bytes its every-sample stream sends
        /// alone.
        fn samples(bytes: usize) -> u32 {
            (bytes / egress::stream_bytes(1, AUX.sample_size())) as u32
        }

        /// A hub with `children` and hosts on `ports` takes the steps `choices` pick, every host
        /// hearing the contract kept after each if they keep up, and in every trace once it
        /// settles; the targets each step reached.
        fn run(
            children: usize,
            ports: usize,
            eager: bool,
            choices: Vec<Choice>,
        ) -> Vec<Targets<9>> {
            let mut world = World::new(children, &vec![Link::Tcp; ports]);
            world.eager = eager;
            if eager {
                world.settle();
            }
            let reached = (choices.into_iter())
                .map(|choice| {
                    let (step, reached) = world.pick(choice);
                    world.taken.0.push(step.clone());
                    world.take(&step);
                    if eager {
                        world.keeps();
                    }
                    reached
                })
                .collect();
            world.answers_each_request_once();
            world.keeps();
            reached
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(1024))]

            /// Hosts that keep up hear the contract kept after every step.
            #[test]
            fn a_device_keeps_the_contract_with_hosts_that_keep_up(
                children in 0..3usize,
                ports in 1..4usize,
                choices in choices(60),
            ) {
                run(children, ports, true, choices);
            }

            /// Hosts that read when they choose, are lapped and reconnect hear it kept in every
            /// trace they hold.
            #[test]
            fn a_device_keeps_the_contract_with_hosts_that_fall_behind(
                children in 0..3usize,
                ports in 1..4usize,
                choices in choices(60),
            ) {
                run(children, ports, false, choices);
            }
        }

        /// Each target is reached in a tenth of the runs or more, by the hosts that can reach it.
        #[test]
        fn every_target_is_reached() {
            let [keeping, falling] = [true, false].map(|eager| {
                reached(60, |choices| {
                    let [children, ports, ..] = choices[0].map(usize::from);
                    run(children % 3, 1 + ports % 3, eager, choices)
                })
            });
            let reached = [&keeping[..3], &falling[3..]].concat();
            assert!(
                reached.iter().all(|&(_, runs)| runs >= 20),
                "runs of 200 per target: {reached:?}"
            );
        }

        /// Two writes sent at once reach a child whose UART is busy with the first's announcement,
        /// so the second's announcement leaves ahead of the first's reply.
        #[test]
        fn a_child_announces_a_second_write_ahead_of_the_first_s_reply() {
            let mut world = World::new(1, &[Link::Tcp]);
            world.settle();
            [
                Step::Send(0, 1, "board.first", vec![1, 0, 0, 0]),
                Step::Ask(0, 1, "board.first", vec![2, 0, 0, 0]),
            ]
            .iter()
            .for_each(|step| {
                world.take(step);
                world.keeps();
            });
        }

        /// Two writes to a port whose host stalled long enough to queue more control than its link
        /// frees at once are both announced, behind that backlog, before the first one's reply.
        #[test]
        fn writes_to_a_full_link_are_announced_ahead_of_their_replies() {
            let mut world = World::new(0, &[Link::Tcp]);
            [
                Step::Read(0, 1),
                Step::Sample(0, 341),
                Step::Ask(0, 0, "board.first", vec![0; 4]),
                Step::Ask(0, 0, "board.first", vec![1, 0, 0, 0]),
            ]
            .iter()
            .for_each(|step| world.take(step));
            world.keeps();
        }

        /// A stalled host's read waits behind its full link while another host writes, and the
        /// write's announcement reaches the stalled host ahead of the read's reply.
        #[test]
        fn a_stalled_host_hears_another_host_s_write_before_its_read() {
            let mut world = World::new(0, &[Link::Tcp; 2]);
            world.settle();
            world.take(&Step::Ask(0, 0, "dev.start", Vec::new()));
            world.started();
            [
                Step::Sample(0, samples(egress::SOCKET_BYTES) + 10),
                Step::Read(1, 4096),
                Step::Ask(0, 0, "board.first", Vec::new()),
                Step::Read(0, 50),
                Step::Ask(1, 0, "board.first", vec![5, 0, 0, 0]),
            ]
            .iter()
            .for_each(|step| world.take(step));
            world.keeps();
        }

        /// A gap sends each stream's rows from before it ahead of any row after it, so a stream
        /// whose retune sends a row at once never runs ahead of one still filling a packet.
        #[test]
        fn a_gap_sends_every_stream_s_rows_before_it_first() {
            let mut world = World::new(0, &[Link::Tcp]);
            [
                Step::Sample(0, 24),
                Step::Ask(0, 0, "dev.restart", Vec::new()),
            ]
            .iter()
            .for_each(|step| world.take(step));
            world.started();
            [
                Step::Sample(0, 16),
                Step::Retune(0, 0, 1, false),
                Step::Skip(0, 3),
                Step::Sample(0, 1),
            ]
            .iter()
            .for_each(|step| world.take(step));
            assert_eq!(world.broken(), []);
        }

        /// A stop sends each stream's staged rows and then the record that closes its segment, and
        /// a restart's next segment says a start opened it, where a switch's does not.
        #[test]
        fn a_stop_closes_each_stream_after_its_last_row() {
            let mut world = World::alone(Link::Tcp);
            world.take(&Step::Ask(0, 0, "dev.start", Vec::new()));
            world.started();
            world.take(&Step::Sample(0, 15));
            world.take(&Step::Rollover(0, 1));
            world.take(&Step::Sample(0, 15));
            world.take(&Step::Ask(0, 0, "dev.restart", Vec::new()));
            world.started();
            world.take(&Step::Ask(0, 0, "dev.stop", Vec::new()));
            let open = SegmentFlags::VALID | SegmentFlags::ACTIVE;
            let start = open | SegmentFlags::START;
            let closed = SegmentFlags::VALID | SegmentFlags::START;
            let records = world.records(2);
            assert_eq!(records.first(), Some(&(0, start)));
            assert!(records.contains(&(1, open)), "a switch opened segment 1");
            assert!(
                records.contains(&(1, SegmentFlags::VALID)),
                "the restart closed it"
            );
            assert_eq!(records[records.len() - 2..], [(2, start), (2, closed)]);
            let views = world.views();
            let last = |stream: u8| {
                views
                    .iter()
                    .rposition(|view| view.header.ptype == PacketType::stream(stream).unwrap())
            };
            let closes = views
                .iter()
                .rposition(|view| view.header.ptype == PacketType::METADATA)
                .unwrap();
            assert!(
                last(2).is_some_and(|row| row < closes),
                "the rows went first"
            );
            world.keeps();
        }

        /// A segment that reaches the sample numbers a packet carries rolls over at its next
        /// whole second and keeps the contract across it.
        #[test]
        fn the_wire_limit_rollover_keeps_the_contract() {
            let mut world = World::alone(Link::Tcp);
            world.take(&Step::Ask(0, 0, "dev.start", Vec::new()));
            world.started();
            world.take(&Step::Sample(0, 5));
            world.take(&Step::Skip(0, 15_999_990));
            world.take(&Step::Sample(0, 30));
            let rows = world
                .views()
                .into_iter()
                .filter_map(|view| twinleaf_proto::data::Samples::parse(view.header, view.payload));
            assert!(
                rows.map(|row| row.segment_id.value()).any(|id| id == 1),
                "it rolled over"
            );
            world.keeps();
        }

        /// A time reference four seconds behind lands a stream's fifth segment on the first's id
        /// and start, which is lawful as the reference is another.
        #[test]
        fn a_reference_that_steps_back_keeps_the_contract() {
            let mut world = World::alone(Link::Tcp);
            world.take(&Step::Wait(5 * SECOND));
            world.take(&Step::Ask(0, 0, "dev.start", Vec::new()));
            world.started();
            world.take(&Step::Relabel(0, -4));
            (0..4).for_each(|_| {
                world.take(&Step::Rollover(0, 0));
                world.take(&Step::Sample(0, 10));
            });
            world.take(&Step::Sample(0, 10));
            world.keeps();
        }

        /// A device that reboots while no host connects opens its new session with its
        /// heartbeat and record, so the settings it numbers from one again follow them.
        #[test]
        fn a_reboot_no_host_connects_to_opens_its_session_with_its_heartbeat() {
            let mut world = World::alone(Link::Uart);
            world.take(&Step::Ask(0, 0, "dev.start", Vec::new()));
            world.take(&Step::Sample(0, 5));
            world.take(&Step::Ask(0, 0, "board.first", 8u32.to_le_bytes().to_vec()));
            world.take(&Step::Sample(0, 5));
            world.take(&Step::Reboot(0));
            world.take(&Step::Ask(0, 0, "board.first", 9u32.to_le_bytes().to_vec()));
            let after: Vec<PacketType> =
                world.views().iter().map(|view| view.header.ptype).collect();
            assert_eq!(
                after,
                [
                    PacketType::HEARTBEAT,
                    PacketType::METADATA,
                    PacketType::LOG,
                    PacketType::LOG,
                    PacketType::LOG,
                    PacketType::RPC_REQ,
                    PacketType::SETTING,
                    PacketType::RPC_REP
                ]
            );
            world.keeps();
        }

        /// The answers the first host heard after its `skip` first, each with the request it
        /// answers.
        fn answers(world: &World, skip: usize) -> Vec<(usize, RpcRequestId, Result<(), RpcError>)> {
            (world.hosts[0].heard.iter().enumerate())
                .filter_map(|(at, (_, packet))| {
                    let (view, _) = PacketView::parse_prefix(packet).ok()?;
                    let answer = match rpc::Answer::parse(view.header.ptype, view.payload)? {
                        rpc::Answer::Reply(_) => Ok(()),
                        rpc::Answer::Error(refused) => Err(refused.error()),
                    };
                    Some((at, answered(packet)?, answer))
                })
                .skip(skip)
                .collect()
        }

        /// Every save of a burst is answered, in the order asked, the saves a port holds waiting
        /// behind a write riding the next one.
        #[test]
        fn every_save_in_a_burst_is_answered_in_order_the_waiting_ones_riding_one_write() {
            for burst in [2usize, 8, 32] {
                let mut world = World::alone(Link::Tcp);
                (1..burst).for_each(|_| world.take(&Step::Send(0, 0, "dev.conf.save", Vec::new())));
                world.take(&Step::Ask(0, 0, "dev.conf.save", Vec::new()));
                world.answers_each_request_once();
                let answers = answers(&world, 0);
                let ids: Vec<_> = answers.iter().map(|&(_, id, _)| id).collect();
                assert!(ids.is_sorted(), "saves answered out of order: {ids:?}");
                assert!(answers.iter().all(|&(.., answer)| answer == Ok(())));
                assert_eq!(answers.len(), burst);
                let writes = world.devices[0].writes;
                assert!(
                    writes <= 2 * burst.div_ceil(sim::DEPTH),
                    "{writes} writes for {burst} saves"
                );
            }
        }

        /// Every stop of a burst is answered, one at a time in the order asked, the first after
        /// its segment's close.
        #[test]
        fn every_stop_in_a_burst_is_answered_in_order_the_first_after_its_segments_close() {
            for burst in [2usize, 8, 32] {
                let mut world = World::alone(Link::Tcp);
                world.take(&Step::Ask(0, 0, "dev.start", Vec::new()));
                world.started();
                (1..burst).for_each(|_| world.take(&Step::Send(0, 0, "dev.stop", Vec::new())));
                world.take(&Step::Ask(0, 0, "dev.stop", Vec::new()));
                world.answers_each_request_once();
                let answers = answers(&world, 1);
                let closes = (world.views().iter())
                    .rposition(|view| view.header.ptype == PacketType::METADATA)
                    .unwrap();
                let ids: Vec<_> = answers.iter().map(|&(_, id, _)| id).collect();
                assert!(ids.is_sorted(), "stops answered out of order: {ids:?}");
                assert!(answers.iter().all(|&(.., answer)| answer == Ok(())));
                assert_eq!(answers.len(), burst);
                assert!(
                    closes < answers[0].0,
                    "the stop answered before its segment closed"
                );
            }
        }

        /// Requests waiting when their port closes or the device reboots go unanswered, and the
        /// trace after hears only what it asked.
        #[test]
        fn requests_waiting_when_the_port_closes_or_the_device_reboots_go_unanswered() {
            for closing in [Step::Reconnect(0), Step::Reboot(0)] {
                let mut world = World::alone(Link::Tcp);
                (0..4).for_each(|_| world.take(&Step::Ask(0, 0, "dev.conf.save", Vec::new())));
                world.take(&closing);
                let first = world.hosts[0].next_id;
                world.take(&Step::Ask(0, 0, "dev.conf.save", Vec::new()));
                world.answers_each_request_once();
                let ids: Vec<_> = answers(&world, 0).iter().map(|&(_, id, _)| id).collect();
                assert_eq!(ids, [RpcRequestId::new(first)]);
                world.keeps();
            }
        }

        /// A device's `sync.status` is the time status its synchronizer last stated.
        #[test]
        fn sync_status_reads_what_the_synchronizer_stated() {
            let mut world = World::alone(Link::Tcp);
            world.take(&Step::Wait(5 * SECOND));
            world.take(&Step::Ask(0, 0, "sync.status", Vec::new()));
            let views = world.views();
            let replied = views.last().unwrap();
            assert_eq!(
                rpc::Reply::parse(replied.payload).map(|reply| reply.value),
                Some(&[crate::sync::TimeStatus::Locked.code()][..])
            );
        }
    }
}
