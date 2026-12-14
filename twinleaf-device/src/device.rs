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
use twinleaf_proto::log::{LogLevel, LogMessage, MAX_MESSAGE_SIZE};
use twinleaf_proto::packet::{Packet, PacketType, PacketView, WriteError};
use twinleaf_proto::route;
use twinleaf_proto::rpc::{self, Method, Request, RpcError};
use twinleaf_proto::settings::Setting as Announcement;
use twinleaf_proto::{RpcRequestId, SessionId};

use crate::data::metadata::{self, Streams};
use crate::declare::{entry, update, Board, Found, Has, Place, Reached};
use crate::rpc::{self as table, put, read, Access, Kind, Reply, RpcSpec, Std, STANDARD};
use crate::rpc::{describe, finite, hash_with, GroupFacts, Relation};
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
    /// The stored configuration, with the `dev.conf.load` waiting for it, or
    /// `None` for the restore a boot does unasked.
    Loaded(Option<Pending<'p>>, Result<&'p [u8], RpcError>),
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
    /// What the platform's own logging is gated on from here on.
    pub loglevel: LogLevel,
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

/// Where every board keeps its [`Standard`] settings among its plans, which a save stores whole.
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
    /// The password a boot starts from.
    booted_password: Text<PASSWORD_MAX>,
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
    /// The persistent entries a host or task moved since boot.
    stores: Moved,
    /// What the platform last published for `sync.status`.
    time_status: u8,
    /// `sync.status`, moved to what the platform published at each refresh.
    sync_status: u8,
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
            booted_password: Text::from(password),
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
        };
        device.open(now_ns, streams, lanes);
        let mut nowhere = ();
        let mut quiet = device.announcer(&mut nowhere);
        update(&mut device.settings, &mut Pass::new(Ask::Take, &mut quiet));
        device
    }

    /// Restores lifetime powered-on hours without changing the current boot clock.
    pub fn restore_lifetime(&mut self, hours: u32) {
        self.lifetime_hours = hours;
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
        describe(self.table, self.privileged, &groups, sink);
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

    /// Tell a host that has just connected everything it needs: a heartbeat,
    /// and every metadata record.
    pub fn connected(
        &mut self,
        streams: &(impl Streams + ?Sized),
        now_ns: u64,
        out: &mut impl Sink,
    ) {
        self.beat(now_ns, out);
        let record = self.record(streams);
        let mut sweep = metadata::Sweep::new();
        while let Some((item, last)) = sweep.step(record, streams) {
            let flags = match last {
                true => MetadataFlags::UPDATE | MetadataFlags::LAST,
                false => MetadataFlags::UPDATE,
            };
            send(out, &[], |buf| item.write(flags, buf));
            if last {
                return;
            }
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
            loglevel: self.loglevel(),
            log: None,
        };
        match input {
            Input::Loaded(pending, image) => {
                let mut lane = announcements(&mut *lanes);
                let mut commit = self.begin(now_ns, &mut lane);
                commit.owes = false;
                let (outcome, repaired) = self.restore(image, &mut commit);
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
                let mut commit = self.begin(now_ns, &mut lane);
                let answered = self.request(streams, packet, now_ns, &mut commit, &mut actions);
                self.end(&mut commit, now_ns);
                if actions.reboot {
                    let why = "rebooting at a host's request";
                    self.log(LogLevel::WARNING, 0, why, &mut events(&mut *lanes));
                }
                if let Some((pending, reply, result)) = answered {
                    answer(pending, result.map(|()| reply.as_slice()), &mut to(lanes));
                }
            }
            Input::Packet(_) => {}
        }
        actions.loglevel = self.loglevel();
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
        let since_boot_ns = now_ns.saturating_sub(self.booted_ns);
        let hw_rev = self.identity.hw_rev.map(u16::to_le_bytes);
        let mut reply = Reply::new();
        let result = match Std::at(index) {
            None | Some(Std::Loglevel | Std::Autostart | Std::SyncDelay | Std::BroadcastPeriod) => {
                return match self.entry(index, args, &mut reply, commit) {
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
        self.pass(Ask::Take, commit);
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
        let mut reached = None;
        let place = self.place(at)?;
        entry(&mut self.settings, place, &mut |_, found| {
            reached = Some(match (found, args) {
                (Found::Field(parts, field), _) => parts.reach(field, args, staged),
                (Found::Value(_), []) => Ok(Reached::Read),
                (Found::Value(_), _) => Err(RpcError::ReadOnly),
            })
        });
        reached
    }

    /// The entry that owns `request` when that entry is true: the device moves it then, and
    /// refuses a host's write.
    fn owner(&mut self, request: &str) -> Option<&'static str> {
        let relation = self
            .table
            .iter()
            .find(|spec| spec.name == request)
            .map_or(Relation::None, |spec| spec.facts.relation);
        let owner = match relation {
            Relation::OwnedBy(owner) => owner,
            Relation::None
            | Relation::ViewOf(_)
            | Relation::UpperLimitOf(_)
            | Relation::LowerLimitOf(_) => return None,
        };
        let at = self.table.iter().position(|spec| spec.name == owner)?;
        let mut value = Reply::new();
        let _ = self.value(at, &mut value);
        (value == [1]).then_some(owner)
    }

    /// Answer the board's entry at table position `at` in `commit`. `None` is a position it does not
    /// reach. A write a group refuses moves nothing, and a write to a request its owner holds is
    /// refused naming the owner, if the session hears it.
    fn entry(
        &mut self,
        at: usize,
        args: &[u8],
        out: &mut Reply,
        commit: &mut Announcer<'_>,
    ) -> Option<Result<(), Refusal>> {
        let mut staged = Reply::new();
        let (ask, request) = match self.reach(at, args, &mut staged)? {
            Err(error) => return Some(Err(error.into())),
            Ok(Reached::Read) => {
                let read = self.value(at, out);
                return Some(read.map_err(Refusal::from));
            }
            Ok(Reached::Written(request)) => (Ask::Write(request, &staged), Some(request)),
            Ok(Reached::Run(action, request)) => (Ask::Run(action), request),
        };
        if let Some(owner) = request.and_then(|request| self.owner(request)) {
            let why = named(self.table, self.privileged, owner);
            return Some(Err(Refusal::new(RpcError::ReadOnly, why)));
        }
        let committed = self.pass(ask, commit).blocked.map_or(Ok(()), Err);
        let read = match ask {
            Ask::Write(..) => self.value(at, out),
            Ask::Run(_) | Ask::Take | Ask::Restore(_) => Ok(()),
        };
        Some(committed.and(read.map_err(Refusal::from)))
    }

    /// What `dev.conf.save` hands the flash to merge into what it stores: the password if it moved,
    /// the standard settings, and every persistent request of each group a host or task moved an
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
            let every = at == usize::from(STANDARD_PLAN);
            plan(&mut self.settings)
                .parts()
                .save(every, stored, &mut image)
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

    /// Give every setting the value `image` stores under its name in `commit`, a group whose plan
    /// refuses it back at its defaults, saying why.
    fn restore(
        &mut self,
        image: Result<&[u8], RpcError>,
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
        let pass = self.pass(Ask::Restore(stored), commit);
        (read.and(password).and(pass.outcome), pass.repaired)
    }

    /// Send `message` as a LOG packet, unless `level` is beneath the
    /// threshold `dev.loglevel` holds. A message too long for one packet is
    /// truncated at a character boundary.
    pub fn log(&self, level: LogLevel, data: u32, message: &str, out: &mut impl Sink) {
        if level.value() > self.settings.standard().loglevel() {
            return;
        }
        let end = (0..=message.len().min(MAX_MESSAGE_SIZE))
            .rev()
            .find(|&end| message.is_char_boundary(end))
            .expect("zero is a character boundary");
        let entry = LogMessage {
            level,
            data,
            message: &message.as_bytes()[..end],
        };
        send(out, &[], |buf| entry.write(buf));
    }

    /// Power-cycle: a new session, and the heartbeat, log threshold,
    /// `settings.version`, and uptime a boot starts from, opened as [`Device::new`] opens one.
    pub fn reboot(
        &mut self,
        session: SessionId,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
        lanes: &mut (impl Lanes + ?Sized),
    ) {
        self.session = session;
        self.booted_ns = now_ns;
        self.password = self.booted_password;
        *Has::<Standard>::get(&mut self.settings) = Standard::new();
        self.privileged = false;
        self.settings_version = 0;
        self.dirty_since = None;
        self.stores = [0; TABLE_MAX / 32];
        self.open(now_ns, streams, lanes);
    }

    /// Open the session on control, a heartbeat ahead of the device record, and start the
    /// carousel's pass over.
    fn open(
        &mut self,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
        lanes: &mut (impl Lanes + ?Sized),
    ) {
        let mut control = announcements(lanes);
        self.beat(now_ns, &mut control);
        send(&mut control, &[], |buf| {
            Metadata::Device(self.record(streams)).write(MetadataFlags::UPDATE, buf)
        });
        self.carousel =
            metadata::Carousel::new(now_ns, self.pass_ns(), self.record(streams), streams);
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

    /// When [`Device::tick`] next has something to send or save.
    pub fn deadline(&self) -> u64 {
        let save = self
            .dirty_since
            .map_or(u64::MAX, |at| at + AUTOSAVE_INTERVAL);
        self.next_beat
            .min(save)
            .min(self.carousel.deadline(self.pass_ns()))
    }

    /// Bring the reports up to date in a commit of their own, announcing into `out` what moved.
    pub(crate) fn refresh(&mut self, now_ns: u64, out: &mut dyn Sink) {
        let mut commit = self.begin(now_ns, out);
        self.end(&mut commit, now_ns);
    }

    /// Begin a commit at `now_ns` whose announcements go to `out`, with the device's own reports,
    /// the settings' and what each task signalled brought up to date.
    fn begin<'a>(&mut self, now_ns: u64, out: &'a mut dyn Sink) -> Announcer<'a> {
        let hours = u32::try_from(now_ns.saturating_sub(self.booted_ns) / NANOS_PER_HOUR)
            .unwrap_or(u32::MAX)
            .saturating_add(self.lifetime_hours);
        let mut commit = self.announcer(out);
        if core::mem::replace(&mut self.lifetime, hours) != hours {
            flag(&mut commit.dirty, Std::Lifetime as usize);
        }
        if core::mem::replace(&mut self.sync_status, self.time_status) != self.time_status {
            flag(&mut commit.dirty, Std::SyncStatus as usize);
        }
        (S::READOUTS.iter())
            .for_each(|at| at(&mut self.settings).refresh(&mut |name| commit.mark(name)));
        let taken = self.pass(Ask::Take, &mut commit).blocked;
        if let Some(Refusal { why, .. }) = taken {
            commit.log(LogLevel::WARNING, why);
        }
        commit
    }

    /// A commit whose announcements and logs go to `events`, owing a save of what moves.
    fn announcer<'a>(&self, events: &'a mut dyn Sink) -> Announcer<'a> {
        Announcer {
            dirty: Moved::default(),
            table: self.table,
            unlocked: self.privileged,
            was: self.privileged,
            events,
            owes: true,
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

/// `name` as a session, `unlocked` or not, reads it: [`PRIVILEGED`] for a privileged entry of
/// `table`, locked.
fn named(table: &[RpcSpec], unlocked: bool, name: &'static str) -> Reason {
    let privileged = table
        .iter()
        .any(|spec| spec.name == name && spec.access.is_privileged());
    match unlocked || !privileged {
        true => name.into(),
        false => PRIVILEGED.into(),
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
    /// Take what each task signalled.
    Take,
    /// Write these bytes to the request called this.
    Write(&'a str, &'a [u8]),
    /// Take what this image stores, a group whose plan refuses it back at its defaults.
    Restore(&'a [u8]),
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

    /// Log why a task's signal was refused, as this session reads it.
    pub fn warn(&mut self, refusal: Refusal) {
        let why = self.commit.shown(refusal);
        self.commit.log(LogLevel::WARNING, why);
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
/// save of, and the lane it logs to.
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

    /// Send `why` as a LOG packet where every port hears it.
    fn log(&mut self, level: LogLevel, why: Reason) {
        let mut message = Reply::new();
        let _ = why.encode(&mut message);
        let log = LogMessage {
            level,
            data: 0,
            message: &message,
        };
        send(&mut self.events, &[], |buf| log.write(buf));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::data::filter::Butterworth4;
    use crate::data::Params;
    use crate::data::{ColumnDef, DataStream, StreamDef};
    use crate::declare::{self, Field, Has, Member, Place, Plan, Reach, Readout, Step};
    use crate::rpc::{Edge, End, Facts, Publish, Relation, Role};
    use core::num::NonZeroU32;
    use core::sync::atomic::{AtomicU32, Ordering::Relaxed};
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

    static AUX: StreamDef = StreamDef {
        name: "aux",
        columns: &[ColumnDef {
            name: "vbus",
            units: "V",
            data_type: twinleaf_proto::data::DataType::F32,
            description: "Input voltage",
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
            take: None,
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
    static SECRET_CELL: [Field; 1] = [cell("board.secret", Access::RW.privileged(), &SECRET)];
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
        /// How many times `board.first` or the count was published, one per test thread.
        static MOVES: core::cell::Cell<u32> = const { core::cell::Cell::new(0) };
        /// How many times `board.second` was published, and what it last was.
        static TAKEN: core::cell::Cell<(u32, u32)> = const { core::cell::Cell::new((0, 0)) };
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
            first: Cell = Cell::new(&FIRST_CELL, 7u32.to_le_bytes(), |_| MOVES.set(MOVES.get() + 1))
                .stating(&const { [&BOARD, &LAB] }),
            second: Cell = Cell::new(&SECOND_CELL, [0; 4], |cells| TAKEN.set((TAKEN.get().0 + 1, cells.get(0)))),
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

    crate::plan! {
        /// A count a host writes directly or through `board.twice`, the twice-as-large view of it.
        struct Twice as "board" refuse {
            /// The count.
            request count: u32 = 5, 0..=500, persistent;
            /// Twice the count; a write moves it.
            view twice: u32 = count * 2, put count = |twice| twice / 2;
        }
    }

    impl Twice {
        fn harness() -> Harness<Alone<Self>> {
            harnessed(opened(
                identity(),
                table(Alone::new(Self::new())),
                Alone::new(Self::new()),
                PASSWORD,
            ))
        }
    }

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

    /// The room a budget's task runs.
    #[derive(Clone, Copy, Debug, PartialEq)]
    struct Room {
        room: u32,
    }

    /// The budget's task, which keeps the room it last ran.
    struct Running(AtomicU32);

    impl Publish<Room> for Running {
        fn publish(&self, value: Room) {
            self.0.store(value.room, Relaxed);
        }
    }

    crate::plan! {
        /// A part inside a total, which holds a part that exceeds it: the room and what the
        /// task runs stay at the last plan that ran, and `budget.conflict` says why.
        struct Budget(running: &'static Running) as "budget" hold {
            /// The whole.
            request total: u32 = 10, persistent;
            /// The part.
            request part: u32 = 4, persistent;
            room = total.checked_sub(part).ok_or("the part exceeds the total")?;
            /// What the part leaves.
            view left as "room": u32 = room;
            /// What the task runs.
            output run: Room { room } => running;
        }
    }

    impl Budget {
        fn harness() -> Harness<Alone<Self>> {
            let running = || &*Box::leak(Box::new(Running(AtomicU32::new(6))));
            harnessed(opened(
                identity(),
                table(Alone::new(Self::new(running()))),
                Alone::new(Self::new(running())),
                PASSWORD,
            ))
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

    /// One device, the streams it describes, and the two lanes.
    pub(crate) struct Harness<S: declare::Board = Board> {
        pub(crate) device: Device<S>,
        streams: [DataStream<4>; 1],
        pub(crate) lanes: Both,
        reboot: bool,
        pub(crate) deferred: Option<(RpcRequestId, Deferred)>,
        pub(crate) logged: Vec<(LogLevel, &'static str)>,
        loglevel: LogLevel,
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
            loglevel: DEFAULT_LOGLEVEL,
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
                loglevel,
            } = self;
            let Actions {
                call,
                deferred: handed,
                reboot: restart,
                loglevel: threshold,
                log,
            } = device.handle(&streams[..], input, now_ns, lanes);
            if let Some((pending, _, _)) = call {
                answer(pending, Err(RpcError::NotFound), &mut lanes.to);
            }
            *deferred = handed.map(|(pending, work, _)| (pending.id, work));
            *reboot = restart;
            *loglevel = threshold;
            logged.extend(log);
        }

        /// Ask by name, and collect what came back on the port's own lane.
        pub(crate) fn ask(&mut self, name: &str, args: &[u8]) -> &Sent {
            self.ask_at(name, args, BOOT)
        }

        /// Ask at `now_ns`.
        fn ask_at(&mut self, name: &str, args: &[u8], now_ns: u64) -> &Sent {
            self.send(&asking(Method::ByName(name.as_bytes()), args, &[]), now_ns);
            &self.lanes.to
        }

        /// Hand the device one packet, and collect what came back on the
        /// port's own lane.
        pub(crate) fn send(&mut self, packet: &[u8], now_ns: u64) -> &Sent {
            self.lanes.to = Sent::default();
            let (view, _) = PacketView::parse_prefix(packet).unwrap();
            self.drive(Input::Packet(view), now_ns);
            &self.lanes.to
        }

        /// The connect burst, as a platform sends it.
        fn connect(&mut self, now_ns: u64) -> &Sent {
            self.lanes.to = Sent::default();
            self.device
                .connected(&self.streams[..], now_ns, &mut self.lanes.to);
            &self.lanes.to
        }

        fn table(&self) -> &'static [RpcSpec] {
            self.device.table()
        }

        /// Boot the device again into `session`, its opening on the lanes.
        fn boot(&mut self, session: SessionId, now_ns: u64) {
            self.device
                .reboot(session, now_ns, &self.streams[..], &mut self.lanes);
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

    /// Ids are on the wire, so a host that read the table once asks by id
    /// from then on.
    #[test]
    fn answers_a_standard_rpc_by_id() {
        let mut device = harness();
        let id = STANDARD
            .iter()
            .position(|spec| spec.name == "rpc.hash")
            .unwrap();
        let hash = device.device.hash().to_le_bytes();
        let asked = asking(
            Method::ById(twinleaf_proto::RpcMethodId::new(id as u16)),
            &[],
            &[],
        );
        assert_eq!(device.send(&asked, BOOT).value(), hash);
    }

    /// The half of the identity the platform holds rather than the device.
    #[test]
    fn answers_the_platforms_half_of_the_identity() {
        let mut device = harness();
        assert_eq!(device.ask("dev.uid", &[]).value(), &[0xAB; 12]);
        assert_eq!(device.ask("dev.model", &[]).value(), b"COMM-USB");
        assert_eq!(device.ask("dev.revision", &[]).value(), &8u16.to_le_bytes());
        assert_eq!(device.ask("dev.mcu.model", &[]).value(), b"STM32G484xE");
        assert_eq!(
            device.ask("dev.mcu.model", b"STM32F4").error(),
            RpcError::ReadOnly,
            "the part number is not settable"
        );
    }

    /// A platform that says nothing about its hardware answers the state
    /// error, as it does for any standard RPC it does not implement.
    #[test]
    fn hardware_a_platform_does_not_name_is_the_state_error() {
        let mut device = harness();
        device.device = opened(identity(), table(Board::new()), Board::new(), PASSWORD);
        device.ask("dev.priv", PASSWORD.as_bytes());
        for name in ["dev.uid", "dev.model", "dev.mcu.model", "dev.revision"] {
            assert_eq!(device.ask(name, &[]).error(), RpcError::State, "{name}");
        }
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

    #[test]
    fn systime_and_uptime_count_from_the_first_call_and_refuse_a_write() {
        let mut device = harness();
        assert_eq!(
            device.ask_at("dev.systime", &[], BOOT).value(),
            &0u64.to_le_bytes()
        );
        let later = BOOT + 2 * 3_600_000_000_000 + 1_500_000_000;
        assert_eq!(
            device.ask_at("dev.systime", &[], later).value(),
            &(later - BOOT).to_le_bytes()
        );
        assert_eq!(
            device.ask_at("dev.uptime", &[], later).value(),
            &7_201u32.to_le_bytes()
        );
        assert_eq!(
            device.ask_at("dev.lifetime", &[], later).value(),
            &2u32.to_le_bytes()
        );
        assert_eq!(device.ask("dev.systime", b"0").error(), RpcError::ReadOnly);
        assert_eq!(device.ask("dev.uptime", b"0").error(), RpcError::ReadOnly);
        assert_eq!(device.ask("dev.lifetime", b"0").error(), RpcError::ReadOnly);
    }

    /// A locked session lists, matches and hashes only the public entries, and
    /// an unlock lists the privileged ones after them under a hash of their own.
    #[test]
    fn a_locked_session_sees_only_the_public_table() {
        let mut device = harness();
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

        device.ask("dev.priv", PASSWORD.as_bytes());
        assert_eq!(device.listed(), device.table().len());
        assert!(device.listing()[public..].contains(&"board.secret".to_string()));
        let info = device.ask("rpc.info", b"board.secret").value().to_vec();
        assert_eq!(
            u16::from_le_bytes(info.try_into().unwrap()),
            0x8000 | (4 << 4) | 0x0100 | 0x0200 | 0x2000 | 0x4000,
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

    /// A group's record names the entry that says why it holds a write, a view names the
    /// entry it is a form of, and a range is written in its entry's own type.
    #[test]
    fn a_description_names_a_groups_reason_a_views_request_and_a_range() {
        let mut device = Budget::harness();
        let conflict = id_of(&mut device, "budget.conflict");
        let bytes = described(&mut device);
        let read = Description::parse(&bytes).unwrap();
        assert!(read.groups().eq([wire::Group {
            parent: None,
            reason: Some(Target::Entry(conflict)),
            name: "budget",
        }]));
        assert_eq!(
            read.entries().nth(conflict.into()).unwrap().kind,
            Role::Reason
        );

        let mut device = Twice::harness();
        let count = id_of(&mut device, "board.count");
        let twice = id_of(&mut device, "board.twice");
        let bytes = described(&mut device);
        let read = Description::parse(&bytes).unwrap();
        assert_eq!(
            read.entries().nth(count.into()).unwrap().range,
            Some(wire::Range::Uint {
                size: 4,
                min: 0,
                max: 500,
                step: None,
            })
        );
        let view = read.entries().nth(twice.into()).unwrap();
        assert_eq!(
            (view.kind, view.relation),
            (Role::View, wire::Relation::ViewOf(Target::Entry(count)))
        );
    }

    /// A locked session finds no privileged entry by name or by id, and
    /// `dev.priv` itself stays callable.
    #[test]
    fn a_locked_session_finds_nothing_that_needs_privilege() {
        let mut device = harness();
        for name in [
            "board.secret",
            "board.doubled",
            "dev.priv.lock",
            "dev.priv.password",
        ] {
            assert_eq!(device.ask(name, &[]).error(), RpcError::NotFound, "{name}");
        }
        let past = table::listed(device.table(), false).count() as u16;
        let asked = asking(
            Method::ById(twinleaf_proto::RpcMethodId::new(past)),
            &[],
            &[],
        );
        assert_eq!(device.send(&asked, BOOT).error(), RpcError::NotFound);
        assert_eq!(device.ask("dev.priv", &[]).value(), &[0]);
        assert_eq!(
            device.ask("dev.mcu.model", &[]).value(),
            b"STM32G484xE",
            "the MCU is a public report"
        );
    }

    #[test]
    fn the_password_unlocks_the_session_and_locks_it_again() {
        let mut device = harness();
        assert_eq!(device.ask("dev.priv", b"wrong").error(), RpcError::Invalid);
        assert_eq!(device.ask("dev.priv", PASSWORD.as_bytes()).value(), b"");
        assert_eq!(device.ask("dev.priv", &[]).value(), &[1]);

        assert_eq!(
            device.ask("board.secret", &[]).value(),
            &11u32.to_le_bytes()
        );

        assert_eq!(device.ask("dev.priv.lock", &[]).value(), b"");
        assert_eq!(device.ask("dev.priv", &[]).value(), &[0]);
        assert_eq!(device.ask("board.secret", &[]).error(), RpcError::NotFound);
    }

    /// An unlock and a lock each announce the `rpc.hash` they move the session to, and one that
    /// moves nothing announces nothing.
    #[test]
    fn a_lock_and_an_unlock_each_announce_the_hash_they_move_to() {
        let mut device = harness();
        let locked = device.ask("rpc.hash", &[]).value().to_vec();
        let unlock = device.ask("dev.priv", PASSWORD.as_bytes()).announced();
        let unlocked = device.ask("rpc.hash", &[]).value().to_vec();
        assert_ne!(unlocked, locked);
        assert_eq!(unlock[0], ("rpc.hash".to_owned(), unlocked));
        assert_eq!(device.ask("dev.priv", PASSWORD.as_bytes()).announced(), []);
        assert_eq!(
            device.ask("dev.priv.lock", &[]).announced(),
            [("rpc.hash".to_owned(), locked)]
        );
        assert_eq!(device.ask("dev.priv.lock", &[]).announced(), []);
    }

    /// A locked session hears no privileged value a restore moves, nor counts it, and an unlock
    /// announces each privileged value once after its `rpc.hash`, ahead of its reply.
    #[test]
    fn a_locked_session_hears_a_privileged_value_only_once_unlocked() {
        let mut device = harness();
        let image = image(&[("board.secret", &12u32.to_le_bytes()[..])]);
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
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

    /// The password is written, never read back, and a write answers nothing.
    #[test]
    fn the_password_is_write_only() {
        let mut device = harness();
        device.ask("dev.priv", PASSWORD.as_bytes());
        assert_eq!(
            device.ask("dev.priv.password", &[]).error(),
            RpcError::WriteOnly
        );
        let written = device.ask("dev.priv.password", b"hunter2");
        assert_eq!(written.value(), b"");
        assert_eq!(written.announced(), []);
    }

    /// A read-only setting refuses a host's write, and what its task measures
    /// reaches a read at once and every port once per change.
    #[test]
    fn a_read_only_setting_follows_its_task_and_announces_each_change() {
        let mut device = harness();
        assert_eq!(device.ask("board.live", &[]).value(), 3u32.to_le_bytes());
        assert_eq!(
            device.ask("board.live", &9u32.to_le_bytes()).error(),
            RpcError::ReadOnly
        );
        LIVE.set(4);
        assert_eq!(device.ask("board.live", &[]).value(), 4u32.to_le_bytes());
        device.ask("board.live", &[]);
        assert_eq!(
            device.lanes.events.announced(),
            [("board.live".to_owned(), 4u32.to_le_bytes().to_vec())],
            "every port hears it, once per change"
        );
    }

    /// The board's password is a compiled default the developer overrides,
    /// stored like any other persistent setting.
    #[test]
    fn a_written_password_is_saved_and_unlocks_the_next_boot() {
        let mut device = harness();
        device.ask("dev.priv", PASSWORD.as_bytes());
        assert_eq!(device.ask("dev.priv.password", b"hunter2").value(), b"");
        let image = saved(&mut device);

        device.boot(SessionId::new(2), BOOT);
        assert_eq!(device.ask("dev.priv", &[]).value(), &[0], "a boot locks");
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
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

    /// A device that names no password has no developer session to open, as
    /// the proxy's virtual hub does not.
    #[test]
    fn a_device_with_no_password_answers_the_state_error() {
        let mut device = harness();
        device.device = opened(identity(), table(Board::new()), Board::new(), "");
        assert_eq!(
            device.ask("dev.priv", PASSWORD.as_bytes()).error(),
            RpcError::State
        );
        assert_eq!(device.ask("dev.priv", &[]).value(), &[0]);
    }

    #[test]
    fn bad_requests_are_refused() {
        let mut device = harness();
        assert_eq!(device.ask("dev.nonsense", &[]).error(), RpcError::NotFound);
        assert_eq!(device.ask("dev.name", b"nope").error(), RpcError::ReadOnly);
        assert_eq!(
            device.ask("board.rewind", &[1]).error(),
            RpcError::ArgsSize,
            "an action takes no argument"
        );

        let mut packet = asking(Method::ByName(b"dev.name"), &[], &[]);
        packet.truncate(Packet::MAX_SIZE.min(6));
        packet[2..4].copy_from_slice(&2u16.to_le_bytes());
        assert_eq!(device.send(&packet, BOOT).error(), RpcError::Malformed);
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

    /// What a host learns the moment it connects, ending on the record that
    /// closes the sweep.
    #[test]
    fn connecting_sends_a_heartbeat_and_the_sweep() {
        let mut device = harness();
        let views = device.connect(BOOT).views();
        let types: Vec<_> = views.iter().map(|view| view.header.ptype).collect();
        assert_eq!(
            types,
            [
                PacketType::HEARTBEAT,
                PacketType::METADATA,
                PacketType::METADATA,
                PacketType::METADATA,
                PacketType::METADATA,
            ]
        );
        assert_eq!(
            Heartbeat::parse(views[0].payload),
            Some(Heartbeat::Session {
                session: SESSION,
                settings: Some(0)
            })
        );
        let kinds: Vec<_> = views[1..]
            .iter()
            .map(|view| data::split_metadata(view.payload).unwrap())
            .map(|(kind, flags, _)| {
                (
                    MetadataType::from(kind),
                    flags.contains(MetadataFlags::LAST),
                )
            })
            .collect();
        use MetadataType::*;
        assert_eq!(
            kinds,
            [
                (Device, false),
                (Stream, false),
                (Segment, false),
                (Column, true)
            ]
        );
        assert_eq!(device.device.deadline(), BOOT + HEARTBEAT_INTERVAL);
    }

    #[test]
    fn heartbeats_are_due_every_interval() {
        let mut device = harness();
        device.connect(BOOT);
        let mut sent = Sent::default();

        assert!(device
            .device
            .tick(
                BOOT + HEARTBEAT_INTERVAL / 2,
                &device.streams[..],
                &mut OneLane(&mut sent)
            )
            .is_none());
        assert!(sent.0.is_empty());
        assert!(device
            .device
            .tick(
                BOOT + HEARTBEAT_INTERVAL,
                &device.streams[..],
                &mut OneLane(&mut sent)
            )
            .is_none());
        assert_eq!(sent.views()[0].header.ptype, PacketType::HEARTBEAT);
        assert_eq!(device.device.deadline(), BOOT + 2 * HEARTBEAT_INTERVAL);
    }

    /// A heartbeat carries the sequence number of the last announcement, so a
    /// host that missed one learns it within an interval.
    #[test]
    fn a_heartbeat_carries_the_settings_sequence() {
        let mut device = harness();
        device.ask("board.first", &8u32.to_le_bytes());
        let mut sent = Sent::default();
        device.device.tick(
            BOOT + HEARTBEAT_INTERVAL,
            &device.streams[..],
            &mut OneLane(&mut sent),
        );
        assert_eq!(
            Heartbeat::parse(sent.views()[0].payload),
            Some(Heartbeat::Session {
                session: SESSION,
                settings: Some(1)
            })
        );
    }

    /// A write to `dev.loglevel` reaches the gate the platform's own logging is
    /// checked against.
    #[test]
    fn writing_dev_loglevel_carries_the_threshold_back_to_the_platform() {
        let mut device = harness();
        assert_eq!(
            device.ask("dev.loglevel", &[]).value(),
            [LogLevel::INFO.value()]
        );
        assert_eq!(device.loglevel, LogLevel::INFO);
        device.ask("dev.loglevel", &[LogLevel::DEBUG.value()]);
        assert_eq!(device.loglevel, LogLevel::DEBUG);
    }

    /// The write is announced to the port that asked and counted, and what it
    /// left is what the device's own logging is gated on.
    #[test]
    fn writing_dev_loglevel_raises_the_threshold_and_announces_it() {
        let mut device = harness();
        let announced = device
            .ask("dev.loglevel", &[LogLevel::DEBUG.value()])
            .announced();
        assert_eq!(
            announced,
            [("dev.loglevel".to_owned(), vec![LogLevel::DEBUG.value()])]
        );

        let mut sent = Sent::default();
        device
            .device
            .log(LogLevel::DEBUG, 0, "now heard", &mut sent);
        assert_eq!(sent.0.len(), 1);

        assert_eq!(
            device.ask("settings.version", &[]).value(),
            1u32.to_le_bytes()
        );
    }

    #[test]
    fn a_message_is_logged_at_the_threshold_and_dropped_beneath_it() {
        let device = harness();
        let mut sent = Sent::default();
        device.device.log(LogLevel::DEBUG, 1, "chatter", &mut sent);
        assert!(sent.0.is_empty());

        device.device.log(LogLevel::INFO, 7, "up", &mut sent);
        device.device.log(LogLevel::CRITICAL, 8, "vbus", &mut sent);
        let types: Vec<_> = sent.views().iter().map(|view| view.header.ptype).collect();
        assert_eq!(types, [PacketType::LOG, PacketType::LOG]);
        let logged: Vec<_> = sent
            .views()
            .iter()
            .map(|view| LogMessage::parse(view.payload).unwrap())
            .map(|entry| (entry.level, entry.data, entry.message.to_vec()))
            .collect();
        assert_eq!(
            logged,
            [
                (LogLevel::INFO, 7, b"up".to_vec()),
                (LogLevel::CRITICAL, 8, b"vbus".to_vec())
            ]
        );
    }

    #[test]
    fn a_message_too_long_for_a_packet_is_truncated_at_a_character_boundary() {
        let device = harness();
        let mut sent = Sent::default();
        let message = "é".repeat(MAX_MESSAGE_SIZE);
        device.device.log(LogLevel::ERROR, 0, &message, &mut sent);

        let [view] = sent.views()[..] else {
            panic!("one packet");
        };
        let entry = LogMessage::parse(view.payload).unwrap();
        assert_eq!(entry.message.len(), MAX_MESSAGE_SIZE - 1);
        assert_eq!(
            core::str::from_utf8(entry.message),
            Ok(&message[..MAX_MESSAGE_SIZE - 1])
        );
    }

    #[test]
    fn reboot_replies_before_asking_the_port_to_restart() {
        let mut device = harness();
        let answered = device.ask("dev.reboot", &[]);
        assert!(
            answered.value().is_empty(),
            "an action RPC returns no value"
        );
        assert!(device.reboot);
        assert_eq!(
            device.lanes.events.0.len(),
            1,
            "a host that asked for a reboot is told why the device went away"
        );

        // With arguments it is a malformed call, not a restart.
        let answered = device.ask("dev.reboot", b"now");
        assert_eq!(answered.error(), RpcError::ArgsSize);
        assert!(!device.reboot);
    }

    /// A power cycle is a new session, and the threshold, `settings.version`,
    /// and uptime a boot starts from.
    #[test]
    fn a_reboot_restores_what_a_boot_starts_from() {
        let mut device = harness();
        device.ask("dev.loglevel", &[LogLevel::DEBUG.value()]);

        let later = BOOT + 3 * NANOS_PER_HOUR;
        device.boot(SessionId::new(10), later);
        assert_eq!(device.device.session, SessionId::new(10));
        assert_eq!(
            device.ask_at("dev.loglevel", &[], later).value(),
            [DEFAULT_LOGLEVEL.value()]
        );
        assert_eq!(
            device.ask_at("settings.version", &[], later).value(),
            0u32.to_le_bytes()
        );
        assert_eq!(
            device.ask_at("dev.uptime", &[], later).value(),
            0u32.to_le_bytes()
        );
    }

    /// A packet the device never answers proves nothing and says nothing.
    #[test]
    fn traffic_that_is_not_a_request_is_ignored() {
        let mut device = harness();
        let mut buf = [0u8; Packet::MAX_SIZE];
        let beat = Heartbeat::Session {
            session: SESSION,
            settings: Some(0),
        };
        let len = beat.write(&mut buf).unwrap();
        let (view, _) = PacketView::parse_prefix(&buf[..len]).unwrap();
        device.drive(Input::Packet(view), BOOT);
        assert!(device.lanes.to.0.is_empty());
    }

    /// Ids are positions in the table and are on the wire, so the standard
    /// entries come first and the board's own follow.
    #[test]
    fn board_entries_follow_the_standard_table() {
        let device = harness();
        let names: Vec<&str> = device.table().iter().map(|spec| spec.name).collect();
        assert_eq!(names[0], "dev.metadata", "the standard table comes first");
        assert_eq!(names[STANDARD.len() - 1], "rpc.description");
        assert_eq!(&names[STANDARD.len()..], BOARD_NAMES);
    }

    /// Two control ports, as a board with a host USB port and a parent UART
    /// has: an announcement reaches both in one order, and the port that
    /// asked hears it before its reply.
    struct Ports {
        ports: [Sent; 2],
        asking: usize,
    }

    impl Lanes for Ports {
        fn reply(&mut self, packet: &[u8]) {
            self.ports[self.asking].send(packet);
        }

        fn announce(&mut self, packet: &[u8]) {
            self.ports.iter_mut().for_each(|port| port.send(packet));
        }

        fn event(&mut self, packet: &[u8]) {
            self.ports.iter_mut().for_each(|port| port.send(packet));
        }
    }

    /// A session opens on every port with its heartbeat and then the device record, and every
    /// later heartbeat shares their lane.
    #[test]
    fn a_session_opens_on_every_port_with_its_heartbeat_and_record() {
        let mut device = harness();
        let rebooted = SessionId::new(SESSION.value() + 1);
        let mut lanes = Ports {
            ports: Default::default(),
            asking: 1,
        };
        device
            .device
            .reboot(rebooted, BOOT, &device.streams[..], &mut lanes);
        for port in &lanes.ports {
            let views = port.views();
            assert_eq!(
                Heartbeat::parse(views[0].payload),
                Some(Heartbeat::Session {
                    session: rebooted,
                    settings: Some(0),
                })
            );
            assert!(matches!(
                twinleaf_proto::data::Metadata::parse(views[1].payload),
                Some((twinleaf_proto::data::Metadata::Device(record), _)) if record.session == rebooted
            ));
        }

        device.boot(rebooted, BOOT);
        device.device.tick(
            BOOT + HEARTBEAT_INTERVAL,
            &device.streams[..],
            &mut device.lanes,
        );
        let control: Vec<PacketType> = device
            .lanes
            .to
            .views()
            .iter()
            .map(|view| view.header.ptype)
            .collect();
        assert_eq!(
            control,
            [
                PacketType::HEARTBEAT,
                PacketType::METADATA,
                PacketType::HEARTBEAT
            ]
        );
    }

    #[test]
    fn every_port_hears_each_announcement_in_one_sequence() {
        let mut device = harness();
        let mut lanes = Ports {
            ports: Default::default(),
            asking: 0,
        };
        for (port, name, value) in [(0, "board.first", 8u32), (1, "board.second", 9)] {
            lanes.asking = port;
            let packet = asking(Method::ByName(name.as_bytes()), &value.to_le_bytes(), &[]);
            let (view, _) = PacketView::parse_prefix(&packet).unwrap();
            device
                .device
                .handle(&device.streams[..], Input::Packet(view), BOOT, &mut lanes);
        }
        let heard = |port: &Sent| -> Vec<(PacketType, Option<u32>)> {
            port.views()
                .iter()
                .map(|view| {
                    let seq = (view.header.ptype == PacketType::SETTING)
                        .then(|| Announcement::parse(view.payload).unwrap().seq)
                        .flatten();
                    (view.header.ptype, seq)
                })
                .collect()
        };
        let [first, second] = &lanes.ports;
        assert_eq!(
            heard(first),
            [
                (PacketType::SETTING, Some(1)),
                (PacketType::RPC_REP, None),
                (PacketType::SETTING, Some(2)),
            ]
        );
        assert_eq!(
            heard(second),
            [
                (PacketType::SETTING, Some(1)),
                (PacketType::SETTING, Some(2)),
                (PacketType::RPC_REP, None),
            ]
        );
    }

    #[test]
    fn a_diagnostic_is_computed_when_asked_and_refuses_a_write() {
        let mut device = harness();
        device.ask("dev.priv", PASSWORD.as_bytes());
        assert_eq!(
            device.ask("board.doubled", &[]).value(),
            &10u32.to_le_bytes()
        );
        device.ask("board.count", &21u32.to_le_bytes());
        assert_eq!(
            device.ask("board.doubled", &[]).value(),
            &42u32.to_le_bytes()
        );
        assert_eq!(
            device.ask("board.doubled", &[1]).error(),
            RpcError::ReadOnly
        );
    }

    /// A view is listed read-write and announced.
    #[test]
    fn a_view_is_listed_writable_and_announced() {
        let mut device = Twice::harness();
        let spec = device
            .table()
            .iter()
            .find(|spec| spec.name == "board.twice");
        assert_eq!(spec.unwrap().access, Access::RW | Access::ANNOUNCED);
        assert!(device.listing().contains(&"board.twice".to_string()));
    }

    /// A move is published to the tasks that read it, and a read or a report a task moved is not.
    #[test]
    fn a_move_publishes_the_group_and_a_read_does_not() {
        let mut device = harness();
        let published = |_: &Harness| MOVES.get();
        device.ask("board.first", &[]);
        assert_eq!(published(&device), 0);
        device.ask("board.first", &1u32.to_le_bytes());
        assert_eq!(published(&device), 1);
        device.ask("board.count", &21u32.to_le_bytes());
        device.ask("board.rewind", &[]);
        assert_eq!(published(&device), 3);
        LIVE.set(5);
        let report = device.ask("board.live", &[]).announced();
        assert_eq!(
            report,
            [("board.live".to_owned(), 5u32.to_le_bytes().to_vec())]
        );
        assert_eq!(
            published(&device),
            3,
            "a report a task moved publishes nothing"
        );
        device.ask("board.second", &9u32.to_le_bytes());
        assert_eq!(TAKEN.get().1, 9);
    }

    /// A probe over an atomic answers what the atomic holds when asked.
    #[test]
    fn a_probe_reads_its_atomic_when_asked() {
        static COUNT: AtomicU32 = AtomicU32::new(3);
        let probe = declare::Probe::new("board.count", || COUNT.load(Relaxed));
        let read = |probe: &declare::Probe<u32>| {
            let mut out = Reply::new();
            let mut read = Err(RpcError::NotFound);
            declare::Readout::read(probe, &mut |_, value| read = value.write(&mut out));
            read.map(|()| out.to_vec())
        };
        assert_eq!(read(&probe), Ok(3u32.to_le_bytes().to_vec()));
        COUNT.store(4, Relaxed);
        assert_eq!(read(&probe), Ok(4u32.to_le_bytes().to_vec()));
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

    /// The walk that declares the table and the walk that answers a position
    /// are the same walk, so a name declared and never answered is a table
    /// entry a host cannot call.
    #[test]
    fn every_name_declared_is_one_that_is_answered() {
        let mut device = harness();
        device.ask("dev.priv", PASSWORD.as_bytes());
        for name in BOARD_NAMES {
            assert_ne!(
                device.ask(name, &[]).answer().err(),
                Some(RpcError::NotFound),
                "{name} is declared and not answered"
            );
        }
    }

    /// `tio upgrade` sends these by name; each must reach the flash with the
    /// request that asked, not be answered here.
    #[test]
    fn flash_and_configuration_entries_reach_the_flash() {
        let mut device = harness();
        for name in [
            "dev.firmware.upload",
            "dev.firmware.upgrade",
            "dev.firmware.abort",
            "dev.conf.save",
            "dev.conf.load",
            "dev.conf.reset",
        ] {
            let answered = device.ask(name, &[]);
            assert!(answered.0.is_empty(), "{name} was answered here");
            let (id, work) = device.deferred.take().expect(name);
            assert_eq!(id, RpcRequestId::new(7));
            assert!(matches!(work, Deferred::Flash(_)), "{name}");
        }
    }

    #[test]
    fn acquisition_entries_reach_whatever_owns_the_acquisition() {
        let mut device = harness();
        for (name, expected) in [
            ("dev.start", SyncRequest::Start),
            ("dev.stop", SyncRequest::Stop),
            ("dev.restart", SyncRequest::Restart),
        ] {
            let answered = device.ask(name, &[]);
            assert_eq!(
                answered.0.len(),
                answered.announced().len(),
                "{name} was answered here"
            );
            let Some((_, Deferred::Acquire(request))) = device.deferred.take() else {
                panic!("{name} did not reach the acquisition");
            };
            assert_eq!(request, expected);
        }
    }

    /// `sync.status` is whatever the platform last published, not a deferral.
    #[test]
    fn sync_status_answers_what_the_platform_published() {
        let mut device = harness();
        assert_eq!(device.ask("sync.status", &[]).value(), [0]);
        device.device.set_time_status(3);
        assert_eq!(device.ask("sync.status", &[]).value(), [3]);
        assert_eq!(device.ask("sync.status", &[1]).error(), RpcError::ReadOnly);
    }

    /// A stop or restart is handed to the platform, which closes each stream's segment on its
    /// data, and announces nothing.
    #[test]
    fn a_stop_or_restart_is_handed_over_and_announces_nothing() {
        for name in ["dev.stop", "dev.restart"] {
            let mut device = harness();
            assert!(
                device.ask(name, &[]).0.is_empty(),
                "{name} is the platform's to answer"
            );
            assert!(matches!(
                device.deferred.take(),
                Some((_, Deferred::Acquire(_)))
            ));
        }
    }

    /// The standard reports that move are announced as they move, at the
    /// refresh a heartbeat or a request makes, so a host may cache them.
    #[test]
    fn a_moving_standard_report_is_announced_at_the_next_refresh() {
        let mut device = harness();
        device.device.set_time_status(3);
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
            ]
        );
        assert_eq!(
            Heartbeat::parse(sent.views()[2].payload).and_then(|beat| beat.settings()),
            Some(2),
            "the heartbeat after them counts them"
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
        device.drive(Input::Loaded(None, Ok(&flash)), BOOT);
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
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(device.ask("board.first", &[]).value(), &7u32.to_le_bytes());
    }

    /// The boot restore: every stored value is taken, announced where every
    /// port sees it, and handed to the tasks that read it.
    #[test]
    fn a_restore_moves_every_stored_setting_and_publishes_it() {
        let mut device = harness();
        let image = image(&[("board.second", &42u32.to_le_bytes()[..])]);

        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(
            device.lanes.events.announced(),
            [("board.second".to_owned(), 42u32.to_le_bytes().to_vec())]
        );
        assert_eq!(
            device.lanes.to.announced().len(),
            device.lanes.to.0.len(),
            "nothing asked for the restore, so nothing is answered"
        );
        assert_eq!(
            device.logged,
            [(LogLevel::INFO, "restored the saved configuration")]
        );
        assert_eq!(TAKEN.get(), (1, 42));
        assert_eq!(
            device.ask("board.second", &[]).value(),
            &42u32.to_le_bytes()
        );
    }

    /// `dev.conf.load` is two hops: the platform reads the slot, the device
    /// applies what it names, announces it, and only then replies.
    #[test]
    fn a_loaded_configuration_is_applied_and_then_answered() {
        let mut device = harness();
        let image = image(&[("board.first", &99u32.to_le_bytes()[..])]);

        let pending = Pending::local(RpcRequestId::new(7));
        device.drive(Input::Loaded(Some(pending), Ok(&image)), BOOT);
        assert!(
            device.lanes.to.answer().expect("a reply").is_empty(),
            "an action RPC returns no value"
        );
        assert_eq!(
            device.lanes.events.announced(),
            [("board.first".to_owned(), 99u32.to_le_bytes().to_vec())]
        );
        assert_eq!(device.ask("board.first", &[]).value(), &99u32.to_le_bytes());
    }

    /// A stored value a setting refuses leaves the load error, and every
    /// other stored value is still in force.
    #[test]
    fn a_configuration_that_does_not_load_is_still_applied_as_far_as_it_goes() {
        let mut device = harness();
        let refused = [&[11u8, 1][..], b"board.second", &[3]].concat();
        device.drive(
            Input::Loaded(Some(Pending::local(RpcRequestId::new(7))), Ok(&refused)),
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

    /// A save stores `dev.loglevel` with whatever else it writes, but writing it owes none.
    #[test]
    fn a_write_to_dev_loglevel_owes_no_save() {
        let mut device = harness();
        device.ask_at("dev.loglevel", &[LogLevel::DEBUG.value()], BOOT);
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());
    }

    /// A stored `dev.loglevel` is the threshold the platform boots on.
    #[test]
    fn a_restored_loglevel_reaches_the_platform() {
        let mut device = harness();
        let image = image(&[("dev.loglevel", &LogLevel::DEBUG.value().to_le_bytes()[..])]);

        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(device.loglevel, LogLevel::DEBUG);
    }

    /// A device and its streams on a [`Sim`](crate::sim::Sim), alone or as the hub of children,
    /// read by hosts on its ports that each merge its lanes in an order of their own.
    mod contract {
        use super::*;
        use crate::data::Timeref;
        use crate::egress;
        use crate::sim::{self, Link, Sim};
        use proptest::prelude::*;
        use proptest::strategy::ValueTree;
        use proptest_state_machine::{prop_state_machine, ReferenceStateMachine, StateMachineTest};
        use std::collections::VecDeque;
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

        /// What a host asks or a platform does next. A port is a host's, taken modulo the hosts,
        /// and a device is the hub at `/` or the child at its index, taken modulo the devices.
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
        /// cut, the first it asked since, and the packets lost before what it heard last.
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
        }

        impl Host {
            /// Starts a trace of its own, no request in flight or read.
            fn cut(&mut self) {
                self.cut.push(core::mem::take(&mut self.heard));
                self.in_flight.clear();
                self.delivered.clear();
                self.since = self.next_id;
            }
        }

        /// The hub and its children, every host, the clock, the requests each child read for the
        /// hub's ports, and the gaps the hub forwarded where a child's port lost packets.
        struct World {
            devices: Vec<Sim<Board, 4>>,
            hosts: Vec<Host>,
            askers: Vec<Vec<(RpcRequestId, usize)>>,
            gaps: u64,
            now: u64,
            reference: u32,
            /// Whether every host reads all it can after each sample and step.
            eager: bool,
        }

        impl World {
            /// A hub with `children`, booted with `ports` hosts on its ports.
            fn new(children: usize, ports: usize) -> Self {
                let devices = (0..=children)
                    .map(|at| match at {
                        0 => booted(1, &vec![Link::Tcp; ports]),
                        child => booted(0x100 * child as u32, &[Link::Uart]),
                    })
                    .collect();
                let hosts = (0..ports)
                    .map(|port| Host {
                        first_id: (port as u16) << 12,
                        next_id: (port as u16) << 12,
                        since: (port as u16) << 12,
                        ..Host::default()
                    })
                    .collect();
                Self {
                    devices,
                    hosts,
                    askers: vec![Vec::new(); children + 1],
                    gaps: 0,
                    now: BOOT,
                    reference: 1,
                    eager: false,
                }
            }

            /// One device and one host, every host reading eagerly.
            fn alone() -> Self {
                Self {
                    eager: true,
                    ..Self::new(0, 1)
                }
            }

            fn take(&mut self, step: &Step) {
                let devices = self.devices.len();
                let hosts = self.hosts.len();
                match *step {
                    Step::Sample(at, count) => (0..count).for_each(|_| {
                        self.now += SECOND / u64::from(RATE);
                        self.tick();
                        let device = &mut self.devices[at % devices];
                        (0..2).for_each(|stream| device.push(stream, &1.0f32.to_le_bytes()));
                        self.run();
                        if self.eager {
                            (0..hosts).for_each(|port| self.drain(port));
                        }
                    }),
                    Step::Skip(at, count) => {
                        self.now += u64::from(count) * SECOND / u64::from(RATE);
                        let device = &mut self.devices[at % devices];
                        (0..2).for_each(|stream| device.skip(stream, count));
                    }
                    Step::Ask(port, at, name, ref args) => {
                        self.send(port % hosts, at % devices, name, args);
                        while self.deliver(port % hosts) {}
                    }
                    Step::Send(port, at, name, ref args) => {
                        self.send(port % hosts, at % devices, name, args)
                    }
                    Step::Deliver(port) => {
                        self.deliver(port % hosts);
                    }
                    Step::Flood(port, at, count) => {
                        (0..count).for_each(|_| {
                            self.send(port % hosts, at % devices, "board.count", &[])
                        });
                        while self.deliver(port % hosts) {}
                    }
                    Step::Restarts(port, at, count) => (0..count)
                        .for_each(|_| self.take(&Step::Ask(port, at, "dev.restart", Vec::new()))),
                    Step::Retune(at, stream, decimation, enabled) => {
                        self.devices[at % devices].retune(stream, params(decimation, enabled))
                    }
                    Step::Rollover(at, stream) => self.devices[at % devices].rollover(stream),
                    Step::Relabel(at, shift) => {
                        self.reference += 1;
                        let session = SessionId::new(self.reference);
                        let reference = self.devices[at % devices].reference.as_mut().unwrap();
                        reference.start_time = reference.start_time.wrapping_add_signed(shift);
                        reference.session = session;
                    }
                    Step::Wait(ns) => {
                        self.now += ns;
                        self.tick();
                    }
                    Step::Read(port, count) => (0..count).for_each(|_| {
                        self.read(port % hosts);
                    }),
                    Step::Forward(at, count) => match at % devices {
                        0 => {}
                        child => (0..count).for_each(|_| {
                            self.forward(child);
                        }),
                    },
                    Step::Reconnect(port) => self.reconnect(port % hosts),
                    Step::Reboot(at) => self.reboot(at % devices),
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
            /// the hub every request it passed on, and a child's unanswered requests are excused
            /// and their credits given back.
            fn reboot(&mut self, at: usize) {
                let device = &mut self.devices[at];
                let session = SessionId::new(device.control.device.session.value().wrapping_add(1));
                device.reboot(session, self.now);
                match at {
                    0 => {
                        self.askers.iter_mut().for_each(Vec::clear);
                        self.hosts.iter_mut().for_each(Host::cut);
                        (0..self.hosts.len())
                            .for_each(|port| self.hosts[port].lost = self.lost(port));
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
                        let (hop, len) =
                            route::pop_hop(&mut packet).expect("a routed packet's hop");
                        packet.truncate(len);
                        let child = usize::from(hop);
                        if let Some(request) = asked(&packet) {
                            self.askers[child].push((request, port));
                        }
                        self.devices[child].send(0, &packet);
                    });
                }
            }

            /// The hub forwards the next packet on a child's link, wearing the child's hop, a reply
            /// to the port that asked; whether there was one.
            fn forward(&mut self, child: usize) -> bool {
                self.run();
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
                    heard(self) != before
                        || self
                            .devices
                            .iter()
                            .any(|device| device.control.deadline().is_some())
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
        }

        /// The request `packet` is, if it is one.
        fn asked(packet: &[u8]) -> Option<RpcRequestId> {
            let (view, _) = PacketView::parse_prefix(packet).ok()?;
            (view.header.ptype == PacketType::RPC_REQ)
                .then(|| rpc::Request::parse(view.payload))
                .flatten()
                .map(|request| request.id)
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

        /// A combination of states, across a device's streams, its hosts and the hub's hop, at
        /// which a law is at risk.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Target {
            /// A gap while rows are staged and a switch is due at the next second.
            GapBeforeSwitch,
            /// A stop delivered while a switch is due.
            StopAcrossSwitch,
            /// A reply to a value already announced.
            ReplyToAnnounced,
            /// A segment changes while a host is behind.
            ChangeWhileBehind,
            /// A child's heartbeat forwarded ahead of rows it sent before it.
            ControlAheadOfRows,
            /// A device reboots while a host is behind.
            RebootWhileBehind,
            /// A child reboots while rows it sent wait at the hub.
            RebootWithRowsAtHub,
            /// A host reads after the data ring could have lapped it.
            ReadAfterLap,
            /// A host asks more than its port's credits without reading.
            CreditsSpent,
        }

        /// The samples a hub takes that fill `bytes`, at the bytes its every-sample stream sends
        /// alone.
        fn samples(bytes: usize) -> u32 {
            (bytes / egress::stream_bytes(1, AUX.sample_size())) as u32
        }

        /// What a device is doing, as far as the contract cares.
        #[derive(Debug, Clone, Default)]
        struct Acquiring {
            on: bool,
            starts: Option<u64>,
            autostarting: bool,
            staged: bool,
            switching: bool,
            unforwarded: Option<u64>,
            ticks: u32,
        }

        impl Acquiring {
            /// `count` periods pass, a switch due at the next second landing on it.
            fn advance(&mut self, count: u32) {
                let second = self.ticks / RATE;
                self.ticks += count;
                self.switching &= self.ticks / RATE == second;
            }

            /// Booted at `clock`, to start as `dev.autostart` does unless asked otherwise first.
            fn booted(clock: u64) -> Self {
                Self {
                    starts: Some((clock / SECOND + 2 + u64::from(DEFAULT_AUTOSTART)) * SECOND),
                    autostarting: true,
                    ..Self::default()
                }
            }

            /// The clock reaches `clock`, at or past the edge a start was planned for.
            fn land(&mut self, clock: u64) {
                if self.starts.is_some_and(|starts| starts <= clock) {
                    (self.on, self.starts, self.autostarting, self.ticks) = (true, None, false, 0);
                }
            }
        }

        /// What a host has asked and kept, what waits on its link, the requests read while its
        /// link was full, and whether its port holds unread packets.
        #[derive(Debug, Clone, Default)]
        struct Listening {
            asked: VecDeque<(usize, &'static str)>,
            linked: VecDeque<(usize, &'static str)>,
            owed: usize,
            behind: bool,
            unread: u32,
        }

        /// A bench as the steps leave it: its shape, each device, each host, whether a value has
        /// been announced, and the targets reached on the way.
        #[derive(Debug, Clone)]
        struct Bench {
            children: usize,
            devices: Vec<Acquiring>,
            hosts: Vec<Listening>,
            announced: bool,
            reached: Vec<Target>,
            clock: u64,
        }

        impl Bench {
            /// `ns` pass, and every device ticks.
            fn pass(&mut self, ns: u64) {
                self.clock += ns;
                let clock = self.clock;
                self.devices
                    .iter_mut()
                    .for_each(|device| device.land(clock));
            }

            /// Device `at` hears `name`, after any start already due: a start lands on the second
            /// edge after the next, and a restart stops what runs first.
            fn control(&mut self, at: usize, name: &str) {
                let clock = self.clock;
                let device = &mut self.devices[at];
                device.land(clock);
                if device.autostarting {
                    (device.starts, device.autostarting) = (None, false);
                }
                let starts = Some((clock / SECOND + 2) * SECOND);
                match name {
                    "dev.stop" => *device = Acquiring::default(),
                    "dev.start" if device.on => {}
                    "dev.start" => device.starts = device.starts.or(starts),
                    "dev.restart" => {
                        (device.on, device.staged, device.switching) = (false, false, false);
                        device.starts = starts;
                    }
                    other => unreachable!("{other} is not an acquisition request"),
                }
            }

            fn reach(&mut self, target: Target, when: bool) {
                if when {
                    self.reached.push(target);
                }
            }

            fn behind(&self) -> bool {
                self.hosts.iter().any(|host| host.behind)
            }

            /// The request a host kept longest goes onto its link; whether it kept one.
            fn deliver(&mut self, port: usize) -> bool {
                let Some(asked) = self.hosts[port].asked.pop_front() else {
                    return false;
                };
                self.hosts[port].linked.push_back(asked);
                self.read(port);
                true
            }

            /// A host's requests on its link are read while its port has credit, a full link
            /// holding back the replies that give credits back, each reaching what it asked.
            fn read(&mut self, port: usize) {
                while let Some(&asked) = self.hosts[port].linked.front() {
                    let full = self.hosts[port].unread >= samples(egress::SOCKET_BYTES);
                    let spent = full && self.hosts[port].owed >= sim::DEPTH;
                    self.reach(Target::CreditsSpent, spent);
                    if spent {
                        return;
                    }
                    self.hosts[port].linked.pop_front();
                    self.hosts[port].owed += usize::from(full);
                    match asked {
                        (at, "dev.stop") => {
                            self.reach(Target::StopAcrossSwitch, self.devices[at].switching);
                            self.control(at, "dev.stop");
                        }
                        (at, name @ ("dev.start" | "dev.restart")) => self.control(at, name),
                        (_, "board.first") => self.reach(Target::ReplyToAnnounced, self.announced),
                        (_, _) => {}
                    }
                }
            }
        }

        /// The steps a bench takes next, drawn toward the targets its state is near. Hosts read
        /// all they can after each step if `KEEP_UP`, and otherwise only when a step says.
        struct Benches<const KEEP_UP: bool>;

        impl<const KEEP_UP: bool> ReferenceStateMachine for Benches<KEEP_UP> {
            type State = Bench;
            type Transition = Step;

            fn init_state() -> BoxedStrategy<Bench> {
                (0..3usize, 1..4usize)
                    .prop_map(|(children, ports)| Bench {
                        children,
                        devices: vec![Acquiring::booted(0); children + 1],
                        hosts: vec![Listening::default(); ports],
                        announced: false,
                        reached: Vec::new(),
                        clock: 0,
                    })
                    .boxed()
            }

            fn transitions(bench: &Bench) -> BoxedStrategy<Step> {
                let (devices, ports) = (bench.devices.len(), bench.hosts.len());
                let near = |when: bool, weight: u32| if when { weight } else { 1 };
                let on = bench.devices.iter().any(|device| device.on);
                let due = bench
                    .devices
                    .iter()
                    .filter_map(|device| device.starts)
                    .min()
                    .map(|starts| starts.saturating_sub(bench.clock));
                let pending = due.is_some();
                let switching = bench.devices.iter().any(|device| device.switching);
                let staged = bench
                    .devices
                    .iter()
                    .any(|device| device.staged && device.switching);
                let asked = bench.hosts.iter().any(|host| !host.asked.is_empty());
                let since =
                    |at: usize| bench.devices[at].unforwarded.map(|rows| bench.clock - rows);
                let queued: Vec<usize> = (1..devices).filter(|&at| since(at).is_some()).collect();
                let ripe: Vec<usize> = (1..devices)
                    .filter(|&at| since(at).is_some_and(|ns| ns >= HEARTBEAT_INTERVAL))
                    .collect();
                let unforwarded = !queued.is_empty();
                let queued = if unforwarded { queued } else { vec![0] };
                let beaten = !ripe.is_empty();
                let ripe = if beaten { ripe } else { vec![0] };
                let lapping = bench.devices[0].on && bench.behind();
                let full = bench
                    .hosts
                    .iter()
                    .any(|host| host.unread >= samples(egress::SOCKET_BYTES));
                let at = move || (0..ports, 0..devices);
                let control =
                    || prop::sample::select(&["dev.start", "dev.stop", "dev.restart"][..]);
                let read = prop::sample::select(&["board.first", "board.count", "board.live"][..]);
                prop_oneof![
                    near(!on && !pending, 16) => (at(), control()).prop_map(|((port, at), name)| Step::Ask(port, at, name, Vec::new())),
                    2 => (at(), control()).prop_map(|((port, at), name)| Step::Send(port, at, name, Vec::new())),
                    near(switching, 6) => at().prop_map(|(port, at)| Step::Send(port, at, "dev.stop", Vec::new())),
                    near(bench.announced, 4) => (at(), read).prop_map(|((port, at), name)| Step::Send(port, at, name, Vec::new())),
                    3 => (at(), any::<u32>()).prop_map(|((port, at), value)| Step::Ask(port, at, "board.first", value.to_le_bytes().to_vec())),
                    near(asked, 4 + 8 * u32::from(switching)) => (0..ports).prop_map(Step::Deliver),
                    near(!KEEP_UP && full, 8) => (at(), sim::DEPTH / 2..=2 * sim::DEPTH).prop_map(|((port, at), count)| Step::Flood(port, at, count)),
                    near(on || pending, 8) => (0..devices, 1..30u32).prop_map(|(at, count)| Step::Sample(at, count)),
                    near(staged, 8) => (0..devices, 1..20u32).prop_map(|(at, count)| Step::Skip(at, count)),
                    near(on, 3) => (0..devices, 0..2usize, 1..=3u32, any::<bool>()).prop_map(|(at, stream, decimation, enabled)| Step::Retune(at, stream, decimation, enabled)),
                    near(on, 2) => (0..devices, 0..2usize).prop_map(|(at, stream)| Step::Rollover(at, stream)),
                    1 => (0..devices, -5..=5i32).prop_map(|(at, shift)| Step::Relabel(at, shift)),
                    1 => (at(), 2..6usize).prop_map(|((port, at), count)| Step::Restarts(port, at, count)),
                    2 => (0..2 * HEARTBEAT_INTERVAL).prop_map(Step::Wait),
                    near(pending, 8) => Just(Step::Wait(due.unwrap_or(0))),
                    near(!KEEP_UP && lapping, 4) => (samples(egress::DATA_FLOOR)..samples(egress::DATA_FLOOR) + 30).prop_map(|count| Step::Sample(0, count)),
                    near(!KEEP_UP, 6) => (0..ports, 1..32usize).prop_map(|(port, count)| Step::Read(port, count)),
                    near(!KEEP_UP, 6) => (0..devices, 1..32usize).prop_map(|(at, count)| Step::Forward(at, count)),
                    near(!KEEP_UP && unforwarded && !beaten, 6) => Just(Step::Wait(HEARTBEAT_INTERVAL)),
                    near(!KEEP_UP && beaten, 10) => (prop::sample::select(ripe), 1..32usize).prop_map(|(at, count)| Step::Forward(at, count)),
                    1 => (0..ports).prop_map(Step::Reconnect),
                    1 => (0..devices).prop_map(Step::Reboot),
                    near(!KEEP_UP && unforwarded, 4) => prop::sample::select(queued).prop_map(Step::Reboot),
                ]
                .boxed()
            }

            fn apply(mut bench: Bench, step: &Step) -> Bench {
                let behind = !KEEP_UP && bench.behind();
                match *step {
                    Step::Ask(port, at, name, _) => {
                        bench.hosts[port].asked.push_back((at, name));
                        while bench.deliver(port) {}
                        bench.announced |= name == "board.first";
                    }
                    Step::Restarts(port, at, count) => {
                        bench.hosts[port]
                            .asked
                            .extend((0..count).map(|_| (at, "dev.restart")));
                        while bench.deliver(port) {}
                    }
                    Step::Wait(ns) => bench.pass(ns),
                    Step::Send(port, at, name, _) => bench.hosts[port].asked.push_back((at, name)),
                    Step::Deliver(port) => {
                        bench.deliver(port);
                    }
                    Step::Flood(port, at, count) => {
                        bench.hosts[port]
                            .asked
                            .extend((0..count).map(|_| (at, "board.count")));
                        while bench.deliver(port) {}
                    }
                    Step::Sample(at, count) => {
                        let taken = (0..count)
                            .filter(|_| {
                                bench.pass(SECOND / u64::from(RATE));
                                bench.devices[at].on
                            })
                            .count();
                        let clock = bench.clock;
                        let device = &mut bench.devices[at];
                        device.staged |= taken > 0;
                        device.unforwarded = device.unforwarded.or((taken > 0).then_some(clock));
                        device.advance(taken as u32);
                        bench
                            .hosts
                            .iter_mut()
                            .for_each(|host| host.unread += taken as u32);
                    }
                    Step::Skip(at, count) => {
                        let device = &bench.devices[at];
                        bench.reach(
                            Target::GapBeforeSwitch,
                            device.on && device.staged && device.switching,
                        );
                        bench.clock += u64::from(count) * SECOND / u64::from(RATE);
                        let device = &mut bench.devices[at];
                        device.staged = false;
                        device.advance(count);
                    }
                    Step::Retune(at, ..) | Step::Rollover(at, _) => {
                        bench.reach(Target::ChangeWhileBehind, behind && bench.devices[at].on);
                        let device = &mut bench.devices[at];
                        device.switching |= device.on;
                    }
                    Step::Relabel(at, _) => {
                        bench.reach(Target::ChangeWhileBehind, behind && bench.devices[at].on)
                    }
                    Step::Read(port, _) => {
                        bench.reach(
                            Target::ReadAfterLap,
                            bench.hosts[port].unread > samples(egress::DATA_FLOOR),
                        );
                        let Listening { asked, linked, .. } =
                            core::mem::take(&mut bench.hosts[port]);
                        bench.hosts[port] = Listening {
                            asked,
                            linked,
                            ..Listening::default()
                        };
                        bench.read(port);
                    }
                    Step::Forward(at, _) => {
                        let clock = bench.clock;
                        let ahead = at > 0
                            && core::mem::take(&mut bench.devices[at].unforwarded)
                                .is_some_and(|rows| clock - rows >= HEARTBEAT_INTERVAL);
                        bench.reach(Target::ControlAheadOfRows, ahead);
                    }
                    Step::Reconnect(port) => bench.hosts[port] = Listening::default(),
                    Step::Reboot(at) => {
                        bench.reach(Target::RebootWhileBehind, behind);
                        bench.reach(
                            Target::RebootWithRowsAtHub,
                            at > 0 && bench.devices[at].unforwarded.is_some(),
                        );
                        bench.devices[at] = Acquiring::booted(bench.clock);
                        if at == 0 {
                            bench.hosts.fill(Listening::default());
                        }
                    }
                }
                let moved = !matches!(step, Step::Read(..) | Step::Reconnect(_));
                bench.hosts.iter_mut().for_each(|host| {
                    host.behind |= moved && !KEEP_UP;
                    host.owed *= usize::from(!KEEP_UP);
                    host.unread *= u32::from(!KEEP_UP);
                });
                bench
            }
        }

        /// The contract every host hears on a bench of `Benches<KEEP_UP>`.
        struct Contract<const KEEP_UP: bool>;

        impl<const KEEP_UP: bool> StateMachineTest for Contract<KEEP_UP> {
            type SystemUnderTest = World;
            type Reference = Benches<KEEP_UP>;

            /// A bench whose hosts, if they keep up, have heard each session open before asking.
            fn init_test(bench: &Bench) -> World {
                let mut world = World::new(bench.children, bench.hosts.len());
                if KEEP_UP {
                    world.settle();
                }
                world
            }

            fn apply(mut world: World, _: &Bench, step: Step) -> World {
                world.take(&step);
                if KEEP_UP {
                    world.keeps();
                }
                world
            }

            fn teardown(mut world: World, _: Bench) {
                world.answers_each_request_once();
                world.keeps();
            }
        }

        prop_state_machine! {
            #![proptest_config(ProptestConfig::with_cases(1024))]

            /// Hosts that keep up hear the contract kept after every step.
            #[test]
            fn a_device_keeps_the_contract_with_hosts_that_keep_up(sequential 1..60 => Contract<true>);

            /// Hosts that read when they choose, are lapped and reconnect hear it kept in every
            /// trace they hold.
            #[test]
            fn a_device_keeps_the_contract_with_hosts_that_fall_behind(sequential 1..60 => Contract<false>);
        }

        /// How many of a fixed sample of runs of `Benches<KEEP_UP>` reach each of `targets`.
        fn reached<const KEEP_UP: bool>(targets: &[Target]) -> Vec<(Target, usize)> {
            let mut runner = proptest::test_runner::TestRunner::deterministic();
            let cases = Benches::<KEEP_UP>::sequential_strategy(1..60);
            let runs: Vec<Vec<Target>> = (0..200)
                .map(|_| {
                    let (bench, steps, _) = cases.new_tree(&mut runner).unwrap().current();
                    steps.iter().fold(bench, Benches::<KEEP_UP>::apply).reached
                })
                .collect();
            targets
                .iter()
                .map(|&target| {
                    (
                        target,
                        runs.iter().filter(|run| run.contains(&target)).count(),
                    )
                })
                .collect()
        }

        /// Each target is reached in a tenth of the runs or more, by the machine that can reach it.
        #[test]
        fn every_target_is_reached() {
            let keeping = [
                Target::GapBeforeSwitch,
                Target::StopAcrossSwitch,
                Target::ReplyToAnnounced,
            ];
            let falling = [
                Target::ChangeWhileBehind,
                Target::ControlAheadOfRows,
                Target::RebootWhileBehind,
                Target::RebootWithRowsAtHub,
                Target::ReadAfterLap,
                Target::CreditsSpent,
            ];
            let reached = [reached::<true>(&keeping), reached::<false>(&falling)].concat();
            assert!(
                reached.iter().all(|&(_, runs)| runs >= 20),
                "runs of 200 per target: {reached:?}"
            );
        }

        /// Two writes sent at once reach a child whose UART is busy with the first's announcement,
        /// so the second's announcement leaves ahead of the first's reply.
        #[test]
        fn a_child_announces_a_second_write_ahead_of_the_first_s_reply() {
            let mut world = World::new(1, 1);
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
            let mut world = World::new(0, 1);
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
            let mut world = World::new(0, 2);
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
            let mut world = World::new(0, 1);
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

        /// A device opens its session with a heartbeat and then its record, which declares the
        /// revision the contract holds it to.
        #[test]
        fn a_device_declares_the_revision_it_keeps_as_it_boots() {
            let mut world = World::alone();
            world.settle();
            let views = world.views();
            assert_eq!(views[0].header.ptype, PacketType::HEARTBEAT);
            let Some((Metadata::Device(record), _)) = Metadata::parse(views[1].payload) else {
                panic!("the device record follows the heartbeat");
            };
            assert_eq!(record.protocol, twinleaf_proto::PROTOCOL);
            assert_eq!(record.n_streams, 2);
        }

        /// A stop sends each stream's staged rows and then the record that closes its segment, and
        /// a restart's next segment says a start opened it, where a switch's does not.
        #[test]
        fn a_stop_closes_each_stream_after_its_last_row() {
            let mut world = World::alone();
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
            let mut world = World::alone();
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
            let mut world = World::alone();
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
            let mut world = World::alone();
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
                let mut world = World::alone();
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
                let mut world = World::alone();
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
                let mut world = World::alone();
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
            let mut world = World::alone();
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
