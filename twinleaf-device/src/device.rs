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
//! table holds is a [`Std`] the device answers itself; a position past it is
//! the board's own, and a [`Group`] is walked to it. A board's own entries are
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
use crate::rpc::{self as table, put, read, Access, Kind, Reply, RpcSpec, Std, STANDARD};
use crate::rpc::{describe, finite, hash_with, Atomic, Changed, GroupFacts, Persisted, Relation};
use crate::rpc::{Computed, Initial, Limit, Scalar, Setting, Text, Unlimited, REPLY_MAX, UID_SIZE};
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

/// A bit for each table entry a host or task moved since boot.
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

/// An RPC whose answer comes from something the device does not own.
#[allow(clippy::large_enum_variant)]
pub enum Deferred {
    /// The flash: `dev.firmware.*` and `dev.conf.*`.
    Flash(FlashOp),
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
    /// An RPC handed to whoever answers it, with who to answer.
    pub deferred: Option<(Pending<'p>, Deferred)>,
    /// The reply is written: flush the port that asked, then reset.
    pub reboot: bool,
    /// What the platform's own logging is gated on from here on.
    pub loglevel: LogLevel,
    /// What the device has to say on the platform's own log.
    pub log: Option<(LogLevel, &'static str)>,
}

impl<'p> Actions<'p> {
    fn defer(&mut self, pending: Pending<'p>, work: Deferred) {
        self.deferred = Some((pending, work));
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

/// The standard settings a host writes, kept beside the board's own and committed as theirs are.
struct Standard {
    /// Seconds after boot the acquisition starts on its own, or never at zero.
    autostart: Setting<u8>,
    loglevel: Setting<u8>,
    /// Nanoseconds the wire carrying a parent's PPS delays it.
    sync_delay: Setting<f32>,
    /// Milliseconds the carousel takes for a pass, or never at zero.
    broadcast_period: Setting<u16>,
}

impl Standard {
    /// Each at the value a boot starts from.
    fn new() -> Self {
        Self {
            autostart: Setting::new("dev.autostart", DEFAULT_AUTOSTART).persistent(),
            loglevel: Setting::new("dev.loglevel", DEFAULT_LOGLEVEL.value()),
            sync_delay: Setting::new("sync.delay", 0.0).checked(finite).persistent(),
            broadcast_period: Setting::new(
                "dev.metadata.broadcast.period",
                DEFAULT_BROADCAST_PERIOD,
            )
            .persistent(),
        }
    }
}

impl Group for Standard {
    fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
        visit(Entry::Setting(&mut self.autostart));
        visit(Entry::Setting(&mut self.loglevel));
        visit(Entry::Setting(&mut self.sync_delay));
        visit(Entry::Setting(&mut self.broadcast_period));
    }
}

/// The one owner of a device and its settings.
pub struct Device<S: Group> {
    /// Who the device is.
    pub identity: Identity,
    /// Which boot this is.
    pub session: SessionId,
    table: &'static [RpcSpec],
    /// Whether `dev.priv` has unlocked this session: not persisted, and false
    /// at every boot.
    privileged: bool,
    /// The password `dev.priv` takes, which is never announced or broadcast.
    password: Setting<Text<PASSWORD_MAX>>,
    standard: Standard,
    carousel: metadata::Carousel,
    settings: S,
    next_beat: u64,
    /// The nanosecond the device came up, which `dev.systime`, `dev.uptime`
    /// and `dev.lifetime` count from.
    booted_ns: u64,
    /// Whole powered-on hours restored once at boot.
    lifetime_hours: u32,
    /// `dev.lifetime`, moved to the restored hours plus this boot's at each refresh.
    lifetime: Setting<u32, Computed>,
    settings_version: u32,
    /// When a persistent cell last moved with no save since.
    dirty_since: Option<u64>,
    /// The persistent entries a host or task moved since boot.
    stores: Moved,
    /// What the platform last published for `sync.status`.
    time_status: u8,
    /// `sync.status`, moved to what the platform published at each refresh.
    sync_status: Setting<u8, Computed>,
}

impl<S: Group> Device<S> {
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
            "a device's table has room for its entries"
        );
        let mut device = Self {
            identity,
            session,
            table,
            privileged: false,
            password: Setting::new("dev.priv.password", Text::from(password)).persistent(),
            standard: Standard::new(),
            carousel: metadata::Carousel::default(),
            settings,
            next_beat: 0,
            booted_ns: now_ns,
            lifetime_hours: 0,
            lifetime: Setting::new("dev.lifetime", 0).read_only(),
            settings_version: 0,
            dirty_since: None,
            stores: [0; TABLE_MAX / 32],
            time_status: 0,
            sync_status: Setting::new("sync.status", 0).read_only(),
        };
        device.open(now_ns, streams, lanes);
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
        LogLevel::new(self.standard.loglevel.get())
    }

    /// `dev.autostart`, for the platform's acquisition to wait out.
    pub fn autostart(&self) -> u8 {
        self.standard.autostart.get()
    }

    /// `sync.delay`, for the platform's synchronizer to take off a parent's edges.
    pub fn sync_delay_ns(&self) -> f32 {
        self.standard.sync_delay.get()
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
                let outcome = image.and_then(|image| self.restore(image, lanes));
                let repaired = self.commit(
                    now_ns,
                    &mut announcements(&mut *lanes),
                    |settings, _, to| {
                        (to.publishes, to.owes) = (true, false);
                        let mut repaired = Ok(());
                        settings.leaves(&mut |leaf| repaired = repaired.and(repair(leaf, to)));
                        to.settle(settings);
                        repaired
                    },
                );
                actions.log = Some(match (outcome, repaired) {
                    (Ok(()), Err(Refusal { why, .. })) => match why.pieces().next() {
                        None => (
                            LogLevel::WARNING,
                            "a saved group broke its rule and is back at its defaults",
                        ),
                        Some(first) => (LogLevel::WARNING, first),
                    },
                    (Ok(()), Ok(())) => (LogLevel::INFO, "restored the saved configuration"),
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
                self.refresh(now_ns, &mut announcements(&mut *lanes));
                self.request(streams, packet, now_ns, lanes, &mut actions)
            }
            Input::Packet(_) => {}
        }
        actions.loglevel = self.loglevel();
        actions
    }

    /// Answer one request, resolved to a table position once. A method the
    /// table declares an action refuses an argument, as libtio firmware does.
    fn request<'p>(
        &mut self,
        streams: &(impl Streams + ?Sized),
        packet: PacketView<'p>,
        now_ns: u64,
        lanes: &mut (impl Lanes + ?Sized),
        actions: &mut Actions<'p>,
    ) {
        let routing = packet.routing;
        let Some(request) = Request::parse(packet.payload) else {
            let pending = Pending {
                id: RpcRequestId::new(0),
                routing,
            };
            return answer(pending, Err(RpcError::Malformed), &mut to(lanes));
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
            return answer(pending, Err(RpcError::NotFound), &mut to(lanes));
        };
        let args = request.args;
        if spec.method == table::Method::Action && !args.is_empty() {
            return answer(pending, Err(RpcError::ArgsSize), &mut to(lanes));
        }
        let since_boot_ns = now_ns.saturating_sub(self.booted_ns);
        let hw_rev = self.identity.hw_rev.map(u16::to_le_bytes);
        let mut reply = Reply::new();
        let result: Result<(), Refusal> = match Std::at(index) {
            None => match self.entry(index - STANDARD.len(), args, now_ns, &mut reply, lanes) {
                Some(result) => result,
                None => return actions.call = Some((pending, spec.name, args)),
            },
            Some(std) => match std {
                Std::Metadata => metadata::reply(self.record(streams), streams, args, &mut reply),
                Std::Systime => read(&mut reply, args, &since_boot_ns.to_le_bytes()),
                Std::Reboot => {
                    self.log(
                        LogLevel::WARNING,
                        0,
                        "rebooting at a host's request",
                        &mut events(lanes),
                    );
                    actions.reboot = true;
                    actions.log = Some((LogLevel::INFO, "reboot requested"));
                    Ok(())
                }
                Std::Loglevel | Std::Autostart | Std::SyncDelay | Std::BroadcastPeriod => self
                    .commit(now_ns, &mut announcements(lanes), |_, standard, to| {
                        let named =
                            &mut |standard: &mut Standard, visit: &mut dyn FnMut(&mut dyn Cell)| {
                                standard.entries(&mut |entry| match entry {
                                    Entry::Setting(cell) if cell.name() == spec.name => visit(cell),
                                    Entry::Setting(_)
                                    | Entry::View(_)
                                    | Entry::Diagnostic(_)
                                    | Entry::Action(_) => {}
                                })
                            };
                        to.write(standard, named, args, &mut reply)
                    })
                    .map_err(|Refusal { error, .. }| error),
                Std::Name => read(&mut reply, args, self.identity.name.as_bytes()),
                Std::Model => declared(&mut reply, args, self.identity.model.map(str::as_bytes)),
                Std::Uid => declared(&mut reply, args, self.identity.uid.map(|uid| &uid[..])),
                Std::Serial => read(&mut reply, args, self.identity.serial.as_bytes()),
                Std::Revision => {
                    declared(&mut reply, args, hw_rev.as_ref().map(|bytes| &bytes[..]))
                }
                Std::Desc => read(&mut reply, args, self.identity.desc.as_bytes()),
                Std::Session => read(&mut reply, args, &self.session.to_le_bytes()),
                Std::Mcu => declared(&mut reply, args, self.identity.mcu.map(str::as_bytes)),
                Std::FirmwareSerial => read(&mut reply, args, self.identity.firmware.as_bytes()),
                Std::ConfLoad => return actions.defer(pending, Deferred::Flash(FlashOp::ConfLoad)),
                Std::ConfSave => match self.save() {
                    Ok(image) => {
                        self.dirty_since = None;
                        return actions.defer(pending, Deferred::Flash(FlashOp::ConfSave(image)));
                    }
                    Err(error) => Err(error),
                },
                Std::ConfReset => {
                    return actions.defer(pending, Deferred::Flash(FlashOp::ConfReset))
                }
                Std::Uptime => read(
                    &mut reply,
                    args,
                    &u32::try_from(since_boot_ns / NANOS_PER_SECOND)
                        .unwrap_or(u32::MAX)
                        .to_le_bytes(),
                ),
                Std::Lifetime => self.lifetime.rpc(args, &mut reply).map(drop),
                Std::Upload => match Reply::from_slice(args) {
                    Ok(chunk) => {
                        return actions.defer(pending, Deferred::Flash(FlashOp::Upload(chunk)))
                    }
                    Err(_) => Err(RpcError::ArgsSize),
                },
                Std::Upgrade => return actions.defer(pending, Deferred::Flash(FlashOp::Upgrade)),
                Std::RpcName => table::name(table, self.privileged, args, &mut reply),
                Std::RpcId => table::id(table, self.privileged, args, &mut reply),
                Std::RpcInfo => table::info(table, self.privileged, args, &mut reply),
                Std::RpcList => table::list(table, self.privileged, args, false, &mut reply),
                Std::RpcListInfo => table::list(table, self.privileged, args, true, &mut reply),
                Std::RpcMatch => table::match_name(table, self.privileged, args, &mut reply),
                Std::RpcHash => read(&mut reply, args, &self.hash().to_le_bytes()),
                Std::Description => self.description(args, &mut reply),
                Std::Start => return actions.defer(pending, Deferred::Acquire(SyncRequest::Start)),
                Std::Stop => return actions.defer(pending, Deferred::Acquire(SyncRequest::Stop)),
                Std::Restart => {
                    return actions.defer(pending, Deferred::Acquire(SyncRequest::Restart))
                }
                Std::Abort => return actions.defer(pending, Deferred::Flash(FlashOp::Abort)),
                Std::SettingsVersion => {
                    read(&mut reply, args, &self.settings_version.to_le_bytes())
                }
                Std::SyncStatus => self.sync_status.rpc(args, &mut reply).map(drop),
                Std::Priv => self.unlock(args, now_ns, &mut reply, lanes),
                Std::PrivLock => {
                    self.privileged = false;
                    self.announce_hash(lanes);
                    self.refresh(now_ns, &mut announcements(lanes));
                    Ok(())
                }
                Std::PrivPassword => match args {
                    [] => Err(RpcError::WriteOnly),
                    _ => {
                        let mut value = Reply::new();
                        match self.password.rpc(args, &mut value) {
                            Ok(Changed::Changed) => {
                                self.dirty_since = Some(now_ns);
                                mark(&mut self.stores, self.table, self.password.name());
                                Ok(())
                            }
                            Ok(Changed::Unchanged) => Ok(()),
                            Err(error) => Err(error),
                        }
                    }
                },
            }
            .map_err(Refusal::from),
        };
        answer(pending, result.map(|()| reply.as_slice()), &mut to(lanes));
    }

    /// `dev.priv`: a read says whether the session is unlocked, and a write
    /// takes the password. A board that names no password opens no session. An unlock announces
    /// `rpc.hash` and then every privileged entry's value, ahead of its reply.
    fn unlock(
        &mut self,
        args: &[u8],
        now_ns: u64,
        out: &mut Reply,
        lanes: &mut (impl Lanes + ?Sized),
    ) -> Result<(), RpcError> {
        let password = self.password.get();
        if args.is_empty() {
            return put(out, &[u8::from(self.privileged)]);
        }
        if password.as_bytes().is_empty() {
            return Err(RpcError::State);
        }
        if args != password.as_bytes() {
            return Err(RpcError::Invalid);
        }
        if core::mem::replace(&mut self.privileged, true) {
            return Ok(());
        }
        self.announce_hash(lanes);
        let mut lane = announcements(&mut *lanes);
        let version = &mut self.settings_version;
        self.settings.entries(&mut |entry| {
            let spec = entry.spec();
            if !spec.access.is_privileged() || !spec.access.contains(Access::ANNOUNCED) {
                return;
            }
            let mut value = Reply::new();
            let read = match entry {
                Entry::Setting(cell) => cell.rpc(&[], &mut value).map(drop),
                Entry::View(view) => view.read(&mut value),
                Entry::Diagnostic(_) | Entry::Action(_) => return,
            };
            if read.is_ok() {
                announce(version, &mut lane, spec.name, &value);
            }
        });
        self.refresh(now_ns, &mut announcements(lanes));
        Ok(())
    }

    /// Announces `rpc.hash`, which a lock and an unlock each move.
    fn announce_hash(&mut self, lanes: &mut (impl Lanes + ?Sized)) {
        let hash = self.hash().to_le_bytes();
        let version = &mut self.settings_version;
        announce(version, &mut announcements(lanes), "rpc.hash", &hash);
    }

    /// The entry that owns the board entry at `position`, or the request a view of it moves,
    /// when that entry is true: the device moves it then, and refuses a host's write.
    fn owner(&mut self, position: usize) -> Option<&'static str> {
        let named = |name| self.table.iter().find(|spec| spec.name == name);
        let spec = self.table.get(STANDARD.len() + position)?;
        let written = match spec.facts.relation {
            Relation::ViewOf(request) => named(request)?,
            Relation::None
            | Relation::UpperLimitOf(_)
            | Relation::LowerLimitOf(_)
            | Relation::OwnedBy(_) => spec,
        };
        let owner = match written.facts.relation {
            Relation::OwnedBy(owner) => owner,
            Relation::None
            | Relation::ViewOf(_)
            | Relation::UpperLimitOf(_)
            | Relation::LowerLimitOf(_) => return None,
        };
        let at = self.table.iter().position(|spec| spec.name == owner)?;
        let mut value = Reply::new();
        nth(
            &mut self.settings,
            at.checked_sub(STANDARD.len())?,
            &mut |entry| {
                let _ = match entry {
                    Entry::Setting(cell) => cell.rpc(&[], &mut value).map(drop),
                    Entry::View(view) => view.read(&mut value),
                    Entry::Diagnostic(diagnostic) => diagnostic.read(&mut value),
                    Entry::Action(_) => Ok(()),
                };
            },
        );
        (value == [1]).then_some(owner)
    }

    /// Answer the board's own entry at `position`, announcing a write and then the reports it
    /// moved to the asking port ahead of its reply. `None` is a position it does not reach.
    /// A write the group's rule refuses is taken back before anyone sees it, and a write to an
    /// entry its owner holds is refused naming the owner, if the session hears it.
    fn entry(
        &mut self,
        position: usize,
        args: &[u8],
        now_ns: u64,
        out: &mut Reply,
        lanes: &mut (impl Lanes + ?Sized),
    ) -> Option<Result<(), Refusal>> {
        let owned = match args {
            [] => None,
            _ => self.owner(position),
        };
        if let Some(owner) = owned {
            return Some(Err(Refusal {
                error: RpcError::ReadOnly,
                why: named(self.table, self.privileged, owner),
                privileged: false,
            }));
        }
        let mut staged = Reply::new();
        let committed = self.commit(now_ns, &mut announcements(lanes), |settings, _, to| {
            let mut found = None;
            nth(settings, position, &mut |entry| {
                found = Some(match entry {
                    Entry::Setting(_) => put(&mut staged, args).map(|()| true),
                    Entry::View(view) => match args {
                        [] => Ok(false),
                        _ => view.put(args, &mut staged).map(|()| true),
                    },
                    Entry::Diagnostic(diagnostic) => match args {
                        [] => diagnostic.read(out).map(|()| false),
                        _ => Err(RpcError::ReadOnly),
                    },
                    Entry::Action(action) => {
                        to.publishes = true;
                        action.run(to).map(|()| false)
                    }
                });
            });
            let committed = match found? {
                Ok(true) => to.write(
                    settings,
                    &mut |settings, visit| {
                        nth(settings, position, &mut |entry| match entry {
                            Entry::Setting(cell) => visit(cell),
                            Entry::View(view) => visit(view.request()),
                            Entry::Diagnostic(_) | Entry::Action(_) => {}
                        })
                    },
                    &staged,
                    out,
                ),
                Ok(false) => Ok(()),
                Err(error) => Err(Refusal::from(error)),
            };
            if to.publishes || committed.is_err() {
                to.settle(settings);
            }
            Some(committed)
        })?;
        let mut read = Ok(());
        nth(&mut self.settings, position, &mut |entry| {
            if let Entry::View(view) = entry {
                out.clear();
                read = view.read(out);
            }
        });
        Some(committed.and(read.map_err(Refusal::from)))
    }

    /// What `dev.conf.save` hands the flash to merge into what it stores: the standard settings,
    /// and every persistent cell of each group a host or task moved a cell of since boot.
    fn save(&mut self) -> Result<Entries, RpcError> {
        let Self {
            password,
            standard,
            settings,
            stores,
            table,
            ..
        } = self;
        let mut image = Entries::new();
        let mut outcome = Ok(());
        let mut store = |group: &mut dyn Group, every: bool| {
            let mut moved = every;
            group.entries(&mut |entry| match entry {
                Entry::Setting(cell) => {
                    let at = table.iter().position(|spec| spec.name == cell.name());
                    moved |= at.is_some_and(|at| stores[at / 32] & 1 << (at % 32) != 0);
                }
                Entry::View(_) | Entry::Diagnostic(_) | Entry::Action(_) => {}
            });
            if !moved {
                return;
            }
            group.entries(&mut |entry| match entry {
                Entry::Setting(cell)
                    if every || cell.spec().access.contains(Access::PERSISTENT) =>
                {
                    outcome = outcome.and(conf::encode([cell as &mut dyn Persisted], &mut image));
                }
                Entry::Setting(_) | Entry::View(_) | Entry::Diagnostic(_) | Entry::Action(_) => {}
            });
        };
        store(password, false);
        store(standard, true);
        settings.leaves(&mut |leaf| store(leaf, false));
        outcome.map(|()| image)
    }

    /// Give every setting the value `image` stores under its name, announcing
    /// each one that moved where every port sees it.
    fn restore(&mut self, image: &[u8], lanes: &mut (impl Lanes + ?Sized)) -> Result<(), RpcError> {
        let Self {
            settings,
            standard,
            settings_version,
            password,
            table,
            privileged,
            ..
        } = self;
        let mut outcome = conf::load([password as &mut dyn Persisted], image, |_, _| {});
        let mut load = |entry: Entry<'_>| {
            let Entry::Setting(cell) = entry else {
                return;
            };
            let mut lane = announcements(&mut *lanes);
            let loaded = conf::load([cell as &mut dyn Persisted], image, |name, reply| {
                if heard(table, *privileged, name) {
                    announce(settings_version, &mut lane, name, reply)
                }
            });
            if loaded.is_err() {
                outcome = loaded;
            }
        };
        standard.entries(&mut load);
        settings.entries(&mut load);
        outcome
    }

    /// Send `message` as a LOG packet, unless `level` is beneath the
    /// threshold `dev.loglevel` holds. A message too long for one packet is
    /// truncated at a character boundary.
    pub fn log(&self, level: LogLevel, data: u32, message: &str, out: &mut impl Sink) {
        if level.value() > self.standard.loglevel.get() {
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

    /// Answer a setting's RPC at `now_ns`, committing a write as a board entry's is.
    pub fn apply<T: Scalar>(
        &mut self,
        setting: &mut Setting<T>,
        args: &[u8],
        now_ns: u64,
        out: &mut impl Sink,
    ) -> Result<Reply, RpcError> {
        let mut reply = Reply::new();
        self.commit(now_ns, out, |_, _, to| {
            to.write(
                setting,
                &mut |setting, visit| visit(setting),
                args,
                &mut reply,
            )
        })
        .map_err(|Refusal { error, .. }| error)?;
        Ok(reply)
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
        self.password.reset();
        self.standard = Standard::new();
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
        u64::from(self.standard.broadcast_period.get()) * NANOS_PER_MILLI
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

    /// When [`Device::tick`] next has something to send or save.
    pub fn deadline(&self) -> u64 {
        let save = self
            .dirty_since
            .map_or(u64::MAX, |at| at + AUTOSAVE_INTERVAL);
        self.next_beat
            .min(save)
            .min(self.carousel.deadline(self.pass_ns()))
    }

    /// Bring the reports up to date, announcing into `out` what moved and publishing it.
    pub(crate) fn refresh(&mut self, now_ns: u64, out: &mut dyn Sink) {
        self.commit(now_ns, out, |settings, _, to| to.settle(settings));
    }

    /// Carry out `change` on the settings through an announcer into `out`, owing a save for a
    /// persistent entry it moves, then bring the device's own reports up to date.
    fn commit<R>(
        &mut self,
        now_ns: u64,
        out: &mut dyn Sink,
        change: impl FnOnce(&mut S, &mut Standard, &mut Announcer<'_>) -> R,
    ) -> R {
        let hours = u32::try_from(now_ns.saturating_sub(self.booted_ns) / NANOS_PER_HOUR)
            .unwrap_or(u32::MAX)
            .saturating_add(self.lifetime_hours);
        let mut to = Announcer {
            version: &mut self.settings_version,
            dirty_since: &mut self.dirty_since,
            stores: &mut self.stores,
            now_ns,
            table: self.table,
            unlocked: self.privileged,
            events: out,
            moved: false,
            publishes: false,
            owes: true,
        };
        let changed = change(&mut self.settings, &mut self.standard, &mut to);
        let _ = to.set(&mut self.lifetime, hours);
        let _ = to.set(&mut self.sync_status, self.time_status);
        changed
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

/// Visit the entry at `position` in `group`'s table order, if it reaches that far.
fn nth(group: &mut (impl Group + ?Sized), position: usize, visit: &mut dyn FnMut(Entry<'_>)) {
    let mut seen = 0;
    group.entries(&mut |entry| {
        if seen == position {
            visit(entry);
        }
        seen += 1;
    });
}

/// A read-only property a platform may not have.
fn declared(out: &mut Reply, args: &[u8], value: Option<&[u8]>) -> Result<(), RpcError> {
    read(out, args, value.ok_or(RpcError::State)?)
}

/// Answer a cell's RPC, keeping what it held in `before`, and name it and its
/// access if a write moved it.
fn stage(
    cell: &mut dyn Cell,
    args: &[u8],
    before: &mut Reply,
    out: &mut Reply,
) -> Result<Option<(&'static str, Access)>, RpcError> {
    cell.save(before)?;
    Ok(match cell.rpc(args, out)? {
        Changed::Changed => Some((cell.name(), cell.spec().access)),
        Changed::Unchanged => None,
    })
}

/// Mark the entry of `table` called `name` as moved.
fn mark(stores: &mut Moved, table: &[RpcSpec], name: &str) {
    if let Some(at) = table.iter().position(|spec| spec.name == name) {
        stores[at / 32] |= 1 << (at % 32);
    }
}

/// Whether a session, `unlocked` or not, hears `name` announced: a privileged entry of `table`
/// only once unlocked.
fn heard(table: &[RpcSpec], unlocked: bool, name: &str) -> bool {
    unlocked
        || !table
            .iter()
            .any(|spec| spec.name == name && spec.access.is_privileged())
}

/// `name` as a session, `unlocked` or not, reads it: [`PRIVILEGED`] for a privileged entry of
/// `table`, locked.
fn named(table: &[RpcSpec], unlocked: bool, name: &'static str) -> Reason {
    match heard(table, unlocked, name) {
        true => name.into(),
        false => PRIVILEGED.into(),
    }
}

/// Count a change and send it as a SETTING packet numbered with the count,
/// carrying the value as the RPC of `name` replies it.
fn announce(version: &mut u32, out: &mut impl Sink, name: &str, reply: &[u8]) {
    *version = version.wrapping_add(1);
    let setting = Announcement {
        name: name.as_bytes(),
        seq: Some(*version),
        reply,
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

// The table a device answers: what the device answers itself, then one group
// per stream, then the board's own. A group is a single ordered list, walked
// by handing each entry to a visitor, so an entry may borrow the group it came
// from and still be the only borrow alive.

/// A group of table entries, in the order their ids follow one another.
///
/// Entries are visited one at a time rather than collected, so an entry may
/// borrow the group it came from and still be the only borrow alive. What a
/// task reads is assembled from several cells, so publication is the group's
/// rather than the cell's.
pub trait Group {
    /// Every entry this group adds, in table order.
    fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>));

    /// Every group this one states, each parent ahead of its children, in the same order at
    /// every call. A description holds them, and the edges and outputs each states.
    fn groups(&self, visit: &mut dyn FnMut(&'static GroupFacts)) {
        let _ = visit;
    }

    /// Hand every task that reads one of these what they now say.
    fn publish(&self) {}

    /// Move the read-only settings to what the tasks and shares behind them now say, announcing
    /// each that moved; a device repeats it until a pass moves nothing, then publishes.
    fn refresh(&mut self, to: &mut Announcer<'_>) {
        let _ = to;
    }

    /// Refuse a combination of these settings no hardware can run, naming what limits it.
    fn check(&self) -> Result<(), Refusal> {
        Ok(())
    }

    /// A combination of these settings no plan runs, which a write is kept for all the same: the
    /// group keeps publishing the last plan that ran and reports the conflict until a write clears it.
    fn hold(&self) -> Result<(), Refusal> {
        Ok(())
    }

    /// Visit each group whose rule holds on its own, the unit a restore repairs and a save stores
    /// whole. A group of groups visits each child's, so one broken rule resets only its own.
    fn leaves(&mut self, visit: &mut dyn FnMut(&mut dyn Group))
    where
        Self: Sized,
    {
        visit(self)
    }
}

/// Put a group whose restored settings its rule refuses or holds back at its defaults.
fn repair(group: &mut dyn Group, to: &mut Announcer<'_>) -> Result<(), Refusal> {
    let refused = group.check().and(group.hold());
    let mut reset = Ok(());
    if refused.is_err() {
        group.entries(&mut |entry| {
            if let Entry::Setting(cell) = entry {
                reset = reset.and(to.reset(cell));
            }
        });
    }
    refused
        .map_err(|refusal| Refusal {
            why: to.shown(refusal),
            ..refusal
        })
        .and(reset.map_err(Refusal::from))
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

impl From<RpcError> for Refusal {
    fn from(error: RpcError) -> Self {
        Self {
            error,
            why: Reason::NONE,
            privileged: false,
        }
    }
}

/// Constraints the settings break, named: out of range together.
impl From<Reason> for Refusal {
    fn from(why: Reason) -> Self {
        Self {
            error: RpcError::Range,
            why,
            privileged: false,
        }
    }
}

/// A constraint the settings break, named.
impl From<&'static str> for Refusal {
    fn from(why: &'static str) -> Self {
        Reason::from(why).into()
    }
}

/// A device that adds nothing to the standard table and the streams'.
pub struct NoSettings;

impl Group for NoSettings {
    fn entries(&mut self, _visit: &mut dyn FnMut(Entry<'_>)) {}
}

impl<T: Scalar, I: Initial<T>> Group for Setting<T, I> {
    fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
        visit(Entry::Setting(self));
    }

    fn publish(&self) {
        Setting::publish(self);
    }
}

/// One entry a board adds to the RPC table, and what answers it.
pub enum Entry<'a> {
    /// A value a host reads and writes; a write is announced.
    Setting(&'a mut dyn Cell),
    /// A value computed from one of the group's requests, which a write moves; never persisted.
    View(&'a mut dyn View),
    /// A developer's number, read when asked and never announced.
    Diagnostic(&'a dyn Diagnostic),
    /// Something the device does, which may move several settings.
    Action(&'a mut dyn Action),
}

impl Entry<'_> {
    /// The table entry it declares, a diagnostic's always privileged and unannounced.
    pub fn spec(&self) -> RpcSpec {
        match self {
            Self::Setting(cell) => cell.spec(),
            Self::View(view) => view.spec(),
            Self::Diagnostic(diagnostic) => {
                RpcSpec::prop(diagnostic.name(), diagnostic.kind(), Access::READ).privileged()
            }
            Self::Action(action) => action.spec(),
        }
    }
}

/// A setting cell the device reads, writes, announces, and persists.
pub trait Cell: Persisted {
    /// Its table entry.
    fn spec(&self) -> RpcSpec;

    /// Answer its RPC into `out`, saying whether the value moved.
    fn rpc(&mut self, args: &[u8], out: &mut Reply) -> Result<Changed, RpcError>;

    /// Go back to its compiled default, encoding it into `out`.
    fn reset(&mut self, out: &mut Reply) -> Result<Changed, RpcError>;
}

impl<T: Scalar, I: Initial<T>> Cell for Setting<T, I> {
    fn spec(&self) -> RpcSpec {
        Setting::spec(self)
    }

    fn rpc(&mut self, args: &[u8], out: &mut Reply) -> Result<Changed, RpcError> {
        Setting::rpc(self, args, out)
    }

    fn reset(&mut self, out: &mut Reply) -> Result<Changed, RpcError> {
        let before = self.get();
        Setting::reset(self);
        self.get().encode(out)?;
        Ok(match before == self.get() {
            true => Changed::Unchanged,
            false => Changed::Changed,
        })
    }
}

/// A value a group's [`refresh`](Group::refresh) computes from its requests, which a host
/// writes by moving exactly one of them; [`Writable`] is the typed one.
pub trait View {
    /// Its table entry.
    fn spec(&self) -> RpcSpec;

    /// Encode the value it holds into `out`.
    fn read(&self, out: &mut Reply) -> Result<(), RpcError>;

    /// The one request a write moves, which the group lists as a setting of its own.
    fn request(&mut self) -> &mut dyn Cell;

    /// Encode into `out` what a write of `args` gives the request, as the request's RPC takes it.
    fn put(&self, args: &[u8], out: &mut Reply) -> Result<(), RpcError>;
}

/// A request whose write is held within `limit`, the caps and floors other requests set it.
pub struct Limited<'a, T: Scalar, L> {
    setting: &'a mut Setting<T>,
    limit: L,
}

impl<'a, T: Scalar, L: Limit<T>> Limited<'a, T, L> {
    /// `setting`, a write held within `limit`.
    pub fn new(setting: &'a mut Setting<T>, limit: L) -> Self {
        Self { setting, limit }
    }
}

impl<T: Scalar, L: Limit<T>> Persisted for Limited<'_, T, L> {
    fn name(&self) -> &'static str {
        self.setting.name()
    }

    fn save(&mut self, out: &mut Reply) -> Result<(), RpcError> {
        Persisted::save(self.setting, out)
    }

    fn load(&mut self, value: &[u8], out: &mut Reply) -> Result<Changed, RpcError> {
        Persisted::load(self.setting, value, out)
    }
}

impl<T: Scalar, L: Limit<T>> Cell for Limited<'_, T, L> {
    fn spec(&self) -> RpcSpec {
        Setting::spec(self.setting)
    }

    fn rpc(&mut self, args: &[u8], out: &mut Reply) -> Result<Changed, RpcError> {
        self.setting.rpc_within(args, out, self.limit)
    }

    fn reset(&mut self, out: &mut Reply) -> Result<Changed, RpcError> {
        Cell::reset(self.setting, out)
    }
}

/// A view that reads what `view` holds, and gives `request` what `put` makes of a written value.
pub struct Writable<'a, V: Scalar, R: Scalar, P, L> {
    view: &'a Setting<V, Computed>,
    request: Limited<'a, R, L>,
    put: P,
}

impl<'a, V: Scalar, R: Scalar, P: Fn(V) -> R, L: Limit<R>> Writable<'a, V, R, P, L> {
    /// `view`, written through `request` held within `limit`.
    pub fn new(
        view: &'a Setting<V, Computed>,
        request: &'a mut Setting<R>,
        limit: L,
        put: P,
    ) -> Self {
        Self {
            view,
            request: Limited::new(request, limit),
            put,
        }
    }
}

impl<V: Scalar, R: Scalar, P: Fn(V) -> R, L: Limit<R>> View for Writable<'_, V, R, P, L> {
    fn spec(&self) -> RpcSpec {
        let spec = RpcSpec::prop(self.view.name(), V::KIND, Access::RW)
            .announced()
            .described(self.view.facts());
        match self.request.spec().access.is_privileged() {
            true => spec.privileged(),
            false => spec,
        }
    }

    fn read(&self, out: &mut Reply) -> Result<(), RpcError> {
        self.view.get().encode(out)
    }

    fn request(&mut self) -> &mut dyn Cell {
        &mut self.request
    }

    fn put(&self, args: &[u8], out: &mut Reply) -> Result<(), RpcError> {
        (self.put)(V::decode(args)?).encode(out)
    }
}

/// A diagnostic `read` computes when asked, typed so its entry and reply agree;
/// see [the five channels](crate#channels) for when a value is one.
pub struct Probe<T: Scalar> {
    name: &'static str,
    read: Read<T>,
}

/// Where a probe's value comes from.
enum Read<T: Scalar> {
    Computed(fn() -> T),
    Atomic(&'static dyn Atomic<T>),
}

impl<T: Scalar> Probe<T> {
    /// `name`, answered with what `read` returns.
    pub const fn new(name: &'static str, read: fn() -> T) -> Self {
        Self {
            name,
            read: Read::Computed(read),
        }
    }

    /// `name`, answered with what `atomic` holds.
    pub const fn atomic(name: &'static str, atomic: &'static dyn Atomic<T>) -> Self {
        Self {
            name,
            read: Read::Atomic(atomic),
        }
    }
}

impl<T: Scalar> Diagnostic for Probe<T> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn kind(&self) -> Kind {
        T::KIND
    }

    fn read(&self, out: &mut Reply) -> Result<(), RpcError> {
        match self.read {
            Read::Computed(read) => read(),
            Read::Atomic(atomic) => atomic.load(),
        }
        .encode(out)
    }
}

impl<T: Scalar> Group for Probe<T> {
    fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
        visit(Entry::Diagnostic(self));
    }
}

/// A read-only number for developers, such as a hub counter, whose entry the
/// device makes privileged so no board can make one public.
pub trait Diagnostic {
    /// Its RPC name.
    fn name(&self) -> &'static str;

    /// What it replies with.
    fn kind(&self) -> Kind;

    /// Compute it into `out`.
    fn read(&self, out: &mut Reply) -> Result<(), RpcError>;
}

/// An action, which may move several settings at once, announcing each on the
/// lane every port drains and counting it in `settings.version`.
pub trait Action {
    /// Its table entry.
    fn spec(&self) -> RpcSpec;

    /// Carry it out, announcing every setting it moved through `to`.
    fn run(&mut self, to: &mut Announcer<'_>) -> Result<(), RpcError>;
}

/// Where a setting the device itself moved is announced: the lane every port
/// drains, because one call may move a whole group.
pub struct Announcer<'a> {
    version: &'a mut u32,
    dirty_since: &'a mut Option<u64>,
    stores: &'a mut Moved,
    now_ns: u64,
    table: &'static [RpcSpec],
    /// Whether the session hears privileged entries.
    unlocked: bool,
    events: &'a mut dyn Sink,
    moved: bool,
    publishes: bool,
    /// Whether a persistent move owes a save, which the repair of a restore does not.
    owes: bool,
}

impl Announcer<'_> {
    /// Move a setting, read-only or not, announcing it and counting it in `settings.version`.
    pub fn set<T: Scalar, I: Initial<T>>(
        &mut self,
        setting: &mut Setting<T, I>,
        value: T,
    ) -> Result<(), RpcError> {
        if setting.put(value, Unlimited)? == Changed::Changed {
            let mut announced = Reply::new();
            setting.get().encode(&mut announced)?;
            self.announce(setting.name(), Setting::spec(setting).access, &announced);
        }
        Ok(())
    }

    /// Put a cell back at its compiled default, announcing it if it moved.
    pub fn reset(&mut self, cell: &mut dyn Cell) -> Result<(), RpcError> {
        let mut announced = Reply::new();
        if cell.reset(&mut announced)? == Changed::Changed {
            self.announce(cell.name(), cell.spec().access, &announced);
        }
        Ok(())
    }

    /// Commit what a task signalled to the request `at` reaches in `group` within `limit` as a
    /// host's write is committed, logging why once when the request or the group's rule refuses it.
    pub fn input<G: Group + ?Sized, T: Scalar>(
        &mut self,
        group: &mut G,
        at: fn(&mut G) -> &mut Setting<T>,
        limit: impl Limit<T>,
        value: T,
    ) {
        let mut args = Reply::new();
        let _ = value.encode(&mut args);
        let at_request = &mut |group: &mut G, visit: &mut dyn FnMut(&mut dyn Cell)| {
            visit(&mut Limited::new(at(group), limit))
        };
        if let Err(Refusal { why, .. }) = self.write(group, at_request, &args, &mut Reply::new()) {
            let named = match why {
                Reason::NONE => named(self.table, self.unlocked, at(group).name()),
                why => why,
            };
            self.log(LogLevel::WARNING, named);
        }
    }

    /// What this session reads of why `refusal` refuses: [`PRIVILEGED`] for one that depends on
    /// a privileged request, locked.
    pub fn shown(&self, refusal: Refusal) -> Reason {
        match refusal.privileged && !self.unlocked {
            true => PRIVILEGED.into(),
            false => refusal.why,
        }
    }

    /// Keep `value` as what a group last shared or output, which no announcement carries but
    /// moves the commit, and publishes it, when it differs.
    pub fn keep<T: PartialEq>(&mut self, kept: &mut T, value: T) {
        let moved = *kept != value;
        (self.moved, self.publishes) = (self.moved | moved, self.publishes | moved);
        *kept = value;
    }

    /// Write `args` to the cell `at` reaches in `group`, replying what it holds into `out`, and
    /// announce it if the group's rule takes it, or put it back and refuse.
    fn write<G: Group + ?Sized>(
        &mut self,
        group: &mut G,
        at: &mut Reach<'_, G>,
        args: &[u8],
        out: &mut Reply,
    ) -> Result<(), Refusal> {
        let mut before = Reply::new();
        let mut staged = Ok(None);
        at(group, &mut |cell| {
            staged = stage(cell, args, &mut before, out)
        });
        let Some((name, access)) = staged? else {
            return Ok(());
        };
        if let Err(refusal) = group.check() {
            let mut restored = Ok(Changed::Unchanged);
            at(group, &mut |cell| {
                restored = cell.load(&before, &mut Reply::new())
            });
            let why = self.shown(refusal);
            return restored
                .map_err(Refusal::from)
                .and(Err(Refusal { why, ..refusal }));
        }
        self.publishes = true;
        self.announce(name, access, out);
        Ok(())
    }

    /// Count and announce that `name` moved to `reply`, owing a save if `access` persists it.
    fn announce(&mut self, name: &str, access: Access, reply: &[u8]) {
        if self.owes && access.contains(Access::PERSISTENT) {
            *self.dirty_since = Some(self.now_ns);
            mark(self.stores, self.table, name);
        }
        self.moved = true;
        if heard(self.table, self.unlocked, name) {
            announce(self.version, &mut self.events, name, reply);
        }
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

    /// Refresh `settings` until a pass moves nothing, then publish once if the commit wrote or
    /// moved what a task reads. Settings still moving after a pass per entry share in a cycle, logged.
    fn settle(&mut self, settings: &mut impl Group) {
        let quiet = (0..self.table.len()).position(|_| {
            settings.refresh(self);
            !core::mem::take(&mut self.moved)
        });
        if self.publishes {
            settings.publish();
        }
        match quiet {
            Some(_) => {}
            None if cfg!(test) => panic!("{CYCLE}"),
            None => self.log(LogLevel::ERROR, CYCLE.into()),
        }
    }
}

/// How a write reaches one cell of `G`, handing it to the visitor, once to stage and once to undo.
type Reach<'a, G> = dyn FnMut(&mut G, &mut dyn FnMut(&mut dyn Cell)) + 'a;

/// Why settings stopped refreshing before they settled.
const CYCLE: &str = "settings share in a cycle and never settle";

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::data::filter::Butterworth4;
    use crate::data::Params;
    use crate::data::{ColumnDef, DataStream, StreamDef};
    use crate::rpc::put;
    use crate::rpc::{Edge, End, Facts, Range, Relation, Role};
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

    /// A value the device computes when asked, and the action that puts the
    /// setting behind it back.
    struct Counter {
        value: Setting<u32>,
    }

    impl Group for Counter {
        fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
            visit(Entry::Setting(&mut self.value));
            visit(Entry::Diagnostic(&Doubled(self.value.get())));
            visit(Entry::Action(&mut Rewind(self)));
        }

        fn check(&self) -> Result<(), Refusal> {
            match self.value.get() {
                0..=100 => Ok(()),
                _ => Err("board.count is at most 100".into()),
            }
        }
    }

    struct Doubled(u32);

    impl Diagnostic for Doubled {
        fn name(&self) -> &'static str {
            "board.doubled"
        }

        fn kind(&self) -> Kind {
            Kind::Uint(4)
        }

        fn read(&self, out: &mut Reply) -> Result<(), RpcError> {
            put(out, &self.0.wrapping_mul(2).to_le_bytes())
        }
    }

    struct Rewind<'a>(&'a mut Counter);

    impl Action for Rewind<'_> {
        fn spec(&self) -> RpcSpec {
            RpcSpec::action("board.rewind")
        }

        fn run(&mut self, to: &mut Announcer<'_>) -> Result<(), RpcError> {
            to.set(&mut self.0.value, 0)
        }
    }

    /// Two plain settings, then a group of its own: the whole vocabulary, a
    /// developer's privileged setting, and a report.
    pub(crate) struct Board {
        first: Setting<u32>,
        second: Setting<u32>,
        counter: Counter,
        secret: Setting<u32>,
        /// What the board's own task last measured, which hosts only read.
        live: Setting<u32, Computed>,
        published: core::cell::Cell<u32>,
        /// Where `board.second` publishes, as a task's static would be.
        taken: &'static AtomicU32,
    }

    std::thread_local! {
        /// The board's task's measurement, behind `board.live`, one per test thread.
        static LIVE: core::cell::Cell<u32> = const { core::cell::Cell::new(3) };
    }

    impl Board {
        fn new() -> Self {
            let taken = Box::leak(Box::new(AtomicU32::new(0)));
            Self {
                first: Setting::new("board.first", 7)
                    .persistent()
                    .described(&FIRST),
                second: Setting::new("board.second", 0)
                    .persistent()
                    .publishes(taken),
                counter: Counter {
                    value: Setting::new("board.count", 5).persistent(),
                },
                secret: Setting::new("board.secret", 11)
                    .privileged()
                    .described(&SECRET),
                live: Setting::new("board.live", 3).read_only(),
                published: core::cell::Cell::new(0),
                taken,
            }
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

    impl Group for Board {
        fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
            Group::entries(&mut self.first, visit);
            Group::entries(&mut self.second, visit);
            Group::entries(&mut self.counter, visit);
            Group::entries(&mut self.secret, visit);
            Group::entries(&mut self.live, visit);
        }

        fn groups(&self, visit: &mut dyn FnMut(&'static GroupFacts)) {
            visit(&BOARD);
            visit(&LAB);
        }

        fn publish(&self) {
            self.published.set(self.published.get() + 1);
            Group::publish(&self.second);
        }

        fn refresh(&mut self, to: &mut Announcer<'_>) {
            let _ = to.set(&mut self.live, LIVE.get());
        }

        fn check(&self) -> Result<(), Refusal> {
            self.counter.check()
        }

        fn leaves(&mut self, visit: &mut dyn FnMut(&mut dyn Group)) {
            self.first.leaves(visit);
            self.second.leaves(visit);
            self.counter.leaves(visit);
            self.secret.leaves(visit);
            self.live.leaves(visit);
        }
    }

    /// More settings than an image holds, for the save that cannot encode their changes.
    struct Fat(Vec<Setting<u32>>);

    impl Group for Fat {
        fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
            self.0
                .iter_mut()
                .for_each(|cell| Group::entries(cell, visit));
        }

        fn publish(&self) {}
    }

    static COUNT: Facts = Facts::new(Role::Request).range(&Range::int(0, 500));
    static TWICE: Facts = Facts::new(Role::View).relation(Relation::ViewOf("board.count"));

    /// A count a host writes directly or through `board.twice`, the twice-as-large view of it.
    struct Twice {
        counter: Counter,
        twice: Setting<u32, Computed>,
    }

    impl Twice {
        fn new() -> Self {
            Self {
                counter: Counter {
                    value: Setting::new("board.count", 5)
                        .persistent()
                        .described(&COUNT),
                },
                twice: Setting::new("board.twice", 10)
                    .read_only()
                    .described(&TWICE),
            }
        }

        fn harness() -> Harness<Self> {
            harnessed(opened(
                identity(),
                table(Self::new()),
                Self::new(),
                PASSWORD,
            ))
        }
    }

    impl Group for Twice {
        fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
            Group::entries(&mut self.counter, visit);
            visit(Entry::View(&mut Writable::new(
                &self.twice,
                &mut self.counter.value,
                Unlimited,
                |twice: u32| twice / 2,
            )));
        }

        fn refresh(&mut self, to: &mut Announcer<'_>) {
            let _ = to.set(&mut self.twice, 2 * self.counter.value.get());
        }

        fn check(&self) -> Result<(), Refusal> {
            self.counter.check()
        }
    }

    /// A part inside a total, which holds a part that exceeds it: the room and what the
    /// task runs stay at the last plan that ran, and `budget.conflict` says why.
    struct Budget {
        total: Setting<u32>,
        part: Setting<u32>,
        room: Setting<u32, Computed>,
        conflict: Setting<Reason, Computed>,
        running: &'static AtomicU32,
    }

    impl Budget {
        fn new() -> Self {
            Self {
                total: Setting::new("budget.total", 10).persistent(),
                part: Setting::new("budget.part", 4).persistent(),
                room: Setting::new("budget.room", 6).read_only(),
                conflict: Setting::new("budget.conflict", Reason::NONE)
                    .read_only()
                    .described(&CONFLICT),
                running: Box::leak(Box::new(AtomicU32::new(6))),
            }
        }

        /// The room its requests leave, or the constraint they break.
        fn plan(&self) -> Result<u32, Refusal> {
            self.total
                .get()
                .checked_sub(self.part.get())
                .ok_or("the part exceeds the total".into())
        }

        fn harness() -> Harness<Self> {
            harnessed(opened(
                identity(),
                table(Self::new()),
                Self::new(),
                PASSWORD,
            ))
        }
    }

    static BUDGET: GroupFacts = GroupFacts::new("budget");
    static CONFLICT: Facts = Facts::new(Role::Reason).group(&BUDGET);

    impl Group for Budget {
        fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
            visit(Entry::Setting(&mut self.total));
            visit(Entry::Setting(&mut self.part));
            visit(Entry::Setting(&mut self.room));
            visit(Entry::Setting(&mut self.conflict));
        }

        fn groups(&self, visit: &mut dyn FnMut(&'static GroupFacts)) {
            visit(&BUDGET);
        }

        fn publish(&self) {
            if let Ok(room) = self.plan() {
                self.running.store(room, Relaxed);
            }
        }

        fn refresh(&mut self, to: &mut Announcer<'_>) {
            let planned = self.plan();
            if let Ok(room) = planned {
                let _ = to.set(&mut self.room, room);
            }
            let _ = to.set(
                &mut self.conflict,
                planned.map_or_else(|refusal| refusal.why, |_| Reason::NONE),
            );
        }

        fn hold(&self) -> Result<(), Refusal> {
            self.plan().map(drop)
        }
    }

    /// The names a board adds after the standard table.
    const BOARD_NAMES: &[&str] = &[
        "board.first",
        "board.second",
        "board.count",
        "board.doubled",
        "board.rewind",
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

        /// The reason the last packet's error gives.
        pub(crate) fn why(&self) -> Vec<u8> {
            let [.., refused] = &self.0[..] else {
                panic!("nothing was answered");
            };
            let header = Header::parse_prefix(refused).unwrap();
            match Answer::parse(header.ptype, &refused[header.payload_range()]) {
                Some(Answer::Error(error)) => error.message.to_vec(),
                Some(Answer::Reply(_)) | None => panic!("an error, not a reply"),
            }
        }

        /// The settings announced, in order.
        pub(crate) fn announced(&self) -> Vec<(String, Vec<u8>)> {
            self.0
                .iter()
                .map(|packet| {
                    Header::parse_prefix(packet)
                        .map(|header| (header, packet))
                        .unwrap()
                })
                .filter(|(header, _)| header.ptype == PacketType::SETTING)
                .map(|(header, packet)| {
                    Announcement::parse(&packet[header.payload_range()]).unwrap()
                })
                .map(|setting| {
                    (
                        setting.name_str().unwrap().to_owned(),
                        setting.reply.to_vec(),
                    )
                })
                .collect()
        }
    }

    /// The two lanes a port has.
    #[derive(Default)]
    pub(crate) struct Both {
        to: Sent,
        pub(crate) events: Sent,
    }

    impl Lanes for Both {
        fn reply(&mut self, packet: &[u8]) {
            self.to.send(packet);
        }

        fn announce(&mut self, packet: &[u8]) {
            self.to.send(packet);
            self.events.send(packet);
        }

        fn event(&mut self, packet: &[u8]) {
            self.events.send(packet);
        }
    }

    /// One device, the streams it describes, and the two lanes.
    pub(crate) struct Harness<S: Group = Board> {
        pub(crate) device: Device<S>,
        streams: [DataStream<4>; 1],
        pub(crate) lanes: Both,
        reboot: bool,
        deferred: Option<(RpcRequestId, Deferred)>,
        pub(crate) logged: Vec<(LogLevel, &'static str)>,
        loglevel: LogLevel,
    }

    pub(crate) fn table(mut settings: impl Group) -> &'static [RpcSpec] {
        let mut specs: Vec<RpcSpec> = STANDARD.to_vec();
        settings.entries(&mut |entry| specs.push(entry.spec()));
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
    pub(crate) fn opened<S: Group>(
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
    pub(crate) fn harnessed<S: Group>(device: Device<S>) -> Harness<S> {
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
    fn asking(method: Method<'_>, args: &[u8], routing: &[u8]) -> Vec<u8> {
        let mut buf = [0u8; Packet::MAX_SIZE];
        let mut len = rpc::write_request(&mut buf, RpcRequestId::new(7), method, args).unwrap();
        for &hop in routing {
            len = route::push_hop(&mut buf, hop).unwrap();
        }
        buf[..len].to_vec()
    }

    impl<S: Group> Harness<S> {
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
            *deferred = handed.map(|(pending, work)| (pending.id, work));
            *reboot = restart;
            *loglevel = threshold;
            logged.extend(log);
        }

        /// Ask by name, and collect what came back on the port's own lane.
        pub(crate) fn ask(&mut self, name: &str, args: &[u8]) -> &Sent {
            self.ask_at(name, args, BOOT)
        }

        /// Ask at `now_ns`, and check that the commit settled: one more refresh announces nothing.
        fn ask_at(&mut self, name: &str, args: &[u8], now_ns: u64) -> &Sent {
            self.send(&asking(Method::ByName(name.as_bytes()), args, &[]), now_ns);
            let mut again = Sent::default();
            self.device.refresh(now_ns, &mut again);
            assert_eq!(
                again.announced(),
                [],
                "a refresh after asking {name} announces nothing"
            );
            &self.lanes.to
        }

        /// Hand the device one packet, and collect what came back on the
        /// port's own lane.
        fn send(&mut self, packet: &[u8], now_ns: u64) -> &Sent {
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
    pub(crate) fn described<S: Group>(device: &mut Harness<S>) -> Vec<u8> {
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
    pub(crate) fn id_of<S: Group>(device: &mut Harness<S>, name: &str) -> u16 {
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
        let mut image = Entries::new();
        let mut secret = Setting::new("board.secret", 12u32);
        conf::encode([&mut secret as &mut dyn Persisted], &mut image).unwrap();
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

    /// An unlocked session writes a privileged setting as it writes any other.
    #[test]
    fn an_unlocked_session_writes_a_privileged_setting() {
        let mut device = harness();
        device.ask("dev.priv", PASSWORD.as_bytes());
        let written = device.ask("board.secret", &12u32.to_le_bytes());
        assert_eq!(written.value(), &12u32.to_le_bytes());
        assert_eq!(
            written.announced(),
            [("board.secret".to_string(), 12u32.to_le_bytes().to_vec())]
        );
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

    /// `dev.autostart` boots at five seconds, and a written value
    /// is announced and restored at the next boot.
    #[test]
    fn a_written_autostart_is_announced_and_restored_at_the_next_boot() {
        let mut device = harness();
        assert_eq!(
            device.ask("dev.autostart", &[]).value(),
            [DEFAULT_AUTOSTART]
        );
        assert_eq!(
            device.ask("dev.autostart", &[0]).announced(),
            [("dev.autostart".to_owned(), vec![0])]
        );
        let image = saved(&mut device);

        device.boot(SessionId::new(2), BOOT);
        assert_eq!(device.device.autostart(), DEFAULT_AUTOSTART);
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(device.device.autostart(), 0);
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

    /// `sync.delay` boots at zero, and a written value is announced and
    /// restored at the next boot.
    #[test]
    fn a_written_sync_delay_is_announced_and_restored_at_the_next_boot() {
        let mut device = harness();
        let delay = 12.5f32.to_le_bytes();
        assert_eq!(
            device.ask("sync.delay", &delay).announced(),
            [("sync.delay".to_owned(), delay.to_vec())]
        );
        let image = saved(&mut device);

        device.boot(SessionId::new(2), BOOT);
        assert_eq!(device.device.sync_delay_ns(), 0.0);
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(device.device.sync_delay_ns(), 12.5);
        assert_eq!(
            device.ask("sync.delay", &f32::NAN.to_le_bytes()).error(),
            RpcError::Invalid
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
    fn an_applied_setting_is_announced_once_per_change() {
        let mut device = harness();
        let mut gain = Setting::new("app.gain", 1u8);
        let mut sent = Sent::default();

        let reply = device
            .device
            .apply(&mut gain, &[], BOOT, &mut sent)
            .unwrap();
        assert_eq!(reply.as_slice(), [1]);
        assert!(sent.0.is_empty());

        let reply = device
            .device
            .apply(&mut gain, &[9], BOOT, &mut sent)
            .unwrap();
        assert_eq!(reply.as_slice(), [9]);
        assert_eq!(gain.get(), 9);
        assert_eq!(
            sent.announced(),
            [("app.gain".to_owned(), vec![9])],
            "the write is announced with the value it left"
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

    #[test]
    fn a_board_setting_reads_and_writes_its_own_state() {
        let mut device = harness();
        assert_eq!(device.ask("board.second", &[]).value(), &0u32.to_le_bytes());
        assert_eq!(
            device.ask("board.second", &42u32.to_le_bytes()).value(),
            &42u32.to_le_bytes(),
            "a write answers with the value it left"
        );
        assert_eq!(
            device.ask("board.second", &[]).value(),
            &42u32.to_le_bytes()
        );
        // The neighbouring entry is untouched, so dispatch reached the right one.
        assert_eq!(device.ask("board.first", &[]).value(), &7u32.to_le_bytes());
    }

    /// A write reaches the host as the SETTING its own RPC replies, ahead of
    /// that reply, and it is counted in `settings.version`.
    #[test]
    fn writing_a_setting_announces_it_to_the_port_that_asked_and_counts_it() {
        let mut device = harness();
        let version = |device: &mut Harness| {
            u32::from_le_bytes(
                device
                    .ask("settings.version", &[])
                    .value()
                    .try_into()
                    .unwrap(),
            )
        };
        assert_eq!(version(&mut device), 0);

        let answered = device.ask("board.second", &42u32.to_le_bytes());
        let types: Vec<_> = answered
            .views()
            .iter()
            .map(|view| view.header.ptype)
            .collect();
        assert_eq!(
            types,
            [PacketType::SETTING, PacketType::RPC_REP],
            "an announcement, then the reply"
        );
        let answered_announced = answered.announced();
        assert_eq!(
            answered_announced,
            [("board.second".to_owned(), 42u32.to_le_bytes().to_vec())]
        );
        assert_eq!(
            Announcement::parse(answered.views()[0].payload)
                .unwrap()
                .seq,
            Some(1),
            "numbered with the count it makes"
        );
        assert_eq!(
            device.lanes.events.announced(),
            answered_announced,
            "every port hears a write"
        );
        assert_eq!(version(&mut device), 1, "the write is counted");

        // Repeating an accepted value is also quiet.
        assert_eq!(device.ask("board.second", &42u32.to_le_bytes()).0.len(), 1);
        assert_eq!(version(&mut device), 1);

        // Reading it back neither announces nor counts.
        assert_eq!(device.ask("board.second", &[]).0.len(), 1);
        assert_eq!(version(&mut device), 1);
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

    /// An action may move a whole group, so what it moved goes on the lane
    /// every port drains rather than into one reply.
    #[test]
    fn an_action_announces_what_it_moved_where_every_port_sees_it() {
        let mut device = harness();
        device.ask("board.count", &21u32.to_le_bytes());
        device.lanes.events = Sent::default();

        let answered = device.ask("board.rewind", &[]);
        let types: Vec<_> = answered
            .views()
            .iter()
            .map(|view| view.header.ptype)
            .collect();
        assert_eq!(types, [PacketType::SETTING, PacketType::RPC_REP]);
        assert!(answered.value().is_empty());
        assert_eq!(
            device.lanes.events.announced(),
            [("board.count".to_owned(), 0u32.to_le_bytes().to_vec())]
        );
        assert_eq!(device.ask("board.count", &[]).value(), &0u32.to_le_bytes());
    }

    /// A write the group's rule refuses is taken back unannounced, and its
    /// error reply carries the reason after the code.
    #[test]
    fn a_refused_write_is_taken_back_and_says_why() {
        let mut device = harness();
        let refused = device.ask("board.count", &101u32.to_le_bytes());
        assert_eq!(refused.error(), RpcError::Range);
        assert_eq!(refused.why(), b"board.count is at most 100");
        assert_eq!(refused.announced(), []);
        assert_eq!(device.device.settings().published.get(), 0);
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());
        assert_eq!(device.ask("board.count", &[]).value(), &5u32.to_le_bytes());
    }

    /// A write announces the cell, then the view it moved on the next version, then replies.
    #[test]
    fn a_write_announces_the_views_it_moved_ahead_of_the_reply() {
        let mut device = Twice::harness();
        let version = device.ask("settings.version", &[]).value().to_vec();
        let answered = device.ask("board.count", &7u32.to_le_bytes());
        let types: Vec<_> = answered
            .views()
            .iter()
            .map(|view| view.header.ptype)
            .collect();
        assert_eq!(
            types,
            [
                PacketType::SETTING,
                PacketType::SETTING,
                PacketType::RPC_REP
            ]
        );
        assert_eq!(
            answered.announced(),
            [
                ("board.count".to_owned(), 7u32.to_le_bytes().to_vec()),
                ("board.twice".to_owned(), 14u32.to_le_bytes().to_vec()),
            ]
        );
        assert_eq!(answered.value(), 7u32.to_le_bytes());
        let after = u32::from_le_bytes(version.try_into().unwrap()) + 2;
        assert_eq!(
            device.ask("settings.version", &[]).value(),
            after.to_le_bytes()
        );
    }

    /// A view reads what refresh computed, and a write moves its request and
    /// replies with the view the request now gives.
    #[test]
    fn a_view_write_moves_its_request_and_replies_with_the_view() {
        let mut device = Twice::harness();
        assert_eq!(device.ask("board.twice", &[]).value(), 10u32.to_le_bytes());
        let answered = device.ask("board.twice", &41u32.to_le_bytes());
        assert_eq!(
            answered.announced(),
            [
                ("board.count".to_owned(), 20u32.to_le_bytes().to_vec()),
                ("board.twice".to_owned(), 40u32.to_le_bytes().to_vec()),
            ]
        );
        assert_eq!(answered.value(), 40u32.to_le_bytes());
        let unchanged = device.ask("board.twice", &40u32.to_le_bytes());
        assert_eq!(unchanged.announced(), []);
        assert_eq!(unchanged.value(), 40u32.to_le_bytes());
    }

    /// A view write the group's rule or the request's own check refuses
    /// leaves the request where it was and announces nothing.
    #[test]
    fn a_refused_view_write_changes_nothing() {
        let mut device = Twice::harness();
        for twice in [400u32, 2000] {
            let refused = device.ask("board.twice", &twice.to_le_bytes());
            assert_eq!(refused.error(), RpcError::Range, "{twice}");
            assert_eq!(refused.announced(), [], "{twice}");
        }
        assert_eq!(device.ask("board.count", &[]).value(), 5u32.to_le_bytes());
        assert_eq!(device.ask("board.twice", &[]).value(), 10u32.to_le_bytes());
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());
    }

    /// An action announces what it moved, then the views that follow it.
    #[test]
    fn an_action_announces_the_views_it_moved() {
        let mut device = Twice::harness();
        assert_eq!(
            device.ask("board.rewind", &[]).announced(),
            [
                ("board.count".to_owned(), 0u32.to_le_bytes().to_vec()),
                ("board.twice".to_owned(), 0u32.to_le_bytes().to_vec()),
            ]
        );
    }

    /// A view is listed read-write and announced, privileged as its request
    /// is, and never saved: its request is.
    #[test]
    fn a_view_is_listed_writable_and_saved_only_through_its_request() {
        let mut device = Twice::harness();
        let spec = device
            .table()
            .iter()
            .find(|spec| spec.name == "board.twice");
        assert_eq!(spec.unwrap().access, Access::RW | Access::ANNOUNCED);
        assert!(device.listing().contains(&"board.twice".to_string()));
        let view = Setting::new("board.view", 0u32).read_only();
        let mut request = Setting::new("board.request", 0u32).privileged();
        assert!(
            Writable::new(&view, &mut request, Unlimited, |view: u32| view)
                .spec()
                .access
                .is_privileged()
        );

        device.ask("board.twice", &30u32.to_le_bytes());
        assert_eq!(
            stored(&saved(&mut device)),
            [(&b"board.count"[..], &15u32.to_le_bytes()[..])]
        );
    }

    /// What a held budget reads back: its total, part, room and conflict, and what its task runs.
    fn budget(device: &mut Harness<Budget>) -> (Vec<Vec<u8>>, u32) {
        let read = [
            "budget.total",
            "budget.part",
            "budget.room",
            "budget.conflict",
        ]
        .map(|name| device.ask(name, &[]).value().to_vec());
        (read.into(), device.device.settings().running.load(Relaxed))
    }

    /// A write the plan cannot run is kept and answered, announced with the conflict after it,
    /// and the room and the task stay at the last plan that ran.
    #[test]
    fn a_held_write_is_kept_and_the_last_plan_keeps_running() {
        let mut device = Budget::harness();
        device.ask("budget.part", &3u32.to_le_bytes());
        let held = device.ask("budget.part", &12u32.to_le_bytes());
        assert_eq!(held.value(), 12u32.to_le_bytes());
        assert_eq!(
            held.announced(),
            [
                ("budget.part".to_owned(), 12u32.to_le_bytes().to_vec()),
                (
                    "budget.conflict".to_owned(),
                    b"the part exceeds the total".to_vec()
                ),
            ]
        );
        assert_eq!(
            budget(&mut device),
            (
                vec![
                    10u32.to_le_bytes().to_vec(),
                    12u32.to_le_bytes().to_vec(),
                    7u32.to_le_bytes().to_vec(),
                    b"the part exceeds the total".to_vec(),
                ],
                7
            )
        );
    }

    /// A write that lets held requests plan again applies them: the request, the room, then
    /// the cleared conflict, on consecutive versions, ahead of the reply.
    #[test]
    fn a_write_that_clears_a_held_conflict_applies_its_plan() {
        let mut device = Budget::harness();
        device.ask("budget.part", &12u32.to_le_bytes());
        let version = device.ask("settings.version", &[]).value().to_vec();
        let cleared = device.ask("budget.total", &20u32.to_le_bytes());
        assert_eq!(
            cleared.announced(),
            [
                ("budget.total".to_owned(), 20u32.to_le_bytes().to_vec()),
                ("budget.room".to_owned(), 8u32.to_le_bytes().to_vec()),
                ("budget.conflict".to_owned(), Vec::new()),
            ]
        );
        assert_eq!(cleared.value(), 20u32.to_le_bytes());
        let after = u32::from_le_bytes(version.try_into().unwrap()) + 3;
        assert_eq!(
            device.ask("settings.version", &[]).value(),
            after.to_le_bytes()
        );
        assert_eq!(device.device.settings().running.load(Relaxed), 8);
    }

    proptest::proptest! {
        /// Whatever came before, the last total and part decide the conflict in either order,
        /// and the room and what runs whenever they plan.
        #[test]
        fn a_held_outcome_depends_only_on_the_last_requests(
            history in proptest::collection::vec((proptest::bool::ANY, 0u32..20), 0..8),
            total in 0u32..20,
            part in 0u32..20,
            part_first in proptest::bool::ANY,
        ) {
            let last = [("budget.total", total), ("budget.part", part)];
            let [first, second] = match part_first {
                true => [last[1], last[0]],
                false => last,
            };
            let mut device = Budget::harness();
            history
                .iter()
                .map(|&(is_part, value)| (last[usize::from(is_part)].0, value))
                .chain([first, second])
                .for_each(|(name, value)| {
                    device.ask(name, &value.to_le_bytes());
                });
            let mut fresh = Budget::harness();
            last.iter().for_each(|(name, value)| {
                fresh.ask(name, &value.to_le_bytes());
            });
            let (held, running) = budget(&mut device);
            let (planned, ran) = budget(&mut fresh);
            match part <= total {
                true => proptest::prop_assert_eq!((held, running), (planned, ran)),
                false => {
                    proptest::prop_assert_eq!(&held[..2], &planned[..2]);
                    proptest::prop_assert_eq!(&held[3], &planned[3]);
                }
            }
        }
    }

    /// A restored pair the plan cannot run puts the group back at its defaults and says why.
    #[test]
    fn a_restored_conflict_resets_the_group_and_says_why() {
        let mut device = Budget::harness();
        let mut image = Entries::new();
        let mut total = Setting::new("budget.total", 3u32).persistent();
        let mut part = Setting::new("budget.part", 5u32).persistent();
        conf::encode([&mut total as &mut dyn Persisted, &mut part], &mut image).unwrap();

        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(
            device.lanes.events.announced(),
            [
                ("budget.total".to_owned(), 3u32.to_le_bytes().to_vec()),
                ("budget.part".to_owned(), 5u32.to_le_bytes().to_vec()),
                ("budget.total".to_owned(), 10u32.to_le_bytes().to_vec()),
                ("budget.part".to_owned(), 4u32.to_le_bytes().to_vec()),
            ]
        );
        assert_eq!(
            device.logged,
            [(LogLevel::WARNING, "the part exceeds the total")]
        );
        assert_eq!(
            budget(&mut device),
            (
                vec![
                    10u32.to_le_bytes().to_vec(),
                    4u32.to_le_bytes().to_vec(),
                    6u32.to_le_bytes().to_vec(),
                    Vec::new(),
                ],
                6
            )
        );
    }

    /// A write to one setting of a group its restore repaired stores the whole group as it now
    /// stands, never half what was stored and half what was written.
    #[test]
    fn a_write_to_a_repaired_group_stores_the_whole_group() {
        let mut device = Budget::harness();
        let mut image = Entries::new();
        let mut total = Setting::new("budget.total", 3u32).persistent();
        let mut part = Setting::new("budget.part", 5u32).persistent();
        conf::encode([&mut total as &mut dyn Persisted, &mut part], &mut image).unwrap();
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);

        device.ask("budget.part", &2u32.to_le_bytes());
        assert_eq!(
            stored(&merged(image.clone(), &saved(&mut device))),
            [
                (&b"budget.total"[..], &10u32.to_le_bytes()[..]),
                (b"budget.part", &2u32.to_le_bytes()),
            ]
        );
    }

    /// A move is published to the tasks that read it, and a read or a report a task moved is not.
    #[test]
    fn a_move_publishes_the_group_and_a_read_does_not() {
        let mut device = harness();
        let published = |device: &Harness| device.device.settings().published.get();
        device.ask("board.first", &[]);
        assert_eq!(published(&device), 0);
        device.ask("board.first", &1u32.to_le_bytes());
        assert_eq!(published(&device), 1);
        device.ask("board.rewind", &[]);
        assert_eq!(published(&device), 2);
        LIVE.set(5);
        let report = device.ask("board.live", &[]).announced();
        assert_eq!(
            report,
            [("board.live".to_owned(), 5u32.to_le_bytes().to_vec())]
        );
        assert_eq!(
            published(&device),
            2,
            "a report a task moved publishes nothing"
        );
        device.ask("board.second", &9u32.to_le_bytes());
        assert_eq!(device.device.settings().taken.load(Relaxed), 9);
    }

    /// A probe over an atomic answers what the atomic holds when asked.
    #[test]
    fn a_probe_reads_its_atomic_when_asked() {
        static COUNT: AtomicU32 = AtomicU32::new(3);
        let probe = Probe::atomic("board.count", &COUNT);
        let read = |probe: &Probe<u32>| {
            let mut out = Reply::new();
            probe.read(&mut out).map(|()| out.to_vec())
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
                ("dev.lifetime".to_owned(), 1u32.to_le_bytes().to_vec()),
                ("sync.status".to_owned(), vec![3]),
            ]
        );
        assert_eq!(
            Heartbeat::parse(sent.views()[2].payload).and_then(|beat| beat.settings()),
            Some(2),
            "the heartbeat after them counts them"
        );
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
    fn saved<S: Group>(device: &mut Harness<S>) -> Entries {
        device.ask("dev.conf.save", &[]);
        let Some((_, Deferred::Flash(FlashOp::ConfSave(image)))) = device.deferred.take() else {
            panic!("a save carries the image");
        };
        image
    }

    /// `flash` with `saved` merged in, as the flash stores a save.
    fn merged(mut flash: Entries, saved: &[u8]) -> Entries {
        conf::merge(&mut flash, saved).unwrap();
        flash
    }

    #[test]
    fn dev_conf_save_hands_the_flash_the_standard_settings_and_what_moved() {
        let mut device = harness();
        device.ask("board.second", &42u32.to_le_bytes());
        let image = saved(&mut device);
        let names: Vec<&[u8]> = conf::entries(&image)
            .map(|entry| entry.unwrap().name)
            .collect();
        assert_eq!(
            names,
            [
                &b"dev.autostart"[..],
                b"dev.loglevel",
                b"sync.delay",
                b"dev.metadata.broadcast.period",
                b"board.second",
            ]
        );
        assert_eq!(
            stored(&image),
            [(&b"board.second"[..], &42u32.to_le_bytes()[..])]
        );
    }

    /// A save merged into the flash keeps each stored entry it did not move, a name this firmware
    /// does not know and a group its restore repaired among them, and a restore by a firmware
    /// that knows them takes them all.
    #[test]
    fn a_save_moves_only_what_changed_and_keeps_what_another_firmware_stored() {
        let mut image = Entries::new();
        let mut first = Setting::new("board.first", 1u32).persistent();
        let mut second = Setting::new("board.second", 4096u32).persistent();
        let mut count = Setting::new("board.count", 300u32).persistent();
        let mut old = Setting::new("board.old", 2u32).persistent();
        let listed: [&mut dyn Persisted; 4] = [&mut first, &mut second, &mut count, &mut old];
        conf::encode(listed, &mut image).unwrap();

        let mut device = harness();
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(device.ask("board.count", &[]).value(), &5u32.to_le_bytes());
        assert!(
            device.tick(BOOT + AUTOSAVE_INTERVAL).is_none(),
            "no save at boot"
        );
        let later = BOOT + 2 * AUTOSAVE_INTERVAL;
        device.ask_at("board.second", &8192u32.to_le_bytes(), later);
        let flash = merged(
            image.clone(),
            &device.tick(later + AUTOSAVE_INTERVAL).expect("the save"),
        );
        assert_eq!(
            stored(&flash),
            [
                (&b"board.first"[..], &1u32.to_le_bytes()[..]),
                (b"board.count", &300u32.to_le_bytes()),
                (b"board.old", &2u32.to_le_bytes()),
                (b"board.second", &8192u32.to_le_bytes()),
            ]
        );

        let other = || {
            Fat(["board.first", "board.second", "board.count", "board.old"]
                .map(|name| Setting::new(name, 0u32).persistent())
                .into())
        };
        let mut device = harnessed(opened(identity(), table(other()), other(), PASSWORD));
        device.drive(Input::Loaded(None, Ok(&flash)), BOOT);
        let read = ["board.first", "board.second", "board.count", "board.old"]
            .map(|name| device.ask(name, &[]).value().to_vec());
        assert_eq!(
            read,
            [1u32, 8192, 300, 2].map(|value| value.to_le_bytes().to_vec())
        );
    }

    /// A stored name no setting takes survives every save merged into the flash, verbatim.
    #[test]
    fn a_stored_name_no_setting_takes_survives_every_save() {
        let mut image = Entries::new();
        let mut first = Setting::new("board.first", 7u32).persistent();
        let mut old = Setting::new("board.old", 2u32).persistent();
        conf::encode([&mut first as &mut dyn Persisted, &mut old], &mut image).unwrap();
        let mut device = harness();
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);

        let flash = (1..4u32).fold(image.clone(), |flash, value| {
            device.ask("board.second", &value.to_le_bytes());
            let flash = merged(flash, &saved(&mut device));
            assert_eq!(&flash[..image.len()], &image[..], "save {value}");
            assert_eq!(
                stored(&flash).last(),
                Some(&(&b"board.second"[..], &value.to_le_bytes()[..]))
            );
            flash
        });
        assert_eq!(stored(&flash).len(), 3);
    }

    /// `dev.conf.reset` erases the store, so the save after it stores what moved since boot and
    /// none of what the store held.
    #[test]
    fn a_save_after_a_reset_writes_back_nothing_the_store_held() {
        let mut image = Entries::new();
        let mut first = Setting::new("board.first", 1u32).persistent();
        let mut old = Setting::new("board.old", 2u32).persistent();
        conf::encode([&mut first as &mut dyn Persisted, &mut old], &mut image).unwrap();
        let mut device = harness();
        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        device.ask("board.second", &42u32.to_le_bytes());

        device.ask("dev.conf.reset", &[]);
        let Some((_, Deferred::Flash(FlashOp::ConfReset))) = device.deferred.take() else {
            panic!("a reset reaches the flash");
        };
        assert_eq!(
            stored(&merged(Entries::new(), &saved(&mut device))),
            [(&b"board.second"[..], &42u32.to_le_bytes()[..])]
        );
    }

    /// A store missing or unreadable restores the compiled defaults, and a save after it holds
    /// only what moved.
    #[test]
    fn a_store_missing_or_unreadable_restores_defaults_and_saves_only_what_moved() {
        let mut image = Entries::new();
        let mut first = Setting::new("board.first", 9u32).persistent();
        conf::encode([&mut first as &mut dyn Persisted], &mut image).unwrap();
        image.push(3).unwrap();
        [Err(RpcError::State), Ok(&image[..])]
            .into_iter()
            .for_each(|loaded| {
                let mut device = harness();
                device.drive(Input::Loaded(None, loaded), BOOT);
                assert_eq!(device.ask("board.first", &[]).value(), &7u32.to_le_bytes());
                device.ask("board.second", &42u32.to_le_bytes());
                assert_eq!(
                    stored(&saved(&mut device)),
                    [(&b"board.second"[..], &42u32.to_le_bytes()[..])]
                );
            });
    }

    /// The boot restore: every stored value is taken, announced where every
    /// port sees it, and handed to the tasks that read it.
    #[test]
    fn a_restore_moves_every_stored_setting_and_publishes_it() {
        let mut device = harness();
        let mut image = Entries::new();
        let mut stored = Setting::new("board.second", 42u32).persistent();
        conf::encode([&mut stored as &mut dyn Persisted], &mut image).unwrap();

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
        assert_eq!(device.device.settings().published.get(), 1);
        assert_eq!(device.device.settings().taken.load(Relaxed), 42);
        assert_eq!(
            device.ask("board.second", &[]).value(),
            &42u32.to_le_bytes()
        );
    }

    /// A stored image the rule refuses puts back only the group that broke
    /// it, so a setting stored beside it survives.
    #[test]
    fn a_restore_the_rule_refuses_resets_only_the_group_that_broke_it() {
        let mut device = harness();
        let mut image = Entries::new();
        let mut second = Setting::new("board.second", 42u32).persistent();
        let mut count = Setting::new("board.count", 500u32).persistent();
        conf::encode([&mut second as &mut dyn Persisted, &mut count], &mut image).unwrap();

        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(
            device.lanes.events.announced(),
            [
                ("board.second".to_owned(), 42u32.to_le_bytes().to_vec()),
                ("board.count".to_owned(), 500u32.to_le_bytes().to_vec()),
                ("board.count".to_owned(), 5u32.to_le_bytes().to_vec()),
            ]
        );
        assert_eq!(
            device.logged,
            [(LogLevel::WARNING, "board.count is at most 100")]
        );
        assert_eq!(
            device.ask("board.second", &[]).value(),
            &42u32.to_le_bytes()
        );
        assert_eq!(device.ask("board.count", &[]).value(), &5u32.to_le_bytes());
    }

    /// `dev.conf.load` is two hops: the platform reads the slot, the device
    /// applies what it names, announces it, and only then replies.
    #[test]
    fn a_loaded_configuration_is_applied_and_then_answered() {
        let mut device = harness();
        let mut image = Entries::new();
        let mut stored = Setting::new("board.first", 99u32).persistent();
        conf::encode([&mut stored as &mut dyn Persisted], &mut image).unwrap();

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

    /// A written setting is saved a period after the write, once, and the
    /// heartbeat is still the sooner deadline.
    #[test]
    fn a_written_setting_saves_itself_a_period_later() {
        let mut device = harness();
        assert!(device.tick(BOOT).is_none());
        assert_eq!(device.device.deadline(), BOOT + HEARTBEAT_INTERVAL);

        device.ask_at("board.second", &42u32.to_le_bytes(), BOOT);
        assert_eq!(
            device.device.deadline(),
            BOOT + HEARTBEAT_INTERVAL,
            "the heartbeat comes first"
        );
        assert!(device.tick(BOOT + AUTOSAVE_INTERVAL - 1).is_none());
        assert_eq!(
            device.device.deadline(),
            BOOT + AUTOSAVE_INTERVAL,
            "and then the save the write owes"
        );

        let image = device.tick(BOOT + AUTOSAVE_INTERVAL).expect("the save");
        assert_eq!(
            stored(&image),
            [(&b"board.second"[..], &42u32.to_le_bytes()[..])]
        );
        assert!(
            device.tick(BOOT + 3 * AUTOSAVE_INTERVAL).is_none(),
            "one save, not a save every period"
        );
    }

    /// Each further change puts the save off by another period, so a host
    /// writing a whole configuration stores it once.
    #[test]
    fn a_second_change_puts_the_save_off_by_another_period() {
        let mut device = harness();
        let half = AUTOSAVE_INTERVAL / 2;
        device.ask_at("board.first", &1u32.to_le_bytes(), BOOT);
        device.ask_at("board.second", &2u32.to_le_bytes(), BOOT + half);
        assert!(device.tick(BOOT + AUTOSAVE_INTERVAL).is_none());
        assert!(device.tick(BOOT + half + AUTOSAVE_INTERVAL).is_some());
    }

    /// An action that moves a stored cell owes the save a write does.
    #[test]
    fn an_action_that_moves_a_stored_setting_owes_a_save() {
        let mut device = harness();
        device.ask_at("board.rewind", &[], BOOT);
        assert!(device.tick(BOOT + AUTOSAVE_INTERVAL).is_some());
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
        let mut image = Entries::new();
        let mut stored = Setting::new("dev.loglevel", LogLevel::DEBUG.value()).persistent();
        conf::encode([&mut stored as &mut dyn Persisted], &mut image).unwrap();

        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(device.loglevel, LogLevel::DEBUG);
    }

    /// `dev.conf.save` stores what the write left, so the autosave it owed is
    /// cancelled rather than repeated.
    #[test]
    fn an_explicit_save_cancels_the_one_a_change_owed() {
        let mut device = harness();
        device.ask_at("board.second", &42u32.to_le_bytes(), BOOT);
        device.ask_at("dev.conf.save", &[], BOOT + 1);
        let Some((_, Deferred::Flash(FlashOp::ConfSave(_)))) = device.deferred.take() else {
            panic!("the save reached the flash");
        };
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());
    }

    /// A restore says what the flash already stores, whether a boot or a host
    /// asked for it, so it leaves nothing owing.
    #[test]
    fn a_restored_configuration_owes_no_save() {
        let mut device = harness();
        let mut image = Entries::new();
        let mut stored = Setting::new("board.second", 42u32).persistent();
        conf::encode([&mut stored as &mut dyn Persisted], &mut image).unwrap();

        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());

        let later = BOOT + 2 * AUTOSAVE_INTERVAL;
        let pending = Pending::local(RpcRequestId::new(7));
        device.drive(Input::Loaded(Some(pending), Ok(&image)), later);
        assert!(device.tick(later + 2 * AUTOSAVE_INTERVAL).is_none());
    }

    /// A restore whose group broke its rule repairs it in memory and owes no save.
    #[test]
    fn a_repaired_restore_owes_no_save() {
        let mut device = harness();
        let mut image = Entries::new();
        let mut count = Setting::new("board.count", 500u32).persistent();
        conf::encode([&mut count as &mut dyn Persisted], &mut image).unwrap();

        device.drive(Input::Loaded(None, Ok(&image)), BOOT);
        assert_eq!(device.ask("board.count", &[]).value(), &5u32.to_le_bytes());
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());
    }

    /// A read leaves `Changed::Unchanged`, so it owes no save.
    #[test]
    fn a_read_of_a_stored_setting_owes_no_save() {
        let mut device = harness();
        assert_eq!(
            device.ask_at("board.first", &[], BOOT).value(),
            &7u32.to_le_bytes()
        );
        assert!(device.tick(BOOT + 2 * AUTOSAVE_INTERVAL).is_none());
    }

    /// The save is owed until the flash takes it, so a platform too busy to
    /// store one is offered it again rather than losing the change.
    #[test]
    fn a_save_the_flash_did_not_take_is_offered_again() {
        let mut device = harness();
        device.ask_at("board.second", &42u32.to_le_bytes(), BOOT);
        let mut sent = Sent::default();
        let due = BOOT + AUTOSAVE_INTERVAL;
        assert!(
            device
                .device
                .tick(due, &device.streams[..], &mut OneLane(&mut sent))
                .is_some(),
            "the save"
        );
        assert!(
            device
                .device
                .tick(due + 1, &device.streams[..], &mut OneLane(&mut sent))
                .is_some(),
            "still owed"
        );
        device.device.saved();
        assert!(device
            .device
            .tick(due + 2, &device.streams[..], &mut OneLane(&mut sent))
            .is_none());
    }

    /// A save whose changes do not fit its image is owed for another period, and
    /// tried again when that period ends.
    #[test]
    fn a_save_too_large_for_its_image_is_owed_for_another_period() {
        let cells = (0..IMAGE_MAX / 16)
            .map(|at| Box::leak(format!("board.filler{at:03}").into_boxed_str()))
            .map(|name| Setting::new(name, 0u32).persistent())
            .collect();
        let mut board = Fat(cells);
        let mut specs = STANDARD.to_vec();
        board.entries(&mut |entry| specs.push(entry.spec()));
        let mut device = opened(
            identity(),
            Box::leak(specs.into_boxed_slice()),
            board,
            PASSWORD,
        );

        let none: [DataStream<4>; 0] = [];
        (0..IMAGE_MAX / 16).for_each(|at| {
            let name = format!("board.filler{at:03}");
            let asked = asking(Method::ByName(name.as_bytes()), &1u32.to_le_bytes(), &[]);
            let (view, _) = PacketView::parse_prefix(&asked).unwrap();
            let mut lanes = Both::default();
            device.handle(&none[..], Input::Packet(view), BOOT, &mut lanes);
            assert_eq!(lanes.to.value(), &1u32.to_le_bytes(), "the write it owes");
        });

        let mut sent = Sent::default();
        assert!(
            device
                .tick(BOOT + AUTOSAVE_INTERVAL, &none[..], &mut OneLane(&mut sent))
                .is_none(),
            "the image has no room for them"
        );
        assert!(device
            .tick(
                BOOT + 2 * AUTOSAVE_INTERVAL - 1,
                &none[..],
                &mut OneLane(&mut sent)
            )
            .is_none());
        assert_eq!(
            device.deadline(),
            BOOT + 2 * AUTOSAVE_INTERVAL,
            "owed for another period"
        );
    }

    /// A device and its streams on a [`Sim`](crate::sim::Sim), alone or as the hub of children,
    /// read by hosts on its ports that each merge its lanes in an order of their own.
    mod contract {
        use super::*;
        use crate::data::Timeref;
        use crate::sim::{self, Port, Sim};
        use proptest::prelude::*;
        use proptest::strategy::ValueTree;
        use proptest_state_machine::{prop_state_machine, ReferenceStateMachine, StateMachineTest};
        use std::collections::VecDeque;
        use twinleaf_proto::contract::{self, Observed, Sender};
        use twinleaf_proto::data::{Metadata, SegmentFlags};
        use twinleaf_proto::packet::Lane;
        use twinleaf_proto::sync::Epoch;
        use twinleaf_proto::DeviceRoute;

        const RATE: u32 = 10;
        const SECOND: u64 = 1_000_000_000;
        /// What a child's port holds, so the hop above it never laps it.
        const LOSSLESS: usize = 1 << 20;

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
            /// A host asks a device this RPC with these argument bytes, and it is read at once.
            Ask(usize, usize, &'static str, Vec<u8>),
            /// A host asks a device this RPC with these argument bytes, and it is in flight.
            Send(usize, usize, &'static str, Vec<u8>),
            /// The request a host has had in flight longest is read.
            Deliver(usize),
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
            /// A host reads the next packet of each lane named, in turn.
            Read(usize, Vec<Lane>),
            /// The hub forwards the next packet of each lane of a child's port named, in turn.
            Forward(usize, Vec<Lane>),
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

        fn booted(session: u32, ports: Vec<Port>) -> Sim<Board, 4> {
            let identity = identity().hardware("COMM-USB", "STM32G484xE", &[0xAB; 12], 8);
            let mut sim = Sim::new(
                identity,
                SessionId::new(session),
                table(Board::new()),
                Board::new(),
                PASSWORD,
                BOOT,
                ports,
            );
            sim.reference = Timeref::new(Epoch::UNIX, 0, SessionId::new(1), "REF");
            sim
        }

        /// One host on a port of the hub: what it heard and asked in the order it did, cut where
        /// it lost its link or fell behind, and its requests still in flight.
        #[derive(Default)]
        struct Host {
            heard: Vec<(Sender, Vec<u8>)>,
            cut: Vec<Vec<(Sender, Vec<u8>)>>,
            in_flight: VecDeque<Vec<u8>>,
            next_id: u16,
            dropped: u64,
        }

        /// The hub and its children, every host, and the clock.
        struct World {
            devices: Vec<Sim<Board, 4>>,
            hosts: Vec<Host>,
            now: u64,
            reference: u32,
            /// Whether every host reads all it can in write order after each step.
            eager: bool,
        }

        impl World {
            /// A hub with `children`, booted with `ports` hosts on ports of `capacity` packets a
            /// lane.
            fn new(children: usize, ports: usize, capacity: usize) -> Self {
                let devices = (0..=children)
                    .map(|at| match at {
                        0 => booted(1, (0..ports).map(|_| Port::new(capacity)).collect()),
                        child => booted(0x100 * child as u32, vec![Port::new(LOSSLESS)]),
                    })
                    .collect();
                let hosts = (0..ports)
                    .map(|port| Host {
                        next_id: (port as u16) << 12,
                        ..Host::default()
                    })
                    .collect();
                Self {
                    devices,
                    hosts,
                    now: BOOT,
                    reference: 1,
                    eager: false,
                }
            }

            /// One device and one host, every host reading eagerly.
            fn alone() -> Self {
                Self {
                    eager: true,
                    ..Self::new(0, 1, LOSSLESS)
                }
            }

            fn take(&mut self, step: &Step) {
                let devices = self.devices.len();
                let hosts = self.hosts.len();
                match *step {
                    Step::Sample(at, count) => (0..count).for_each(|_| {
                        self.now += SECOND / u64::from(RATE);
                        let device = &mut self.devices[at % devices];
                        (0..2).for_each(|stream| device.push(stream, &1.0f32.to_le_bytes()));
                        self.tick();
                    }),
                    Step::Skip(at, count) => {
                        self.now += u64::from(count) * SECOND / u64::from(RATE);
                        let device = &mut self.devices[at % devices];
                        (0..2).for_each(|stream| device.skip(stream, count));
                    }
                    Step::Ask(port, at, name, ref args) => {
                        self.send(port % hosts, at % devices, name, args);
                        while !self.hosts[port % hosts].in_flight.is_empty() {
                            self.deliver(port % hosts);
                        }
                    }
                    Step::Send(port, at, name, ref args) => {
                        self.send(port % hosts, at % devices, name, args)
                    }
                    Step::Deliver(port) => self.deliver(port % hosts),
                    Step::Restarts(port, at, count) => (0..count)
                        .for_each(|_| self.take(&Step::Ask(port, at, "dev.restart", Vec::new()))),
                    Step::Retune(at, stream, decimation, enabled) => {
                        self.devices[at % devices].retune(stream, params(decimation, enabled))
                    }
                    Step::Rollover(at, stream) => self.devices[at % devices].rollover(stream),
                    Step::Relabel(at, shift) => {
                        self.reference += 1;
                        let reference = SessionId::new(self.reference);
                        self.devices[at % devices].relabel(i64::from(shift), reference, self.now);
                    }
                    Step::Wait(ns) => {
                        self.now += ns;
                        self.tick();
                    }
                    Step::Read(port, ref lanes) => lanes
                        .iter()
                        .for_each(|&lane| self.read(port % hosts, |port| port.lane(lane).pop())),
                    Step::Forward(at, ref lanes) => match at % devices {
                        0 => {}
                        child => lanes.iter().for_each(|&lane| self.forward(child, lane)),
                    },
                    Step::Reconnect(port) => self.reconnect(port % hosts),
                    Step::Reboot(at) => {
                        let device = &mut self.devices[at % devices];
                        let session = SessionId::new(device.device.session.value().wrapping_add(1));
                        device.reboot(session, self.now);
                        if at % devices == 0 {
                            self.hosts.iter_mut().for_each(|host| {
                                host.cut.push(core::mem::take(&mut host.heard));
                                host.in_flight.clear();
                            });
                        }
                    }
                }
                if self.eager {
                    (0..hosts).for_each(|port| self.drain(port));
                }
            }

            fn tick(&mut self) {
                let now = self.now;
                self.devices.iter_mut().for_each(|device| device.tick(now));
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
                host.in_flight.push_back(buf[..len].to_vec());
            }

            /// The request a host has had in flight longest reaches the device its route names,
            /// through the hub's hop for a child, and a call no entry answers is refused.
            fn deliver(&mut self, port: usize) {
                let Some(mut request) = self.hosts[port].in_flight.pop_front() else {
                    return;
                };
                let (at, from) = match route::pop_hop(&mut request) {
                    Ok((hop, len)) => {
                        request.truncate(len);
                        (usize::from(hop), 0)
                    }
                    Err(_) => (0, port),
                };
                let device = &mut self.devices[at];
                if let Some(call) = device.request(from, &request, self.now) {
                    device.answer(&call, Err(RpcError::NotFound));
                }
            }

            /// The hub sends up the next packet of a child's lane, wearing the child's hop.
            fn forward(&mut self, child: usize, lane: Lane) {
                let Some(mut packet) = self.devices[child].ports[0].lane(lane).pop() else {
                    return;
                };
                packet.resize(Packet::MAX_SIZE, 0);
                let len = route::push_hop(&mut packet, child as u8).unwrap();
                self.devices[0].forward(&packet[..len]);
            }

            /// A host reads the packet `next` takes from its port, reconnecting first when the
            /// port lapped it.
            fn read(&mut self, port: usize, next: impl FnOnce(&mut Port) -> Option<Vec<u8>>) {
                if self.devices[0].ports[port].dropped() != self.hosts[port].dropped {
                    self.reconnect(port);
                }
                if let Some(packet) = next(&mut self.devices[0].ports[port]) {
                    self.hosts[port].heard.push((Sender::Device, packet));
                }
            }

            /// A host reads everything its port holds, in write order.
            fn drain(&mut self, port: usize) {
                while !self.devices[0].ports[port].is_empty() {
                    self.read(port, Port::written);
                }
            }

            /// A host lets its port go and opens it again, starting a trace of its own.
            fn reconnect(&mut self, port: usize) {
                let host = &mut self.hosts[port];
                host.cut.push(core::mem::take(&mut host.heard));
                host.in_flight.clear();
                let hub = &mut self.devices[0];
                hub.disconnect(port);
                hub.connect(port, self.now);
                host.dropped = hub.ports[port].dropped();
            }

            /// The hub forwards all its children hold, and every host reads all its port holds.
            fn settle(&mut self) {
                (1..self.devices.len()).for_each(|child| {
                    while !self.devices[child].ports[0].is_empty() {
                        [Lane::Control, Lane::Data, Lane::Event]
                            .into_iter()
                            .for_each(|lane| self.forward(child, lane));
                    }
                });
                (0..self.hosts.len()).for_each(|port| self.drain(port));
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

            /// Every trace keeps the contract.
            fn keeps(&mut self) {
                assert_eq!(self.broken(), []);
            }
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
            /// A child's control lane forwarded ahead of rows it already sent.
            ControlAheadOfRows,
            /// A device reboots while a host is behind.
            RebootWhileBehind,
            /// A child reboots while rows it sent wait at the hub.
            RebootWithRowsAtHub,
            /// A host reads after its port could have lapped it.
            ReadAfterLap,
        }

        /// What a device is doing, as far as the contract cares.
        #[derive(Debug, Clone, Default)]
        struct Acquiring {
            on: bool,
            staged: bool,
            switching: bool,
            unforwarded: bool,
            ticks: u32,
        }

        impl Acquiring {
            /// `count` periods pass, a switch due at the next second landing on it.
            fn advance(&mut self, count: u32) {
                let second = self.ticks / RATE;
                self.ticks += count;
                self.switching &= self.ticks / RATE == second;
            }
        }

        /// What a host has asked and not had answered, and whether its port holds unread packets.
        #[derive(Debug, Clone, Default)]
        struct Listening {
            asked: VecDeque<(usize, &'static str)>,
            behind: bool,
            unread: usize,
        }

        /// A bench as the steps leave it: its shape, each device, each host, whether a value has
        /// been announced, and the targets reached on the way.
        #[derive(Debug, Clone)]
        struct Bench {
            children: usize,
            capacity: usize,
            devices: Vec<Acquiring>,
            hosts: Vec<Listening>,
            announced: bool,
            reached: Vec<Target>,
        }

        impl Bench {
            fn reach(&mut self, target: Target, when: bool) {
                if when {
                    self.reached.push(target);
                }
            }

            fn behind(&self) -> bool {
                self.hosts.iter().any(|host| host.behind)
            }
        }

        /// The steps a bench takes next, drawn toward the targets its state is near. Hosts read
        /// all they can after each step if `KEEP_UP`, and otherwise only when a step says.
        struct Benches<const KEEP_UP: bool>;

        impl<const KEEP_UP: bool> ReferenceStateMachine for Benches<KEEP_UP> {
            type State = Bench;
            type Transition = Step;

            fn init_state() -> BoxedStrategy<Bench> {
                let capacities: &[usize] = if KEEP_UP { &[LOSSLESS] } else { &[8, 64] };
                (0..3usize, 1..4usize, prop::sample::select(capacities))
                    .prop_map(|(children, ports, capacity)| Bench {
                        children,
                        capacity,
                        devices: vec![Acquiring::default(); children + 1],
                        hosts: vec![Listening::default(); ports],
                        announced: false,
                        reached: Vec::new(),
                    })
                    .boxed()
            }

            fn transitions(bench: &Bench) -> BoxedStrategy<Step> {
                let (devices, ports) = (bench.devices.len(), bench.hosts.len());
                let near = |when: bool, weight: u32| if when { weight } else { 1 };
                let on = bench.devices.iter().any(|device| device.on);
                let switching = bench.devices.iter().any(|device| device.switching);
                let staged = bench
                    .devices
                    .iter()
                    .any(|device| device.staged && device.switching);
                let asked = bench.hosts.iter().any(|host| !host.asked.is_empty());
                let queued: Vec<usize> = (1..devices)
                    .filter(|&at| bench.devices[at].unforwarded)
                    .collect();
                let unforwarded = !queued.is_empty();
                let queued = if unforwarded { queued } else { vec![0] };
                let at = move || (0..ports, 0..devices);
                let control =
                    || prop::sample::select(&["dev.start", "dev.stop", "dev.restart"][..]);
                let read = prop::sample::select(&["board.first", "board.count", "board.live"][..]);
                let lane = prop::sample::select(&[Lane::Control, Lane::Data, Lane::Event][..]);
                let lanes = || prop::collection::vec(lane.clone(), 1..16);
                prop_oneof![
                    near(!on, 16) => (at(), control()).prop_map(|((port, at), name)| Step::Ask(port, at, name, Vec::new())),
                    2 => (at(), control()).prop_map(|((port, at), name)| Step::Send(port, at, name, Vec::new())),
                    near(switching, 6) => at().prop_map(|(port, at)| Step::Send(port, at, "dev.stop", Vec::new())),
                    near(bench.announced, 4) => (at(), read).prop_map(|((port, at), name)| Step::Send(port, at, name, Vec::new())),
                    3 => (at(), any::<u32>()).prop_map(|((port, at), value)| Step::Ask(port, at, "board.first", value.to_le_bytes().to_vec())),
                    near(asked, 4 + 8 * u32::from(switching)) => (0..ports).prop_map(Step::Deliver),
                    near(on, 8) => (0..devices, 1..30u32).prop_map(|(at, count)| Step::Sample(at, count)),
                    near(staged, 8) => (0..devices, 1..20u32).prop_map(|(at, count)| Step::Skip(at, count)),
                    near(on, 3) => (0..devices, 0..2usize, 1..=3u32, any::<bool>()).prop_map(|(at, stream, decimation, enabled)| Step::Retune(at, stream, decimation, enabled)),
                    near(on, 2) => (0..devices, 0..2usize).prop_map(|(at, stream)| Step::Rollover(at, stream)),
                    1 => (0..devices, -5..=5i32).prop_map(|(at, shift)| Step::Relabel(at, shift)),
                    1 => (at(), 2..6usize).prop_map(|((port, at), count)| Step::Restarts(port, at, count)),
                    2 => (0..2 * HEARTBEAT_INTERVAL).prop_map(Step::Wait),
                    near(!KEEP_UP, 6) => (0..ports, lanes()).prop_map(|(port, lanes)| Step::Read(port, lanes)),
                    near(!KEEP_UP, 6) => (0..devices, lanes()).prop_map(|(at, lanes)| Step::Forward(at, lanes)),
                    near(!KEEP_UP && unforwarded, 10) => (0..devices, lanes()).prop_map(|(at, lanes)| Step::Forward(at, [vec![Lane::Control], lanes].concat())),
                    1 => (0..ports).prop_map(Step::Reconnect),
                    1 => (0..devices).prop_map(Step::Reboot),
                    near(!KEEP_UP && unforwarded, 4) => prop::sample::select(queued).prop_map(Step::Reboot),
                ]
                .boxed()
            }

            fn apply(mut bench: Bench, step: &Step) -> Bench {
                let behind = !KEEP_UP && bench.behind();
                match *step {
                    Step::Ask(_, at, "dev.start" | "dev.restart", _) | Step::Restarts(_, at, _) => {
                        bench.devices[at].on = true
                    }
                    Step::Ask(_, at, "dev.stop", _) => bench.devices[at] = Acquiring::default(),
                    Step::Ask(_, _, "board.first", _) => bench.announced = true,
                    Step::Ask(..) | Step::Wait(_) => {}
                    Step::Send(port, at, name, _) => bench.hosts[port].asked.push_back((at, name)),
                    Step::Deliver(port) => match bench.hosts[port].asked.pop_front() {
                        Some((at, "dev.stop")) => {
                            bench.reach(Target::StopAcrossSwitch, bench.devices[at].switching);
                            bench.devices[at] = Acquiring::default();
                        }
                        Some((at, "dev.start" | "dev.restart")) => bench.devices[at].on = true,
                        Some((_, "board.first")) => {
                            bench.reach(Target::ReplyToAnnounced, bench.announced)
                        }
                        Some(_) | None => {}
                    },
                    Step::Sample(at, count) => {
                        let device = &mut bench.devices[at];
                        device.staged |= device.on;
                        device.unforwarded |= device.on;
                        device.advance(count);
                        let rows = if device.on { count as usize } else { 0 };
                        bench.hosts.iter_mut().for_each(|host| host.unread += rows);
                    }
                    Step::Skip(at, count) => {
                        let device = &bench.devices[at];
                        bench.reach(
                            Target::GapBeforeSwitch,
                            device.on && device.staged && device.switching,
                        );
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
                            bench.hosts[port].unread > bench.capacity,
                        );
                        bench.hosts[port].behind = false;
                        bench.hosts[port].unread = 0;
                    }
                    Step::Forward(at, ref lanes) => {
                        let ahead = at > 0
                            && lanes.first() == Some(&Lane::Control)
                            && bench.devices[at].unforwarded;
                        bench.reach(Target::ControlAheadOfRows, ahead);
                        bench.devices[at].unforwarded &= !lanes.contains(&Lane::Data);
                    }
                    Step::Reconnect(port) => bench.hosts[port] = Listening::default(),
                    Step::Reboot(at) => {
                        bench.reach(Target::RebootWhileBehind, behind);
                        bench.reach(
                            Target::RebootWithRowsAtHub,
                            at > 0 && bench.devices[at].unforwarded,
                        );
                        bench.devices[at] = Acquiring::default();
                    }
                }
                let moved = !matches!(step, Step::Read(..) | Step::Reconnect(_));
                bench
                    .hosts
                    .iter_mut()
                    .for_each(|host| host.behind |= moved && !KEEP_UP);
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
                let mut world = World::new(bench.children, bench.hosts.len(), bench.capacity);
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
            ];
            let reached = [reached::<true>(&keeping), reached::<false>(&falling)].concat();
            assert!(
                reached.iter().all(|&(_, runs)| runs >= 20),
                "runs of 200 per target: {reached:?}"
            );
        }

        /// A gap sends each stream's rows from before it ahead of any row after it, so a stream
        /// whose retune sends a row at once never runs ahead of one still filling a packet.
        #[test]
        fn a_gap_sends_every_stream_s_rows_before_it_first() {
            let mut world = World::new(0, 1, 64);
            [
                Step::Sample(0, 24),
                Step::Ask(0, 0, "dev.restart", Vec::new()),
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
            world.take(&Step::Sample(0, 15));
            world.take(&Step::Rollover(0, 1));
            world.take(&Step::Sample(0, 15));
            world.take(&Step::Ask(0, 0, "dev.restart", Vec::new()));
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
            world.take(&Step::Ask(0, 0, "dev.start", Vec::new()));
            world.take(&Step::Sample(0, 10));
            world.take(&Step::Relabel(0, -4));
            (0..3).for_each(|_| {
                world.take(&Step::Sample(0, 10));
                world.take(&Step::Rollover(0, 0));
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
                    PacketType::RPC_REQ,
                    PacketType::SETTING,
                    PacketType::RPC_REP
                ]
            );
            world.keeps();
        }
    }
}
