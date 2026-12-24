//! The RPC table, its `rpc.hash`, and the `rpc.*` methods that describe it.
//!
//! An entry carries the flags word libtio firmware uses, since `rpc.hash` is a
//! CRC over that encoding, and the wire metadata is derived from it.
//!
//! The table is fixed per firmware image. A locked session is listed its public
//! entries and an unlocked one the privileged entries after them, so `rpc.hash`
//! has one value for each. A privileged entry says so in its metadata, and a
//! locked session calling it is refused.

use twinleaf_proto::packet::Packet;
use twinleaf_proto::rpc::{RpcError, RpcMetaFlags};
use twinleaf_proto::serial::CRC32;

use crate::rpc::facts::{Confirm, Facts, Named, Role};

/// Bytes in `dev.uid`, an MCU's 96-bit unique id.
pub const UID_SIZE: usize = 12;

/// Largest RPC reply: the payload less the two-byte request id.
pub const REPLY_MAX: usize = Packet::MAX_PAYLOAD - 2;

/// The value an RPC replies with.
pub type Reply = heapless::Vec<u8, REPLY_MAX>;

/// How a method is called.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    /// With a custom argument and reply format.
    Std = 1,
    /// With no argument and no reply.
    Action = 2,
    /// Read with no argument, written with a value.
    Prop = 3,
}

/// What kind of value a method declares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Undeclared.
    Any,
    /// None.
    Void,
    /// Unsigned integer of this many bytes.
    Uint(u16),
    /// Signed integer of this many bytes.
    Int(u16),
    /// Float of this many bytes.
    Float(u16),
    /// String.
    String,
    /// A flag: one byte on the wire, and typed as a bool to hosts.
    Bool,
    /// Raw bytes of this exact length, or of any length at zero.
    Bytes(u16),
}

impl Kind {
    const fn bits(self) -> u32 {
        let (kind, size) = match self {
            Kind::Any => (0, 0),
            Kind::Void => (1, 0),
            Kind::Uint(size) => (2, size),
            Kind::Int(size) => (3, size),
            Kind::Float(size) => (4, size),
            Kind::String => (5, 0),
            Kind::Bool => (2, 1),
            Kind::Bytes(size) => (6, size),
        };
        kind << 4 | (size as u32) << 8
    }
}

/// Who may read and write a method without privilege, and whether it persists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Access(u8);

impl Access {
    /// Privileged callers only.
    pub const NONE: Self = Self(0);
    /// Readable.
    pub const READ: Self = Self(0x1);
    /// Writable.
    pub const WRITE: Self = Self(0x2);
    /// Readable and writable.
    pub const RW: Self = Self(0x3);
    /// Persisted across reboots.
    pub const PERSISTENT: Self = Self(0x20);
    /// Every change is announced, so a host may cache the value.
    pub const ANNOUNCED: Self = Self(0x40);

    /// Whether every bit of `other` is set.
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Both sets of bits.
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// The same access granted to a privileged session only. Read and write
    /// move into bits `0x4` and `0x8`.
    pub const fn privileged(self) -> Self {
        Self((self.0 & Self::RW.0) << 2 | self.0 & !Self::RW.0)
    }

    /// The read and write it grants, privileged or not, as `rpc.info` reports
    /// them.
    pub const fn granted(self) -> Self {
        Self(self.0 | (self.0 & 0xC) >> 2)
    }

    /// Whether only a privileged session may call it.
    pub const fn is_privileged(self) -> bool {
        self.0 & Self::RW.0 == 0
    }
}

impl core::ops::BitOr for Access {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        self.union(other)
    }
}

/// One entry of the table: what `rpc.*` introspection and `rpc.hash` see.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcSpec {
    /// Method name.
    pub name: &'static str,
    /// How it is called.
    pub method: Method,
    /// What kind of value it declares.
    pub kind: Kind,
    /// Who may call it.
    pub access: Access,
    /// Description, hashed but not otherwise reported.
    pub desc: &'static str,
    /// Signature, hashed but not otherwise reported.
    pub signature: &'static str,
    /// Metadata bits the flags word cannot carry, such as capture.
    pub extra_meta: u16,
    /// What the board states of it beyond the above, which its description carries.
    pub facts: &'static Facts,
}

impl RpcSpec {
    /// An entry with no description or signature.
    pub const fn new(name: &'static str, method: Method, kind: Kind, access: Access) -> Self {
        Self {
            name,
            method,
            kind,
            access,
            desc: "",
            signature: "",
            extra_meta: 0,
            facts: &Facts::UNSTATED,
        }
    }

    /// A method with a custom argument and reply format.
    pub const fn std(name: &'static str, access: Access) -> Self {
        Self::new(name, Method::Std, Kind::Any, access)
    }

    /// A method with no argument and no reply.
    pub const fn action(name: &'static str) -> Self {
        Self::new(name, Method::Action, Kind::Void, Access::WRITE)
    }

    /// A property read with no argument and written with a value.
    pub const fn prop(name: &'static str, kind: Kind, access: Access) -> Self {
        Self::new(name, Method::Prop, kind, access)
    }

    /// The same entry with metadata bits beyond the flags word.
    pub const fn with_extra_meta(self, extra_meta: u16) -> Self {
        Self { extra_meta, ..self }
    }

    /// The same entry, described by `facts`.
    pub const fn described(self, facts: &'static Facts) -> Self {
        Self { facts, ..self }
    }

    /// The same entry, its every change announced so a host may cache it.
    pub const fn announced(self) -> Self {
        Self {
            access: self.access.union(Access::ANNOUNCED),
            ..self
        }
    }

    /// The same entry, reached only by a session `dev.priv` has unlocked.
    pub const fn privileged(self) -> Self {
        Self {
            access: self.access.privileged(),
            ..self
        }
    }

    /// The flags word libtio firmware keeps for the entry, which `rpc.hash`
    /// covers: method kind, value type and size, then access in the top byte.
    pub const fn flags(&self) -> u32 {
        self.method as u32 | self.kind.bits() | (self.access.0 as u32) << 24
    }

    /// The metadata `rpc.info` and `rpc.listinfo` report.
    pub fn metadata(&self) -> u16 {
        let (kind, size) = match self.kind {
            Kind::Any => return self.extra_meta,
            Kind::Void => return 0x8000 | self.extra_meta,
            Kind::Uint(size) => (0, size),
            Kind::Int(size) => (1, size),
            Kind::Float(size) => (2, size),
            Kind::String => (3, 0),
            Kind::Bool => (4, 1),
            Kind::Bytes(size) => (5, size),
        };
        if size > 0xF {
            return self.extra_meta;
        }
        let granted = self.access.granted();
        let flags = [
            (granted.contains(Access::READ), RpcMetaFlags::READABLE),
            (granted.contains(Access::WRITE), RpcMetaFlags::WRITABLE),
            (
                granted.contains(Access::PERSISTENT),
                RpcMetaFlags::PERSISTENT,
            ),
            (granted.contains(Access::ANNOUNCED), RpcMetaFlags::ANNOUNCED),
            (self.access.is_privileged(), RpcMetaFlags::PRIVILEGED),
        ]
        .into_iter()
        .filter(|(set, _)| *set)
        .fold(0, |meta, (_, flag)| meta | flag.bits());
        0x8000 | size << 4 | kind | flags | self.extra_meta
    }
}

/// What a table entry is for, which decides how a host treats it.
///
/// | Channel | Metadata | A host |
/// |---|---|---|
/// | `Setting` | `READABLE \| WRITABLE \| ANNOUNCED`, may persist | caches it, writes it |
/// | `Report` | `READABLE \| ANNOUNCED` | caches it |
/// | `Protocol` | as the method needs, unannounced | uses it to speak to the device, or reads it for the time |
/// | `Action` | neither readable nor writable | calls it |
/// | `Diagnostic` | `READABLE \| PRIVILEGED`, unannounced | reads it when asked, unlocked |
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Channel {
    /// Host-configured, announced on every change.
    Setting,
    /// State the device moves, announced on every change.
    Report,
    /// How a host talks to the device, introspection, upload, privilege, and
    /// the clocks that move every read.
    Protocol,
    /// Something the device does.
    Action,
    /// A developer's number, privileged and never announced.
    Diagnostic,
}

impl Channel {
    /// The channel's name in lower case, as `setting`, which a host prints
    /// and a page reads.
    pub fn name(self) -> &'static str {
        match self {
            Channel::Setting => "setting",
            Channel::Report => "report",
            Channel::Protocol => "protocol",
            Channel::Action => "action",
            Channel::Diagnostic => "diagnostic",
        }
    }
}

/// Declare the standard table once: the variant [`Std`] answers by, the name
/// the entry carries, its [`Channel`], and the [`RpcSpec`] constructor that
/// describes it.
macro_rules! standard {
    ($($variant:ident $name:literal $channel:ident $method:ident($($arg:expr),*) $(.$build:ident())* $([$facts:expr])?,)*) => {
        /// One entry of [`STANDARD`], in the id order that is on the wire.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Std {
            $(#[doc = $name] $variant,)*
        }

        impl Std {
            /// The entry a table position names, or `None` past the standard
            /// table, where a board's own entries begin.
            pub fn at(index: usize) -> Option<Self> {
                const ALL: &[Std] = &[$(Std::$variant,)*];
                ALL.get(index).copied()
            }

            /// What the entry is for.
            pub const fn channel(self) -> Channel {
                match self {
                    $(Std::$variant => Channel::$channel,)*
                }
            }
        }

        /// The RPCs every Twinleaf platform declares, in the id order that is
        /// on the wire.
        ///
        /// A platform that does not implement a listed RPC answers
        /// [`RpcError::State`].
        pub static STANDARD: &[RpcSpec] =
            &[$(RpcSpec::$method($name $(, $arg)*)$(.$build())*$(.described($facts))?,)*];
    };
}

/// An action a host asks a person about before it runs it.
static CONFIRMED: Facts = Facts::new(Role::Action).confirm(Confirm::Always);
/// The password, which a host asks a person about before it writes it.
static PASSWORD: Facts = Facts::new(Role::Request).confirm(Confirm::Always);
static SYSTIME: Facts = Facts::UNSTATED.unit("ns");
static UPTIME: Facts = Facts::UNSTATED.unit("s");
static LIFETIME: Facts = Facts::new(Role::Report).unit("h");
static AUTOSTART: Facts = Facts::new(Role::Request).unit("s");
static SYNC_DELAY: Facts = Facts::new(Role::Request).unit("ns");
static BROADCAST_PERIOD: Facts = Facts::new(Role::Request).unit("ms");
/// The codes of `sync.status`, each at the position of its value.
static SYNC_STATUS: Facts =
    Facts::new(Role::Report).names(Named::Choice(&["legacy", "free run", "holdover", "locked"]));
/// What a root gets its time from, each at the position `sync.source` reports.
static SYNC_SOURCE: Facts = Facts::new(Role::Report).names(Named::Choice(&[
    "unknown",
    "atomic clock",
    "GNSS",
    "radio",
    "PTP",
    "NTP",
    "hand set",
    "other",
    "internal oscillator",
]));
/// The classes of IEEE 1588's clockAccuracy, which `sync.accuracy` and `sync.error` report.
static SYNC_ACCURACY: Facts = Facts::new(Role::Report).names(Named::Choice(&[
    "within 25 ns",
    "within 100 ns",
    "within 250 ns",
    "within 1 us",
    "within 2.5 us",
    "within 10 us",
    "within 25 us",
    "within 100 us",
    "within 250 us",
    "within 1 ms",
    "within 2.5 ms",
    "within 10 ms",
    "within 25 ms",
    "within 100 ms",
    "within 250 ms",
    "within 1 s",
    "within 10 s",
    "beyond 10 s",
    "unknown",
]));
static SYNC_HOLDOVER: Facts = Facts::new(Role::Report).unit("min");

standard! {
    Metadata "dev.metadata" Protocol std(Access::RW),
    Systime "dev.systime" Protocol prop(Kind::Uint(8), Access::READ) [&SYSTIME],
    Reboot "dev.reboot" Action action() [&CONFIRMED],
    Loglevel "dev.loglevel" Setting prop(Kind::Uint(1), Access::RW).announced(),
    Name "dev.name" Report prop(Kind::String, Access::READ).announced(),
    Model "dev.model" Report prop(Kind::String, Access::READ).announced(),
    Uid "dev.uid" Report prop(Kind::Bytes(UID_SIZE as u16), Access::READ).announced(),
    Serial "dev.serial" Report prop(Kind::String, Access::READ).announced(),
    Revision "dev.revision" Report prop(Kind::Uint(2), Access::READ).announced(),
    Desc "dev.desc" Report prop(Kind::String, Access::READ).announced(),
    Session "dev.session" Report prop(Kind::Uint(4), Access::READ).announced(),
    Mcu "dev.mcu.model" Report prop(Kind::String, Access::READ).announced(),
    FirmwareSerial "dev.firmware.serial" Report prop(Kind::String, Access::READ).announced(),
    ConfLoad "dev.conf.load" Action action() [&CONFIRMED],
    ConfSave "dev.conf.save" Action action(),
    ConfReset "dev.conf.reset" Action action() [&CONFIRMED],
    Uptime "dev.uptime" Protocol prop(Kind::Uint(4), Access::READ) [&UPTIME],
    Upload "dev.firmware.upload" Protocol std(Access::RW),
    Upgrade "dev.firmware.upgrade" Protocol action() [&CONFIRMED],
    RpcName "rpc.name" Protocol std(Access::RW),
    RpcId "rpc.id" Protocol std(Access::RW),
    RpcInfo "rpc.info" Protocol std(Access::RW),
    RpcList "rpc.list" Protocol std(Access::RW),
    RpcListInfo "rpc.listinfo" Protocol std(Access::RW),
    RpcMatch "rpc.match" Protocol std(Access::RW),
    RpcHash "rpc.hash" Report prop(Kind::Uint(4), Access::READ).announced(),
    Autostart "dev.autostart" Setting
        prop(Kind::Uint(1), Access::RW.union(Access::PERSISTENT)).announced() [&AUTOSTART],
    Start "dev.start" Action action(),
    Stop "dev.stop" Action action(),
    Restart "dev.restart" Action action(),
    Abort "dev.firmware.abort" Protocol action(),
    SettingsVersion "settings.version" Protocol prop(Kind::Uint(4), Access::READ),
    SyncStatus "sync.status" Report prop(Kind::Uint(1), Access::READ).announced() [&SYNC_STATUS],
    Lifetime "dev.lifetime" Report prop(Kind::Uint(4), Access::READ).announced() [&LIFETIME],
    SyncDelay "sync.delay" Setting
        prop(Kind::Float(4), Access::RW.union(Access::PERSISTENT)).announced() [&SYNC_DELAY],
    Priv "dev.priv" Protocol std(Access::RW),
    PrivLock "dev.priv.lock" Protocol action().privileged(),
    PrivPassword "dev.priv.password" Protocol
        prop(Kind::String, Access::WRITE.union(Access::PERSISTENT)).privileged() [&PASSWORD],
    BroadcastPeriod "dev.metadata.broadcast.period" Setting
        prop(Kind::Uint(2), Access::RW.union(Access::PERSISTENT)).announced() [&BROADCAST_PERIOD],
    Description "rpc.description" Protocol std(Access::READ),
    EventDrops "dev.egress.event.drops" Report prop(Kind::Uint(4), Access::READ).announced(),
    DataLag "dev.egress.data.lag" Report prop(Kind::Uint(4), Access::READ).announced(),
    AnnounceDrops "dev.egress.announce.drops" Report
        prop(Kind::Uint(4), Access::READ).announced(),
    ReplyDrops "dev.egress.reply.drops" Report prop(Kind::Uint(4), Access::READ).announced(),
    SyncSource "sync.source" Report prop(Kind::Uint(1), Access::READ).announced() [&SYNC_SOURCE],
    SyncSteps "sync.steps" Report prop(Kind::Uint(1), Access::READ).announced(),
    SyncAccuracy "sync.accuracy" Report
        prop(Kind::Uint(1), Access::READ).announced() [&SYNC_ACCURACY],
    SyncError "sync.error" Report prop(Kind::Uint(1), Access::READ).announced() [&SYNC_ACCURACY],
    SyncHoldover "sync.holdover" Report
        prop(Kind::Uint(4), Access::READ).announced() [&SYNC_HOLDOVER],
}

/// The entries a session sees, numbered by their wire id: the public ones in
/// table order, then the privileged ones once `unlocked`, as libtio numbers them.
pub fn listed(table: &[RpcSpec], unlocked: bool) -> impl Iterator<Item = (usize, &RpcSpec)> {
    let entries = table.iter().enumerate();
    let public = entries
        .clone()
        .filter(|(_, spec)| !spec.access.is_privileged());
    let privileged = entries.filter(move |(_, spec)| unlocked && spec.access.is_privileged());
    public.chain(privileged)
}

/// `rpc.hash`: a CRC32 over the name, flags, description, and signature of
/// every entry a session sees, so a host caches the locked and unlocked tables apart.
pub fn hash(table: &[RpcSpec], unlocked: bool) -> u32 {
    hash_with(table, unlocked, |_| {})
}

/// The same CRC32, carried on over the bytes `more` feeds it. A device feeds it the description
/// of the table, so `rpc.hash` moves with what the board states of an entry as it does with the
/// entry.
pub fn hash_with(
    table: &[RpcSpec],
    unlocked: bool,
    more: impl FnOnce(&mut dyn FnMut(&[u8])),
) -> u32 {
    let mut digest = CRC32.digest();
    for (_, spec) in listed(table, unlocked) {
        digest.update(spec.name.as_bytes());
        digest.update(&spec.flags().to_le_bytes());
        digest.update(spec.desc.as_bytes());
        digest.update(spec.signature.as_bytes());
    }
    more(&mut |bytes| digest.update(bytes));
    digest.finalize()
}

/// `rpc.name`: the name of the method at an id.
pub fn name(
    table: &[RpcSpec],
    unlocked: bool,
    arg: &[u8],
    out: &mut Reply,
) -> Result<(), RpcError> {
    let (_, spec) = listed(table, unlocked)
        .nth(index(arg)?)
        .ok_or(RpcError::Invalid)?;
    put(out, spec.name.as_bytes())
}

/// `rpc.id`: the id of the method with a name.
pub fn id(table: &[RpcSpec], unlocked: bool, arg: &[u8], out: &mut Reply) -> Result<(), RpcError> {
    let (id, _) = find(table, unlocked, arg)?;
    put(out, &(id as u16).to_le_bytes())
}

/// `rpc.info`: the metadata of the method with a name.
pub fn info(
    table: &[RpcSpec],
    unlocked: bool,
    arg: &[u8],
    out: &mut Reply,
) -> Result<(), RpcError> {
    let (_, spec) = find(table, unlocked, arg)?;
    put(out, &spec.metadata().to_le_bytes())
}

/// `rpc.list` and `rpc.listinfo`: how many entries the session sees with no
/// argument, or the name of the one at an id, preceded by its metadata for
/// `rpc.listinfo`.
pub fn list(
    table: &[RpcSpec],
    unlocked: bool,
    arg: &[u8],
    with_info: bool,
    out: &mut Reply,
) -> Result<(), RpcError> {
    if arg.is_empty() {
        return put(out, &(listed(table, unlocked).count() as u16).to_le_bytes());
    }
    let (_, spec) = listed(table, unlocked)
        .nth(index(arg)?)
        .ok_or(RpcError::Invalid)?;
    if with_info {
        put(out, &spec.metadata().to_le_bytes())?;
    }
    put(out, spec.name.as_bytes())
}

/// `rpc.match`: autocomplete over the method names, for a host completing what
/// a user typed.
///
/// The argument is a name prefix, optionally followed by `|N` selecting the
/// `N`-th (0-based) match.
///
/// - `dev.na` answers the unique completion `dev.name` as a string when exactly
///   one name starts with the prefix, and a `u16` match count otherwise, zero
///   when nothing matches. A caller tells the two apart by whether the reply
///   starts with the prefix it sent.
/// - `dev.na|0` answers the 0-th matching name, so a caller can cycle through
///   them all. Past the last match it is [`RpcError::Invalid`].
///
/// An empty argument is [`RpcError::Invalid`]. Only the first `|` separates
/// the prefix from the index. An empty tail after it selects index zero. A
/// tail that is not all decimal digits still cuts the prefix but selects
/// nothing, so the reply is the completion or count for that prefix.
pub fn match_name(
    table: &[RpcSpec],
    unlocked: bool,
    args: &[u8],
    out: &mut Reply,
) -> Result<(), RpcError> {
    if args.is_empty() {
        return Err(RpcError::Invalid);
    }
    let (prefix, select) = match args.iter().position(|&byte| byte == b'|') {
        Some(bar) => (&args[..bar], match_index(&args[bar + 1..])),
        None => (args, None),
    };
    let mut matches = listed(table, unlocked)
        .map(|(_, spec)| spec.name)
        .filter(|name| name.as_bytes().starts_with(prefix));

    if let Some(index) = select {
        let name = matches.nth(index).ok_or(RpcError::Invalid)?;
        return put(out, name.as_bytes());
    }

    let mut count: u16 = 0;
    let mut unique = "";
    for name in matches {
        count = count.saturating_add(1);
        unique = name;
    }
    match count {
        1 => put(out, unique.as_bytes()),
        _ => put(out, &count.to_le_bytes()),
    }
}

/// The decimal index after `|`, or `None` when the tail is not all digits. An
/// empty tail is index zero.
fn match_index(digits: &[u8]) -> Option<usize> {
    let mut index: usize = 0;
    for &byte in digits {
        if !byte.is_ascii_digit() {
            return None;
        }
        index = index
            .saturating_mul(10)
            .saturating_add((byte - b'0') as usize);
    }
    Some(index)
}

fn index(arg: &[u8]) -> Result<usize, RpcError> {
    let bytes: [u8; 2] = arg.try_into().map_err(|_| RpcError::ArgsSize)?;
    Ok(usize::from(u16::from_le_bytes(bytes)))
}

fn find<'t>(
    table: &'t [RpcSpec],
    unlocked: bool,
    name: &[u8],
) -> Result<(usize, &'t RpcSpec), RpcError> {
    if name.is_empty() {
        return Err(RpcError::Invalid);
    }
    listed(table, unlocked)
        .map(|(_, spec)| spec)
        .enumerate()
        .find(|(_, spec)| spec.name.as_bytes() == name)
        .ok_or(RpcError::Invalid)
}

/// Append `bytes` to a reply.
pub fn put(out: &mut Reply, bytes: &[u8]) -> Result<(), RpcError> {
    out.extend_from_slice(bytes).map_err(|_| RpcError::NoBufs)
}

/// Answer a read-only property with `value`, refusing a write.
pub fn read(out: &mut Reply, args: &[u8], value: &[u8]) -> Result<(), RpcError> {
    if !args.is_empty() {
        return Err(RpcError::ReadOnly);
    }
    put(out, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What [`STANDARD`] hashes to unlocked, its privileged entries last.
    const HASH: u32 = 0xecd2_258f;

    fn table() -> [RpcSpec; 3] {
        [
            RpcSpec::prop("rpc.hash", Kind::Uint(4), Access::READ),
            RpcSpec::action("dev.stop"),
            RpcSpec::prop("test.enable", Kind::Bool, Access::RW),
        ]
    }

    #[test]
    fn metadata_matches_firmware_encoding() {
        let spec = RpcSpec::prop("test.amplitude", Kind::Float(8), Access::RW);
        assert_eq!(spec.metadata(), 0x8000 | (8 << 4) | 2 | 0x0100 | 0x0200);

        let [hash, stop, enable] = table();
        assert_eq!(hash.metadata(), 0x8000 | (4 << 4) | 0x0100);
        assert_eq!(stop.metadata(), 0x8000);
        assert_eq!(enable.metadata(), 0x8000 | (1 << 4) | 4 | 0x0100 | 0x0200);

        let spec = RpcSpec::std("rpc.list", Access::RW);
        assert_eq!(spec.metadata(), 0);
        let spec = RpcSpec::prop("wide", Kind::Uint(16), Access::RW);
        assert_eq!(spec.metadata(), 0);
    }

    #[test]
    fn hash_covers_name_flags_desc_signature() {
        let table = table();
        let base = hash(&table, true);
        assert_eq!(base, hash(&table.clone(), true));

        let mut renamed = table.clone();
        renamed[0].name = "a.x";
        assert_ne!(base, hash(&renamed, true));

        let mut reflagged = table.clone();
        reflagged[1].access = reflagged[1].access | Access::PERSISTENT;
        assert_ne!(base, hash(&reflagged, true));

        let mut redesc = table.clone();
        redesc[0].desc = "described";
        assert_ne!(base, hash(&redesc, true));

        let mut resig = table;
        resig[0].signature = "u32";
        assert_ne!(base, hash(&resig, true));
    }

    #[test]
    fn the_standard_table_order_is_pinned() {
        assert_eq!(STANDARD.len(), 49);
        assert_eq!(STANDARD.first().unwrap().name, "dev.metadata");
        assert_eq!(STANDARD.last().unwrap().name, "sync.holdover");
        assert_eq!(hash(STANDARD, true), HASH);
    }

    #[test]
    fn the_priv_entries_follow_one_another() {
        let [unlock, lock, password] =
            [Std::Priv, Std::PrivLock, Std::PrivPassword].map(|std| &STANDARD[std as usize]);
        assert_eq!(Std::Priv as usize, 35, "an id on the wire never moves");
        assert_eq!(unlock.name, "dev.priv");
        assert!(
            !unlock.access.is_privileged(),
            "a locked session unlocks it"
        );
        assert_eq!(lock.name, "dev.priv.lock");
        assert!(lock.access.is_privileged());
        assert_eq!(password.name, "dev.priv.password");
        assert_eq!(
            password.metadata(),
            0x8000 | 3 | 0x0200 | 0x0400 | 0x4000,
            "written only, unlocked, and never read or announced"
        );
    }

    /// A setting or report is announced and nothing else is, so a host caches
    /// exactly those, and every privileged standard entry is protocol.
    #[test]
    fn the_channel_decides_what_is_announced_and_privileged() {
        for (index, spec) in STANDARD.iter().enumerate() {
            let channel = Std::at(index).unwrap().channel();
            assert_eq!(
                spec.access.contains(Access::ANNOUNCED),
                matches!(channel, Channel::Setting | Channel::Report),
                "{}",
                spec.name
            );
            assert!(!spec.access.is_privileged() || channel == Channel::Protocol);
        }
        assert_eq!(Std::Uptime.channel(), Channel::Protocol);
        assert_eq!(Std::Systime.channel(), Channel::Protocol);
        assert_eq!(
            STANDARD[Std::Uid as usize].metadata(),
            0x8000 | (12 << 4) | 5 | 0x0100 | 0x2000,
            "twelve raw bytes, a typed report"
        );
        let mcu = &STANDARD[Std::Mcu as usize];
        assert_eq!(
            mcu.metadata(),
            0x8000 | 3 | 0x0100 | 0x2000,
            "a public report"
        );
    }

    #[test]
    fn every_position_of_the_standard_table_names_an_entry() {
        assert_eq!(Std::at(0), Some(Std::Metadata));
        assert_eq!(Std::at(STANDARD.len() - 1), Some(Std::SyncHoldover));
        assert_eq!(Std::at(STANDARD.len()), None);
    }

    fn answer(call: impl FnOnce(&mut Reply) -> Result<(), RpcError>) -> Result<Vec<u8>, RpcError> {
        let mut out = Reply::new();
        call(&mut out).map(|()| out.to_vec())
    }

    #[test]
    fn introspection_answers_by_index_and_by_name() {
        let table = table();

        assert_eq!(
            answer(|out| list(&table, true, &[], false, out)),
            Ok(3u16.to_le_bytes().to_vec())
        );

        assert_eq!(
            answer(|out| name(&table, true, &1u16.to_le_bytes(), out)),
            Ok(b"dev.stop".to_vec())
        );
        assert_eq!(
            answer(|out| name(&table, true, &3u16.to_le_bytes(), out)),
            Err(RpcError::Invalid)
        );
        assert_eq!(
            answer(|out| name(&table, true, &[1], out)),
            Err(RpcError::ArgsSize)
        );

        assert_eq!(
            answer(|out| id(&table, true, b"test.enable", out)),
            Ok(2u16.to_le_bytes().to_vec())
        );
        assert_eq!(
            answer(|out| id(&table, true, b"", out)),
            Err(RpcError::Invalid)
        );
        assert_eq!(
            answer(|out| id(&table, true, b"nope", out)),
            Err(RpcError::Invalid)
        );

        assert_eq!(
            answer(|out| info(&table, true, b"dev.stop", out)),
            Ok(0x8000u16.to_le_bytes().to_vec())
        );

        let listed = answer(|out| list(&table, true, &2u16.to_le_bytes(), true, out)).unwrap();
        assert_eq!(&listed[..2], &table[2].metadata().to_le_bytes());
        assert_eq!(&listed[2..], b"test.enable");
    }

    #[test]
    fn a_reply_that_does_not_fit_is_refused() {
        let mut out = Reply::new();
        assert_eq!(put(&mut out, &[0; REPLY_MAX]), Ok(()));
        assert_eq!(put(&mut out, &[0]), Err(RpcError::NoBufs));
    }

    /// A table shaped like a device's: the standard entries, then two of a
    /// board's own.
    fn named() -> Vec<RpcSpec> {
        STANDARD
            .iter()
            .cloned()
            .chain([
                RpcSpec::prop("board.first", Kind::Uint(4), Access::RW),
                RpcSpec::prop("board.second", Kind::Uint(4), Access::RW),
            ])
            .collect()
    }

    fn matched(args: &[u8]) -> Result<Reply, RpcError> {
        let mut out = Reply::new();
        match_name(&named(), true, args, &mut out).map(|()| out)
    }

    #[test]
    fn match_returns_the_unique_completion() {
        assert_eq!(matched(b"dev.na").unwrap().as_slice(), b"dev.name");
        // An exact name is still a match, and still the only one.
        assert_eq!(matched(b"dev.uptime").unwrap().as_slice(), b"dev.uptime");
    }

    #[test]
    fn match_counts_an_ambiguous_prefix() {
        let expected = named()
            .iter()
            .filter(|spec| spec.name.starts_with("dev.conf."))
            .count() as u16;
        assert!(expected > 1, "the prefix has to be ambiguous to be a test");
        assert_eq!(
            matched(b"dev.conf.").unwrap().as_slice(),
            &expected.to_le_bytes()
        );
    }

    #[test]
    fn match_reports_zero_for_no_match() {
        assert_eq!(
            matched(b"nonsense.").unwrap().as_slice(),
            &0u16.to_le_bytes()
        );
    }

    #[test]
    fn match_selects_by_index_and_sees_board_rpcs() {
        assert_eq!(matched(b"board.|0").unwrap().as_slice(), b"board.first");
        assert_eq!(matched(b"board.|1").unwrap().as_slice(), b"board.second");
        assert_eq!(
            matched(b"board.|2").unwrap_err(),
            RpcError::Invalid,
            "past the last match"
        );
        // An empty index is index zero, and a non-numeric tail selects nothing
        // but still cuts the prefix.
        assert_eq!(matched(b"board.|").unwrap().as_slice(), b"board.first");
        assert_eq!(
            matched(b"board.|x").unwrap().as_slice(),
            &2u16.to_le_bytes()
        );
    }

    #[test]
    fn match_rejects_an_empty_argument() {
        assert_eq!(matched(&[]).unwrap_err(), RpcError::Invalid);
    }
}
