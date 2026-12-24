//! The [`RpcRegistry`] of RPCs a device offers, read with `rpc.listinfo`, and
//! what the device states of them, read with `rpc.description`.

use super::cache;
use super::error::CallError;
use super::reply::{PendingReply, ReadPipeline, READ_WINDOW};
use super::value::RpcMetaExt;
use crate::data::ColumnNames;
use crate::proto::description::{self as wire, Description, Kind, Marks, Range};
use crate::proto::rpc::{RpcAccess, RpcError, RpcMeta, RpcMetaFlags, RpcValueType};
use crate::proto::SessionId;
use crate::tio::rpc::RpcReply;
use std::collections::BTreeMap;
use std::fmt;
use twinleaf_device::rpc::{Channel, Std, STANDARD};

/// The most walks one load makes of a table that keeps changing.
const WALK_ATTEMPTS: usize = 3;

/// The boot a device is in, which a heartbeat also carries.
const SESSION: &str = "dev.session";

/// What a device states of its table, read in blocks from an offset.
const DESCRIPTION: &str = "rpc.description";

/// The most bytes of a description a load reads. A longer one is cut there and states nothing.
const DESCRIPTION_MAX: usize = 1 << 20;

/// Why a device's RPC table could not be loaded.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum RpcRegistryError {
    /// A call during the walk failed.
    #[error("RPC error: {0}")]
    DeviceRpcError(#[from] CallError),
    /// The table changed during every walk, as `dev.priv` and `dev.priv.lock`
    /// change it on firmware that lists a different table once unlocked.
    /// Loading again once it settles succeeds.
    #[error("the RPC table changed during the walk")]
    TableChanged,
}

/// Another entry a relation or a group points at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcTarget {
    /// The entry of this name.
    Entry(String),
    /// A privileged entry, which a locked session is not listed.
    Hidden,
}

/// How an entry stands to one other entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcRelation {
    /// It stands alone.
    None,
    /// It is another form of the target. A write to it moves the target.
    ViewOf(RpcTarget),
    /// The target takes no value above it.
    UpperLimitOf(RpcTarget),
    /// The target takes no value below it.
    LowerLimitOf(RpcTarget),
    /// The device moves it itself while the target is true, and refuses a
    /// write to it then.
    OwnedBy(RpcTarget),
}

/// One end of an edge.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "json",
    derive(serde::Serialize),
    serde(rename_all = "lowercase")
)]
pub enum RpcEnd {
    /// The entry of this name.
    Entry(String),
    /// A privileged entry, which a locked session is not listed.
    Hidden,
    /// What a task of the device takes, by the name the device gives it.
    Output(String),
}

impl From<&RpcTarget> for RpcEnd {
    fn from(target: &RpcTarget) -> RpcEnd {
        match target {
            RpcTarget::Entry(name) => RpcEnd::Entry(name.clone()),
            RpcTarget::Hidden => RpcEnd::Hidden,
        }
    }
}

/// Its name quoted and escaped, as it is the device's text.
impl fmt::Display for RpcEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RpcEnd::Entry(name) | RpcEnd::Output(name) => write!(f, "{name:?}"),
            RpcEnd::Hidden => f.write_str("a hidden entry"),
        }
    }
}

/// A set of entries a device treats as one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcGroup {
    /// Its name.
    pub name: String,
    /// The position among [`RpcRegistry::groups`] of the group it lies in.
    pub parent: Option<usize>,
    /// The entry that says why the group holds a write.
    pub reason: Option<RpcTarget>,
    /// The names of its entries, in the order the device lists them.
    pub entries: Vec<String>,
}

/// One RPC a device offers, and what the device states of it.
#[derive(Debug, Clone)]
pub struct RpcDescriptor {
    /// The name a call uses, such as `dev.name`.
    pub full_name: String,
    /// Its type, access, and flags.
    pub meta: RpcMeta,
    /// What it is, [`Kind::Unstated`] where the device does not say.
    pub kind: Kind,
    /// Whether a host asks a person before a write, and how its names read.
    pub marks: Marks,
    /// How it stands to one other entry.
    pub relation: RpcRelation,
    /// The unit of its value, empty for none.
    pub unit: String,
    /// The values it takes, where the device states them.
    pub range: Option<Range>,
    /// The names of its values or of its bits, as [`Marks::choice`] says.
    pub names: Vec<String>,
    /// The position among [`RpcRegistry::groups`] of the group it lies in.
    pub group: Option<usize>,
}

impl RpcDescriptor {
    /// Creates a descriptor of `name` from the metadata word the device
    /// sends, with nothing stated of it.
    pub fn from_meta(meta: u16, name: String) -> RpcDescriptor {
        RpcDescriptor {
            full_name: name,
            meta: RpcMeta::from_bits(meta),
            kind: Kind::Unstated,
            marks: Marks::default(),
            relation: RpcRelation::None,
            unit: String::new(),
            range: None,
            names: Vec::new(),
            group: None,
        }
    }

    /// What the entry is for, from the standard table when it is a standard
    /// entry and from its metadata otherwise, or `None` where neither says.
    pub fn channel(&self) -> Option<Channel> {
        if let Some(index) = STANDARD.iter().position(|spec| spec.name == self.full_name) {
            return Std::at(index).map(Std::channel);
        }
        if self.meta.is_unknown() {
            return None;
        }
        let flags = self.meta.flags();
        match (
            flags.contains(RpcMetaFlags::PRIVILEGED),
            flags.contains(RpcMetaFlags::ANNOUNCED),
            self.meta.access(),
        ) {
            (true, _, _) => Some(Channel::Diagnostic),
            (false, _, RpcAccess::Action) => Some(Channel::Action),
            (false, true, RpcAccess::ReadWrite) => Some(Channel::Setting),
            (false, true, RpcAccess::ReadOnly) => Some(Channel::Report),
            (false, true, RpcAccess::WriteOnly) => None,
            (false, false, RpcAccess::ReadWrite | RpcAccess::ReadOnly | RpcAccess::WriteOnly) => {
                None
            }
        }
    }

    /// Whether the entry is the protocol's own, how the host speaks to the
    /// device, which no person calls.
    pub fn is_protocol(&self) -> bool {
        self.channel() == Some(Channel::Protocol)
    }

    /// Whether a call with no argument reads a value of the type the entry
    /// declares, which a capture or an untyped entry does not.
    pub fn is_readable(&self) -> bool {
        matches!(
            self.meta.access(),
            RpcAccess::ReadOnly | RpcAccess::ReadWrite
        ) && !matches!(self.meta.kind(), RpcValueType::Raw { .. })
    }

    /// Whether the device wants a person asked before a call with `arg`, its
    /// encoded argument, empty for none. It never does of a read.
    pub fn asks(&self, arg: &[u8]) -> bool {
        let (on, off) = (self.marks.confirm_true, self.marks.confirm_false);
        match (self.meta.text_type(), arg) {
            (_, []) if self.is_readable() => false,
            (RpcValueType::Bool, [0]) => off,
            (RpcValueType::Bool, [_]) => on,
            _ => on || off,
        }
    }
}

/// The RPCs a device offers, by name, with what the device states of them.
/// A firmware image fixes one table for a locked session and one for an
/// unlocked one, each under its own hash.
#[derive(Debug)]
pub struct RpcRegistry {
    rpcs: BTreeMap<String, RpcDescriptor>,
    listed: Vec<(String, u16)>,
    description: Vec<u8>,
    groups: Vec<RpcGroup>,
    edges: Vec<(RpcEnd, RpcEnd)>,
    outputs: Vec<String>,
    columns: Vec<ColumnNames>,
    /// What its file says of it, looked for once.
    #[cfg(feature = "json")]
    sentences: std::sync::OnceLock<super::Sentences>,
    /// The device's `rpc.hash`, when the table came from a device.
    pub hash: Option<u32>,
    /// The session the table was read in, `None` where the firmware has no
    /// `dev.session`.
    pub session: Option<SessionId>,
}

impl RpcRegistry {
    /// Creates a registry of `specs` in the order a device lists them, with
    /// no groups, edges, hash or session.
    pub fn new(specs: Vec<RpcDescriptor>) -> Self {
        Self {
            listed: specs
                .iter()
                .map(|spec| (spec.full_name.clone(), spec.meta.bits()))
                .collect(),
            rpcs: specs
                .into_iter()
                .map(|spec| (spec.full_name.clone(), spec))
                .collect(),
            description: Vec::new(),
            groups: Vec::new(),
            edges: Vec::new(),
            outputs: Vec::new(),
            columns: Vec::new(),
            #[cfg(feature = "json")]
            sentences: Default::default(),
            hash: None,
            session: None,
        }
    }

    /// Loads one device's RPC table through `submit`.
    ///
    /// Reads `dev.name`, `rpc.hash`, and `dev.session` first. On a cache
    /// miss it walks `rpc.listinfo` with [`READ_WINDOW`] calls in flight. A
    /// descriptor whose read times out is asked again as [`ReadPipeline`]
    /// does, and the walk keeps every descriptor read so far. The third
    /// timeout of one descriptor fails the load. A table that lists
    /// `rpc.description` has as many bytes of it read after the walk as the
    /// device says it holds, and a read of it that fails fails the load. A
    /// walk counts only when `rpc.hash` and then the number of entries read
    /// the same after it, and only then is it cached. A device unlocked again
    /// after it was locked meanwhile has the hash it had, though the walk may
    /// have read the shorter table of the locked one. Otherwise the table is
    /// walked again under the hash it has now, up to [`WALK_ATTEMPTS`] times.
    pub(crate) async fn load_with(
        submit: impl Fn(&str, &[u8]) -> PendingReply,
    ) -> Result<Self, RpcRegistryError> {
        let name_reply = submit("dev.name", &[]);
        let hash_reply = submit("rpc.hash", &[]);
        let session_reply = submit(SESSION, &[]);
        let dev_name: String = decode(name_reply.await?)?;
        let hash: u32 = decode(hash_reply.await?)?;
        let session = optional(session_reply.await)?.map(SessionId::new);
        let (mut before, mut walks) = (hash, 1);
        let ((entries, description), held) = loop {
            let path = cache::path(&dev_name, before);
            if let Some(cached) = path.as_deref().and_then(cache::load) {
                break (cached, true);
            }
            let total: u16 = decode(submit("rpc.listinfo", &[]).await?)?;
            let mut entries = cache::Entries::with_capacity(total.into());
            let mut replies = ReadPipeline::new(
                0..total,
                |index: &u16| submit("rpc.listinfo", &index.to_le_bytes()),
                READ_WINDOW,
            );
            while let Some(reply) = replies.next().await {
                let (meta, name) = decode::<(u16, String)>(reply?)?;
                entries.push((name, meta));
            }
            let length: u32 = match entries.iter().any(|(name, _)| name == DESCRIPTION) {
                true => decode(submit(DESCRIPTION, &[]).await?)?,
                false => 0,
            };
            let mut left = (length as usize).min(DESCRIPTION_MAX);
            let mut description = Vec::with_capacity(left);
            while left > 0 {
                let offset = [(description.len() as u32).to_le_bytes()];
                let read = |offset: &&[u8; 4]| submit(DESCRIPTION, *offset);
                let block = ReadPipeline::new(offset.iter(), read, 1).next().await;
                let block = block.transpose()?.unwrap_or_default();
                left = match block.len() {
                    0 => 0,
                    read => left.saturating_sub(read),
                };
                description.extend(block);
            }
            let after: u32 = decode(submit("rpc.hash", &[]).await?)?;
            let held =
                after == before && total == decode::<u16>(submit("rpc.listinfo", &[]).await?)?;
            if let Some(path) = path.as_deref().filter(|_| held) {
                cache::store(path, &entries, &description);
            }
            if held || walks == WALK_ATTEMPTS {
                break ((entries, description), held);
            }
            (before, walks) = (after, walks + 1);
        };
        match held {
            true => Ok(Self::from_entries(
                entries,
                description,
                Some(before),
                session,
            )),
            false => Err(RpcRegistryError::TableChanged),
        }
    }

    /// Creates a registry of `entries` in the order the device lists them and of its `description`
    /// of them. One that is empty, does not read or counts other entries states nothing.
    pub(crate) fn from_entries(
        entries: Vec<(String, u16)>,
        description: Vec<u8>,
        hash: Option<u32>,
        session: Option<SessionId>,
    ) -> Self {
        let read = (!description.is_empty()).then(|| Description::parse(&description));
        let stated = read.and_then(|read| match read {
            Ok(stated) if usize::from(stated.counts().entries) == entries.len() => Some(stated),
            Ok(stated) => {
                let (stated, listed) = (stated.counts().entries, entries.len());
                log::warn!("ignoring an RPC description of {stated} entries for {listed}");
                None
            }
            Err(error) => {
                log::warn!("ignoring an RPC description: {error}");
                None
            }
        });
        let name = |id: u16| entries[usize::from(id)].0.clone();
        let target = |target: wire::Target| match target {
            wire::Target::Entry(id) => RpcTarget::Entry(name(id)),
            wire::Target::Hidden => RpcTarget::Hidden,
        };
        let outputs: Vec<String> = stated
            .iter()
            .flat_map(|stated| stated.outputs())
            .map(str::to_string)
            .collect();
        let end = |end: wire::End| match end {
            wire::End::Entry(id) => RpcEnd::Entry(name(id)),
            wire::End::Hidden => RpcEnd::Hidden,
            wire::End::Output(index) => RpcEnd::Output(outputs[usize::from(index)].clone()),
        };
        let facts = stated
            .iter()
            .flat_map(|stated| stated.entries())
            .map(Some)
            .chain(std::iter::repeat(None));
        let specs: Vec<RpcDescriptor> = entries
            .iter()
            .zip(facts)
            .map(|((name, meta), stated)| {
                let bare = RpcDescriptor::from_meta(*meta, name.clone());
                match stated {
                    None => bare,
                    Some(stated) => RpcDescriptor {
                        kind: stated.kind,
                        marks: stated.marks,
                        relation: match stated.relation {
                            wire::Relation::None => RpcRelation::None,
                            wire::Relation::ViewOf(of) => RpcRelation::ViewOf(target(of)),
                            wire::Relation::UpperLimitOf(of) => {
                                RpcRelation::UpperLimitOf(target(of))
                            }
                            wire::Relation::LowerLimitOf(of) => {
                                RpcRelation::LowerLimitOf(target(of))
                            }
                            wire::Relation::OwnedBy(by) => RpcRelation::OwnedBy(target(by)),
                        },
                        unit: stated.unit.to_string(),
                        range: stated.range,
                        names: stated.names.iter().map(str::to_string).collect(),
                        group: stated.group.map(usize::from),
                        ..bare
                    },
                }
            })
            .collect();
        let groups = stated
            .iter()
            .flat_map(|stated| stated.groups())
            .enumerate()
            .map(|(index, group)| RpcGroup {
                name: group.name.to_string(),
                parent: group.parent.map(usize::from),
                reason: group.reason.map(target),
                entries: specs
                    .iter()
                    .filter(|spec| spec.group == Some(index))
                    .map(|spec| spec.full_name.clone())
                    .collect(),
            })
            .collect();
        let edges = stated
            .iter()
            .flat_map(|stated| stated.edges())
            .map(|edge| (end(edge.from), end(edge.to)))
            .collect();
        let columns = stated.iter().flat_map(ColumnNames::of).collect();
        Self {
            groups,
            edges,
            columns,
            outputs,
            description,
            hash,
            session,
            ..Self::new(specs)
        }
    }

    /// Returns the RPC called `name`, if the device offers it.
    pub fn find(&self, name: &str) -> Option<&RpcDescriptor> {
        self.rpcs.get(name)
    }

    /// Returns every RPC name, sorted.
    pub fn names(&self) -> Vec<String> {
        self.rpcs.keys().cloned().collect()
    }

    /// Returns an iterator over every RPC, sorted by name.
    pub fn iter(&self) -> impl Iterator<Item = &RpcDescriptor> + '_ {
        self.rpcs.values()
    }

    /// Returns the groups the device states, each before the groups in it.
    pub fn groups(&self) -> &[RpcGroup] {
        &self.groups
    }

    /// Returns the dependencies the device states, each as what changes
    /// first and what changes with it.
    pub fn edges(&self) -> &[(RpcEnd, RpcEnd)] {
        &self.edges
    }

    /// Returns the names of what the device's tasks take.
    pub fn outputs(&self) -> &[String] {
        &self.outputs
    }

    /// Returns the stream columns whose values the device names.
    pub fn columns(&self) -> &[ColumnNames] {
        &self.columns
    }

    /// Returns what the source of the device's firmware says of the entries and groups. The first
    /// call looks for the table's [`Sentences`](super::Sentences) file in the folder
    /// `twinleaf/sentences` of the user's data directory, and without one nothing is said.
    #[cfg(feature = "json")]
    #[cfg_attr(docsrs, doc(cfg(feature = "json")))]
    pub fn sentences(&self) -> &super::Sentences {
        let find = |hash| {
            super::Sentences::find(super::Listing {
                hash,
                entries: &self.listed,
                description: &self.description,
            })
        };
        let find = || self.hash.map(find).unwrap_or_default();
        self.sentences.get_or_init(find)
    }

    /// Returns the name and metadata word of each RPC in the order the
    /// device lists them, and the description the device gave of them.
    pub(crate) fn listed(&self) -> (&[(String, u16)], &[u8]) {
        (&self.listed, &self.description)
    }
}

/// Decodes the reply of an RPC older firmware may lack, or `None` when the
/// device has no such RPC.
fn optional(reply: Result<Vec<u8>, CallError>) -> Result<Option<u32>, RpcRegistryError> {
    match reply {
        Ok(reply) => decode(reply).map(Some),
        Err(CallError::DeviceError(payload)) if payload.error == RpcError::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn decode<T: RpcReply>(reply: Vec<u8>) -> Result<T, RpcRegistryError> {
    T::decode_reply(&reply)
        .map_err(|error| RpcRegistryError::DeviceRpcError(CallError::InvalidReply(error.into())))
}

#[cfg(test)]
mod tests {
    use super::super::error::RpcErrorPayload;
    use super::super::reply::{poll_once, resolved, timed_out};
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::task::Poll;

    fn descriptor(name: &str) -> Vec<u8> {
        let mut reply = 0x0300u16.to_le_bytes().to_vec();
        reply.extend_from_slice(name.as_bytes());
        reply
    }

    type Asked = Vec<(String, Vec<u8>)>;

    /// Loads a registry that answers `replies` in order, recording what was
    /// asked. Each call after the last reply fails.
    fn load_recording(replies: Vec<Vec<u8>>) -> (Asked, Result<RpcRegistry, RpcRegistryError>) {
        let asked = RefCell::new(Vec::new());
        let replies = RefCell::new(replies.into_iter());
        let loaded = poll_once(std::pin::pin!(RpcRegistry::load_with(|name, arg| {
            asked.borrow_mut().push((name.to_string(), arg.to_vec()));
            resolved(replies.borrow_mut().next())
        })));
        let Poll::Ready(loaded) = loaded else {
            panic!("the load waits on a reply it was given");
        };
        (asked.into_inner(), loaded)
    }

    /// Loads as [`load_recording`] does, for a walk that runs out of replies.
    fn walk_recording(replies: Vec<Vec<u8>>) -> (Asked, RpcRegistryError) {
        let (asked, loaded) = load_recording(replies);
        let Err(error) = loaded else {
            panic!("the walk runs out of replies");
        };
        (asked, error)
    }

    /// The replies of a device called `name` whose table of `dev.name` alone
    /// keeps the hash `hash` and its length through the walk.
    fn finished_walk(name: &str, hash: u32) -> Vec<Vec<u8>> {
        vec![
            name.as_bytes().to_vec(),
            hash.to_le_bytes().to_vec(),
            7u32.to_le_bytes().to_vec(),
            1u16.to_le_bytes().to_vec(),
            descriptor("dev.name"),
            hash.to_le_bytes().to_vec(),
            1u16.to_le_bytes().to_vec(),
        ]
    }

    /// A walk whose hash holds is cached, and the next load of that hash
    /// reads the table from the cache after the name, hash and session.
    #[test]
    fn a_finished_walk_is_cached_and_the_next_load_reads_the_cache() {
        let _cache = cache::Scratch::new();
        let hash = 0x0bad_cafe;
        let (_, walked) = load_recording(finished_walk("test-device", hash));
        let walked = walked.expect("the walk finishes");

        let (asked, cached) = load_recording(finished_walk("test-device", hash)[..3].to_vec());
        let cached = cached.expect("the table loads from the cache");

        assert_eq!(asked.len(), 3, "the cached table was walked again");
        assert_eq!(cached.names(), walked.names());
        assert_eq!(cached.names(), ["dev.name"]);
        assert_eq!(
            (cached.hash, cached.session),
            (Some(hash), Some(SessionId::new(7)))
        );
    }

    /// A test holds no cache directory of its own unless it asks for one, so
    /// a walk that finishes, as one does under a mutation that ignores a
    /// moved hash, leaves no file in the user's cache for a later run to
    /// load.
    #[test]
    fn a_finished_walk_writes_nothing_to_the_users_cache() {
        const NAME: &str = "registry-test-without-a-cache";
        let hash = 0x5eed_cafe;
        let (_, loaded) = load_recording(finished_walk(NAME, hash));

        assert!(loaded.is_ok(), "the walk finishes");
        assert_eq!(cache::path(NAME, hash), None);
        let users = directories::BaseDirs::new()
            .map(|dirs| dirs.cache_dir().join("twinleaf"))
            .map(|dir| dir.join(format!("{NAME}.{hash:x}.table")));
        assert!(
            !users.is_some_and(|file| file.exists()),
            "the walk wrote the user's cache"
        );
    }

    /// A table of three entries and `rpc.description`, listed out of name order, and a description
    /// of it that names a hidden entry, an output and a column.
    fn described() -> (Vec<(String, u16)>, Vec<u8>) {
        struct All(Vec<u8>);
        impl wire::Sink for All {
            fn put(&mut self, bytes: &[u8]) {
                self.0.extend(bytes);
            }
        }
        let names = ["part.level", "part.most", "part.enable", DESCRIPTION];
        let request = |group, relation| wire::Entry {
            group: Some(group),
            kind: Kind::Request,
            marks: Marks::default(),
            relation,
            unit: "V",
            range: None,
            names: wire::Names::NONE,
        };
        let entry = wire::Target::Entry;
        let level = wire::Entry {
            range: Some(Range::Uint {
                size: 4,
                min: 0,
                max: 10,
                step: None,
            }),
            ..request(1, wire::Relation::OwnedBy(entry(2)))
        };
        let enable = wire::Entry {
            marks: Marks {
                confirm_true: true,
                confirm_false: false,
                choice: true,
            },
            unit: "",
            names: wire::Names::of(&["off", "on"]),
            ..request(0, wire::Relation::None)
        };
        let unstated = wire::Entry {
            group: None,
            kind: Kind::Unstated,
            unit: "",
            ..request(0, wire::Relation::None)
        };
        let counts = wire::Counts {
            groups: 2,
            outputs: 1,
            entries: 4,
            edges: 2,
            columns: 1,
        };
        let mut sink = All(Vec::new());
        let mut writer = wire::Writer::new(&mut sink, counts);
        writer.group(&wire::Group {
            parent: None,
            reason: Some(wire::Target::Hidden),
            name: "part",
        });
        writer.group(&wire::Group {
            parent: Some(0),
            reason: None,
            name: "inner",
        });
        writer.entry(&level);
        writer.entry(&request(0, wire::Relation::UpperLimitOf(entry(0))));
        writer.entry(&enable);
        writer.entry(&unstated);
        writer.edge(wire::Edge {
            from: wire::End::Entry(1),
            to: wire::End::Entry(0),
        });
        writer.edge(wire::Edge {
            from: wire::End::Hidden,
            to: wire::End::Output(0),
        });
        writer.output("part.drive");
        writer.column(&wire::Column {
            stream: 1,
            column: 2,
            choice: true,
            names: wire::Names::of(&["idle", "busy"]),
        });
        writer.finish();
        let entries = names.map(|name| (name.to_string(), 0x0300));
        (entries.to_vec(), sink.0)
    }

    /// A registry states of each entry what the description states at its listed position, by
    /// name, and hands both on as given. A description that counts other entries or is cut states nothing.
    #[test]
    fn a_description_states_its_facts_of_the_entries_by_name() {
        let (entries, description) = described();
        let table = RpcRegistry::from_entries(entries.clone(), description.clone(), None, None);
        let entry = |name: &str| RpcTarget::Entry(name.to_string());
        let names = |names: &[&str]| {
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>()
        };

        let level = table.find("part.level").unwrap();
        assert_eq!((level.kind, level.unit.as_str()), (Kind::Request, "V"));
        assert_eq!(level.relation, RpcRelation::OwnedBy(entry("part.enable")));
        assert_eq!(level.group, Some(1));
        assert!(matches!(level.range, Some(Range::Uint { max: 10, .. })));
        let most = table.find("part.most").unwrap();
        assert_eq!(
            most.relation,
            RpcRelation::UpperLimitOf(entry("part.level"))
        );
        let enable = table.find("part.enable").unwrap();
        assert!(enable.marks.confirm_true && enable.marks.choice);
        assert_eq!(enable.names, ["off", "on"]);
        assert_eq!(table.find(DESCRIPTION).unwrap().kind, Kind::Unstated);
        assert_eq!(
            table.groups(),
            [
                RpcGroup {
                    name: "part".to_string(),
                    parent: None,
                    reason: Some(RpcTarget::Hidden),
                    entries: names(&["part.most", "part.enable"]),
                },
                RpcGroup {
                    name: "inner".to_string(),
                    parent: Some(0),
                    reason: None,
                    entries: names(&["part.level"]),
                },
            ]
        );
        let (most, level) = ("part.most".to_string(), "part.level".to_string());
        assert_eq!(
            table.edges(),
            [
                (RpcEnd::Entry(most), RpcEnd::Entry(level)),
                (RpcEnd::Hidden, RpcEnd::Output("part.drive".to_string())),
            ]
        );
        assert_eq!(table.outputs(), ["part.drive"]);
        assert_eq!(
            table.columns(),
            [ColumnNames {
                stream: 1,
                column: 2,
                choice: true,
                names: names(&["idle", "busy"]),
            }]
        );
        assert_eq!(table.listed(), (&entries[..], &description[..]));

        let shorter = entries[1..].to_vec();
        let cut = description[..description.len() - 1].to_vec();
        for (entries, description) in [(shorter, description), (entries, cut)] {
            let table = RpcRegistry::from_entries(entries.clone(), description.clone(), None, None);
            assert!(table.iter().all(|rpc| rpc.kind == Kind::Unstated));
            assert!(table.groups().is_empty() && table.edges().is_empty());
            assert_eq!(table.listed(), (&entries[..], &description[..]));
        }
    }

    /// A table that lists `rpc.description` has it read ahead of the second hash, each block
    /// from where the last ended up to the length the device gives, and cached with the table.
    #[test]
    fn the_walk_reads_a_listed_description_in_blocks_and_caches_it() {
        let _cache = cache::Scratch::new();
        let (entries, description) = described();
        let hash = 0x0bad_cafeu32.to_le_bytes().to_vec();
        let head = vec![
            b"test-device".to_vec(),
            hash.clone(),
            7u32.to_le_bytes().to_vec(),
        ];
        let listed = entries.iter().map(|(name, _)| descriptor(name));
        let (first, second) = description.split_at(description.len() / 2);
        let length = (description.len() as u32).to_le_bytes().to_vec();
        let blocks = [length, first.to_vec(), second.to_vec()];
        let count = 4u16.to_le_bytes().to_vec();
        let replies = head.iter().cloned().chain([count.clone()]);
        let replies = replies.chain(listed).chain(blocks).chain([hash, count]);

        let (asked, walked) = load_recording(replies.collect());
        let walked = walked.expect("the walk finishes");
        let offsets = [0, first.len()].map(|at| (at as u32).to_le_bytes().to_vec());
        let reads = [Vec::new()].into_iter().chain(offsets);
        let reads: Vec<_> = reads.map(|arg| (DESCRIPTION.to_string(), arg)).collect();
        assert_eq!(asked[8..11], reads);
        assert_eq!(asked[11], ("rpc.hash".to_string(), Vec::new()));
        assert_eq!(walked.listed(), (&entries[..], &description[..]));

        let (asked, cached) = load_recording(head);
        assert_eq!(asked.len(), 3, "the cached table was walked again");
        let cached = cached.expect("the table loads from the cache");
        assert_eq!(cached.listed(), (&entries[..], &description[..]));
    }

    #[test]
    fn the_walk_asks_for_the_name_the_hash_the_session_then_each_descriptor() {
        // A test has no cache, so the walk has to enumerate.
        let (asked, error) = walk_recording(vec![
            b"test-device".to_vec(),
            0xdead_beefu32.to_le_bytes().to_vec(),
            7u32.to_le_bytes().to_vec(),
            2u16.to_le_bytes().to_vec(),
            descriptor("dev.name"),
        ]);

        assert_eq!(
            asked,
            [
                ("dev.name".to_string(), Vec::new()),
                ("rpc.hash".to_string(), Vec::new()),
                (SESSION.to_string(), Vec::new()),
                ("rpc.listinfo".to_string(), Vec::new()),
                ("rpc.listinfo".to_string(), vec![0, 0]),
                ("rpc.listinfo".to_string(), vec![1, 0]),
            ]
        );
        assert!(matches!(
            error,
            RpcRegistryError::DeviceRpcError(CallError::ResponseLost)
        ));
    }

    /// After `dev.priv` mid-walk, the descriptors came partly from each table,
    /// and one that locks and unlocks again leaves the hash as it was and the
    /// count of the locked table. Neither walk is cached or returned, and the
    /// table is walked again.
    #[test]
    fn a_table_that_changes_during_the_walk_is_walked_again() {
        let _cache = cache::Scratch::new();
        let (before, moved) = (0x0bad_c0deu32, 0x0bad_c0dfu32);
        for (after, count) in [(moved, None), (before, Some(2u16.to_le_bytes().to_vec()))] {
            let counts = 1 + usize::from(count.is_some());
            let walk = finished_walk("test-device", before).into_iter().take(5);
            let ends = [after.to_le_bytes().to_vec()].into_iter().chain(count);
            let (asked, error) = walk_recording(walk.chain(ends).collect());

            let count = ("rpc.listinfo".to_string(), Vec::new());
            assert_eq!(asked[5], ("rpc.hash".to_string(), Vec::new()));
            assert_eq!(asked[6..], vec![count; counts]);
            assert!(matches!(
                error,
                RpcRegistryError::DeviceRpcError(CallError::ResponseLost)
            ));
            let stale = cache::path("test-device", before).expect("the scratch directory");
            assert!(!stale.exists(), "the mixed walk was cached");
        }
    }

    /// An entry whose read times out once is asked again, and the walk
    /// loads every entry.
    #[test]
    fn a_walk_in_which_one_entry_times_out_once_loads_every_entry() {
        let hash = 0x0bad_f00du32;
        let first_ask = Cell::new(true);
        let loaded = poll_once(std::pin::pin!(RpcRegistry::load_with(|name, arg| {
            match (name, arg) {
                ("dev.name", _) => resolved(Some(b"test-device".to_vec())),
                ("rpc.hash", _) => resolved(Some(hash.to_le_bytes().to_vec())),
                (SESSION, _) => resolved(Some(7u32.to_le_bytes().to_vec())),
                ("rpc.listinfo", []) => resolved(Some(3u16.to_le_bytes().to_vec())),
                ("rpc.listinfo", [1, 0]) if first_ask.replace(false) => timed_out(),
                ("rpc.listinfo", [index, 0]) => {
                    let names = ["dev.name", "dev.uptime", "test.amplitude"];
                    resolved(Some(descriptor(names[usize::from(*index)])))
                }
                _ => resolved(None),
            }
        })));
        let Poll::Ready(loaded) = loaded else {
            panic!("the load waits on a reply it was given");
        };

        let registry = loaded.expect("the walk loads every entry");
        assert_eq!(
            registry.names(),
            ["dev.name", "dev.uptime", "test.amplitude"]
        );
    }

    #[test]
    fn a_hash_that_never_settles_fails_the_load() {
        let mut replies = vec![
            b"test-device".to_vec(),
            0x0bad_d00du32.to_le_bytes().to_vec(),
            7u32.to_le_bytes().to_vec(),
        ];
        for attempt in 1..=WALK_ATTEMPTS as u32 {
            replies.push(0u16.to_le_bytes().to_vec());
            replies.push((0x0bad_d00d + attempt).to_le_bytes().to_vec());
        }
        let (asked, error) = walk_recording(replies);

        assert_eq!(asked.len(), 3 + 2 * WALK_ATTEMPTS);
        assert!(matches!(error, RpcRegistryError::TableChanged));
    }

    #[test]
    fn a_reply_that_does_not_decode_fails_the_walk() {
        let (asked, error) = walk_recording(vec![b"test-device".to_vec(), vec![0, 1]]);

        assert_eq!(asked.len(), 3, "a two-byte hash should not decode");
        assert!(matches!(
            error,
            RpcRegistryError::DeviceRpcError(CallError::InvalidReply(_))
        ));
    }

    /// Firmware without an RPC the walk reads refuses it, and the walk goes on.
    #[test]
    fn a_device_without_an_optional_rpc_refuses_it_and_the_walk_goes_on() {
        let refused = Err(CallError::DeviceError(RpcErrorPayload {
            error: RpcError::NotFound,
            extra: Vec::new(),
        }));
        assert!(matches!(optional(refused), Ok(None)));
        assert!(matches!(
            optional(Ok(9u32.to_le_bytes().to_vec())),
            Ok(Some(9))
        ));
        assert!(matches!(
            optional(Err(CallError::Timeout)),
            Err(RpcRegistryError::DeviceRpcError(CallError::Timeout))
        ));
    }

    /// A board's own entry, typed `kind`, with `flags`.
    fn entry(name: &str, kind: RpcValueType, flags: &[RpcMetaFlags]) -> RpcDescriptor {
        let flags = flags
            .iter()
            .fold(RpcMetaFlags::default(), |all, flag| all | *flag);
        RpcDescriptor::from_meta(RpcMeta::typed(kind, flags).bits(), name.to_string())
    }

    /// A standard entry, as a device lists it.
    fn standard(name: &str) -> RpcDescriptor {
        let spec = STANDARD
            .iter()
            .find(|spec| spec.name == name)
            .expect("a standard entry");
        RpcDescriptor::from_meta(spec.metadata(), name.to_string())
    }

    #[test]
    fn an_entry_takes_the_channel_its_metadata_or_the_standard_table_says() {
        use RpcMetaFlags as F;
        let f32 = RpcValueType::Float { size: 4 };
        for (desc, expected) in [
            (
                entry(
                    "therm.enable",
                    RpcValueType::Bool,
                    &[F::READABLE, F::WRITABLE, F::ANNOUNCED],
                ),
                Some(Channel::Setting),
            ),
            (
                entry("therm.temp", f32, &[F::READABLE, F::ANNOUNCED]),
                Some(Channel::Report),
            ),
            (
                entry("diag.adc.raw", f32, &[F::READABLE, F::PRIVILEGED]),
                Some(Channel::Diagnostic),
            ),
            (
                entry("legacy.value", f32, &[F::READABLE, F::WRITABLE]),
                None,
            ),
            (standard("dev.systime"), Some(Channel::Protocol)),
            (standard("dev.reboot"), Some(Channel::Action)),
        ] {
            assert_eq!(desc.channel(), expected, "{}", desc.full_name);
        }
    }
}
