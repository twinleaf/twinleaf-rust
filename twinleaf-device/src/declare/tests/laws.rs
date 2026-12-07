//! What a commit promises a host and the tasks, on groups that read each other's shares listed
//! against the order the values flow.

use twinleaf_proto::rpc::Method;

use super::{read, serving, Latest};
use crate::device::tests::{asking, Harness, BOOT};
use crate::device::{Announcer, Cell as DeviceCell, Entry, Group};
use crate::rpc::{Changed, Persisted, Publish, Reply, RpcSpec, Setting};
use twinleaf_proto::rpc::RpcError;

/// A task that takes each plan it is handed.
struct Runs;

impl<T: 'static> Publish<T> for Runs {
    fn publish(&self, _: T) {}
}

/// A value one group plans and the groups after it read.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Carried {
    /// The value.
    value: u32,
}

/// What [`Head`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Began {
    /// The value.
    value: u32,
}

/// What [`Link`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Passed {
    /// The value.
    value: u32,
}

/// What [`Tail`]'s task runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ended {
    /// The value.
    value: u32,
}

crate::plan! {
    cell Latest;
    /// The source of the value the others read.
    pub struct Head as "head" hold {
        /// The value.
        request level: u32 = 1;
        value (level) = level;
        /// The value, for the groups after it.
        share out: Carried (value);
        /// What its task runs.
        output run: Began (value) => &Runs;
    }
}

crate::plan! {
    cell Latest;
    /// A group that scales what [`Head`] shares and shares it on.
    pub struct Link as "link" hold {
        const head = Head::out;
        /// The scale.
        request gain: u32 = 2;
        value (gain; head) = head.value * gain;
        /// The scaled value.
        view scaled as "scaled": u32 (value) = value;
        /// The scaled value, for the group after it.
        share out: Carried (value);
        /// What its task runs.
        output run: Passed (value) => &Runs;
    }
}

crate::plan! {
    cell Latest;
    /// A group that reads [`Head`] both directly and through [`Link`].
    pub struct Tail as "tail" hold {
        const head = Head::out;
        const link = Link::out;
        /// An offset.
        request offset: u32 = 0;
        value (offset; head, link) = head.value + link.value + offset;
        /// What it sees.
        view seen as "seen": u32 (value) = value;
        /// What its task runs.
        output run: Ended (value) => &Runs;
    }
}

crate::settings! {
    /// The three groups listed against the order their values flow.
    pub struct Against {
        /// The reader of both.
        tail: Tail = Tail::new(),
        /// The relay.
        link: Link = Link::new(),
        /// The source.
        head: Head = Head::new(),
    }
}

/// Entries by name, each with its value as a number.
type Named = Vec<(String, u32)>;

/// One commit of writing `value` to `name`: what it announced, as numbers.
fn committed<S: Group>(device: &mut Harness<S>, name: &str, value: &[u8]) -> Named {
    let asked = asking(Method::ByName(name.as_bytes()), value, &[]);
    let announced = device.send(&asked, BOOT).announced();
    announced
        .into_iter()
        .map(|(name, bytes)| (name, u32::from_le_bytes(bytes.try_into().unwrap())))
        .collect()
}

/// Writes that move the values at their source, in the middle and at the end.
const WRITES: [(&str, u32); 3] = [("head.level", 3), ("link.gain", 3), ("tail.offset", 1)];

/// Each of [`WRITES`] in turn on [`Against`]: what it announced, and what each entry it announced
/// reads once it settled.
fn scripted() -> Vec<(Named, Named)> {
    let mut device = serving(Against::new);
    WRITES
        .iter()
        .map(|&(name, value)| {
            let announced = committed(&mut device, name, &value.to_le_bytes());
            let settled = announced
                .iter()
                .map(|(name, _)| {
                    (
                        name.clone(),
                        u32::from_le_bytes(read(&mut device, name).try_into().unwrap()),
                    )
                })
                .collect();
            (announced, settled)
        })
        .collect()
}

#[test]
fn a_commit_announces_each_entry_at_most_once() {
    let names: Vec<Vec<String>> = scripted()
        .into_iter()
        .map(|(announced, _)| announced.into_iter().map(|(name, _)| name).collect())
        .collect();
    let once: Vec<Vec<&String>> = names
        .iter()
        .map(|names| {
            names
                .iter()
                .enumerate()
                .filter(|&(at, name)| !names[..at].contains(name))
                .map(|(_, name)| name)
                .collect()
        })
        .collect();
    assert_eq!(
        names
            .iter()
            .map(|names| names.iter().collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        once
    );
}

#[test]
fn a_commit_announces_only_what_it_settles_on() {
    let (announced, settled): (Vec<_>, Vec<_>) = scripted().into_iter().unzip();
    assert_eq!(announced, settled);
}

/// A copy of a setting a commit moves whose read always fails, as a host sees it.
struct Unreadable<'a>(&'a mut Setting<u32>);

impl Persisted for Unreadable<'_> {
    fn name(&self) -> &'static str {
        self.0.name()
    }

    fn save(&mut self, _: &mut Reply) -> Result<(), RpcError> {
        Err(RpcError::Undefined)
    }

    fn load(&mut self, _: &[u8], _: &mut Reply) -> Result<Changed, RpcError> {
        Err(RpcError::Undefined)
    }
}

impl DeviceCell for Unreadable<'_> {
    fn spec(&self) -> RpcSpec {
        self.0.spec()
    }

    fn rpc(&mut self, _: &[u8], _: &mut Reply) -> Result<Changed, RpcError> {
        Err(RpcError::Undefined)
    }

    fn reset(&mut self, _: &mut Reply) -> Result<Changed, RpcError> {
        Err(RpcError::Undefined)
    }
}

/// A request, and an echo of it listed last that no host can read.
struct Echoed {
    /// The request.
    asked: Setting<u32>,
    /// Its echo.
    echo: Setting<u32>,
}

impl Group for Echoed {
    fn entries(&mut self, visit: &mut dyn FnMut(Entry<'_>)) {
        visit(Entry::Setting(&mut self.asked));
        visit(Entry::Setting(&mut Unreadable(&mut self.echo)));
    }

    fn refresh(&mut self, to: &mut Announcer<'_>) {
        let _ = to.set(&mut self.echo, self.asked.get());
    }
}

#[test]
fn a_commit_ends_even_when_its_last_entry_cannot_be_read() {
    let mut device = serving(|| Echoed {
        asked: Setting::new("echoed.asked", 0),
        echo: Setting::new("echoed.echo", 0),
    });
    let asked = asking(Method::ByName(b"echoed.asked"), &1u32.to_le_bytes(), &[]);
    assert_eq!(device.send(&asked, BOOT).ends(), [true]);
}
