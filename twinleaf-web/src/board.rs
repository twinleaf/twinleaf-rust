//! What the hub tells every page. The parts of the hub say what is so as
//! often as they like, and two rules hold here for all of them.
//!
//! - A change goes out only when it changes something. The board keeps the
//!   newest message of each [`Topic`], and one that equals it is not sent.
//! - A page that joins is given the newest of every topic, so it holds what
//!   a page that heard every change holds.
//!
//! What a list does not name stands on no page. The routes message lists
//! the devices, and a device's captures message its capture RPCs. The
//! newest of a device or a capture that no list names is kept, and neither
//! sent nor given to a page that joins, until a list names it again. It is
//! then sent after the list.
//!
//! Changes are numbered one more than the last, so a page can tell it missed
//! one.

use crate::protocol::{Frame, Message};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

/// Frames a page may fall behind before it is sent a snapshot instead.
const BACKLOG: usize = 1024;

/// What a message is the newest of, in the order a snapshot holds them. A
/// device is named by its route.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Topic {
    Trace(u16),
    Config,
    Memory,
    Routes,
    Device(String, Kind),
    /// What was lost of a device, which stands whether or not the routes
    /// list it.
    Loss(String),
}

/// What of a device a message is the newest of, in the order a snapshot
/// holds them.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Device,
    Table,
    Settings,
    Captures,
    /// The capture RPC of this name.
    Capture(String),
    Firmware,
    Upgrade,
}

impl Topic {
    /// What `message` is the newest of, or `None` for one that is only
    /// heard once.
    fn of(message: &Message) -> Option<Topic> {
        let (route, kind) = match message {
            Message::Trace { trace } => return Some(Topic::Trace(trace.id)),
            Message::Config { .. } => return Some(Topic::Config),
            Message::Memory { .. } => return Some(Topic::Memory),
            Message::Routes { .. } => return Some(Topic::Routes),
            Message::Loss { route, .. } => return Some(Topic::Loss(route.clone())),
            Message::Hub { .. }
            | Message::Clear
            | Message::Log { .. }
            | Message::Refused { .. } => return None,
            Message::Device { route, .. } => (route, Kind::Device),
            Message::Table { route, .. } => (route, Kind::Table),
            Message::Settings { route, .. } => (route, Kind::Settings),
            Message::Captures { route, .. } => (route, Kind::Captures),
            Message::Capture { route, rpc, .. } => (route, Kind::Capture(rpc.clone())),
            Message::Firmware { route, .. } => (route, Kind::Firmware),
            Message::Upgrade { route, .. } => (route, Kind::Upgrade),
        };
        Some(Topic::Device(route.clone(), kind))
    }
}

pub(crate) struct Board {
    state: Mutex<State>,
}

/// It is all under one lock, so the numbers go out in order, and a page that
/// joins hears each change either in what it is given or after it.
struct State {
    /// The number of the last change sent.
    seq: u64,
    changes: broadcast::Sender<Arc<Frame>>,
    newest: BTreeMap<Topic, Message>,
    /// The topics that stand on a page that heard every change.
    standing: BTreeSet<Topic>,
}

/// What a page that joins is given.
pub(crate) struct Joined {
    /// The number of the last change `newest` holds.
    pub(crate) seq: u64,
    /// The newest message of every topic, in the topics' order.
    pub(crate) newest: Vec<Message>,
    /// Every change after `seq`.
    pub(crate) changes: broadcast::Receiver<Arc<Frame>>,
}

impl State {
    fn send(&mut self, frame: impl FnOnce(u64) -> Frame) {
        self.seq += 1;
        // With no page to hear it, the change is only numbered.
        let _ = self.changes.send(Arc::new(frame(self.seq)));
    }

    /// Whether the routes list the device at `route`.
    fn lists(&self, route: &str) -> bool {
        matches!(self.newest.get(&Topic::Routes),
            Some(Message::Routes { routes, .. }) if routes.iter().any(|listed| listed == route))
    }

    /// Whether the lists name what `topic` is of, or none needs to.
    fn stands(&self, topic: &Topic) -> bool {
        let Topic::Device(route, kind) = topic else {
            return true;
        };
        let named = match kind {
            Kind::Capture(rpc) => {
                matches!(self.newest.get(&Topic::Device(route.clone(), Kind::Captures)),
                    Some(Message::Captures { captures, .. }) if captures.iter().any(|c| c.rpc == *rpc))
            }
            _ => true,
        };
        named && self.lists(route)
    }
}

impl Board {
    pub(crate) fn new() -> Arc<Board> {
        Arc::new(Board {
            state: Mutex::new(State {
                seq: 0,
                changes: broadcast::channel(BACKLOG).0,
                newest: BTreeMap::new(),
                standing: BTreeSet::new(),
            }),
        })
    }

    /// Says `message` to every page, as the newest of its topic when that is
    /// news and it stands on a page, and as it is when it has none.
    pub(crate) fn say(&self, message: Message) {
        let mut state = self.state.lock().unwrap();
        let Some(said) = Topic::of(&message) else {
            return state.send(|seq| message.numbered(seq));
        };
        if state.newest.get(&said) == Some(&message) {
            return;
        }
        state.newest.insert(said.clone(), message);
        let standing: BTreeSet<Topic> = (state.newest.keys())
            .filter(|topic| state.stands(topic))
            .cloned()
            .collect();
        for topic in &standing {
            if *topic == said || !state.standing.contains(topic) {
                let message = state.newest[topic].clone();
                state.send(|seq| message.numbered(seq));
            }
        }
        state.standing = standing;
    }

    /// Sends every page the binary frame `encode` makes of the change's
    /// number, which no page that joins later is given.
    pub(crate) fn pass(&self, encode: impl FnOnce(u64) -> Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        state.send(|seq| Frame::Binary(encode(seq)));
    }

    /// Whether the routes list the device at `route`.
    pub(crate) fn lists(&self, route: &str) -> bool {
        self.state.lock().unwrap().lists(route)
    }

    /// What a page that joins now is given.
    pub(crate) fn join(&self) -> Joined {
        let state = self.state.lock().unwrap();
        let newest = state.standing.iter().map(|topic| &state.newest[topic]);
        Joined {
            seq: state.seq,
            newest: newest.cloned().collect(),
            changes: state.changes.subscribe(),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::hub::Live;
    use crate::protocol::{
        CaptureInfo, CaptureState, CatalogState, Link, Presence, TableState, TraceInfo,
        UpgradeState,
    };
    use proptest::prelude::*;
    use proptest::sample::{select, subsequence};
    use serde_json::Value;
    use std::time::Duration;

    /// How long a test waits for what must come, on a machine however busy.
    const WAIT: Duration = Duration::from_secs(90);
    /// How long a test waits to see that nothing comes.
    const QUIET: Duration = Duration::from_secs(1);

    /// The message `frame` holds, or `None` for a binary frame.
    pub(crate) fn read(frame: &Frame) -> Option<Value> {
        match frame {
            Frame::Text(text) => Some(serde_json::from_str(text).unwrap()),
            Frame::Binary(_) => None,
        }
    }

    /// A page's hearing of the messages: those it was given as it joined,
    /// then each change. It passes over binary frames.
    pub(crate) struct Ear {
        given: std::vec::IntoIter<Frame>,
        changes: broadcast::Receiver<Arc<Frame>>,
    }

    impl Ear {
        /// The ear of a page that joins `live` now.
        pub(crate) async fn join(live: &Live) -> Ear {
            let (given, changes) = live.snapshot(0).await.unwrap();
            Ear {
                given: given.into_iter(),
                changes,
            }
        }

        /// An ear for the changes `board` sends from now on.
        pub(crate) fn of(board: &Board) -> Ear {
            Ear {
                given: Vec::new().into_iter(),
                changes: board.join().changes,
            }
        }

        /// The messages of a type of `kinds` among the changes that wait.
        pub(crate) fn heard(&mut self, kinds: &[&str]) -> Vec<Value> {
            std::iter::from_fn(|| self.changes.try_recv().ok())
                .filter_map(|frame| read(&frame))
                .filter(|message| kinds.contains(&message["type"].as_str().unwrap()))
                .collect()
        }

        /// The next message of type `kind` that `wanted` accepts, or `None`
        /// once `span` has passed.
        pub(crate) async fn within(
            &mut self,
            span: Duration,
            kind: &str,
            wanted: impl Fn(&Value) -> bool,
        ) -> Option<Value> {
            let found = async {
                loop {
                    let message = match self.given.next() {
                        Some(frame) => read(&frame),
                        None => match self.changes.recv().await {
                            Ok(frame) => read(&frame),
                            Err(broadcast::error::RecvError::Lagged(_)) => None,
                            Err(broadcast::error::RecvError::Closed) => panic!("the hub ended"),
                        },
                    };
                    let wanted = |message: &Value| message["type"] == kind && wanted(message);
                    if let Some(message) = message.filter(wanted) {
                        return message;
                    }
                }
            };
            tokio::time::timeout(span, found).await.ok()
        }

        /// The next message of type `kind` that `wanted` accepts.
        pub(crate) async fn next(&mut self, kind: &str, wanted: impl Fn(&Value) -> bool) -> Value {
            let found = self.within(WAIT, kind, wanted).await;
            found.unwrap_or_else(|| panic!("no such {kind} message in {WAIT:?}"))
        }

        /// Every message of type `kind` up to the first `last` accepts.
        pub(crate) async fn until(
            &mut self,
            kind: &str,
            last: impl Fn(&Value) -> bool,
        ) -> Vec<Value> {
            let mut heard = Vec::new();
            while !heard.last().is_some_and(&last) {
                heard.push(self.next(kind, |_| true).await);
            }
            heard
        }

        /// Checks that no message of type `kind` comes for [`QUIET`].
        pub(crate) async fn hears_no(&mut self, kind: &str) {
            let heard = self.within(QUIET, kind, |_| true).await;
            assert_eq!(heard, None);
        }
    }

    /// What a page holds, the newest message of each thing it is told of.
    type Held = BTreeMap<String, Value>;

    /// What `message` tells of: its type and all that names the thing.
    fn thing(message: &Value) -> String {
        let trace = &message["trace"]["id"];
        let (route, rpc) = (&message["route"], &message["rpc"]);
        format!("{} {trace} {route} {rpc}", message["type"])
    }

    /// What of `held` a page keeps, as `session.svelte.js` does: the routes
    /// name each device, and a device's captures each capture of it.
    fn listed(held: &Held) -> Held {
        let names = |list: &str, of: &Value, name: &Value| {
            held.values().any(|message| {
                (&message["type"], &message["route"]) == (&list.into(), of)
                    && (message[list].as_array().unwrap().iter())
                        .any(|item| item == name || item["rpc"] == *name)
            })
        };
        let stands = |message: &Value| match message["type"].as_str().unwrap() {
            "trace" | "config" | "memory" | "routes" | "loss" => true,
            kind => {
                names("routes", &Value::Null, &message["route"])
                    && (kind != "capture" || names("captures", &message["route"], &message["rpc"]))
            }
        };
        let kept = held.iter().filter(|(_, message)| stands(message));
        kept.map(|(thing, message)| (thing.clone(), message.clone()))
            .collect()
    }

    /// A page that heard every change since it joined.
    struct Page {
        held: Held,
        seq: u64,
        changes: broadcast::Receiver<Arc<Frame>>,
    }

    impl Page {
        fn join(board: &Board) -> Result<Page, TestCaseError> {
            let joined = board.join();
            let mut page = Page {
                held: Held::new(),
                seq: joined.seq,
                changes: joined.changes,
            };
            for message in joined.newest {
                page.take(read(&message.frame()).unwrap())?;
            }
            Ok(page)
        }

        /// Takes `message`, which must be news of a thing the lists the page
        /// holds name.
        fn take(&mut self, message: Value) -> Result<(), TestCaseError> {
            let thing = thing(&message);
            let was = self.held.insert(thing.clone(), message.clone());
            prop_assert_ne!(was.as_ref(), Some(&message), "it says nothing new");
            self.held = listed(&self.held);
            prop_assert!(self.held.contains_key(&thing), "no list names {}", thing);
            Ok(())
        }

        /// Takes every change that waits, each numbered one more than the
        /// last, and returns how many no page keeps.
        fn hear(&mut self) -> Result<usize, TestCaseError> {
            let mut passing = 0;
            while let Ok(frame) = self.changes.try_recv() {
                self.seq += 1;
                let Some(mut message) = read(&frame) else {
                    let number = self.seq.to_le_bytes().to_vec();
                    prop_assert_eq!(&*frame, &Frame::Binary(number));
                    passing += 1;
                    continue;
                };
                let number = message.as_object_mut().unwrap().remove("seq");
                prop_assert_eq!(number, Some(self.seq.into()));
                match message["type"] == "clear" {
                    true => passing += 1,
                    false => self.take(message)?,
                }
            }
            Ok(passing)
        }
    }

    /// A message of each kind, of few devices, captures and values, so that
    /// a random list of them repeats some and lists some again.
    fn said() -> impl Strategy<Value = Message> {
        let route = || select(vec!["/", "/0"]).prop_map(String::from);
        let routes = subsequence(vec!["/".to_string(), "/0".to_string()], 0..=2);
        let info = |rpc: &str| CaptureInfo {
            rpc: rpc.to_string(),
            label: None,
        };
        let captures = subsequence(vec![info("a"), info("b")], 0..=2);
        prop_oneof![
            4 => routes.prop_map(|routes| Message::Routes { routes, mounts: None }),
            3 => (route(), captures).prop_map(|(route, captures)| Message::Captures { route, captures }),
            3 => (route(), select(vec!["a", "b"]), 0..2u64).prop_map(|(route, rpc, number)| {
                let (rpc, state) = (rpc.to_string(), CaptureState::Idle);
                Message::Capture { route, rpc, state, number, repeat: None }
            }),
            5 => (route(), 0..6, any::<bool>()).prop_map(|(route, kind, on)| match kind {
                0 => {
                    let presence = if on { Presence::Alive } else { Presence::Lost };
                    Message::Device { route, name: None, serial: None, firmware: None, presence }
                }
                1 => Message::Table { route, table: TableState::Failed { error: on.to_string() } },
                2 => Message::Settings { route, values: BTreeMap::from([("a".into(), on.into())]) },
                3 => {
                    let catalog = CatalogState::Unchecked;
                    Message::Firmware { route, installed: None, catalog, image_limit: on.into() }
                }
                4 => Message::Upgrade { route, state: UpgradeState::Idle, cancellable: on },
                _ => {
                    let link = Link { times: on.into(), seconds: 0.0 };
                    Message::Loss { route, link, streams: BTreeMap::new() }
                }
            }),
            3 => (0..5u16, 0..2u8).prop_map(|(kind, value)| match kind {
                0 | 1 => Message::Trace {
                    trace: TraceInfo {
                        id: kind,
                        name: String::new(),
                        route: "/".into(),
                        stream: String::new(),
                        column: String::new(),
                        units: String::new(),
                        rate: value.into(),
                        epoch: String::new(),
                    },
                },
                2 => Message::Config { pps: value.into(), levels: Vec::new() },
                3 => Message::Memory {
                    bytes: value.into(),
                    budget: 0,
                    seconds: 0.0,
                    max_age: 0.0,
                    rate: 0.0,
                    held: None,
                    oldest: BTreeMap::new(),
                    paused: None,
                },
                _ => Message::Clear,
            }),
        ]
    }

    proptest! {
        /// Whatever is said, a page that heard every change from its join on
        /// holds the newest of all the lists name, and so does a page that
        /// joins now. No page is told a thing it holds, or one of a device or
        /// a capture no list names, and each change is numbered one more than
        /// the last. What no page keeps, every page hears once.
        #[test]
        fn every_page_holds_the_newest_of_all_listed_and_hears_only_news(
            steps in prop::collection::vec((said(), any::<bool>()), 1..40),
        ) {
            let board = Board::new();
            let (mut all, mut pages) = (Held::new(), Vec::new());
            for (message, points) in steps {
                let passing = usize::from(message == Message::Clear) + usize::from(points);
                if message != Message::Clear {
                    let message = read(&message.frame()).unwrap();
                    all.insert(thing(&message), message);
                }
                pages.push(Page::join(&board)?);
                board.say(message);
                if points {
                    board.pass(|seq| seq.to_le_bytes().to_vec());
                }
                let newest = listed(&all);
                for page in &mut pages {
                    prop_assert_eq!(page.hear()?, passing);
                    prop_assert_eq!(&page.held, &newest);
                }
                prop_assert_eq!(&Page::join(&board)?.held, &newest);
                let lists = |route: &str| newest.values().any(|message| {
                    message["type"] == "routes" && message["routes"].to_string().contains(&format!("\"{route}\""))
                });
                for route in ["/", "/0", "/1"] {
                    prop_assert_eq!(board.lists(route), lists(route));
                }
            }
        }
    }
}
