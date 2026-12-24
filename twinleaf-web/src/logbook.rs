//! The log every page shows, which the hub keeps as lines.
//!
//! A line is said by a device or by the proxy. A device's line is a log
//! packet it sent, which [`read`] takes from the hub's connection as it
//! takes every packet of it. The proxy's lines are the hub's own, of what
//! it sees of its devices. A device found, a table that did not load, and
//! each loss of data, which `loss` counts and says here as it counts it.
//! A line of a loss carries what was lost as data, a [`LossLine`], so no
//! page reads it out of the words.
//!
//! The proxy's lines are also what the process that hosts the proxy writes
//! on its console. Its logger hands each record it prints to [`Console`],
//! which gives it to the log of the hub there is, as a line of no device
//! said by the part of the proxy the console names as the record's source.
//! The hub's own lines are said by the part [`HUB`], and a reader of the
//! hub says a line of its own as a part it names, as the MCP door says
//! each call by the part `agent`. With no hub yet, or between two, the console keeps the newest
//! [`HELD`] records and the next hub's log takes them, each with the time
//! it was said, so the lines of the proxy's start are in the log. What the
//! log's own owners write on the console of a line they also say here is
//! written inside [`unheard`], so it is in the log once.
//!
//! Every line has two times. `wall` is the host's clock as the hub took
//! the line, in Unix seconds. `time` is on the clock the plots use, the
//! time of the newest sample the hub had taken of the line's device as it
//! took the line. A device's log packet carries no time the hub can place,
//! so the line is no later than that sample by more than what the hub's
//! queues held and one sample period. A device no sample was taken of has
//! no `time`, and neither has a line of no device.
//!
//! Each line goes to every page as a change, numbered from 1 in the order
//! the hub took them, and the hub keeps the newest [`KEPT`] for a page's
//! snapshot, so a page that opens later sees what led up to now. A line may
//! reach a page both in a snapshot and as a change after it. Its number
//! tells the page it holds it already.

use crate::board::Board;
use crate::protocol::{Level, LossLine, Message, Source};
use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use twinleaf::proto::log::LogLevel;
use twinleaf::tio::packet::Payload;
use twinleaf::tio::Packet;
use twinleaf::{DeviceRoute, Receiver, RecvError};

/// How many of the newest lines the hub keeps for a page's snapshot.
pub(crate) const KEPT: usize = 500;

/// The part of the proxy that says the hub's own lines.
pub(crate) const HUB: &str = "hub";

/// How many of the newest records of the console wait for a hub's log.
pub(crate) const HELD: usize = 200;

/// The host's clock now, in Unix seconds.
fn wall() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |since| since.as_secs_f64())
}

/// The lines kept, and the board each is said on.
pub(crate) struct Logbook {
    state: Mutex<State>,
    board: Arc<Board>,
}

#[derive(Default)]
struct State {
    /// The number of the last line taken.
    last: u64,
    /// The newest lines, oldest first, at most [`KEPT`].
    lines: VecDeque<Message>,
    /// The time of the newest sample taken of each device.
    newest: BTreeMap<DeviceRoute, f64>,
}

impl Logbook {
    pub(crate) fn new(board: Arc<Board>) -> Arc<Logbook> {
        Arc::new(Logbook {
            state: Mutex::new(State::default()),
            board,
        })
    }

    /// Notes `time` as that of the newest sample taken of the device at
    /// `route`, which the lines of that device taken next carry.
    pub(crate) fn heard(&self, route: DeviceRoute, time: f64) {
        self.state.lock().unwrap().newest.insert(route, time);
    }

    /// Takes a line the proxy's hub says at `level`, of the device at
    /// `route` or of none, with what it says was lost, if it is of a loss.
    pub(crate) fn proxy(
        &self,
        level: Level,
        route: Option<DeviceRoute>,
        text: String,
        loss: Option<LossLine>,
    ) {
        let said = (Source::Proxy, Some(HUB.to_string()));
        self.line(said, level, route, text, loss, wall());
    }

    /// Takes a line the part `part` of the proxy says at `level`, of no
    /// device, as an agent's call is said by the part `agent`.
    pub(crate) fn said_by(&self, part: &str, level: Level, text: String) {
        let said = (Source::Proxy, Some(part.to_string()));
        self.line(said, level, None, text, None, wall());
    }

    /// The newest `lines` lines of the [`KEPT`] kept, oldest first.
    pub(crate) fn newest(&self, lines: usize) -> Vec<Message> {
        let state = self.state.lock().unwrap();
        let from = state.lines.len().saturating_sub(lines);
        state.lines.range(from..).cloned().collect()
    }

    /// Takes a line the device at `route` said at `level`.
    pub(crate) fn device(&self, route: DeviceRoute, level: Level, text: String) {
        self.line(
            (Source::Device, None),
            level,
            Some(route),
            text,
            None,
            wall(),
        );
    }

    /// Numbers a line said at the host's time `wall` by `said`, a source
    /// and for the proxy its part, stamps it, sends it and keeps it. The
    /// lock is held until it is sent, so the lines go out in the order of
    /// their numbers.
    fn line(
        &self,
        (source, part): (Source, Option<String>),
        level: Level,
        route: Option<DeviceRoute>,
        text: String,
        loss: Option<LossLine>,
        wall: f64,
    ) {
        let mut state = self.state.lock().unwrap();
        state.last += 1;
        let message = Message::Log {
            n: state.last,
            wall: (wall * 1000.0).round() / 1000.0,
            time: route.and_then(|route| state.newest.get(&route).copied()),
            level,
            source,
            part,
            route: route.map(|route| route.to_string()),
            text,
            loss,
        };
        self.board.say(message.clone());
        if state.lines.len() == KEPT {
            state.lines.pop_front();
        }
        state.lines.push_back(message);
    }
}

/// The records the hosting process writes on its console, on their way to
/// the log of the hub there is.
pub(crate) struct Console {
    state: Mutex<Waiting>,
}

/// The log the records go to, while its hub lives, and those that wait for
/// one, oldest first, each with its level, the part that said it, its text
/// and when it was said.
struct Waiting {
    log: Weak<Logbook>,
    held: VecDeque<(Level, String, String, f64)>,
}

/// The console of this process.
pub(crate) static CONSOLE: Console = Console::new();

thread_local! {
    /// Whether this thread is inside [`unheard`] or inside the console's
    /// own taking of a record.
    static UNHEARD: Cell<bool> = const { Cell::new(false) };
}

/// Runs `said`, which writes on the console what the log already holds a
/// line of. No console takes a record this thread logs meanwhile.
pub(crate) fn unheard<T>(said: impl FnOnce() -> T) -> T {
    let was = UNHEARD.replace(true);
    let out = said();
    UNHEARD.set(was);
    out
}

impl Console {
    pub(crate) const fn new() -> Console {
        Console {
            state: Mutex::new(Waiting {
                log: Weak::new(),
                held: VecDeque::new(),
            }),
        }
    }

    /// Takes a record the console printed at `level`, from `source` as the
    /// console names it, saying `text`. It is a line of the hub's log, said
    /// by the part `source`, at once, or waits for a hub, the oldest of more than [`HELD`] going. A
    /// record logged inside [`unheard`], or by what this sets off, is not
    /// taken.
    pub(crate) fn take(&self, level: log::Level, source: &str, text: &str) {
        if UNHEARD.get() {
            return;
        }
        let level = match level {
            log::Level::Error => Level::Error,
            log::Level::Warn => Level::Warn,
            log::Level::Info => Level::Info,
            log::Level::Debug | log::Level::Trace => Level::Debug,
        };
        let (part, text) = (source.to_string(), text.to_string());
        unheard(|| {
            let mut state = self.state.lock().unwrap();
            match state.log.upgrade() {
                Some(log) => log.line((Source::Proxy, Some(part)), level, None, text, None, wall()),
                None => {
                    if state.held.len() == HELD {
                        state.held.pop_front();
                    }
                    state.held.push_back((level, part, text, wall()));
                }
            }
        });
    }

    /// Makes `log` the log the records go to, for as long as its hub
    /// lives, and gives it those that waited, in the order they were said.
    pub(crate) fn attach(&self, log: &Arc<Logbook>) {
        unheard(|| {
            let mut state = self.state.lock().unwrap();
            state.log = Arc::downgrade(log);
            for (level, part, text, wall) in std::mem::take(&mut state.held) {
                log.line((Source::Proxy, Some(part)), level, None, text, None, wall);
            }
        });
    }
}

/// The level of a line a device sent at `level`. A critical line is an
/// error, and a level the protocol does not name is information.
pub(crate) fn level_of(level: LogLevel) -> Level {
    match level {
        LogLevel::CRITICAL | LogLevel::ERROR => Level::Error,
        LogLevel::WARNING => Level::Warn,
        LogLevel::DEBUG => Level::Debug,
        _ => Level::Info,
    }
}

/// Takes each log packet of `packets`, every packet of the hub's
/// connection, as a line of the device that sent it, until the connection
/// ends. Packets the queue dropped as this fell behind may have held
/// lines, and a line of the proxy's says how many packets they were.
pub(crate) async fn read(packets: Receiver<Packet>, log: Arc<Logbook>) {
    loop {
        match packets.recv_async().await {
            Ok(packet) => {
                if let Payload::Log(message) = packet.payload() {
                    let text = String::from_utf8_lossy(message.message).into_owned();
                    log.device(packet.route(), level_of(message.level), text);
                }
            }
            Err(RecvError::Lagged(missed)) => log.proxy(
                Level::Warn,
                None,
                format!("The log fell behind {missed} packets, and lines among them are missing"),
                None,
            ),
            Err(_) => return,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::board::tests::Ear;
    use serde_json::{json, Value};

    /// Records a line of the log of each source, a device's and the hub's
    /// own, taken at a fixed time of the host's clock.
    pub(crate) fn record(recorded: &mut crate::recorded::Recorded) {
        let log = Logbook::new(Board::new());
        let root = DeviceRoute::root();
        log.heard(root, 12.5);
        let say = |said, level, text: &str| {
            log.line(said, level, Some(root), text.to_string(), None, 1.7636e9);
        };
        say((Source::Device, None), Level::Warn, "said by the device");
        let hub = (Source::Proxy, Some(HUB.to_string()));
        say(hub, Level::Info, "said by the hub");
        for line in log.newest(KEPT) {
            recorded.frame(&line.frame());
        }
    }

    /// The fields of `line` that are not of when it was said.
    fn words(line: &Value) -> [&str; 4] {
        ["source", "part", "level", "text"].map(|field| line[field].as_str().unwrap_or("none"))
    }

    /// A line goes out as a change, numbered one more than the line before,
    /// with who said it, of which device, its level, its words and what it
    /// says was lost. Its `time` is the newest sample time noted of its
    /// device before it, and none for a device not heard or for no device.
    #[test]
    fn a_line_is_numbered_and_carries_the_newest_sample_time_of_its_device() {
        let board = Board::new();
        let mut ear = Ear::of(&board);
        let log = Logbook::new(board);
        let root = DeviceRoute::root();
        log.device(root, Level::Warn, "early".to_string());
        log.heard(root, 12.5);
        log.heard(root, 12.75);
        log.device(root, Level::Debug, "later".to_string());
        log.said_by("agent", Level::Info, "of no device".to_string());
        let (stream, samples) = ("field".to_string(), 5);
        let loss = Some(LossLine::Skipped { stream, samples });
        log.proxy(Level::Warn, Some(root), "5 lost".to_string(), loss);
        let sent = ear.heard(&["log"]);
        let read = |line: &Value| json!([line["n"], line["route"], line["time"], line["loss"]]);
        assert_eq!(
            sent.iter().map(read).collect::<Vec<_>>(),
            [
                json!([1, "/", null, null]),
                json!([2, "/", 12.75, null]),
                json!([3, null, null, null]),
                json!([4, "/", 12.75, {"cause": "skipped", "stream": "field", "samples": 5}]),
            ]
        );
        assert_eq!(
            sent.iter().map(words).collect::<Vec<_>>(),
            [
                ["device", "none", "warn", "early"],
                ["device", "none", "debug", "later"],
                ["proxy", "agent", "info", "of no device"],
                ["proxy", "hub", "warn", "5 lost"],
            ]
        );
        assert!((wall() - sent[3]["wall"].as_f64().unwrap()).abs() < 60.0);
    }

    /// A console record said before any hub waits, and is a line of the
    /// first log attached, with the time it was said. One said after goes to
    /// that log at once, but for one logged inside `unheard`. Once that hub
    /// is gone the records wait again, for the next.
    #[test]
    fn a_console_record_waits_for_a_hubs_log_and_then_is_a_line_of_it() {
        let (console, board) = (Console::new(), Board::new());
        let before = wall();
        console.take(log::Level::Warn, "udp://127.0.0.1", "Sensor disconnected");
        console.take(log::Level::Trace, "worker", "Port 3 opened");
        let (mut ear, log) = (Ear::of(&board), Logbook::new(board));
        std::thread::sleep(std::time::Duration::from_millis(20));
        console.attach(&log);
        console.take(log::Level::Error, "server", "client 3 ended");
        unheard(|| console.take(log::Level::Warn, "loss", "said in the log already"));
        let said = ear.heard(&["log"]);
        assert_eq!(
            said.iter().map(words).collect::<Vec<_>>(),
            [
                ["proxy", "udp://127.0.0.1", "warn", "Sensor disconnected"],
                ["proxy", "worker", "debug", "Port 3 opened"],
                ["proxy", "server", "error", "client 3 ended"],
            ]
        );
        assert!((said.iter()).all(|line| line["route"].is_null() && line["time"].is_null()));
        let at = |line: &Value| line["wall"].as_f64().unwrap();
        assert!(at(&said[0]) >= before - 0.001 && at(&said[0]) < at(&said[2]) - 0.01);

        drop(log);
        console.take(log::Level::Info, "server", "between two hubs");
        let next = Logbook::new(Board::new());
        console.attach(&next);
        assert_eq!(next.newest(KEPT).len(), 1);
    }

    /// The console keeps the newest [`HELD`] records that wait, and the log
    /// the newest [`KEPT`] lines, which are read back oldest first.
    #[test]
    fn the_newest_records_and_lines_are_kept_up_to_their_bounds() {
        let (console, log) = (Console::new(), Logbook::new(Board::new()));
        let kept = |lines: usize| {
            let numbers = log.newest(lines).into_iter().map(|line| match line {
                Message::Log { n, text, .. } => (n, text),
                _ => panic!("a line is a log message"),
            });
            numbers.collect::<Vec<_>>()
        };
        for i in 0..HELD + 5 {
            console.take(log::Level::Info, "server", &format!("record {i}"));
        }
        console.attach(&log);
        assert_eq!(kept(KEPT).len(), HELD);
        assert_eq!(kept(KEPT)[0], (1, "record 5".to_string()));
        for i in 0..KEPT {
            log.proxy(Level::Info, None, format!("line {i}"), None);
        }
        assert_eq!(kept(HELD + KEPT).len(), KEPT);
        let last = (HELD + KEPT) as u64;
        let newest = [(last - 1, "line 498"), (last, "line 499")];
        assert_eq!(kept(2), newest.map(|(n, text)| (n, text.to_string())));
    }

    /// A device's critical line reads as an error, and a level the protocol
    /// does not name as information.
    #[test]
    fn a_devices_level_maps_onto_the_four_the_page_shows() {
        for (level, read) in [
            (LogLevel::CRITICAL, Level::Error),
            (LogLevel::ERROR, Level::Error),
            (LogLevel::WARNING, Level::Warn),
            (LogLevel::INFO, Level::Info),
            (LogLevel::DEBUG, Level::Debug),
            (LogLevel::new(9), Level::Info),
        ] {
            assert_eq!(level_of(level), read);
        }
    }
}
