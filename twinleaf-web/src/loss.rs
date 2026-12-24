//! What the hub's connection lost of each device, and where, counted since
//! the hub started. Every page is told the counts as they grow.
//!
//! A sample can be lost in four places before the hub's history holds it,
//! and [`Lost`] counts the rows of a stream lost in each. The hub's buffer
//! sums them by stream as each batch says what was lost before it, and the
//! counts sent are the buffer's.
//!
//! - `skipped`: the device sent none, or its link lost them while it stayed
//!   up. The sample numbers jump.
//! - `link`: the link to the device was down, or the hub's own connection
//!   to the proxy was.
//! - `proxy`: the proxy dropped them from its queue for the hub's
//!   connection, which read too slowly.
//! - `hub`: the hub's connection took them and dropped them, as the hub's
//!   thread fell behind its queue.
//!
//! A link that drops is counted by device as well, in [`Link`]: how often
//! it dropped and for how long in all. A device that restarts while its
//! link is down sends rows no count of lost rows can be told for, so the
//! drops of the link say what the rows cannot.
//!
//! The fifth place is past the hub: a page that reads too slowly falls
//! behind the hub's changes. That is each page's own, and the snapshot the
//! page is sent in their place says how many (`Message::Hub`).
//!
//! Each loss is a line of the log too, as it is counted. A link that drops
//! is one line, with why the device was lost and the link's address where
//! the hub knows them, and its return another, which says how long it was
//! down.
//! The rows a stream lost since the last count of them are a line for each
//! place they were lost, but for those lost with the link down, which the
//! link's own lines stand for.

use crate::board::Board;
use crate::logbook::{self, Logbook};
use crate::protocol::{Level, Link, LossLine, Lost, Message, StreamLoss};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use twinleaf::data::{Buffer, StreamKey};
use twinleaf::device::{LinkState, LostCause};
use twinleaf::DeviceRoute;

/// The counts of every device, and the board they are said on.
pub(crate) struct Losses {
    devices: Mutex<BTreeMap<DeviceRoute, Device>>,
    /// The name and the rate of each stream that lost rows, as its run
    /// last said them.
    names: Mutex<HashMap<StreamKey, (String, f64)>>,
    board: Arc<Board>,
    /// The log, which each loss is a line of.
    log: Arc<Logbook>,
}

/// What was lost of one device.
#[derive(Default)]
struct Device {
    /// How often the link dropped.
    drops: u64,
    /// How long the outages that ended lasted in all, in seconds.
    seconds: f64,
    /// Whether the device was heard since the hub started and its link is
    /// up, and when the link dropped, while it is down.
    up: bool,
    down: Option<Instant>,
    /// What each stream had lost at the last count, which the log's lines
    /// are up to.
    streams: BTreeMap<String, StreamLoss>,
}

impl Device {
    /// How often the link dropped and for how long, up to `now` while it is
    /// down, to a tenth of a second.
    fn link(&self, now: Instant) -> Link {
        let down = self.down.map_or(0.0, |since| {
            now.saturating_duration_since(since).as_secs_f64()
        });
        Link {
            times: self.drops,
            seconds: ((self.seconds + down) * 10.0).round() / 10.0,
        }
    }
}

impl Losses {
    pub(crate) fn new(board: Arc<Board>, log: Arc<Logbook>) -> Arc<Losses> {
        Arc::new(Losses {
            devices: Mutex::new(BTreeMap::new()),
            names: Mutex::new(HashMap::new()),
            board,
            log,
        })
    }

    /// Counts a drop of the link to the device at `route`, which went down
    /// at `since`. Only a link that was up drops, so a device lost before
    /// the hub heard it counts none, and a link that is down drops no
    /// further. `cause` is why the device was lost, if that is known, and
    /// `link` is what the proxy says of the link that serves the device, if
    /// it has. The line of the drop carries both.
    pub(crate) fn link_down(
        &self,
        route: DeviceRoute,
        since: Instant,
        cause: Option<LostCause>,
        link: Option<&LinkState>,
    ) {
        let mut devices = self.devices.lock().unwrap();
        let device = devices.entry(route).or_default();
        if std::mem::take(&mut device.up) {
            device.down = Some(since);
            device.drops += 1;
            let why = cause.map(LostCause::name);
            let url = link.map(|link| link.url.clone());
            let text = match &url {
                Some(url) => format!("The link at {url} is down"),
                None => "The link is down".to_string(),
            };
            let loss = LossLine::Link {
                seconds: None,
                why,
                url,
            };
            self.log.proxy(Level::Error, Some(route), text, Some(loss));
        }
    }

    /// Notes that the device at `route` is heard, which ends the outage of
    /// its link if it is down. `link` is what the proxy says of the link,
    /// whose address the line of the return carries.
    pub(crate) fn link_up(&self, route: DeviceRoute, link: Option<&LinkState>) {
        let mut devices = self.devices.lock().unwrap();
        let device = devices.entry(route).or_default();
        device.up = true;
        if let Some(since) = device.down.take() {
            let down = since.elapsed().as_secs_f64();
            device.seconds += down;
            let seconds = (down * 10.0).round() / 10.0;
            let loss = LossLine::Link {
                seconds: Some(seconds),
                why: None,
                url: link.map(|link| link.url.clone()),
            };
            let text = format!("The link is back after {seconds:.1} s");
            self.log.proxy(Level::Info, Some(route), text, Some(loss));
        }
    }

    /// Counts the rows each stream lost, which `buffer`, the hub's, holds,
    /// and says the counts of each device that lost anything, with a line of
    /// the log for the rows each stream lost since the last count in each
    /// place. It logs how many rows the hub dropped.
    pub(crate) fn count(&self, buffer: &Buffer) {
        let now = Instant::now();
        let mut streams = streams(buffer, &mut self.names.lock().unwrap());
        let mut devices = self.devices.lock().unwrap();
        for route in streams.keys() {
            devices.entry(*route).or_default();
        }
        let mut dropped = 0;
        for (route, device) in devices.iter_mut() {
            let streams = streams.remove(route).unwrap_or_default();
            for (stream, now) in &streams {
                let before = device.streams.get(stream).copied().unwrap_or_default();
                dropped += now.lost.hub - before.lost.hub;
                self.lines(*route, stream, &now.lost, &before.lost);
            }
            device.streams = streams;
            let link = device.link(now);
            if link.times > 0 || !device.streams.is_empty() {
                self.board.say(Message::Loss {
                    route: route.to_string(),
                    link,
                    streams: device.streams.clone(),
                });
            }
        }
        if dropped > 0 {
            // The lines above say it in the log.
            logbook::unheard(|| {
                log::warn!("The web page's hub fell behind and dropped {dropped} samples");
            });
        }
    }

    /// Says in the log what stream `stream` of the device at `route` lost
    /// between the counts `before` and `lost`, a line for each place.
    fn lines(&self, route: DeviceRoute, stream: &str, lost: &Lost, before: &Lost) {
        let skipped = lost.skipped - before.skipped;
        let proxy = lost.proxy - before.proxy;
        let hub = lost.hub - before.hub;
        let stream = || stream.to_string();
        let said = [
            (
                skipped,
                "skipped by the device or lost on its link",
                LossLine::Skipped {
                    stream: stream(),
                    samples: skipped,
                },
            ),
            (
                proxy,
                "dropped by the proxy",
                LossLine::Proxy {
                    stream: stream(),
                    samples: proxy,
                },
            ),
            (
                hub,
                "dropped by the hub",
                LossLine::Hub {
                    stream: stream(),
                    samples: hub,
                },
            ),
        ];
        for (samples, how, loss) in said {
            if samples > 0 {
                let text = format!("{samples} samples of {} {how}", stream());
                self.log.proxy(Level::Warn, Some(route), text, Some(loss));
            }
        }
    }
}

/// The rows each stream `buffer` counted lost, by the stream's device and
/// name, for the streams that lost any, those of one name summed, with the
/// stream's rate. `names` keeps the name and the rate each stream's run
/// last said, so a stream that holds no run now goes on under the name it
/// had. One that never held a run has no name yet, and its rows are told
/// once it has one, as the counts only grow.
fn streams(
    buffer: &Buffer,
    names: &mut HashMap<StreamKey, (String, f64)>,
) -> BTreeMap<DeviceRoute, BTreeMap<String, StreamLoss>> {
    let mut streams: BTreeMap<DeviceRoute, BTreeMap<String, StreamLoss>> = BTreeMap::new();
    for (key, lost) in buffer.losses() {
        if let Some(run) = buffer.run(key) {
            let name = run.metadata().schema().stream().name();
            let rate = run.metadata().rate_hz();
            if names
                .get(key)
                .is_none_or(|(known, was)| known != name || *was != rate)
            {
                names.insert(*key, (name.to_string(), rate));
            }
        }
        let Some((name, rate)) = names.get(key) else {
            continue;
        };
        let by_name = streams.entry(key.route).or_default();
        let stream = by_name.entry(name.clone()).or_default();
        stream.rate = *rate;
        stream.lost += Lost::from(lost);
    }
    streams
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::board::tests::Ear;
    use proptest::prelude::*;
    use serde_json::{json, Value};
    use std::time::Duration;

    proptest! {
        /// A link that was up and goes down is one drop, however often it is
        /// said to be down, and its outage lasts from when it went down until
        /// it is up. The drop and the return are a line of the log each, with
        /// why the device was lost and where the link is, as far as they are
        /// known. A device that lost nothing has no counts.
        #[test]
        fn a_link_that_was_up_drops_once_until_it_is_up_again(
            steps in prop::collection::vec((any::<bool>(), 0..3u64, any::<bool>()), 1..12),
        ) {
            let board = Board::new();
            let mut ear = Ear::of(&board);
            let losses = Losses::new(board.clone(), Logbook::new(board.clone()));
            let (root, url) = (DeviceRoute::root(), "udp://127.0.0.1:1".to_string());
            let served = LinkState { url: url.clone() };
            let near = |said: &Value, seconds: f64| (said.as_f64().unwrap() - seconds).abs() < 2.0;
            let (mut up, mut times, mut lasted, mut down) = (false, 0, 0.0, None::<Instant>);
            for (drops, ago, known) in steps {
                let link = known.then_some(&served);
                let (was_up, was_down) = (up, down);
                up = !drops;
                if drops {
                    let since = Instant::now() - Duration::from_secs(5 * ago);
                    losses.link_down(root, since, known.then_some(LostCause::Quiet), link);
                    if was_up {
                        times += 1;
                        down = Some(since);
                    }
                } else {
                    losses.link_up(root, link);
                    lasted += down.take().map_or(0.0, |since| since.elapsed().as_secs_f64());
                }
                losses.count(&Buffer::new(0));

                let mut lines = ear.heard(&["log"]);
                let news = if drops { was_up } else { was_down.is_some() };
                prop_assert_eq!(lines.len(), usize::from(news));
                if let Some(line) = lines.pop() {
                    let (mut level, mut loss) = ("info", json!({"cause": "link"}));
                    loss["seconds"] = line["loss"]["seconds"].clone();
                    if known {
                        loss["url"] = json!(url);
                    }
                    match was_down {
                        Some(since) => {
                            prop_assert!(near(&loss["seconds"], since.elapsed().as_secs_f64()));
                        }
                        None => {
                            level = "error";
                            loss["seconds"] = Value::Null;
                            if known {
                                loss["why"] = json!("quiet");
                            }
                        }
                    }
                    prop_assert_eq!((&line["level"], &line["route"]), (&json!(level), &json!("/")));
                    prop_assert_eq!(&line["loss"], &loss);
                }
                let told = board.join().newest;
                prop_assert_eq!(told.len(), usize::from(times > 0));
                for told in told {
                    let told = serde_json::to_value(told).unwrap();
                    let outage = down.map_or(0.0, |since| since.elapsed().as_secs_f64());
                    prop_assert!(near(&told["link"]["seconds"], lasted + outage));
                    prop_assert_eq!((&told["route"], &told["streams"]), (&json!("/"), &json!({})));
                    prop_assert_eq!(&told["link"]["times"], &json!(times));
                }
            }
        }
    }
}
