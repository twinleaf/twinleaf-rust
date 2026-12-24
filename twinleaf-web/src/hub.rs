//! The hub, which keeps what every page shows, from one connection to the
//! proxy.
//!
//! Every batch goes into one [`History`], whose buffer keeps the newest raw
//! rows of each stream and whose pyramid of each float column holds its
//! decimations at ratios that double. Each trace, one float column, is sent
//! to the live view at six of its column's levels, each over windows four
//! times as long as the last. The points a second setting and the trace's
//! rate, as the hub last heard it, name the finest of them. A trace far
//! faster than the setting is sent at fewer than six levels, as the
//! coarsest lie past the pyramid's last. A `Welch` [`ColumnProcessor`] over
//! the buffer estimates its spectrum at its rate. Every level goes to every
//! page, which draws each plot from the level that suits its span.
//!
//! For each level of a trace the hub keeps the number of the next point to
//! send. A level numbers its points as its decimator emits them, so a read
//! from that number says where points were dropped unsent or the level
//! started over, and the hub marks a break there. A page that joins, or
//! hears a new setting or a trace's new rate, is sent each level only as
//! far back as a page keeps it. A fine level reaches back by a count of
//! points, and so can hold less than a page keeps of it. The rows a stream
//! delivers after a run's last flush, when the next run starts before
//! another flush, are sent at no level, and the points a hold or a window
//! read made of them go too. The line lifts there, as the new run's first
//! chunk follows a break.
//!
//! A paused view reads a window of the history instead, the rows between
//! two times as about two points a pixel. The history reads it from the
//! rows themselves when they are few enough, and otherwise from the
//! column's decimations at ratios that double. So a window costs by its
//! width in pixels, whatever its span, and is never coarser than its rows
//! decimated for it would be. While some page holds a pause, the history
//! holds a copy of itself, which windows read where the buffer no longer
//! reaches.
//!
//! The hub lives on a thread of its own, which alone touches it. It takes
//! the batches of samples straight from its connection's queue, and the
//! pages' requests from its mailbox as jobs, in the order sent, and a
//! request's answer goes back on a channel of its own. A read takes the rows
//! it needs, which share the buffer's chunks, and copies them off the
//! thread. The snapshot of a page that joins, and what a new points a second
//! setting sends every page again, are built on the hub's thread.
//!
//! What the hub says goes through its [`Board`], which every page hears and
//! which holds the newest of all it says for a page that joins.
//!
//! The connection's queue is the one place samples wait for the hub, and
//! the one bound on them. It holds 1024 batches, and drops those that come
//! while it is full, so the proxy's connection never waits on the hub. The
//! hub's thread runs at the priority the threads that carry packets do, so
//! other work on a busy machine does not keep it from the queue.
//!
//! Each batch says what was lost before it and where, the rows its device
//! skipped, those lost with its link down, those the proxy dropped for the
//! hub's connection and those the connection's queue dropped. The buffer
//! counts them by stream. The hub's [`Losses`] counts each drop of a
//! device's link, and says both counts each second.
//!
//! The hub keeps the log's lines in its [`Logbook`], those its devices
//! send as log packets and its own, and notes there the time of the newest
//! sample it took of each device, which stamps that device's lines.
//!
//! A run lasts across lost samples, and [`Run::boundaries`] says where they
//! fell. The hub splits the points it sends there, so the page lifts the pen.
//!
//! A hub ends one way, its `End`, whether a page mounts other devices
//! ([`Live::retire`]) or the connection's samples end (the thread that feeds
//! it). Its pages' sockets then close, and the next request starts the hub
//! that takes its place.

use crate::board::{Board, Joined};
use crate::captures::{Captures, Outbox, Want};
use crate::firmware::{Catalog, Firmware, Wanted};
use crate::logbook::{self, Logbook};
use crate::loss::Losses;
use crate::protocol::{self, Frame, Message, MountInfo, Rows, TraceInfo, Window, WindowChunk};
use crate::wire::{encode, encode_spectra, Chunk, Spectrum};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, watch};
use twinleaf::data::csv::MergedColumn;
use twinleaf::data::ops::{split_at_gaps, Level, NoSpectrum, Stretch, Welch};
use twinleaf::data::{
    ColumnKey, ColumnOp, ColumnProcessor, Covered, Gap, History, Run, StreamMetadataSnapshot,
};
use twinleaf::flume::{self, select::SelectError, Selector};
use twinleaf::proto::sync::Epoch;
use twinleaf::proxy::Layout;
use twinleaf::{ColumnId, Connection, DeviceRoute, DeviceTree, Receiver, RecvError, SampleBatch};

/// How much of the finest level a page keeps for the live view. It keeps
/// each coarser level four times as long as the one before, and none longer
/// than the History setting.
const HISTORY_SECONDS: f64 = 120.0;
/// The pyramid levels from one level a trace is sent at to the next, so
/// each is over windows four times as long as the one before.
const LEVEL_STEP: usize = 2;
/// How many levels each trace is sent at.
const LEVELS: usize = 6;
/// The raw history the hub starts with: this span of each stream's time, and
/// at most this many bytes across every stream.
const RAW_SECONDS: f64 = 600.0;
const RAW_BYTES: usize = 1_000_000_000;
/// How far behind the hub's newest sample a page's view may be, in seconds,
/// and still reach the whole History setting before it: the buffer keeps
/// this much more of each stream than the setting. A page's view ends at its
/// clock less its display delay, at most 0.5 s, and its clock may trail the
/// newest sample by 0.5 s before it is set at once; the rest is for a pause's
/// hold to arrive, by when the buffer has dropped that much more. A view
/// further behind finds the oldest of the setting's span already dropped.
const HISTORY_HEADROOM: f64 = 2.0;
/// How often pending points go out.
const FLUSH: Duration = Duration::from_millis(16);
/// How often spectra are recomputed.
const SPECTRUM_EVERY: Duration = Duration::from_millis(100);
/// How often the hub says what its buffer holds.
const MEMORY_EVERY: Duration = Duration::from_secs(1);
/// How long a job may hold the hub's thread before the log says so.
const SLOW_JOB: Duration = Duration::from_millis(50);
/// Samples per Welch estimate, at most.
const WELCH_WINDOW: usize = 16384;
/// The newest rows of a span a reader's spectrum is estimated from, at
/// most.
const SPAN_SPECTRUM_ROWS: usize = 1 << 20;
/// The span a reader's read takes when it names none, in seconds before
/// the newest row.
const SPAN_SECONDS: f64 = 10.0;
/// The decimation a hub starts with, in points per second per trace.
const POINTS_PER_SECOND: f64 = 500.0;

/// A trace's name, as [`TraceInfo::name`] says it.
fn signal_name(route: &str, stream: &str, column: &str) -> String {
    match route {
        "/" | "" => format!("{stream}.{column}"),
        route => format!("{}/{stream}.{column}", &route[1..]),
    }
}

/// The samples a trace's Welch estimate at `rate` holds, eight seconds of
/// them, no fewer than 256 and no more than [`WELCH_WINDOW`].
fn welch_window(rate: f64) -> usize {
    ((rate * 8.0) as usize).clamp(256, WELCH_WINDOW)
}

/// Sets the units, rate and epoch of `info`, the trace of `key`, and in
/// `unix` whether its time is Unix time, to what `metadata` says of them.
/// Returns whether the units, rate or epoch changed.
fn follow(
    info: &mut TraceInfo,
    unix: &mut bool,
    key: ColumnKey,
    metadata: &StreamMetadataSnapshot,
) -> bool {
    let column = metadata.schema().column(key.column_id);
    let units = column.map_or(info.units.as_str(), |column| column.units());
    let epoch = metadata.segment().epoch();
    *unix = epoch == Epoch::UNIX;
    let (rate, epoch) = (metadata.rate_hz(), epoch.to_string());
    if (units, rate, epoch.as_str()) == (info.units.as_str(), info.rate, info.epoch.as_str()) {
        return false;
    }
    (info.units, info.rate, info.epoch) = (units.to_string(), rate, epoch);
    true
}

struct Trace {
    info: TraceInfo,
    /// Whether its time is Unix time, as its epoch says.
    unix: bool,
    key: ColumnKey,
    /// The pyramid level of the finest level it is sent at.
    base: usize,
    spectrum: ColumnProcessor<Welch>,
    /// Where the pages are in each level it is sent at.
    sent: [Sent; LEVELS],
}

/// Where the pages are in one level of a trace.
#[derive(Clone, Copy, Debug)]
struct Sent {
    /// The number of the next point of the level to send.
    next: u64,
    /// The time of the last point sent, or negative infinity for none since
    /// the last break.
    last: f64,
    /// Whether the next chunk sent follows a break.
    broken: bool,
    /// The time of the newest point a page may hold of the level, or
    /// negative infinity for none.
    newest: f64,
}

impl Sent {
    /// Where the pages are before anything is sent. The first numbers of a
    /// pyramid are 0, so the first chunk follows no break unless the level
    /// dropped points, or numbered points and started over, before the hub
    /// first read it.
    const START: Sent = Sent {
        next: 0,
        last: f64::NEG_INFINITY,
        broken: false,
        newest: f64::NEG_INFINITY,
    };

    /// Where the pages are once sent every point `level` has emitted.
    fn at_end(level: &Level) -> Sent {
        let (next, last) = level.emitted();
        Sent {
            next,
            last,
            broken: false,
            newest: last,
        }
    }
}

impl Trace {
    /// The pyramid level of `levels`, its column's, that it is sent at as
    /// `level`, or `None` past the pyramid's last.
    fn level<'a>(&self, levels: &'a [Level], level: usize) -> Option<&'a Level> {
        levels.get(self.base.saturating_add(LEVEL_STEP * level))
    }

    /// Sends it from now on at the levels `pps` and its rate as last heard
    /// name, each of `history` taken as sent to its end.
    fn send_from_end(&mut self, history: &History, pps: f64) {
        self.base = base_for(self.info.rate, pps);
        let levels = history.levels(&self.key).unwrap_or_default();
        for level in 0..LEVELS {
            self.sent[level] = self.level(levels, level).map_or(Sent::START, Sent::at_end);
        }
    }

    /// The points of each of its levels from the next unsent on, as of the
    /// history's last catch up, which are then sent. Each level's are split
    /// at the run's gaps. Where the level reads on from another number than
    /// the one asked, it lost points unread or started over, so the next
    /// chunk of it sent, in this flush or a later one, follows a break, and
    /// no gap is looked for before it.
    ///
    /// The flag is whether its times started over: a level's new points
    /// begin before the newest point a page may hold of it. A page's points
    /// of a level are in time order, so the pages are then to be sent the
    /// trace again, and every level is taken as holding no more than the
    /// points this call read of it.
    fn unsent(&mut self, history: &History) -> (Vec<Chunk>, bool) {
        let breaks = gap_times(history.run(&self.key.stream_key()));
        let levels = history.levels(&self.key).unwrap_or_default();
        let mut chunks = Vec::new();
        let mut started_over = false;
        // The levels this call read points of, a bit each.
        let mut read = 0u32;
        for level in 0..LEVELS {
            let Some(points) = self.level(levels, level) else {
                continue;
            };
            let sent = &mut self.sent[level];
            let (first, new) = points.emitted_from(sent.next);
            if first != sent.next {
                sent.broken = true;
                sent.last = f64::NEG_INFINITY;
            }
            sent.next = first + new.len() as u64;
            let Some(&(newest, _)) = new.last() else {
                continue;
            };
            started_over |= new[0].0 < sent.newest;
            read |= 1 << level;
            sent.newest = newest;
            let mut parts = split_at_gaps(sent.last, new, &breaks);
            parts[0].0 |= std::mem::take(&mut sent.broken);
            sent.last = newest;
            chunks.extend(level_chunks(self.info.id, level, parts));
        }
        if started_over {
            for (level, sent) in self.sent.iter_mut().enumerate() {
                if read & (1 << level) == 0 {
                    sent.newest = f64::NEG_INFINITY;
                }
            }
        }
        (chunks, started_over)
    }

    /// Every point sent of each of its levels that a page keeps and the
    /// level still holds, split at the run's gaps. `kept` is the seconds a
    /// page keeps each level. A level that started over since its points
    /// were last sent holds none of them.
    fn sent(&self, history: &History, kept: &[f64]) -> Vec<Chunk> {
        let breaks = gap_times(history.run(&self.key.stream_key()));
        let levels = history.levels(&self.key).unwrap_or_default();
        let mut chunks = Vec::new();
        for (level, (sent, kept)) in self.sent.iter().zip(kept).enumerate() {
            let Some(points) = self.level(levels, level) else {
                continue;
            };
            if points.emitted_from(sent.next).0 > sent.next {
                continue;
            }
            // The level numbers on from the points sent, and every point of
            // it up to the last sent is one it emitted and was sent.
            let slices = points.between(sent.last - kept, sent.last);
            let sent = slices
                .iter()
                .flat_map(|slice| slice.points().iter().copied());
            let parts = split_at_gaps(f64::NEG_INFINITY, sent, &breaks);
            chunks.extend(level_chunks(self.info.id, level, parts));
        }
        chunks
    }
}

/// What every page shows, and the board it is said on.
pub(crate) struct Hub {
    /// The raw rows of every stream, the decimations windows are read from,
    /// and the copy of both held while some page holds a pause.
    history: History,
    /// Every trace, its id its index.
    traces: Vec<Trace>,
    points_per_second: f64,
    /// The traces each page shows as spectra, by trace id, by page. Only
    /// these are estimated.
    spectra_shown: HashMap<u64, BTreeSet<u16>>,
    /// The pages that hold the history, which it holds a copy of from when
    /// the first of them paused until the last lets go.
    holders: BTreeSet<u64>,
    board: Arc<Board>,
    /// The seconds of each stream's time the raw history keeps, which a page
    /// keeps no level longer than.
    history_seconds: f64,
    /// What was lost of each device before the hub held it, which the
    /// watchers of the devices add each drop of a link to, and which says
    /// the rows the buffer counted lost.
    losses: Arc<Losses>,
    /// The log's lines, which the hub tells the time of each device's
    /// newest sample.
    log: Arc<Logbook>,
}

/// A hub fed by its connection to the proxy, and the devices that connection
/// sees.
pub(crate) struct Live {
    /// Names this hub to the page. A page drops what it holds of a hub as it
    /// hears another's snapshot, and a window request names the hub its
    /// trace id is of.
    pub(crate) id: String,
    /// The hub's thread, which alone holds the hub.
    mailbox: flume::Sender<Job>,
    pub(crate) board: Arc<Board>,
    /// The log's lines, which a snapshot holds the newest of.
    pub(crate) log: Arc<Logbook>,
    /// The tree the connection sees, which the page's calls go through.
    pub(crate) tree: DeviceTree,
    /// The captures the pages ask for.
    pub(crate) captures: Arc<Captures>,
    /// The devices' firmware, and the upgrades the pages ask for.
    firmware: Arc<Firmware>,
    /// The number the next page to connect is known by.
    next_page: AtomicU64,
    end: End,
}

/// How a hub ends, shared by the hub and the thread that feeds it.
#[derive(Clone)]
struct End {
    connection: Connection,
    retired: Arc<watch::Sender<bool>>,
}

impl End {
    fn retire(&self) {
        self.retired.send_replace(true);
        self.connection.close();
    }
}

/// The hub's thread has ended, so it answers nothing more.
#[derive(Debug)]
pub(crate) struct Ended;

/// Work for the hub's thread, named for the log when it runs long.
struct Job {
    name: &'static str,
    run: Box<dyn FnOnce(&mut Hub) + Send>,
}

impl Live {
    /// Opens `layout`, or the proxy's default for `None`, and starts the
    /// hub's thread and the watchers of its devices on `runtime`. Blocks
    /// until the proxy has opened it.
    pub(crate) fn start(
        layout: Option<&Layout>,
        runtime: &tokio::runtime::Handle,
    ) -> std::io::Result<Live> {
        let connection = match layout {
            Some(layout) => Connection::open_layout(layout)?,
            None => Connection::connect()?,
        };
        Live::over(connection, layout, runtime)
    }

    /// Starts a hub over `connection`, which opened `layout`, or the
    /// proxy's default for `None`, with the firmware catalog the
    /// environment names.
    pub(crate) fn over(
        connection: Connection,
        layout: Option<&Layout>,
        runtime: &tokio::runtime::Handle,
    ) -> std::io::Result<Live> {
        let (catalog, cache) = twinleaf::firmware::catalog_from_env();
        Live::with_catalog(connection, layout, runtime, Catalog::new(catalog, cache))
    }

    /// Starts a hub over `connection`, which opened `layout`, or the
    /// proxy's default for `None`, whose upgrades look firmware up in
    /// `catalog`.
    pub(crate) fn with_catalog(
        connection: Connection,
        layout: Option<&Layout>,
        runtime: &tokio::runtime::Handle,
        catalog: Catalog,
    ) -> std::io::Result<Live> {
        let tree = connection.tree(DeviceRoute::root());
        let (mailbox, mail) = flume::unbounded();
        let hub = Hub::new();
        let (board, log) = (hub.board.clone(), hub.log.clone());
        logbook::CONSOLE.attach(&log);
        let mounts = layout.map(|layout| {
            layout
                .mounts
                .iter()
                .map(|m| MountInfo {
                    url: m.url.clone(),
                    source: m.source.to_string(),
                    prefix: m.prefix.to_string(),
                })
                .collect()
        });
        let firmware = Firmware::new(board.clone(), &tree, runtime, catalog);
        let captures = Captures::new(board.clone(), &tree, runtime);
        runtime.spawn(crate::devices::watch(
            tree.clone(),
            mounts,
            board.clone(),
            hub.losses.clone(),
            log.clone(),
            firmware.clone(),
            captures.clone(),
        ));
        runtime.spawn(logbook::read(connection.packets(), log.clone()));
        let end = End {
            connection: connection.clone(),
            retired: Arc::new(watch::channel(false).0),
        };
        let samples = connection.samples();
        let ending = end.clone();
        std::thread::Builder::new()
            .name("twinleaf-web hub".to_string())
            .spawn(move || {
                twinleaf::device::raise_thread_priority();
                run(hub, &samples, &mail);
                ending.retire();
            })?;
        let id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos() as u64);
        Ok(Live {
            id: id.to_string(),
            mailbox,
            board,
            log,
            tree,
            captures,
            firmware,
            next_page: AtomicU64::new(0),
            end,
        })
    }

    /// Runs `work` with the hub on its thread, after what was sent before it.
    fn tell(&self, name: &'static str, work: impl FnOnce(&mut Hub) + Send + 'static) {
        // A hub whose thread has ended drops the job, as it has no use for it.
        let _ = self.mailbox.send(Job {
            name,
            run: Box::new(work),
        });
    }

    /// Runs `work` with the hub on its thread, after what was sent before it,
    /// and returns what it gives.
    async fn ask<T: Send + 'static>(
        &self,
        name: &'static str,
        work: impl FnOnce(&mut Hub) -> T + Send + 'static,
    ) -> Result<T, Ended> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        self.tell(name, move |hub| {
            let _ = reply.send(work(hub));
        });
        answer.await.map_err(|_| Ended)
    }

    /// A page that connected to this hub, whose spectra and captures go
    /// once it does.
    pub(crate) fn page(self: &Arc<Live>) -> Page {
        Page {
            id: self.next_page.fetch_add(1, Ordering::Relaxed),
            live: self.clone(),
            outbox: Arc::default(),
        }
    }

    /// Sets the raw history the hub keeps: `seconds` of each stream's time,
    /// in at most `bytes` across every stream. A page keeps no level longer
    /// than `seconds` either.
    pub(crate) async fn set_history(&self, seconds: f64, bytes: usize) -> Result<(), Ended> {
        self.ask("set history", move |hub| hub.set_history(seconds, bytes))
            .await
    }

    /// Changes the decimation every page shares, which is in effect when
    /// this returns.
    pub(crate) async fn set_points_per_second(&self, pps: f64) -> Result<(), Ended> {
        self.ask("set decimation", move |hub| hub.set_points_per_second(pps))
            .await
    }

    /// The raw rows of trace `id` within [t0, t1], to read off the hub's
    /// thread, or `None` for no such trace.
    pub(crate) async fn gather(
        &self,
        id: u16,
        t0: f64,
        t1: f64,
    ) -> Result<Option<Gathered>, Ended> {
        self.ask("gather", move |hub| hub.gather(id, t0, t1)).await
    }

    /// Trace `id` within [t0, t1] for a view `width` pixels wide, to make a
    /// window of off the hub's thread, or `None` for no such trace.
    pub(crate) async fn window(
        &self,
        id: u16,
        t0: f64,
        t1: f64,
        width: usize,
    ) -> Result<Option<WindowRead>, Ended> {
        self.ask("window", move |hub| hub.window(id, t0, t1, width))
            .await
    }

    /// Every raw row of traces `ids` within [t0, t1], to export, as
    /// [`Hub::export`] gathers them.
    pub(crate) async fn export(
        &self,
        ids: Vec<u16>,
        t0: f64,
        t1: f64,
    ) -> Result<Vec<MergedColumn>, Ended> {
        self.ask("export", move |hub| hub.export(&ids, t0, t1))
            .await
    }

    /// Every trace, grouped by device and stream, as [`Hub::signals`]
    /// lists them.
    pub(crate) async fn signals(&self) -> Result<Signals, Ended> {
        self.ask("signals", |hub| hub.signals()).await
    }

    /// The traces of the signals `names`, and the span of them that
    /// `seconds`, `t0` and `t1` name, as [`Hub::span`] reads them in one
    /// read, or why there is none, in words.
    pub(crate) async fn span(
        &self,
        names: Vec<String>,
        seconds: Option<f64>,
        t0: Option<f64>,
        t1: Option<f64>,
    ) -> Result<Result<Spanned, String>, Ended> {
        self.ask("span", move |hub| hub.span(&names, seconds, t0, t1))
            .await
    }

    /// The gaps of trace `id` within [t0, t1], as [`Hub::gaps`] reads them,
    /// or `None` for no such trace.
    pub(crate) async fn gaps(&self, id: u16, t0: f64, t1: f64) -> Result<Option<Vec<Gap>>, Ended> {
        self.ask("gaps", move |hub| hub.gaps(id, t0, t1)).await
    }

    /// Whether a firmware upgrade waits or runs, which another hub taking
    /// this one's place would cut short.
    pub(crate) fn upgrading(&self) -> bool {
        self.firmware.upgrading()
    }

    /// Whether the hub has ended, so another must take its place.
    pub(crate) fn is_retired(&self) -> bool {
        *self.end.retired.borrow()
    }

    /// Ends the hub. Its connection closes and every page on it reconnects.
    pub(crate) fn retire(&self) {
        self.end.retire();
    }

    /// Resolves once the hub is retired.
    pub(crate) fn retired(&self) -> watch::Receiver<bool> {
        self.end.retired.subscribe()
    }

    /// What a page needs to show this hub from scratch, and the receiver of
    /// everything sent after it, as [`Hub::snapshot`] cuts them.
    pub(crate) async fn snapshot(
        &self,
        behind: u64,
    ) -> Result<(Vec<Frame>, broadcast::Receiver<Arc<Frame>>), Ended> {
        let id = self.id.clone();
        self.ask("snapshot", move |hub| hub.snapshot(id, behind))
            .await
    }

    /// The frames a page is sent for `heard`, what its receiver of changes
    /// gave it: the change, or, for a page that fell so far behind that the
    /// channel dropped changes it had not read, a snapshot in their place,
    /// which says how many they were. `changes` then hears what comes after
    /// the snapshot. `None` once the hub has ended.
    pub(crate) async fn frames_for(
        &self,
        heard: Result<Arc<Frame>, broadcast::error::RecvError>,
        changes: &mut broadcast::Receiver<Arc<Frame>>,
    ) -> Option<Vec<Arc<Frame>>> {
        match heard {
            Ok(frame) => Some(vec![frame]),
            Err(broadcast::error::RecvError::Lagged(behind)) => {
                log::debug!("A page fell {behind} frames behind and is sent a snapshot");
                let (snapshot, again) = self.snapshot(behind).await.ok()?;
                *changes = again;
                Some(snapshot.into_iter().map(Arc::new).collect())
            }
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }
}

/// A page on a socket of the hub.
pub(crate) struct Page {
    id: u64,
    live: Arc<Live>,
    /// The captures the page asked for and has not been sent.
    outbox: Arc<Outbox>,
}

impl Page {
    /// Shows the page the spectra of `traces`, in place of those it showed.
    pub(crate) fn show_spectra(&self, traces: BTreeSet<u16>) {
        let id = self.id;
        self.live
            .tell("show spectra", move |hub| hub.show_spectra(id, traces));
    }

    /// Holds the history as it is now while `on`, for the page's paused
    /// plots, or lets it go.
    pub(crate) fn hold(&self, on: bool) {
        let id = self.id;
        self.live.tell("hold", move |hub| hub.hold(id, on));
    }

    /// Asks `want` of the capture `rpc` of the device at `route`.
    pub(crate) fn capture(&self, route: &str, rpc: &str, want: Want) {
        self.live
            .captures
            .ask(self.id, &self.outbox, route, rpc, want);
    }

    /// Waits for captures the page asked for, and takes the frames to send
    /// it, the newest of each RPC.
    pub(crate) async fn captures(&self) -> Vec<Arc<Frame>> {
        self.outbox.take().await
    }

    /// Looks the devices' firmware up in the catalog.
    pub(crate) fn check(&self) {
        self.live.firmware.check();
    }

    /// Whether an upgrade may be asked of the device at `route` now, before
    /// the page sends the file it installs.
    pub(crate) fn may_upgrade(&self, route: &str) -> Result<(), String> {
        self.live.firmware.may_upgrade(route)
    }

    /// Asks for an upgrade of the device at `route` that installs `wanted`.
    pub(crate) fn upgrade(&self, route: &str, wanted: Wanted) -> Result<(), String> {
        self.live.firmware.upgrade(route, wanted)
    }

    /// Takes back or clears the upgrade of the device at `route`.
    pub(crate) fn cancel(&self, route: &str) -> Result<(), String> {
        self.live.firmware.cancel(route)
    }

    /// Runs the failed upgrade of the device at `route` again.
    pub(crate) fn retry(&self, route: &str) -> Result<(), String> {
        self.live.firmware.retry(route)
    }
}

impl Drop for Page {
    fn drop(&mut self) {
        self.show_spectra(BTreeSet::new());
        self.hold(false);
        self.live.captures.forget(self.id);
    }
}

/// What the hub's thread takes next.
enum Next {
    Samples(Result<SampleBatch, RecvError>),
    Job(Result<Job, flume::RecvError>),
}

/// Runs the hub until its samples end: each batch of `samples` and each job
/// of `mail` as they come, and every FLUSH, SPECTRUM_EVERY and MEMORY_EVERY
/// the new points, the spectra and what the buffer holds. Batches that
/// wait are taken one after another until the next flush is due, and then
/// a job that waits has its turn. Only this thread touches the hub, and
/// whatever it does delays everything after it, so each job must be short.
/// One that is not is logged.
fn run(mut hub: Hub, samples: &Receiver<SampleBatch>, mail: &flume::Receiver<Job>) {
    let mut last_flush = Instant::now();
    let mut last_spectrum = Instant::now();
    let mut last_memory = Instant::now();
    loop {
        let next = Selector::new()
            .recv(samples.as_flume(), |queued| {
                Next::Samples(samples.resolve(queued))
            })
            .recv(mail, Next::Job)
            .wait_timeout(Duration::from_millis(5));
        match next {
            Ok(Next::Samples(first)) => {
                let mut taken = first.map(Some);
                loop {
                    match taken {
                        Ok(Some(batch)) => timed("ingest", || hub.ingest(&batch)),
                        Ok(None) => break,
                        // The batch after says what the queue dropped of its
                        // stream.
                        Err(RecvError::Lagged(_)) => {}
                        Err(error) => {
                            log::warn!("The web page's samples ended: {error}");
                            return;
                        }
                    }
                    if last_flush.elapsed() >= FLUSH {
                        break;
                    }
                    taken = samples.try_recv();
                }
            }
            Ok(Next::Job(Ok(job))) => timed(job.name, || (job.run)(&mut hub)),
            Ok(Next::Job(Err(flume::RecvError::Disconnected))) => return,
            Err(SelectError::Timeout) => {}
        }
        // Each period runs from the start of the last work, so the work's own
        // time does not stretch it.
        if last_flush.elapsed() >= FLUSH {
            last_flush = Instant::now();
            timed("flush", || hub.flush());
        }
        if last_spectrum.elapsed() >= SPECTRUM_EVERY {
            last_spectrum = Instant::now();
            timed("spectra", || hub.spectra());
        }
        if last_memory.elapsed() >= MEMORY_EVERY {
            last_memory = Instant::now();
            timed("memory", || hub.board.say(hub.memory()));
            hub.losses.count(hub.history.buffer());
        }
    }
}

/// Runs `work` on the hub's thread, and logs it when it takes longer than
/// SLOW_JOB.
fn timed(name: &str, work: impl FnOnce()) {
    let start = Instant::now();
    work();
    let took = start.elapsed();
    if took >= SLOW_JOB {
        log::warn!(
            "The web page's hub spent {took:?} on {name}, which held up everything after it"
        );
    }
}

/// The pyramid level a trace of `rate` is sent at first for `pps` points a
/// second. It is the level whose windows are nearest `rate / pps` rows by
/// their ratio, and 0 for a trace no faster than `pps`.
fn base_for(rate: f64, pps: f64) -> usize {
    (rate / pps).log2().round().max(0.0) as usize
}

/// The seconds a page keeps each level a trace is sent at, finest first,
/// HISTORY_SECONDS for the finest and four times the level before for each
/// next, at most `history_seconds`.
fn kept_seconds(history_seconds: f64) -> Vec<f64> {
    (0..LEVELS)
        .map(|j| (HISTORY_SECONDS * (1u64 << (LEVEL_STEP * j)) as f64).min(history_seconds))
        .collect()
}

/// The chunks of level `level` of trace `id`, one a part of `parts`.
fn level_chunks(
    id: u16,
    level: usize,
    parts: Vec<(bool, Vec<(f64, f64)>)>,
) -> impl Iterator<Item = Chunk> {
    parts.into_iter().map(move |(brk, points)| Chunk {
        id,
        level: level as u8,
        brk,
        points: points.into_iter().map(|(t, v)| (t, v as f32)).collect(),
    })
}

/// The times of the run's gaps, oldest first.
fn gap_times(run: Option<&Run>) -> Vec<f64> {
    run.map(|r| r.boundaries().map(|gap| gap.after).collect())
        .unwrap_or_default()
}

impl Hub {
    fn new() -> Hub {
        let board = Board::new();
        let log = Logbook::new(board.clone());
        let mut hub = Hub {
            history: History::new(usize::MAX),
            traces: Vec::new(),
            points_per_second: POINTS_PER_SECOND,
            spectra_shown: HashMap::new(),
            holders: BTreeSet::new(),
            losses: Losses::new(board.clone(), log.clone()),
            log,
            board,
            history_seconds: 0.0,
        };
        hub.set_history(RAW_SECONDS, RAW_BYTES);
        hub
    }

    fn ingest(&mut self, batch: &SampleBatch) {
        // An empty batch adds no rows, and the history counts what it says
        // was lost.
        let new = self.history.process_batch(batch);
        let Some(newest) = batch.timestamps().last() else {
            return;
        };
        self.log.heard(batch.route(), *newest);
        for key in new {
            self.register(batch, key);
        }
    }

    /// Adds a trace for `key`, a float column of `batch` not seen before.
    fn register(&mut self, batch: &SampleBatch, key: ColumnKey) {
        let schema = batch.schema();
        let column = schema.column(key.column_id).expect("a column of the batch");
        let (route, stream) = (key.route.to_string(), schema.stream().name());
        let mut info = TraceInfo {
            id: self.traces.len() as u16,
            name: signal_name(&route, stream, column.name()),
            route,
            stream: stream.to_string(),
            column: column.name().to_string(),
            units: String::new(),
            rate: f64::NAN,
            epoch: String::new(),
        };
        let mut unix = false;
        follow(&mut info, &mut unix, key, batch.metadata());
        let rate = info.rate;
        self.board.say(Message::Trace {
            trace: info.clone(),
        });
        self.traces.push(Trace {
            info,
            unix,
            key,
            base: base_for(rate, self.points_per_second),
            spectrum: ColumnProcessor::new(key, Welch::new(welch_window(rate), rate)),
            sent: [Sent::START; LEVELS],
        });
    }

    /// Catches the history up with the buffer, and sends the new points of
    /// every level and each trace whose units, rate or epoch changed. A
    /// trace whose rate changed is estimated at the new rate from its last
    /// gap on, and sent from now on at the levels the new rate and the
    /// setting name, each taken as sent to its end. Every page is then sent
    /// `clear` and what a page that joins now is sent, in place of the new
    /// points. So is it where a trace's times started over, as a device's do
    /// when it restarts with a clock that counts from its start.
    fn flush(&mut self) {
        self.history.catch_up();
        let mut chunks = Vec::new();
        let mut again = false;
        for trace in &mut self.traces {
            let Some(run) = self.history.run(&trace.key.stream_key()) else {
                continue;
            };
            let rate = trace.info.rate;
            if follow(&mut trace.info, &mut trace.unix, trace.key, run.metadata()) {
                let trace = trace.info.clone();
                self.board.say(Message::Trace { trace });
            }
            if trace.info.rate != rate {
                let rate = trace.info.rate;
                trace.spectrum.op_mut().configure(welch_window(rate), rate);
                trace.spectrum.invalidate();
                trace.send_from_end(&self.history, self.points_per_second);
                again = true;
            }
            let (unsent, started_over) = trace.unsent(&self.history);
            chunks.extend(unsent);
            again |= started_over;
        }
        if again {
            self.send_again();
        } else if !chunks.is_empty() {
            self.board.pass(|seq| encode(&chunks, seq));
        }
    }

    /// Shows `traces` as spectra to `page`, in place of what it showed, or
    /// none once it goes.
    fn show_spectra(&mut self, page: u64, traces: BTreeSet<u16>) {
        if traces.is_empty() {
            self.spectra_shown.remove(&page);
        } else {
            self.spectra_shown.insert(page, traces);
        }
    }

    /// Estimates and sends the spectrum of each trace some page shows.
    fn spectra(&mut self) {
        let shown: BTreeSet<u16> = self.spectra_shown.values().flatten().copied().collect();
        let spectra: Vec<Spectrum> = self
            .traces
            .iter_mut()
            .filter(|trace| shown.contains(&trace.info.id))
            .filter_map(|trace| {
                let estimate = trace
                    .spectrum
                    .catch_up(self.history.buffer())
                    .as_ref()
                    .ok()?;
                Some(Spectrum {
                    id: trace.info.id,
                    bins: &estimate.points,
                    floor: estimate.noise_floor,
                })
            })
            .collect();
        if !spectra.is_empty() {
            self.board.pass(|seq| encode_spectra(&spectra, seq));
        }
    }

    /// Every point sent of each level that a page keeps and the level still
    /// holds, split at breaks, as a page that joins now is sent it.
    fn history(&self) -> Vec<Chunk> {
        let kept = kept_seconds(self.history_seconds);
        (self.traces.iter())
            .flat_map(|trace| trace.sent(&self.history, &kept))
            .collect()
    }

    /// The decimation as the page hears it: points per second per trace, and
    /// the seconds a page keeps each level.
    fn config(&self) -> Message {
        Message::Config {
            pps: self.points_per_second,
            levels: kept_seconds(self.history_seconds),
        }
    }

    /// What a page needs to show this hub, which it knows by `id`, from
    /// scratch, and the receiver of everything sent after it. `behind` is
    /// how many changes the page fell behind, when the snapshot comes in
    /// their place, and 0 as the page connects. Only this thread sends
    /// points, so the page misses and doubles none. A line of the log may
    /// come after it once more, which the page knows by its number.
    fn snapshot(&self, id: String, behind: u64) -> (Vec<Frame>, broadcast::Receiver<Arc<Frame>>) {
        let Joined {
            seq,
            newest,
            changes,
        } = self.board.join();
        let mut frames = vec![Message::Hub { id, seq, behind }.frame()];
        frames.extend(newest.iter().map(Message::frame));
        let chunks = self.history();
        if !chunks.is_empty() {
            // The page takes the points as its traces and its config say.
            frames.insert(1 + self.traces.len() + 1, Frame::Binary(encode(&chunks, 0)));
        }
        frames.extend(self.log.newest(logbook::KEPT).iter().map(Message::frame));
        (frames, changes)
    }

    /// Holds the history as it is now for page `page` while `on`, or lets
    /// it go once no page holds it. While held, the buffer goes on as it
    /// would unheld, and the held history keeps what it drops in the room
    /// it leaves.
    fn hold(&mut self, page: u64, on: bool) {
        let was = !self.holders.is_empty();
        if on {
            self.holders.insert(page);
        } else {
            self.holders.remove(&page);
        }
        match (was, !self.holders.is_empty()) {
            (false, true) => self.history.hold(),
            (true, false) => self.history.release(),
            _ => return,
        }
        self.board.say(self.memory());
    }

    /// What the buffer holds and may hold, as a `memory` message.
    fn memory(&self) -> Message {
        let history = &self.history;
        let rate: f64 = (history.stream_keys())
            .filter_map(|key| history.run(key))
            .map(|run| run.row_bytes() as f64 * run.metadata().rate_hz())
            .sum();
        // The seconds go up to the History setting, as the headroom is not
        // history a page counts.
        let held = history.held_seconds().map(|seconds| protocol::Held {
            bytes: history.held_bytes() as u64,
            seconds: seconds.min(self.history_seconds),
        });
        let oldest = (self.traces.iter())
            .filter_map(|trace| Some((trace.info.id, history.oldest(&trace.key.stream_key())?)))
            .collect();
        let budget = history.budget().unwrap_or(0) as u64;
        let max_age = self.history_seconds;
        let paused = (rate > 0.0 && budget > 0).then(|| {
            let steady = rate * max_age;
            let keeps = ((budget as f64 - steady) / rate).max(0.0);
            protocol::Paused {
                steady,
                need: 2.0 * steady,
                keeps: keeps.min(max_age),
                memory_binds: steady >= budget as f64,
            }
        });
        Message::Memory {
            bytes: history.bytes() as u64,
            budget,
            seconds: history.seconds().min(max_age),
            max_age,
            rate,
            held,
            oldest,
            paused,
        }
    }

    /// Sets the raw history the buffer keeps, `seconds` and
    /// HISTORY_HEADROOM more of each stream within `bytes`, dropping what no
    /// longer fits at once, and the most a page keeps of each level, and
    /// tells every page. The held history follows, as
    /// [`History::set_retention`] says.
    fn set_history(&mut self, seconds: f64, bytes: usize) {
        self.history_seconds = seconds;
        self.board.say(self.config());
        let max_age = Some(seconds + HISTORY_HEADROOM);
        self.history.set_retention(max_age, Some(bytes));
        self.board.say(self.memory());
    }

    /// Changes the decimation. Each trace is sent from now on at the levels
    /// `pps` and its rate as last heard name, each taken as sent to its end.
    /// Every page is then sent `clear`, what a page that joins now is sent of
    /// those levels, and the config, at once. So every page holds what a
    /// page that joins now holds.
    fn set_points_per_second(&mut self, pps: f64) {
        self.points_per_second = pps;
        for trace in &mut self.traces {
            trace.send_from_end(&self.history, pps);
        }
        self.send_again();
        self.board.say(self.config());
    }

    /// Sends every page `clear`, then what a page that joins now is sent of
    /// the levels each trace is sent at.
    fn send_again(&mut self) {
        let chunks = self.history();
        self.board.say(Message::Clear);
        if !chunks.is_empty() {
            self.board.pass(|seq| encode(&chunks, seq));
        }
    }

    /// The raw rows of trace `id` within [t0, t1], from the history held for
    /// paused plots where the buffer no longer reaches, to read once the hub
    /// is released. The batches share the history's chunks, so gathering
    /// them copies no rows.
    fn gather(&self, id: u16, t0: f64, t1: f64) -> Option<Gathered> {
        let trace = self.traces.get(id as usize)?;
        let key = trace.key.stream_key();
        self.history.run(&key)?;
        let oldest = self.history.oldest(&key);
        // A gap of up to a sample and a half is the rows' own spacing.
        let gap = oldest.map(|oldest| oldest - t0);
        Some(Gathered {
            column: trace.key.column_id,
            oldest,
            missing: gap
                .filter(|gap| *gap > 1.5 / trace.info.rate)
                .unwrap_or(0.0),
            batches: self.history.rows(&key, t0, t1),
        })
    }

    /// Trace `id` within [t0, t1] for a view `width` pixels wide, at about
    /// two points a pixel, to make a window of once the hub is released.
    /// Fewer than 128 rows a point are the rows themselves, to decimate.
    /// More are the points of the level of the trace's decimations whose
    /// windows are the longest no longer than that, so no coarser than the
    /// rows decimated would be, with each end's own row. The held history's
    /// part is read from the decimations held with it.
    fn window(&mut self, id: u16, t0: f64, t1: f64, width: usize) -> Option<WindowRead> {
        let key = self.traces.get(id as usize)?.key;
        let window = self.history.window(&key, t0, t1, (2 * width).max(64))?;
        Some(WindowRead {
            t0,
            t1,
            ratio: window.ratio,
            spans: window.stretches,
        })
    }

    /// Every raw row of traces `ids` within [t0, t1], from the history held
    /// for paused plots where the buffer no longer reaches, to export. The
    /// batches share the history's chunks, so gathering them copies no rows.
    /// An id of no trace is passed over.
    fn export(&self, ids: &[u16], t0: f64, t1: f64) -> Vec<MergedColumn> {
        ids.iter()
            .filter_map(|&id| {
                let trace = self.traces.get(id as usize)?;
                Some(MergedColumn {
                    name: trace.info.name.clone(),
                    units: trace.info.units.clone(),
                    unix: trace.unix,
                    column: trace.key.column_id,
                    batches: self.history.rows(&trace.key.stream_key(), t0, t1),
                })
            })
            .collect()
    }

    /// Every trace, by id, with the name the page gives it and the time of
    /// its stream's newest row the buffer holds.
    fn signals(&self) -> Signals {
        let mut signals = Signals::new();
        for trace in &self.traces {
            let group = (trace.info.route.clone(), trace.info.stream.clone());
            signals.entry(group).or_default().push(trace.info.clone());
        }
        signals
    }

    /// The traces of the signals `names`, and the span of them `seconds`,
    /// `t0` and `t1` name, whose newest row is the newest of any of them.
    /// It is `t0` to `t1`, from `t0` to the newest row, the `seconds`
    /// before `t1`, or the newest `seconds`, ten when none are named. Why
    /// there is none is in words.
    fn span(
        &self,
        names: &[String],
        seconds: Option<f64>,
        t0: Option<f64>,
        t1: Option<f64>,
    ) -> Result<Spanned, String> {
        if names.is_empty() {
            return Err("name at least one signal".into());
        }
        if self.traces.is_empty() {
            return Err("the hub has no signals yet".into());
        }
        let mut ids = Vec::new();
        let mut newest = f64::NEG_INFINITY;
        for name in names {
            let trace = (self.traces.iter())
                .find(|trace| trace.info.name == *name)
                .ok_or_else(|| {
                    format!("there is no signal {name}, and list_devices names those there are")
                })?;
            let run = self.history.run(&trace.key.stream_key());
            newest = newest.max(
                run.and_then(Run::last_timestamp)
                    .unwrap_or(f64::NEG_INFINITY),
            );
            ids.push(trace.info.id);
        }
        if !newest.is_finite() {
            return Err(format!("the hub holds no rows of {}", names.join(", ")));
        }
        let seconds = seconds.unwrap_or(SPAN_SECONDS);
        if !(seconds.is_finite() && seconds > 0.0) {
            return Err(format!("seconds must be a positive number, not {seconds}"));
        }
        let (t0, t1) = match (t0, t1) {
            (Some(t0), Some(t1)) => (t0, t1),
            (Some(t0), None) => (t0, newest),
            (None, Some(t1)) => (t1 - seconds, t1),
            (None, None) => (newest - seconds, newest),
        };
        if !(t0.is_finite() && t1.is_finite() && t0 < t1) {
            return Err(format!(
                "the span from {t0} to {t1} holds no time, as t0 must come before t1"
            ));
        }
        Ok((ids, t0, t1))
    }

    /// The gaps of trace `id` within [t0, t1], each between two rows an
    /// export of the span holds, from the run's own record, as
    /// [`History::gaps`] reads them. `None` for no such trace.
    fn gaps(&self, id: u16, t0: f64, t1: f64) -> Option<Vec<Gap>> {
        let trace = self.traces.get(id as usize)?;
        Some(self.history.gaps(&trace.key.stream_key(), t0, t1))
    }
}

/// The traces of a span and its start and end, as [`Hub::span`] reads them.
pub(crate) type Spanned = (Vec<u16>, f64, f64);

/// Every trace as a reader of the hub names it, grouped by the route of its
/// device and the name of its stream, each group in the order of its
/// traces.
pub(crate) type Signals = BTreeMap<(String, String), Vec<TraceInfo>>;

/// The Welch estimate of the newest rows of `column` since its last break,
/// at most [`SPAN_SPECTRUM_ROWS`] of them, or why there is none, and the
/// rows it covers. The estimate is over every row it is fed.
pub(crate) fn spectrum_of_rows(
    column: &MergedColumn,
) -> (
    Result<twinleaf::data::ops::Spectrum, NoSpectrum>,
    Option<Covered>,
) {
    let rows = newest_rows(&column.batches, SPAN_SPECTRUM_ROWS);
    // A change of rate breaks the rows, so those estimated are at the last's.
    let rate = (rows.last()).map_or(0.0, |batch| batch.metadata().rate_hz());
    let mut welch = Welch::new(rows.iter().map(SampleBatch::len).sum(), rate);
    let (estimate, covered) = welch.feed_rows(&rows, column.column);
    (estimate.clone(), covered)
}

/// The newest `n` rows of `batches`, in order.
fn newest_rows(batches: &[SampleBatch], n: usize) -> Vec<SampleBatch> {
    let mut left = n;
    let mut newest = Vec::new();
    for batch in batches.iter().rev() {
        if left == 0 {
            break;
        }
        let taken = batch.len().min(left);
        newest.push(batch.slice(batch.len() - taken..batch.len()));
        left -= taken;
    }
    newest.reverse();
    newest
}

/// The raw rows of one trace within a range of time, gathered on the hub's
/// thread and read off it. Reading copies every row, which would hold up
/// the samples behind it.
pub(crate) struct Gathered {
    column: ColumnId,
    /// The oldest time the history holds of the trace.
    oldest: Option<f64>,
    /// The seconds at the start of the range the history no longer holds.
    missing: f64,
    /// The held history's rows, then the buffer's, which share their chunks.
    batches: Vec<SampleBatch>,
}

/// One trace within [t0, t1], gathered on the hub's thread for a window to
/// be made of off it, as the copying and decimating would hold up the
/// samples behind it.
pub(crate) struct WindowRead {
    t0: f64,
    t1: f64,
    /// The rows a point of the window stands for.
    ratio: usize,
    /// The held history's part, then the buffer's.
    spans: Vec<Stretch>,
}

impl WindowRead {
    /// The window: its points, split at each of a run's gaps and where the
    /// held history ends and the buffer begins, which may be a hole.
    pub(crate) fn window(self) -> Window {
        let mut chunks = Vec::new();
        for span in &self.spans {
            let segments = span.points();
            let kept = segments.iter().filter(|segment| !segment.is_empty());
            chunks.extend(kept.map(|points| WindowChunk {
                x: points.iter().map(|p| p.0).collect(),
                y: points.iter().map(|p| p.1).collect(),
            }));
        }
        Window {
            t0: self.t0,
            t1: self.t1,
            ratio: self.ratio,
            chunks,
        }
    }
}

impl Gathered {
    /// Every row, none decimated; or, when there are more than `limit`, only
    /// how many. With them, the oldest time the history still holds of the
    /// trace, and how much of the range it no longer holds.
    pub(crate) fn rows(self, limit: usize) -> Rows {
        let count = self.batches.iter().map(SampleBatch::len).sum();
        let (mut x, mut y) = (Vec::new(), Vec::new());
        if count <= limit {
            for batch in &self.batches {
                if let Some(values) = batch.column(self.column) {
                    x.extend_from_slice(batch.timestamps());
                    y.extend(values.to_f64().iter());
                }
            }
        }
        Rows {
            count,
            oldest: self.oldest,
            missing: self.missing,
            x,
            y,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::board::tests::{read, Ear};
    use crate::wire::decode;
    use proptest::prelude::*;
    use proptest::sample::select;
    use serde_json::{json, Value};
    use std::net::Ipv4Addr;
    use std::ops::Range;
    use twinleaf::data::ops::Fpcs;
    use twinleaf::data::{ColumnArray, Continuity, PacketParser, StreamKey};
    use twinleaf::proto::data::{self as data, DataType};
    use twinleaf::sim::{Config, Listen, Served};
    use twinleaf::tio::packet::LinkStatus;
    use twinleaf::tio::Packet;
    use twinleaf::{SessionId, StreamId};
    use twinleaf_data::fixtures::{numbered, parser_at, segment_at, spiky, valued};

    /// Records what the hub sends of a 32 Hz stream of the data fixtures, a
    /// sawtooth of small whole numbers: a page's first snapshot, and each
    /// message it holds, the points that go out as a change, the `clear` of a
    /// change of decimation, what the routes answer of a window, rows and an
    /// export of it, and what was lost of a device in each place. The device
    /// at `/` is the one `simulated` tells of, with `settings` as its
    /// settings, and lists one more capture RPC, which has no label.
    pub(crate) fn record(
        recorded: &mut crate::recorded::Recorded,
        simulated: Vec<Message>,
        settings: Message,
    ) {
        let mut hub = Hub::new();
        let mut changes = hub.board.join().changes;
        let mut parser = parser_at(32);
        for batch in valued(&mut parser, 32, 0, 320, |i| (i % 7) as f32) {
            hub.ingest(&batch);
        }
        hub.flush();
        hub.board.say(hub.memory());
        for mut message in simulated {
            match &mut message {
                // A capture RPC whose metadata the device did not give.
                Message::Captures { captures, .. } => captures.push(protocol::CaptureInfo {
                    rpc: "quiet.capture".to_string(),
                    label: None,
                }),
                Message::Routes { .. }
                | Message::Device { .. }
                | Message::Table { .. }
                | Message::Firmware { .. } => {}
                _ => continue,
            }
            hub.board.say(message);
        }
        hub.board.say(settings);
        let (frames, _) = hub.snapshot("1".to_string(), 0);
        recorded.snapshot(&frames);
        for frame in (frames.iter()).filter(|frame| matches!(frame, Frame::Text(_))) {
            recorded.frame(frame);
        }
        for frame in std::iter::from_fn(|| changes.try_recv().ok()) {
            if let Frame::Binary(_) = &*frame {
                recorded.frame(&frame);
            }
        }
        hub.set_points_per_second(250.0);
        recorded.frame(&changes.try_recv().unwrap());

        // What the routes answer of the stream: a window of a second of it
        // and one past its end, its rows of a quarter second within the
        // limit and past it, and their export.
        use axum::Json;
        let mut window = |t0, t1| Json(hub.window(0, t0, t1, 100).unwrap().window());
        recorded.reply("window", window(1.0, 2.0));
        recorded.reply("window-empty", window(20.0, 21.0));
        let rows = |limit| Json(hub.gather(0, 1.0, 1.25).unwrap().rows(limit));
        recorded.reply("rows", rows(100));
        recorded.reply("rows-past-limit", rows(4));
        let mut csv = Vec::new();
        twinleaf::data::csv::write_merged(&hub.export(&[0], 1.0, 1.25), &mut csv).unwrap();
        recorded.bytes("export.csv", csv);

        // The device skips 5 rows, the proxy drops 7, the hub's connection
        // 8, and 3 are lost with its link.
        let mut hub = Hub::new();
        let mut parser = parser_at(100);
        for (place, first) in [
            (Place::Skipped, 0),
            (Place::Skipped, 15),
            (Place::Proxy, 32),
            (Place::Hub, 50),
            (Place::Link, 63),
        ] {
            place.lose(&mut parser, 1);
            for batch in numbered(&mut parser, first, 10) {
                hub.ingest(&batch);
            }
        }
        hub.losses.count(hub.history.buffer());
        for message in hub.board.join().newest {
            if let Message::Loss { .. } = message {
                recorded.frame(&message.frame());
            }
        }
    }

    /// Tells `parser` of `streams` streams at 100 Hz, from 1 on, each of the
    /// name `field` and one column, as the device of `session` describes
    /// them.
    fn describe(parser: &mut PacketParser, session: u32, streams: u8) {
        let mut records = vec![data::Metadata::Device(data::Device {
            session: SessionId::new(session),
            n_streams: streams,
            name: "sim",
            serial: "S1",
            firmware: "1",
            protocol: 0,
        })];
        for stream_id in (1..=streams).map(StreamId::new) {
            let data::Metadata::Segment(segment) = segment_at(0, 100) else {
                unreachable!()
            };
            records.extend([
                data::Metadata::Stream(data::Stream {
                    stream_id,
                    n_columns: 1,
                    n_segments: 2,
                    sample_size: 4,
                    buf_samples: 128,
                    name: "field",
                }),
                data::Metadata::Segment(data::Segment {
                    stream_id,
                    ..segment
                }),
                data::Metadata::Column(data::Column {
                    stream_id,
                    index: ColumnId::new(0),
                    data_type: DataType::F32,
                    name: "x",
                    units: "nT",
                    description: "",
                }),
            ]);
        }
        for record in records {
            let update = data::MetadataFlags::UPDATE;
            let packet = Packet::metadata(record, update, DeviceRoute::root()).unwrap();
            parser.push_packet(&packet).unwrap();
        }
    }

    /// A trace's name is its stream and column, after its route on any
    /// device but the root, whatever dots the column holds. Saved layouts
    /// hold these names.
    #[test]
    fn a_trace_is_named_by_route_stream_and_column() {
        assert_eq!(signal_name("/", "sine", "sine"), "sine.sine");
        assert_eq!(signal_name("/3/1", "field", "x.y"), "3/1/field.x.y");
    }

    /// A reader of the hub finds each trace by the name the page gives it,
    /// with the time of its newest row, and the gaps of a span from the
    /// run's own record.
    #[test]
    fn a_reader_finds_each_trace_and_the_gaps_of_a_span() {
        let mut hub = Hub::new();
        let mut parser = parser_at(100);
        // At 100 Hz, row n stands at (n + 1) / 100 s. Samples 100 to 109
        // are lost.
        for (first, n) in [(0, 100), (110, 90)] {
            for batch in numbered(&mut parser, first, n) {
                hub.ingest(&batch);
            }
        }
        let signals: Vec<TraceInfo> = hub.signals().into_values().flatten().collect();
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].name, "field.x");
        assert_eq!((signals[0].id, signals[0].rate), (0, 100.0));
        let span = |name: &str, seconds, t0, t1| hub.span(&[name.to_string()], seconds, t0, t1);
        for (seconds, t0, t1, (from, to)) in [
            (None, None, None, (-8.0, 2.0)),
            (Some(0.5), None, Some(1.5), (1.0, 1.5)),
            (None, Some(1.0), None, (1.0, 2.0)),
        ] {
            assert_eq!(span("field.x", seconds, t0, t1), Ok((vec![0], from, to)));
        }
        assert!(hub.span(&[], None, None, None).is_err());
        assert!(span("no.such", None, None, None).is_err());
        assert!(span("field.x", Some(-1.0), None, None).is_err());
        assert!(span("field.x", None, Some(2.0), Some(1.0)).is_err());

        let gaps = hub.gaps(0, 0.0, 10.0).unwrap();
        let times: Vec<(f64, f64)> = gaps.iter().map(|gap| (gap.before, gap.after)).collect();
        assert_eq!(times, [(1.0, 1.11)]);
        assert!(hub.gaps(0, 1.11, 10.0).unwrap().is_empty());
        assert!(hub.gaps(9, 0.0, 10.0).is_none());
    }

    /// A step of what the history keeps.
    #[derive(Clone, Copy, Debug)]
    enum Keep {
        Rows(u32),
        /// Whether a page holds the history from now on.
        Hold(u64, bool),
        /// A new History setting, in seconds.
        History(f64),
    }

    fn keep() -> impl Strategy<Value = Keep> {
        prop_oneof![
            3 => (1u32..3000).prop_map(Keep::Rows),
            2 => (0..2u64, any::<bool>()).prop_map(|(page, on)| Keep::Hold(page, on)),
            // No row is as old as a setting to the last digit.
            1 => select(vec![1.005, 5.005, 20.005]).prop_map(Keep::History),
        ]
    }

    proptest! {
        /// A read of a range gives every row there the history or a hold
        /// keeps, each once: the rows of the setting and the headroom before
        /// the newest, and of the same span before the newest when the first
        /// page that holds it began to. A window, an export and a count past
        /// the limit read the same rows, and a read once gathered gives what
        /// it gathered, whatever the history dropped since. The memory
        /// message says where the rows begin and how long they and the held
        /// last, and every page is told it, and the config, as a hold or the
        /// setting changes.
        #[test]
        fn a_read_gives_each_row_kept_or_held_once(
            steps in prop::collection::vec((keep(), [0.0..1.0f64, 0.0..1.0f64]), 1..16),
        ) {
            let mut hub = Hub::new();
            let mut parser = parser_at(100);
            let (mut live, mut held): (Range<u32>, Option<Range<u32>>) = (0..0, None);
            let (mut setting, mut holders) = (RAW_SECONDS, BTreeSet::new());
            let mut before: Option<(Gathered, Vec<f64>)> = None;
            for (step, [a, b]) in steps {
                let mut told = true;
                match step {
                    Keep::Rows(n) => {
                        for batch in numbered(&mut parser, live.end, n) {
                            hub.ingest(&batch);
                        }
                        live.end += n;
                        told = false;
                    }
                    Keep::Hold(page, on) => {
                        hub.hold(page, on);
                        let changed = if on { holders.insert(page) } else { holders.remove(&page) };
                        told = changed && holders.len() == usize::from(on);
                        if told {
                            held = on.then(|| live.clone());
                        }
                    }
                    Keep::History(seconds) => {
                        hub.set_history(seconds, RAW_BYTES);
                        setting = seconds;
                    }
                }
                let most = ((setting + HISTORY_HEADROOM) * 100.0) as u32 + 1;
                for rows in [Some(&mut live), held.as_mut()].into_iter().flatten() {
                    rows.start = rows.start.max(rows.end.saturating_sub(most));
                }
                if let Some((gathered, rows)) = before.take() {
                    prop_assert_eq!(gathered.rows(usize::MAX).y, rows);
                }
                let memory = hub.memory();
                if told {
                    let newest = hub.board.join().newest;
                    prop_assert!(newest.contains(&memory) && newest.contains(&hub.config()));
                }
                let at = |x: f64| x * (f64::from(live.end) / 100.0 + 2.0) - 1.0;
                let (t0, t1) = (at(a.min(b)), at(a.max(b)));
                let Some(gathered) = hub.gather(0, t0, t1) else {
                    prop_assert_eq!(live.end, 0);
                    continue;
                };

                // At 100 Hz, row n stands at (n + 1) / 100 s.
                let time = |n: u32| f64::from(n + 1) / 100.0;
                let near = |a: f64, b: f64| (a - b).abs() < 1e-6;
                let mut only_held = held.clone().unwrap_or_default();
                only_held.end = only_held.end.min(live.start);
                let kept: Vec<u32> = only_held.clone().chain(live.clone()).collect();
                let want: Vec<f64> = (kept.iter())
                    .filter(|&&n| (t0..=t1).contains(&time(n)))
                    .map(|&n| f64::from(n))
                    .collect();
                let rows = gathered.rows(want.len());
                prop_assert_eq!((rows.count, &rows.y), (want.len(), &want));
                prop_assert!(rows.x.iter().zip(&want).all(|(x, n)| near(*x, time(*n as u32))));
                let oldest = time(kept[0]);
                let missing = if oldest - t0 > 0.015 { oldest - t0 } else { 0.0 };
                prop_assert!(near(rows.oldest.unwrap(), oldest) && near(rows.missing, missing));
                prop_assert_eq!(hub.gather(0, oldest - 0.012, t1).unwrap().missing, 0.0);
                if let Some(limit) = want.len().checked_sub(1) {
                    let over = hub.gather(0, t0, t1).unwrap().rows(limit);
                    prop_assert_eq!((over.count, over.x.len(), over.y.len()), (want.len(), 0, 0));
                }
                let window = hub.window(0, t0, t1, want.len()).unwrap().window();
                let shown: Vec<f64> = window.chunks.into_iter().flat_map(|chunk| chunk.y).collect();
                prop_assert_eq!((window.ratio, &shown), (1, &want));
                prop_assert!(hub.window(1, t0, t1, 100).is_none());
                // The id of no trace is passed over.
                let export = hub.export(&[0, 99], t0, t1);
                prop_assert_eq!(export.len(), 1);
                prop_assert_eq!((&*export[0].name, &*export[0].units), ("field.x", "nT"));
                prop_assert_eq!((export[0].unix, export[0].rows()), (true, want.len()));

                let memory = serde_json::to_value(memory).unwrap();
                let lasts = |rows: &Range<u32>| f64::from(rows.end - rows.start - 1) / 100.0;
                let said = |value: &Value| value.as_f64().unwrap();
                prop_assert!(near(said(&memory["oldest"]["0"]), oldest));
                prop_assert_eq!(said(&memory["max_age"]), setting);
                prop_assert!(near(said(&memory["seconds"]), lasts(&live).min(setting)));
                prop_assert_eq!(memory["held"].is_object(), held.is_some());
                if let Some(held) = held.as_ref().filter(|held| !held.is_empty()) {
                    prop_assert!(near(said(&memory["held"]["seconds"]), lasts(held).min(setting)));
                    let bytes = said(&memory["held"]["bytes"]);
                    prop_assert!(bytes == 0.0 || !only_held.is_empty());
                }
                before = hub.gather(0, t0, t1).map(|gathered| (gathered, want));
            }
        }
    }

    /// A plot paused keeps the whole setting while the live history and a
    /// paused one fit the budget, and else for as long as the room the live
    /// history leaves holds the rows it drops, whose bytes are then the held
    /// history's. Nothing streaming, it says none.
    #[test]
    fn a_page_is_told_what_a_plot_paused_keeps() {
        let paused = |hub: &Hub| match hub.memory() {
            Message::Memory { paused, rate, .. } => paused.map(|p| (p, rate)),
            _ => unreachable!(),
        };
        let mut hub = Hub::new();
        assert_eq!(paused(&hub), None);
        hub.set_history(10.0, RAW_BYTES);
        let mut parser = parser_at(100);
        for batch in numbered(&mut parser, 0, 300) {
            hub.ingest(&batch);
        }
        let (all, rate) = paused(&hub).unwrap();
        assert_eq!(
            (all.steady, all.need, all.keeps),
            (10.0 * rate, 20.0 * rate, 10.0)
        );
        assert!(!all.memory_binds);
        hub.set_history(10.0, (15.0 * rate) as usize);
        let (some, _) = paused(&hub).unwrap();
        assert!((some.steady + rate * some.keeps - (15.0 * rate).floor()).abs() < 1e-6);
        assert!(!some.memory_binds);
        hub.hold(7, true);
        for batch in numbered(&mut parser, 300, 3000) {
            hub.ingest(&batch);
        }
        assert!(matches!(hub.memory(), Message::Memory { held: Some(held), .. } if held.bytes > 0));
        hub.set_history(10.0, (5.0 * rate) as usize);
        let (none, _) = paused(&hub).unwrap();
        assert_eq!((none.keeps, none.memory_binds), (0.0, true));
    }

    /// A change of a stream's rate sends its trace again with the new rate,
    /// once, and the hub keeps it. The trace's spectrum is estimated at the
    /// new rate, and the trace is sent again from the level the new rate and
    /// the setting name, after a clear.
    #[test]
    fn a_trace_follows_its_streams_rate() {
        let mut hub = Hub::new();
        hub.set_points_per_second(10.0);
        let mut parser = parser_at(100);
        for batch in numbered(&mut parser, 0, 100) {
            hub.ingest(&batch);
        }
        hub.flush();
        assert_eq!(hub.traces[0].base, base_for(100.0, 10.0));
        let mut ear = Ear::of(&hub.board);
        let route = DeviceRoute::root();
        let record = Packet::metadata(segment_at(0, 50), data::MetadataFlags::UPDATE, route);
        parser.push_packet(&record.unwrap()).unwrap();
        for batch in valued(&mut parser, 50, 200, 100, |i| i as f32) {
            hub.ingest(&batch);
        }
        hub.flush();
        hub.flush();
        let heard = ear.heard(&["trace", "clear"]);
        let rates: Vec<&Value> = heard.iter().map(|told| &told["trace"]["rate"]).collect();
        assert_eq!(rates, [&json!(50.0), &Value::Null], "a trace, then a clear");
        assert_eq!(hub.traces[0].base, base_for(50.0, 10.0));
        // A new setting is in effect, and told, as the call returns.
        hub.set_points_per_second(25.0);
        let config = &ear.heard(&["clear", "config"])[1];
        assert_eq!((&config["pps"], hub.traces[0].base), (&json!(25.0), 1));

        let Hub {
            traces, history, ..
        } = &mut hub;
        let estimate = traces[0].spectrum.catch_up(history.buffer());
        let estimate = estimate.as_ref().expect("the rows since the change");
        assert_eq!(estimate.sampling_hz, 50.0);
        assert!(
            estimate.points.iter().all(|(hz, _)| *hz < 25.0),
            "every bin is below the new rate's Nyquist"
        );
    }

    /// Where rows are lost before the hub holds them.
    #[derive(Clone, Copy, Debug)]
    enum Place {
        Skipped,
        Proxy,
        Hub,
        Link,
    }

    impl Place {
        /// Has the rows missing before what `parser`, told of `streams`
        /// streams, is pushed next be lost here.
        fn lose(self, parser: &mut PacketParser, streams: u8) {
            let told = match self {
                Place::Skipped => Vec::new(),
                Place::Proxy => (1..=streams).map(|id| Packet::dropped(id, 1)).collect(),
                Place::Hub => return parser.note_dropped_packets(),
                Place::Link => vec![Packet::link(LinkStatus::SensorDisconnected)],
            };
            for packet in told {
                let packet = packet.with_route(DeviceRoute::root());
                parser.push_packet(&packet).unwrap();
            }
            if let Place::Link = self {
                describe(parser, 1, streams);
            }
        }
    }

    proptest! {
        /// The pages are told the rows lost in each place, summed over the
        /// streams of one name, whether or not the hub still holds a run of
        /// each. What was lost since the last count is a line of the log for
        /// each place but the link, whose drop is a line of its own. A line
        /// carries the time of the newest sample the hub took of the device.
        #[test]
        fn the_pages_are_told_what_a_device_lost_and_where(
            steps in prop::collection::vec((
                select(vec![Place::Skipped, Place::Proxy, Place::Hub, Place::Link]),
                [1u32..20, 1u32..20],
                prop::option::of(1u8..3),
                any::<bool>(),
            ), 1..12),
        ) {
            let root = DeviceRoute::root();
            let mut hub = Hub::new();
            let mut ear = Ear::of(&hub.board);
            let mut parser = PacketParser::new(false);
            describe(&mut parser, 1, 2);
            let (mut next, mut newest) = ([0; 2], f64::NAN);
            let (mut lost, mut logged) = ([0; 4], [0; 4]);
            // The first rows of each stream follow no row, so none are lost.
            let first = (Place::Skipped, [0, 0], None, true);
            for (place, rows, forgotten, count) in std::iter::once(first).chain(steps) {
                place.lose(&mut parser, 2);
                for (stream, n) in rows.into_iter().enumerate() {
                    lost[place as usize] += n;
                    let first = next[stream] + n;
                    next[stream] = first + 10;
                    let samples = Packet::samples(stream as u8 + 1, 0, first, &[0; 4 * 10], root);
                    parser.push_packet(&samples.unwrap()).unwrap();
                    for batch in std::iter::from_fn(|| parser.pop_batch()) {
                        newest = *batch.timestamps().last().unwrap();
                        hub.ingest(&batch);
                    }
                }
                if !count {
                    continue;
                }
                hub.losses.count(hub.history.buffer());
                if let Some(stream) = forgotten {
                    hub.history.forget(&StreamKey::new(root, StreamId::new(stream)));
                }
                hub.losses.count(hub.history.buffer());
                let told: Vec<Value> = (hub.board.join().newest.iter())
                    .filter(|message| matches!(message, Message::Loss { .. }))
                    .map(|message| serde_json::to_value(message).unwrap())
                    .collect();
                let [skipped, proxy, by_hub, link] = lost;
                let field = json!({"rate": 100.0, "skipped": skipped, "link": link, "proxy": proxy, "hub": by_hub});
                let whole = json!({"type": "loss", "route": "/", "link": {"times": 0, "seconds": 0.0}, "streams": {"field": field}});
                prop_assert_eq!(told, vec![whole; usize::from(lost != [0; 4])]);
                let lines: Vec<Value> = (["skipped", "proxy", "hub"].iter().zip(lost).zip(logged))
                    .filter(|((_, now), before)| now > before)
                    .map(|((cause, now), before)| json!({"cause": cause, "stream": "field", "samples": now - before}))
                    .collect();
                logged = lost;
                let heard = ear.heard(&["log"]);
                prop_assert_eq!(heard.iter().map(|line| line["loss"].clone()).collect::<Vec<_>>(), lines);
                for line in heard {
                    prop_assert!((line["time"].as_f64().unwrap() - newest).abs() < 1e-9);
                    prop_assert_eq!((&line["level"], &line["route"]), (&json!("warn"), &json!("/")));
                }
            }
        }
    }

    /// A layout served in this process, which drops no sample, behind a
    /// proxy of the test's own, and a hub over a connection to it.
    pub(crate) struct Fed {
        /// The URL the proxy opens the device at.
        url: String,
        config: Config,
        pub(crate) served: Option<Served>,
        proxy: twinleaf::proxy::Proxy,
        pub(crate) connection: Connection,
        pub(crate) live: Arc<Live>,
    }

    impl Drop for Fed {
        fn drop(&mut self) {
            self.served = None;
            self.live.retire();
            self.proxy.shutdown();
        }
    }

    impl Fed {
        const RATE: f64 = 5000.0;

        /// The device that streams 5000 rows a second, served on `listen`.
        fn over(listen: Listen) -> Fed {
            let config = Config {
                samplerate: Fed::RATE as u32,
                ..Config::default()
            };
            Fed::serving(config, listen, None)
        }

        /// `config`'s layout served on `listen`, its hub looking firmware up
        /// in `catalog`, or in the one the environment names.
        pub(crate) fn serving(config: Config, listen: Listen, catalog: Option<Catalog>) -> Fed {
            let config = Config {
                no_drop: true,
                ..config
            };
            let (served, proxy) = twinleaf::proxy::Proxy::serving(config.clone(), listen).unwrap();
            let url = served.url.clone();
            let connection = Connection::open(&proxy.endpoint()).unwrap();
            let runtime = tokio::runtime::Handle::current();
            let live = match catalog {
                Some(catalog) => Live::with_catalog(connection.clone(), None, &runtime, catalog),
                None => Live::over(connection.clone(), None, &runtime),
            };
            Fed {
                url,
                config,
                served: Some(served),
                proxy,
                connection,
                live: Arc::new(live.unwrap()),
            }
        }
    }

    /// A hub held up for longer than its connection's queue lasts counts
    /// every row the queue dropped, and tells the pages. The queue holds
    /// 1024 batches, under a second of the device's. So of the rows the
    /// stream's time spans, each is in the history or counted lost, and the
    /// hub's count, which its `loss` message says, is what the queue
    /// dropped. The hub is held up again if the device's link was down
    /// meanwhile, as on a busy machine, and the queue did not fill.
    #[tokio::test]
    async fn a_hub_held_up_counts_every_row_its_queue_dropped() {
        let fed = Fed::over(Listen::Process);
        let stream = StreamKey::new(DeviceRoute::root(), StreamId::new(1));
        let mut ear = Ear::join(&fed.live).await;
        // The stream flows before the hub is held up.
        let flows = |memory: &Value| memory["seconds"].as_f64() > Some(0.0);
        ear.next("memory", flows).await;
        let dropped = |loss: &Value| loss["streams"]["sine"]["hub"].as_u64() > Some(0);
        let mut told = None;
        for _ in 0..5 {
            fed.live
                .tell("held up", |_| std::thread::sleep(Duration::from_secs(3)));
            told = ear.within(Duration::from_secs(6), "loss", dropped).await;
            if told.is_some() {
                break;
            }
        }
        assert!(told.is_some(), "the queue held 3 s of batches");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let read = move |hub: &mut Hub| {
            let run = hub.history.run(&stream).unwrap();
            let losses = run.boundaries().filter_map(|gap| gap.boundary.loss.clone());
            let (lost, dropped) = losses.fold((0, 0), |(lost, dropped), loss| {
                (lost + loss.samples, dropped + loss.dropped_samples)
            });
            let rows = run.retained_rows();
            let span = run.last_timestamp().unwrap() - run.first_timestamp().unwrap();
            (rows.end - rows.start, span, lost, dropped)
        };
        let (rows, span, lost, dropped) = fed.live.ask("read", read).await.unwrap();
        assert_eq!(rows + lost, (span * Fed::RATE).round() as u64 + 1);
        // The hub tells each count as it counts, and the queue may drop in
        // several bouts, so the pages hear the whole count last.
        let whole = |loss: &Value| loss["streams"]["sine"]["hub"] == dropped;
        Ear::join(&fed.live).await.next("loss", whole).await;
    }

    /// A page that fell further behind than the channel of changes holds
    /// is sent a snapshot in place of the changes it missed, which says how
    /// many they were, and hears every change after the snapshot.
    #[tokio::test]
    async fn a_page_that_fell_behind_is_sent_a_snapshot_that_says_how_far() {
        let fed = Fed::over(Listen::Process);
        let (_, mut changes) = fed.live.snapshot(0).await.unwrap();
        let sent = 3000;
        let flood = move |hub: &mut Hub| (0..sent).for_each(|_| hub.board.say(Message::Clear));
        fed.live.ask("flood", flood).await.unwrap();
        let heard = changes.recv().await;
        let Err(broadcast::error::RecvError::Lagged(behind)) = heard else {
            panic!("the page kept up: {heard:?}");
        };
        assert!(behind >= sent - 1024, "{behind}");
        let frames = fed.live.frames_for(heard, &mut changes).await.unwrap();
        let hub = read(&frames[0]).unwrap();
        assert_eq!(hub["type"], "hub", "a snapshot starts with its hub");
        assert_eq!(hub["behind"], behind);

        // The next change is the one after the snapshot's last, and goes as
        // it is.
        let kept = changes.recv().await;
        let seq = match &**kept.as_ref().unwrap() {
            Frame::Text(_) => read(kept.as_ref().unwrap()).unwrap()["seq"].as_u64(),
            Frame::Binary(bytes) => Some(u64::from_le_bytes(bytes[8..16].try_into().unwrap())),
        };
        assert_eq!(seq, hub["seq"].as_u64().map(|seq| seq + 1));
        let one = fed.live.frames_for(kept.clone(), &mut changes).await;
        assert_eq!(one, Some(vec![kept.unwrap()]));
    }

    /// A log packet of a device is a line every page hears, said by the
    /// device at its route, with a time on its samples' clock, and the
    /// snapshot of a page that connects later holds it, with the proxy's
    /// line that names the device.
    #[tokio::test]
    async fn a_devices_log_packet_is_a_line_the_pages_hear_and_a_snapshot_holds() {
        let fed = Fed::over(Listen::Process);
        let has = |line: &Value, words: &str| line["text"].as_str().unwrap().contains(words);
        let lucky = |line: &Value| line["source"] == "device" && has(line, "lucky number");
        let line = Ear::join(&fed.live).await.next("log", lucky).await;
        assert_eq!((&line["route"], line.get("loss")), (&json!("/"), None));
        let level = line["level"].as_str().unwrap();
        assert!(["error", "warn", "info"].contains(&level), "{level}");
        let trace = fed.live.ask("newest", |hub| {
            let run = hub.history.run(&hub.traces[0].key.stream_key());
            run.and_then(Run::last_timestamp)
        });
        let newest = trace.await.unwrap().expect("the stream has rows");
        let time = line["time"].as_f64().unwrap();
        assert!(time <= newest && newest - time < 60.0, "{time} {newest}");

        let mut later = Ear::join(&fed.live).await;
        let named = later.next("log", |line| has(line, "Found ")).await;
        assert_eq!(named["route"], "/");
        assert_eq!(named["part"], "hub");
        let held = later.next("log", |held| held["n"] == line["n"]).await;
        assert_eq!(held["text"], line["text"]);
        assert!(held.get("seq").is_none(), "a snapshot's line has no number");
    }

    /// A device whose link drops is one line of the log, which carries why
    /// the proxy lost it and the address of its link, and one drop of the
    /// device's count, whose outage grows. Its return is one line, which
    /// carries the address and how long the link was down. As the hub's
    /// connection to the proxy ends, the device is lost once more.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_link_that_drops_is_told_with_why_where_and_how_long() {
        let mut fed = Fed::over(Listen::Udp((Ipv4Addr::LOCALHOST, 0).into()));
        let mut ear = Ear::join(&fed.live).await;
        let alive = |device: &Value| device["presence"] == "alive";
        ear.next("device", alive).await;
        let url = fed.url.clone();
        let of_link = |line: &Value| line["loss"]["cause"] == "link";
        let lost = |why: &str| json!({"cause": "link", "seconds": null, "why": why, "url": url});
        fed.served = None;
        let down = ear.next("log", of_link).await;
        assert_eq!(down["loss"], lost("disconnected"));
        assert_eq!(down["route"], "/");
        assert_eq!(down["part"], "hub");
        assert_eq!(down["level"], "error");
        let first = ear.next("loss", |_| true).await;
        let later = ear.next("loss", |_| true).await;
        assert_eq!(first["link"]["times"], 1);
        assert_eq!(later["link"]["times"], 1);
        assert!(later["link"]["seconds"].as_f64() > first["link"]["seconds"].as_f64());

        // The device answers again at the same address.
        let port = url.rsplit(':').next().unwrap().parse().unwrap();
        let udp = Listen::Udp((Ipv4Addr::LOCALHOST, port).into());
        fed.served = Some(Served::new(fed.config.clone(), udp, Arc::new(())).unwrap());
        let back = ear.next("log", of_link).await;
        assert_eq!(back["level"], "info");
        assert_eq!(back["loss"]["url"], json!(url));
        assert!(back["loss"]["seconds"].as_f64() > Some(0.0), "{back}");
        assert!(back["loss"].get("why").is_none());

        // The hub's tasks go on while the stop blocks this thread. The hub
        // ends with its connection, and its log, which outlives it, sends
        // the line.
        tokio::task::block_in_place(|| fed.proxy.shutdown());
        let ended = ear.next("log", of_link).await;
        assert_eq!(ended["level"], "error");
        assert_eq!(ended["loss"], lost("proxy_lost"));
    }

    #[test]
    fn lost_samples_lift_the_pen() {
        let mut hub = Hub::new();
        let (mut page, mut changes) = (Heard::default(), hub.board.join().changes);
        let mut parser = parser_at(100);
        for first in [0, 1000] {
            for batch in numbered(&mut parser, first, 500) {
                hub.ingest(&batch);
            }
            hub.flush();
        }
        page.hear(&mut changes);
        let breaks: Vec<bool> = page.parts(0).iter().map(|part| part.0).collect();
        assert_eq!(breaks, [false, true]);
    }

    /// A trace is sent first at the pyramid level nearest its rate over the
    /// setting by their ratio, and at every row when it is slower.
    #[test]
    fn a_trace_is_sent_at_the_level_nearest_the_setting() {
        assert_eq!(base_for(32.0, 500.0), 0);
        assert_eq!(base_for(500.0, 500.0), 0);
        assert_eq!(base_for(1000.0, 500.0), 1);
        assert_eq!(base_for(1000.0, 125.0), 3);
        // Between windows of 4 and 8 rows, the middle by ratio is 4√2, or
        // 5.657 rows.
        assert_eq!(base_for(560.0, 100.0), 2);
        assert_eq!(base_for(570.0, 100.0), 3);
    }

    /// A span's spectrum is of its rows after the last break, at their rate,
    /// though the span starts at another.
    #[test]
    fn a_span_s_spectrum_takes_the_rate_of_its_rows() {
        let mut parser = parser_at(100);
        let mut batches = valued(&mut parser, 100, 0, 1000, |_| 0.0);
        // Segment 1 at 200 Hz, a tone of 25 Hz.
        let tone = |i: u32| (std::f32::consts::TAU * (i % 8) as f32 / 8.0).sin();
        batches.extend(valued(&mut parser, 200, (1 << 24) / 200 * 200, 4000, tone));
        let column = MergedColumn {
            name: "x".into(),
            units: "nT".into(),
            unix: false,
            column: ColumnId::new(0),
            batches,
        };
        let (spectrum, covered) = spectrum_of_rows(&column);
        assert_eq!(covered.unwrap().rows, 4000);
        let points = spectrum.unwrap().points;
        let peak = points.iter().max_by(|a, b| a.1.total_cmp(&b.1)).unwrap();
        assert!((peak.0 - 25.0).abs() < 1.0, "the peak is at {} Hz", peak.0);
    }

    #[test]
    fn only_a_spectrum_some_page_shows_is_sent() {
        let mut hub = Hub::new();
        for batch in numbered(&mut parser_at(100), 0, 2000) {
            hub.ingest(&batch);
        }
        let mut changes = hub.board.join().changes;
        let mut sent = |shown: &[u16]| {
            hub.show_spectra(7, shown.iter().copied().collect());
            hub.spectra();
            changes.try_recv().ok()
        };
        assert_eq!(sent(&[]), None, "no page shows it");
        let Some(Frame::Binary(frame)) = sent(&[0]).as_deref().cloned() else {
            panic!("a spectrum is binary")
        };
        assert_eq!((frame[0], frame[16], frame[24]), (2, 1, 0));
        assert_eq!(sent(&[]), None, "the page went");
    }

    /// One step of a hub's life as the law of the levels sent takes it.
    #[derive(Clone, Debug)]
    enum Step {
        /// Rows of the current run.
        Ingest(u32),
        /// Rows the device lost, then rows of the current run.
        Lose(u32, u32),
        /// Rows of a new session of the device, so of a new run, whose
        /// times go on past the last run's.
        RunOn(u32),
        /// Rows of a new session of the device, whose times start over.
        RunOver(u32),
        Flush,
        /// A page pauses, or lets its pause go.
        Hold,
        /// A paused view reads a window of the trace.
        Window,
        /// A page joins.
        Join,
        /// A new points a second setting.
        Setting(f64),
        /// A new History setting of these seconds, short enough for the
        /// buffer to drop rows and the levels blocks.
        History(f64),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            3 => (1u32..2000).prop_map(Step::Ingest),
            1 => (1u32..300, 1u32..2000).prop_map(|(lost, n)| Step::Lose(lost, n)),
            1 => (1u32..2000).prop_map(Step::RunOn),
            1 => (1u32..2000).prop_map(Step::RunOver),
            3 => Just(Step::Flush),
            1 => Just(Step::Hold),
            1 => Just(Step::Window),
            1 => Just(Step::Join),
            1 => select(vec![10.0, 50.0, 100.0, 250.0, 500.0, 2000.0]).prop_map(Step::Setting),
            1 => select(vec![2.0, 10.0, 600.0]).prop_map(Step::History),
        ]
    }

    /// What a page holds of trace 0, the chunks of each level it has been
    /// sent since the last `clear`, in order.
    #[derive(Default)]
    struct Heard {
        levels: BTreeMap<u8, Vec<Chunk>>,
    }

    impl Heard {
        /// Takes `frame`, and says whether it is a `clear`.
        fn take(&mut self, frame: &Frame) -> bool {
            if let Frame::Binary(bytes) = frame {
                for chunk in decode(bytes).into_iter().filter(|c| c.id == 0) {
                    self.levels.entry(chunk.level).or_default().push(chunk);
                }
            }
            let clear = read(frame).is_some_and(|message| message["type"] == "clear");
            if clear {
                self.levels.clear();
            }
            clear
        }

        /// Takes every frame waiting on `rx`, and says whether a `clear`
        /// was among them.
        fn hear(&mut self, rx: &mut broadcast::Receiver<Arc<Frame>>) -> bool {
            std::iter::from_fn(|| rx.try_recv().ok())
                .fold(false, |cleared, frame| cleared | self.take(&frame))
        }

        /// Checks that the times of what page `page` holds of each level
        /// never go back, which a page's points, held in time order, need.
        fn in_time_order(&self, page: usize) -> Result<(), TestCaseError> {
            for (level, chunks) in &self.levels {
                let times: Vec<f64> = (chunks.iter())
                    .flat_map(|chunk| chunk.points.iter().map(|point| point.0))
                    .collect();
                prop_assert!(
                    times.windows(2).all(|pair| pair[0] <= pair[1]),
                    "page {} level {}: its times go back",
                    page,
                    level
                );
            }
            Ok(())
        }

        /// The points of page level `j`, cut into parts at each chunk marked
        /// as after a break, in order.
        fn parts(&self, j: usize) -> Vec<(bool, Vec<(f64, f32)>)> {
            let chunks = self.levels.get(&(j as u8)).map_or(&[][..], Vec::as_slice);
            let mut parts: Vec<(bool, Vec<(f64, f32)>)> = Vec::new();
            for chunk in chunks {
                match parts.last_mut() {
                    Some((_, part)) if !chunk.brk => part.extend_from_slice(&chunk.points),
                    _ => parts.push((chunk.brk, chunk.points.clone())),
                }
            }
            parts
        }

        /// Checks the law for page `page` against `model`, after the hub's
        /// last flush. `joined` says where the page began to hear the
        /// levels, or `None` for the page there from the start.
        ///
        /// Each part is consecutive points of one model run at the level,
        /// the parts in the order of the runs and of the points, no point
        /// in two. A model point may be absent in three places. It may be
        /// older than a page keeps of the level at the first moment the hub
        /// had it to send. It may be of a run no flush read it from before
        /// a later run started. It may be one the level dropped unread,
        /// where a break is marked. Before its first part a page that
        /// joined may lack any point, and its first part begins no earlier
        /// than the oldest point a page then kept. The last part ends at
        /// the last point the current run has emitted. Between two parts
        /// lies a later run, a point missing or a gap of the run.
        fn check(
            &self,
            hub: &Hub,
            model: &Model,
            joined: Option<&Joined>,
            page: usize,
        ) -> Result<(), TestCaseError> {
            let trace = &hub.traces[0];
            let levels = hub.history.levels(&trace.key).unwrap();
            let runs = model.fed.output();
            // The moments the hub had points to send this page, in order,
            // the first run it may have been sent points of, and the moment
            // its snapshot was of.
            let mut moments: Vec<Moment> = Vec::new();
            let (first_run, snapshot) = match joined {
                None => (0, None),
                Some(joined) => {
                    let sent = joined.sent.as_ref().filter(|sent| sent.run == joined.run);
                    // A snapshot drops nothing.
                    let snapshot = sent.map(|sent| Moment {
                        kept: joined.kept.clone(),
                        oldest: f64::NEG_INFINITY,
                        ..sent.clone()
                    });
                    moments.extend(snapshot.clone());
                    (joined.run, snapshot)
                }
            };
            let flushed = joined.map_or(0, |joined| joined.flushes);
            moments.extend(model.flushes[flushed..].iter().cloned());
            for j in 0..LEVELS {
                let parts = self.parts(j);
                if trace.level(levels, j).is_none() {
                    prop_assert!(parts.is_empty(), "page {} level {} past the last", page, j);
                    continue;
                }
                let k = trace.base + LEVEL_STEP * j;
                // Each run's points at level k, how many it had emitted at
                // each moment of it, and the sum of the points before each
                // that the law does not let be absent.
                let mut seqs = Vec::new();
                let mut counts = vec![0; moments.len()];
                let mut bad: Vec<Vec<usize>> = Vec::new();
                let mut unbroken: Vec<Vec<usize>> = Vec::new();
                for (r, rows) in runs.iter().enumerate() {
                    let of_run: Vec<usize> = (0..moments.len())
                        .filter(|&m| moments[m].run == r)
                        .collect();
                    let cuts: Vec<usize> = of_run.iter().map(|&m| moments[m].rows).collect();
                    let (seq, emitted) = emitted(rows, k, &cuts);
                    for (&m, count) in of_run.iter().zip(emitted) {
                        counts[m] = count;
                    }
                    let (mut sum, mut sum_unbroken) = (vec![0], vec![0]);
                    for (i, point) in seq.iter().enumerate() {
                        let moment = of_run.iter().find(|&&m| counts[m] > i);
                        let older = moment
                            .is_some_and(|&m| point.0 < seq[counts[m] - 1].0 - moments[m].kept[j]);
                        // A run's points no flush read go with it once a
                        // later run starts.
                        let unflushed = moment.is_none() && r + 1 < runs.len();
                        // The level dropped the point's block unread, by
                        // time in the flush's catch up but for its newest
                        // full block, or by count at a fine level.
                        let dropped = moment.is_some_and(|&m| {
                            let (block, sealed) = (i / BLOCK, counts[m].saturating_sub(1) / BLOCK);
                            let by_time = block + 1 < sealed
                                && seq[(block + 1) * BLOCK - 1].0 < moments[m].oldest;
                            by_time || (k < FINE_LEVELS && block + KEPT_BLOCKS < sealed)
                        });
                        let free = (joined.is_some() && r < first_run) || older || unflushed;
                        sum_unbroken.push(sum_unbroken[i] + usize::from(!free));
                        sum.push(sum[i] + usize::from(!free && !dropped));
                    }
                    seqs.push(seq);
                    bad.push(sum);
                    unbroken.push(sum_unbroken);
                }
                // How many points of run r from `from` to `to` the law does
                // not let be absent, after a break and with none.
                let absent = |r: usize, from: usize, to: usize| bad[r][to] - bad[r][from];
                let absent_unbroken =
                    |r: usize, from: usize, to: usize| unbroken[r][to] - unbroken[r][from];
                let whole = |r: usize| absent(r, 0, seqs[r].len());
                let whole_unbroken = |r: usize| absent_unbroken(r, 0, seqs[r].len());
                // Whether a gap of a run, rows lost, lies between two times.
                let gap = |a: f64, b: f64| model.gaps.iter().any(|&gap| a < gap && gap <= b);
                let oldest = snapshot.as_ref().and_then(|_| {
                    let count = counts[0];
                    (count > 0).then(|| seqs[first_run][count - 1].0 - moments[0].kept[j])
                });
                // A part, which follows a break, may follow the place (r, e),
                // the end of the part before it, at (r2, s2) when every point
                // between is one the law lets be absent, and the law gives
                // the break a reason, a later run, points missing or a gap.
                let follows = |(r, e): (usize, usize), (r2, s2): (usize, usize)| match r2 == r {
                    true => {
                        s2 >= e
                            && absent(r, e, s2) == 0
                            && (s2 > e || gap(seqs[r][e - 1].0, seqs[r][s2].0))
                    }
                    false => {
                        r2 > r
                            && absent(r, e, seqs[r].len()) == 0
                            && (r + 1..r2).all(|r| whole(r) == 0)
                            && absent(r2, 0, s2) == 0
                    }
                };
                let broken = parts.first().is_some_and(|(brk, _)| *brk);
                let begins = |(r, s): (usize, usize)| match (joined, broken) {
                    (None, true) => (0..r).all(|r| whole(r) == 0) && absent(r, 0, s) == 0,
                    (None, false) => {
                        (0..r).all(|r| whole_unbroken(r) == 0) && absent_unbroken(r, 0, s) == 0
                    }
                    (Some(_), _) => {
                        r > first_run
                            || (r == first_run
                                && oldest.is_none_or(|oldest| seqs[r][s].0 >= oldest))
                    }
                };
                let last = runs.len() - 1;
                let ends = |(r, e): (usize, usize)| {
                    absent_unbroken(r, e, seqs[r].len()) == 0
                        && (r + 1..runs.len()).all(|r| whole_unbroken(r) == 0)
                        && (seqs[last].is_empty() || (r, e) == (last, seqs[last].len()))
                };
                // The ends of the parts so far at every place the law lets
                // them stand.
                let mut reached: Vec<(usize, usize)> = Vec::new();
                for (q, (_, part)) in parts.iter().enumerate() {
                    let places = (0..seqs.len()).filter_map(|r| {
                        let s = seqs[r].partition_point(|point| point.0 < part[0].0);
                        (seqs[r].get(s..s + part.len()) == Some(&part[..])).then_some((r, s))
                    });
                    reached = places
                        .filter(|&place| match q {
                            0 => begins(place),
                            _ => reached.iter().any(|&end| follows(end, place)),
                        })
                        .map(|(r, s)| (r, s + part.len()))
                        .collect();
                    prop_assert!(
                        !reached.is_empty(),
                        "page {} level {}: part {} of {}, {} points from {} to {}, stands nowhere the law allows; the runs hold {:?} points",
                        page, j, q, parts.len(), part.len(), part[0].0, part[part.len() - 1].0,
                        seqs.iter().map(Vec::len).collect::<Vec<_>>()
                    );
                }
                let ended = match parts.is_empty() {
                    true => match joined {
                        None => ends((0, 0)),
                        Some(_) => {
                            (first_run + 1..runs.len()).all(|r| whole_unbroken(r) == 0)
                                && seqs[last].is_empty()
                        }
                    },
                    false => reached.iter().any(|&end| ends(end)),
                };
                prop_assert!(
                    ended,
                    "page {} level {}: the {} parts end at {:?}, short of the points the law sends; the runs hold {:?} points",
                    page, j, parts.len(), reached,
                    seqs.iter().map(Vec::len).collect::<Vec<_>>()
                );
            }
            Ok(())
        }
    }

    /// The points in a full block of a pyramid's level, the levels of
    /// windows under 128 rows, which keep their newest blocks only, and how
    /// many full blocks those keep.
    const BLOCK: usize = 1024;
    const FINE_LEVELS: usize = 7;
    const KEPT_BLOCKS: usize = 64;

    /// The rows the history has fed a column's pyramid, a list for each
    /// time the pyramid started over, oldest first.
    #[derive(Default)]
    struct Taken(Vec<Vec<(f64, f64)>>);

    impl ColumnOp for Taken {
        type Output = Vec<Vec<(f64, f64)>>;

        fn continuity(&self) -> Continuity {
            Continuity::Monotonic
        }

        fn reset(&mut self) {
            self.0.push(Vec::new());
        }

        fn update_batch(&mut self, times: &[f64], values: &ColumnArray) {
            let run = self.0.last_mut().expect("a reset before the first rows");
            run.extend(times.iter().copied().zip(values.to_f64().iter().copied()));
        }

        fn output(&self) -> &Self::Output {
            &self.0
        }
    }

    /// A moment the hub took the points of trace 0 as sent, a flush or a
    /// setting change: the model run, the rows of it fed by then, and the
    /// seconds a page then kept each level.
    #[derive(Clone, Debug)]
    struct Moment {
        run: usize,
        rows: usize,
        kept: Vec<f64>,
        /// The time of the buffer's oldest row, before which a flush's
        /// catch up drops the levels' blocks.
        oldest: f64,
    }

    /// Where a page began to hear the levels, as it joined or was last
    /// cleared: the model run then, the moment the hub last took the points
    /// as sent, the seconds a page then kept each level, and how many
    /// flushes came before.
    #[derive(Debug)]
    struct Joined {
        run: usize,
        sent: Option<Moment>,
        kept: Vec<f64>,
        flushes: usize,
    }

    /// The test's own model of trace 0, which reads the hub's buffer and
    /// not its pyramid. A processor of its own over the buffer, caught up
    /// whenever the history catches up, is fed the rows the pyramid is fed,
    /// and starts a run of its own wherever the pyramid starts over.
    struct Model {
        fed: ColumnProcessor<Taken>,
        flushes: Vec<Moment>,
        /// The time of the first row after each gap any run had.
        gaps: Vec<f64>,
        /// The last flush or setting change.
        sent: Option<Moment>,
    }

    impl Model {
        fn new(key: ColumnKey) -> Model {
            Model {
                fed: ColumnProcessor::new(key, Taken::default()),
                flushes: Vec::new(),
                gaps: Vec::new(),
                sent: None,
            }
        }

        fn catch_up(&mut self, hub: &Hub) {
            self.fed.catch_up(hub.history.buffer());
        }

        /// The moment as it is now, or `None` before the pyramid's first
        /// rows.
        fn now(&self, hub: &Hub) -> Option<Moment> {
            let runs = self.fed.output();
            let run = runs.len().checked_sub(1)?;
            let buffered = hub.history.run(&self.fed.key().stream_key());
            Some(Moment {
                run,
                rows: runs[run].len(),
                kept: kept_seconds(hub.history_seconds),
                oldest: buffered
                    .and_then(Run::first_timestamp)
                    .unwrap_or(f64::NEG_INFINITY),
            })
        }

        /// Where a page that joins or is cleared now begins.
        fn join(&self, hub: &Hub) -> Joined {
            Joined {
                run: self.fed.output().len().saturating_sub(1),
                sent: self.sent.clone(),
                kept: kept_seconds(hub.history_seconds),
                flushes: self.flushes.len(),
            }
        }
    }

    /// The points FPCS emits of `rows` at pyramid level `k`, as a page
    /// hears them, and how many it had emitted after each of `cuts` rows,
    /// which are in order.
    fn emitted(rows: &[(f64, f64)], k: usize, cuts: &[usize]) -> (Vec<(f64, f32)>, Vec<usize>) {
        let mut fpcs = Fpcs::new(1 << k, 0.0);
        let (mut at, mut counts) = (0, Vec::new());
        for &cut in cuts.iter().chain([&rows.len()]) {
            let (times, values): (Vec<f64>, Vec<f64>) = rows[at..cut].iter().copied().unzip();
            fpcs.update_batch(&times, &ColumnArray::F64(values.into()));
            counts.push(fpcs.output().len());
            at = cut;
        }
        counts.pop();
        let points = fpcs.output().iter().map(|&(t, v)| (t, v as f32)).collect();
        (points, counts)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// What a page has been sent of a level, in order, is that level's
        /// emitted points, each once, with a break marked wherever points
        /// are missing or the level started over. The times of what a page
        /// holds of a level never go back: where a run's times start over,
        /// a flush that reads it sends every page `clear` and what a page
        /// that joins then is sent, and no other flush does. A page lacks
        /// only the points older than it keeps, those the level dropped
        /// unread, and those of a run's end that no flush read. The rows a
        /// stream delivers after a run's last flush, when the next run
        /// starts before another flush, are sent at no level. The points a
        /// hold or a window read made the pyramid emit of them go with
        /// them. A break is marked only between two runs, where points are
        /// missing or at a gap of the run. So for the page there from the
        /// start and each page that joined, whatever the hub did, as
        /// `Heard::check` holds it against the test's own model.
        #[test]
        fn a_page_is_sent_each_emitted_point_of_a_level_once(
            steps in prop::collection::vec(step(), 1..24),
        ) {
            let mut hub = Hub::new();
            let mut pages = vec![(Heard::default(), hub.board.join().changes, None)];
            let mut parser = parser_at(100);
            let (mut next, mut session, mut held) = (0u32, 1u32, false);
            // Whether a run's times started over since a flush last sent
            // the trace again.
            let mut ran_over = false;
            let stream = StreamKey::new(DeviceRoute::root(), StreamId::new(1));
            let mut model = Model::new(ColumnKey::new(stream.route, stream.stream_id, ColumnId::new(0)));
            for step in steps {
                let ordinal = hub.history.run(&stream).map(Run::ordinal);
                let new_run = matches!(step, Step::RunOn(_) | Step::RunOver(_));
                let ingest = |hub: &mut Hub, parser: &mut PacketParser, first: u32, n: u32| {
                    for batch in valued(parser, 100, first, n, |i| spiky(i, 3)) {
                        hub.ingest(&batch);
                    }
                    first + n
                };
                match step {
                    Step::Ingest(n) => next = ingest(&mut hub, &mut parser, next, n),
                    Step::Lose(lost, n) => next = ingest(&mut hub, &mut parser, next + lost, n),
                    Step::RunOn(n) => {
                        session += 1;
                        describe(&mut parser, session, 1);
                        next = ingest(&mut hub, &mut parser, next, n);
                    }
                    Step::RunOver(n) => {
                        session += 1;
                        describe(&mut parser, session, 1);
                        next = ingest(&mut hub, &mut parser, 0, n);
                        ran_over = true;
                    }
                    Step::Flush => {
                        hub.flush();
                        model.catch_up(&hub);
                        model.sent = model.now(&hub);
                        model.flushes.extend(model.sent.clone());
                        // A flush sends the trace again only where its
                        // times started over, and each page then begins as
                        // one that joins.
                        let mut cleared = false;
                        for (page, (heard, rx, joined)) in pages.iter_mut().enumerate() {
                            if heard.hear(rx) {
                                cleared = true;
                                *joined = Some(model.join(&hub));
                            }
                            heard.in_time_order(page)?;
                        }
                        prop_assert!(!cleared || ran_over, "a flush cleared the pages");
                        ran_over &= !cleared;
                    }
                    Step::Hold => {
                        held = !held;
                        hub.hold(7, held);
                        if held {
                            model.catch_up(&hub);
                        }
                    }
                    Step::Window => {
                        hub.window(0, -1e9, 1e9, 100);
                        model.catch_up(&hub);
                    }
                    Step::Join => {
                        let mut heard = Heard::default();
                        let (frames, rx) = hub.snapshot("1".to_string(), 0);
                        for frame in frames {
                            heard.take(&frame);
                        }
                        pages.push((heard, rx, Some(model.join(&hub))));
                    }
                    Step::Setting(pps) => {
                        hub.set_points_per_second(pps);
                        model.sent = model.now(&hub);
                        for (_, _, joined) in &mut pages {
                            *joined = Some(model.join(&hub));
                        }
                    }
                    Step::History(seconds) => hub.set_history(seconds, RAW_BYTES),
                }
                if new_run && ordinal.is_some() {
                    prop_assert_ne!(hub.history.run(&stream).map(Run::ordinal), ordinal);
                }
                for gap in gap_times(hub.history.run(&stream)) {
                    if !model.gaps.contains(&gap) {
                        model.gaps.push(gap);
                    }
                }
                for (heard, rx, _) in &mut pages {
                    heard.hear(rx);
                }
            }
            hub.flush();
            model.catch_up(&hub);
            model.sent = model.now(&hub);
            model.flushes.extend(model.sent.clone());
            if hub.traces.is_empty() {
                return Ok(());
            }
            for (page, (heard, rx, joined)) in pages.iter_mut().enumerate() {
                if heard.hear(rx) {
                    prop_assert!(ran_over, "a flush cleared the pages");
                    *joined = Some(model.join(&hub));
                }
                heard.check(&hub, &model, joined.as_ref(), page)?;
                heard.in_time_order(page)?;
            }
        }
    }
}
