//! The `tio health` subcommand, a live table of timing and rate diagnostics
//! for each stream, by device route. [`run_health`] runs it.

use crate::tui::{self, scroll::render_scrollbar, RpcConsole, Screen};
use crate::HealthCli;
use chrono::Local;
use ratatui::{
    crossterm::event::{
        Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent,
        MouseEventKind,
    },
    layout::{Constraint, Layout, Margin, Position, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Cell, Paragraph, Row, Table, TableState},
    DefaultTerminal, Frame,
};
use std::{
    collections::{hash_map::Entry, BTreeMap, BTreeSet, HashMap, VecDeque},
    io,
    time::{Duration, Instant},
};
use twinleaf::{
    data::{Boundary, BoundaryClass, Change, Lost, SampleBatch, StreamKey, StreamMetadataSnapshot},
    device::{MetadataState, Presence, RecvError},
    proto::data::FilterType,
    Connection, DeviceRoute, SampleNumber,
};

#[derive(Default)]
struct DeviceState {
    /// The device is sending.
    alive: bool,
    /// The device's link lost it, and it has not been heard since.
    lost: bool,
}

/// A line fitted to points as they come. The first point has an x of 0.
#[derive(Default)]
struct OnlineSlope {
    n: u64,
    /// The latest x.
    x: f64,
    /// The first y, which the sums count from.
    y0: f64,
    sum_x: f64,
    sum_y: f64,
    sum_xx: f64,
    sum_xy: f64,
}

impl OnlineSlope {
    fn push(&mut self, x: f64, y: f64) {
        if self.n == 0 {
            self.y0 = y;
        }
        let dy = y - self.y0;
        self.n += 1;
        self.x = x;
        self.sum_x += x;
        self.sum_y += dy;
        self.sum_xx += x * x;
        self.sum_xy += x * dy;
    }

    fn slope(&self) -> Option<f64> {
        let n = self.n as f64;
        let denom = n * self.sum_xx - self.sum_x * self.sum_x;
        (denom.abs() >= f64::EPSILON).then(|| (n * self.sum_xy - self.sum_x * self.sum_y) / denom)
    }
}

/// The sample rate the jitter window is sized for.
const JITTER_WINDOW_HZ: u64 = 100;
const MIN_DRIFT_SAMPLES: u64 = 50;
const RECENT_BOUNDARIES_CAP: usize = 20;

/// How the samples of a stream came in since it last started over.
#[derive(Default)]
struct Timing {
    /// When the first sample came.
    start: Option<Instant>,
    /// The number of the latest sample, its device time and when it came.
    last: Option<(SampleNumber, f64, Instant)>,
    /// The device's time over the host's.
    clock: OnlineSlope,
    /// The samples received over the host's time.
    count: OnlineSlope,
    /// How much longer the step to each of the latest samples took on the
    /// device's clock than on the host's, in milliseconds.
    jitter: VecDeque<f64>,
}

impl Timing {
    fn on_sample(&mut self, number: SampleNumber, t_data: f64, now: Instant, window_s: u64) {
        if let Some((_, t_last, came)) = self.last {
            let host = now.duration_since(came).as_secs_f64();
            self.jitter.push_back((t_data - t_last - host) * 1000.0);
            if self.jitter.len() as u64 > window_s.saturating_mul(JITTER_WINDOW_HZ) {
                self.jitter.pop_front();
            }
        }
        self.last = Some((number, t_data, now));
        let start = *self.start.get_or_insert(now);
        let host = now.duration_since(start).as_secs_f64();
        self.clock.push(host, t_data);
        self.count.push(host, self.count.n as f64);
    }

    /// Returns how far the device's clock drifted from the host's, in
    /// seconds and in parts per million, or zeros while the samples are few.
    fn drift(&self) -> (f64, f64) {
        match self.clock.slope() {
            Some(slope) if self.clock.n >= MIN_DRIFT_SAMPLES => {
                ((slope - 1.0) * self.clock.x, (slope - 1.0) * 1e6)
            }
            _ => (0.0, 0.0),
        }
    }

    /// Returns the samples received per second, or 0 while that is unknown.
    fn rate(&self) -> f64 {
        self.count.slope().unwrap_or(0.0)
    }

    /// Returns the standard deviation of the jitter in milliseconds.
    fn jitter_ms(&self) -> f64 {
        if self.jitter.is_empty() {
            return 0.0;
        }
        let n = self.jitter.len() as f64;
        let mean = self.jitter.iter().sum::<f64>() / n;
        let squares = self.jitter.iter().map(|ms| (ms - mean).powi(2));
        (squares.sum::<f64>() / n).sqrt()
    }
}

struct StreamStats {
    /// The metadata as of the latest boundary.
    metadata: StreamMetadataSnapshot,
    timing: Timing,
    lost: Lost,
    /// When a sample with a new number last came.
    last_seen: Option<Instant>,
    /// The latest boundaries, newest first.
    boundaries: VecDeque<LoggedEvent>,
}

impl StreamStats {
    /// Takes the boundary ahead of a batch. Returns what to log of it.
    fn on_boundary(&mut self, boundary: &Boundary) -> Vec<(String, Severity)> {
        let severity = boundary_severity(boundary.class());
        let event = LoggedEvent::now(&format!("{boundary:?}"), severity);
        self.boundaries.push_front(event);
        self.boundaries.truncate(RECENT_BOUNDARIES_CAP);
        let mut log = Vec::new();
        if let Some(change) = &boundary.change {
            // The pause between two acquisitions is no part of the timing or
            // the rate of either.
            let (starts_over, text) = match change {
                Change::Initial => (false, "STREAM STARTED".to_string()),
                Change::SessionChanged { old, new } => (true, format!("SESSION: {old} → {new}")),
                Change::TimeBackward { gap_seconds } => {
                    (false, format!("TIME BACKWARD: {gap_seconds:.3}s"))
                }
                Change::RateChanged { old_rate, new_rate } => {
                    (true, format!("RATE: {old_rate:.1} → {new_rate:.1} Hz"))
                }
                Change::TimeRefSessionChanged { old, new } => {
                    (true, format!("TIME REF: {old} → {new}"))
                }
                Change::Restarted { old_id, new_id } => {
                    (true, format!("RESTARTED: segment {old_id} → {new_id}"))
                }
                Change::SegmentRollover { old_id, new_id } => {
                    (false, format!("SEGMENT: {old_id} → {new_id}"))
                }
                _ => (false, format!("BOUNDARY: {change:?}")),
            };
            if starts_over {
                self.timing = Timing::default();
            }
            if matches!(change, Change::SessionChanged { .. }) {
                self.lost = Lost::default();
            }
            log.push((text, boundary_severity(change.class())));
        }
        if let Some(loss) = &boundary.loss {
            self.lost.add(loss);
            let mut text = format!("DROPPED: {} samples", loss.samples);
            if loss.dropped_batches > 0 {
                text += &format!(", {} batches skipped while behind", loss.dropped_batches);
            }
            log.push((text, boundary_severity(BoundaryClass::DataLoss)));
        }
        log
    }

    /// Returns `true` if no new sample came for longer than `floor` and than
    /// two samples take.
    fn is_stale(&self, now: Instant, floor: Duration) -> bool {
        let rate = self.timing.rate();
        let quiet = match rate > 0.0 {
            true => floor.max(Duration::from_secs_f64(2.0 / rate)),
            false => floor,
        };
        (self.last_seen).is_none_or(|seen| now.duration_since(seen) > quiet)
    }
}

/// How much an event matters, which sets the colour it is drawn in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Severity {
    Info,
    Warning,
    Error,
}

/// Returns how much a boundary matters, by the class the library gives it.
fn boundary_severity(class: BoundaryClass) -> Severity {
    match class {
        BoundaryClass::Startup | BoundaryClass::Seamless => Severity::Info,
        BoundaryClass::Reconfig => Severity::Warning,
        BoundaryClass::DataLoss | BoundaryClass::Anomaly => Severity::Error,
    }
}

/// An event, its text led by the time it was logged.
struct LoggedEvent {
    text: String,
    severity: Severity,
}

impl LoggedEvent {
    fn now(text: &str, severity: Severity) -> LoggedEvent {
        let text = format!("[{}] {text}", Local::now().format("%H:%M:%S%.3f"));
        LoggedEvent { text, severity }
    }

    fn line(&self) -> Line<'_> {
        let color = match self.severity {
            Severity::Info => Color::Green,
            Severity::Warning => Color::Yellow,
            Severity::Error => Color::Red,
        };
        Line::styled(&*self.text, color)
    }
}

/// Which panel the keyboard scroll keys drive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Focus {
    Table,
    Events,
}

/// Returns where a scroll key takes a list from row `at`, with `page` rows in
/// view and `last` the row it stops at.
fn scrolled(key: KeyCode, at: usize, page: usize, last: usize) -> usize {
    match key {
        KeyCode::Up => at.saturating_sub(1),
        KeyCode::Down => (at + 1).min(last),
        KeyCode::PageUp => at.saturating_sub(page),
        KeyCode::PageDown => (at + page).min(last),
        KeyCode::Home => 0,
        _ => last,
    }
}

/// The health table with the streams it shows, as the screen loop drives it.
struct Health {
    /// The options `tio health` was run with.
    cli: HealthCli,
    console: RpcConsole,
    started: Instant,
    devices: HashMap<DeviceRoute, DeviceState>,
    streams: BTreeMap<StreamKey, StreamStats>,
    /// The event log, newest first.
    events: VecDeque<LoggedEvent>,

    show_heartbeat: bool,
    show_ppm: bool,
    show_sample_time: bool,
    show_age: bool,
    show_event_log: bool,
    focus: Focus,
    focus_user_set: bool,
    /// The stream whose detail pane takes the place of the event log.
    selected: Option<StreamKey>,
    table_scroll: usize,
    event_scroll: usize,
    detail_scroll: usize,

    /// Where the table was drawn last, the streams of its rows, and the first
    /// row in view.
    table_area: Rect,
    table_keys: Vec<StreamKey>,
    table_top: usize,
    /// Where the event log or the detail pane was drawn last.
    lower_area: Rect,
}

impl Health {
    fn new(cli: HealthCli, console: RpcConsole) -> Self {
        Self {
            cli,
            console,
            started: Instant::now(),
            devices: HashMap::new(),
            streams: BTreeMap::new(),
            events: VecDeque::new(),
            show_heartbeat: false,
            show_ppm: true,
            show_sample_time: true,
            show_age: false,
            show_event_log: true,
            focus: Focus::Table,
            focus_user_set: false,
            selected: None,
            table_scroll: 0,
            event_scroll: 0,
            detail_scroll: 0,
            table_area: Rect::default(),
            table_keys: Vec::new(),
            table_top: 0,
            lower_area: Rect::default(),
        }
    }

    /// Returns the routes the RPC palette offers.
    fn available_routes(&self) -> Vec<DeviceRoute> {
        let mut routes: BTreeSet<DeviceRoute> = self.devices.keys().copied().collect();
        routes.insert(self.cli.tio.route);
        routes.into_iter().collect()
    }

    fn log_event(&mut self, text: &str, severity: Severity) {
        let shown = self.shown_events().count();
        self.events.push_front(LoggedEvent::now(text, severity));
        // A scrolled-back view stays anchored as lines that show push in at the front.
        if self.event_scroll > 0 {
            self.event_scroll += self.shown_events().count() - shown;
        }
        self.events.truncate(self.cli.event_log_size as usize);
    }

    /// Returns `true` if the event log panel is on screen, which it is when
    /// enabled, non-empty, and not replaced by the detail pane.
    fn events_visible(&self) -> bool {
        self.show_event_log && !self.events.is_empty() && self.selected.is_none()
    }

    /// Returns the events the log shows. `--warnings-only` limits them to
    /// warnings and errors.
    fn shown_events(&self) -> impl Iterator<Item = &LoggedEvent> {
        let least = match self.cli.warnings_only {
            true => Severity::Warning,
            false => Severity::Info,
        };
        self.events.iter().filter(move |e| e.severity >= least)
    }

    /// Returns how many rows of the table are in view, below its header.
    fn table_view(&self) -> usize {
        self.table_area.height.saturating_sub(1).into()
    }

    /// Returns the row of the table the selected stream is in.
    fn selected_row(&self) -> Option<usize> {
        let selected = self.selected?;
        self.table_keys.iter().position(|&key| key == selected)
    }

    fn select(&mut self, key: StreamKey) {
        if self.selected != Some(key) {
            self.detail_scroll = 0;
        }
        self.selected = Some(key);
        // Follow the selected stream: point the RPC palette at its device.
        self.console.pick(key.route);
    }

    fn clear_selection(&mut self) {
        self.selected = None;
        self.detail_scroll = 0;
    }

    /// Moves the selection in the table. With none, a step up selects the
    /// last row in view and a step down the first.
    fn move_selection(&mut self, key: KeyCode) {
        let last = self.table_keys.len().saturating_sub(1);
        let page = self.table_view().max(1);
        let row = match (self.selected_row(), key) {
            (None, KeyCode::Up | KeyCode::PageUp) => (self.table_top + page - 1).min(last),
            (None, KeyCode::Down | KeyCode::PageDown) => self.table_top.min(last),
            (row, _) => scrolled(key, row.unwrap_or(0), page, last),
        };
        if let Some(&key) = self.table_keys.get(row) {
            self.select(key);
        }
    }

    fn scroll_events(&mut self, key: KeyCode) {
        // A page is the rows the log was drawn in, inside its border.
        let page = usize::from(self.lower_area.height.saturating_sub(2));
        let last = self.shown_events().count().saturating_sub(page);
        self.event_scroll = scrolled(key, self.event_scroll, page, last);
    }

    /// Takes a key press. Returns `true` to quit.
    fn on_key(&mut self, key: KeyEvent) -> bool {
        if self.console.is_open() {
            let routes = self.available_routes();
            (self.console).handle_key(key, self.cli.tio.route, &routes);
            return false;
        }
        match key.code {
            KeyCode::Char('q') => return true,
            KeyCode::Char('c') if key.modifiers == KeyModifiers::CONTROL => return true,
            KeyCode::Char(':') => self.console.open(self.cli.tio.route),
            KeyCode::Char('h') => self.show_heartbeat = !self.show_heartbeat,
            KeyCode::Char('p') => self.show_ppm = !self.show_ppm,
            KeyCode::Char('s') => self.show_sample_time = !self.show_sample_time,
            KeyCode::Char('a') => self.show_age = !self.show_age,
            KeyCode::Char('r') => {
                for st in self.streams.values_mut() {
                    st.timing = Timing::default();
                    st.lost = Lost::default();
                }
            }
            KeyCode::Char('c') => {
                self.events.clear();
                self.event_scroll = 0;
            }
            KeyCode::Char('l') => {
                self.show_event_log = !self.show_event_log;
                // Don't leave focus stranded on a hidden panel.
                if !self.events_visible() {
                    self.focus = Focus::Table;
                }
            }
            KeyCode::Esc => self.clear_selection(),
            KeyCode::Tab | KeyCode::BackTab => {
                self.focus = match self.focus {
                    Focus::Table if self.events_visible() => Focus::Events,
                    _ => Focus::Table,
                };
                // Once the user picks a panel, stop auto-following the log.
                self.focus_user_set = true;
            }
            KeyCode::Up
            | KeyCode::Down
            | KeyCode::PageUp
            | KeyCode::PageDown
            | KeyCode::Home
            | KeyCode::End => match self.focus {
                Focus::Table => self.move_selection(key.code),
                Focus::Events => self.scroll_events(key.code),
            },
            _ => {}
        }
        false
    }

    /// Takes a mouse event. The open RPC palette claims those over it, and
    /// the wheel scrolls whichever panel the pointer is over.
    fn on_mouse(&mut self, mouse: MouseEvent) {
        let routes = self.available_routes();
        if (self.console).handle_mouse(mouse, self.cli.tio.route, &routes) {
            return;
        }
        let at = Position::new(mouse.column, mouse.row);
        let over_lower = self.lower_area.contains(at);
        let over_table = self.table_area.contains(at);
        let key = match mouse.kind {
            MouseEventKind::ScrollUp => KeyCode::Up,
            MouseEventKind::ScrollDown => KeyCode::Down,
            MouseEventKind::Down(MouseButton::Left) if over_table => {
                // A click on the selected row, or on none, clears the
                // selection.
                let row = usize::from(at.y - self.table_area.y).checked_sub(1);
                let key = row.and_then(|row| self.table_keys.get(row + self.table_scroll));
                return match key {
                    Some(&key) if self.selected != Some(key) => self.select(key),
                    _ => self.clear_selection(),
                };
            }
            _ => return,
        };
        if over_lower && self.selected.is_some() {
            self.detail_scroll = scrolled(key, self.detail_scroll, 1, usize::MAX);
        } else if over_lower && self.events_visible() {
            self.scroll_events(key);
        } else if over_table {
            let last = self.table_keys.len().saturating_sub(self.table_view());
            self.table_scroll = scrolled(key, self.table_scroll, 1, last);
        }
    }

    fn render(&mut self, f: &mut Frame) {
        let now = Instant::now();
        for st in self.streams.values_mut() {
            if st.timing.count.n >= 2 && st.is_stale(now, self.cli.stale_dur()) {
                st.timing = Timing::default();
            }
        }
        // Default focus to the event log whenever it's on screen, until the
        // user takes over with Tab. Fall back to the table when it's not.
        if !self.events_visible() {
            self.focus = Focus::Table;
        } else if !self.focus_user_set {
            self.focus = Focus::Events;
        }

        let in_command = self.console.is_open();
        let latest_log = crate::logging::latest();
        let lines = self.cli.event_display_lines;
        // The detail pane needs at least 8 inner lines for the metadata block.
        let lower = match self.selected {
            Some(_) => (lines + 2).max(10),
            None if self.events_visible() => lines + 2,
            None => 0,
        };
        let footer = match in_command {
            true => self.console.height(),
            false => u16::from(!self.cli.quiet),
        };
        let [header, heartbeat, table, lower, log, footer] = Layout::vertical([
            Constraint::Length(3),
            Constraint::Length(self.show_heartbeat.into()),
            Constraint::Min(10),
            Constraint::Length(lower),
            Constraint::Length(latest_log.is_some().into()),
            Constraint::Length(footer),
        ])
        .areas(f.area());

        let title = format!(
            "tio health ({}) — jitter={}s  warn/err={}/{}ppm  fps={}  stale={}ms",
            indicatif::FormattedDuration(self.started.elapsed()),
            self.cli.jitter_window,
            self.cli.ppm_warn,
            self.cli.ppm_err,
            self.cli.fps,
            self.cli.stale_ms
        );
        f.render_widget(Paragraph::new(title).style(Modifier::BOLD), header);

        if self.show_heartbeat {
            let heart = |state: &DeviceState| if state.alive { '♥' } else { '♡' };
            let mut beats: Vec<(String, char)> = (self.devices.iter())
                .map(|(route, state)| (route.to_string(), heart(state)))
                .collect();
            beats.sort();
            let beats = beats
                .iter()
                .map(|(route, heart)| format!("{route}: {heart}"));
            let beats = beats.collect::<Vec<_>>().join("  ");
            f.render_widget(Paragraph::new(beats).style(Color::Cyan), heartbeat);
        }

        self.render_table(f, table, now);
        self.render_lower(f, lower);

        if in_command {
            self.console.render(f, footer, self.cli.tio.route);
        } else if !self.cli.quiet {
            let [heartbeat, drift, time, age, log, back] = [
                (self.show_heartbeat, "hide", "show"),
                (self.show_ppm, "drift", "ppm"),
                (self.show_sample_time, "elapsed", "sample"),
                (self.show_age, "last_n", "age"),
                (self.show_event_log, "hide", "show"),
                (self.selected.is_some(), "  Esc:back", ""),
            ]
            .map(|(on, then, or)| if on { then } else { or });
            let help = format!(
                "q to quit  |  : RPC  |  h:{heartbeat} heartbeat  p:{drift}  s:{time}  a:{age}  \
                 |  r:reset  c:clear  l:{log} log  |  Tab:focus  ↑/↓ scroll{back}"
            );
            f.render_widget(Paragraph::new(help).style(Color::Gray), footer);
        }

        // The latest log record, which would corrupt the screen on stderr.
        if let Some((level, line)) = latest_log {
            let color = match level {
                log::Level::Error => Color::Red,
                log::Level::Warn => Color::Yellow,
                _ => Color::Gray,
            };
            f.render_widget(Paragraph::new(line).style(color), log);
        }
    }

    /// Returns the style of the title of `panel`, coloured while the scroll
    /// keys drive the panel.
    fn title_style(&self, panel: Focus) -> Style {
        let style = Style::from(Modifier::BOLD);
        match self.focus == panel {
            true => style.fg(Color::Cyan),
            false => style,
        }
    }

    /// Draws the streams by device, below a header row.
    fn render_table(&mut self, f: &mut Frame, area: Rect, now: Instant) {
        self.table_area = area;
        self.table_keys = self.streams.keys().copied().collect();
        (self.table_keys).sort_by_cached_key(|key| (key.route.to_string(), key.stream_id));
        let mut rows = Vec::new();
        for streams in self.table_keys.chunk_by(|a, b| a.route == b.route) {
            for (i, key) in streams.iter().enumerate() {
                let route = match i {
                    0 => key.route.to_string(),
                    _ if i + 1 == streams.len() => "└─".to_string(),
                    _ => "├─".to_string(),
                };
                rows.push(self.table_row(key, route, now));
            }
        }

        let [drift, last_n, time] = [
            (self.show_ppm, "ppm", "drift(s)"),
            (self.show_age, "age(s)", "last_n"),
            (self.show_sample_time, "sample_time", "elapsed(s)"),
        ]
        .map(|(on, then, or)| if on { then } else { or });
        let columns: [(&str, u16); 10] = [
            ("route", 10),
            ("sid", 4),
            ("stream", 20),
            ("smps/s", 9),
            (drift, 9),
            ("jitter(ms)", 11),
            ("dropped", 8),
            (last_n, 10),
            (time, 12),
            ("status", 8),
        ];
        let style = self.title_style(Focus::Table);

        // The last column is the scrollbar's when the rows do not all fit.
        let (view, total) = (self.table_view(), rows.len());
        let width = area.width.saturating_sub((total > view).into());
        let table = Table::new(rows, columns.map(|(_, width)| width))
            .header(Row::new(
                columns.map(|(title, _)| Cell::from(title).style(style)),
            ))
            .column_spacing(2)
            .row_highlight_style(Style::new().bg(Color::Indexed(238)));
        let mut state = TableState::new()
            .with_offset(self.table_scroll.min(total.saturating_sub(view)))
            .with_selected(self.selected_row());
        f.render_stateful_widget(table, Rect { width, ..area }, &mut state);
        self.table_scroll = state.offset();
        self.table_top = state.offset();
        let body = Rect {
            y: area.y + 1,
            height: area.height.saturating_sub(1),
            ..area
        };
        render_scrollbar(f, body, self.table_top, view, total);
    }

    /// Returns the row of the stream at `key`, with `route` in its first
    /// column.
    fn table_row(&self, key: &StreamKey, route: String, now: Instant) -> Row<'static> {
        let st = &self.streams[key];
        let (drift_s, ppm) = st.timing.drift();
        let (status, color) = if st.is_stale(now, self.cli.stale_dur()) {
            ("STALLED", Color::DarkGray)
        } else if ppm.abs() >= self.cli.ppm_err {
            ("ERROR", Color::Red)
        } else if ppm.abs() >= self.cli.ppm_warn {
            ("WARN", Color::Yellow)
        } else {
            ("OK", Color::Green)
        };
        let since = |then: Instant| now.duration_since(then).as_secs_f64();
        let last = st.timing.last.map(|(last_n, t_data, _)| (last_n, t_data));
        let (last_n, t_data) = last.unwrap_or((SampleNumber::new(0), 0.0));
        let cells = [
            route,
            key.stream_id.to_string(),
            st.metadata.schema().stream().name().to_string(),
            format!("{:.1}", st.timing.rate()),
            match self.show_ppm {
                true => format!("{ppm:.2}"),
                false => format!("{drift_s:.4}"),
            },
            format!("{:.2}", st.timing.jitter_ms()),
            st.lost.total().to_string(),
            match (self.show_age, st.last_seen) {
                (true, Some(seen)) => format!("{:.3}", since(seen)),
                (true, None) => "-".to_string(),
                (false, _) => last_n.to_string(),
            },
            match self.show_sample_time {
                true => format!("{t_data:.3}"),
                false => format!("{:.1}", st.timing.start.map_or(0.0, since)),
            },
            status.to_string(),
        ];
        Row::new(cells.map(|text| Cell::from(text).style(color)))
    }

    /// Draws the detail pane of the selected stream, or else the event log.
    fn render_lower(&mut self, f: &mut Frame, area: Rect) {
        self.lower_area = area;
        let mut lines = Vec::new();
        let mut view = usize::from(area.height.saturating_sub(2));
        let (mut title, hint, events, scroll): (String, &str, Vec<&LoggedEvent>, usize);
        if let Some(key) = &self.selected {
            let st = &self.streams[key];
            lines = detail_lines(&st.metadata, area.width.saturating_sub(2).into());
            view = usize::from(area.height).saturating_sub(2 + lines.len());
            events = st.boundaries.iter().collect();
            self.detail_scroll = (self.detail_scroll).min(events.len().saturating_sub(view));
            let name = st.metadata.schema().stream().name();
            title = format!(" {}/{name} (sid {})", key.route, key.stream_id);
            (hint, scroll) = ("", self.detail_scroll);
        } else if self.events_visible() {
            // The position stays within the lines that show, as their number and the
            // rows change.
            let last = self.shown_events().count().saturating_sub(view);
            self.event_scroll = self.event_scroll.min(last);
            events = self.shown_events().collect();
            (title, hint, scroll) = (" Events".to_string(), " (↑/↓)", self.event_scroll);
        } else {
            return;
        }

        let total = events.len();
        let start = scroll.min(total.saturating_sub(view));
        let end = (start + view).min(total);
        lines.extend(events[start..end].iter().map(|event| event.line()));
        if total > view {
            title += &format!(" [{}-{end}/{total}]{hint}", start + 1);
        }
        title.push(' ');
        let border = match self.focus {
            Focus::Table => Color::DarkGray,
            Focus::Events => Color::Cyan,
        };
        let block = Block::bordered()
            .title(Span::styled(title, self.title_style(Focus::Events)))
            .border_style(border);
        f.render_widget(Paragraph::new(lines).block(block), area);
        render_scrollbar(f, area.inner(Margin::new(0, 1)), start, view, total);
    }
}

/// Returns the lines that describe a stream, its device, its segment and its
/// columns, with a blank line after them.
fn detail_lines(metadata: &StreamMetadataSnapshot, width: usize) -> Vec<Line<'static>> {
    let (device, stream) = (metadata.device(), metadata.schema().stream());
    let segment = metadata.segment();
    let device_fields = vec![
        ("serial", device.serial().to_string()),
        ("session", format!("{:#010x}", device.session().value())),
        ("firmware", device.firmware().to_string()),
    ];
    let stream_fields = vec![
        ("columns", stream.n_columns().to_string()),
        ("segments", stream.n_segments().to_string()),
    ];
    let mut segment_fields = vec![
        ("id", segment.segment_id().to_string()),
        ("rate", format!("{} Hz", segment.sampling_rate())),
        ("decimation", segment.decimation().to_string()),
        ("epoch", segment.epoch().to_string()),
    ];
    if segment.filter_type() != FilterType::NONE {
        let filter = format!("{} @ {} Hz", segment.filter_type(), segment.filter_cutoff());
        segment_fields.push(("filter", filter));
    }
    let rows = [
        ("device", Some(device.name()), device_fields),
        ("stream", Some(stream.name()), stream_fields),
        ("segment", None, segment_fields),
    ];

    // The fields of the rows line up. Each column is at least its floor wide
    // (steady layout across typical devices) and grows to fit long content
    // plus a two-space gap. A row's last field renders at natural width, so
    // it doesn't get a vote on its column's width.
    let mut name_w = 9;
    let mut widths = [17, 20, 14, 20, 0];
    for (_, name, fields) in &rows {
        name_w = name_w.max(name.map_or(0, |name| name.len() + 2));
        for (i, (key, value)) in fields.iter().enumerate().rev().skip(1) {
            widths[i] = widths[i].max(key.len() + value.len() + 3);
        }
    }

    let mut lines = Vec::new();
    for (label, name, fields) in rows {
        let style = name.map_or(Style::new(), |_| Modifier::BOLD.into());
        let name = Span::styled(format!("{:<name_w$}", name.unwrap_or("")), style);
        let cells = fields.into_iter().zip(widths).map(|((key, value), width)| {
            let key = Span::styled(format!("{key} "), Color::Cyan);
            (vec![key, Span::raw(value)], width)
        });
        flow(&mut lines, width, label, name, cells.collect());
    }
    let columns = metadata.schema().columns().map(|column| {
        let units = match column.units() {
            "" => String::new(),
            units => format!(" ({units})"),
        };
        let name = Span::raw(column.name().to_string());
        let units = Span::styled(units, Color::DarkGray);
        (vec![name, units, Span::raw(", ")], 0)
    });
    let mut columns: Vec<_> = columns.collect();
    let none = Span::raw(if columns.is_empty() { "-" } else { "" });
    if let Some((last, _)) = columns.last_mut() {
        last.pop();
    }
    flow(&mut lines, width, "columns", none, columns);
    lines.push(Line::default());
    lines
}

/// Adds a row of the detail pane to `lines`, `label` and `name` and then
/// `cells`. Each cell comes with the width of its column, or 0 for no column
/// and no gap after it. A cell pads out to its column while the line has
/// room, and wraps whole to a continuation line, indented past the label,
/// when it does not fit in `width`.
fn flow(
    lines: &mut Vec<Line<'static>>,
    width: usize,
    label: &str,
    name: Span<'static>,
    cells: Vec<(Vec<Span<'static>>, usize)>,
) {
    let mut x = 9 + name.content.chars().count();
    let mut spans = vec![Span::styled(format!("{label:<9}"), Color::Cyan), name];
    for (cell, column) in cells {
        let natural: usize = cell.iter().map(|span| span.content.len()).sum();
        if x + natural > width && x > 9 {
            lines.push(Line::from(std::mem::take(&mut spans)));
            spans.push(Span::raw(" ".repeat(9)));
            x = 9;
        }
        let gap = match column {
            0 => 0,
            _ if column > natural && x + column <= width => column - natural,
            _ => 2,
        };
        spans.extend(cell);
        spans.push(Span::raw(" ".repeat(gap)));
        x += natural + gap;
    }
    lines.push(Line::from(spans));
}

impl Screen for Health {
    fn console(&mut self) -> &mut RpcConsole {
        &mut self.console
    }

    fn rpc_default(&self) -> DeviceRoute {
        self.cli.tio.route
    }

    fn on_batch(&mut self, batch: SampleBatch) {
        let (now, key) = (Instant::now(), batch.stream_key());
        let wanted = self.cli.streams.as_ref();
        if wanted.is_some_and(|ids| !ids.contains(&key.stream_id.value())) {
            return;
        }
        let st = self.streams.entry(key).or_insert_with(|| StreamStats {
            metadata: batch.metadata().clone(),
            timing: Timing::default(),
            lost: Lost::default(),
            last_seen: None,
            boundaries: VecDeque::new(),
        });
        let mut log = Vec::new();
        if let Some(boundary) = batch.boundary() {
            st.metadata = batch.metadata().clone();
            log = st.on_boundary(boundary);
        }
        for row in batch.iter() {
            let number = row.sample_number();
            if st.timing.last.is_none_or(|(last, ..)| last != number) {
                st.last_seen = Some(now);
            }
            (st.timing).on_sample(number, row.timestamp_end(), now, self.cli.jitter_window);
        }
        for (text, severity) in log {
            let name = batch.schema().stream().name();
            self.log_event(&format!("[{}/{name}] {text}", key.route), severity);
        }
    }

    fn on_routes(&mut self, routes: &[DeviceRoute]) {
        for &route in routes {
            if let Entry::Vacant(state) = self.devices.entry(route) {
                state.insert(DeviceState::default());
                self.log_event(&format!("[{route}] ROUTE DISCOVERED"), Severity::Info);
            }
        }
    }

    fn on_presence(&mut self, route: DeviceRoute, presence: Presence) {
        let state = self.devices.entry(route).or_default();
        state.alive = matches!(presence, Presence::Alive { .. });
        match presence {
            Presence::Lost { .. } if !state.lost => {
                state.lost = true;
                self.log_event(&format!("[{route}] LOST"), Severity::Warning);
                for (key, st) in &mut self.streams {
                    if key.route == route {
                        st.timing = Timing::default();
                    }
                }
            }
            Presence::Alive { .. } if state.lost => {
                state.lost = false;
                self.log_event(&format!("[{route}] BACK"), Severity::Info);
            }
            _ => {}
        }
    }

    fn on_metadata(&mut self, route: DeviceRoute, metadata: MetadataState) {
        match metadata {
            MetadataState::Ready(snapshot) => {
                let text = format!("[{route}] METADATA: {}", snapshot.device().name());
                self.log_event(&text, Severity::Info);
            }
            MetadataState::Unsupported => {
                self.log_event(&format!("[{route}] NO METADATA SUPPORT"), Severity::Error);
            }
            _ => {}
        }
    }

    fn on_lagged(&mut self, error: RecvError) {
        self.log_event(&error.to_string(), Severity::Error);
    }

    fn on_input(&mut self, event: Event) -> bool {
        match event {
            Event::Key(key) if key.kind == KeyEventKind::Press => return self.on_key(key),
            Event::Mouse(mouse) => self.on_mouse(mouse),
            _ => {}
        }
        false
    }

    fn draw(&mut self, terminal: &mut DefaultTerminal) -> io::Result<()> {
        terminal.draw(|f| self.render(f))?;
        Ok(())
    }
}

pub fn run_health(cli: HealthCli) -> eyre::Result<()> {
    let connection = Connection::open(&cli.tio.root)?;
    // One connection: the library pumps samples, cloned trees call.
    let tree = connection.tree(cli.tio.route);
    let fps = cli.fps;
    let mut health = Health::new(cli, RpcConsole::new(tree.clone()));
    tui::run(&tree, fps, &mut health)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{Args, FromArgMatches};
    use ratatui::{backend::TestBackend, Terminal};

    /// Draws the screen and returns its rows, without the column of the scrollbar.
    fn draw(health: &mut Health, terminal: &mut Terminal<TestBackend>) -> Vec<String> {
        terminal.draw(|f| health.render(f)).unwrap();
        let rows = terminal.backend().buffer().content.chunks(100);
        rows.map(|row| row.iter().take(99).map(|cell| cell.symbol()).collect())
            .collect()
    }

    /// Through random events, keys and sizes the log stays within the lines that show and keeps
    /// its top line as events come, and Home and End reach the newest and the oldest.
    #[test]
    fn the_log_reaches_both_ends_and_stays_where_it_is_read() {
        let (_served, proxy) = crate::tools::capture::tests::simulated();
        let connection = Connection::open(&proxy.endpoint()).unwrap();
        let command = HealthCli::augment_args(clap::Command::new("health"));
        let matches = command.get_matches_from(["health", "-n40", "-w"]);
        let cli = HealthCli::from_arg_matches(&matches).unwrap();
        let console = RpcConsole::new(connection.tree(cli.tio.route));
        let mut health = Health::new(cli, console);
        let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
        let mut seed = 1u32;
        for step in 0..2000 {
            seed = seed.wrapping_mul(48271) % 0x7fff_ffff;
            let screen = draw(&mut health, &mut terminal);
            let rows = usize::from(health.lower_area.height.saturating_sub(2));
            let last = health.shown_events().count().saturating_sub(rows);
            assert!(health.event_scroll <= last, "past the end at step {step}");
            let pick = seed as usize / 16;
            match seed % 16 {
                0..=5 => {
                    let read = health.event_scroll > 0 && health.events.len() < 40;
                    let severity = [Severity::Info, Severity::Warning][pick % 2];
                    health.log_event(&format!("event {step}."), severity);
                    let after = draw(&mut health, &mut terminal);
                    let top = usize::from(health.lower_area.y) + 1;
                    assert!(
                        !read || screen.get(top) == after.get(top),
                        "moved at step {step}"
                    );
                }
                6 => terminal.backend_mut().resize(100, 8 + (pick % 22) as u16),
                7 if pick.is_multiple_of(8) => _ = health.on_key(KeyCode::Char('c').into()),
                8 if rows > 0 && health.shown_events().next().is_some() => {
                    for (key, at) in [(KeyCode::Home, 0), (KeyCode::End, usize::MAX)] {
                        health.on_key(key.into());
                        let screen = draw(&mut health, &mut terminal).concat();
                        let shown: Vec<_> = health.shown_events().collect();
                        let event = shown[at.min(shown.len() - 1)];
                        assert!(screen.contains(&event.text), "{key:?} at step {step}");
                    }
                }
                _ => {
                    let keys = [
                        KeyCode::Up,
                        KeyCode::Down,
                        KeyCode::PageUp,
                        KeyCode::PageDown,
                    ];
                    _ = health.on_key(keys[pick % 4].into());
                }
            }
        }
    }
}
