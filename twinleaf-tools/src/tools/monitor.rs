//! The `tio monitor` subcommand, a live display of sensor data with plots and
//! FFTs. [`run_monitor`] runs it.

use std::{
    collections::{BTreeMap, HashMap},
    io,
    ops::RangeInclusive,
    str::FromStr,
    time::{Duration, Instant},
};

use crate::tui::{
    self,
    scroll::{follow_scroll, render_scrollbar, NAV_MARGIN},
    RpcConsole, Screen,
};
use crate::MonitorCli;
use ratatui::{
    crossterm::event::{
        Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent,
        MouseEventKind,
    },
    layout::{Constraint, Layout, Position, Rect},
    style::{Color, Modifier, Style},
    symbols,
    text::{Line, Span},
    widgets::{
        Axis, Block, BorderType, Borders, Chart, Dataset, GraphType, LegendPosition, Paragraph,
    },
    DefaultTerminal, Frame,
};
use toml_edit::{DocumentMut, InlineTable, Value};
use twinleaf::{
    data::{
        ops::{Fpcs, NoSpectrum, Welch},
        Buffer, ColumnData, ColumnKey, ColumnProcessor, DeviceMetadataSnapshot, Run, SampleBatch,
        StreamKey,
    },
    device::{MetadataState, Presence, RecvError},
    Connection, DeviceRoute,
};

const MIN_PLOT_WINDOW_SECONDS: f64 = 0.5;
const MAX_PLOT_WINDOW_SECONDS: f64 = 300.0;
const MIN_PLOT_BUCKETS: usize = 64;
const PLOT_POINTS_PER_CELL: usize = 4;
const MONITOR_BUFFER_CAPACITY_SAMPLES: usize = 2_000_000;

const SERIES_COLORS: [Color; 7] = [
    Color::Green,
    Color::Cyan,
    Color::Yellow,
    Color::Magenta,
    Color::LightBlue,
    Color::LightRed,
    Color::LightGreen,
];

fn series_color(slot: usize) -> Color {
    SERIES_COLORS[slot % SERIES_COLORS.len()]
}

/// A row the cursor can be on, a column of a stream or the line of a device
/// that has no stream yet.
#[derive(Clone, Debug)]
struct NavPos {
    route: DeviceRoute,
    /// The place of the column's stream among the streams of its device.
    stream_idx: usize,
    column: Option<ColumnKey>,
}

impl NavPos {
    fn stream(&self) -> Option<StreamKey> {
        self.column.map(|column| column.stream_key())
    }

    /// Returns how far the row lies from `other`, by the streams between them
    /// and then by the columns.
    fn distance(&self, other: &NavPos) -> (usize, usize) {
        let column = |row: &NavPos| row.column.map_or(0, |column| column.column_id.index());
        (
            self.stream_idx.abs_diff(other.stream_idx),
            column(self).abs_diff(column(other)),
        )
    }
}

/// Returns the row the cursor goes to from row `at` of `rows` for the next
/// `group` of rows, or for the one before when `back`. It is the row of that
/// group nearest to `at`. The groups go round, and a row in no group is
/// passed over. The cursor stays when there is no other group, and on a row
/// in none.
fn next_group<G: PartialEq>(
    rows: &[NavPos],
    at: usize,
    back: bool,
    group: impl Fn(&NavPos) -> Option<G>,
) -> usize {
    let Some(own) = rows.get(at).and_then(&group) else {
        return at;
    };
    let mut others = (rows[at..].iter().chain(&rows[..at]))
        .filter_map(&group)
        .filter(|other| *other != own);
    let next = match back {
        true => others.next_back(),
        false => others.next(),
    };
    (0..rows.len())
        .filter(|&row| next.is_some() && group(&rows[row]) == next)
        .min_by_key(|&row| rows[row].distance(&rows[at]))
        .unwrap_or(at)
}

/// What a line of the left pane is, which decides what a click on it does.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LineKind {
    /// A row of the cursor. A click selects it.
    Row,
    /// The header of the device at a route. A click opens the palette there.
    Header(DeviceRoute),
    /// The blank line after a device. A click does nothing.
    Gap,
}

/// A line of the left pane as the mouse finds it.
#[derive(Clone, Copy, Debug)]
struct LeftLine {
    kind: LineKind,
    /// The row of the cursor a sweep from the line starts at. For a header it
    /// is the first of the device, and for a gap the last.
    nav: usize,
    /// The hit width of the line, 0 for a gap.
    width: u16,
}

/// A press on the left pane that is not released yet. Once it leaves its row
/// it is a sweep, not a click. The sweep pins every column from there to the
/// cursor, which follows the pointer, or unpins them when the row it started
/// on was pinned (`unpin`).
#[derive(Clone, Copy, Debug)]
struct Drag {
    from: LeftLine,
    cursor: usize,
    unpin: bool,
    moved: bool,
}

impl Drag {
    fn range(&self) -> (usize, usize) {
        let anchor = self.from.nav;
        (anchor.min(self.cursor), anchor.max(self.cursor))
    }
}

/// The bounds of each `stream.column`, and whether the lower one is its cold
/// one.
type Theme = HashMap<String, (RangeInclusive<f64>, bool)>;

fn value_color(theme: &Theme, stream: &str, column: &str, value: f64) -> Color {
    if value.is_nan() {
        return Color::LightYellow;
    }
    match theme.get(&format!("{stream}.{column}")) {
        None => Color::Reset,
        Some((range, true)) if value < *range.start() => Color::Blue,
        Some((range, _)) if value < *range.start() || value > *range.end() => Color::Red,
        Some(_) => Color::Green,
    }
}

#[derive(Debug, Clone)]
struct ViewConfig {
    show_plot: bool,
    show_footer: bool,
    show_routes: bool,
    show_legend: bool,
    show_fft: bool,
    plot_window_seconds: f64,
    plot_width_percent: u16,
    axis_precision: usize,
    /// Whether the left pane scrolls to keep the cursor in view. A key that
    /// moves the cursor turns it on, and the mouse and paging turn it off.
    follow_selection: bool,
    scroll: u16,
    theme: Theme,
}

impl Default for ViewConfig {
    fn default() -> Self {
        Self {
            show_plot: false,
            show_footer: true,
            show_routes: false,
            show_legend: true,
            show_fft: false,
            plot_window_seconds: 5.0,
            plot_width_percent: 70,
            axis_precision: 3,
            follow_selection: true,
            scroll: 0,
            theme: Theme::default(),
        }
    }
}

/// A channel as the graph pane draws it.
struct Series {
    route: DeviceRoute,
    label: String,
    units: String,
    slot: usize,
    points: Vec<(f64, f64)>,
}

impl Series {
    /// Returns the series of `points` in color `slot`, named as `run` names
    /// the column at `key`, or `None` if the run has no such column.
    fn new(run: &Run, key: ColumnKey, slot: usize, points: Vec<(f64, f64)>) -> Option<Series> {
        let column = run.metadata().schema().column(key.column_id)?;
        Some(Series {
            route: key.route,
            label: column.description().to_string(),
            units: column.units().to_string(),
            slot,
            points,
        })
    }
}

/// The monitor with the samples it shows, as the screen loop drives it.
struct Monitor {
    parent_route: DeviceRoute,
    buffer: Buffer,
    view: ViewConfig,
    console: RpcConsole,

    /// The devices heard, sorted.
    routes: Vec<DeviceRoute>,
    device_presence: HashMap<DeviceRoute, Presence>,
    device_metadata: HashMap<DeviceRoute, DeviceMetadataSnapshot>,

    nav_items: Vec<NavPos>,
    /// The row of `nav_items` the cursor is on.
    nav: usize,
    /// The channels pinned, by color slot, which is also draw order. A
    /// channel keeps its slot while it stays pinned. When there are none, the
    /// plot follows the cursor.
    pins: BTreeMap<usize, ColumnKey>,
    plot_pipes: HashMap<ColumnKey, ColumnProcessor<Fpcs>>,
    fft_pipes: HashMap<ColumnKey, ColumnProcessor<Welch>>,

    /// Where the left pane was drawn last, and its lines.
    left_inner: Rect,
    left_lines: Vec<LeftLine>,
    drag: Option<Drag>,
    /// Last mouse position, for deriving the hovered line at render time.
    last_mouse: Option<Position>,
}

impl Monitor {
    fn new(parent_route: DeviceRoute, console: RpcConsole) -> Self {
        Self {
            parent_route,
            buffer: Buffer::new(MONITOR_BUFFER_CAPACITY_SAMPLES),
            view: ViewConfig::default(),
            console,
            routes: Vec::new(),
            device_presence: HashMap::new(),
            device_metadata: HashMap::new(),
            nav_items: Vec::new(),
            nav: 0,
            pins: BTreeMap::new(),
            plot_pipes: HashMap::new(),
            fft_pipes: HashMap::new(),
            left_inner: Rect::default(),
            left_lines: Vec::new(),
            drag: None,
            last_mouse: None,
        }
    }

    fn current_column(&self) -> Option<ColumnKey> {
        self.nav_items.get(self.nav)?.column
    }

    fn current_route(&self) -> DeviceRoute {
        (self.nav_items.get(self.nav)).map_or(self.parent_route, |pos| pos.route)
    }

    /// Lists the rows of the cursor again, and keeps the cursor on the column
    /// or the device it is on.
    fn rebuild_nav_items(&mut self) {
        let mut items = Vec::new();
        for &route in &self.routes {
            let streams = self.buffer.stream_keys().filter(|key| key.route == route);
            let mut streams: Vec<StreamKey> = streams.copied().collect();
            streams.sort();
            let first = items.len();
            for (stream_idx, key) in streams.iter().enumerate() {
                if let Some(row) = self.buffer.latest_row(key) {
                    items.extend(row.schema().columns().map(|column| NavPos {
                        route,
                        stream_idx,
                        column: Some(ColumnKey::new(route, key.stream_id, column.index())),
                    }));
                }
            }
            if items.len() == first {
                items.push(NavPos {
                    route,
                    stream_idx: 0,
                    column: None,
                });
            }
        }
        let kept = self.nav_items.get(self.nav).and_then(|held| {
            items.iter().position(|pos| match held.column {
                Some(_) => pos.column == held.column,
                None => pos.route == held.route,
            })
        });
        self.nav = kept.unwrap_or(self.nav.min(items.len().saturating_sub(1)));
        self.nav_items = items;
    }

    /// Returns the row `key` moves the cursor to, or `None` for a key that
    /// does not move it.
    fn cursor_after(&self, key: KeyCode) -> Option<usize> {
        let (rows, at) = (&self.nav_items, self.nav);
        let last = rows.len().saturating_sub(1);
        let device = |pos: &NavPos| Some(pos.route);
        Some(match key {
            KeyCode::Up | KeyCode::Char('k') => at.checked_sub(1).unwrap_or(last),
            KeyCode::Down | KeyCode::Char('j') if at < last => at + 1,
            KeyCode::Down | KeyCode::Char('j') | KeyCode::Home => 0,
            KeyCode::End => last,
            KeyCode::Left => next_group(rows, at, true, NavPos::stream),
            KeyCode::Right => next_group(rows, at, false, NavPos::stream),
            KeyCode::BackTab => next_group(rows, at, true, device),
            KeyCode::Tab => next_group(rows, at, false, device),
            _ => return None,
        })
    }

    /// Takes a key press. Returns `true` to quit.
    fn on_key(&mut self, key: KeyEvent) -> bool {
        if self.console.is_open() {
            (self.console).handle_key(key, self.current_route(), &self.routes);
            return false;
        }
        if let Some(nav) = self.cursor_after(key.code) {
            self.nav = nav;
            self.view.follow_selection = true;
            return false;
        }
        let on_column = self.current_column().is_some();
        let view = &mut self.view;
        let window = view.plot_window_seconds;
        match key.code {
            KeyCode::Char('q') => return true,
            KeyCode::Char('c') if key.modifiers == KeyModifiers::CONTROL => return true,
            KeyCode::Char(':') => {
                // The palette follows the selected device until a route is
                // picked in it.
                self.console.unpick();
                self.console.open(self.current_route());
            }
            KeyCode::PageUp => self.scroll_by(-10),
            KeyCode::PageDown => self.scroll_by(10),
            KeyCode::Char(' ') => self.toggle_pin(),
            KeyCode::Esc => {
                view.show_plot = false;
                self.pins.clear();
            }
            KeyCode::Enter if on_column => view.show_plot = !view.show_plot,
            KeyCode::Char('f') if view.show_plot => view.show_fft = !view.show_fft,
            KeyCode::Char('h') => view.show_footer = !view.show_footer,
            KeyCode::Char('r') => view.show_routes = !view.show_routes,
            KeyCode::Char('l') => view.show_legend = !view.show_legend,
            KeyCode::Char('=') => {
                view.plot_window_seconds = (window + 0.5).min(MAX_PLOT_WINDOW_SECONDS)
            }
            KeyCode::Char('-') => {
                view.plot_window_seconds = (window - 0.5).max(MIN_PLOT_WINDOW_SECONDS)
            }
            KeyCode::Char(c @ ('+' | '_')) => {
                view.plot_window_seconds = coarse_window(window, c == '+')
            }
            KeyCode::Char('[') => view.plot_width_percent = (view.plot_width_percent + 5).min(90),
            KeyCode::Char(']') => view.plot_width_percent = (view.plot_width_percent - 5).max(20),
            KeyCode::Char(',' | '<') => view.axis_precision = view.axis_precision.saturating_sub(1),
            KeyCode::Char('.' | '>') => view.axis_precision = (view.axis_precision + 1).min(5),
            _ => {}
        }
        false
    }

    /// Scrolls the left pane, which leaves the cursor behind.
    fn scroll_by(&mut self, lines: i16) {
        self.view.follow_selection = false;
        self.view.scroll = self.view.scroll.saturating_add_signed(lines);
    }

    fn on_mouse(&mut self, mouse: MouseEvent) {
        let at = Position::new(mouse.column, mouse.row);
        self.last_mouse = Some(at);
        if mouse.kind == MouseEventKind::Up(MouseButton::Left) && self.drag.is_some() {
            return self.release();
        }
        let taken = (self.console).handle_mouse(mouse, self.current_route(), &self.routes);
        if taken || !self.left_inner.contains(at) {
            return;
        }
        match mouse.kind {
            MouseEventKind::ScrollDown => self.scroll_by(3),
            MouseEventKind::ScrollUp => self.scroll_by(-3),
            MouseEventKind::Down(MouseButton::Left) => {
                let Some((_, from, on_text)) = self.line_at(at) else {
                    return;
                };
                if on_text || from.kind == LineKind::Gap {
                    let pressed = self.nav_items[from.nav].column;
                    self.drag = Some(Drag {
                        from,
                        cursor: from.nav,
                        unpin: pressed.is_some_and(|column| self.slot_of(column).is_some()),
                        moved: false,
                    });
                }
            }
            MouseEventKind::Drag(MouseButton::Left) => {
                let line = self.line_at(at);
                let (Some(drag), Some((_, line, _))) = (&mut self.drag, line) else {
                    return;
                };
                // Same-row jitter is no movement, so a wobbly click stays a
                // click.
                if line.kind != LineKind::Row || line.nav == drag.cursor {
                    return;
                }
                drag.cursor = line.nav;
                drag.moved = true;
                self.nav = line.nav;
                self.view.follow_selection = false;
                // Advance the view one row when the drag reaches its edge.
                if at.y + 1 >= self.left_inner.bottom() {
                    self.scroll_by(1);
                } else if at.y == self.left_inner.y {
                    self.scroll_by(-1);
                }
            }
            _ => {}
        }
    }

    /// Returns the line of the left pane at `at` with its index, and whether
    /// `at` is within its hit width. A line whose row is gone since it was
    /// drawn does not count.
    fn line_at(&self, at: Position) -> Option<(usize, LeftLine, bool)> {
        let inner = self.left_inner;
        let index = self.view.scroll as usize + at.y.checked_sub(inner.y)? as usize;
        let line = *self.left_lines.get(index)?;
        let found = inner.contains(at) && line.nav < self.nav_items.len();
        found.then_some((index, line, at.x < inner.x + line.width))
    }

    /// Ends the drag, a sweep or a click.
    fn release(&mut self) {
        let (Some(drag), Some(last)) = (self.drag.take(), self.nav_items.len().checked_sub(1))
        else {
            return;
        };
        match drag.from.kind {
            _ if drag.moved => {
                let (lo, hi) = drag.range();
                let swept = &self.nav_items[lo.min(last)..=hi.min(last)];
                let columns: Vec<ColumnKey> = swept.iter().filter_map(|pos| pos.column).collect();
                for column in columns {
                    self.set_pinned(column, !drag.unpin);
                }
                self.nav = drag.cursor.min(last);
                self.view.follow_selection = false;
            }
            LineKind::Row => {
                let nav = drag.from.nav.min(last);
                // A click on the row selected already, or on any row while a
                // channel is pinned, also pins the row or unpins it.
                let pin = nav == self.nav || !self.pins.is_empty();
                self.nav = nav;
                // A clicked row is already visible, so the view must not move.
                self.view.follow_selection = false;
                if pin {
                    self.toggle_pin();
                }
                self.console.refresh(self.current_route());
            }
            LineKind::Header(route) => {
                // Same device toggles the palette closed, another retargets it.
                let (open, default) = (self.console.is_open(), self.current_route());
                if open && self.console.target(default) == route {
                    self.console.close();
                } else {
                    self.console.pick(route);
                    if !open {
                        self.console.open(default);
                    }
                }
            }
            LineKind::Gap => {}
        }
    }

    fn slot_of(&self, column: ColumnKey) -> Option<usize> {
        let mut pins = self.pins.iter();
        pins.find_map(|(slot, pin)| (*pin == column).then_some(*slot))
    }

    fn toggle_pin(&mut self) {
        if let Some(column) = self.current_column() {
            self.set_pinned(column, self.slot_of(column).is_none());
        }
    }

    /// Pins `column` in the lowest free color slot and shows the plot, or
    /// unpins it.
    fn set_pinned(&mut self, column: ColumnKey, pinned: bool) {
        if !pinned {
            self.pins.retain(|_, pin| *pin != column);
        } else if self.slot_of(column).is_none() {
            let free = (0..).find(|slot| !self.pins.contains_key(slot));
            self.pins.insert(free.unwrap(), column);
            self.view.show_plot = true;
        }
    }

    /// Returns the channels to plot with their color slots, in draw order.
    /// These are the pinned channels, or the focused channel when nothing is
    /// pinned.
    fn plotted(&self) -> Vec<(usize, ColumnKey)> {
        match self.current_column() {
            Some(focused) if self.pins.is_empty() => vec![(0, focused)],
            _ => self.pins.iter().map(|(&slot, &pin)| (slot, pin)).collect(),
        }
    }

    /// Returns how many samples of `run` span the plot window, at least 10.
    fn window_samples(&self, run: &Run) -> usize {
        (self.view.plot_window_seconds * run.metadata().rate_hz())
            .ceil()
            .max(10.0) as usize
    }

    fn render(&mut self, f: &mut Frame) {
        let plotted = self.plotted();
        self.rebuild_nav_items();

        let (area, open) = (f.area(), self.console.is_open());
        let (main, footer) = if !open {
            (10, if self.view.show_footer { 6 } else { 2 })
        } else if area.height >= 18 {
            (10, self.console.height())
        } else if area.height >= 12 {
            (2, 8)
        } else if area.height >= 5 {
            (2, 3)
        } else {
            (0, 2)
        };
        let [main, footer] =
            Layout::vertical([Constraint::Min(main), Constraint::Length(footer)]).areas(area);

        let (show_plot, show_fft) = (self.view.show_plot, self.view.show_fft);
        if !show_plot || show_fft {
            self.plot_pipes.clear();
        }
        if !show_plot || !show_fft {
            self.fft_pipes.clear();
        }
        if !open || area.height >= 3 {
            let mut left = main;
            if show_plot {
                let width = self.view.plot_width_percent;
                let split = [100 - width, width].map(Constraint::Percentage);
                let [rest, graph] = Layout::horizontal(split).areas(main);
                left = rest;
                if show_fft {
                    self.render_fft(f, graph, &plotted);
                } else {
                    self.render_plot(f, graph, &plotted);
                }
            }
            self.render_left(f, left);
        }
        self.render_footer(f, footer);
    }

    fn render_left(&mut self, f: &mut Frame, area: Rect) {
        let inner = Rect {
            width: area.width.saturating_sub(1),
            ..area
        };
        let (mut text, lines) = self.left_text(Instant::now());
        self.left_inner = inner;
        self.left_lines = lines;

        let (total, view_h) = (text.len(), inner.height as usize);
        let mut scroll = self.view.scroll as usize;
        if self.view.follow_selection {
            let selected = |line: &LeftLine| line.kind == LineKind::Row && line.nav == self.nav;
            if let Some(line) = self.left_lines.iter().position(selected) {
                scroll = follow_scroll(scroll, line, view_h, total, NAV_MARGIN);
            }
        }
        self.view.scroll = scroll.min(total.saturating_sub(view_h)) as u16;

        // Hover tint under the cursor; drags paint their own selection instead.
        let hover = self.last_mouse.filter(|_| self.drag.is_none());
        if let Some((line, _, true)) = hover.and_then(|at| self.line_at(at)) {
            text[line].style = Style::default().bg(Color::DarkGray);
        }
        f.render_widget(Paragraph::new(text).scroll((self.view.scroll, 0)), inner);
        render_scrollbar(f, area, self.view.scroll.into(), view_h, total);
    }

    /// Returns the text of the left pane, and what each line of it is.
    fn left_text(&self, now: Instant) -> (Vec<Line<'static>>, Vec<LeftLine>) {
        if self.routes.is_empty() {
            return (vec![Line::from("Waiting for data...")], Vec::new());
        }
        let latest: HashMap<StreamKey, (&Run, SampleBatch)> = (self.buffer.stream_keys())
            .filter_map(|key| Some((*key, (self.buffer.run(key)?, self.buffer.latest_row(key)?))))
            .collect();
        let columns = || latest.values().flat_map(|(_, row)| row.schema().columns());
        let desc_width = columns().map(|c| c.description().len()).max().unwrap_or(0);
        let units_width = columns().map(|c| c.units().len()).max().unwrap_or(0);

        let current_stream = self.current_column().map(|column| column.stream_key());
        let mut marked_route = self.current_route();
        if self.console.is_open() {
            marked_route = self.console.target(marked_route);
        }

        let mut lines: Vec<(LineKind, usize, Line)> = Vec::new();
        let mut nav = 0;
        for rows in self.nav_items.chunk_by(|a, b| a.route == b.route) {
            let route = rows[0].route;
            let device = self.device_metadata.get(&route).map(|m| m.device());
            let names = (self.console.registry(route))
                .filter(|table| table.session == device.as_ref().map(|device| device.session()))
                .map_or(&[][..], |table| table.columns());

            let status = match self.device_presence.get(&route) {
                Some(Presence::Alive { .. }) => Span::styled("● ", Color::Green),
                _ => Span::styled("○ ", Color::DarkGray),
            };
            let title = match device {
                Some(device) if device.serial().is_empty() => device.name().to_string(),
                Some(device) => format!("{}  Serial: {}", device.name(), device.serial()),
                None => format!("<{route}>"),
            };
            let mut title_style = Modifier::BOLD;
            if route == marked_route {
                title_style |= Modifier::UNDERLINED;
            }
            let mut header = vec![status, Span::styled(title, title_style)];
            if self.view.show_routes {
                header.push(Span::raw(format!(" [{route}]")));
            }
            lines.push((LineKind::Header(route), nav, Line::from(header)));

            for pos in rows {
                let Some(key) = pos.column else {
                    let none = Span::styled("  (no streams yet)", Color::DarkGray);
                    lines.push((LineKind::Row, nav, Line::from(none)));
                    nav += 1;
                    continue;
                };
                let (run, row) = &latest[&key.stream_key()];
                let sample = row.row(0).expect("latest_row is one row");
                let (column, value) = (row.schema().columns().zip(sample.values()))
                    .nth(key.column_id.index())
                    .expect("the cursor's rows are the columns of the latest rows");

                let mut style = Style::default();
                let quiet = now.saturating_duration_since(run.last_seen());
                if quiet > stale_threshold(run.metadata().rate_hz()) {
                    style = style.add_modifier(Modifier::DIM);
                }
                let selected = match &self.drag {
                    Some(drag) if drag.moved => {
                        let (lo, hi) = drag.range();
                        (lo..=hi).contains(&nav)
                    }
                    _ => self.nav == nav,
                };
                if selected {
                    style = style.add_modifier(Modifier::BOLD | Modifier::REVERSED);
                }

                let stream = row.schema().stream().name();
                let marker = match self.slot_of(key) {
                    Some(slot) => Span::styled("▆", series_color(slot)),
                    None => Span::raw(" "),
                };
                let pipe = if current_stream == Some(key.stream_key()) {
                    Span::styled("┃ ", stream_color(stream))
                } else {
                    Span::styled("│ ", Color::DarkGray)
                };
                let desc = column.description();
                let pad = " ".repeat(desc_width - desc.len());
                let (text, number) = fmt_value(&value);
                let place = (key.stream_id.value(), key.column_id.value());
                let name = (names.iter())
                    .find(|names| (names.stream, names.column) == place)
                    .and_then(|names| names.label(value))
                    .map_or_else(String::new, |name| format!(" {name}"));
                let units = column.units();
                let color = value_color(&self.view.theme, stream, column.name(), number);
                let line = Line::from(vec![
                    marker,
                    pipe,
                    Span::styled(format!("{desc}{pad}"), style.fg(Color::Reset)),
                    Span::raw("  "),
                    Span::styled(text, style.fg(color)),
                    Span::raw(" "),
                    Span::styled(format!("{units:>units_width$}{name}"), style.fg(color)),
                ]);
                lines.push((LineKind::Row, nav, line));
                nav += 1;
            }
            lines.push((LineKind::Gap, nav - 1, Line::default()));
        }

        // The hit width of a line reaches the widest row, or the end of its
        // own text if that is further.
        let rows = lines.iter().filter(|(kind, ..)| *kind == LineKind::Row);
        let table_w = rows.map(|(.., line)| line.width()).max().unwrap_or(0);
        lines
            .into_iter()
            .map(|(kind, nav, line)| {
                let width = match kind {
                    LineKind::Gap => 0,
                    _ => line.width().max(table_w) as u16,
                };
                (line, LeftLine { kind, nav, width })
            })
            .unzip()
    }

    /// Draws the spectrum of each of `plotted`, or why there is none.
    fn render_fft(&mut self, f: &mut Frame, area: Rect, plotted: &[(usize, ColumnKey)]) {
        let secs = self.view.plot_window_seconds;
        self.fft_pipes
            .retain(|key, _| plotted.iter().any(|(_, plotted)| plotted == key));
        let mut series = Vec::new();
        let mut single_title = String::new();
        let mut missing = None;
        for &(slot, key) in plotted {
            let Some(run) = self.buffer.run(&key.stream_key()) else {
                continue;
            };
            let window = self.window_samples(run);
            let hz = run.metadata().rate_hz();
            let pipe = (self.fft_pipes.entry(key))
                .or_insert_with(|| ColumnProcessor::new(key, Welch::new(window, hz)));
            if pipe.op().window_samples() != window || pipe.op().sampling_hz() != hz {
                pipe.op_mut().configure(window, hz);
                pipe.invalidate();
            }
            let data = match pipe.catch_up(&self.buffer) {
                Ok(data) => data,
                Err(why) => {
                    missing = Some((why.clone(), hz));
                    continue;
                }
            };
            let log = |(hz, density): &(f64, f64)| (hz.log10(), density.log10());
            let points = data.points.iter().map(log).collect();
            let Some(one) = Series::new(run, key, slot, points) else {
                continue;
            };
            single_title = format!(
                "{} — {} ({secs:.1}s, FFT {} of {} samples, seg {}, hop {}) | Noise floor: {}",
                one.route,
                one.label,
                data.sample_count,
                data.total_sample_count,
                data.segment_size,
                data.hop_size,
                data.noise_floor
                    .map(|floor| format!("{floor:.3e} {}/√Hz", one.units))
                    // No estimate rather than a worse one: a spectrum too short or
                    // too contaminated to support a floor has no honest number to
                    // put here.
                    .unwrap_or_else(|| "—".to_string()),
            );
            series.push(one);
        }

        if series.is_empty() {
            let (title, message) = self.no_spectrum(missing);
            let block = Block::bordered().title(title);
            f.render_widget(Paragraph::new(message).block(block), area);
            return;
        }
        let units = shared_units(&series);
        let title = match series.len() {
            1 => single_title,
            count => format!("{count} channels FFT ({secs:.1}s) [{units}/√Hz]"),
        };
        let block = Block::bordered().title(title);
        let [[min_f, max_f], [min_d, max_d]] = bounds_union(&series);
        if !(min_f.is_finite() && max_f.is_finite() && min_d.is_finite() && max_d.is_finite()) {
            f.render_widget(Paragraph::new("No valid FFT data").block(block), area);
            return;
        }
        let y_pad = if (max_d - min_d) > 0.1 {
            (max_d - min_d) * 0.1
        } else {
            0.5
        };
        let x = self.axis("Freq [Hz] (log)".to_string(), [min_f, max_f], 5, true);
        let y_title = format!("Val [{units}/√Hz]");
        let y = self.axis(y_title, [min_d - y_pad, max_d + y_pad], 5, true);
        self.render_chart(f, area, block, &series, [x, y]);
    }

    /// Returns the title and the message of the FFT pane with no spectrum to
    /// show. `missing` is why the estimate for a channel gave none, with the
    /// rate it is sampled at in hertz.
    fn no_spectrum(&self, missing: Option<(NoSpectrum, f64)>) -> (String, String) {
        let Some((why, sampling_hz)) = missing else {
            return (
                "FFT unavailable - no channel selected".to_string(),
                "Select a stream column to plot FFT.".to_string(),
            );
        };
        match why {
            NoSpectrum::WaitingForSamples => (
                "Buffering FFT...".to_string(),
                "Waiting for samples in the selected window.".to_string(),
            ),
            NoSpectrum::TooFewSamples { have, need } => (
                format!("FFT unavailable - {} samples needed", need),
                format!(
                    "Current FFT buffer has {} of {} samples. At {:.3} Hz, current window is {:.1}s.",
                    have, need, sampling_hz, self.view.plot_window_seconds
                ),
            ),
            NoSpectrum::InvalidSampleRate => (
                "FFT unavailable - invalid sample rate".to_string(),
                format!("The stream reports {} Hz.", sampling_hz),
            ),
            NoSpectrum::NoValidFrequencyBins { sample_count } => (
                "FFT unavailable - no valid frequency bins".to_string(),
                format!(
                    "Welch produced no positive finite bins from {} samples at {:.3} Hz.",
                    sample_count, sampling_hz
                ),
            ),
            other => ("FFT unavailable".to_string(), format!("{:?}", other)),
        }
    }

    /// Draws every plotted channel over one shared wall-clock window
    /// `[t_end - window, t_end]`, where `t_end` is the newest sample across
    /// the plotted channels. A lagging channel stops short of the right edge.
    /// Each is decimated for the width of the screen.
    fn render_plot(&mut self, f: &mut Frame, area: Rect, plotted: &[(usize, ColumnKey)]) {
        let secs = self.view.plot_window_seconds;
        let t_end = (plotted.iter())
            .filter_map(|(_, key)| self.buffer.run(&key.stream_key())?.last_timestamp())
            .fold(f64::NEG_INFINITY, f64::max);
        let t_start = t_end - secs;
        let buckets = (f.area().width as usize * PLOT_POINTS_PER_CELL).max(MIN_PLOT_BUCKETS);

        self.plot_pipes
            .retain(|key, _| plotted.iter().any(|(_, plotted)| plotted == key));
        let mut series = Vec::new();
        for &(slot, key) in plotted {
            let Some(run) = self.buffer.run(&key.stream_key()) else {
                continue;
            };
            let ratio = self.window_samples(run).div_ceil(buckets);
            let pipe = self.plot_pipes.entry(key).or_insert_with(|| {
                ColumnProcessor::new(key, Fpcs::new(1, MAX_PLOT_WINDOW_SECONDS * 1.25))
            });
            if ratio != pipe.op().ratio() {
                pipe.op_mut().set_ratio(ratio);
                pipe.invalidate();
            }
            let points = pipe.catch_up(&self.buffer);
            let start = points.partition_point(|&(t, _)| t < t_start);
            let end = points.partition_point(|&(t, _)| t <= t_end);
            if start < end {
                series.extend(Series::new(run, key, slot, points[start..end].to_vec()));
            }
        }

        let title = match series.as_slice() {
            [] => {
                let block = Block::bordered().title(format!("Plot ({secs:.1}s)"));
                f.render_widget(Paragraph::new("Buffering...").block(block), area);
                return;
            }
            [one] => format!("{} — {} ({secs:.1}s)", one.route, one.label),
            many => format!("{} channels ({secs:.1}s)", many.len()),
        };
        let block = Block::bordered()
            .title(title)
            .border_type(BorderType::Rounded);
        let [_, [min_v, max_v]] = bounds_union(&series);
        let pad = if (max_v - min_v).abs() > 1e-10 {
            (max_v - min_v) * 0.4
        } else {
            1.0
        };
        let x = self.axis("Time [s]".to_string(), [t_start, t_end], 3, false);
        let y_title = format!("Value [{}]", shared_units(&series));
        let y = self.axis(y_title, [min_v - pad, max_v + pad], 5, false);
        self.render_chart(f, area, block, &series, [x, y]);
    }

    /// Returns an axis over `bounds` with `count` evenly spaced labels,
    /// right-aligned to a shared width. The bounds of a `log` axis are base
    /// 10 logarithms. Every label of it uses one notation, chosen from the
    /// axis maximum.
    fn axis(&self, title: String, bounds: [f64; 2], count: usize, log: bool) -> Axis<'static> {
        let precision = self.view.axis_precision;
        let [min, max] = bounds;
        let value = |at: f64| if log { 10f64.powf(at) } else { at };
        let use_scientific = log && !(0.01..1000.0).contains(&value(max));
        let step = (max - min) / ((count - 1) as f64);
        let labels = (0..count).map(|i| {
            let v = value(min + i as f64 * step);
            let label = if use_scientific {
                format!("{v:.precision$e}")
            } else {
                format!("{v:.precision$}")
            };
            format!("{label:>10}")
        });
        Axis::default().title(title).bounds(bounds).labels(labels)
    }

    /// Draws a line for each of `series` in `block`, over the axes `x` and
    /// `y`.
    fn render_chart(
        &self,
        f: &mut Frame,
        area: Rect,
        block: Block,
        series: &[Series],
        [x, y]: [Axis; 2],
    ) {
        let datasets = series.iter().map(|one| {
            let name = if self.view.show_routes {
                format!("{} [{}]", one.label, one.route)
            } else {
                one.label.clone()
            };
            Dataset::default()
                .name(name)
                .marker(symbols::Marker::Braille)
                .style(series_color(one.slot))
                .graph_type(GraphType::Line)
                .data(&one.points)
        });
        let chart = Chart::new(datasets.collect())
            .block(block)
            // The legend hides only when it cannot fit in the graph area at
            // all. Tighter limits let long names, such as route suffixes,
            // blank it. The `l` key toggles it.
            .hidden_legend_constraints((Constraint::Percentage(100), Constraint::Percentage(100)))
            .legend_position(self.view.show_legend.then_some(LegendPosition::default()))
            .x_axis(x)
            .y_axis(y);
        f.render_widget(chart, area);
    }

    fn render_footer(&mut self, f: &mut Frame, area: Rect) {
        if self.console.is_open() {
            return (self.console).render(f, area, self.current_route());
        }
        let mut block = Block::default()
            .borders(Borders::TOP)
            .border_style(Color::DarkGray);
        let mut lines = vec![help_line(Span::raw("  "), &[("h", "Toggle Footer")])];
        if self.view.show_footer {
            block = block.title(Span::styled(" Controls ", Modifier::BOLD));
            let mut navigation = vec![("↑ ↓", "All  "), ("← →", "Streams  ")];
            if self.routes.len() > 1 {
                navigation.push(("Tab Shift+Tab", "Devices"));
            }
            let toggle = [
                ("Enter", "Plot  "),
                ("Space", "Pin Series  "),
                ("f", "FFT  "),
                ("h", "Footer  "),
                ("r", "Routes  "),
                ("l", "Legend "),
                (":", "Cmd"),
            ];
            let plot = [
                ("+ -", "Window (0.5s, Shift 5s or 30s)  "),
                ("[ ]", "Plot Width  "),
                ("< >", "Plot Precision"),
            ];
            let groups: [(&str, Color, &[KeyHelp]); 5] = [
                ("Navigation", Color::Cyan, &navigation),
                ("Toggle", Color::Green, &toggle),
                ("Plot", Color::Yellow, &plot),
                ("Scroll", Color::Magenta, &[("Home End PgUp PgDn", "")]),
                ("Quit", Color::Red, &[("q", "/ "), ("Ctrl+C", "Quit")]),
            ];
            let line = |(group, color, help)| {
                let group = Span::styled(format!("  {group:<12}"), (color, Modifier::BOLD));
                help_line(group, help)
            };
            lines = groups.map(line).to_vec();
        }
        f.render_widget(Paragraph::new(lines).block(block), area);
    }
}

/// Keys with a space between them, and the words for what they do with the
/// space after them.
type KeyHelp = (&'static str, &'static str);

/// Returns a line of the footer, `head` and then the keys and words of
/// `help`.
fn help_line(head: Span<'static>, help: &[KeyHelp]) -> Line<'static> {
    let mut spans = vec![head];
    for (keys, words) in help {
        for key in keys.split(' ') {
            let style = (Color::White, Color::DarkGray, Modifier::BOLD);
            spans.push(Span::styled(format!(" {key} "), style));
            spans.push(Span::raw(" "));
        }
        spans.push(Span::raw(*words));
    }
    Line::from(spans)
}

/// Returns the plot window one coarse step up or down from `window`. The
/// step is 30 s where the window stays at 60 s or more, else 5 s.
fn coarse_window(window: f64, up: bool) -> f64 {
    let wide = if up { window >= 60.0 } else { window >= 90.0 };
    let step = if wide { 30.0 } else { 5.0 };
    let next = if up { window + step } else { window - step };
    next.clamp(MIN_PLOT_WINDOW_SECONDS, MAX_PLOT_WINDOW_SECONDS)
}

/// Returns how long a stream at `rate` samples per second may go quiet
/// before it is stale.
fn stale_threshold(rate: f64) -> Duration {
    let period_ms = if rate > 0.0 { 1000.0 / rate } else { 0.0 };
    Duration::from_millis((period_ms * 2.0).max(1200.0) as u64)
}

fn stream_color(name: &str) -> Color {
    use std::hash::{Hash, Hasher};
    const PALETTE: [Color; 10] = [
        Color::Cyan,
        Color::Green,
        Color::Yellow,
        Color::Blue,
        Color::Magenta,
        Color::LightRed,
        Color::LightGreen,
        Color::LightBlue,
        Color::LightMagenta,
        Color::LightCyan,
    ];
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    name.hash(&mut hasher);
    PALETTE[(hasher.finish() % PALETTE.len() as u64) as usize]
}

/// Returns the units all of `series` have, or `mixed`.
fn shared_units(series: &[Series]) -> &str {
    let units = &series[0].units;
    if series.iter().all(|one| one.units == *units) {
        units
    } else {
        "mixed"
    }
}

/// Returns the least and greatest x of the points of `series`, and then y.
fn bounds_union(series: &[Series]) -> [[f64; 2]; 2] {
    let mut bounds = [[f64::INFINITY, f64::NEG_INFINITY]; 2];
    for &(x, y) in series.iter().flat_map(|one| &one.points) {
        for ([min, max], at) in bounds.iter_mut().zip([x, y]) {
            (*min, *max) = (min.min(at), max.max(at));
        }
    }
    bounds
}

fn fmt_value(v: &ColumnData) -> (String, f64) {
    match (v, v.try_as_f64()) {
        (ColumnData::F32(_) | ColumnData::F64(_), Some(x)) => (format!("{:15.4}", x), x),
        (_, x) => (format!("{:>15}", v.to_string()), x.unwrap_or(f64::NAN)),
    }
}

fn load_theme(path: &str) -> io::Result<Theme> {
    let doc = DocumentMut::from_str(&std::fs::read_to_string(path)?)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let mut theme = Theme::new();
    for (k, v) in doc.get_values() {
        if let Value::InlineTable(it) = v {
            let col = k.iter().map(|k| k.get()).collect::<Vec<_>>().join(".");
            let cold = get_num(it, "cold");
            let min = cold.or_else(|| get_num(it, "min"));
            let max = get_num(it, "hot").or_else(|| get_num(it, "max"));
            let range = min.unwrap_or(f64::NEG_INFINITY)..=max.unwrap_or(f64::INFINITY);
            theme.insert(col, (range, cold.is_some()));
        }
    }
    Ok(theme)
}

fn get_num(it: &InlineTable, k: &str) -> Option<f64> {
    it.get(k)
        .and_then(|v| v.as_float().or(v.as_integer().map(|i| i as f64)))
}

impl Screen for Monitor {
    fn console(&mut self) -> &mut RpcConsole {
        &mut self.console
    }

    fn rpc_default(&self) -> DeviceRoute {
        self.current_route()
    }

    fn on_batch(&mut self, batch: SampleBatch) {
        self.buffer.process_batch(&batch);
    }

    fn on_routes(&mut self, routes: &[DeviceRoute]) {
        self.routes.extend(routes);
        self.routes.sort();
        self.routes.dedup();
    }

    fn on_presence(&mut self, route: DeviceRoute, presence: Presence) {
        self.device_presence.insert(route, presence);
    }

    fn on_metadata(&mut self, route: DeviceRoute, metadata: MetadataState) {
        if let MetadataState::Ready(snapshot) = metadata {
            self.device_metadata.insert(route, snapshot);
        }
    }

    // Monitor keeps no log to report a lag in.
    fn on_lagged(&mut self, _error: RecvError) {}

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

pub fn run_monitor(cli: MonitorCli) -> eyre::Result<()> {
    use eyre::WrapErr;

    let connection = Connection::open(&cli.tio.root)?;
    let parent_route = cli.tio.route;

    // One connection: the library pumps samples, cloned trees call.
    let tree = connection.tree(parent_route);
    let tree = cli
        .depth
        .map_or_else(|| tree.clone(), |depth| tree.to_depth(depth));

    let mut monitor = Monitor::new(parent_route, RpcConsole::new(tree.clone()));
    if let Some(path) = &cli.colors {
        monitor.view.theme =
            load_theme(path).wrap_err_with(|| format!("could not load theme file {}", path))?;
    }
    tui::run(&tree, u64::from(cli.fps), &mut monitor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use twinleaf::{ColumnId, StreamId};

    /// A step to another stream or device goes round the ends, passes over a
    /// device with no stream and lands on the nearest column.
    #[test]
    fn a_step_across_streams_or_devices_keeps_to_the_nearest_column() {
        // The device, the stream and its number of columns.
        let streams = [(0, 0, 3), (0, 1, 1), (1, 0, 0), (2, 0, 2), (2, 1, 2)];
        let rows = streams.into_iter().flat_map(|(hop, stream_idx, columns)| {
            let route = DeviceRoute::from_hops(&[hop]).unwrap();
            let id = StreamId::new(stream_idx as u8 + 1);
            let key = move |column| ColumnKey::new(route, id, ColumnId::new(column));
            (0..columns.max(1)).map(move |column| NavPos {
                route,
                stream_idx,
                column: (columns > 0).then(|| key(column)),
            })
        });
        let rows: Vec<NavPos> = rows.collect();
        let steps = [
            (2, [[8, 3], [6, 4]]),
            (4, [[4, 4], [0, 5]]),
            (5, [[3, 7], [4, 0]]),
            (8, [[6, 1], [4, 3]]),
        ];
        for (at, to) in steps {
            let stream = [true, false].map(|back| next_group(&rows, at, back, NavPos::stream));
            let device =
                [true, false].map(|back| next_group(&rows, at, back, |pos| Some(pos.route)));
            assert_eq!([stream, device], to, "from row {at}");
        }
    }

    #[test]
    fn a_coarse_step_is_thirty_seconds_from_a_minute_up() {
        let steps = [(55.0, true, 60.0), (60.0, true, 90.0), (90.0, false, 60.0)];
        let ends = [(60.0, false, 55.0), (300.0, true, 300.0), (0.5, false, 0.5)];
        for (window, up, next) in steps.into_iter().chain(ends) {
            assert_eq!(coarse_window(window, up), next, "{window} up {up}");
        }
    }
}
