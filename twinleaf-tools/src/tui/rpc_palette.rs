//! The interactive RPC palette that [`RpcConsole`](super::RpcConsole) holds.
//!
//! The console hands key and mouse events to [`RpcPalette::handle_key`] and
//! [`RpcPalette::handle_mouse`], and draws the palette with
//! [`RpcPalette::render`]. The palette answers each event with a
//! [`PaletteEvent`], which asks the console to make a call, switch routes or
//! close.

use std::cmp::Reverse;
use std::ops::Range;
use std::time::{Duration, Instant};

use super::rpc_console::RouteRpcState;
use crate::tui::scroll::{follow_scroll, render_scrollbar, wheel_scroll, NAV_MARGIN};
use nucleo_matcher::{Matcher, Utf32Str};
use ratatui::{
    crossterm::event::{
        KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
    },
    layout::{Constraint, Layout, Margin, Position, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, Paragraph},
    Frame,
};
use tui_prompts::{State, TextState};
use twinleaf::device::rpc::{RpcMetaExt, RpcRegistry, RpcValueType, RpcValueTypeExt};
use twinleaf::DeviceRoute;

const RPCLIST_MAX_LEN: usize = 12;
/// The close hint in the title of the input block. Clicking it closes the
/// palette.
const CLOSE_HINT: &str = " <Esc/Ctrl+C> ";

#[derive(Debug, Clone)]
pub struct RpcReq {
    pub route: DeviceRoute,
    pub meta: Option<u16>,
    pub method: String,
    pub arg: Option<String>,
    pub req_type: Option<RpcValueType>,
    pub rep_type: Option<RpcValueType>,
}

/// The call a line of input asks for.
#[derive(Default)]
struct ParsedLine<'a> {
    method: Option<&'a str>,
    args: Vec<&'a str>,
    req_type: Option<RpcValueType>,
    rep_type: Option<RpcValueType>,
    bad_type: Option<String>,
    /// The style of each token after the method, which shows what the token
    /// is taken as.
    styles: Vec<(Range<usize>, Style)>,
}

fn parse_palette_line(line: &str) -> ParsedLine<'_> {
    let mut at = 0;
    let mut tokens = (line.split_inclusive(char::is_whitespace)).filter_map(|piece| {
        let (start, token) = (at, piece.trim_end());
        at += piece.len();
        (!token.is_empty()).then_some((start..start + token.len(), token))
    });
    let mut parsed = ParsedLine::default();
    while let Some((range, token)) = tokens.next() {
        if parsed.method.is_none() {
            parsed.method = Some(token);
        } else if !["-t", "--req-type", "-T", "--rep-type"].contains(&token) {
            parsed.styles.push((range, Color::Green.into()));
            parsed.args.push(token);
        } else {
            let flag = (Color::Magenta, Modifier::DIM);
            parsed.styles.push((range, flag.into()));
            let Some((range, name)) = tokens.next() else {
                parsed.bad_type = Some(format!("{token} needs a type"));
                break;
            };
            parsed.styles.push((range, Color::Magenta.into()));
            match RpcValueType::from_name(name) {
                None => parsed.bad_type = Some(name.to_string()),
                kind if ["-t", "--req-type"].contains(&token) => parsed.req_type = kind,
                kind => parsed.rep_type = kind,
            }
        }
    }
    parsed
}

/// The outcome of [`RpcPalette::handle_key`]. It tells the host to dispatch
/// an RPC, switch routes, exit palette mode, or do nothing.
pub enum PaletteEvent {
    Consumed,
    Submit(RpcReq),
    SelectRoute(DeviceRoute),
    Exit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Zone {
    Empty,
    RpcName,
    Arg,
}

/// What the list of the palette is of, which decides what the keys do.
#[derive(Default)]
enum Mode {
    /// The RPCs that match the input. Next to an argument, it is the
    /// signature of the RPC.
    #[default]
    Rpcs,
    /// The commands submitted that contain `query`, which Ctrl+R opens.
    History { query: String, selected: usize },
    /// The device routes, which Left on empty input opens.
    Routes {
        routes: Vec<DeviceRoute>,
        selected: usize,
        /// Index of the first visible row.
        scroll: usize,
    },
}

/// Screen geometry captured during `render` for mouse hit-testing.
/// Zero-sized rects mean the element isn't currently shown.
#[derive(Debug, Default)]
struct HitZones {
    /// The list, of suggestions, or of routes if `list_routes`.
    list: Rect,
    list_routes: bool,
    /// First visible row of the rendered list.
    list_start: usize,
    /// How many rows a list has room for.
    list_rows: usize,
    /// The `[route]` prefix in the input line.
    route: Rect,
    /// The `CLOSE_HINT` title.
    close: Rect,
}

/// What the mouse can be over in the [`HitZones`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spot {
    /// A row of the list, by its index among all of them.
    Row(usize),
    Route,
    Close,
}

struct Suggestion {
    name: String,
    /// The characters of `name` that match the input.
    positions: Vec<u32>,
}

#[derive(Default)]
pub struct RpcPalette {
    input: TextState<'static>,
    mode: Mode,
    suggestions: Vec<Suggestion>,
    selected: usize,
    scroll: usize,
    /// The input before each suggestion was accepted, and the name accepted,
    /// which is selected again when the input is restored.
    undo_stack: Vec<(String, String)>,
    /// The commands submitted, oldest first.
    history: Vec<String>,
    last_rpc_result: Option<(String, Color)>,
    in_flight: bool,
    matcher: Matcher,
    zones: HitZones,
    hover: Option<Spot>,
    last_click: Option<(Instant, usize)>,
}

impl RpcPalette {
    /// Drops the route picker, the undo stack and the hover highlight. Call
    /// it when leaving RPC mode.
    pub fn exit(&mut self) {
        if let Mode::Routes { .. } = self.mode {
            self.mode = Mode::Rpcs;
        }
        self.undo_stack.clear();
        self.clear_hover();
    }

    /// Drops the hover highlight. Call it when the mouse leaves the palette.
    pub fn clear_hover(&mut self) {
        self.hover = None;
    }

    /// Returns the number of suggestion rows to display, without borders. An
    /// open sub-picker sets it.
    pub fn suggestion_rows(&self) -> u16 {
        let len = match &self.mode {
            Mode::History { query, .. } => matching(&self.history, query).len(),
            Mode::Routes { routes, .. } => routes.len(),
            Mode::Rpcs if self.current_zone() == Zone::Arg => 1,
            Mode::Rpcs => self.suggestions.len(),
        };
        len.clamp(1, RPCLIST_MAX_LEN) as u16
    }

    pub fn last_rpc_command(&self) -> &str {
        let line = self.history.last().map_or("", String::as_str);
        line.split_whitespace().next().unwrap_or("")
    }

    pub fn set_rpc_result(&mut self, msg: String, color: Color) {
        self.last_rpc_result = Some((msg, color));
        self.in_flight = false;
    }

    /// Handles a key event. The host calls this for every key while the
    /// palette is active. Readline-style edits that the palette does not
    /// handle go to the underlying [`TextState`].
    pub fn handle_key(
        &mut self,
        key: KeyEvent,
        registry: Option<&RpcRegistry>,
        route: DeviceRoute,
        available_routes: &[DeviceRoute],
    ) -> PaletteEvent {
        if key.kind != KeyEventKind::Press {
            return PaletteEvent::Consumed;
        }
        let ctrl = key.modifiers == KeyModifiers::CONTROL;
        // Ctrl+C exits the palette regardless of sub-mode.
        if ctrl && key.code == KeyCode::Char('c') {
            return PaletteEvent::Exit;
        }
        match self.mode {
            Mode::Rpcs => {}
            Mode::History { .. } => return self.handle_history_key(key, registry),
            Mode::Routes { .. } => return self.handle_route_key(key),
        }
        match (key.code, self.current_zone()) {
            (KeyCode::Char('r'), _) if ctrl => {
                let query = String::new();
                self.mode = Mode::History { query, selected: 0 };
            }
            (KeyCode::Esc, Zone::Empty) => return PaletteEvent::Exit,
            (KeyCode::Esc, _) => {
                self.undo_stack.clear();
                self.set_input(String::new(), registry);
            }
            (KeyCode::Up | KeyCode::Down | KeyCode::PageUp | KeyCode::PageDown, zone) => {
                if zone != Zone::Arg {
                    self.move_selection(key.code);
                }
            }
            (KeyCode::Left, Zone::Empty) => self.open_route_picker(available_routes, route),
            (KeyCode::Left, Zone::RpcName) => {
                // Repeated, it takes `dev.foo.bar` to `dev.foo.`, then to
                // `dev.`, then to an empty input.
                if !self.pop_undo(registry) {
                    let input = self.input.value();
                    let segments = input.strip_suffix('.').unwrap_or(input);
                    let kept = segments.rfind('.').map_or("", |dot| &input[..=dot]);
                    self.set_input(kept.to_string(), registry);
                }
            }
            (KeyCode::Left, Zone::Arg) => {
                let (name, arg) = self.input.value().split_once(' ').unwrap_or_default();
                let (name, has_arg) = (name.to_string(), !arg.trim().is_empty());
                if has_arg || !self.pop_undo(registry) {
                    self.set_input(name, registry);
                }
            }
            (KeyCode::Enter, Zone::Arg) => {
                let line = self.input.value().to_string();
                return self.submit(line, registry, route);
            }
            (
                KeyCode::Right | KeyCode::Tab | KeyCode::Char(' ') | KeyCode::Enter,
                Zone::Empty | Zone::RpcName,
            ) => self.commit_to_arg(registry),
            (KeyCode::Right | KeyCode::Tab | KeyCode::Char(' '), Zone::Arg) => {
                self.input.handle_key_event(key);
            }
            _ => {
                self.input.handle_key_event(key);
                self.update_suggestions(registry);
            }
        }
        PaletteEvent::Consumed
    }

    fn handle_history_key(
        &mut self,
        key: KeyEvent,
        registry: Option<&RpcRegistry>,
    ) -> PaletteEvent {
        let Mode::History { query, selected } = &mut self.mode else {
            return PaletteEvent::Consumed;
        };
        match key.code {
            KeyCode::Esc => {
                self.mode = Mode::Rpcs;
                return PaletteEvent::Consumed;
            }
            KeyCode::Enter => {
                let line = matching(&self.history, query).into_iter().nth(*selected);
                if let Some(line) = line.map(str::to_string) {
                    self.mode = Mode::Rpcs;
                    self.set_input(line, registry);
                }
                return PaletteEvent::Consumed;
            }
            KeyCode::Up => *selected = selected.saturating_sub(1),
            KeyCode::Down => *selected += 1,
            KeyCode::Backspace => {
                query.pop();
            }
            KeyCode::Char(c) if KeyModifiers::SHIFT.contains(key.modifiers) => query.push(c),
            _ => {}
        }
        let last = matching(&self.history, query).len().saturating_sub(1);
        *selected = (*selected).min(last);
        PaletteEvent::Consumed
    }

    fn handle_route_key(&mut self, key: KeyEvent) -> PaletteEvent {
        let Mode::Routes {
            routes,
            selected,
            scroll,
        } = &mut self.mode
        else {
            return PaletteEvent::Consumed;
        };
        match key.code {
            KeyCode::Esc => self.mode = Mode::Rpcs,
            KeyCode::Enter | KeyCode::Right => {
                let route = routes[*selected];
                self.mode = Mode::Rpcs;
                return PaletteEvent::SelectRoute(route);
            }
            KeyCode::Up | KeyCode::Down => {
                *selected = match key.code {
                    KeyCode::Up => selected.saturating_sub(1),
                    _ => (*selected + 1).min(routes.len() - 1),
                };
                let rows = self.zones.list_rows;
                *scroll = follow_scroll(*scroll, *selected, rows, routes.len(), NAV_MARGIN);
            }
            _ => {}
        }
        PaletteEvent::Consumed
    }

    /// Handles a mouse event. The host calls this for mouse events within the
    /// palette's rendered area while the palette is active.
    pub fn handle_mouse(
        &mut self,
        mouse: MouseEvent,
        registry: Option<&RpcRegistry>,
        route: DeviceRoute,
        available_routes: &[DeviceRoute],
    ) -> PaletteEvent {
        let at = Position::new(mouse.column, mouse.row);
        self.hover = self.spot_at(at);
        // The history picker (Ctrl+R) is out of scope for mouse support.
        if let Mode::History { .. } = self.mode {
            return PaletteEvent::Consumed;
        }
        let suggesting = registry.is_some() && self.current_zone() != Zone::Arg;
        match (mouse.kind, self.hover) {
            (MouseEventKind::ScrollUp | MouseEventKind::ScrollDown, _) => {
                let (scroll, len) = match &mut self.mode {
                    Mode::Routes { routes, scroll, .. } => (scroll, routes.len()),
                    _ if suggesting => (&mut self.scroll, self.suggestions.len()),
                    _ => return PaletteEvent::Consumed,
                };
                let down = mouse.kind == MouseEventKind::ScrollDown;
                *scroll = wheel_scroll(*scroll, down, self.zones.list_rows, len);
                self.zones.list_start = *scroll;
                self.hover = self.spot_at(at);
            }
            (MouseEventKind::Down(MouseButton::Left), Some(spot)) => match (spot, &self.mode) {
                (Spot::Close, _) => return PaletteEvent::Exit,
                // A second click on the route button cancels the picker, like Esc.
                (Spot::Route, Mode::Routes { .. }) => self.mode = Mode::Rpcs,
                (Spot::Route, _) => self.open_route_picker(available_routes, route),
                (Spot::Row(row), Mode::Routes { routes, .. }) if self.zones.list_routes => {
                    let route = routes[row];
                    self.mode = Mode::Rpcs;
                    return PaletteEvent::SelectRoute(route);
                }
                (Spot::Row(row), Mode::Rpcs) if suggesting && !self.zones.list_routes => {
                    return self.click_suggestion(row, registry, route);
                }
                _ => {}
            },
            _ => {}
        }
        PaletteEvent::Consumed
    }

    /// Returns what is at `at` in the geometry of the last render. A row that
    /// is gone from its list since does not count.
    fn spot_at(&self, at: Position) -> Option<Spot> {
        let zones = &self.zones;
        if zones.route.contains(at) {
            return Some(Spot::Route);
        }
        if zones.close.contains(at) {
            return Some(Spot::Close);
        }
        let len = match (&self.mode, zones.list_routes) {
            (_, false) => self.suggestions.len(),
            (Mode::Routes { routes, .. }, true) => routes.len(),
            (_, true) => 0,
        };
        let row = zones.list_start + usize::from(at.y.checked_sub(zones.list.y)?);
        (zones.list.contains(at) && row < len).then_some(Spot::Row(row))
    }

    /// Selects the clicked suggestion row and leaves the input text as it is.
    /// A second click on the same row within 400 ms submits it with no
    /// argument.
    fn click_suggestion(
        &mut self,
        row: usize,
        registry: Option<&RpcRegistry>,
        route: DeviceRoute,
    ) -> PaletteEvent {
        self.selected = row;
        let now = Instant::now();
        match self.last_click.take() {
            Some((then, prev))
                if prev == row && now.duration_since(then) < Duration::from_millis(400) =>
            {
                self.submit(self.suggestions[row].name.clone(), registry, route)
            }
            _ => {
                self.last_click = Some((now, row));
                PaletteEvent::Consumed
            }
        }
    }

    fn current_zone(&self) -> Zone {
        match self.input.value() {
            "" => Zone::Empty,
            input if input.contains(' ') => Zone::Arg,
            _ => Zone::RpcName,
        }
    }

    fn rpc_name_part(&self) -> &str {
        let input = self.input.value();
        input.split_whitespace().next().unwrap_or("")
    }

    /// Puts `value` in the input, with the cursor after it.
    fn set_input(&mut self, value: String, registry: Option<&RpcRegistry>) {
        self.input = TextState::new().with_value(value);
        self.input.move_end();
        self.update_suggestions(registry);
    }

    fn open_route_picker(&mut self, routes: &[DeviceRoute], current: DeviceRoute) {
        if routes.is_empty() {
            return;
        }
        let selected = routes.iter().position(|&r| r == current).unwrap_or(0);
        let rows = self.zones.list_rows;
        self.mode = Mode::Routes {
            routes: routes.to_vec(),
            selected,
            scroll: follow_scroll(0, selected, rows, routes.len(), NAV_MARGIN),
        };
    }

    /// Renders the palette into `area`. The caller reserves its vertical
    /// space, sized from [`Self::suggestion_rows`].
    pub fn render(
        &mut self,
        f: &mut Frame,
        area: Rect,
        route: DeviceRoute,
        rpc: &RouteRpcState,
        blink: bool,
    ) {
        self.zones = HitZones {
            list_rows: RPCLIST_MAX_LEN.min(area.height.saturating_sub(5).into()),
            ..HitZones::default()
        };
        let [list, result, input] = Layout::vertical([
            Constraint::Max(self.suggestion_rows() + 2),
            Constraint::Length(area.height.saturating_sub(1).min(1)),
            Constraint::Length(if area.height > 2 { 2 } else { 1 }),
        ])
        .areas(area);
        let spinner = if blink { "◐" } else { "◑" };

        self.render_list(f, list, rpc, spinner);
        if let Some((msg, color)) = &self.last_rpc_result {
            let mut spans = Vec::new();
            if self.in_flight {
                spans.extend([Span::styled(spinner, *color), Span::raw(" ")]);
            }
            spans.push(Span::styled(msg, (*color, Modifier::BOLD)));
            f.render_widget(Paragraph::new(Line::from(spans)), result);
        }
        self.render_input(f, input, route, rpc.registry(), blink);
    }

    /// Draws the list of the mode in its box.
    fn render_list(&mut self, f: &mut Frame, area: Rect, rpc: &RouteRpcState, spinner: &str) {
        let (registry, rows) = (rpc.registry(), self.zones.list_rows);
        let (loading_message, status) = rpc.status();
        let window = |scroll: usize, len: usize| {
            let start = scroll.min(len.saturating_sub(rows));
            start..(start + rows).min(len)
        };
        let hovered = |row| self.hover == Some(Spot::Row(row));
        // The first row shown, in a list that the mouse can use.
        let mut list_start = None;
        let (title, keys, lines): (String, String, Vec<Line>) = match &self.mode {
            Mode::History { query, selected } => {
                let found = matching(&self.history, query).into_iter().take(rows);
                let line = |(row, line)| Line::styled(line, row_style(row == *selected, false));
                let mut lines: Vec<Line> = found.enumerate().map(line).collect();
                if lines.is_empty() {
                    let none = match self.history.is_empty() {
                        true => "(no history yet)",
                        false => "(no matches)",
                    };
                    lines.push(Span::styled(none, Color::DarkGray).into());
                }
                (format!(" History: {query}▏"), " ↑ | ↓ | Esc ".into(), lines)
            }
            Mode::Routes {
                routes,
                selected,
                scroll,
            } => {
                let shown = window(*scroll, routes.len());
                list_start = Some(shown.start);
                let style = |row| row_style(row == *selected, hovered(row));
                let line = |row: usize| Line::styled(routes[row].to_string(), style(row));
                let lines = shown.map(line).collect();
                (" Routes ".into(), " ↑ | ↓ | Enter ".into(), lines)
            }
            Mode::Rpcs if self.current_zone() == Zone::Arg => {
                let name = self.rpc_name_part();
                let signature = rpc_signature(registry, name);
                let line = Line::from(vec![
                    Span::styled(name, Modifier::BOLD),
                    Span::raw("  "),
                    Span::styled(signature, (Color::DarkGray, Modifier::DIM)),
                ]);
                let keys = " Enter | ← clear ".into();
                (" Argument ".into(), keys, vec![line])
            }
            Mode::Rpcs => {
                let lines = if registry.is_some() {
                    let shown = window(self.scroll, self.suggestions.len());
                    list_start = Some(shown.start);
                    let line = |row| self.suggestion_line(row, hovered(row), rpc);
                    shown.map(line).collect()
                } else {
                    let message = Span::raw(format!(" {loading_message}"));
                    vec![vec![Span::styled(spinner, Color::Cyan), message].into()]
                };
                let keys = match status {
                    "" => " ↑ | ↓ | ^R ".into(),
                    status => format!(" {status} | ↑ | ↓ | ^R "),
                };
                (" RPCs ".into(), keys, lines)
            }
        };
        let block = Block::bordered()
            .title(title)
            .title(Line::from(keys).right_aligned());
        let inner = block.inner(area);
        f.render_widget(List::new(lines).block(block), area);

        if let Some(start) = list_start {
            self.zones.list = inner;
            self.zones.list_routes = matches!(self.mode, Mode::Routes { .. });
            self.zones.list_start = start;
            if !self.zones.list_routes {
                let area = area.inner(Margin::new(0, 1));
                render_scrollbar(f, area, start, rows, self.suggestions.len());
            }
        }
    }

    /// Returns one suggestion row with fuzzy-match highlights and, when
    /// known, the registry's permission and type signature and the setting's
    /// value trailing in dim.
    fn suggestion_line(&self, row: usize, hovered: bool, rpc: &RouteRpcState) -> Line<'_> {
        let Suggestion { name, positions } = &self.suggestions[row];
        let letters = name.chars().enumerate().map(|(i, ch)| {
            let style = match positions.binary_search(&(i as u32)) {
                Ok(_) => (Color::Cyan, Modifier::BOLD).into(),
                Err(_) => row_style(row == self.selected, hovered),
            };
            Span::styled(ch.to_string(), style)
        });
        let mut spans: Vec<Span> = letters.collect();

        // DarkGray fg would vanish on the DarkGray hover tint.
        let (style, tint) = match hovered {
            true => (Modifier::DIM.into(), Style::new().bg(Color::DarkGray)),
            false => (Style::from((Color::DarkGray, Modifier::DIM)), Style::new()),
        };
        let signature = rpc_signature(rpc.registry(), name);
        if !signature.is_empty() {
            spans.extend([Span::raw("  "), Span::styled(signature, style)]);
        }
        let desc = rpc.registry().and_then(|registry| registry.find(name));
        let value = rpc.settings().and_then(|settings| settings.get(name));
        let value = (desc.zip(value))
            .and_then(|(desc, value)| desc.meta.text_type().decode(value).ok())
            .map(|value| Span::styled(format!("  = {}", value.to_text()), style));
        spans.extend(value);
        Line::from(spans).style(tint)
    }

    /// Draws the input line, below its title when `area` has room for one.
    fn render_input(
        &mut self,
        f: &mut Frame,
        area: Rect,
        route: DeviceRoute,
        registry: Option<&RpcRegistry>,
        blink: bool,
    ) {
        let input = self.input.value();
        let picked = match &self.mode {
            Mode::Routes {
                routes, selected, ..
            } => Some(routes[*selected]),
            _ => None,
        };
        let route_style: Style = match self.hover {
            _ if picked.is_some() => (Color::Cyan, Modifier::BOLD).into(),
            Some(Spot::Route) => (Color::Blue, Modifier::BOLD).into(),
            _ => Color::Blue.into(),
        };
        let route = format!("[{}] ", picked.unwrap_or(route));
        let route_width = route.len() as u16;
        let mut spans = vec![Span::styled(route, route_style)];

        // The first space acts as the rpc/arg boundary; render it as a visible
        // separator. Each token is then styled by its parsed role so the colors
        // match exactly what `submit` will send.
        let boundary = input.find(' ');
        let styles = parse_palette_line(input).styles;
        let cursor = self.input.position().min(input.len());
        for (i, ch) in input.char_indices().chain([(input.len(), ' ')]) {
            let token = styles.iter().find(|(range, _)| range.contains(&i));
            let (ch, mut style) = match token {
                _ if boundary == Some(i) => ('│', (Color::DarkGray, Modifier::BOLD).into()),
                Some((_, style)) => (ch, *style),
                None => (ch, Style::new()),
            };
            // Cursor is REVERSED on, plain off — so it actually blinks.
            if i == cursor && blink && picked.is_none() {
                style = style.add_modifier(Modifier::REVERSED);
            }
            spans.push(Span::styled(ch.to_string(), style));
        }

        let mut block = Block::new();
        if area.height > 1 {
            let title = match self.current_zone() {
                Zone::Arg => match rpc_signature(registry, self.rpc_name_part()) {
                    signature if signature.is_empty() => " Argument ".to_string(),
                    signature => format!(" Argument {signature} "),
                },
                _ if picked.is_some() => " Route ".to_string(),
                _ => " RPC ".to_string(),
            };
            let close = match self.hover {
                Some(Spot::Close) => Modifier::BOLD,
                _ => Modifier::empty(),
            };
            block = block
                .borders(Borders::TOP)
                .title(title)
                .title(Line::styled(CLOSE_HINT, close).right_aligned());
            let width = area.width.min(CLOSE_HINT.len() as u16);
            self.zones.close = Rect::new(area.right() - width, area.y, width, 1);
        }
        let inner = block.inner(area);
        self.zones.route = Rect {
            width: inner.width.min(route_width),
            height: inner.height.min(1),
            ..inner
        };
        f.render_widget(Paragraph::new(Line::from(spans)).block(block), area);
    }

    /// Moves the selection as `key` says and scrolls to it. A step past
    /// either end goes to the other.
    fn move_selection(&mut self, key: KeyCode) {
        let (rows, len) = (self.zones.list_rows, self.suggestions.len());
        let Some(last) = len.checked_sub(1) else {
            return;
        };
        self.selected = match key {
            KeyCode::Up => self.selected.checked_sub(1).unwrap_or(last),
            KeyCode::Down => (self.selected + 1) % len,
            KeyCode::PageUp => self.selected.saturating_sub(rows.max(1)),
            _ => (self.selected + rows.max(1)).min(last),
        };
        self.scroll = follow_scroll(self.scroll, self.selected, rows, len, NAV_MARGIN);
    }

    /// Lists the RPCs of `registry` that match the input, the best first, and
    /// keeps the one selected if it is still among them.
    pub fn update_suggestions(&mut self, registry: Option<&RpcRegistry>) {
        let query = self.rpc_name_part().to_string();
        let mut buf = Vec::new();
        let query = Utf32Str::new(&query, &mut buf);
        let mut scored: Vec<(u16, Suggestion)> = Vec::new();
        for name in registry.map(RpcRegistry::names).unwrap_or_default() {
            let (mut buf, mut positions) = (Vec::new(), Vec::new());
            let text = Utf32Str::new(&name, &mut buf);
            if let Some(score) = self.matcher.fuzzy_indices(text, query, &mut positions) {
                scored.push((score, Suggestion { name, positions }));
            }
        }
        // Stable, so equal scores stay in the order of their names.
        scored.sort_by_key(|(score, _)| Reverse(*score));
        let listed: Vec<Suggestion> = scored.into_iter().map(|(_, listed)| listed).collect();
        let before = std::mem::replace(&mut self.suggestions, listed);
        let selected = before.get(self.selected);
        self.selected = selected
            .and_then(|held| self.position(&held.name))
            .unwrap_or(0);
        // Reveal a preserved-by-name selection deep in the refiltered list.
        let (rows, len) = (self.zones.list_rows, self.suggestions.len());
        self.scroll = follow_scroll(0, self.selected, rows, len, NAV_MARGIN);
    }

    fn position(&self, name: &str) -> Option<usize> {
        self.suggestions.iter().position(|s| s.name == name)
    }

    /// Accepts the suggestion selected, or the input when there is none, and
    /// goes on to the argument.
    fn commit_to_arg(&mut self, registry: Option<&RpcRegistry>) {
        let input = self.input.value().to_string();
        let selected = self.suggestions.get(self.selected);
        let name = selected.map_or(input.trim(), |s| &s.name).to_string();
        if !name.is_empty() {
            self.undo_stack.push((input, name.clone()));
            self.set_input(name + " ", registry);
        }
    }

    /// Restores the input from before the last accept and re-selects the
    /// suggestion that was accepted. Returns `true` if something was popped.
    fn pop_undo(&mut self, registry: Option<&RpcRegistry>) -> bool {
        let Some((input, accepted)) = self.undo_stack.pop() else {
            return false;
        };
        self.set_input(input, registry);
        self.selected = self.position(&accepted).unwrap_or(self.selected);
        true
    }

    /// Asks for the call `line` says, notes that it was sent and adds the
    /// line to the history. A line that is no call only shows why.
    fn submit(
        &mut self,
        line: String,
        registry: Option<&RpcRegistry>,
        route: DeviceRoute,
    ) -> PaletteEvent {
        let parsed = parse_palette_line(&line);
        if let Some(bad) = parsed.bad_type {
            self.last_rpc_result = Some((format!("bad type: {bad}"), Color::Red));
            return PaletteEvent::Consumed;
        }
        let Some(method) = parsed.method else {
            return PaletteEvent::Consumed;
        };
        let desc = registry.and_then(|registry| registry.find(method));
        let req = RpcReq {
            route,
            meta: desc.map(|desc| desc.meta.bits()),
            method: method.to_string(),
            arg: (!parsed.args.is_empty()).then(|| parsed.args.join(" ")),
            req_type: parsed.req_type,
            rep_type: parsed.rep_type,
        };
        self.last_rpc_result = Some((format!("Sent to {route}"), Color::Yellow));
        self.in_flight = true;
        if self.history.last() != Some(&line) {
            self.history.push(line);
        }
        PaletteEvent::Submit(req)
    }
}

/// Returns the lines of `history` that contain `query`, newest first.
fn matching<'a>(history: &'a [String], query: &str) -> Vec<&'a str> {
    let lines = history.iter().rev().map(String::as_str);
    lines.filter(|line| line.contains(query)).collect()
}

fn row_style(selected: bool, hovered: bool) -> Style {
    match (selected, hovered) {
        (true, true) => Style::from(Modifier::BOLD).bg(Color::DarkGray),
        (true, false) => Modifier::BOLD.into(),
        (false, true) => Style::new().bg(Color::DarkGray),
        (false, false) => Modifier::DIM.into(),
    }
}

/// Returns the permission and type of the RPC `name`, or an empty string if
/// they are not known.
fn rpc_signature(registry: Option<&RpcRegistry>, name: &str) -> String {
    let desc = registry.and_then(|registry| registry.find(name));
    let Some(meta) = desc.map(|desc| desc.meta).filter(|meta| !meta.is_unknown()) else {
        return String::new();
    };
    match (meta.perm_str(), meta.type_str()) {
        (perm, kind) if kind.is_empty() => format!("[{perm}]"),
        (perm, kind) => format!("[{perm} {kind}]"),
    }
}
