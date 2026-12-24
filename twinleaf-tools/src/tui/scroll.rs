//! What list views share, the scroll math in [`follow_scroll`] and
//! [`wheel_scroll`], and the bar that [`render_scrollbar`] draws.

use ratatui::{
    layout::Rect,
    style::Color,
    widgets::{Scrollbar, ScrollbarOrientation, ScrollbarState},
    Frame,
};

/// Lines of context kept visible past the selection during keyboard
/// navigation (vim `scrolloff`). Mouse paths pass 0.
pub const NAV_MARGIN: usize = 3;

/// Returns the scroll offset that brings `sel` into view with minimal
/// movement, keeping `margin` lines of context past it. The margin shrinks
/// at the list ends and in viewports too short for it. A selection already
/// inside the viewport and its margin leaves the offset unchanged.
pub fn follow_scroll(
    scroll: usize,
    sel: usize,
    view_h: usize,
    total: usize,
    margin: usize,
) -> usize {
    if view_h == 0 || total <= view_h {
        return 0;
    }
    let max_scroll = total - view_h;
    let scroll = scroll.min(max_scroll);
    let margin = margin.min((view_h - 1) / 2);
    if sel < scroll + margin {
        sel.saturating_sub(margin)
    } else if sel + margin >= scroll + view_h {
        (sel + margin + 1 - view_h).min(max_scroll)
    } else {
        scroll
    }
}

/// Returns `scroll` moved one row by the wheel, clamped to the content. The
/// selection stays where it is.
pub fn wheel_scroll(scroll: usize, down: bool, view_h: usize, total: usize) -> usize {
    let max = total.saturating_sub(view_h);
    if down {
        (scroll + 1).min(max)
    } else {
        scroll.min(max).saturating_sub(1)
    }
}

/// Draws the scrollbar of a list at the right edge of `area`, unless all
/// `total` rows fit in the `view_h` in view.
pub fn render_scrollbar(f: &mut Frame, area: Rect, scroll: usize, view_h: usize, total: usize) {
    if total <= view_h {
        return;
    }
    let mut state = ScrollbarState::new(total - view_h + 1)
        .viewport_content_length(view_h)
        .position(scroll);
    let scrollbar = Scrollbar::new(ScrollbarOrientation::VerticalRight)
        .begin_symbol(None)
        .end_symbol(None)
        .thumb_style(Color::DarkGray)
        .track_style(Color::DarkGray);
    f.render_stateful_widget(scrollbar, area, &mut state);
}
