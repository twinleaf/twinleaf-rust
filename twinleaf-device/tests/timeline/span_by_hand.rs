use twinleaf_device::timeline::{clock::Clocks, segment::Span};

fn main() {
    let _ = Span { start: Clocks(0), end: Clocks(20), enabled: true };
}
