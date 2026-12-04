use twinleaf_device::timeline::{clock::Clocks, Schedule};

fn main() {
    let _ = Schedule([Clocks(0), Clocks(20)]);
}
