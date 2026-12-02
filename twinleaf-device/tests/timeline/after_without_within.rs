twinleaf_device::timeline! {
    /// A shot.
    pub struct Shot (length: twinleaf_device::timeline::clock::Clocks) {
        first: from start, lasting length, fills;
        second: after length, lasting length;
    }
}

fn main() {}
