twinleaf_device::timeline! {
    /// A shot.
    pub struct Shot (length: twinleaf_device::timeline::clock::Clocks) {
        first: from start, lastin length, fills;
    }
}

fn main() {}
