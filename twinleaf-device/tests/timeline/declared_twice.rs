twinleaf_device::timeline! {
    /// A shot.
    pub struct Shot (length: twinleaf_device::timeline::clock::Clocks) {
        first: from start, lasting length, fills;
        first: from start, lasting length;
    }
}

fn main() {}
