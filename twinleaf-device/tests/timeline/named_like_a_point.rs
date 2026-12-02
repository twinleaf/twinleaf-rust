twinleaf_device::timeline! {
    /// A shot.
    pub struct Shot (length: twinleaf_device::timeline::clock::Clocks) {
        end: from start, fills;
    }
}

fn main() {}
