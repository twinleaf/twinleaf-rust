twinleaf_device::timeline! {
    /// A shot.
    pub struct Shot (length: twinleaf_device::timeline::clock::Clocks) idle {
        first: from start, lasting length, fills;
    }
}

fn main() {}
