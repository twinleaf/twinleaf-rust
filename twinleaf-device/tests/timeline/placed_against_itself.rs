twinleaf_device::timeline! {
    /// A shot.
    pub struct Shot (length: twinleaf_device::timeline::clock::Clocks) {
        first: from first.end, lasting length, fills;
    }
}

fn main() {}
