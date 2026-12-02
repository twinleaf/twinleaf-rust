twinleaf_device::timeline! {
    /// A shot.
    pub struct Shot (length: twinleaf_device::timeline::clock::Clocks) {
        first: from start, lasting length, fills;
        second: within first, raster Clocks(2), raster Clocks(4);
    }
}

fn main() {}
