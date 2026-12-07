//! Sample packets: the one packet a stream is filling, and what closes it.
//!
//! A packet carries consecutive samples of one segment, so a new segment, a
//! gap in sample numbers, a full packet, or a segment's last sample all send
//! what is staged. A segment's record goes out as it opens, after what is staged.

use twinleaf_proto::data::{self, Metadata, MetadataFlags, SAMPLE_HEADER_SIZE};
use twinleaf_proto::packet::Packet;
use twinleaf_proto::{SampleNumber, SegmentId, StreamId};

use super::segments::Issued;
use crate::Sink;

/// Sample bytes one packet carries.
pub const MAX_SAMPLE_BYTES: usize = Packet::MAX_PAYLOAD - SAMPLE_HEADER_SIZE;

/// The packet a stream is filling.
pub struct Publisher {
    buf: [u8; Packet::MAX_SIZE],
    open: Option<Open>,
    capacity: usize,
}

/// What the staged packet holds so far.
#[derive(Clone, Copy)]
struct Open {
    stream: StreamId,
    segment: SegmentId,
    first: SampleNumber,
    samples: u32,
    len: usize,
}

impl Publisher {
    /// A publisher with nothing staged, closing a packet when it is full.
    pub const fn new() -> Self {
        Self::with_capacity(MAX_SAMPLE_BYTES)
    }

    /// A publisher closing a packet once it holds `capacity` sample bytes; a
    /// packet always takes at least one sample.
    pub const fn with_capacity(capacity: usize) -> Self {
        Self {
            buf: [0; Packet::MAX_SIZE],
            open: None,
            capacity: if capacity < MAX_SAMPLE_BYTES {
                capacity
            } else {
                MAX_SAMPLE_BYTES
            },
        }
    }

    /// Sample bytes in the packet being filled.
    pub fn staged(&self) -> usize {
        self.open.map_or(0, |open| open.len)
    }

    /// Stage one issued sample, sending packets as they close. A sample too
    /// large for a packet is never published.
    pub fn push(&mut self, issued: Issued, stream: StreamId, sample: &[u8], out: &mut impl Sink) {
        if let Some(number) = issued.output {
            self.stage(stream, issued.segment, number, sample, out);
        }
        if issued.last {
            self.flush(out);
        }
    }

    /// Send the staged packet, if there is one.
    pub fn flush(&mut self, out: &mut impl Sink) {
        let Some(open) = self.open.take() else {
            return;
        };
        let len = data::Samples::write_header(
            &mut self.buf,
            open.stream,
            open.segment,
            open.first,
            open.len,
        )
        .expect("a segment rolls over before its sample numbers leave the packet field");
        out.send(&self.buf[..len]);
    }

    /// Send a segment's record under `flags`, after what is staged, so rows
    /// written before it never follow it.
    pub fn record(
        &mut self,
        segment: data::Segment<'_>,
        flags: MetadataFlags,
        out: &mut impl Sink,
    ) {
        self.flush(out);
        let len = Metadata::Segment(segment)
            .write(flags, &mut self.buf)
            .expect("a segment record fits a packet");
        out.send(&self.buf[..len]);
    }

    fn stage(
        &mut self,
        stream: StreamId,
        segment: SegmentId,
        number: SampleNumber,
        sample: &[u8],
        out: &mut impl Sink,
    ) {
        if sample.is_empty() || sample.len() > MAX_SAMPLE_BYTES {
            return;
        }
        if !self.takes(stream, segment, number, sample.len()) {
            self.flush(out);
        }
        self.write(stream, segment, number, sample);
    }

    /// Whether the staged packet ends right before `number` of the same run
    /// and still has room for it.
    fn takes(
        &self,
        stream: StreamId,
        segment: SegmentId,
        number: SampleNumber,
        bytes: usize,
    ) -> bool {
        self.open.is_some_and(|open| {
            open.stream == stream
                && open.segment == segment
                && open.first.value() + open.samples == number.value()
                && open.len + bytes <= self.capacity
        })
    }

    fn write(&mut self, stream: StreamId, segment: SegmentId, number: SampleNumber, sample: &[u8]) {
        let open = self.open.get_or_insert(Open {
            stream,
            segment,
            first: number,
            samples: 0,
            len: 0,
        });
        let start = data::Samples::DATA_OFFSET + open.len;
        self.buf[start..start + sample.len()].copy_from_slice(sample);
        open.samples += 1;
        open.len += sample.len();
    }
}

/// Nothing staged.
impl Default for Publisher {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sample no packet carries, or an empty one, is dropped rather than written past the
    /// packet, and one that fills a packet is sent; a stream never pushes either, as it refuses
    /// a definition whose sample does not fit.
    #[test]
    fn only_a_sample_a_packet_carries_is_published() {
        struct Sent(usize);
        impl Sink for Sent {
            fn send(&mut self, _: &[u8]) {
                self.0 += 1;
            }
        }
        let mut publisher = Publisher::new();
        let mut sent = Sent(0);
        let issued = |output| Issued {
            segment: SegmentId::new(0),
            output: Some(SampleNumber::new(output)),
            last: false,
        };
        let stream = StreamId::new(1);
        publisher.push(issued(0), stream, &[0; MAX_SAMPLE_BYTES + 1], &mut sent);
        publisher.push(issued(1), stream, &[], &mut sent);
        publisher.flush(&mut sent);
        assert_eq!(sent.0, 0);
        publisher.push(issued(2), stream, &[0; MAX_SAMPLE_BYTES], &mut sent);
        publisher.flush(&mut sent);
        assert_eq!(sent.0, 1);
    }
}
