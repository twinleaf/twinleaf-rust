//! The binary frames the page decodes, little endian. Each starts with
//!
//! ```text
//! u8 kind, 7 × u8 pad, u64 seq
//! ```
//!
//! where `seq` numbers the change, or is 0 in a snapshot, as `protocol`
//! says. Points, kind 1:
//!
//! ```text
//! u16 chunk count, then per chunk:
//!   u16 trace id, u8 break before the first point, u8 level, u32 n,
//!   n × f64 x (seconds, device time), n × f32 y
//! ```
//!
//! A chunk with its break set starts a new line. The page lifts the pen
//! before its first point, as at a gap in the samples. `level` names the
//! decimation the points are of, 0 the finest, as the hub numbers the
//! levels it sends a trace at. Each level of a trace is a line of its own.
//!
//! Spectra, kind 2, one per trace estimated in a round:
//!
//! ```text
//! u16 spectrum count, 6 × u8 pad, then per spectrum:
//!   u16 trace id, u16 pad, u32 n,
//!   f64 noise floor (NaN when there is none),
//!   n × f32 frequency (Hz), n × f32 density (units per √Hz)
//! ```
//!
//! A capture, kind 3, goes to the pages that asked for it. It is no change
//! of what every page holds, so its `seq` is 0.
//!
//! ```text
//! u64 number (the hub's count of this RPC's captures, from 1),
//! u32 n, u8 element type, u8 element bytes, u16 pad,
//! f32 y calibration, f32 x offset, f32 x stride, u32 pad,
//! 6 × u16 bytes of route, rpc, name, units, x name, x units, u32 pad,
//! the six strings, UTF-8, then zeros up to a multiple of 8 bytes,
//! n × element, as the device sent them, then zeros up to a multiple of
//! 8 bytes, u32 m, u32 pad,
//! m × f32 frequency, m × f32 density
//! ```
//!
//! Element `i` is `element × y calibration` in `units`, at
//! `x offset + i × x stride` in the x units. The element type is the
//! protocol's code, 0x10 for u8, 0x11 i8, 0x20 u16, 0x21 i16, 0x40 u32,
//! 0x41 i32, 0x42 f32, 0x80 u64, 0x81 i64 and 0x82 f64. Its high half is
//! the bytes of one element. The elements start at a multiple of 8 bytes,
//! so a page reads them in place as an array of their type. The `m` bins
//! after them are the capture's amplitude spectral density, as the hub
//! estimates a signal's (`captures::spectrum_of`), along the reciprocal of
//! its x: frequency in cycles per x unit, density in its units per root
//! cycle per x unit; none where it has none.

use twinleaf::device::capture::CaptureReadout;

/// The bytes before a frame's body.
const HEADER: usize = 16;
/// The bytes of a capture frame before its strings.
const CAPTURE_HEAD: usize = HEADER + 48;

/// One trace's points in time order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Chunk {
    pub(crate) id: u16,
    /// The decimation the points are of, 0 the finest.
    pub(crate) level: u8,
    /// Whether a gap comes before the first point.
    pub(crate) brk: bool,
    pub(crate) points: Vec<(f64, f32)>,
}

/// One trace's spectrum: its `(frequency, density)` bins and its noise floor.
pub(crate) struct Spectrum<'a> {
    pub(crate) id: u16,
    pub(crate) bins: &'a [(f64, f64)],
    pub(crate) floor: Option<f64>,
}

fn header(kind: u8, seq: u64, body: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(HEADER + body);
    buf.extend_from_slice(&[kind, 0, 0, 0, 0, 0, 0, 0]);
    buf.extend_from_slice(&seq.to_le_bytes());
    buf
}

/// Encodes `chunks` as one frame, change `seq`.
pub(crate) fn encode(chunks: &[Chunk], seq: u64) -> Vec<u8> {
    let points: usize = chunks.iter().map(|c| c.points.len()).sum();
    let mut buf = header(1, seq, 2 + chunks.len() * 8 + points * 12);
    buf.extend_from_slice(&(chunks.len() as u16).to_le_bytes());
    for chunk in chunks {
        buf.extend_from_slice(&chunk.id.to_le_bytes());
        buf.push(chunk.brk as u8);
        buf.push(chunk.level);
        buf.extend_from_slice(&(chunk.points.len() as u32).to_le_bytes());
        for &(x, _) in &chunk.points {
            buf.extend_from_slice(&x.to_le_bytes());
        }
        for &(_, y) in &chunk.points {
            buf.extend_from_slice(&y.to_le_bytes());
        }
    }
    buf
}

/// Encodes `spectra` as one frame, change `seq`.
pub(crate) fn encode_spectra(spectra: &[Spectrum], seq: u64) -> Vec<u8> {
    let bins: usize = spectra.iter().map(|s| s.bins.len()).sum();
    let mut buf = header(2, seq, 8 + spectra.len() * 16 + bins * 8);
    buf.extend_from_slice(&(spectra.len() as u16).to_le_bytes());
    buf.extend_from_slice(&[0; 6]);
    for spectrum in spectra {
        buf.extend_from_slice(&spectrum.id.to_le_bytes());
        buf.extend_from_slice(&[0, 0]);
        buf.extend_from_slice(&(spectrum.bins.len() as u32).to_le_bytes());
        buf.extend_from_slice(&spectrum.floor.unwrap_or(f64::NAN).to_le_bytes());
        for &(f, _) in spectrum.bins {
            buf.extend_from_slice(&(f as f32).to_le_bytes());
        }
        for &(_, a) in spectrum.bins {
            buf.extend_from_slice(&(a as f32).to_le_bytes());
        }
    }
    buf
}

/// Encodes the capture `readout` holds as one frame, capture `number` of
/// `rpc` on the device at `route`, with `spectrum`, its `(frequency,
/// density)` bins: its elements, then the bins.
pub(crate) fn encode_capture(
    route: &str,
    rpc: &str,
    number: u64,
    readout: &CaptureReadout,
    spectrum: &[(f64, f64)],
) -> Vec<u8> {
    let meta = &readout.metadata;
    let strings = [
        route,
        rpc,
        &meta.name,
        &meta.units,
        &meta.x_name,
        &meta.x_units,
    ];
    let text: usize = strings.iter().map(|string| string.len()).sum();
    let padded = text.next_multiple_of(8);
    let data = readout.data.len().next_multiple_of(8);
    let mut buf = header(3, 0, 48 + padded + data + 8 + spectrum.len() * 8);
    buf.extend_from_slice(&number.to_le_bytes());
    buf.extend_from_slice(&meta.length.to_le_bytes());
    buf.push(meta.data_type.value());
    buf.push(meta.data_type.size() as u8);
    buf.extend_from_slice(&[0; 2]);
    buf.extend_from_slice(&meta.y_calibration.to_le_bytes());
    buf.extend_from_slice(&meta.x_offset.to_le_bytes());
    buf.extend_from_slice(&meta.x_stride.to_le_bytes());
    buf.extend_from_slice(&[0; 4]);
    for string in strings {
        buf.extend_from_slice(&(string.len() as u16).to_le_bytes());
    }
    buf.extend_from_slice(&[0; 4]);
    for string in strings {
        buf.extend_from_slice(string.as_bytes());
    }
    buf.resize(CAPTURE_HEAD + padded, 0);
    buf.extend_from_slice(&readout.data);
    buf.resize(CAPTURE_HEAD + padded + data, 0);
    buf.extend_from_slice(&(spectrum.len() as u32).to_le_bytes());
    buf.extend_from_slice(&[0; 4]);
    for &(f, _) in spectrum {
        buf.extend_from_slice(&(f as f32).to_le_bytes());
    }
    for &(_, a) in spectrum {
        buf.extend_from_slice(&(a as f32).to_le_bytes());
    }
    buf
}

/// A capture frame as a page reads it, but for its axes and its spectrum.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct Captured {
    pub(crate) rpc: String,
    pub(crate) number: u64,
    pub(crate) name: String,
    /// The elements, as many bytes as the frame says they take.
    pub(crate) data: Vec<u8>,
}

/// Decodes a capture frame, as the page does.
#[cfg(test)]
pub(crate) fn decode_capture(frame: &[u8]) -> Captured {
    assert_eq!(frame[0], 3, "a capture frame");
    let mut at = CAPTURE_HEAD;
    let [_, rpc, name, ..] = [0, 1, 2, 3, 4, 5].map(|index| {
        let len = u16::from_le_bytes([frame[48 + 2 * index], frame[49 + 2 * index]]);
        let from = at;
        at += usize::from(len);
        String::from_utf8(frame[from..at].to_vec()).unwrap()
    });
    let elements = u32::from_le_bytes(frame[24..28].try_into().unwrap()) as usize;
    let data = &frame[at.next_multiple_of(8)..];
    Captured {
        rpc,
        number: u64::from_le_bytes(frame[16..24].try_into().unwrap()),
        name,
        data: data[..elements * usize::from(frame[29])].to_vec(),
    }
}

/// Decodes a points frame back into its chunks, as the page does.
#[cfg(test)]
pub(crate) fn decode(frame: &[u8]) -> Vec<Chunk> {
    fn read<const N: usize>(frame: &[u8], at: &mut usize) -> [u8; N] {
        *at += N;
        frame[*at - N..*at].try_into().unwrap()
    }
    assert_eq!(frame[0], 1, "a points frame");
    let mut at = HEADER;
    let chunks = u16::from_le_bytes(read(frame, &mut at));
    (0..chunks)
        .map(|_| {
            let id = u16::from_le_bytes(read(frame, &mut at));
            let [brk, level] = read(frame, &mut at);
            let n = u32::from_le_bytes(read(frame, &mut at));
            let x: Vec<f64> = (0..n)
                .map(|_| f64::from_le_bytes(read(frame, &mut at)))
                .collect();
            let y = (0..n).map(|_| f32::from_le_bytes(read(frame, &mut at)));
            Chunk {
                id,
                level,
                brk: brk == 1,
                points: x.into_iter().zip(y).collect(),
            }
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use twinleaf::device::capture::CaptureMetadata;
    use twinleaf::proto::data::DataType;

    /// Records the capture frame and a spectra frame the page's tests
    /// decode, each of exactly representable numbers.
    pub(crate) fn record(recorded: &mut crate::recorded::Recorded) {
        use crate::protocol::Frame;
        let readout = CaptureReadout {
            metadata: CaptureMetadata {
                size: 6,
                blocksize: 256,
                data_type: DataType::I16,
                length: 3,
                y_calibration: 0.5,
                x_offset: 1.0,
                x_stride: 0.25,
                name: "FID".into(),
                units: "V".into(),
                x_name: "Time".into(),
                x_units: "s".into(),
            },
            data: vec![1, 0, 0xfe, 0xff, 3, 0],
        };
        let spectrum = [(1.0, 0.5), (2.0, 0.25)];
        let fid = encode_capture("/0", "fid.capture", 258, &readout, &spectrum);
        recorded.frame(&Frame::Binary(fid));
        let spectrum = Spectrum {
            id: 0,
            bins: &[(1.0, 0.5), (2.0, 0.25), (4.0, 0.125)],
            floor: Some(0.0625),
        };
        recorded.frame(&Frame::Binary(encode_spectra(&[spectrum], 0)));
    }

    #[test]
    fn a_spectrum_with_no_floor_says_it_is_not_a_number() {
        let (id, bins) = (0, &[(1.0, 0.5)][..]);
        let floor = None;
        let frame = encode_spectra(&[Spectrum { id, bins, floor }], 0);
        assert_eq!(frame[32..40], f64::NAN.to_le_bytes());
    }
}
