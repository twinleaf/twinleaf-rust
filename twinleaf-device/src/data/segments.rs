//! The segment ring: one entry per contiguous run of samples, and the rule
//! for when a parameter change takes effect.
//!
//! A change lands on a new segment at a whole second of the one issuing, so
//! every segment's sample zero sits at an integer second of its time
//! reference. Sample numbers restart there, which is also how a stream stays
//! clear of the 24-bit sample number a packet carries.

use core::num::NonZeroU32;

use heapless::String;
use twinleaf_proto::data::{self, FilterType, MetadataFlags, SegmentFlags};
use twinleaf_proto::sync::Epoch;
use twinleaf_proto::{SampleNumber, SegmentId, SessionId, StreamId};

use super::filter;

/// Input samples one segment issues before a rollover is forced, short of a
/// `u32` by more than any plausible rate.
const MAX_INPUT_SAMPLES: u32 = 4_000_000_000;

/// Output samples one segment issues before a rollover is forced, short of
/// the 24-bit sample number a packet carries. A segment rolls over sooner, at
/// the last whole second that number reaches, if the next would pass it.
const MAX_OUTPUT_SAMPLES: u32 = 16_000_000;

/// A start refused because the ring is still acquiring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Busy;

/// Where a segment's sample zero sits in time, and whose clock says so. A
/// synced device reports the serial of the device it takes time from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Timeref {
    /// Timescale of `start_time`.
    pub epoch: Epoch,
    /// Time of sample zero, in seconds after `epoch`.
    pub start_time: u32,
    /// Session of the timebase source.
    pub session: SessionId,
    /// Serial of the timebase source.
    pub serial: String<32>,
}

impl Timeref {
    /// A time reference, `None` if the serial does not fit.
    pub fn new(epoch: Epoch, start_time: u32, session: SessionId, serial: &str) -> Option<Self> {
        Some(Self {
            epoch,
            start_time,
            session,
            serial: serial.try_into().ok()?,
        })
    }
}

/// No time reference: what a segment holds until a start supplies one.
impl Default for Timeref {
    fn default() -> Self {
        Self {
            epoch: Epoch::INVALID,
            start_time: 0,
            session: SessionId::new(0),
            serial: String::new(),
        }
    }
}

/// What a segment acquires with.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Params {
    /// Input samples per second.
    pub rate: NonZeroU32,
    /// Input samples averaged into one output sample.
    pub decimation: NonZeroU32,
    /// Whether output samples are published.
    pub enabled: bool,
}

impl Params {
    /// Anti-alias corner in hertz, [`filter::CORNER`] of the output Nyquist
    /// frequency, and zero when nothing is filtered or decimated.
    pub fn cutoff(&self, kind: FilterType) -> f32 {
        match (kind, self.decimation.get()) {
            (FilterType::NONE, _) | (_, 1) => 0.0,
            (_, decimation) => filter::CORNER * 0.5 * (self.rate.get() / decimation) as f32,
        }
    }

    /// The filter a sample's float columns pass through.
    pub fn filter_type(&self, kind: FilterType) -> FilterType {
        if self.cutoff(kind) > 0.0 {
            kind
        } else {
            FilterType::NONE
        }
    }
}

/// Where one entry of the ring stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentState {
    /// No segment: never opened, or retired before it opened.
    Invalid,
    /// Prepared to acquire, not opened yet.
    Next,
    /// Opened, and issuing samples.
    Issuing,
    /// Its last sample is issued and the next segment takes over.
    Done,
    /// A past segment, its parameters still readable.
    Inactive,
}

/// One run of samples: what it acquires with, and how far it has got.
#[derive(Clone, Debug, PartialEq)]
pub struct Segment {
    id: SegmentId,
    state: SegmentState,
    params: Params,
    timeref: Timeref,
    holdover: bool,
    /// Whether a start opened it, rather than a switch.
    starts: bool,
    next_issue: u32,
    next_output: u32,
}

impl Segment {
    fn new(id: SegmentId, params: Params) -> Self {
        Self {
            id,
            state: SegmentState::Invalid,
            params,
            timeref: Timeref::default(),
            holdover: false,
            starts: false,
            next_issue: 0,
            next_output: 0,
        }
    }

    /// Its id, which is also its place in the ring.
    pub fn id(&self) -> SegmentId {
        self.id
    }

    /// Where it stands.
    pub fn state(&self) -> SegmentState {
        self.state
    }

    /// What it acquires with.
    pub fn params(&self) -> &Params {
        &self.params
    }

    /// Where its sample zero sits in time.
    pub fn timeref(&self) -> &Timeref {
        &self.timeref
    }

    /// Its metadata record, as part of `stream_id`, filtered by `kind`.
    pub fn record(&self, stream_id: StreamId, kind: FilterType) -> data::Segment<'_> {
        data::Segment {
            stream_id,
            segment_id: self.id,
            flags: self.flags(),
            epoch: self.timeref.epoch,
            timeref_serial: &self.timeref.serial,
            timeref_session: self.timeref.session,
            start_time: self.timeref.start_time,
            sampling_rate: self.params.rate.get(),
            decimation: self.params.decimation.get(),
            filter_cutoff: self.params.cutoff(kind),
            filter_type: self.params.filter_type(kind),
        }
    }

    /// A segment is valid on the wire once it opens, and active until the
    /// next segment takes over.
    fn flags(&self) -> SegmentFlags {
        let marked = [
            (self.holdover, SegmentFlags::HOLDOVER),
            (self.starts, SegmentFlags::START),
        ]
        .into_iter()
        .filter(|(set, _)| *set)
        .fold(SegmentFlags::VALID, |flags, (_, flag)| flags | flag);
        match self.state {
            SegmentState::Invalid | SegmentState::Next => SegmentFlags::default(),
            SegmentState::Issuing | SegmentState::Done => marked | SegmentFlags::ACTIVE,
            SegmentState::Inactive => marked,
        }
    }
}

/// One issued sample, as the publisher needs to see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Issued {
    /// Segment the sample belongs to.
    pub segment: SegmentId,
    /// Its output sample number, `None` when nothing is published for it.
    pub output: Option<SampleNumber>,
    /// Whether it is the last sample of its segment.
    pub last: bool,
}

/// Which entry of the ring is issuing, and which takes over when.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// Not acquiring; `next` holds what the next start acquires with.
    Stopped { next: u8 },
    /// Acquiring from `current`, with no change pending.
    Issuing { current: u8 },
    /// Acquiring from `from` until its sample `at`, then from `to`.
    Switching { from: u8, to: u8, at: u32 },
}

/// A stream's segments, and the sample numbers it issues from them.
pub struct Segments<const N: usize> {
    entries: [Segment; N],
    phase: Phase,
    latest: u8,
    /// The record owed of the current segment, with the flags it goes out under.
    owed: Option<MetadataFlags>,
    holdover: bool,
}

impl<const N: usize> Segments<N> {
    const RING: () = assert!(N >= 3 && N <= 7, "a segment ring holds 3 to 7 segments");

    /// A stopped ring whose next segment acquires with `params`.
    pub fn new(params: Params) -> Self {
        let () = Self::RING;
        let mut entries = core::array::from_fn(|id| Segment::new(SegmentId::new(id as u8), params));
        entries[0].state = SegmentState::Next;
        Self {
            entries,
            phase: Phase::Stopped { next: 0 },
            latest: 0,
            owed: None,
            holdover: false,
        }
    }

    /// Begin acquiring, with sample zero at `timeref`.
    pub fn start(&mut self, timeref: Timeref) -> Result<(), Busy> {
        let Phase::Stopped { next } = self.phase else {
            return Err(Busy);
        };
        let entry = &mut self.entries[usize::from(next)];
        entry.timeref = timeref;
        entry.holdover = self.holdover;
        entry.starts = true;
        self.phase = Phase::Issuing { current: next };
        self.enter(next);
        Ok(())
    }

    /// Stop acquiring, and say whether it was. The next start begins a fresh segment.
    pub fn stop(&mut self) -> bool {
        let (next, acquiring) = match self.phase {
            Phase::Stopped { next } => (next, false),
            Phase::Issuing { current } => {
                let issued = self.entries[usize::from(current)].next_issue;
                self.retire(current);
                (self.open(current, issued), true)
            }
            Phase::Switching { from, to, .. } => {
                self.retire(from);
                (to, true)
            }
        };
        self.phase = Phase::Stopped { next };
        acquiring
    }

    /// Mark every segment opened from here on as begun while the time
    /// reference's pulses were absent.
    pub fn set_holdover(&mut self, holdover: bool) {
        self.holdover = holdover;
    }

    /// Acquire with `params` from the next segment on.
    pub fn retune(&mut self, params: Params) {
        self.next().params = params;
    }

    /// Begin a new segment with the same parameters, restarting its sample
    /// numbers at zero.
    pub fn rollover(&mut self) {
        self.next();
    }

    /// Name second `from` of the current time reference `to` from the next
    /// segment on, wherever that segment begins.
    pub fn relabel(&mut self, from: u32, to: Timeref) {
        let next = self.next();
        next.timeref = Timeref {
            start_time: to
                .start_time
                .wrapping_add(next.timeref.start_time.wrapping_sub(from)),
            ..to
        };
    }

    /// Issue the next sample number, `None` while stopped.
    pub fn issue(&mut self) -> Option<Issued> {
        self.advance(true)
    }

    /// Advance past `count` samples without issuing them: the one gap a
    /// segment's sample numbers may have.
    pub fn skip(&mut self, count: u32) {
        (0..count).for_each(|_| {
            self.advance(false);
        });
    }

    /// What a host asks about: the segment opened last, which is the one its
    /// samples arrive on.
    pub fn current(&self) -> &Segment {
        &self.entries[usize::from(self.latest)]
    }

    /// The segment that opened, changed before issuing, or reached a whole second since this was
    /// last asked, with the flags its record goes out under ahead of anything it issues next.
    pub fn opened(&mut self) -> Option<(&Segment, MetadataFlags)> {
        self.owed.take().map(|flags| (self.current(), flags))
    }

    /// The segment `id` names, `None` if the ring holds none.
    pub fn get(&self, id: SegmentId) -> Option<&Segment> {
        self.entries
            .get(usize::from(id.value()))
            .filter(|segment| segment.state != SegmentState::Invalid)
    }

    fn advance(&mut self, publishing: bool) -> Option<Issued> {
        let current = self.switched()?;
        let entry = &mut self.entries[usize::from(current)];
        let (rate, decimation) = (entry.params.rate.get(), entry.params.decimation.get());
        let number = entry.next_issue;
        let second = number > 0 && number.is_multiple_of(rate);
        entry.next_issue += 1;
        let kept = (number + 1).is_multiple_of(decimation);
        let output = kept.then(|| {
            let output = entry.next_output;
            entry.next_output += 1;
            output
        });
        let published = output
            .filter(|_| publishing && entry.params.enabled)
            .map(SampleNumber::new);
        let (issued, generated) = (entry.next_issue, entry.next_output);
        if second {
            self.owed.get_or_insert(MetadataFlags::PERIODIC);
        }
        match self.phase {
            Phase::Issuing { .. }
                if issued >= MAX_INPUT_SAMPLES
                    || generated >= MAX_OUTPUT_SAMPLES
                    || issued.is_multiple_of(rate)
                        && (issued + rate) / decimation > SampleNumber::MAX + 1 =>
            {
                self.rollover()
            }
            Phase::Stopped { .. } | Phase::Issuing { .. } | Phase::Switching { .. } => {}
        }
        let last = match self.phase {
            Phase::Switching { at, .. } => at == issued,
            Phase::Stopped { .. } | Phase::Issuing { .. } => false,
        };
        let entry = &mut self.entries[usize::from(current)];
        if last && entry.state == SegmentState::Issuing {
            entry.state = SegmentState::Done;
        }
        Some(Issued {
            segment: entry.id,
            output: published,
            last,
        })
    }

    /// The entry issuing now, taking a scheduled switch once it is due.
    fn switched(&mut self) -> Option<u8> {
        match self.phase {
            Phase::Stopped { .. } => None,
            Phase::Issuing { current } => Some(current),
            Phase::Switching { from, to, at }
                if self.entries[usize::from(from)].next_issue == at =>
            {
                self.retire(from);
                self.phase = Phase::Issuing { current: to };
                self.enter(to);
                Some(to)
            }
            Phase::Switching { from, .. } => Some(from),
        }
    }

    /// The entry a parameter change lands on, scheduling a switch onto a new
    /// one when the segment issuing has already had samples.
    fn next(&mut self) -> &mut Segment {
        let index = match self.phase {
            Phase::Stopped { next } => next,
            Phase::Switching { to, .. } => to,
            Phase::Issuing { current } if self.entries[usize::from(current)].next_issue == 0 => {
                self.owed = Some(MetadataFlags::UPDATE);
                current
            }
            Phase::Issuing { current } => {
                let entry = &self.entries[usize::from(current)];
                let rate = entry.params.rate.get();
                let at = entry.next_issue.div_ceil(rate) * rate;
                let to = self.open(current, at);
                self.phase = Phase::Switching {
                    from: current,
                    to,
                    at,
                };
                to
            }
        };
        let entry = &mut self.entries[usize::from(index)];
        entry.holdover = self.holdover;
        entry
    }

    /// Prepare the entry after `from` to take over at its sample `at`, which
    /// is a whole number of seconds into it.
    fn open(&mut self, from: u8, at: u32) -> u8 {
        let source = &self.entries[usize::from(from)];
        let params = source.params;
        let mut timeref = source.timeref.clone();
        timeref.start_time = timeref.start_time.wrapping_add(at / params.rate);
        let to = (from + 1) % (N as u8);
        let entry = &mut self.entries[usize::from(to)];
        entry.state = SegmentState::Next;
        entry.params = params;
        entry.timeref = timeref;
        entry.holdover = self.holdover;
        entry.starts = false;
        entry.next_issue = 0;
        entry.next_output = 0;
        to
    }

    /// A segment opens: it issues from here, and its record is owed.
    fn enter(&mut self, index: u8) {
        self.entries[usize::from(index)].state = SegmentState::Issuing;
        self.latest = index;
        self.owed = Some(MetadataFlags::UPDATE);
    }

    /// A segment stops issuing: one that opened stays readable, one that never did is gone.
    fn retire(&mut self, index: u8) {
        let entry = &mut self.entries[usize::from(index)];
        entry.state = match entry.state {
            SegmentState::Invalid | SegmentState::Next => SegmentState::Invalid,
            SegmentState::Issuing | SegmentState::Done | SegmentState::Inactive => {
                SegmentState::Inactive
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decimated, filtered segment's corner is [`filter::CORNER`] of its output Nyquist
    /// frequency, and any other's is none.
    #[test]
    fn the_corner_is_a_fraction_of_the_output_nyquist_frequency() {
        let kinds = [
            (FilterType::NONE, 10, 4, 0.0, FilterType::NONE),
            (FilterType::IIR_BW_LPF4, 10, 1, 0.0, FilterType::NONE),
            (FilterType::IIR_BW_LPF4, 10, 2, 2.0, FilterType::IIR_BW_LPF4),
            (FilterType::IIR_BW_LPF4, 10, 4, 0.8, FilterType::IIR_BW_LPF4),
        ];
        kinds
            .into_iter()
            .for_each(|(kind, rate, decimation, cutoff, filter_type)| {
                let params = Params {
                    rate: NonZeroU32::new(rate).unwrap(),
                    decimation: NonZeroU32::new(decimation).unwrap(),
                    enabled: true,
                };
                assert_eq!(
                    (params.cutoff(kind), params.filter_type(kind)),
                    (cutoff, filter_type)
                );
            });
    }

    /// A segment rolls over at a whole second before the sample numbers a packet carries run out,
    /// at any rate, which no other test reaches as it takes that many samples.
    #[test]
    fn a_rollover_is_forced_before_the_wire_limit() {
        for (rate, decimation, seconds) in [
            (1000, 1, 16_000),
            (1 << 20, 1, 16),
            (3_000_000, 1, 5),
            (5_000_000, 2, 6),
        ] {
            let params = Params {
                rate: NonZeroU32::new(rate).unwrap(),
                decimation: NonZeroU32::new(decimation).unwrap(),
                enabled: true,
            };
            let mut segments: Segments<4> = Segments::new(params);
            segments
                .start(Timeref::new(Epoch::UNIX, 1000, SessionId::new(3), "S1").unwrap())
                .unwrap();
            segments.skip(rate * seconds - 1);
            assert!(segments.issue().unwrap().last, "{rate} / {decimation}");
            assert_eq!(segments.issue().unwrap().segment, SegmentId::new(1));
            assert_eq!(segments.current().timeref().start_time, 1000 + seconds);
        }
    }
}
