//! A setting: the value cell behind an RPC property, and what a write to it
//! announces.
//!
//! An application declares one per property and answers its RPC with
//! [`crate::device::Device::apply`], which broadcasts a SETTING packet on
//! each value change and counts it in `settings.version`.

use core::sync::atomic::{
    AtomicBool, AtomicI16, AtomicI32, AtomicU16, AtomicU32, AtomicU8, Ordering,
};

use twinleaf_proto::rpc::RpcError;

use crate::rpc::{self, put, Access, Facts, Range, Reply, RpcSpec};

/// A value a setting holds, encoded as its RPC reads and writes it.
pub trait Scalar: Copy + PartialEq + Send + Sync + 'static {
    /// The kind of value the table declares for it.
    const KIND: rpc::Kind;

    /// Decode the argument of a write.
    fn decode(args: &[u8]) -> Result<Self, RpcError>;

    /// Append the value as the RPC replies it.
    fn encode(self, out: &mut Reply) -> Result<(), RpcError>;

    /// Whether `range` holds the value. A value that is no number is held by every range.
    fn within(self, range: &Range) -> bool {
        let _ = range;
        true
    }

    /// Whether `other` is the value it holds; a number is the same as an equal one or its own
    /// bits, so a NaN stays the same NaN.
    fn same(self, other: Self) -> bool {
        self == other
    }
}

macro_rules! number {
    ($($type:ty => $variant:ident $holds:ident $wide:ty,)*) => {$(
        impl Scalar for $type {
            const KIND: rpc::Kind = rpc::Kind::$variant(core::mem::size_of::<$type>() as u16);

            fn decode(args: &[u8]) -> Result<Self, RpcError> {
                let bytes = args.try_into().map_err(|_| RpcError::ArgsSize)?;
                Ok(Self::from_le_bytes(bytes))
            }

            fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
                put(out, &self.to_le_bytes())
            }

            fn within(self, range: &Range) -> bool {
                range.$holds(self as $wide)
            }

            fn same(self, other: Self) -> bool {
                self == other || self.to_le_bytes() == other.to_le_bytes()
            }
        }
    )*};
}

number! {
    u8 => Uint holds_int i64,
    u16 => Uint holds_int i64,
    u32 => Uint holds_int i64,
    i16 => Int holds_int i64,
    i32 => Int holds_int i64,
    f32 => Float holds_float f64,
    f64 => Float holds_float f64,
}

/// A short string a setting holds, at most `N - 1` bytes, since the NUL that
/// ends them is one of the `N`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Text<const N: usize> {
    bytes: [u8; N],
    len: usize,
}

impl<const N: usize> Default for Text<N> {
    fn default() -> Self {
        Self {
            bytes: [0; N],
            len: 0,
        }
    }
}

impl<const N: usize> Text<N> {
    /// The bytes it holds, which a write cut at the first NUL.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

/// A string too long for the cell leaves it empty, which no write can match.
impl<const N: usize> From<&str> for Text<N> {
    fn from(value: &str) -> Self {
        Self::decode(value.as_bytes()).unwrap_or_default()
    }
}

impl<const N: usize> Scalar for Text<N> {
    const KIND: rpc::Kind = rpc::Kind::String;

    fn decode(args: &[u8]) -> Result<Self, RpcError> {
        let len = args
            .iter()
            .position(|&byte| byte == 0)
            .unwrap_or(args.len());
        if len >= N {
            return Err(RpcError::ArgsSize);
        }
        let mut text = Self::default();
        text.bytes[..len].copy_from_slice(&args[..len]);
        text.len = len;
        Ok(text)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        put(out, self.as_bytes())
    }
}

/// A reason the device names, such as a held conflict's, which a host only reads.
impl Scalar for &'static str {
    const KIND: rpc::Kind = rpc::Kind::String;

    fn decode(_: &[u8]) -> Result<Self, RpcError> {
        Err(RpcError::ReadOnly)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        put(out, self.as_bytes())
    }
}

/// A flag, one byte on the wire like every other libtio bool.
impl Scalar for bool {
    const KIND: rpc::Kind = rpc::Kind::Bool;

    fn decode(args: &[u8]) -> Result<Self, RpcError> {
        Ok(u8::decode(args)? != 0)
    }

    fn encode(self, out: &mut Reply) -> Result<(), RpcError> {
        u8::from(self).encode(out)
    }
}

/// A setting check that rejects NaN as [`RpcError::Invalid`] and infinity as [`RpcError::Range`].
pub fn finite(value: f32) -> Result<f32, RpcError> {
    if value.is_nan() {
        return Err(RpcError::Invalid);
    }
    if value.is_infinite() {
        return Err(RpcError::Range);
    }
    Ok(value)
}

/// Where a setting hands each value it takes, for the tasks that read it.
pub trait Publish<T>: Sync {
    /// Take `value` as what the setting now holds.
    fn publish(&self, value: T);
}

/// An atomic a task moves and a probe reads; a setting may publish into one.
pub trait Atomic<T>: Sync {
    /// The value it holds.
    fn load(&self) -> T;
}

macro_rules! atomic {
    ($($atomic:ty => $type:ty,)*) => {$(
        impl Atomic<$type> for $atomic {
            fn load(&self) -> $type {
                <$atomic>::load(self, Ordering::Relaxed)
            }
        }

        impl Publish<$type> for $atomic {
            fn publish(&self, value: $type) {
                self.store(value, Ordering::Relaxed)
            }
        }
    )*};
}

atomic! {
    AtomicBool => bool,
    AtomicU8 => u8,
    AtomicU16 => u16,
    AtomicU32 => u32,
    AtomicI16 => i16,
    AtomicI32 => i32,
}

/// Whether a call left the setting holding a value to announce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Changed {
    /// Nothing to announce: the RPC read, or a load found the value held.
    Unchanged,
    /// A value to announce.
    Changed,
}

/// A setting a device keeps across a reboot, stored under its own name.
pub trait Persisted {
    /// The name its RPC and its stored entry carry.
    fn name(&self) -> &'static str;

    /// Encode the value as its RPC replies it, and take it as stored.
    fn save(&mut self, out: &mut Reply) -> Result<(), RpcError>;

    /// Take a stored value through the setting's check, and encode what it
    /// now holds.
    fn load(&mut self, value: &[u8], out: &mut Reply) -> Result<Changed, RpcError>;
}

/// What a request's caps and floors hold a written value within.
pub trait Limit<T>: Copy {
    /// `value`, held within the limits.
    fn clamp(self, value: T) -> T;
}

/// A request no other request caps or floors.
#[derive(Clone, Copy, Debug)]
pub struct Unlimited;

impl<T> Limit<T> for Unlimited {
    fn clamp(self, value: T) -> T {
        value
    }
}

/// The highest floor and the lowest cap a request is held within, the cap winning where they cross.
#[derive(Clone, Copy, Debug)]
pub struct Bounds<T> {
    floor: Option<T>,
    cap: Option<T>,
}

impl<T> From<Unlimited> for Bounds<T> {
    fn from(_: Unlimited) -> Self {
        Self {
            floor: None,
            cap: None,
        }
    }
}

impl<T: PartialOrd + Copy> Bounds<T> {
    /// The same bounds, also capped at `cap`.
    pub fn cap(self, cap: T) -> Self {
        Self {
            cap: Some(self.cap.filter(|held| *held < cap).unwrap_or(cap)),
            ..self
        }
    }

    /// The same bounds, also floored at `floor`.
    pub fn floor(self, floor: T) -> Self {
        Self {
            floor: Some(self.floor.filter(|held| *held > floor).unwrap_or(floor)),
            ..self
        }
    }
}

impl<T: PartialOrd + Copy> Limit<T> for Bounds<T> {
    fn clamp(self, value: T) -> T {
        let floored = self.floor.filter(|floor| value < *floor).unwrap_or(value);
        self.cap.filter(|cap| floored > *cap).unwrap_or(floored)
    }
}

/// What a setting keeps of the value a boot starts from.
pub trait Initial<T>: Copy {
    /// The value a reset goes back to, if it keeps one.
    fn value(self) -> Option<T>;
}

/// A request keeps its initial value, to reset to it.
impl<T: Scalar> Initial<T> for T {
    fn value(self) -> Option<T> {
        Some(self)
    }
}

/// What a read-only setting keeps of its initial value: nothing, as the settle recomputes it.
#[derive(Clone, Copy, Debug)]
pub struct Computed;

impl<T: Scalar> Initial<T> for Computed {
    fn value(self) -> Option<T> {
        None
    }
}

/// One value an RPC property reads and writes.
pub struct Setting<T: Scalar, I: Initial<T> = T> {
    name: &'static str,
    value: T,
    initial: I,
    access: Access,
    check: fn(T) -> Result<T, RpcError>,
    target: Option<&'static dyn Publish<T>>,
    facts: &'static Facts,
}

impl<T: Scalar> Setting<T> {
    /// A setting booting at `initial`, accepting every write.
    pub const fn new(name: &'static str, initial: T) -> Self {
        Self {
            name,
            value: initial,
            initial,
            access: Access::RW,
            check: Ok,
            target: None,
            facts: &Facts::UNSTATED,
        }
    }

    /// The value a boot starts from, which a reset goes back to.
    pub(crate) fn initial(&self) -> T {
        self.initial
    }
}

impl<T: Scalar, I: Initial<T>> Setting<T, I> {
    /// The same setting, taking only the values `check` passes.
    pub const fn checked(self, check: fn(T) -> Result<T, RpcError>) -> Self {
        Self { check, ..self }
    }

    /// The same setting, described by `facts`, taking only the values their range holds.
    pub const fn described(self, facts: &'static Facts) -> Self {
        Self { facts, ..self }
    }

    /// What the board states of it.
    pub fn facts(&self) -> &'static Facts {
        self.facts
    }

    /// The same setting, saved to flash and taken back from it at a boot.
    pub const fn persistent(self) -> Self {
        Self {
            access: self.access.union(Access::PERSISTENT),
            ..self
        }
    }

    /// The same setting, which a host only reads and the device moves through
    /// [`crate::device::Announcer::set`], announcing each change as a write is.
    pub const fn read_only(self) -> Setting<T, Computed> {
        Setting {
            name: self.name,
            value: self.value,
            initial: Computed,
            access: Access::READ,
            check: self.check,
            target: self.target,
            facts: self.facts,
        }
    }

    /// The same setting, reached only by a session `dev.priv` has unlocked.
    pub const fn privileged(self) -> Self {
        Self {
            access: self.access.privileged(),
            ..self
        }
    }

    /// The same setting, handing every value it takes to `target`.
    pub const fn publishes(self, target: &'static dyn Publish<T>) -> Self {
        Self {
            target: Some(target),
            ..self
        }
    }

    /// The name its RPC and its announcements carry.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Hand the value it holds to its target, if it has one.
    pub(crate) fn publish(&self) {
        if let Some(target) = self.target {
            target.publish(self.value);
        }
    }

    /// The value it holds.
    pub fn get(&self) -> T {
        self.value
    }

    /// Go back to the value a boot starts from, stored or not, if it keeps one.
    pub fn reset(&mut self) {
        if let Some(initial) = self.initial.value() {
            self.value = initial;
        }
    }

    /// Answer its RPC: no argument reads, a value of its size writes, unless it is read-only.
    pub fn rpc(&mut self, args: &[u8], out: &mut Reply) -> Result<Changed, RpcError> {
        self.rpc_within(args, out, Unlimited)
    }

    /// Answer its RPC as [`Setting::rpc`] does, holding a written value within `limit` once its
    /// check and range take it.
    pub(crate) fn rpc_within(
        &mut self,
        args: &[u8],
        out: &mut Reply,
        limit: impl Limit<T>,
    ) -> Result<Changed, RpcError> {
        let changed = match args {
            [] => Changed::Unchanged,
            _ if !self.access.granted().contains(Access::WRITE) => return Err(RpcError::ReadOnly),
            value => self.put(T::decode(value)?, limit)?,
        };
        self.value.encode(out)?;
        Ok(changed)
    }

    /// Take `value` through the check, then hold it within `limit`, refusing it if the range its
    /// facts state holds either not, and say whether it moved.
    pub(crate) fn put(&mut self, value: T, limit: impl Limit<T>) -> Result<Changed, RpcError> {
        let checked = (self.check)(value)?;
        let value = limit.clamp(checked);
        if self
            .facts
            .range
            .is_some_and(|range| !(checked.within(range) && value.within(range)))
        {
            return Err(RpcError::Range);
        }
        if value.same(self.value) {
            return Ok(Changed::Unchanged);
        }
        self.value = value;
        Ok(Changed::Changed)
    }

    /// The table entry it answers, announced as every setting and report is.
    pub fn spec(&self) -> RpcSpec {
        RpcSpec::prop(self.name, T::KIND, self.access)
            .announced()
            .described(self.facts)
    }
}

impl<T: Scalar, I: Initial<T>> Persisted for Setting<T, I> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn save(&mut self, out: &mut Reply) -> Result<(), RpcError> {
        self.value.encode(out)
    }

    fn load(&mut self, value: &[u8], out: &mut Reply) -> Result<Changed, RpcError> {
        let changed = self.put(T::decode(value)?, Unlimited)?;
        self.value.encode(out)?;
        Ok(changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::Access;

    #[test]
    fn a_value_that_is_not_a_number_is_refused() {
        assert_eq!(finite(f32::NAN), Err(RpcError::Invalid));
        assert_eq!(finite(f32::INFINITY), Err(RpcError::Range));
        assert_eq!(finite(-0.5), Ok(-0.5));
    }

    fn positive(value: f64) -> Result<f64, RpcError> {
        (value.is_finite() && value > 0.0)
            .then_some(value)
            .ok_or(RpcError::Invalid)
    }

    fn answer<T: Scalar>(
        setting: &mut Setting<T>,
        args: &[u8],
    ) -> Result<(Changed, Vec<u8>), RpcError> {
        let mut out = Reply::new();
        setting
            .rpc(args, &mut out)
            .map(|changed| (changed, out.to_vec()))
    }

    /// A read-only setting keeps no initial value, so a reset leaves what the device last set.
    #[test]
    fn a_read_only_setting_keeps_no_initial_value() {
        let mut view = Setting::new("app.view", 3u32).read_only();
        assert_eq!(view.put(5, Unlimited), Ok(Changed::Changed));
        view.reset();
        assert_eq!(view.get(), 5);
        assert!(size_of::<Setting<u32, Computed>>() < size_of::<Setting<u32>>());
    }

    #[test]
    fn no_argument_reads_and_a_value_writes() {
        let mut gain = Setting::new("app.gain", 3u16);
        assert_eq!(answer(&mut gain, &[]), Ok((Changed::Unchanged, vec![3, 0])));
        assert_eq!(
            answer(&mut gain, &7u16.to_le_bytes()),
            Ok((Changed::Changed, vec![7, 0]))
        );
        assert_eq!(gain.get(), 7);
        assert_eq!(answer(&mut gain, &[1]), Err(RpcError::ArgsSize));
        assert_eq!(answer(&mut gain, &[1, 0, 0]), Err(RpcError::ArgsSize));
        assert_eq!(gain.get(), 7);
    }

    #[test]
    fn normalized_writes_only_report_effective_changes() {
        fn normalize(value: u16) -> Result<u16, RpcError> {
            if value > 100 {
                return Err(RpcError::Invalid);
            }
            Ok(value / 10 * 10)
        }
        let mut setting = Setting::new("gain", 20u16).checked(normalize);
        assert_eq!(
            answer(&mut setting, &29u16.to_le_bytes()),
            Ok((Changed::Unchanged, vec![20, 0]))
        );
        assert_eq!(
            answer(&mut setting, &31u16.to_le_bytes()),
            Ok((Changed::Changed, vec![30, 0]))
        );
        assert_eq!(
            answer(&mut setting, &101u16.to_le_bytes()),
            Err(RpcError::Invalid)
        );
        assert_eq!(
            setting.load(&101u16.to_le_bytes(), &mut Reply::new()),
            Err(RpcError::Invalid)
        );
        assert_eq!(setting.get(), 30);
        let mut flag = Setting::new("flag", true);
        assert_eq!(answer(&mut flag, &[2]), Ok((Changed::Unchanged, vec![1])));
    }

    #[test]
    fn a_check_refuses_a_value_and_keeps_the_one_held() {
        let mut rate = Setting::new("app.rate", 1.0f64).checked(positive);
        assert_eq!(
            answer(&mut rate, &(-1.0f64).to_le_bytes()),
            Err(RpcError::Invalid)
        );
        assert_eq!(
            answer(&mut rate, &f64::NAN.to_le_bytes()),
            Err(RpcError::Invalid)
        );
        assert_eq!(rate.get(), 1.0);
    }

    /// A write equal to the value held leaves it, so what the setting replies
    /// never moves without an announcement.
    #[test]
    fn an_equal_write_keeps_the_value_held() {
        let mut offset = Setting::new("app.offset", 0.0f32);
        assert_eq!(
            answer(&mut offset, &(-0.0f32).to_le_bytes()),
            Ok((Changed::Unchanged, 0.0f32.to_le_bytes().to_vec()))
        );
        assert_eq!(
            offset.load(&(-0.0f32).to_le_bytes(), &mut Reply::new()),
            Ok(Changed::Unchanged)
        );
        assert_eq!(
            answer(&mut offset, &[]),
            Ok((Changed::Unchanged, vec![0; 4]))
        );
    }

    #[test]
    fn a_reset_restores_the_value_a_boot_starts_from() {
        let mut enable = Setting::new("app.enable", true);
        assert_eq!(answer(&mut enable, &[0]), Ok((Changed::Changed, vec![0])));
        enable.reset();
        assert!(enable.get());
        assert_eq!(enable.name(), "app.enable");
    }

    #[test]
    fn a_setting_saves_what_it_holds_and_loads_what_was_stored() {
        let mut gain = Setting::new("app.gain", 3u16).persistent();
        answer(&mut gain, &7u16.to_le_bytes()).unwrap();

        let mut out = Reply::new();
        gain.save(&mut out).unwrap();
        assert_eq!(out.to_vec(), vec![7, 0]);

        let mut out = Reply::new();
        assert_eq!(
            gain.load(&9u16.to_le_bytes(), &mut out),
            Ok(Changed::Changed)
        );
        assert_eq!(out.to_vec(), vec![9, 0]);
        assert_eq!(
            gain.load(&9u16.to_le_bytes(), &mut Reply::new()),
            Ok(Changed::Unchanged)
        );
        assert_eq!(gain.load(&[9], &mut Reply::new()), Err(RpcError::ArgsSize));

        gain.reset();
        assert_eq!(gain.get(), 3);
    }

    #[test]
    fn a_developer_setting_declares_the_bits_that_lock_it() {
        let cal = Setting::new("imu.cal.x", 0.0f64).persistent().privileged();
        assert!(cal.spec().access.is_privileged());
        assert!(cal.spec().access.contains(Access::PERSISTENT));
        assert!(cal.spec().access.contains(Access::ANNOUNCED));
    }

    /// A described setting takes the values the range of its facts holds, its ends included,
    /// refuses any other as out of range, a NaN too, and keeps what it held.
    #[test]
    fn a_described_setting_takes_only_what_its_range_holds() {
        use crate::rpc::Role;
        static WHOLE: Facts = Facts::new(Role::Request).range(&Range::int(2, 5));
        static REAL: Facts = Facts::new(Role::Request).range(&Range::float(-1.5, 1.5));

        let mut whole = Setting::new("test.whole", 3u8).described(&WHOLE);
        for (value, taken) in [(1u8, false), (2, true), (5, true), (6, false)] {
            assert_eq!(whole.put(value, Unlimited).is_ok(), taken, "{value}");
        }
        assert_eq!(whole.put(9, Unlimited), Err(RpcError::Range));
        assert_eq!(whole.get(), 5);
        assert_eq!(whole.spec().facts, &WHOLE);

        let mut real = Setting::new("test.real", 0.0f32).described(&REAL);
        for (value, taken) in [
            (-1.5f32, true),
            (1.5, true),
            (1.6, false),
            (f32::NAN, false),
        ] {
            assert_eq!(real.put(value, Unlimited).is_ok(), taken, "{value}");
        }
    }

    #[test]
    fn a_text_cell_holds_as_much_as_it_is_given() {
        let mut password = Setting::new("dev.priv.password", Text::<16>::from("test-password"));
        assert_eq!(password.get().as_bytes(), b"test-password");
        assert_eq!(
            answer(&mut password, b"hunter2"),
            Ok((Changed::Changed, b"hunter2".to_vec()))
        );
        assert_eq!(
            answer(&mut password, b"opensesame\0\0"),
            Ok((Changed::Changed, b"opensesame".to_vec())),
            "a write is cut at the first NUL"
        );
        assert_eq!(
            answer(&mut password, &[b'x'; 15]),
            Ok((Changed::Changed, vec![b'x'; 15]))
        );
        assert_eq!(
            answer(&mut password, &[b'x'; 16]),
            Err(RpcError::ArgsSize),
            "a cell of sixteen holds fifteen bytes and the NUL that ends them"
        );
        assert_eq!(password.get().as_bytes(), &[b'x'; 15]);
        assert_eq!(
            Text::<16>::from("a string too long for the cell").as_bytes(),
            b""
        );
    }
}

#[cfg(test)]
mod bounds {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Bounds hold a value at or above the highest floor and at or below the lowest cap, the
        /// cap winning where they cross.
        #[test]
        fn bounds_hold_a_value_under_the_lowest_cap_and_over_the_highest_floor(
            caps in proptest::collection::vec(0u32..=20, 1..4),
            floors in proptest::collection::vec(0u32..=20, 1..4),
            value in 0u32..=20,
        ) {
            let bounds = floors.iter().fold(
                caps.iter().fold(Bounds::from(Unlimited), |bounds, &cap| bounds.cap(cap)),
                |bounds, &floor| bounds.floor(floor),
            );
            let (cap, floor) = (caps.iter().min().unwrap(), floors.iter().max().unwrap());
            prop_assert_eq!(bounds.clamp(value), value.max(*floor).min(*cap));
        }
    }
}
