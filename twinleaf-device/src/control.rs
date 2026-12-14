//! The control actor: what a request, a worker's outcome or the clock asks of a [`Device`],
//! stepped by a platform that owns the ports, the flash and the acquisition and performs nothing it decides.

use twinleaf_proto::log::LogLevel;
use twinleaf_proto::packet::{Packet, PacketType, PacketView};
use twinleaf_proto::rpc::RpcError;
use twinleaf_proto::RpcRequestId;

use crate::data::Streams;
use crate::declare::Board;
use crate::device::{
    self, Actions, Deferred, FlashOp, FlashWork, Input, Lanes, Pending, SyncRequest,
};
use crate::egress::{Cursor, Kept, Replies};
use crate::{Device, Sink};

/// How long an acquisition request waits in its mailbox before it is refused with a timeout.
pub const ANSWER_TIMEOUT_NS: u64 = 500_000_000;

/// The request an outcome answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Asker<P> {
    /// The id its answer carries.
    pub id: RpcRequestId,
    /// The port that asked.
    pub port: P,
}

/// One thing that happens to the control actor.
pub enum Event<'p, P> {
    /// A packet a port framed, addressed to this device.
    Packet(P, PacketView<'p>),
    /// The stored configuration, read for the `dev.conf.load` the flash serves, or for the boot's
    /// restore while it serves none.
    Loaded(Result<&'p [u8], RpcError>),
    /// The outcome and reply of the operation the flash serves.
    Flashed(Result<&'p [u8], RpcError>),
    /// A firmware commit's outcome; a committed one reboots once it is answered.
    Upgraded(Result<(), RpcError>),
    /// The acquisition's outcome for the request it took.
    Acquired(Result<(), RpcError>),
    /// The announcement interval came round.
    Tick,
    /// [`Control::deadline`] passed.
    Expired {
        /// Whether the platform took the request it was handed back out of its mailbox, unserved.
        unserved: bool,
    },
}

/// What the platform sees as it hands an event in.
#[derive(Debug, Clone, Copy)]
pub struct Seen {
    /// The time status its synchronization last stored, for `sync.status`.
    pub time_status: u8,
}

/// What a step decided and the platform carries out, every field consumed once as
/// [`Actions`] is.
pub struct Effects<'p, P> {
    /// An RPC no table entry answers, for the platform to answer: who asked, the name the table
    /// declares, and the argument bytes.
    pub call: Option<(Asker<P>, &'static str, &'p [u8])>,
    /// An operation for the flash, idle until now.
    pub flash: Option<FlashOp>,
    /// A request for the acquisition, idle until now.
    pub acquire: Option<SyncRequest>,
    /// A valid request came, so the running image is good.
    pub confirm: bool,
    /// The reply is written: flush every port, then reset.
    pub reboot: bool,
    /// What the platform's own logging is gated on from here on.
    pub loglevel: LogLevel,
    /// A line for the platform's log.
    pub log: Option<(LogLevel, &'static str)>,
}

/// Every port's lanes, as a platform writes into them.
pub trait Wires<P> {
    /// Send `packet` where its kind routes it, a reply to `asking`.
    fn send(&mut self, packet: &[u8], asking: Option<P>);
}

/// Every port's replies, whose slots hold the deferred requests waiting and served.
pub trait Slots<P> {
    /// Hands `visit` each port, the control ring's head and the port's replies, waking what waits
    /// on them after.
    fn visit(&mut self, visit: &mut dyn FnMut(P, Cursor, &mut Replies));
}

/// [`Wires`] as the device writes into them, a reply going to `port`.
pub struct Asking<'w, W, P> {
    /// Every port's lanes.
    pub wires: &'w mut W,
    /// The port whose request is handled, if any.
    pub port: Option<P>,
}

impl<W: Wires<P>, P: Copy> Lanes for Asking<'_, W, P> {
    fn reply(&mut self, packet: &[u8]) {
        self.wires.send(packet, self.port);
    }

    fn announce(&mut self, packet: &[u8]) {
        self.wires.send(packet, self.port);
    }

    fn event(&mut self, packet: &[u8]) {
        self.wires.send(packet, self.port);
    }
}

impl<W: Wires<P>, P: Copy> Sink for Asking<'_, W, P> {
    fn send(&mut self, packet: &[u8]) {
        self.wires.send(packet, self.port);
    }
}

/// Where a step writes a reply: to the port that asked, if any, or into the slot of the `seq`th
/// deferred request.
#[derive(Clone, Copy)]
enum To<P> {
    Port(Option<P>),
    Slot(u64),
}

/// [`Wires`] as a step writes into them, a reply going [`To`] where it says.
struct Writing<'w, W, P> {
    wires: &'w mut W,
    to: To<P>,
}

impl<'w, W, P> Writing<'w, W, P> {
    fn new(wires: &'w mut W, to: To<P>) -> Self {
        Self { wires, to }
    }
}

impl<W: Wires<P> + Slots<P>, P: Copy> Lanes for Writing<'_, W, P> {
    fn reply(&mut self, packet: &[u8]) {
        match self.to {
            To::Port(port) => self.wires.send(packet, port),
            To::Slot(seq) => {
                let reply = Packet::from_slice(packet).expect("a device packet fits a packet");
                (self.wires)
                    .visit(&mut |_, control, replies| replies.fill(seq, control, reply.clone()));
            }
        }
    }

    fn announce(&mut self, packet: &[u8]) {
        self.wires.send(packet, None);
    }

    fn event(&mut self, packet: &[u8]) {
        self.wires.send(packet, None);
    }
}

impl<W: Wires<P> + Slots<P>, P: Copy> Sink for Writing<'_, W, P> {
    fn send(&mut self, packet: &[u8]) {
        self.reply(packet);
    }
}

/// What the flash serves.
#[derive(Clone, Copy)]
enum Flashing {
    Idle,
    Asked(FlashWork),
    Autosave,
}

/// What the acquisition serves, a request handed over with when it times out untaken.
#[derive(Clone, Copy)]
enum Acquiring {
    Idle,
    Handed(u64),
    Taken,
}

/// Which worker a deferred request waits for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Worker {
    Flash,
    Acquisition,
}

impl Worker {
    fn of(work: Deferred) -> Self {
        match work {
            Deferred::Flash(_) => Self::Flash,
            Deferred::Acquire(_) => Self::Acquisition,
        }
    }
}

/// The device, what its flash and acquisition serve, the deferred requests counted so far, and
/// the restore's log line, held for the first tick.
pub struct Control<S: Board> {
    /// The device whose requests it answers.
    pub device: Device<S>,
    arrived: u64,
    flash: Flashing,
    acquisition: Acquiring,
    unsaid: Option<(LogLevel, &'static str)>,
}

impl<S: Board> Control<S> {
    /// The actor of `device`, its workers idle and nothing to say.
    pub fn new(device: Device<S>) -> Self {
        Self {
            device,
            arrived: 0,
            flash: Flashing::Idle,
            acquisition: Acquiring::Idle,
            unsaid: None,
        }
    }

    /// When [`Event::Expired`] is due: the timeout of the acquisition request handed over and
    /// not known taken.
    pub fn deadline(&self) -> Option<u64> {
        match self.acquisition {
            Acquiring::Handed(due) => Some(due),
            Acquiring::Idle | Acquiring::Taken => None,
        }
    }

    /// Power-cycles the device as [`Device::reboot`] does, its workers idle and every request
    /// they held forgotten.
    pub fn reboot(
        &mut self,
        session: twinleaf_proto::SessionId,
        now_ns: u64,
        streams: &(impl Streams + ?Sized),
        lanes: &mut (impl Lanes + ?Sized),
    ) {
        (self.flash, self.acquisition) = (Flashing::Idle, Acquiring::Idle);
        self.device.reboot(session, now_ns, streams, lanes);
    }

    /// Act on `event` at `now_ns`, writing every reply and announcement into `wires` and keeping
    /// a deferred request in its slot until its worker is idle, and hand back what is left to the
    /// platform.
    pub fn step<'p, P: Copy + PartialEq>(
        &mut self,
        event: Event<'p, P>,
        now_ns: u64,
        seen: Seen,
        streams: &(impl Streams + ?Sized),
        wires: &mut (impl Wires<P> + Slots<P>),
    ) -> Effects<'p, P> {
        let mut effects = Effects {
            call: None,
            flash: None,
            acquire: None,
            confirm: false,
            reboot: false,
            loglevel: self.device.loglevel(),
            log: None,
        };
        let mut owed = None;
        match event {
            Event::Packet(_, packet) if packet.header.ptype != PacketType::RPC_REQ => {}
            Event::Packet(port, packet) => {
                self.device.set_time_status(seen.time_status);
                let mut lanes = Writing::new(&mut *wires, To::Port(Some(port)));
                let Actions {
                    call,
                    deferred,
                    reboot,
                    log,
                    ..
                } = self
                    .device
                    .handle(streams, Input::Packet(packet), now_ns, &mut lanes);
                effects.call = call.map(|(pending, name, args)| {
                    let asker = Asker {
                        id: pending.id,
                        port,
                    };
                    (asker, name, args)
                });
                if let Some((pending, work, args)) = deferred {
                    self.arrived += 1;
                    let (seq, mut parked) = (self.arrived, false);
                    wires.visit(&mut |at, _, replies| {
                        parked |= at == port && replies.park(seq, pending.id, work, args);
                    });
                    if !parked {
                        let mut lanes = Writing::new(&mut *wires, To::Port(Some(port)));
                        device::answer(pending, Err(RpcError::Internal), &mut lanes);
                    }
                }
                (effects.confirm, effects.reboot, effects.log) = (true, reboot, log);
            }
            Event::Loaded(image) => {
                let rider = oldest(wires, true, Worker::Flash);
                let to = rider.map_or(To::Port(None), |kept| To::Slot(kept.seq));
                let loaded = Input::Loaded(rider.map(|kept| Pending::local(kept.id)), image);
                let mut lanes = Writing::new(wires, to);
                let Actions { log, .. } = self.device.handle(streams, loaded, now_ns, &mut lanes);
                match self.flash {
                    Flashing::Asked(_) => (self.flash, effects.log) = (Flashing::Idle, log),
                    Flashing::Idle | Flashing::Autosave => self.unsaid = log,
                }
            }
            Event::Flashed(result) => {
                if result.is_err() {
                    match self.flash {
                        Flashing::Autosave => {
                            self.device.unsaved(now_ns);
                            effects.log =
                                Some((LogLevel::WARNING, "the configuration did not autosave"));
                        }
                        Flashing::Asked(FlashWork::ConfSave) => self.device.unsaved(now_ns),
                        Flashing::Asked(
                            FlashWork::Upload
                            | FlashWork::Upgrade
                            | FlashWork::Abort
                            | FlashWork::ConfLoad
                            | FlashWork::ConfReset,
                        )
                        | Flashing::Idle => {}
                    }
                }
                self.flash = Flashing::Idle;
                answer(wires, Worker::Flash, result);
            }
            Event::Upgraded(result) => {
                self.flash = Flashing::Idle;
                answer(wires, Worker::Flash, result.map(|()| &[][..]));
                effects.reboot = result.is_ok();
            }
            Event::Acquired(result) => {
                self.acquisition = Acquiring::Idle;
                answer(wires, Worker::Acquisition, result.map(|()| &[][..]));
            }
            Event::Tick => {
                self.device.set_time_status(seen.time_status);
                let mut lanes = Writing::new(&mut *wires, To::Port(None));
                owed = self.device.tick(now_ns, streams, &mut lanes);
                effects.log = self.unsaid.take();
            }
            Event::Expired { unserved } => match (self.acquisition, unserved) {
                (Acquiring::Handed(_), true) => {
                    self.acquisition = Acquiring::Idle;
                    answer(wires, Worker::Acquisition, Err(RpcError::Timeout));
                }
                (Acquiring::Handed(_), false) => self.acquisition = Acquiring::Taken,
                (Acquiring::Idle | Acquiring::Taken, true | false) => {}
            },
        }
        effects.flash = self.serve_flash(wires);
        if let (Some(image), Flashing::Idle) = (owed, self.flash) {
            self.device.saved();
            self.flash = Flashing::Autosave;
            effects.flash = Some(FlashOp::ConfSave(image));
        }
        if let (
            Acquiring::Idle,
            Some(Kept {
                seq,
                work: Deferred::Acquire(request),
                ..
            }),
        ) = (self.acquisition, oldest(wires, false, Worker::Acquisition))
        {
            take(wires, seq);
            self.acquisition = Acquiring::Handed(now_ns + ANSWER_TIMEOUT_NS);
            effects.acquire = Some(request);
        }
        effects.loglevel = self.device.loglevel();
        effects
    }

    /// Hands the flash, if idle, the oldest request waiting for it, a save with every save
    /// waiting directly behind it, answering one it refuses at once and trying the next.
    fn serve_flash<P: Copy>(&mut self, wires: &mut (impl Wires<P> + Slots<P>)) -> Option<FlashOp> {
        while let Flashing::Idle = self.flash {
            let Kept {
                seq,
                work: Deferred::Flash(work),
                ..
            } = oldest(wires, false, Worker::Flash)?
            else {
                return None;
            };
            let args = take(wires, seq)?;
            if work == FlashWork::ConfSave {
                while let Some(Kept {
                    seq,
                    work: Deferred::Flash(FlashWork::ConfSave),
                    ..
                }) = oldest(wires, false, Worker::Flash)
                {
                    take(wires, seq);
                }
            }
            match self.device.op(work, args) {
                Ok(op) => {
                    self.flash = Flashing::Asked(work);
                    return Some(op);
                }
                Err(error) => answer(wires, Worker::Flash, Err(error)),
            }
        }
        None
    }
}

/// The oldest request of any port's that `worker` serves, if `served`, or that waits for it.
fn oldest<P>(slots: &mut impl Slots<P>, served: bool, worker: Worker) -> Option<Kept> {
    let mut oldest = None;
    slots.visit(&mut |_, _, replies| {
        oldest = (oldest.take().into_iter())
            .chain(replies.kept())
            .filter(|kept: &Kept| kept.served == served && Worker::of(kept.work) == worker)
            .min_by_key(|kept| kept.seq);
    });
    oldest
}

/// Hands the `seq`th request to its worker, with its arguments.
fn take<P>(slots: &mut impl Slots<P>, seq: u64) -> Option<crate::rpc::Reply> {
    let mut args = None;
    slots.visit(&mut |_, _, replies| args = args.take().or_else(|| replies.serve(seq)));
    args
}

/// Answers every request `worker` serves with `result`, in the order they arrived.
fn answer<P: Copy>(
    wires: &mut (impl Wires<P> + Slots<P>),
    worker: Worker,
    result: Result<&[u8], RpcError>,
) {
    while let Some(Kept { seq, id, .. }) = oldest(wires, true, worker) {
        let mut lanes = Writing::new(&mut *wires, To::Slot(seq));
        device::answer(Pending::local(id), result, &mut lanes);
    }
}

#[cfg(test)]
mod tests {
    use twinleaf_proto::heartbeat::Heartbeat;
    use twinleaf_proto::packet::Header;
    use twinleaf_proto::rpc::{Answer, Method};
    use twinleaf_proto::SessionId;

    use super::*;
    use crate::data::DataStream;
    use crate::device::tests::{asking, identity, image, opened, table, Board, BOOT, PASSWORD};
    use crate::device::AUTOSAVE_INTERVAL;
    use crate::egress::{self, Route, Slot};

    /// Slots each port's replies hold.
    const DEPTH: usize = 4;

    /// Every packet the step wrote but replies, with the port whose request it handled, and each
    /// port's replies.
    struct Written {
        lanes: Vec<(Option<u8>, Vec<u8>)>,
        replies: [Replies<[Slot; DEPTH]>; 2],
    }

    impl Wires<u8> for Written {
        fn send(&mut self, packet: &[u8], asking: Option<u8>) {
            match asking.filter(|_| egress::route(packet) == Some(Route::Reply)) {
                Some(port) => {
                    let replies: &mut Replies = &mut self.replies[usize::from(port)];
                    assert!(replies.push(Cursor::default(), Packet::from_slice(packet).unwrap()));
                }
                None => self.lanes.push((asking, packet.to_vec())),
            }
        }
    }

    impl Slots<u8> for Written {
        fn visit(&mut self, visit: &mut dyn FnMut(u8, Cursor, &mut Replies)) {
            (0..)
                .zip(&mut self.replies)
                .for_each(|(port, replies)| visit(port, Cursor::default(), replies));
        }
    }

    impl Written {
        /// The replies and errors `port` sends since this was last asked, as its host reads them.
        fn answers(&mut self, port: u8) -> Vec<Result<Vec<u8>, RpcError>> {
            let replies: &mut Replies = &mut self.replies[usize::from(port)];
            core::iter::from_fn(|| replies.pop())
                .map(|packet| {
                    let header = Header::parse_prefix(packet.as_slice()).unwrap();
                    let payload = &packet.as_slice()[header.payload_range()];
                    match Answer::parse(header.ptype, payload).unwrap() {
                        Answer::Reply(reply) => Ok(reply.value.to_vec()),
                        Answer::Error(error) => Err(error.error()),
                    }
                })
                .collect()
        }
    }

    /// A control actor over the tests' board and what it wrote.
    struct Bench {
        control: Control<Board>,
        written: Written,
    }

    fn bench() -> Bench {
        let mut replies = [Replies::new(), Replies::new()];
        (replies.iter_mut()).for_each(|replies| (replies as &mut Replies).open());
        Bench {
            control: Control::new(opened(
                identity(),
                table(Board::new()),
                Board::new(),
                PASSWORD,
            )),
            written: Written {
                lanes: Vec::new(),
                replies,
            },
        }
    }

    impl Bench {
        fn step(&mut self, event: Event<'static, u8>, now_ns: u64) -> Effects<'static, u8> {
            let none: [DataStream<4>; 0] = [];
            let seen = Seen { time_status: 0 };
            (self.control).step(event, now_ns, seen, &none[..], &mut self.written)
        }

        /// `port`'s host asks `name`, the request taking one of the port's credits.
        fn ask(&mut self, port: u8, name: &str, args: &[u8], now_ns: u64) -> Effects<'static, u8> {
            let replies: &mut Replies = &mut self.written.replies[usize::from(port)];
            assert!(replies.credit(), "{name} finds a credit");
            let packet = asking(Method::ByName(name.as_bytes()), args, &[]).leak();
            let (view, _) = PacketView::parse_prefix(packet).unwrap();
            self.step(Event::Packet(port, view), now_ns)
        }
    }

    /// Only a request proves the running image answers, and anything else is left alone.
    #[test]
    fn only_a_request_confirms_the_image() {
        let mut bench = bench();
        let mut buf = [0; Packet::MAX_SIZE];
        let beat = Heartbeat::Session {
            session: SessionId::new(1),
            settings: Some(0),
        };
        let len = beat.write(&mut buf).unwrap();
        let (view, _) = PacketView::parse_prefix(Vec::from(&buf[..len]).leak()).unwrap();
        assert!(!bench.step(Event::Packet(0, view), BOOT).confirm);
        assert!(
            bench.written.lanes.is_empty(),
            "traffic that is no request is ignored"
        );
        assert!(bench.ask(0, "dev.name", &[], BOOT).confirm);
    }

    /// A deferred request goes to its idle worker at once, and while the worker is busy waits in
    /// its slot, unanswered, to be handed over as the outcome answers the one before it.
    #[test]
    fn a_deferred_request_waits_for_its_busy_worker_and_follows_the_outcome() {
        for name in [
            "dev.firmware.upload",
            "dev.firmware.upgrade",
            "dev.firmware.abort",
            "dev.conf.save",
            "dev.conf.load",
            "dev.conf.reset",
            "dev.start",
            "dev.stop",
            "dev.restart",
        ] {
            let mut bench = bench();
            let flashed = !name.starts_with("dev.st") && name != "dev.restart";
            let handed = |effects: &Effects<'_, u8>| match flashed {
                true => effects.flash.is_some(),
                false => effects.acquire.is_some(),
            };
            assert!(
                handed(&bench.ask(1, name, &[], BOOT)),
                "{name} reaches its worker"
            );
            assert!(!handed(&bench.ask(0, name, &[], BOOT)), "{name} waits");
            assert_eq!(
                (bench.written.answers(0), bench.written.answers(1)),
                (vec![], vec![]),
                "{name} is answered by its outcome"
            );
            let outcome = match (flashed, name) {
                (true, "dev.firmware.upgrade") => Event::Upgraded(Err(RpcError::State)),
                (true, "dev.conf.load") => Event::Loaded(Err(RpcError::State)),
                (true, _) => Event::Flashed(Ok(&[])),
                (false, _) => Event::Acquired(Ok(())),
            };
            assert!(
                handed(&bench.step(outcome, BOOT)),
                "{name} follows the outcome"
            );
            assert_eq!(bench.written.answers(1).len(), 1, "{name}");
            assert_eq!(bench.written.answers(0), [], "{name}");
        }
    }

    /// The saves waiting directly behind the one a write starts for ride the next write together,
    /// each answered its outcome in the order they asked, and anything else waiting between them
    /// splits the ride.
    #[test]
    fn saves_waiting_together_ride_one_write_and_each_hears_its_outcome() {
        for outcome in [Ok(&[][..]), Err(RpcError::Internal)] {
            let mut bench = bench();
            assert!(bench.ask(0, "dev.conf.reset", &[], BOOT).flash.is_some());
            (0..3).for_each(|_| assert!(bench.ask(0, "dev.conf.save", &[], BOOT).flash.is_none()));
            let flash = bench.step(Event::Flashed(Ok(&[])), BOOT).flash;
            assert!(
                matches!(flash, Some(FlashOp::ConfSave(_))),
                "one write for three saves"
            );
            assert_eq!(bench.written.answers(0), [Ok(vec![])]);
            assert!(bench.step(Event::Flashed(outcome), BOOT).flash.is_none());
            let answered = outcome.map(<[u8]>::to_vec);
            assert_eq!(bench.written.answers(0), vec![answered; 3]);
        }
        let mut bench = bench();
        bench.ask(0, "dev.conf.reset", &[], BOOT);
        bench.ask(0, "dev.conf.save", &[], BOOT);
        bench.ask(1, "dev.conf.reset", &[], BOOT);
        bench.ask(0, "dev.conf.save", &[], BOOT);
        let ops: Vec<_> = (0..3)
            .map(|_| bench.step(Event::Flashed(Ok(&[])), BOOT).flash)
            .map(|op| op.map(|op| matches!(op, FlashOp::ConfSave(_))))
            .collect();
        assert_eq!(ops, [Some(true), Some(false), Some(true)]);
    }

    /// The acquisition request handed over is refused at its deadline only if the platform still
    /// held it, and an outcome answers it.
    #[test]
    fn a_handed_acquisition_times_out_only_unserved() {
        let mut bench = bench();
        bench.ask(0, "dev.start", &[], BOOT);
        assert_eq!(bench.control.deadline(), Some(BOOT + ANSWER_TIMEOUT_NS));
        bench.step(Event::Expired { unserved: false }, BOOT + ANSWER_TIMEOUT_NS);
        assert_eq!(
            (bench.control.deadline(), bench.written.answers(0)),
            (None, vec![])
        );
        bench.step(Event::Acquired(Ok(())), BOOT + ANSWER_TIMEOUT_NS);
        assert_eq!(bench.written.answers(0), [Ok(vec![])]);

        bench.ask(0, "dev.start", &[], BOOT);
        bench.step(Event::Expired { unserved: true }, BOOT + ANSWER_TIMEOUT_NS);
        assert_eq!(bench.written.answers(0), [Err(RpcError::Timeout)]);
        assert_eq!(bench.control.deadline(), None);
    }

    /// An unsaved change goes to the flash an autosave interval on, once the flash is idle and no
    /// save waits, and once.
    #[test]
    fn an_unsaved_change_autosaves_once_the_flash_is_idle() {
        let mut bench = bench();
        bench.ask(0, "board.second", &42u32.to_le_bytes(), BOOT);
        let due = BOOT + AUTOSAVE_INTERVAL;
        bench.ask(0, "dev.conf.reset", &[], BOOT);
        assert!(bench.step(Event::Tick, due).flash.is_none());
        let flash = bench.step(Event::Flashed(Ok(&[])), due).flash;
        assert!(flash.is_none(), "an autosave waits for a tick");
        let flash = bench.step(Event::Tick, due + 1).flash;
        assert!(matches!(flash, Some(FlashOp::ConfSave(_))));
        bench.step(Event::Flashed(Ok(&[])), due + 1);
        assert!(
            bench.step(Event::Tick, due + 2).flash.is_none(),
            "one save, not a save a tick"
        );
    }

    /// A failed save, asked or automatic, leaves the change owed from the failure, retried one
    /// autosave interval later; only the automatic one warns.
    #[test]
    fn a_failed_save_is_retried_one_interval_later() {
        for asked in [false, true] {
            let mut bench = bench();
            bench.ask(0, "board.second", &42u32.to_le_bytes(), BOOT);
            let started = match asked {
                true => bench.ask(0, "dev.conf.save", &[], BOOT),
                false => bench.step(Event::Tick, BOOT + AUTOSAVE_INTERVAL),
            };
            assert!(started.flash.is_some());
            let failed = BOOT + AUTOSAVE_INTERVAL + 1_000_000;
            let effects = bench.step(Event::Flashed(Err(RpcError::Internal)), failed);
            let warned = Some((LogLevel::WARNING, "the configuration did not autosave"));
            assert_eq!(effects.log, warned.filter(|_| !asked));
            assert!(
                bench.step(Event::Tick, failed + 1).flash.is_none(),
                "not at once"
            );
            let early = bench
                .step(Event::Tick, failed + AUTOSAVE_INTERVAL - 1)
                .flash;
            assert!(early.is_none(), "not before the interval");
            let retried = bench.step(Event::Tick, failed + AUTOSAVE_INTERVAL).flash;
            assert!(matches!(retried, Some(FlashOp::ConfSave(_))));
        }
    }

    /// The boot's restore is said at the first tick, once.
    #[test]
    fn a_restores_line_is_said_at_the_first_tick() {
        let mut bench = bench();
        let corrupt = Event::Loaded(Ok(&[0xFF; 16][..]));
        assert_eq!(bench.step(corrupt, BOOT).log, None);
        assert_eq!(
            bench.step(Event::Tick, BOOT).log,
            Some((
                LogLevel::WARNING,
                "some saved settings could not be restored"
            ))
        );
        assert_eq!(bench.step(Event::Tick, BOOT).log, None);
    }

    /// A configuration read for `dev.conf.load` is applied, announced, and answered.
    #[test]
    fn a_loaded_configuration_is_announced_and_answered() {
        let mut bench = bench();
        assert!(bench.ask(1, "dev.conf.load", &[], BOOT).flash.is_some());
        let loaded = image(&[("board.first", &99u32.to_le_bytes())])
            .as_slice()
            .to_vec()
            .leak();
        bench.step(Event::Loaded(Ok(loaded)), BOOT);
        let kinds: Vec<PacketType> = (bench.written.lanes.iter())
            .map(|(_, packet)| Header::parse_prefix(packet).unwrap().ptype)
            .collect();
        assert!(kinds.contains(&PacketType::SETTING));
        assert_eq!(bench.written.answers(1), [Ok(vec![])]);
        bench.ask(0, "board.first", &[], BOOT);
        assert_eq!(bench.written.answers(0), [Ok(99u32.to_le_bytes().to_vec())]);
    }

    /// A request whose host let the port go is never answered there, and frees its slot.
    #[test]
    fn a_closed_ports_requests_go_unanswered() {
        let mut bench = bench();
        bench.ask(0, "dev.conf.reset", &[], BOOT);
        bench.ask(0, "dev.conf.save", &[], BOOT);
        let replies: &mut Replies = &mut bench.written.replies[0];
        replies.close();
        assert_eq!(replies.credits(), DEPTH);
        assert!(bench.step(Event::Flashed(Ok(&[])), BOOT).flash.is_none());
        assert_eq!(bench.written.answers(0), []);
    }

    /// `dev.reboot` asks for the reset with its reply written, and a malformed one does not.
    #[test]
    fn a_reboot_is_asked_for_once_its_reply_is_written() {
        let mut bench = bench();
        assert!(bench.ask(0, "dev.reboot", &[], BOOT).reboot);
        assert_eq!(bench.written.answers(0), [Ok(vec![])]);
        assert!(!bench.ask(0, "dev.reboot", b"now", BOOT).reboot);
        assert_eq!(bench.written.answers(0), [Err(RpcError::ArgsSize)]);
    }
}
