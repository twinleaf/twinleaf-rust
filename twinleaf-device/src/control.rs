//! The control actor: what a request, a worker's outcome or the clock asks of a [`Device`],
//! stepped by a platform that owns the ports, the flash and the acquisition and performs nothing it decides.

use twinleaf_proto::log::LogLevel;
use twinleaf_proto::packet::{PacketType, PacketView};
use twinleaf_proto::rpc::RpcError;
use twinleaf_proto::RpcRequestId;

use crate::data::Streams;
use crate::declare::Board;
use crate::device::{self, Actions, Deferred, FlashOp, Input, Lanes, Pending, SyncRequest};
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
    /// The stored configuration, read for a `dev.conf.load`, or with no asker for the boot's restore.
    Loaded(Option<Asker<P>>, Result<&'p [u8], RpcError>),
    /// A flash operation's outcome and reply, or with no asker an autosave's.
    Flashed(Option<Asker<P>>, Result<&'p [u8], RpcError>),
    /// A firmware commit's outcome; a committed one reboots once it is answered.
    Upgraded(Option<Asker<P>>, Result<(), RpcError>),
    /// The acquisition's outcome for a request it took.
    Acquired(Asker<P>, Result<(), RpcError>),
    /// The announcement interval came round.
    Tick,
    /// The staged acquisition request's [`Control::deadline`] passed.
    Expired {
        /// Whether the platform took it back out of its mailbox, unserved.
        unserved: bool,
    },
}

/// What the platform sees as it hands an event in.
#[derive(Debug, Clone, Copy)]
pub struct Seen {
    /// The time status its synchronization last stored, for `sync.status`.
    pub time_status: u8,
    /// Whether the flash's mailbox takes an operation.
    pub flash_room: bool,
    /// Whether the acquisition's mailbox takes a request.
    pub acquire_room: bool,
}

/// What a step decided and the platform carries out, every field consumed once as
/// [`Actions`] is.
pub struct Effects<'p, P> {
    /// An RPC no table entry answers, for the platform to answer: who asked, the name the table
    /// declares, and the argument bytes.
    pub call: Option<(Asker<P>, &'static str, &'p [u8])>,
    /// An operation for the flash, with who to answer, none for an autosave.
    pub flash: Option<(Option<Asker<P>>, FlashOp)>,
    /// A request for the acquisition, with who to answer.
    pub acquire: Option<(Asker<P>, SyncRequest)>,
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

/// The device, the acquisition request staged in its mailbox and when it expires, and the
/// restore's log line, held for the first tick.
pub struct Control<S: Board, P> {
    /// The device whose requests it answers.
    pub device: Device<S>,
    staged: Option<(Asker<P>, u64)>,
    unsaid: Option<(LogLevel, &'static str)>,
}

impl<S: Board, P: Copy + PartialEq> Control<S, P> {
    /// The actor of `device`, with nothing staged and nothing to say.
    pub fn new(device: Device<S>) -> Self {
        Self {
            device,
            staged: None,
            unsaid: None,
        }
    }

    /// When [`Event::Expired`] is due, while an acquisition request is staged.
    pub fn deadline(&self) -> Option<u64> {
        self.staged.map(|(_, at)| at)
    }

    /// Act on `event` at `now_ns`, writing every reply and announcement into `wires`, and hand
    /// back what is left to the platform.
    pub fn step<'p>(
        &mut self,
        event: Event<'p, P>,
        now_ns: u64,
        seen: Seen,
        streams: &(impl Streams + ?Sized),
        wires: &mut impl Wires<P>,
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
        match event {
            Event::Packet(_, packet) if packet.header.ptype != PacketType::RPC_REQ => {}
            Event::Packet(port, packet) => {
                self.device.set_time_status(seen.time_status);
                let mut lanes = Asking {
                    wires: &mut *wires,
                    port: Some(port),
                };
                let Actions {
                    call,
                    deferred,
                    reboot,
                    log,
                    ..
                } = self
                    .device
                    .handle(streams, Input::Packet(packet), now_ns, &mut lanes);
                let asker = |pending: Pending<'_>| Asker {
                    id: pending.id,
                    port,
                };
                effects.call = call.map(|(pending, name, args)| (asker(pending), name, args));
                match deferred {
                    Some((pending, Deferred::Flash(op))) if seen.flash_room => {
                        effects.flash = Some((Some(asker(pending)), op));
                    }
                    Some((pending, Deferred::Acquire(request))) if seen.acquire_room => {
                        self.staged = Some((asker(pending), now_ns + ANSWER_TIMEOUT_NS));
                        effects.acquire = Some((asker(pending), request));
                    }
                    Some((pending, Deferred::Flash(_) | Deferred::Acquire(_))) => {
                        answer(wires, asker(pending), Err(RpcError::Busy));
                    }
                    None => {}
                }
                (effects.confirm, effects.reboot, effects.log) = (true, reboot, log);
            }
            Event::Loaded(asker, image) => {
                let mut lanes = Asking {
                    wires,
                    port: asker.map(|asker| asker.port),
                };
                let pending = asker.map(|asker| Pending::local(asker.id));
                let Actions { log, .. } =
                    self.device
                        .handle(streams, Input::Loaded(pending, image), now_ns, &mut lanes);
                match asker {
                    Some(_) => effects.log = log,
                    None => self.unsaid = log,
                }
            }
            Event::Flashed(Some(asker), result) => answer(wires, asker, result),
            Event::Flashed(None, Ok(_)) => {}
            Event::Flashed(None, Err(_)) => {
                self.device.unsaved(now_ns);
                effects.log = Some((LogLevel::WARNING, "the configuration did not autosave"));
            }
            Event::Upgraded(asker, result) => {
                if let Some(asker) = asker {
                    answer(wires, asker, result.map(|()| &[][..]));
                }
                effects.reboot = result.is_ok();
            }
            Event::Acquired(asker, result) => {
                self.staged.take_if(|(staged, _)| *staged == asker);
                answer(wires, asker, result.map(|()| &[][..]));
            }
            Event::Tick => {
                self.device.set_time_status(seen.time_status);
                let mut lanes = Asking { wires, port: None };
                let owed = self.device.tick(now_ns, streams, &mut lanes);
                if let (Some(image), true) = (owed, seen.flash_room) {
                    self.device.saved();
                    effects.flash = Some((None, FlashOp::ConfSave(image)));
                }
                effects.log = self.unsaid.take();
            }
            Event::Expired { unserved } => {
                if let (Some((asker, _)), true) = (self.staged.take(), unserved) {
                    answer(wires, asker, Err(RpcError::Timeout));
                }
            }
        }
        effects.loglevel = self.device.loglevel();
        effects
    }
}

/// Answer `asker` on its port's lane.
fn answer<P: Copy>(wires: &mut impl Wires<P>, asker: Asker<P>, result: Result<&[u8], RpcError>) {
    let mut lanes = Asking {
        wires,
        port: Some(asker.port),
    };
    device::answer(Pending::local(asker.id), result, &mut lanes);
}

#[cfg(test)]
mod tests {
    use twinleaf_proto::heartbeat::Heartbeat;
    use twinleaf_proto::packet::{Header, Packet};
    use twinleaf_proto::rpc::{Answer, Method};
    use twinleaf_proto::SessionId;

    use super::*;
    use crate::data::DataStream;
    use crate::device::tests::{asking, identity, image, opened, table, Board, BOOT, PASSWORD};
    use crate::device::AUTOSAVE_INTERVAL;

    /// Every packet the step wrote, with the port whose request it handled.
    #[derive(Default)]
    struct Written(Vec<(Option<u8>, Vec<u8>)>);

    impl Wires<u8> for Written {
        fn send(&mut self, packet: &[u8], asking: Option<u8>) {
            self.0.push((asking, packet.to_vec()));
        }
    }

    impl Written {
        /// The replies and errors `port` was sent since this was last asked, as its host reads them.
        fn answers(&mut self, port: u8) -> Vec<Result<Vec<u8>, RpcError>> {
            (core::mem::take(&mut self.0).into_iter())
                .filter(|(asking, _)| *asking == Some(port))
                .filter_map(|(_, packet)| {
                    let header = Header::parse_prefix(&packet).unwrap();
                    match Answer::parse(header.ptype, &packet[header.payload_range()])? {
                        Answer::Reply(reply) => Some(Ok(reply.value.to_vec())),
                        Answer::Error(error) => Some(Err(error.error())),
                    }
                })
                .collect()
        }
    }

    /// A control actor over the tests' board, what it wrote, and what its platform sees.
    struct Bench {
        control: Control<Board, u8>,
        written: Written,
        seen: Seen,
    }

    fn bench() -> Bench {
        Bench {
            control: Control::new(opened(
                identity(),
                table(Board::new()),
                Board::new(),
                PASSWORD,
            )),
            written: Written::default(),
            seen: Seen {
                time_status: 0,
                flash_room: true,
                acquire_room: true,
            },
        }
    }

    /// The request id every [`asking`] packet carries.
    const ID: RpcRequestId = RpcRequestId::new(7);

    impl Bench {
        fn step(&mut self, event: Event<'static, u8>, now_ns: u64) -> Effects<'static, u8> {
            let none: [DataStream<4>; 0] = [];
            (self.control).step(event, now_ns, self.seen, &none[..], &mut self.written)
        }

        fn ask(&mut self, port: u8, name: &str, args: &[u8], now_ns: u64) -> Effects<'static, u8> {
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
            bench.written.0.is_empty(),
            "traffic that is no request is ignored"
        );
        assert!(bench.ask(0, "dev.name", &[], BOOT).confirm);
    }

    /// A deferred request goes to its worker with who asked while its mailbox has room, and is
    /// refused as busy on the asking port when it has none.
    #[test]
    fn a_deferred_request_is_handed_over_while_its_mailbox_has_room_and_busy_otherwise() {
        let asker = Asker { id: ID, port: 1 };
        for (name, flashed) in [
            ("dev.firmware.upload", true),
            ("dev.firmware.upgrade", true),
            ("dev.firmware.abort", true),
            ("dev.conf.save", true),
            ("dev.conf.load", true),
            ("dev.conf.reset", true),
            ("dev.start", false),
            ("dev.stop", false),
            ("dev.restart", false),
        ] {
            let mut bench = bench();
            let effects = bench.ask(1, name, &[], BOOT);
            let handed = match flashed {
                true => effects.flash.is_some_and(|(to, _)| to == Some(asker)),
                false => effects.acquire.is_some_and(|(to, _)| to == asker),
            };
            assert!(handed, "{name} reaches its worker");
            assert_eq!(
                bench.written.answers(1),
                [],
                "{name} is the worker's to answer"
            );

            (bench.seen.flash_room, bench.seen.acquire_room) = (false, false);
            let effects = bench.ask(1, name, &[], BOOT);
            assert!(
                effects.flash.is_none() && effects.acquire.is_none(),
                "{name}"
            );
            assert_eq!(bench.written.answers(1), [Err(RpcError::Busy)], "{name}");
        }
    }

    /// A staged acquisition request is refused at its deadline only if its mailbox still held it,
    /// and an outcome answers it and ends the wait.
    #[test]
    fn a_staged_acquisition_times_out_only_unserved() {
        let mut bench = bench();
        let asker = Asker { id: ID, port: 0 };
        bench.ask(0, "dev.start", &[], BOOT);
        assert_eq!(bench.control.deadline(), Some(BOOT + ANSWER_TIMEOUT_NS));
        bench.step(Event::Expired { unserved: false }, BOOT + ANSWER_TIMEOUT_NS);
        assert_eq!(
            (bench.control.deadline(), bench.written.answers(0)),
            (None, vec![])
        );

        bench.ask(0, "dev.start", &[], BOOT);
        bench.step(Event::Expired { unserved: true }, BOOT + ANSWER_TIMEOUT_NS);
        assert_eq!(bench.written.answers(0), [Err(RpcError::Timeout)]);

        bench.ask(0, "dev.stop", &[], BOOT);
        bench.step(Event::Acquired(asker, Ok(())), BOOT);
        assert_eq!(
            (bench.control.deadline(), bench.written.answers(0)),
            (None, vec![Ok(vec![])])
        );
    }

    /// An unsaved change is handed to the flash once an autosave interval on, as soon as the flash
    /// has room, and once.
    #[test]
    fn an_unsaved_change_is_handed_to_the_flash_once_it_has_room() {
        let mut bench = bench();
        bench.ask(0, "board.second", &42u32.to_le_bytes(), BOOT);
        let due = BOOT + AUTOSAVE_INTERVAL;
        bench.seen.flash_room = false;
        assert!(bench.step(Event::Tick, due).flash.is_none());
        bench.seen.flash_room = true;
        let flash = bench.step(Event::Tick, due + 1).flash;
        assert!(matches!(flash, Some((None, FlashOp::ConfSave(_)))));
        assert!(
            bench.step(Event::Tick, due + 2).flash.is_none(),
            "one save, not a save a tick"
        );
    }

    /// A failed autosave is said as a warning and retried one autosave interval after it failed.
    #[test]
    fn a_failed_autosave_warns_and_is_retried_one_interval_later() {
        let mut bench = bench();
        bench.ask(0, "board.second", &42u32.to_le_bytes(), BOOT);
        assert!(bench
            .step(Event::Tick, BOOT + AUTOSAVE_INTERVAL)
            .flash
            .is_some());
        let failed = BOOT + AUTOSAVE_INTERVAL + 1_000_000;
        let effects = bench.step(Event::Flashed(None, Err(RpcError::Internal)), failed);
        assert_eq!(
            effects.log,
            Some((LogLevel::WARNING, "the configuration did not autosave"))
        );
        assert!(
            bench.step(Event::Tick, failed + 1).flash.is_none(),
            "not at once"
        );
        let early = bench
            .step(Event::Tick, failed + AUTOSAVE_INTERVAL - 1)
            .flash;
        assert!(early.is_none(), "not before the interval");
        let retried = bench.step(Event::Tick, failed + AUTOSAVE_INTERVAL).flash;
        assert!(matches!(retried, Some((None, FlashOp::ConfSave(_)))));
    }

    /// The boot's restore is said at the first tick, once.
    #[test]
    fn a_restores_line_is_said_at_the_first_tick() {
        let mut bench = bench();
        let corrupt = Event::Loaded(None, Ok(&[0xFF; 16][..]));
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

    /// A configuration read for `dev.conf.load` is applied, announced, and then answered.
    #[test]
    fn a_loaded_configuration_is_announced_and_then_answered() {
        let mut bench = bench();
        let loaded = image(&[("board.first", &99u32.to_le_bytes())])
            .as_slice()
            .to_vec()
            .leak();
        bench.step(
            Event::Loaded(Some(Asker { id: ID, port: 1 }), Ok(loaded)),
            BOOT,
        );
        let kinds: Vec<PacketType> = (bench.written.0.iter())
            .filter(|(asking, _)| *asking == Some(1))
            .map(|(_, packet)| Header::parse_prefix(packet).unwrap().ptype)
            .collect();
        assert_eq!(kinds, [PacketType::SETTING, PacketType::RPC_REP]);
        bench.ask(0, "board.first", &[], BOOT);
        assert_eq!(bench.written.answers(0), [Ok(99u32.to_le_bytes().to_vec())]);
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
