extern crate std;

use std::boxed::Box;
use std::collections::{BTreeSet, VecDeque};
use std::vec;
use std::vec::Vec;

use proptest::prelude::*;
use proptest_state_machine::{prop_state_machine, ReferenceStateMachine, StateMachineTest};
use twinleaf_proto::packet::{Header, Payload};
use twinleaf_proto::route;
use twinleaf_proto::rpc::{self, Answer, Method};
use twinleaf_proto::settings::Setting;

use super::*;
use crate::device::tests::{identity, table, Board, PASSWORD};
use crate::device::{Entries, Restart, HEARTBEAT_INTERVAL};
use crate::egress::FENCE_NS;
use crate::storage::conf;
use crate::{hub, Sink};

/// Its ports: a TCP host that a reset lets go, and a UART parent that falls silent and speaks.
const PORTS: usize = 2;
/// Replies each port's queue holds.
const DEPTH: usize = 4;
/// The hop of the one child the hub routes to.
const CHILD: u8 = 1;
/// The text of every log the driver writes, numbered by its data.
const LOGGED: &str = "machine";
/// What a host asks of the flash and of the acquisition, each worker by its place here.
const WORKERS: [&[&str]; 2] = [
    &[
        SAVE,
        "dev.conf.load",
        "dev.conf.reset",
        "dev.firmware.upload",
        "dev.firmware.upgrade",
        "dev.firmware.abort",
    ],
    &["dev.start", "dev.stop", "dev.restart"],
];
const FLASH: usize = 0;
const ACQUISITION: usize = 1;
/// The request whose fellows waiting directly behind it ride with it.
const SAVE: &str = "dev.conf.save";
/// The logs a boot's load writes for what the driver's flash holds.
const RESTORED: [&str; 2] = [
    "restored the saved configuration",
    "no saved configuration; using compiled defaults",
];

type Tested = Host<Board, Owned<Box<[u8]>, PORTS, DEPTH, { egress::HUB_ORIGINS }>, PORTS>;

/// What a host sends: a request, or a heartbeat, which asks nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ask {
    Read,
    Write,
    Work(usize, &'static str),
    Beat,
    Reboot,
    Child,
    Lagged,
    Dropped,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Ask(usize, Ask),
    Serve { port: usize, collected: bool },
    Finish { failed: bool, crossed: bool },
    Wait(u64),
    Toggle(usize),
    Sample(u32),
    Log(u32),
    Child { port: usize, answered: bool },
}

/// The steps a driver takes, in any order, from a board booted at any time.
struct Steps;

impl ReferenceStateMachine for Steps {
    type State = u64;
    type Transition = Step;

    fn init_state() -> BoxedStrategy<u64> {
        (0..4 * CHECKPOINT_NS).boxed()
    }

    fn transitions(_: &u64) -> BoxedStrategy<Step> {
        let ask = prop_oneof![
            3 => Just(Ask::Read),
            3 => Just(Ask::Write),
            3 => prop::sample::select(WORKERS[FLASH]).prop_map(|name| Ask::Work(FLASH, name)),
            2 => prop::sample::select(WORKERS[ACQUISITION])
                .prop_map(|name| Ask::Work(ACQUISITION, name)),
            1 => Just(Ask::Beat),
            1 => Just(Ask::Reboot),
            2 => Just(Ask::Child),
        ];
        let wait = prop_oneof![
            8 => 1..100_000_000u64,
            2 => Just(FENCE_NS),
            4 => Just(ANSWER_TIMEOUT_NS),
            1 => Just(CONFIRM_NS),
            1 => Just(CHECKPOINT_NS),
        ];
        prop_oneof![
            4 => (0..PORTS, ask).prop_map(|(port, ask)| Step::Ask(port, ask)),
            8 => (0..PORTS, any::<bool>())
                .prop_map(|(port, collected)| Step::Serve { port, collected }),
            2 => any::<(bool, bool)>()
                .prop_map(|(failed, crossed)| Step::Finish { failed, crossed }),
            3 => wait.prop_map(Step::Wait),
            1 => (0..PORTS).prop_map(Step::Toggle),
            3 => (1..24u32).prop_map(Step::Sample),
            2 => (1..12u32).prop_map(Step::Log),
            2 => (0..PORTS, any::<bool>())
                .prop_map(|(port, answered)| Step::Child { port, answered }),
        ]
        .boxed()
    }

    fn apply(booted: u64, _: &Step) -> u64 {
        booted
    }
}

/// A request a port took and has not answered: what it asks, the value a write sets or a report
/// reads, whether its port announced that write, the announcements it had lost when taken, and the
/// outcome of the worker that served it.
#[derive(Clone, Debug)]
struct Asked {
    id: RpcRequestId,
    ask: Ask,
    value: u32,
    announced: bool,
    lost: u32,
    outcome: Option<Result<Vec<u8>, RpcError>>,
}

/// What the driver's worker holds for the host.
#[allow(clippy::large_enum_variant)]
enum Work {
    Load,
    Confirm,
    Lifetime(u32),
    Flash(FlashOp),
}

/// One boot as the driver follows it: its load, worker, acquisition and withdrawal, a reboot its
/// load holds back, its image's confirmation, its lifetime checkpoints and its unasked replies.
#[derive(Default)]
struct Boot {
    at: u64,
    fresh: bool,
    work: Option<Work>,
    acquired: Option<u64>,
    withdrawing: bool,
    held: bool,
    vouched: bool,
    confirmed: bool,
    restored: u32,
    loaded_ms: Vec<u32>,
    checkpoint: Option<u64>,
    unasked: u32,
}

/// The last numbered sample and log a port's host heard, each with the port's losses then.
#[derive(Clone, Copy, Debug, Default)]
struct Heard {
    sample: Option<(u32, u32)>,
    log: Option<(u32, u32)>,
}

/// A board's driver around the host: its clock, boot, links, flash and hub, what each port's
/// host asked, was excused from and heard, what waits for each worker and what each serves, and the
/// fence a reboot set.
struct Driver {
    host: Tested,
    now: u64,
    session: u32,
    boot: Boot,
    holders: [Holder; PORTS],
    inbound: [VecDeque<(Ask, Vec<u8>)>; PORTS],
    flushing: [bool; PORTS],
    asked: [Vec<Asked>; PORTS],
    excused: [BTreeSet<RpcRequestId>; PORTS],
    routed: [VecDeque<RpcRequestId>; PORTS],
    heard: [Heard; PORTS],
    waiting: [VecDeque<(usize, RpcRequestId, &'static str)>; 2],
    serving: [Vec<(usize, RpcRequestId)>; 2],
    fence: Option<(u64, [bool; PORTS])>,
    stored: Option<Entries>,
    hours: u32,
    ids: u16,
    took: Option<RpcRequestId>,
    values: u32,
    samples: u32,
    logs: u32,
}

/// A packet of `ptype` whose payload is `id`.
fn numbered(ptype: PacketType, id: u32) -> Vec<u8> {
    let mut head = [0; Header::SIZE];
    Header::new(ptype, 4).write(&mut head);
    [&head[..], &id.to_le_bytes()].concat()
}

/// The request `id` for `name` with `args`, through `hop` if it names one.
fn request(id: RpcRequestId, name: &str, args: &[u8], hop: Option<u8>) -> Vec<u8> {
    let mut buf = [0; Packet::MAX_SIZE];
    let len = rpc::write_request(&mut buf, id, Method::ByName(name.as_bytes()), args).unwrap();
    let len = hop.map_or(len, |hop| route::push_hop(&mut buf, hop).unwrap());
    buf[..len].to_vec()
}

/// A host whose board powers on at `now_ns` in `session`, on log and data rings small enough to
/// overwrite.
fn powered(session: u32, now_ns: u64) -> Tested {
    let ring = |capacity| vec![0; capacity].into_boxed_slice();
    let buffers = Owned::new(ring(egress::CONTROL_CAPACITY), ring(512), ring(64));
    let session = SessionId::new(session);
    let (board, table) = (Board::new(), table(Board::new()));
    Host::new(
        identity(),
        session,
        table,
        board,
        PASSWORD,
        now_ns,
        &(),
        buffers,
    )
}

/// What `host` has written into each of its rings.
fn heads(host: &Tested) -> [Cursor; 3] {
    [Lane::Control, Lane::Event, Lane::Data].map(|lane| host.wires.buffers.head(lane))
}

impl Driver {
    fn new(booted: u64) -> Self {
        let mut driver = Self {
            host: powered(1, booted),
            now: booted,
            session: 1,
            boot: Boot {
                at: booted,
                fresh: true,
                ..Boot::default()
            },
            holders: [Holder::Absent; PORTS],
            inbound: Default::default(),
            flushing: [false; PORTS],
            asked: Default::default(),
            excused: Default::default(),
            routed: Default::default(),
            heard: Default::default(),
            waiting: Default::default(),
            serving: Default::default(),
            fence: None,
            stored: None,
            hours: 0,
            ids: 0,
            took: None,
            values: 100,
            samples: 0,
            logs: 0,
        };
        (0..PORTS).for_each(|port| driver.hold(port, Holder::Listening));
        driver.run();
        driver
    }

    /// `port`'s host takes the port as `holder`, or lets it go and with it what it asked.
    fn hold(&mut self, port: usize, holder: Holder) {
        let input = match holder {
            Holder::Absent => Input::Disconnected(port),
            Holder::Silent => Input::Connected {
                port,
                listening: false,
            },
            Holder::Listening => Input::Connected {
                port,
                listening: true,
            },
        };
        self.host.handle(input, self.now);
        if holder == Holder::Absent {
            let boxed = self.host.inbox.as_ref().and(self.took);
            (self.waiting.iter_mut())
                .for_each(|waiting| waiting.retain(|&(at, id, _)| at != port || Some(id) == boxed));
            let asked = self.asked[port].drain(..).map(|asked| asked.id);
            self.excused[port].extend(asked);
            self.inbound[port].clear();
            (self.flushing[port], self.heard[port]) = (false, Heard::default());
            if let Some((_, drained)) = &mut self.fence {
                drained[port] = true;
            }
        }
        self.holders[port] = holder;
    }

    /// The host does all it can at the clock, the driver answering what it asks.
    fn run(&mut self) {
        for _ in 0..10_000 {
            let mut out = [0; Packet::MAX_SIZE];
            let output = self.host.poll(self.now, &(), &mut out);
            assert!(
                !core::mem::take(&mut self.boot.fresh) || matches!(output, Output::Load),
                "a boot's first output is its load"
            );
            let boot = &mut self.boot;
            let work = match output {
                Output::Load => Work::Load,
                Output::Confirm => {
                    assert!(!boot.confirmed, "a boot confirms its image once");
                    assert!(
                        boot.vouched || self.now >= boot.at + CONFIRM_NS,
                        "an image is confirmed once a request vouches for it, or five minutes on"
                    );
                    boot.confirmed = true;
                    Work::Confirm
                }
                Output::Lifetime(hours) => {
                    assert!(
                        boot.checkpoint.is_some_and(|due| self.now >= due),
                        "a lifetime checkpoint comes no sooner than it is due"
                    );
                    let since = u32::try_from((self.now - boot.at) / CHECKPOINT_NS).unwrap();
                    assert_eq!(
                        hours,
                        boot.restored + since,
                        "a checkpoint stores the hours restored and those since boot"
                    );
                    assert!(
                        hours > self.hours,
                        "a checkpoint stores hours not yet stored"
                    );
                    Work::Lifetime(hours)
                }
                Output::Flash(op) => {
                    assert!(
                        boot.confirmed,
                        "a flash operation waits for the image's confirmation"
                    );
                    self.handed(
                        FLASH,
                        match op {
                            FlashOp::ConfSave(_) => SAVE,
                            FlashOp::ConfLoad => "dev.conf.load",
                            FlashOp::ConfReset => "dev.conf.reset",
                            FlashOp::Upload(_) => "dev.firmware.upload",
                            FlashOp::Upgrade => "dev.firmware.upgrade",
                            FlashOp::Abort => "dev.firmware.abort",
                        },
                    );
                    Work::Flash(op)
                }
                Output::Acquire(request) => {
                    let asked = boot.acquired.replace(self.now);
                    assert!(asked.is_none(), "one acquisition waits at a time");
                    self.handed(
                        ACQUISITION,
                        match request {
                            SyncRequest::Start => "dev.start",
                            SyncRequest::Stop => "dev.stop",
                            SyncRequest::Restart => "dev.restart",
                        },
                    );
                    continue;
                }
                Output::Withdraw => {
                    assert!(!boot.withdrawing, "an acquisition is withdrawn once");
                    assert!(
                        boot.acquired
                            .is_some_and(|at| self.now >= at + ANSWER_TIMEOUT_NS),
                        "an acquisition is withdrawn at its answer's timeout"
                    );
                    boot.withdrawing = true;
                    continue;
                }
                Output::Call { port, id, .. } => {
                    let result = Err(RpcError::NotFound);
                    let answered = Input::Answered { port, id, result };
                    self.host.handle(answered, self.now);
                    continue;
                }
                Output::Route { port, len } => {
                    let (view, _) = PacketView::parse_prefix(&out[..len]).unwrap();
                    if let Ok(Payload::RpcRequest(routed)) = view.payload() {
                        self.routed[port].push_back(routed.id);
                    }
                    continue;
                }
                Output::LogLevel(_) => continue,
                Output::Reset => {
                    self.reset();
                    continue;
                }
                Output::Idle => {
                    let due = self.host.deadline_ns();
                    assert!(
                        due.is_none_or(|due| due > self.now),
                        "idle at {} with {due:?} due",
                        self.now
                    );
                    assert!(
                        (self.fence).is_none_or(|(_, drained)| drained.contains(&false)),
                        "idle with every port drained past the fence"
                    );
                    let loaded = !matches!(boot.work, Some(Work::Load));
                    assert!(
                        boot.acquired.is_none_or(|at| {
                            boot.withdrawing || self.now < at + ANSWER_TIMEOUT_NS
                        }),
                        "idle with an acquisition past its timeout not asked back"
                    );
                    let idle = [boot.work.is_none(), loaded && boot.acquired.is_none()];
                    assert!(
                        (idle.iter().zip(&self.waiting))
                            .all(|(idle, waiting)| !idle || waiting.is_empty()),
                        "idle with a request waiting for a free worker"
                    );
                    let free = boot.work.is_none();
                    assert!(
                        !free || boot.confirmed || !boot.vouched,
                        "idle with an image a request vouched for unconfirmed"
                    );
                    assert!(
                        !free || boot.checkpoint.is_none_or(|due| self.now < due),
                        "idle with a lifetime checkpoint overdue"
                    );
                    return;
                }
            };
            assert!(
                self.boot.work.replace(work).is_none(),
                "a storage operation starts while another is under way"
            );
        }
        panic!("the host never idles at {}", self.now);
    }

    /// The board resets into its next session, its hub with it: its TCP host is let go and its
    /// UART parent stays.
    fn reset(&mut self) {
        let (at, drained) = (self.fence.take()).expect("a reset only follows a reboot");
        assert!(
            self.now >= at + FENCE_NS || drained.iter().all(|&drained| drained),
            "reset at {} before the fence at {at} drained {drained:?}",
            self.now
        );
        self.session += 1;
        self.host = powered(self.session, self.now);
        self.boot = Boot {
            at: self.now,
            fresh: true,
            ..Boot::default()
        };
        let parent = self.holders[1];
        (0..PORTS).for_each(|port| {
            self.hold(port, Holder::Absent);
            self.excused[port].clear();
            self.routed[port].clear();
        });
        (self.waiting, self.serving) = Default::default();
        self.hold(1, parent);
    }

    /// Time runs on `ns`, the host woken only at its deadlines, and between them it has nothing
    /// to do.
    fn wait(&mut self, ns: u64) {
        let until = self.now + ns;
        while let Some(due) = self.host.deadline_ns().filter(|&due| due <= until) {
            self.now = due;
            self.run();
        }
        self.now = until;
        let (written, mut out) = (heads(&self.host), [0; Packet::MAX_SIZE]);
        let idle = matches!(self.host.poll(self.now, &(), &mut out), Output::Idle);
        assert!(
            idle && heads(&self.host) == written,
            "the host has something to do at {} that no deadline named",
            self.now
        );
    }

    /// `port`'s host sends `ask`, which waits on its link.
    fn ask(&mut self, port: usize, ask: Ask) {
        if self.holders[port] == Holder::Absent {
            return;
        }
        self.ids += 1;
        let id = RpcRequestId::new(self.ids);
        let value = self.values.to_le_bytes();
        let packet = match ask {
            Ask::Read => request(id, "board.first", &[], None),
            Ask::Write => request(id, "board.first", &value, None),
            Ask::Work(_, name) => request(id, name, &[], None),
            Ask::Beat => numbered(PacketType::HEARTBEAT, 1),
            Ask::Reboot => request(id, "dev.reboot", &[], None),
            Ask::Child => request(id, "dev.name", &[], Some(CHILD)),
            Ask::Lagged => request(id, "dev.egress.data.lag", &[], None),
            Ask::Dropped => request(id, "dev.egress.reply.drops", &[], None),
        };
        self.values += u32::from(ask == Ask::Write);
        self.inbound[port].push_back((ask, packet));
    }

    /// The board writes its next numbered sample.
    fn sample(&mut self) {
        self.samples += 1;
        let sample = numbered(PacketType::stream(1).unwrap(), self.samples);
        self.host.send(&sample);
    }

    /// The board logs its next numbered message.
    fn log(&mut self) {
        self.logs += 1;
        (self.host).log(LogLevel::WARNING, self.logs, LOGGED);
    }

    /// `port` hands the host what its host sent while it takes it, then sends one packet, or
    /// reports the flush it handed its link done; whether its link had anything to do.
    fn serve(&mut self, port: usize, collected: bool) -> bool {
        while let Some((ask, packet)) = self.inbound[port].pop_front() {
            let received = Input::Received {
                port,
                packet: &packet,
            };
            if !self.host.handle(received, self.now) {
                self.inbound[port].push_front((ask, packet));
                break;
            }
            self.took(port, ask, &packet);
            self.run();
        }
        if core::mem::take(&mut self.flushing[port]) {
            self.host.handle(Input::Flushed(port), self.now);
            if let Some((_, drained)) = &mut self.fence {
                drained[port] = true;
            }
            self.run();
            return true;
        }
        let mut out = [0; Packet::MAX_SIZE];
        let (lagged, logged) = (self.host.port(port).losses().data, heads(&self.host)[1]);
        let outgoing = self.host.poll_port(port, &mut out);
        let behind = self.host.port(port).losses().data;
        assert_eq!(
            heads(&self.host)[1] != logged,
            behind > lagged && self.holders[port] == Holder::Listening && behind.is_power_of_two(),
            "a listening port the data ring overtook warns at each power of two it missed"
        );
        match outgoing {
            Outgoing::Transmit { lane, len } => {
                self.heard(port, lane, &out[..len], collected);
                let sent = match collected {
                    true => Input::Room(port),
                    false => Input::Uncollected(port),
                };
                self.host.handle(sent, self.now);
            }
            Outgoing::Flush => self.flushing[port] = true,
            Outgoing::Discontinuity => self.hold(port, Holder::Absent),
            Outgoing::Idle => {}
        }
        self.run();
        outgoing != Outgoing::Idle
    }

    /// `port` took `ask` from its host, as `packet`.
    fn took(&mut self, port: usize, ask: Ask, packet: &[u8]) {
        let (view, _) = PacketView::parse_prefix(packet).unwrap();
        let Ok(Payload::RpcRequest(taken)) = view.payload() else {
            return;
        };
        if ask != Ask::Child {
            (self.took, self.boot.vouched) = (Some(taken.id), true);
        }
        if ask == Ask::Reboot {
            match self.boot.work {
                Some(Work::Load) => self.boot.held = true,
                Some(Work::Confirm | Work::Lifetime(_) | Work::Flash(_)) | None => self.fence(),
            }
        }
        let lost = (0..PORTS).map(|at| self.host.port(at).losses());
        self.asked[port].push(Asked {
            id: taken.id,
            ask,
            value: match ask {
                Ask::Lagged => lost.map(|losses| losses.data).sum(),
                Ask::Dropped => lost.map(|losses| losses.replies).sum::<u32>() + self.boot.unasked,
                Ask::Read | Ask::Write | Ask::Work(..) | Ask::Beat | Ask::Reboot | Ask::Child => {
                    (taken.args.first_chunk()).map_or(0, |value| u32::from_le_bytes(*value))
                }
            },
            announced: false,
            lost: self.host.port(port).losses().announcements,
            outcome: None,
        });
        if let Ask::Work(worker, name) = ask {
            self.waiting[worker].push_back((port, taken.id, name));
        }
        let outstanding = self.asked[port].len();
        assert!(
            outstanding <= DEPTH,
            "port {port} holds {outstanding} requests"
        );
    }

    /// The host fences every port for a reboot, a port no host holds drained already, its time up
    /// at the first reboot's.
    fn fence(&mut self) {
        let at = self.fence.map_or(self.now, |(at, _)| at);
        let drained = core::array::from_fn(|port| self.holders[port] == Holder::Absent);
        self.fence = Some((at, drained));
    }

    /// `port` handed its link `packet` on `lane`, which its host heard unless it left a log,
    /// which the port sends again.
    fn heard(&mut self, port: usize, lane: Lane, packet: &[u8], collected: bool) {
        let (view, _) = PacketView::parse_prefix(packet).unwrap();
        let losses = self.host.port(port).losses();
        let gap = |last: Option<(u32, u32)>, id: u32, lost: u32| {
            last.map_or((0, 0), |(seen, then)| (id - seen - 1, lost - then))
        };
        match lane {
            Lane::Control => {
                if let Some(answer) = Answer::parse(view.header.ptype, view.payload) {
                    return self.answered(port, answer, losses);
                }
                let Ok(Payload::Setting(setting)) = view.payload() else {
                    return;
                };
                (self.asked[port].iter_mut())
                    .filter(|asked| {
                        setting.name == b"board.first" && setting.reply == asked.value.to_le_bytes()
                    })
                    .for_each(|asked| asked.announced = true);
            }
            Lane::Event => {
                assert_eq!(
                    (self.holders[port], self.host.port(port).holder()),
                    (Holder::Listening, Holder::Listening),
                    "a log reaches only a port its host listens on"
                );
                let Ok(Payload::Log(log)) = view.payload() else {
                    return;
                };
                if RESTORED.map(str::as_bytes).contains(&log.message) {
                    assert!(
                        self.boot.loaded_ms.contains(&log.data),
                        "a load logs the milliseconds since boot"
                    );
                }
                if collected && log.message == LOGGED.as_bytes() {
                    let (missed, counted) = gap(self.heard[port].log, log.data, losses.events);
                    assert!(missed <= counted, "{missed} logs lost, {counted} counted");
                    self.heard[port].log = Some((log.data, losses.events));
                }
            }
            Lane::Data => {
                let id = u32::from_le_bytes(view.payload[..4].try_into().unwrap());
                let (missed, counted) = gap(self.heard[port].sample, id, losses.data);
                assert_eq!(missed, counted, "every lost sample is counted");
                self.heard[port].sample = Some((id, losses.data));
            }
        }
    }

    /// `port` sent `answer`, to a request it took and had not answered, or was excused from.
    fn answered(&mut self, port: usize, answer: Answer, losses: Losses) {
        let id = answer.req_id();
        assert!(
            !matches!(answer, Answer::Error(error) if RpcError::from(error.code) == RpcError::Internal),
            "port {port} answers {id:?} with the internal error of a request with no slot"
        );
        if self.excused[port].remove(&id) {
            return;
        }
        let at = (self.asked[port].iter().position(|asked| asked.id == id))
            .unwrap_or_else(|| panic!("port {port} answers {id:?}, which it holds no request for"));
        let asked = self.asked[port].remove(at);
        assert!(
            asked.ask != Ask::Write || asked.announced || losses.announcements > asked.lost,
            "port {port} answers the write {id:?} ahead of its announcement"
        );
        let reported = match answer {
            Answer::Reply(reply) => reply.value == asked.value.to_le_bytes(),
            Answer::Error(_) => false,
        };
        assert!(
            !matches!(asked.ask, Ask::Lagged | Ask::Dropped) || reported,
            "dev.egress reports what the ports lost by the last heartbeat"
        );
        let said = match answer {
            Answer::Reply(reply) => Ok(reply.value.to_vec()),
            Answer::Error(error) => Err(error.error()),
        };
        assert!(
            !matches!(asked.ask, Ask::Work(..)) || asked.outcome.as_ref() == Some(&said),
            "port {port} answers {asked:?} with {said:?}"
        );
    }

    /// The host hands `worker` the request `name`, the oldest it took for it, and with a save every
    /// save directly behind it, or a save nothing asked for.
    fn handed(&mut self, worker: usize, name: &str) {
        let waiting = &mut self.waiting[worker];
        let served = (waiting.iter().enumerate())
            .take_while(|&(at, &(.., asked))| asked == name && (at == 0 || name == SAVE))
            .count();
        assert!(
            served > 0 || (waiting.is_empty() && name == SAVE),
            "{name} goes ahead of {waiting:?}"
        );
        self.serving[worker] = waiting
            .drain(..served)
            .map(|(port, id, _)| (port, id))
            .collect();
    }

    /// `worker` is done, each request it served to be answered its `outcome`.
    fn done(&mut self, worker: usize, outcome: Result<&[u8], RpcError>) {
        for (port, id) in core::mem::take(&mut self.serving[worker]) {
            if let Some(asked) = self.asked[port].iter_mut().find(|asked| asked.id == id) {
                asked.outcome = Some(outcome.map(<[u8]>::to_vec));
            }
        }
    }

    /// The worker finishes what the host handed it, the flash and acquisition having `failed`
    /// or not, a withdrawn acquisition taken back if it failed and answered after if not, or
    /// before if its answer `crossed` the withdrawal.
    fn finish(&mut self, failed: bool, crossed: bool) {
        let acquired = self.boot.acquired.take().is_some();
        let withdrawn = core::mem::take(&mut self.boot.withdrawing);
        let answers = match (acquired, withdrawn, failed) {
            (true, true, true) => [Some(Input::Withdrawn { unserved: true }), None],
            (true, true, false) if crossed => [
                Some(Input::Acquired(Ok(()))),
                Some(Input::Withdrawn { unserved: false }),
            ],
            (true, true, false) => [
                Some(Input::Withdrawn { unserved: false }),
                Some(Input::Acquired(Ok(()))),
            ],
            (true, false, true) => [Some(Input::Acquired(Err(RpcError::State))), None],
            (true, false, false) => [Some(Input::Acquired(Ok(()))), None],
            (false, true, true | false) => panic!("a withdrawal with no acquisition"),
            (false, false, true | false) => [None, None],
        };
        match (withdrawn, failed) {
            (true, true) => self.done(ACQUISITION, Err(RpcError::Timeout)),
            (false, true) => self.done(ACQUISITION, Err(RpcError::State)),
            (true | false, false) => self.done(ACQUISITION, Ok(&[])),
        }
        (answers.into_iter().flatten()).for_each(|input| {
            self.host.handle(input, self.now);
            if crossed {
                self.run();
            }
        });
        let loaded = matches!(self.boot.work, Some(Work::Flash(FlashOp::ConfLoad)));
        let mut upgraded = false;
        let since_ms = u32::try_from((self.now - self.boot.at) / 1_000_000).unwrap();
        if loaded {
            self.boot.loaded_ms.push(since_ms);
        }
        let flashed = match (self.boot.work.take(), failed) {
            (None, true | false) => return self.run(),
            (Some(Work::Load), failed) => {
                let (image, hours) = match failed {
                    true => (Err(RpcError::State), Err(RpcError::State)),
                    false => (
                        self.stored.as_deref().ok_or(RpcError::State),
                        Ok(self.hours),
                    ),
                };
                self.boot.loaded_ms.push(since_ms);
                self.boot.restored = self.hours;
                self.boot.checkpoint = (!failed).then_some(self.boot.at + CHECKPOINT_NS);
                let restart = Restart::Power;
                let loaded = Input::Loaded {
                    image,
                    hours,
                    restart,
                };
                self.host.handle(loaded, self.now);
                if core::mem::take(&mut self.boot.held) {
                    self.fence();
                }
                return self.run();
            }
            (Some(Work::Lifetime(_)), true) => {
                self.boot.checkpoint = Some(self.now + RETRY_NS);
                Err(RpcError::State)
            }
            (Some(Work::Confirm | Work::Flash(_)), true) => Err(RpcError::State),
            (Some(Work::Flash(FlashOp::Upgrade)), false) => {
                upgraded = true;
                Ok(Vec::new())
            }
            (Some(Work::Confirm), false) => Ok(Vec::new()),
            (Some(Work::Lifetime(hours)), false) => {
                self.hours = hours;
                let next = u64::from(hours - self.boot.restored + 1);
                self.boot.checkpoint = Some(self.boot.at + next * CHECKPOINT_NS);
                Ok(Vec::new())
            }
            (Some(Work::Flash(FlashOp::ConfSave(image))), false) => {
                conf::merge(self.stored.get_or_insert_default(), &image).map(|()| Vec::new())
            }
            (Some(Work::Flash(FlashOp::ConfReset)), false) => {
                self.stored = None;
                Ok(Vec::new())
            }
            (Some(Work::Flash(FlashOp::ConfLoad)), false) => self
                .stored
                .as_deref()
                .map(<[u8]>::to_vec)
                .ok_or(RpcError::State),
            (Some(Work::Flash(FlashOp::Upload(_))), false) => Ok(vec![1, 2, 3, 4]),
            (Some(Work::Flash(FlashOp::Abort)), false) => Ok(Vec::new()),
        };
        let flashed = flashed.as_deref().map_err(|&error| error);
        self.done(
            FLASH,
            if loaded {
                flashed.map(|_| &[][..])
            } else {
                flashed
            },
        );
        self.host.handle(Input::Flashed(flashed), self.now);
        if upgraded {
            self.fence();
        }
        self.run();
    }

    /// The hub hands `port` its child's answer to the oldest request routed from it, or gives
    /// its credit back and hands the late answer to no port.
    fn child(&mut self, port: usize, answered: bool) {
        let Some(id) = self.routed[port].pop_front() else {
            return;
        };
        let mut buf = [0; Packet::MAX_SIZE];
        rpc::write_reply(&mut buf, id, b"child").unwrap();
        let len = route::push_hop(&mut buf, CHILD).unwrap();
        if !answered {
            self.host.handle(Input::Refund(port), self.now);
            self.asked[port].retain(|asked| asked.id != id);
            self.excused[port].remove(&id);
            self.boot.unasked += 1;
        }
        let forwarded = Input::Forward {
            packet: &buf[..len],
            asking: answered.then_some(port),
        };
        self.host.handle(forwarded, self.now);
        self.run();
    }

    /// The TCP host lets its port go or takes it again; the UART's parent falls silent or speaks.
    fn toggle(&mut self, port: usize) {
        let holder = match (self.holders[port], port == 0) {
            (Holder::Listening, true) => Holder::Absent,
            (Holder::Listening, false) => Holder::Silent,
            (Holder::Absent | Holder::Silent, true | false) => Holder::Listening,
        };
        self.hold(port, holder);
        self.run();
    }

    /// Every host listens and the driver serves all until nothing is left to do.
    fn quiesce(&mut self) {
        for _ in 0..2_000 {
            (0..PORTS).for_each(|port| (0..DEPTH).for_each(|_| self.child(port, true)));
            let sending = (0..PORTS)
                .flat_map(|port| [port; 8])
                .fold(false, |sending, port| self.serve(port, true) | sending);
            let working = self.boot.work.is_some();
            self.finish(false, false);
            self.wait(10_000_000);
            (0..PORTS).for_each(|port| self.hold(port, Holder::Listening));
            let inbound = self.inbound.iter().any(|inbound| !inbound.is_empty());
            let routed = self.routed.iter().any(|routed| !routed.is_empty());
            if !(sending || working || inbound || routed || self.fence.is_some()) {
                return;
            }
        }
    }

    /// Once nothing is left to do each request was answered, the egress reports hold what the
    /// ports lost, every port hears the last sample and log, and each takes a request per reply.
    fn settle(&mut self) {
        self.quiesce();
        self.wait(HEARTBEAT_INTERVAL);
        self.ask(0, Ask::Lagged);
        self.ask(0, Ask::Dropped);
        self.sample();
        self.log();
        self.run();
        self.quiesce();
        assert!(
            self.asked.iter().all(Vec::is_empty),
            "every request is answered, not {:?}",
            self.asked
        );
        let last = (Some(self.samples), Some(self.logs));
        assert!(
            (self.heard.iter())
                .all(|heard| (heard.sample.map(|(id, _)| id), heard.log.map(|(id, _)| id)) == last),
            "every port hears the last sample and log, not {:?}",
            self.heard
        );
        for port in 0..PORTS {
            assert_eq!(
                self.host.credits(port),
                DEPTH,
                "port {port} has every credit free once nothing waits"
            );
            (0..=DEPTH).for_each(|_| self.ask(port, Ask::Read));
            let taken = (0..=DEPTH)
                .take_while(|_| {
                    let (_, packet) = self.inbound[port].pop_front().unwrap();
                    let received = Input::Received {
                        port,
                        packet: &packet,
                    };
                    let took = self.host.handle(received, self.now);
                    if took {
                        self.took(port, Ask::Read, &packet);
                    }
                    self.run();
                    took
                })
                .count();
            assert_eq!(
                taken, DEPTH,
                "port {port} takes a request for each reply it holds"
            );
        }
    }
}

impl StateMachineTest for Driver {
    type SystemUnderTest = Self;
    type Reference = Steps;

    fn init_test(booted: &u64) -> Self {
        Self::new(*booted)
    }

    fn apply(mut driver: Self, _: &u64, step: Step) -> Self {
        match step {
            Step::Ask(port, ask) => driver.ask(port, ask),
            Step::Serve { port, collected } => {
                driver.serve(port, collected);
            }
            Step::Finish { failed, crossed } => driver.finish(failed, crossed),
            Step::Wait(ns) => driver.wait(ns),
            Step::Toggle(port) => driver.toggle(port),
            Step::Sample(count) => {
                (0..count).for_each(|_| driver.sample());
                driver.run();
            }
            Step::Log(count) => {
                (0..count).for_each(|_| driver.log());
                driver.run();
            }
            Step::Child { port, answered } => driver.child(port, answered),
        }
        driver
    }

    fn teardown(mut driver: Self, _: u64) {
        driver.settle();
    }
}

/// Each RPC_REQ a port sends toward a child holds one of its credits to the hub's one answer,
/// parseable or not: garbled requests past its depth leave the port every credit, still serving.
#[test]
fn garbled_requests_toward_a_child_leave_their_port_every_credit() {
    struct Asking<'h>(&'h mut Tested);
    impl Sink for Asking<'_> {
        fn send(&mut self, packet: &[u8]) {
            let asking = Some(0);
            self.0.handle(Input::Forward { packet, asking }, 0);
        }
    }
    struct Nowhere;
    impl hub::PortSink for Nowhere {
        fn send(&mut self, port: u8, _: &[u8]) {
            panic!("a garbled request reached port {port}");
        }
    }
    impl hub::Events<()> for Nowhere {
        fn event(&mut self, _: hub::Event<'_, ()>) {}
    }
    let (mut host, mut hub) = (powered(1, 0), hub::Hub::<(), 2>::new());
    let mut out = [0; Packet::MAX_SIZE];
    assert!(matches!(host.poll(0, &(), &mut out), Output::Load));
    let (image, hours) = (Err(RpcError::State), Err(RpcError::State));
    let restart = Restart::Power;
    host.handle(
        Input::Loaded {
            image,
            hours,
            restart,
        },
        0,
    );
    let listening = false;
    host.handle(Input::Connected { port: 0, listening }, 0);
    let ask = |id| request(RpcRequestId::new(id), "dev.name", &[], Some(CHILD));
    for id in 1..=3 * DEPTH as u16 {
        let packet = &mut ask(id);
        packet[Header::SIZE + 2..][..2].fill(u8::MAX);
        assert!(host.handle(Input::Received { port: 0, packet }, 0));
        let Output::Route { port: 0, len } = host.poll(0, &(), &mut out) else {
            panic!("a request toward a child goes to the hub");
        };
        let routed = hub::Input::FromHost(&mut out[..len]);
        let up = &mut Asking(&mut host);
        hub.handle(routed, 0, up, &mut Nowhere, &mut Nowhere);
        while let Outgoing::Transmit { .. } = host.poll_port(0, &mut out) {
            host.handle(Input::Room(0), 0);
        }
    }
    assert_eq!(host.credits(0), DEPTH);
    let packet = &ask(0);
    assert!(host.handle(Input::Received { port: 0, packet }, 0));
    assert!(matches!(
        host.poll(0, &(), &mut out),
        Output::Route { port: 0, .. }
    ));
}

/// A port that lost control no marker stands for sends nothing more until its host lets it go.
#[test]
fn a_port_past_marking_resets_its_link_until_its_host_lets_it_go() {
    let (mut host, mut out) = (powered(1, 0), [0; Packet::MAX_SIZE]);
    let listening = true;
    host.handle(Input::Connected { port: 0, listening }, 0);
    while let Outgoing::Transmit { .. } = host.poll_port(0, &mut out) {
        host.handle(Input::Room(0), 0);
    }
    let (name, seq, reply, ends) = (&b"x"[..], Some(1), &[][..], true);
    Setting {
        name,
        seq,
        reply,
        ends,
    }
    .write(&mut out)
    .unwrap();
    let len = route::push_hop(&mut out, CHILD).unwrap();
    let unknown = out[..len].to_vec();
    (0..=egress::CONTROL_CAPACITY / len)
        .for_each(|_| host.wires.buffers.push(Lane::Control, &unknown).unwrap());
    assert_eq!(host.poll_port(0, &mut out), Outgoing::Discontinuity);
    assert_eq!(host.poll_port(0, &mut out), Outgoing::Idle);
    host.handle(Input::Disconnected(0), 0);
    host.handle(Input::Connected { port: 0, listening }, 0);
    let lane = Lane::Control;
    assert_eq!(
        host.poll_port(0, &mut out),
        Outgoing::Transmit { lane, len }
    );
}

/// The host keeps its reply slots and rings in the buffers it was handed, so moving it copies
/// neither.
#[test]
fn a_host_holds_no_buffer_that_grows_with_its_depth_or_rings() {
    type Buffered = Owned<Box<[u8]>, 2, 8, { egress::LEAF_ORIGINS }>;
    let own = size_of::<Host<Board, Buffered, 2>>() - size_of::<Buffered>();
    let slots = size_of::<Replies<[egress::Slot; 8]>>();
    assert!(own < slots, "host {own} bytes, a port's slots {slots}");
}

/// Logs, each with its level.
type Said = Vec<(LogLevel, Vec<u8>)>;

/// One port's buffers, which keep every log the device wrote and every log its event lane took.
struct Logging(Owned<Box<[u8]>, 1, 8, { egress::LEAF_ORIGINS }>, Said, Said);

impl Buffers for Logging {
    fn push(&mut self, lane: Lane, packet: &[u8]) -> Result<(), Refused> {
        if lane == Lane::Event {
            let log = LogMessage::parse(&packet[Header::SIZE..]).unwrap();
            self.2.push((log.level, log.message.to_vec()));
        }
        self.0.push(lane, packet)
    }

    fn head(&self, lane: Lane) -> Cursor {
        self.0.head(lane)
    }

    fn skip(&self, lane: Lane, place: &mut Place) -> u32 {
        self.0.skip(lane, place)
    }

    fn read(
        &self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>) {
        self.0.read(lane, place, out)
    }

    fn owed(&self, lost: Cursor, out: &mut [u8; Packet::MAX_SIZE]) -> Owed {
        self.0.owed(lost, out)
    }

    fn replies(&mut self, port: usize) -> &mut Replies {
        self.0.replies(port)
    }

    fn logged(&mut self, log: LogMessage<'_>) {
        self.1.push((log.level, log.message.to_vec()));
    }
}

/// Every log the device writes reaches `logged` once, in order, and the event lane carries those
/// at or under the level the device held as each was written, the level a request last left,
/// which the platform is told.
#[test]
fn the_event_lane_carries_each_log_its_level_lets_through_as_it_is_written() {
    use LogLevel as L;
    let ring = || vec![0; 8192].into_boxed_slice();
    let logs = Logging(Owned::new(ring(), ring(), ring()), Vec::new(), Vec::new());
    let (id, table) = (SessionId::new(1), table(Board::new()));
    let mut host = Host::new(identity(), id, table, Board::new(), PASSWORD, 0, &(), logs);
    let (mut out, mut told) = ([0; Packet::MAX_SIZE], Vec::new());
    let mut run = |host: &mut Host<Board, Logging, 1>| loop {
        match host.poll(0, &(), &mut out) {
            Output::LogLevel(level) => told.push(level),
            Output::Idle => break,
            _ => {}
        }
    };
    run(&mut host);
    let (image, hours, restart) = (Err(RpcError::State), Err(RpcError::State), Restart::Power);
    host.handle(
        Input::Loaded {
            image,
            hours,
            restart,
        },
        0,
    );
    run(&mut host);
    let unsaved = "no saved configuration; using compiled defaults";
    let mut written = vec![(L::INFO, L::INFO, unsaved)];
    let levels = [L::DEBUG, L::CRITICAL, L::ERROR, L::INFO, L::WARNING];
    for (id, now) in (1..).zip(levels) {
        let packet = &request(RpcRequestId::new(id), "dev.loglevel", &[now.value()], None);
        assert!(host.handle(Input::Received { port: 0, packet }, 0));
        run(&mut host);
        (0..=4).for_each(|at| host.log(L::new(at), 0, "said"));
        written.extend((0..=4).map(|at| (now, L::new(at), "said")));
    }
    let heard = |&(_, level, text): &(L, L, &str)| (level, text.as_bytes().to_vec());
    let reached = written.iter().filter(|(at, level, _)| level <= at);
    let Logging(_, logged, events) = &host.wires.buffers;
    assert_eq!(*logged, written.iter().map(heard).collect::<Vec<_>>());
    assert_eq!(*events, reached.map(heard).collect::<Vec<_>>());
    assert_eq!(told, levels);
}

prop_state_machine! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Whatever its links, hosts, worker and hub do, the host answers each request once, behind
    /// its announcement and within its credits, resets past the fence and loses only what it counts.
    #[test]
    fn the_host_keeps_its_laws_whatever_its_driver_does(sequential 1..120 => Driver);
}
