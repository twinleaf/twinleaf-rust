extern crate std;

use std::boxed::Box;
use std::collections::VecDeque;
use std::vec;
use std::vec::Vec;

use proptest::collection::vec;
use proptest::prelude::*;
use proptest_state_machine::{prop_state_machine, ReferenceStateMachine, StateMachineTest};
use twinleaf_proto::DeviceRoute;

use crate::device::FlashWork;

use super::*;

/// A ring of `capacity` zeroed bytes.
fn ring(capacity: usize) -> Ring<Box<[u8]>> {
    Ring::new(vec![0; capacity].into_boxed_slice())
}

/// A packet of `ptype` whose payload is `id`.
fn packet(ptype: PacketType, id: u32) -> Vec<u8> {
    let mut head = [0; Header::SIZE];
    Header::new(ptype, 4).write(&mut head);
    [&head[..], &id.to_le_bytes()].concat()
}

mod rings {
    use super::*;

    /// Readers opened on the ring.
    const READERS: usize = 3;

    /// Just over the largest packet, so nearly every push overwrites, and room for two with an odd remainder.
    const CAPACITIES: [usize; 2] = [Packet::MAX_SIZE + 7, 2 * Packet::MAX_SIZE + 61];

    #[derive(Clone, Debug)]
    enum Step {
        Push(Vec<u8>),
        Garble(Vec<u8>),
        Poll(usize),
        Rewind(usize),
        Open(usize),
    }

    /// A reader's next and last packet by index into everything pushed, and the packets its rewinds took back.
    #[derive(Clone, Copy, Debug, Default)]
    struct Mark {
        next: usize,
        last: usize,
        retracted: usize,
    }

    /// Everything pushed, the oldest the byte budget keeps, each reader's place, and what the last poll owed.
    #[derive(Clone, Debug)]
    struct Model {
        capacity: usize,
        pushed: Vec<Vec<u8>>,
        oldest: usize,
        readers: [Mark; READERS],
        polled: Option<(u32, Option<usize>)>,
    }

    /// A ring as the newest packets that fit its byte budget.
    struct Kept;

    impl ReferenceStateMachine for Kept {
        type State = Model;
        type Transition = Step;

        fn init_state() -> BoxedStrategy<Model> {
            proptest::sample::select(&CAPACITIES[..])
                .prop_map(|capacity| Model {
                    capacity,
                    pushed: Vec::new(),
                    oldest: 0,
                    readers: [Mark::default(); READERS],
                    polled: None,
                })
                .boxed()
        }

        fn transitions(_: &Model) -> BoxedStrategy<Step> {
            let packet = (0..=DeviceRoute::MAX_HOPS, 0..=Packet::MAX_PAYLOAD).prop_flat_map(
                |(hops, payload)| {
                    vec(any::<u8>(), hops + payload).prop_map(move |body| {
                        let mut header = Header::new(PacketType::LOG, payload as u16);
                        header.routing_size = hops as u8;
                        let mut head = [0; Header::SIZE];
                        header.write(&mut head);
                        [&head[..], &body].concat()
                    })
                },
            );
            let garbled =
                (packet.clone(), 1..=8usize, any::<bool>()).prop_map(|(packet, by, longer)| {
                    match longer {
                        true => [&packet[..], &[0; 8][..by]].concat(),
                        false => packet[..packet.len().saturating_sub(by)].to_vec(),
                    }
                });
            prop_oneof![
                3 => packet.prop_map(Step::Push),
                1 => garbled.prop_map(Step::Garble),
                3 => (0..READERS).prop_map(Step::Poll),
                1 => (0..READERS).prop_map(Step::Rewind),
                1 => (0..READERS).prop_map(Step::Open),
            ]
            .boxed()
        }

        fn apply(mut model: Model, step: &Step) -> Model {
            model.polled = None;
            match step {
                Step::Push(packet) => {
                    model.pushed.push(packet.clone());
                    model.oldest = (model.oldest..)
                        .find(|&oldest| {
                            model.pushed[oldest..].iter().map(Vec::len).sum::<usize>()
                                <= model.capacity
                        })
                        .expect("the newest packet fits");
                }
                Step::Poll(i) => {
                    let mark = &mut model.readers[*i];
                    let skipped = model.oldest.saturating_sub(mark.next);
                    mark.next = mark.next.max(model.oldest);
                    let read = (mark.next < model.pushed.len()).then(|| {
                        mark.last = mark.next;
                        mark.next += 1;
                        mark.last
                    });
                    model.polled = Some((skipped as u32, read));
                }
                Step::Garble(_) => {}
                Step::Rewind(i) => {
                    let mark = &mut model.readers[*i];
                    mark.retracted += mark.next - mark.last;
                    mark.next = mark.last;
                }
                Step::Open(i) => model.readers[*i] = Mark::default(),
            }
            model
        }
    }

    /// The ring, its readers, and each reader's skipped plus delivered packets.
    struct Live {
        ring: Ring<Box<[u8]>>,
        readers: [Place; READERS],
        tallies: [usize; READERS],
    }

    impl StateMachineTest for Live {
        type SystemUnderTest = Self;
        type Reference = Kept;

        fn init_test(model: &Model) -> Self {
            Self {
                ring: ring(model.capacity),
                readers: [Place::BOOT; READERS],
                tallies: [0; READERS],
            }
        }

        fn apply(mut live: Self, model: &Model, step: Step) -> Self {
            match step {
                Step::Push(packet) => live.ring.push(&packet).expect("a whole packet"),
                Step::Garble(packet) => assert!(live.ring.push(&packet).is_err()),
                Step::Poll(i) => {
                    let mut out = [0; Packet::MAX_SIZE];
                    let (skipped, read) = live.ring.read(&mut live.readers[i], &mut out);
                    let (owed, at) = model.polled.expect("a poll owes an outcome");
                    assert_eq!(
                        (skipped, read.map(|len| &out[..len])),
                        (owed, at.map(|seq| &model.pushed[seq][..])),
                        "reader {i} skips to the oldest kept and reads the next in order"
                    );
                    live.tallies[i] += skipped as usize + usize::from(at.is_some());
                }
                Step::Rewind(i) => live.readers[i].rewind(),
                Step::Open(i) => {
                    live.readers[i] = Place::BOOT;
                    live.tallies[i] = 0;
                }
            }
            live
        }

        fn check_invariants(live: &Self, model: &Model) {
            let head = live.ring.head();
            assert_eq!(
                head,
                Cursor {
                    seq: model.pushed.len() as u64,
                    at: model.pushed.iter().map(Vec::len).sum::<usize>() as u64,
                }
            );
            live.readers
                .iter()
                .zip(&model.readers)
                .zip(live.tallies)
                .for_each(|((reader, mark), tally)| {
                    assert_eq!(reader.reached(head), mark.next == model.pushed.len());
                    assert_eq!(
                        tally,
                        mark.next + mark.retracted,
                        "every packet a reader passed was skipped or delivered"
                    );
                });
        }
    }

    prop_state_machine! {
        #![proptest_config(ProptestConfig::with_cases(256))]
        #[test]
        fn every_reader_gets_the_newest_whole_packets_in_order_and_counts_the_ones_it_lost(
            sequential 1..80 => Live
        );
    }
}

mod replies {
    use super::*;

    /// Slots of the queue under test.
    const DEPTH: usize = 4;

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Ask,
        Answer,
        Abandon,
        Park,
        Serve,
        Fill,
        Close,
        Send,
    }

    proptest! {
        /// A request is taken only with a credit, so every answer finds a slot and leaves in the
        /// order written, a request waiting or served holds no reply and none behind it waits on
        /// it, and a slot is a credit, a request's, or a reply's.
        #[test]
        fn every_answer_finds_a_slot_and_leaves_in_order(steps in vec(prop_oneof![
            Just(Step::Ask), Just(Step::Answer), Just(Step::Abandon), Just(Step::Park),
            Just(Step::Serve), Just(Step::Fill), Just(Step::Close), Just(Step::Send)
        ], 0..64)) {
            let mut queue = Replies::<[Slot; DEPTH]>::new();
            let replies: &mut Replies = &mut queue;
            replies.open();
            let (mut held, mut written, mut sent) = (0, 0u32, 0u32);
            let mut parked = VecDeque::new();
            let work = Deferred::Flash(FlashWork::ConfSave);
            for (seq, step) in (0u64..).zip(steps) {
                let reply = Packet::from_slice(&packet(PacketType::RPC_REP, written)).unwrap();
                match (step, held > 0, parked.back().copied()) {
                    (Step::Ask, _, _) => {
                        let free = replies.credits() > 0;
                        prop_assert_eq!(replies.credit(), free);
                        held += usize::from(free);
                    }
                    (Step::Answer, true, _) => {
                        held -= 1;
                        prop_assert!(replies.push(Cursor::default(), reply), "an answer finds its slot");
                        written += 1;
                    }
                    (Step::Abandon, true, _) => {
                        held -= 1;
                        replies.refund();
                    }
                    (Step::Park, true, _) => {
                        held -= 1;
                        let id = RpcRequestId::new(seq as u16);
                        prop_assert!(replies.park(seq, id, work, &[1, 2]), "a request finds its slot");
                        parked.push_back(seq);
                    }
                    (Step::Serve, _, _) => match parked.front() {
                        Some(&first) => {
                            let args = replies.serve(first);
                            prop_assert!(args.is_none_or(|args| args == [1, 2]), "served once, with its arguments");
                        }
                        None => prop_assert!(replies.kept().all(|kept| !kept.served)),
                    },
                    (Step::Fill, _, Some(last)) => {
                        parked.pop_back();
                        replies.fill(last, Cursor::default(), reply);
                        written += 1;
                    }
                    (Step::Close, _, _) => {
                        replies.close();
                        parked.clear();
                    }
                    (Step::Answer | Step::Abandon | Step::Park, false, _) | (Step::Fill, _, None) => {}
                    (Step::Send, _, _) => match replies.pop() {
                        Some(reply) => {
                            prop_assert_eq!(reply.as_slice(), &packet(PacketType::RPC_REP, sent)[..]);
                            sent += 1;
                        }
                        None => prop_assert_eq!(sent, written),
                    },
                }
                prop_assert_eq!(
                    replies.kept().count(),
                    parked.len(),
                    "a request waits or is served until answered"
                );
                prop_assert_eq!(
                    replies.credits() + held + parked.len() + (written - sent) as usize,
                    DEPTH,
                    "a slot is a credit, a request's, or a reply's"
                );
            }
        }
    }
}

mod ports {
    use super::*;

    /// Same-sized samples the data ring keeps before the newest overwrites the oldest.
    const KEPT: usize = 5;
    /// The length of every test packet.
    const LEN: usize = Header::SIZE + 4;
    /// Replies the port's queue holds.
    const DEPTH: usize = 4;

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Announce,
        Reply,
        Log,
        Sample,
        Fence,
        Take { collected: bool },
        Toggle,
    }

    /// What a port sent, by the test packet's lane and id.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Sent {
        Control(u32),
        Reply(u32),
        Log(u32),
        Sample(u32),
        Lagged(u32, u32),
        Flush,
        Idle,
    }

    /// One port's unread control and replies, the logs and samples written, how far it has read
    /// each, what it holds back, and what its last take owed.
    #[derive(Clone, Debug, Default)]
    struct Port {
        control: VecDeque<u32>,
        replies: VecDeque<u32>,
        logs: u32,
        samples: u32,
        next_log: u32,
        last_log: u32,
        next_sample: u32,
        behind: u32,
        stalled: bool,
        fenced: Option<u32>,
        fence: Option<u32>,
        closed: bool,
        owed: Option<Sent>,
        ids: u32,
    }

    impl Port {
        /// What the port sends next by its lanes' priority, and what a host collecting it or not
        /// holds back after.
        fn take(&mut self, collected: bool) -> Sent {
            let open = !self.closed;
            self.stalled &= open;
            let reply_first = self
                .replies
                .front()
                .is_some_and(|reply| self.control.front().is_none_or(|control| reply < control));
            let written = match reply_first {
                true => self.replies.pop_front().map(Sent::Reply),
                false => self.control.pop_front().map(Sent::Control),
            };
            if let Some(sent) = written {
                self.stalled = open && !collected;
                return sent;
            }
            self.fence = self.fenced.take().or(self.fence);
            if self.fence.is_some_and(|at| !open || self.next_log >= at) {
                self.fence = None;
                return Sent::Flush;
            }
            if open && !self.stalled && self.next_log < self.logs {
                self.last_log = self.next_log;
                self.next_log += u32::from(collected);
                self.stalled = !collected;
                return Sent::Log(self.last_log);
            }
            let oldest = self.samples.saturating_sub(KEPT as u32);
            let missed = oldest.saturating_sub(self.next_sample);
            self.next_sample = self.next_sample.max(oldest);
            self.behind += missed;
            if self.next_sample == self.samples {
                return Sent::Idle;
            }
            self.next_sample += 1;
            self.stalled = open && !collected;
            match missed > 0 && open && self.behind.is_power_of_two() {
                true => Sent::Lagged(self.next_sample - 1, self.behind),
                false => Sent::Sample(self.next_sample - 1),
            }
        }
    }

    /// A port's lanes, and what each take owes by their priority.
    struct Order;

    impl ReferenceStateMachine for Order {
        type State = Port;
        type Transition = Step;

        fn init_state() -> BoxedStrategy<Port> {
            Just(Port::default()).boxed()
        }

        fn transitions(_: &Port) -> BoxedStrategy<Step> {
            prop_oneof![
                2 => Just(Step::Announce),
                2 => Just(Step::Reply),
                2 => Just(Step::Log),
                3 => Just(Step::Sample),
                1 => Just(Step::Fence),
                6 => any::<bool>().prop_map(|collected| Step::Take { collected }),
                1 => Just(Step::Toggle),
            ]
            .boxed()
        }

        fn preconditions(port: &Port, step: &Step) -> bool {
            match step {
                Step::Reply => port.replies.len() < DEPTH,
                Step::Fence => port.fence.is_none() && port.fenced.is_none(),
                Step::Announce | Step::Log | Step::Sample | Step::Take { .. } | Step::Toggle => {
                    true
                }
            }
        }

        fn apply(mut port: Port, step: &Step) -> Port {
            port.owed = None;
            match *step {
                Step::Announce => {
                    port.ids += 1;
                    port.control.push_back(port.ids);
                }
                Step::Reply => {
                    port.ids += 1;
                    port.replies.push_back(port.ids);
                }
                Step::Log => port.logs += 1,
                Step::Sample => port.samples += 1,
                Step::Fence => port.fenced = Some(port.logs),
                Step::Take { collected } => port.owed = Some(port.take(collected)),
                Step::Toggle => port.closed = !port.closed,
            }
            port
        }
    }

    /// The rings, the port's replies and fence, and its egress.
    struct Live {
        control: Ring<Box<[u8]>>,
        logs: Ring<Box<[u8]>>,
        data: Ring<Box<[u8]>>,
        replies: Replies<[Slot; DEPTH]>,
        fence: Option<Cursor>,
        egress: Egress,
        open: bool,
    }

    /// The live lanes as the port reads them.
    struct Reading<'a> {
        control: &'a Ring<Box<[u8]>>,
        logs: &'a Ring<Box<[u8]>>,
        data: &'a Ring<Box<[u8]>>,
        replies: &'a mut Replies,
        fence: &'a mut Option<Cursor>,
    }

    impl Outbound for Reading<'_> {
        fn replied(&mut self) -> Option<Cursor> {
            self.replies.queued()
        }

        fn reply(&mut self, out: &mut [u8; Packet::MAX_SIZE]) -> Option<usize> {
            let reply = self.replies.pop()?;
            out[..reply.as_slice().len()].copy_from_slice(reply.as_slice());
            Some(reply.as_slice().len())
        }

        fn read(
            &mut self,
            lane: Lane,
            place: &mut Place,
            out: &mut [u8; Packet::MAX_SIZE],
        ) -> (u32, Option<usize>) {
            match lane {
                Lane::Control => self.control.read(place, out),
                Lane::Event => self.logs.read(place, out),
                Lane::Data => self.data.read(place, out),
            }
        }

        fn fenced(&mut self) -> Option<Cursor> {
            self.fence.take()
        }
    }

    /// The test packet's id.
    fn id(out: &[u8]) -> u32 {
        u32::from_le_bytes(out[Header::SIZE..].try_into().unwrap())
    }

    impl StateMachineTest for Live {
        type SystemUnderTest = Self;
        type Reference = Order;

        fn init_test(_: &Port) -> Self {
            let mut replies = Replies::new();
            (&mut replies as &mut Replies).open();
            Self {
                control: ring(64 * Packet::MAX_SIZE),
                logs: ring(64 * Packet::MAX_SIZE),
                data: ring(KEPT * LEN),
                replies,
                fence: None,
                egress: Egress::new(),
                open: true,
            }
        }

        fn apply(mut live: Self, port: &Port, step: Step) -> Self {
            match step {
                Step::Announce => live
                    .control
                    .push(&packet(PacketType::HEARTBEAT, port.ids))
                    .unwrap(),
                Step::Reply => {
                    let reply = Packet::from_slice(&packet(PacketType::RPC_REP, port.ids)).unwrap();
                    let control = live.control.head();
                    assert!((&mut live.replies as &mut Replies).push(control, reply));
                }
                Step::Log => live
                    .logs
                    .push(&packet(PacketType::LOG, port.logs - 1))
                    .unwrap(),
                Step::Sample => live
                    .data
                    .push(&packet(PacketType::stream(1).unwrap(), port.samples - 1))
                    .unwrap(),
                Step::Fence => live.fence = Some(live.logs.head()),
                Step::Take { collected } => {
                    let mut out = [0; Packet::MAX_SIZE];
                    let Live {
                        control,
                        logs,
                        data,
                        replies,
                        fence,
                        egress,
                        open,
                    } = &mut live;
                    let next = egress.next(
                        &mut Reading {
                            control,
                            logs,
                            data,
                            replies,
                            fence,
                        },
                        *open,
                        &mut out,
                    );
                    let got = match next {
                        Next::Packet { lane, len } => {
                            let ptype = Header::parse_prefix(&out[..len]).unwrap().ptype;
                            match (lane, ptype == PacketType::RPC_REP) {
                                (Lane::Control, false) => Sent::Control(id(&out[..len])),
                                (Lane::Control, true) => Sent::Reply(id(&out[..len])),
                                (Lane::Event, true | false) => Sent::Log(id(&out[..len])),
                                (Lane::Data, true | false) => Sent::Sample(id(&out[..len])),
                            }
                        }
                        Next::Lagged { len, behind } => Sent::Lagged(id(&out[..len]), behind),
                        Next::Flush => Sent::Flush,
                        Next::Idle => Sent::Idle,
                    };
                    match (next, *open) {
                        (Next::Packet { .. } | Next::Lagged { .. }, true) => egress.sent(collected),
                        (Next::Packet { .. } | Next::Lagged { .. }, false)
                        | (Next::Flush | Next::Idle, true | false) => {}
                    }
                    assert_eq!(
                        Some(got),
                        port.owed,
                        "the port sends by its lanes' priority"
                    );
                }
                Step::Toggle => live.open = !live.open,
            }
            live
        }
    }

    prop_state_machine! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// A port sends control and replies in write order, then logs while open and its host
        /// collects, then samples; a log the host left goes again first, a fence flushes once control, replies and
        /// the logs before it are sent, and an overtaken port warns at each power of two it missed.
        #[test]
        fn a_port_sends_each_lane_by_its_priority(sequential 1..80 => Live);
    }
}
