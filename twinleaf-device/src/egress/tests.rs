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
            let written = match (reply_first, open && !collected) {
                (true, true | false) => self.replies.pop_front().map(Sent::Reply),
                (false, true) => self.control.front().copied().map(Sent::Control),
                (false, false) => self.control.pop_front().map(Sent::Control),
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

        fn skip(&mut self, lane: Lane, place: &mut Place) -> u32 {
            match lane {
                Lane::Control => self.control.skip(place),
                Lane::Event => self.logs.skip(place),
                Lane::Data => self.data.skip(place),
            }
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

        fn owed(&mut self, _: Cursor, _: &mut [u8; Packet::MAX_SIZE]) -> Owed {
            Owed::Nothing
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
                        Next::Discontinuity => panic!("a ring that keeps everything loses nothing"),
                        Next::Idle => Sent::Idle,
                    };
                    match (next, *open) {
                        (Next::Packet { .. } | Next::Lagged { .. }, true) => egress.sent(collected),
                        (Next::Packet { .. } | Next::Lagged { .. }, false)
                        | (Next::Flush | Next::Discontinuity | Next::Idle, true | false) => {}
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
        /// collects, then samples; control or a log the host left goes again first, a fence
        /// flushes once control, replies and the logs before it are sent, and an overtaken port
        /// warns at each power of two it missed.
        #[test]
        fn a_port_sends_each_lane_by_its_priority(sequential 1..80 => Live);
    }
}

mod marks {
    use super::*;
    use twinleaf_proto::packet::WriteError;
    use twinleaf_proto::route;

    /// Origins writing on control: the device and two children.
    const ORIGINS: usize = 3;
    /// Ports reading the ring.
    const PORTS: usize = 2;
    /// Origins the ring's table keeps, fewer than write.
    const ENTRIES: usize = 2;
    /// Replies each port's queue holds.
    const DEPTH: usize = 2;
    /// Steps every run takes past its opening.
    const STEPS: usize = 5;

    /// The route of `origin`, the device itself or the child on its hop.
    fn route_of(origin: usize) -> DeviceRoute {
        DeviceRoute::from_hops(&[origin as u8][..origin.min(1)]).unwrap()
    }

    /// The packet `write` puts in a buffer, routed as `origin`.
    fn routed(
        origin: usize,
        write: impl FnOnce(&mut [u8]) -> Result<usize, WriteError>,
    ) -> Vec<u8> {
        let mut buf = [0; Packet::MAX_SIZE];
        let len = write(&mut buf).unwrap();
        let len = packet::write_routing(&mut buf, len, route_of(origin)).unwrap();
        buf[..len].to_vec()
    }

    /// The heartbeat `origin` sends in `session` once its settings reach `seq`.
    fn beat(origin: usize, session: u32, seq: u32) -> Vec<u8> {
        let (session, settings) = (SessionId::new(session), Some(seq));
        routed(origin, |buf| {
            Heartbeat::Session { session, settings }.write(buf)
        })
    }

    /// A record of `origin`, which carries no sequence.
    fn record(origin: usize) -> Vec<u8> {
        routed(origin, |buf| {
            let record = packet(PacketType::METADATA, 0);
            buf[..record.len()].copy_from_slice(&record);
            Ok(record.len())
        })
    }

    /// The announcement `seq` of `origin`.
    fn announce(origin: usize, seq: u32) -> Vec<u8> {
        let (name, reply, seq) = (&b"x"[..], &[][..], Some(seq));
        routed(origin, |buf| {
            let ends = true;
            Setting {
                name,
                seq,
                reply,
                ends,
            }
            .write(buf)
        })
    }

    /// What a port sends, as its host reads it.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Sent {
        /// The ring's packet of this sequence.
        Kept(u64),
        /// A heartbeat routed as the origin it marks.
        Marker {
            route: DeviceRoute,
            session: u32,
            seq: u32,
        },
        /// The reply of this id.
        Reply(u32),
        Discontinuity,
        Idle,
    }

    /// A hub's control ring and its table, an empty ring for the other lanes, and each port's
    /// egress and replies.
    #[derive(Clone)]
    struct Hub {
        control: Ring<Box<[u8]>>,
        overwritten: Overwritten<ENTRIES>,
        quiet: Ring<Box<[u8]>>,
        ports: [(Egress, Replies<[Slot; DEPTH]>); PORTS],
    }

    /// A port's lanes, and what the last of them wrote into the packet it hands out.
    struct Lanes<'a> {
        control: &'a Ring<Box<[u8]>>,
        overwritten: &'a Overwritten<ENTRIES>,
        quiet: &'a Ring<Box<[u8]>>,
        replies: &'a mut Replies,
        wrote: Sent,
    }

    impl Outbound for Lanes<'_> {
        fn replied(&mut self) -> Option<Cursor> {
            self.replies.queued()
        }

        fn reply(&mut self, out: &mut [u8; Packet::MAX_SIZE]) -> Option<usize> {
            let reply = self.replies.pop()?;
            let reply = reply.as_slice();
            out[..reply.len()].copy_from_slice(reply);
            self.wrote = Sent::Reply(u32::from_le_bytes(
                reply[Header::SIZE..].try_into().unwrap(),
            ));
            Some(reply.len())
        }

        fn skip(&mut self, lane: Lane, place: &mut Place) -> u32 {
            match lane {
                Lane::Control => self.control.skip(place),
                Lane::Event | Lane::Data => self.quiet.skip(place),
            }
        }

        fn read(
            &mut self,
            lane: Lane,
            place: &mut Place,
            out: &mut [u8; Packet::MAX_SIZE],
        ) -> (u32, Option<usize>) {
            let read = match lane {
                Lane::Control => self.control.read(place, out),
                Lane::Event | Lane::Data => self.quiet.read(place, out),
            };
            if let (_, Some(_)) = read {
                self.wrote = Sent::Kept(place.last.seq);
            }
            read
        }

        fn owed(&mut self, lost: Cursor, out: &mut [u8; Packet::MAX_SIZE]) -> Owed {
            let owed = self.overwritten.owed(lost, out);
            let Owed::Marker { len, .. } = owed else {
                return owed;
            };
            let (view, _) = PacketView::parse_prefix(&out[..len]).unwrap();
            let Some(Heartbeat::Session {
                session,
                settings: Some(seq),
            }) = Heartbeat::parse(view.payload)
            else {
                panic!("a marker is a numbered heartbeat");
            };
            let (route, session) = (view.route().unwrap(), session.value());
            self.wrote = Sent::Marker {
                route,
                session,
                seq,
            };
            owed
        }

        fn fenced(&mut self) -> Option<Cursor> {
            None
        }
    }

    impl Hub {
        /// A hub whose control ring holds `capacity` bytes, every port at boot.
        fn new(capacity: usize) -> Self {
            let ports = core::array::from_fn(|_| {
                let mut replies = Replies::new();
                (&mut replies as &mut Replies).open();
                (Egress::new(), replies)
            });
            Self {
                control: ring(capacity),
                overwritten: Overwritten::new(),
                quiet: ring(1),
                ports,
            }
        }

        /// Writes `packet` on control.
        fn write(&mut self, packet: &[u8]) {
            self.overwritten.push(&mut self.control, packet).unwrap();
        }

        /// Queues the reply `id` on `port`, after the control written so far.
        fn reply(&mut self, port: usize, id: u32) {
            let reply = Packet::from_slice(&packet(PacketType::RPC_REP, id)).unwrap();
            let head = self.control.head();
            assert!((&mut self.ports[port].1 as &mut Replies).push(head, reply));
        }

        /// What `port` sends next, which its host collects or not, and its bytes; a port that
        /// resets lets go of the replies its host waited on.
        fn take(&mut self, port: usize, collected: bool) -> (Sent, Vec<u8>) {
            let (egress, replies) = &mut self.ports[port];
            let replies: &mut Replies = replies;
            let mut lanes = Lanes {
                control: &self.control,
                overwritten: &self.overwritten,
                quiet: &self.quiet,
                replies,
                wrote: Sent::Idle,
            };
            let mut out = [0; Packet::MAX_SIZE];
            match egress.next(&mut lanes, true, &mut out) {
                Next::Packet {
                    lane: Lane::Control,
                    len,
                } => {
                    let wrote = lanes.wrote;
                    egress.sent(collected);
                    (wrote, out[..len].to_vec())
                }
                Next::Discontinuity => {
                    while replies.pop().is_some() {}
                    (Sent::Discontinuity, Vec::new())
                }
                Next::Idle => (Sent::Idle, Vec::new()),
                next @ (Next::Packet {
                    lane: Lane::Event | Lane::Data,
                    ..
                }
                | Next::Lagged { .. }
                | Next::Flush) => panic!("{next:?} from a hub with only control"),
            }
        }
    }

    /// What kind of control a packet is.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Kind {
        Beat,
        Announcement,
        Record,
    }

    /// A packet written on control: its origin and kind, the session and sequence its origin was
    /// at, and its length.
    #[derive(Clone, Copy, Debug)]
    struct Written {
        origin: usize,
        kind: Kind,
        session: u32,
        seq: u32,
        len: usize,
    }

    /// The control a port's host has heard or had marked up to, where the loss it is marking
    /// began, and its replies with their fences.
    #[derive(Clone, Debug, Default)]
    struct Reader {
        next: usize,
        from: Option<usize>,
        replies: VecDeque<(u32, usize)>,
    }

    /// Why the floor last rose: an origin's session changed, an announcement had no origin to
    /// keep its session, or the table displaced an origin.
    #[derive(Clone, Copy, Debug)]
    enum Raised {
        Session,
        Unknown,
        Displaced,
    }

    /// The ring as the packets written and the oldest its byte budget keeps, its table as the
    /// origins it overwrote last with their session and newest index, and the floor's index.
    #[derive(Clone, Debug)]
    struct Model {
        capacity: usize,
        written: Vec<Written>,
        oldest: usize,
        table: Vec<(usize, u32, usize)>,
        floor: Option<(usize, Raised)>,
        readers: [Reader; PORTS],
        sessions: [u32; ORIGINS],
        seqs: [u32; ORIGINS],
        ids: u32,
    }

    impl Model {
        /// `origin` wrote a packet of `kind` and `len`, and the ring overwrote what no longer fits.
        fn written(&mut self, origin: usize, kind: Kind, len: usize) {
            let (session, seq) = (self.sessions[origin], self.seqs[origin]);
            self.written.push(Written {
                origin,
                kind,
                session,
                seq,
                len,
            });
            let kept = (self.oldest..self.written.len())
                .find(|&at| {
                    self.written[at..].iter().map(|w| w.len).sum::<usize>() <= self.capacity
                })
                .unwrap();
            (self.oldest..kept).for_each(|at| self.overwrite(at));
            self.oldest = kept;
        }

        /// The table keeps the origin of the overwritten packet at `at`, raising the floor as the
        /// ring's does: for a new session, an announcement with no session, a displaced origin.
        fn overwrite(&mut self, at: usize) {
            let Written {
                origin,
                kind,
                session,
                ..
            } = self.written[at];
            let kept = self.table.iter().position(|&(of, _, _)| of == origin);
            match (kept, kind) {
                (_, Kind::Record) => {}
                (Some(entry), Kind::Beat) => {
                    let (_, was, through) = self.table[entry];
                    if was != session {
                        self.raise(through, Raised::Session);
                    }
                    self.table[entry] = (origin, session, at);
                }
                (Some(entry), Kind::Announcement) => self.table[entry].2 = at,
                (None, Kind::Beat) => {
                    if self.table.len() == ENTRIES {
                        let oldest = (0..ENTRIES)
                            .min_by_key(|&entry| self.table[entry].2)
                            .unwrap();
                        let (_, _, through) = self.table.remove(oldest);
                        self.raise(through, Raised::Displaced);
                    }
                    self.table.push((origin, session, at));
                }
                (None, Kind::Announcement) => self.raise(at, Raised::Unknown),
            }
        }

        /// Raises the floor to `at`, for `why`.
        fn raise(&mut self, at: usize, why: Raised) {
            if self.floor.is_none_or(|(floor, _)| floor < at) {
                self.floor = Some((at, why));
            }
        }

        /// Whether `port` lost what the floor covers.
        fn reset(&self, port: usize) -> bool {
            let next = self.readers[port].next;
            next < self.oldest && self.floor.is_some_and(|(floor, _)| floor >= next)
        }

        /// What `port` sends by write order: a discontinuity under the floor, else its replies, the
        /// control kept and, for each origin's newest numbered packet it lost, a marker there.
        fn take(&mut self, port: usize, collected: bool) -> Sent {
            let (oldest, reset) = (self.oldest, self.reset(port));
            let reader = &mut self.readers[port];
            if reset {
                *reader = Reader {
                    next: oldest,
                    ..Reader::default()
                };
                return Sent::Discontinuity;
            }
            if reader.next < oldest {
                reader.from.get_or_insert(reader.next);
            }
            let owed = (0..ORIGINS)
                .filter_map(|origin| {
                    let numbered = |at: &usize| self.written[*at].kind != Kind::Record;
                    (reader.next..oldest)
                        .rev()
                        .filter(numbered)
                        .find(|&at| self.written[at].origin == origin)
                })
                .min();
            let fence = reader.replies.front().map(|&(_, fence)| fence);
            let from = reader.from;
            if let Some(at) = owed.filter(|_| fence.is_none_or(|fence| from < Some(fence))) {
                reader.next = if collected { at + 1 } else { reader.next };
                let Written {
                    origin,
                    session,
                    seq,
                    ..
                } = self.written[at];
                let route = route_of(origin);
                return Sent::Marker {
                    route,
                    session,
                    seq,
                };
            }
            reader.from = from.filter(|_| owed.is_some());
            let kept = reader.next.max(oldest);
            let read = owed.is_none() && kept < self.written.len();
            if read && fence.is_none_or(|fence| kept < fence) {
                reader.next = kept + usize::from(collected);
                return Sent::Kept(kept as u64);
            }
            match reader.replies.pop_front() {
                Some((id, _)) => Sent::Reply(id),
                None => Sent::Idle,
            }
        }
    }

    /// What a run does.
    #[derive(Clone, Copy, Debug)]
    enum Step {
        /// The origin announces its next setting.
        Announce(usize),
        /// The origin sends its heartbeat, opening its next session if `true`.
        Beat(usize, bool),
        /// The origin sends a record.
        Record(usize),
        /// The port queues a reply.
        Reply(usize),
        /// The port sends what it owes, its host collecting it or not.
        Take(usize, bool),
    }

    /// The live hub, the model of it, and the steps that led there.
    #[derive(Clone)]
    struct World {
        hub: Hub,
        model: Model,
        steps: Vec<Step>,
    }

    impl World {
        /// A hub of `capacity` control bytes that nothing has written to, each origin in a
        /// session of its own.
        fn new(capacity: usize) -> Self {
            let model = Model {
                capacity,
                written: Vec::new(),
                oldest: 0,
                table: Vec::new(),
                floor: None,
                readers: Default::default(),
                sessions: core::array::from_fn(|origin| 10 * origin as u32 + 10),
                seqs: [0; ORIGINS],
                ids: 0,
            };
            let (hub, steps) = (Hub::new(capacity), Vec::new());
            Self { hub, model, steps }
        }

        /// Takes `step` on the hub and its model, which agree on what a port sends.
        fn step(&mut self, step: Step) -> Sent {
            self.steps.push(step);
            let model = &mut self.model;
            let (origin, kind, packet) = match step {
                Step::Announce(origin) => {
                    model.seqs[origin] += 1;
                    (
                        origin,
                        Kind::Announcement,
                        announce(origin, model.seqs[origin]),
                    )
                }
                Step::Record(origin) => (origin, Kind::Record, record(origin)),
                Step::Beat(origin, renewed) => {
                    if renewed {
                        (model.sessions[origin], model.seqs[origin]) =
                            (model.sessions[origin] + 1, 0);
                    }
                    let (session, seq) = (model.sessions[origin], model.seqs[origin]);
                    (origin, Kind::Beat, beat(origin, session, seq))
                }
                Step::Reply(port) => {
                    model.ids += 1;
                    let fence = model.written.len();
                    model.readers[port].replies.push_back((model.ids, fence));
                    self.hub.reply(port, model.ids);
                    return Sent::Idle;
                }
                Step::Take(port, collected) => {
                    let (sent, _) = self.hub.take(port, collected);
                    let owed = model.take(port, collected);
                    assert_eq!(sent, owed, "port {port} after {:?}", self.steps);
                    return sent;
                }
            };
            model.written(origin, kind, packet.len());
            self.hub.write(&packet);
            Sent::Idle
        }
    }

    /// What the runs met, all of which they must: markers collected and left, control left, resets
    /// by why the floor rose and with the other port marked instead, replies and markers ahead,
    /// overtakes.
    #[derive(Debug, Default)]
    struct Met {
        collected: usize,
        left: usize,
        resent: usize,
        reset: [usize; 3],
        alone: usize,
        replies_ahead: usize,
        markers_ahead: usize,
        overtaken: usize,
    }

    /// Every run of `steps` more steps from `world`; a take that sends nothing, or leaves a reply
    /// or a discontinuity, is the same run as another, and so is a reply its port has no room for.
    fn explore(world: &World, steps: usize, met: &mut Met) {
        let Some(steps) = steps.checked_sub(1) else {
            return;
        };
        let alphabet = (0..ORIGINS)
            .map(Step::Announce)
            .chain([Step::Beat(0, false), Step::Beat(2, true), Step::Record(1)])
            .chain((0..PORTS).map(Step::Reply))
            .chain((0..PORTS).flat_map(|port| [Step::Take(port, true), Step::Take(port, false)]));
        for step in alphabet {
            let model = &world.model;
            let behind = |port: usize| model.readers[port].next < model.oldest;
            if matches!(step, Step::Reply(port) if model.readers[port].replies.len() == DEPTH) {
                continue;
            }
            let mut next = world.clone();
            match (step, next.step(step)) {
                (Step::Take(..), Sent::Idle)
                | (Step::Take(_, false), Sent::Reply(_) | Sent::Discontinuity) => continue,
                (Step::Take(_, collected), Sent::Kept(_)) => met.resent += usize::from(!collected),
                (Step::Take(port, collected), Sent::Marker { .. }) => {
                    met.collected += usize::from(collected);
                    met.left += usize::from(!collected);
                    met.markers_ahead += usize::from(!model.readers[port].replies.is_empty());
                }
                (Step::Take(port, _), Sent::Reply(_)) => {
                    met.replies_ahead += usize::from(behind(port))
                }
                (Step::Take(port, _), Sent::Discontinuity) => {
                    let (_, why) = model.floor.unwrap();
                    met.reset[why as usize] += 1;
                    met.alone += usize::from(behind(1 - port) && !model.reset(1 - port));
                }
                (Step::Announce(_) | Step::Beat(..) | Step::Record(_), _) => {
                    let overtook = next.model.oldest > model.oldest;
                    met.overtaken += (0..PORTS).filter(|&port| overtook && behind(port)).count();
                }
                (Step::Reply(_), _) => {}
            }
            explore(&next, steps, met);
        }
    }

    /// Every run: a port sends in write order, each lost stretch where it began as a marker per
    /// origin that lost numbered packets in it, in their session; a loss past marking resets it.
    #[test]
    fn an_overtaken_port_marks_each_origins_loss_in_write_order_and_alone_resets_where_it_cannot() {
        let opening = (0..ORIGINS).map(|origin| Step::Beat(origin, false));
        let read = (0..PORTS).flat_map(|port| [Step::Take(port, true); ORIGINS]);
        let mut met = Met::default();
        for capacity in [26, 39] {
            for opened in [
                opening.clone().collect::<Vec<_>>(),
                opening.clone().chain(read.clone()).collect(),
            ] {
                let mut world = World::new(capacity);
                opened.into_iter().for_each(|step| {
                    world.step(step);
                });
                explore(&world, STEPS, &mut met);
            }
        }
        let Met {
            collected,
            left,
            resent,
            reset,
            alone,
            replies_ahead,
            markers_ahead,
            overtaken,
        } = met;
        let runs = [
            collected,
            left,
            resent,
            alone,
            replies_ahead,
            markers_ahead,
            overtaken,
        ];
        assert!(
            runs.into_iter().chain(reset).all(|runs| runs > 0),
            "{met:?}"
        );
    }

    /// A reply queued after a loss began goes after every marker of the loss, even one standing
    /// for packets written after the reply.
    #[test]
    fn a_reply_waits_for_every_marker_of_a_loss_that_began_before_it() {
        let mut hub = Hub::new(39);
        let write = |hub: &mut Hub, packets: &[Vec<u8>]| {
            packets.iter().for_each(|packet| hub.write(packet))
        };
        write(&mut hub, &[beat(1, 7, 0), beat(2, 9, 0)]);
        assert_eq!(
            [hub.take(0, true).0, hub.take(0, true).0],
            [Sent::Kept(0), Sent::Kept(1)]
        );
        write(&mut hub, &[announce(1, 1), announce(2, 1)]);
        hub.reply(0, 1);
        write(
            &mut hub,
            &[
                announce(1, 2),
                announce(0, 1),
                announce(0, 2),
                announce(0, 3),
            ],
        );
        let sent: [Sent; 4] = core::array::from_fn(|_| hub.take(0, true).0);
        let marker = |origin, session, seq| Sent::Marker {
            route: route_of(origin),
            session,
            seq,
        };
        assert_eq!(
            sent,
            [
                marker(2, 9, 1),
                marker(1, 7, 2),
                Sent::Reply(1),
                Sent::Kept(5)
            ]
        );
    }

    /// A hub marks a lost marker of the hub below it, routed through that hub.
    #[test]
    fn a_hub_marks_the_marker_it_lost_of_the_hub_below() {
        let mut below = Hub::new(39);
        let lost = [
            beat(1, 17, 0),
            announce(1, 1),
            announce(1, 2),
            announce(1, 3),
            announce(1, 4),
        ];
        lost.iter().for_each(|packet| below.write(packet));
        let (marker, mut lifted) = below.take(0, true);
        assert_eq!(
            marker,
            Sent::Marker {
                route: route_of(1),
                session: 17,
                seq: 1
            }
        );
        lifted.push(0);
        let len = route::push_hop(&mut lifted, 3).unwrap();
        let mut hub = Hub::new(39);
        hub.write(&beat(0, 5, 0));
        assert_eq!(hub.take(0, true).0, Sent::Kept(0));
        let overtaking = [announce(0, 1), announce(0, 2), announce(0, 3)];
        [&lifted[..len]]
            .into_iter()
            .chain(overtaking.iter().map(Vec::as_slice))
            .for_each(|packet| hub.write(packet));
        let route = DeviceRoute::from_hops(&[3, 1]).unwrap();
        assert_eq!(
            hub.take(0, true).0,
            Sent::Marker {
                route,
                session: 17,
                seq: 1
            }
        );
    }
}
