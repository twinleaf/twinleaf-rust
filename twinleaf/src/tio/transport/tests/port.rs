//! A port of each kind of byte stream over an in-memory pipe, held to a model of its rules.

use super::fake::{FakeStream, PIPE_SIZE};
use crate::proto::{DeviceRoute, PacketType};
use crate::tio::transport::task::Rules;
use crate::tio::transport::*;
use bytes::BytesMut;
use futures_util::FutureExt;
use proptest::prelude::*;
use std::sync::{mpsc, Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;

/// What the port's holder does, and then what its peer does.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// Queues as many packets, with a rate change behind them if the peer reads.
    Send(u16),
    KeepAlive,
    Drop,
    /// Closes the port, and waits so many milliseconds for it.
    Close(u64),
    /// Sends one of [`arrivals`].
    Arrive(usize),
    /// Reads all from now on, where it read nothing before.
    Read,
    ShutDown,
    /// Has the port's next read fail.
    Fail,
}

/// What the peer has read, and whether that is all there is.
#[derive(Clone, Default)]
struct Read {
    bytes: Vec<u8>,
    ended: bool,
}

/// What a port is to do by its rules, a millisecond at a time.
#[derive(Default)]
struct Model {
    now: u64,
    holdoff: u64,
    half_close: u64,
    /// What goes out after so long without a write, and when it is due.
    beat: Option<(Packet, u64)>,
    beat_at: u64,
    /// How long the peer may be quiet, and when it last was not.
    quiet: Option<u64>,
    heard: u64,
    arrived: bool,
    /// The packets queued, and [`None`] for a start of the keep alive.
    queue: Vec<Option<Packet>>,
    /// What a peer that does not read keeps waiting, and since when.
    writing: Option<(u64, Vec<Packet>)>,
    reads: bool,
    dropped: bool,
    /// When a link that closes in stages gives its peer up.
    closing: Option<u64>,
    let_go: bool,
    sent: Vec<Packet>,
    told: Vec<String>,
}

impl Model {
    /// Does what is due by `at`.
    fn run_until(&mut self, at: u64) {
        while self.now < at {
            self.now += 1;
            self.settle();
        }
    }

    fn settle(&mut self) {
        let now = self.now;
        while !self.let_go {
            if let Some(until) = self.closing {
                self.let_go = until <= now;
                return;
            }
            let late = |since: u64, limit| since + limit <= now;
            let stuck = (self.writing.as_ref()).is_some_and(|(since, _)| late(*since, 3000));
            if self.quiet.is_some_and(|quiet| late(self.heard, quiet)) || (stuck && !self.reads) {
                return self.arrive(&Err(io::Error::from(io::ErrorKind::TimedOut).into()));
            }
            if self.writing.is_some() && !self.reads {
                return;
            }
            if let Some((_, packets)) = self.writing.take() {
                self.sent.extend(packets);
                self.beat_at = now + self.beat.as_ref().map_or(0, |(_, every)| *every);
            }
            match &self.beat {
                Some((beat, _)) if self.beat_at <= now => {
                    self.writing = Some((now, vec![beat.clone()]));
                }
                _ if now < self.holdoff || (self.queue.is_empty() && !self.dropped) => return,
                _ if self.queue.is_empty() => self.closing = Some(now + self.half_close),
                _ => {
                    if self.queue.iter().any(Option::is_none) {
                        self.beat = Some((Packet::alive(), 1000));
                        (self.beat_at, self.quiet, self.heard) = (now + 1000, Some(2500), now);
                    }
                    let packets: Vec<Packet> = self.queue.drain(..).flatten().collect();
                    self.writing = (!packets.is_empty()).then_some((now, packets));
                }
            }
        }
    }

    /// The link has `result` for the port. In the holdoff the port drops the first bytes to arrive
    /// and all but text of the rest.
    fn arrive(&mut self, result: &ReceiveResult) {
        let first = !std::mem::replace(&mut self.arrived, true);
        let text = matches!(result, Ok(TransportEvent::Text(_)));
        let dropped = self.now < self.holdoff && result.is_ok() && (first || !text);
        if !dropped && !self.let_go && self.closing.is_none() {
            self.told.push(told(result));
        }
        self.heard = self.now;
        self.let_go |= result.is_err();
    }
}

/// What a port delivers, an I/O error as its kind.
fn told(result: &ReceiveResult) -> String {
    match result {
        Err(RecvError::IO(error)) => error.kind().to_string(),
        result => format!("{result:?}"),
    }
}

fn frame(serial: bool, packet: &Packet) -> Vec<u8> {
    let mut frame = BytesMut::new();
    match serial {
        true => codec::serial::Codec::default().encode(packet, &mut frame),
        false => codec::tcp::Codec::default().encode(packet, &mut frame),
    }
    frame.to_vec()
}

/// Bytes a peer sends and what they decode as, a packet, a frame that is none, and a line of text
/// or a header that leaves no way to find the next.
fn arrivals(serial: bool) -> [(Vec<u8>, ReceiveResult); 3] {
    use packet::DecodeError::{InvalidPacketType, PayloadTooShort, CRC32};
    let packet = Packet::heartbeat_session(7, DeviceRoute::root());
    let bytes = frame(serial, &packet);
    let (rejected, error, last) = if serial {
        let mut corrupted = bytes.clone();
        corrupted[2] ^= 1;
        let line = Ok(TransportEvent::Text("boot".into()));
        (corrupted, CRC32, (b"boot\n".to_vec(), line))
    } else {
        let empty = vec![PacketType::PROXY_RX.value(), 0, 0, 0];
        let lost = Err(RecvError::LostFraming(InvalidPacketType));
        (empty, PayloadTooShort, (vec![0], lost))
    };
    let rejected = (rejected, Ok(TransportEvent::RejectedFrame(error)));
    [(bytes, Ok(TransportEvent::Packet(packet))), rejected, last]
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (1..40u16).prop_map(Step::Send),
        2 => Just(Step::KeepAlive),
        1 => Just(Step::Drop),
        1 => prop::sample::select(vec![200, 5000]).prop_map(Step::Close),
        8 => (0..3usize).prop_map(Step::Arrive),
        2 => Just(Step::Read),
        1 => Just(Step::ShutDown),
        1 => Just(Step::Fail),
    ]
}

/// Fifties of milliseconds before a step.
fn wait() -> impl Strategy<Value = u64> {
    prop_oneof![2 => Just(0), 2 => 0..4u64, 1 => 0..70u64]
}

proptest! {
    /// A port writes what is queued in order and its beats when they are due, delivers what arrives
    /// even while a write waits, and lets go of its link when its rules say so and not before.
    ///
    /// Step `i` falls `i` milliseconds after a multiple of 50, and so does all that a rule counts
    /// from it, so no two things fall together.
    #[test]
    fn a_port_does_what_its_rules_say(
        link in 0..3usize,
        reads in prop::bool::weighted(0.6),
        steps in prop::collection::vec((wait(), step()), 1..12),
    ) {
        let rules = match link {
            0 => tcp::RULES,
            1 => tcp::CLIENT_RULES,
            _ => serial::RULES,
        };
        let millis = |limit: Option<Duration>| limit.map(|limit| limit.as_millis() as u64);
        let is_serial = rules.holdoff.is_some();
        let beat = Packet::heartbeat(DeviceRoute::root());
        let mut model = Model {
            holdoff: millis(rules.holdoff).unwrap_or(0),
            half_close: millis(rules.half_close).unwrap_or(0),
            beat: millis(rules.heartbeat).map(|every| (beat, every)),
            reads,
            ..Model::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pipe, peer) = tokio::io::duplex(PIPE_SIZE);
            let (mut stream, gone, fail) = FakeStream::new(pipe);
            let (rx, results) = crate::chan::unbounded();
            let kind = TransportKind::Tcp;
            let (port, task) =
                Port::with_task(kind, None, Rules { ..rules }, rx, DEFAULT_TX_CHANNEL_SIZE);
            let opened = Instant::now();
            let port = port.start(&Supervisor::current(), "a test port", async move {
                if !reads {
                    stream.write_all(&[0; PIPE_SIZE]).await.unwrap();
                }
                if is_serial {
                    let codec = codec::serial::Codec::with_timing(rules.holdoff, rules.stale_after);
                    task.run_stream(stream, codec).await
                } else {
                    task.run_stream(stream, codec::tcp::Codec::default()).await
                }
            });
            let (mut port, mut fail) = (Some(port), Some(fail));

            let (mut from_port, mut to_port) = tokio::io::split(peer);
            let read = Arc::new((crate::chan::Notify::new(), Mutex::new(Read::default())));
            let reader = read.clone();
            crate::chan::spawn(async move {
                let mut bytes = [0; PIPE_SIZE];
                if !reads {
                    reader.0.notified().await;
                    from_port.read_exact(&mut bytes).await.unwrap();
                }
                while let Ok(size @ 1..) = from_port.read(&mut bytes).await {
                    crate::chan::lock(&reader.1).bytes.extend(&bytes[..size]);
                }
                crate::chan::lock(&reader.1).ended = true;
            });

            let mut heard = Vec::new();
            model.settle();
            for (i, (wait, step)) in (1..).zip(steps.into_iter().chain([(200, Step::Read)])) {
                let at = (model.now / 50 + wait) * 50 + i;
                crate::chan::sleep_until(opened + Duration::from_millis(at)).await;
                model.run_until(at);
                heard.extend(results.try_iter().map(|result| told(&result)));
                prop_assert_eq!(&heard, &model.told, "delivered by {} ms", at);
                let sent: Vec<u8> = model.sent.iter().flat_map(|p| frame(is_serial, p)).collect();
                let Read { bytes: got, ended } = crate::chan::lock(&read.1).clone();
                prop_assert!(got == sent, "{} bytes not {} by {at} ms", got.len(), sent.len());
                let ends = model.reads && (model.let_go || model.closing.is_some());
                prop_assert_eq!(ended, ends, "the peer reads the end by {} ms", at);
                let let_go = gone.try_recv() == Err(mpsc::TryRecvError::Disconnected);
                prop_assert_eq!(let_go, model.let_go, "let go by {} ms", at);

                match (step, &port) {
                    (Step::Send(count), Some(port)) => {
                        for id in 0..count {
                            let packet = Packet::rpc_reply(id, &[7; 498], DeviceRoute::root());
                            let packet = packet.unwrap();
                            prop_assert_eq!(port.try_send(packet.clone()).is_ok(), !model.let_go);
                            model.queue.push(Some(packet));
                        }
                        // A write that a rate change follows does not put the next beat off.
                        if model.reads && model.beat.is_none() {
                            let _ = port.set_rate(9600).now_or_never();
                        }
                    }
                    (Step::KeepAlive, Some(port)) => {
                        let keep_alive = KeepAlive {
                            beat: Packet::alive,
                            every: Duration::from_secs(1),
                            quiet: Duration::from_millis(2500),
                        };
                        port.keep_alive(keep_alive).await;
                        model.queue.push(None);
                    }
                    (Step::Close(within), Some(_)) => {
                        let port = port.take().unwrap();
                        let closed = port.close(Duration::from_millis(within)).await;
                        model.dropped = true;
                        model.settle();
                        while !model.let_go && model.now < at + within {
                            model.run_until(model.now + 1);
                        }
                        prop_assert_eq!(closed, model.let_go);
                        prop_assert_eq!(opened.elapsed(), Duration::from_millis(model.now));
                        model.let_go = true;
                    }
                    (Step::Drop, _) => {
                        port = None;
                        model.dropped = true;
                    }
                    (Step::Arrive(which), _) => {
                        let (bytes, result) = &arrivals(is_serial)[which];
                        let _ = to_port.write_all(bytes).await;
                        model.arrive(result);
                    }
                    (Step::Read, _) => {
                        read.0.notify_one();
                        model.reads = true;
                    }
                    (Step::ShutDown, _) => {
                        let _ = to_port.shutdown().await;
                        model.let_go = true;
                    }
                    (Step::Fail, _) => {
                        let kind = io::ErrorKind::ConnectionReset;
                        let _ = fail.take().map(|fail| fail.send(kind));
                        model.arrive(&Err(io::Error::from(kind).into()));
                    }
                    (Step::Send(_) | Step::KeepAlive | Step::Close(_), None) => {}
                }
                model.settle();
            }
            Ok(())
        })?;
    }
}
