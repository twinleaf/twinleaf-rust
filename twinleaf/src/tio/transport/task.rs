//! The task that drives a port's link.
//!
//! Each [`Port`](super::Port) has one task on the runtime it opened on,
//! which owns the link and its buffers. The task hands what arrives to the
//! port's receiver. It writes what the port queues, sends heartbeats, and
//! keeps the startup holdoff. It ends when the link closes, when nothing
//! receives what it reads, or once the port is dropped and the packets it
//! queued are written. The link closes as the task ends. A link
//! whose [`Rules`] close it in stages first waits a moment for its peer to
//! close.
//!
//! [`run_stream`](Task::run_stream) drives a TCP or serial byte stream, and
//! [`run_datagram`](Task::run_datagram) drives a UDP socket.

use super::codec;
use super::{
    Delivery, KeepAlive, PacketOrControl, ReceiveResult, RecvError, TransportEvent, DRAIN_TIMEOUT,
};
use crate::net::UdpSocket;
use crate::proto::DeviceRoute;
use crate::rt::{self, sleep_until_some};
use crate::tio::packet::Packet;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio::time::{timeout_at, Instant};
use tokio_util::codec::{Decoder, Encoder, Framed};

/// The most queued packets a byte stream is given in one write. At 115200
/// baud that many of the largest go out well within [`DRAIN_TIMEOUT`].
const WRITE_BATCH: usize = 16;

/// What a port's task does beside moving packets, which depends on its link.
pub(super) struct Rules {
    /// The longest the link may go without sending, if it has a limit. A
    /// heartbeat goes out when it passes.
    pub heartbeat: Option<Duration>,
    /// The longest the link may go without receiving, if it has a limit. The
    /// link is given up when it passes.
    pub quiet: Option<Duration>,
    /// How long after the port opens it discards what it receives, but for
    /// text, and writes nothing but heartbeats. The first bytes to arrive in
    /// that time are discarded whole.
    pub holdoff: Option<Duration>,
    /// How long received bytes wait for the rest of their frame. Bytes held
    /// longer are discarded when more arrive.
    #[cfg_attr(not(feature = "serial"), allow(dead_code))]
    pub stale_after: Option<Duration>,
    /// How long the task waits for the peer to close, if the link closes in
    /// stages. Once the port is dropped and its queue is written, the task
    /// shuts down its sending side. The peer then reads all the task wrote,
    /// and then the end of the stream. The task discards what arrives while
    /// it waits.
    pub half_close: Option<Duration>,
}

impl Rules {
    /// The rules of a link with no heartbeat, holdoff, stale data or close in
    /// stages.
    pub const NONE: Rules = Rules {
        heartbeat: None,
        quiet: None,
        holdoff: None,
        stale_after: None,
        half_close: None,
    };
}

/// Returns the keepalive a host sends to hold a link open.
fn host_heartbeat() -> Packet {
    Packet::heartbeat(DeviceRoute::root())
}

/// Returns the error of a link whose rate cannot change.
fn rate_unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "rate changes not supported on this port",
    )
}

/// A byte stream that a port's task reads and writes, TCP or serial.
pub(super) trait ByteStream: AsyncRead + AsyncWrite + Unpin + Send + 'static {
    /// Sets the data rate on the host side only. Changing the device's rate
    /// takes RPCs of its own.
    ///
    /// # Errors
    ///
    /// Returns an [`io::ErrorKind::Unsupported`] error if the stream cannot
    /// change its rate, and the error of a rate change that fails.
    fn set_rate(&mut self, _rate: u32) -> io::Result<()> {
        Err(rate_unsupported())
    }

    /// Returns what a failed read of the stream reports.
    fn read_error(error: io::Error) -> RecvError {
        RecvError::IO(error)
    }
}

/// The state of a port's task beside its link.
pub(super) struct Task {
    /// Where the task delivers what the link receives.
    rx: Delivery,
    /// The packets and rate changes the port queues.
    queue: mpsc::Receiver<PacketOrControl>,
    /// The longest the link may go without sending, if it has a limit.
    heartbeat: Option<Duration>,
    /// What goes out when the link has gone without sending too long.
    beat: fn() -> Packet,
    /// When the next heartbeat is due, if the link has a heartbeat.
    next_heartbeat: Instant,
    /// The longest the link may go without receiving, if it has a limit.
    quiet: Option<Duration>,
    /// When the link last received anything.
    heard: Instant,
    /// When the startup holdoff ends, while it lasts.
    holdoff: Option<Instant>,
    /// How long the task waits for the peer to close, if the link closes in
    /// stages.
    half_close: Option<Duration>,
    /// The hold that keeps the system awake while the link is open.
    _activity: rt::Activity,
    /// How many packets and errors the task dropped because the receiver's
    /// channel was full.
    dropped: AtomicU64,
}

impl Task {
    /// Returns a task that delivers what its link receives to `rx` and
    /// writes what arrives on `queue`, by `rules`.
    pub(super) fn new(rx: Delivery, queue: mpsc::Receiver<PacketOrControl>, rules: Rules) -> Task {
        let now = Instant::now();
        // Heartbeats go out during the holdoff, which helps a device switch
        // to binary mode before it ends. The first goes out at once.
        let next_heartbeat = match rules.holdoff {
            Some(_) => now,
            None => now + rules.heartbeat.unwrap_or_default(),
        };
        Task {
            rx,
            queue,
            heartbeat: rules.heartbeat,
            beat: host_heartbeat,
            next_heartbeat,
            quiet: rules.quiet,
            heard: now,
            holdoff: rules.holdoff.map(|holdoff| now + holdoff),
            half_close: rules.half_close,
            _activity: rt::Activity::hold(),
            dropped: AtomicU64::new(0),
        }
    }

    /// Hands `result` to the port's receiver, and drops it if the receiver's
    /// channel is full. What it drops so it counts, and the log says how
    /// many each time the count doubles. During the holdoff it drops packets
    /// and rejected frames, but passes text and terminal errors. Returns
    /// `false` after a terminal error or once nothing receives.
    fn deliver(&self, result: ReceiveResult) -> bool {
        let terminal = result.is_err();
        if self.holdoff.is_some() && !terminal && !matches!(result, Ok(TransportEvent::Text(_))) {
            return true;
        }
        let sent = self.rx.try_send(result);
        if matches!(sent, Err(crate::chan::TrySendError::Full(_))) {
            let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped.is_power_of_two() {
                log::warn!(
                    "a port's receiver fell behind, and {dropped} of its packets were dropped"
                );
            }
        }
        let receiving = !matches!(sent, Err(crate::chan::TrySendError::Disconnected(_)));
        receiving && !terminal
    }

    /// Returns `true` if a heartbeat is due at `now`.
    fn heartbeat_due(&self, now: Instant) -> bool {
        self.heartbeat.is_some() && self.next_heartbeat <= now
    }

    /// Puts off the next heartbeat after a write that finished at `now`.
    fn wrote(&mut self, now: Instant) {
        if let Some(interval) = self.heartbeat {
            self.next_heartbeat = now + interval;
        }
    }

    /// Has the link send `keep_alive`'s heartbeats from now on, and give up
    /// when it hears nothing for as long as `keep_alive` allows.
    fn keep_alive(&mut self, keep_alive: KeepAlive) {
        let now = Instant::now();
        self.heartbeat = Some(keep_alive.every);
        self.beat = keep_alive.beat;
        self.next_heartbeat = now + keep_alive.every;
        self.quiet = Some(keep_alive.quiet);
        self.heard = now;
    }

    /// Returns when the task must wake to end the holdoff, send a heartbeat
    /// or give up a quiet link. No heartbeat is due while `writing`.
    fn next_wake(&self, writing: bool) -> Option<Instant> {
        let heartbeat = self
            .heartbeat
            .filter(|_| !writing)
            .map(|_| self.next_heartbeat);
        let quiet = self.quiet.map(|quiet| self.heard + quiet);
        heartbeat.into_iter().chain(self.holdoff).chain(quiet).min()
    }

    /// Ends the holdoff once its time has come. Returns `false` after giving
    /// up a link that has heard nothing for too long.
    fn wake(&mut self) -> bool {
        let now = Instant::now();
        self.holdoff = self.holdoff.filter(|&end| end > now);
        let Some(quiet) = self.quiet.filter(|&quiet| self.heard + quiet <= now) else {
            return true;
        };
        let silent = io::Error::new(
            io::ErrorKind::TimedOut,
            format!("heard nothing for {quiet:?}"),
        );
        self.deliver(Err(silent.into()));
        false
    }

    /// Runs the link through Tokio's framed stream and sink. The packets that
    /// wait in the queue, up to [`WRITE_BATCH`], are fed at once, then flushed
    /// together while receiving remains responsive.
    pub(super) async fn run_stream<S, C>(mut self, stream: S, codec: C)
    where
        S: ByteStream,
        C: Decoder<Item = TransportEvent, Error = RecvError>
            + Encoder<Packet, Error = RecvError>
            + Send
            + Unpin
            + 'static,
    {
        let mut framed = Framed::new(stream, codec);
        // Feeding only buffers. Only a flush writes, and waits for the peer to
        // read.
        framed.set_backpressure_boundary(usize::MAX);
        let (mut sink, mut source) = framed.split();
        let mut batch = Vec::with_capacity(WRITE_BATCH);
        let mut writing = false;
        let mut write_by = Instant::now();
        'link: loop {
            let now = Instant::now();
            if !writing && self.heartbeat_due(now) {
                if let Err(error) = sink.feed((self.beat)()).await {
                    self.deliver(Err(error));
                    break;
                }
                writing = true;
                write_by = now + DRAIN_TIMEOUT;
            }
            let wake = self.next_wake(writing);
            tokio::select! {
                received = source.next() => {
                    self.heard = Instant::now();
                    let result = match received {
                        Some(Err(RecvError::IO(error))) => Err(S::read_error(error)),
                        Some(result) => result,
                        None => break,
                    };
                    if !self.deliver(result) {
                        break;
                    }
                }
                flushed = flush_by(&mut sink, write_by), if writing => {
                    match flushed {
                        Ok(()) => {
                            writing = false;
                            self.wrote(Instant::now());
                        }
                        Err(error) => {
                            self.deliver(Err(error));
                            break;
                        }
                    }
                }
                queued = self.queue.recv_many(&mut batch, WRITE_BATCH),
                    if !writing && self.holdoff.is_none() =>
                {
                    if queued == 0 {
                        if let Some(within) = self.half_close {
                            close_in_stages(&mut sink, &mut source, within).await;
                        }
                        break;
                    }
                    write_by = Instant::now() + DRAIN_TIMEOUT;
                    for message in batch.drain(..) {
                        match message {
                            PacketOrControl::Pkt(packet) => {
                                if let Err(error) = sink.feed(packet).await {
                                    self.deliver(Err(error));
                                    break 'link;
                                }
                                writing = true;
                            }
                            PacketOrControl::SetRate(rate, result) => {
                                // What was queued before the change goes out at
                                // the rate before it.
                                if let Err(error) = flush_by(&mut sink, write_by).await {
                                    self.deliver(Err(error));
                                    break 'link;
                                }
                                writing = false;
                                let mut framed = sink.reunite(source)
                                    .unwrap_or_else(|_| unreachable!("matching framed halves"));
                                let _ = result.send(framed.get_mut().set_rate(rate));
                                (sink, source) = framed.split();
                            }
                            PacketOrControl::KeepAlive(keep_alive) => self.keep_alive(keep_alive),
                        }
                    }
                }
                () = sleep_until_some(wake) => if !self.wake() { break; },
            }
        }
    }

    /// Runs a UDP link, each packet in a datagram of its own.
    /// Advisory ICMP errors leave the device watchdog to judge the link.
    pub(super) async fn run_datagram(mut self, socket: UdpSocket, peer: SocketAddr) {
        let mut datagram = vec![0; usize::from(u16::MAX)];
        let mut writing: Option<(Packet, Instant)> = None;
        loop {
            let now = Instant::now();
            if writing.is_none() && self.heartbeat_due(now) {
                writing = Some(((self.beat)(), now + DRAIN_TIMEOUT));
            }
            let wake = self.next_wake(writing.is_some());
            tokio::select! {
                received = socket.recv_from(&mut datagram) => {
                    let result = match received {
                        Ok((_, from)) if from != peer => continue,
                        Ok((len, _)) => {
                            self.heard = Instant::now();
                            codec::udp::event(&datagram[..len])
                        }
                        Err(error) if is_advisory_network_error(&error) => continue,
                        Err(error) => Err(error.into()),
                    };
                    if !self.deliver(result) { break; }
                }
                sent = send_by(&socket, writing.as_ref(), peer) => {
                    match sent {
                        Err(error) if !is_advisory_network_error(&error) => {
                            self.deliver(Err(error.into()));
                            break;
                        }
                        Ok(()) | Err(_) => {}
                    }
                    writing = None;
                    self.wrote(Instant::now());
                }
                message = self.queue.recv(), if writing.is_none() && self.holdoff.is_none() => {
                    match message {
                        Some(PacketOrControl::Pkt(packet)) => {
                            writing = Some((packet, Instant::now() + DRAIN_TIMEOUT));
                        }
                        Some(PacketOrControl::SetRate(_, result)) => {
                            let _ = result.send(Err(rate_unsupported()));
                        }
                        Some(PacketOrControl::KeepAlive(keep_alive)) => self.keep_alive(keep_alive),
                        None => break,
                    }
                }
                () = sleep_until_some(wake) => if !self.wake() { break; },
            }
        }
    }
}

/// Sends the packet of `writing` to `peer`, failing as timed out once its time passes, or waits
/// forever while there is none.
async fn send_by(
    socket: &UdpSocket,
    writing: Option<&(Packet, Instant)>,
    peer: SocketAddr,
) -> io::Result<()> {
    let Some((packet, write_by)) = writing else {
        return std::future::pending().await;
    };
    let sending = socket.send_to(codec::udp::encode(packet), peer);
    let sent = timeout_at(*write_by, sending).await;
    sent.unwrap_or_else(|_elapsed| Err(write_expired()))
        .map(drop)
}

/// The error of a write that took longer than [`DRAIN_TIMEOUT`].
fn write_expired() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "port write deadline expired")
}

/// Flushes `sink`, failing as timed out once `write_by` passes.
async fn flush_by<I>(
    sink: &mut (impl Sink<I, Error = RecvError> + Unpin),
    write_by: Instant,
) -> Result<(), RecvError> {
    timeout_at(write_by, sink.flush())
        .await
        .unwrap_or_else(|_elapsed| Err(write_expired().into()))
}

/// Finishes the framed sink, then consumes the peer's stream until EOF or
/// the close deadline. Tokio owns the flushing and socket shutdown.
async fn close_in_stages<T>(
    sink: &mut SplitSink<T, Packet>,
    source: &mut SplitStream<T>,
    within: Duration,
) where
    T: Stream<Item = ReceiveResult> + Sink<Packet, Error = RecvError> + Unpin,
{
    let closing = async {
        if sink.close().await.is_ok() {
            source.for_each(|_| std::future::ready(())).await;
        }
    };
    let _ = timeout_at(Instant::now() + within, closing).await;
}

/// Returns `true` for an error that a connected UDP socket reports from ICMP,
/// such as port or host unreachable. Receiving treats these errors as
/// transient. The watchdog of the proxy's device link judges whether the
/// device is gone.
fn is_advisory_network_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::NotConnected
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::HostUnreachable
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What arrives while the receiver's channel is full is dropped and
    /// counted, and the task goes on receiving.
    #[tokio::test]
    async fn what_the_receiver_has_no_room_for_is_dropped_and_counted() {
        let (rx, received) = crate::chan::bounded(1);
        let (_port, queue) = mpsc::channel(1);
        let task = Task::new(rx, queue, Rules::NONE);
        for _ in 0..3 {
            assert!(task.deliver(Ok(TransportEvent::Packet(host_heartbeat()))));
        }
        assert_eq!(task.dropped.load(Ordering::Relaxed), 2);
        assert_eq!(received.len(), 1);
    }
}
