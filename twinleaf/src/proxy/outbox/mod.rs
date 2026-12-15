//! What the proxy queues for one client.
//!
//! An [`Outbox`] holds two queues, the stream and the urgent queue, and the
//! client's task writes them to the client's socket. Each time the writer
//! takes, it takes the whole urgent queue, and then the oldest part of the
//! stream, up to [`TAKE_LIMIT`] bytes of it. The rest of the stream stays
//! queued, where samples may still be dropped and urgent packets queued
//! later still go ahead of it. So an urgent packet waits behind at most
//! [`TAKE_LIMIT`] bytes of the stream and the rest of one update, then the
//! [`SOCKET_QUEUE`](super::client::SOCKET_QUEUE) packets the socket holds.
//!
//! Three parties fill an outbox. The engine of each link the client mounts
//! puts the link's packets on the stream in device order, and each metadata
//! update the client's watches follow at the point in that order where the
//! metadata changed. It puts the answers to the client's requests, the
//! RPC tables, settings and announced settings the client's watches follow,
//! and the tables those settings were recorded under, on the urgent queue in
//! device order too, and the link's list of mounts puts the status that the
//! link has lost its device there for a mount added meanwhile. The client's
//! task puts the answers to its control requests and every other update of
//! its watches on the urgent queue, and the status that the proxy stopped
//! behind both queues.
//!
//! The stream keeps the order it was queued in, so a metadata update
//! reaches the client ahead of every sample the device sent after the
//! metadata changed, and the client decodes each sample with the metadata
//! it was sent under. Nothing that says how to decode samples goes on the
//! urgent queue. What goes there may overtake the stream, and keeps its own
//! order. So a client hears the settings of each commit ahead of each
//! answer the engine queued after them. What goes there is an answer, which
//! the client matches by its id, the latest value of a device's presence,
//! RPC table, settings or routes, which the client keeps in its store
//! whatever it overtook, a setting the device announced, or the RPC table
//! the settings after it were recorded under. The client's store takes the
//! settings and those tables in the order the urgent queue keeps.
//!
//! The outbox takes a watch's update whole, and splits it into the packets
//! the client joins by the id of its watch, all on one queue in one step, so
//! no other packet comes between them. It puts a metadata update on the
//! stream and any other update on the urgent queue. A take never ends inside
//! an update. The metadata updates of a watch keep their order, as do its
//! other updates, and an update of one kind may overtake one of the other,
//! as each sets its own field of the client's store. A settings update takes
//! the place of the watch's settings update the writer has not taken, unless
//! another update of the watch was queued after that one, so a client that
//! falls behind holds one settings update of each watch, the latest, and
//! hears it no later than the one it replaces.
//!
//! The urgent queue holds at most [`CHANGE_QUEUE_LEN`] announced settings
//! of a watch. Past them the oldest goes, and one [`Update::Lagged`] counts
//! all that went since the last take, in the place of the first that went,
//! or ahead of the first settings update of any watch queued before that. So
//! a client that follows a device's changes, and so its settings too, hears
//! the count ahead of their latest update. That update holds every
//! announcement, except while a table load or a snapshot holds the settings
//! back. A watch of the announcements alone hears the count with nothing to
//! catch up from.
//!
//! Only samples and those announced settings are ever dropped. Once the
//! samples on the stream take more than [`SAMPLE_BUDGET`] bytes, the oldest
//! sample goes. The writer learns
//! how many went, and logs it at debug level. The client is told too. Each
//! take puts a count of the packets dropped of each stream since the last
//! take, a [`ProxyRx::Dropped`], behind the urgent queue and ahead of the
//! stream. Every sample dropped was queued after every sample taken before
//! and before every sample the stream still holds, so the count reaches the
//! client where the samples are missing. Every other packet stays, so a
//! client whose packets other than samples take more than [`HARD_LIMIT`]
//! bytes is let go as
//! [`ClientError::TooSlow`]. The client counts as too slow while the packets
//! other than samples its outbox holds take more than [`HARD_LIMIT`] bytes.
//! Meanwhile the outbox refuses whatever is queued, and once takes bring
//! those packets back under the limit it takes what is queued again. The
//! call that takes them past the limit is taken whole, and asks that the
//! client be let go as [`ClientError::TooSlow`].
//!
//! A client is let go once something it mounts ends, or once it falls that
//! far behind. [`Outbox::take`] then hands the writer the reason. Each take
//! hands the first reason asked for since the last take that handed one, and
//! a reason asked for while another waits is dropped. The client's task
//! writes what was queued for at most
//! [`CLOSE_TIMEOUT`](crate::tio::transport::CLOSE_TIMEOUT) before it closes
//! the socket. The status that the proxy stopped is never refused. It goes
//! to the writer behind everything queued before it, and nothing goes after
//! it.

use crate::chan::lock;
use crate::chan::Notify;
use crate::proto::DeviceRoute;
use crate::session::{decode, parts, Part, Update, CHANGE_QUEUE_LEN};
use crate::tio::packet::{LinkStatus, Packet, Payload, ProxyRx};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

/// Why a client's connection ended. The task serving the client logs it
/// once.
#[derive(Debug, Clone, thiserror::Error)]
pub(super) enum ClientError {
    /// The client closed its connection, or the connection failed. A write
    /// to a client that stops reading fails so once the transport has
    /// waited its drain timeout, `DRAIN_TIMEOUT`, for one packet to go out,
    /// and the connection of a client quiet for longer than the keepalive
    /// allows fails so too.
    #[error("it hung up")]
    HungUp,
    /// The proxy stopped and told the client.
    #[error("the proxy stopped")]
    Stopped,
    /// The client let more pile up than its outbox holds, its
    /// [`HARD_LIMIT`].
    #[error("it fell behind")]
    TooSlow,
    /// The link to the device at this URL, which the client had opened,
    /// ended without giving up on it.
    #[error("the link to {0} ended unexpectedly")]
    LinkEnded(String),
    /// The proxy gave up reconnecting to the device at this URL, which the
    /// client had opened.
    #[error("the proxy gave up on {0}")]
    GaveUp(String),
    /// A packet it sent could not be queued for its device.
    #[error("a packet it sent could not reach its device")]
    ForwardFailed,
    /// The open of `auto` for a legacy client was refused, for this reason.
    #[error("auto opened nothing for it: {0}")]
    Refused(String),
}

/// The bytes of samples the stream holds before it drops the oldest. It is
/// one second of samples arriving at 8 Mbit/s, so a client that stalls for
/// less than that behind one fast device loses none.
pub(super) const SAMPLE_BUDGET: usize = 1024 * 1024;

/// The bytes of packets other than samples an outbox holds before its client
/// is let go. A device's heartbeats, statuses and state updates take under
/// 1 KiB a second, so this is over two hours of them. A client that stops
/// reading is let go sooner, as its socket's writes stall. So only a flood
/// of packets that are not samples, into a client that still reads, reaches
/// it.
pub(super) const HARD_LIMIT: usize = 8 * 1024 * 1024;

/// The bytes of the stream the writer takes at once. It is 52 ms of a
/// 10 Mbit/s link, which bounds how long an urgent packet waits behind the
/// stream.
pub(super) const TAKE_LIMIT: usize = 64 * 1024;

/// What waits to go to one client. It wakes the client's task whenever it
/// has something to write.
#[derive(Default)]
pub(super) struct Outbox {
    queues: Mutex<Queues>,
    /// Wakes the client's task to write.
    pub(super) ready: Notify,
}

/// What the writer takes from an [`Outbox`] at once.
pub(super) struct Taken {
    /// The urgent queue, then the counts of the samples dropped since the
    /// last take, then the oldest part of the stream, and last the status
    /// that the proxy stopped once the stream is empty.
    pub(super) packets: VecDeque<Packet>,
    /// How many samples were dropped since the last take.
    pub(super) dropped: u64,
    /// Why the client must be let go, once what is queued is written.
    pub(super) end: Option<ClientError>,
}

/// What an [`Outbox`] holds behind its lock.
#[derive(Default)]
struct Queues {
    urgent: VecDeque<Held>,
    stream: VecDeque<Packet>,
    sample_bytes: usize,
    /// The bytes of the packets held that are not samples.
    other_bytes: usize,
    /// How many sample packets of each stream of each device were dropped
    /// since the writer last took.
    dropped: BTreeMap<(DeviceRoute, u8), u32>,
    /// Why the client must be let go.
    end: Option<ClientError>,
    stop: Stop,
}

/// What one call queues, the watch whose update it is and its sort if it is
/// one, and the packets that carry it.
struct Held {
    update: Option<(u16, Sort)>,
    packets: Vec<Packet>,
}

/// The sorts of update the urgent queue tells apart.
#[derive(Clone, Copy, PartialEq)]
enum Sort {
    Settings,
    Setting,
    Lagged(u64),
    Other,
}

impl Held {
    /// Returns the sort of update of watch `id` this is, if it is one.
    fn of(&self, id: u16) -> Option<Sort> {
        let update = self.update.filter(|(watch, _)| *watch == id);
        update.map(|(_, sort)| sort)
    }
}

/// The bytes of the samples among `packets`, and of the rest.
fn sizes(packets: &[Packet]) -> (usize, usize) {
    let bytes = |data: bool| {
        let held = packets.iter().filter(|packet| packet.is_data() == data);
        held.map(|packet| packet.as_bytes().len()).sum()
    };
    (bytes(true), bytes(false))
}

/// Where an outbox is in the proxy's stop.
#[derive(Default, PartialEq)]
enum Stop {
    #[default]
    Running,
    /// The status that the proxy stopped goes to the writer at the take
    /// that empties the stream.
    Due,
    /// The status went to the writer, and nothing goes after it.
    Sent,
}

/// The queue a call goes on, on the urgent queue in place of the settings
/// update of a watch, or there as an announced setting of a watch.
#[derive(Clone, Copy)]
enum Queue {
    Urgent,
    Stream,
    InPlace(u16),
    Announced(u16),
}

impl Queues {
    /// Adds `packets` to the byte counts, as they are queued.
    fn count(&mut self, packets: &[Packet]) {
        let (samples, others) = sizes(packets);
        self.sample_bytes += samples;
        self.other_bytes += others;
    }

    /// Takes `packets` out of the byte counts, as they leave the outbox.
    fn uncount(&mut self, packets: &[Packet]) {
        let (samples, others) = sizes(packets);
        self.sample_bytes -= samples;
        self.other_bytes -= others;
    }

    /// Puts `held` at `at` on the urgent queue in place of what is there.
    fn replace(&mut self, at: usize, held: Held) {
        let replaced = std::mem::replace(&mut self.urgent[at], held);
        self.uncount(&replaced.packets);
    }

    /// Queues `held`, a settings update of watch `id`, on the urgent queue,
    /// in place of the watch's last update there if that is a settings
    /// update.
    fn put_settings(&mut self, id: u16, held: Held) {
        let last = self
            .urgent
            .iter()
            .rposition(|queued| queued.of(id).is_some());
        match last {
            Some(at) if self.urgent[at].of(id) == Some(Sort::Settings) => self.replace(at, held),
            Some(_) | None => self.urgent.push_back(held),
        }
    }

    /// Queues `held`, an announced setting of watch `id`, on the urgent
    /// queue. Past [`CHANGE_QUEUE_LEN`] of the watch's there, the oldest
    /// goes, and the watch's one [`Update::Lagged`] counts it, where the first
    /// went or ahead of the first settings update queued before that.
    fn announce(&mut self, id: u16, held: Held) {
        self.urgent.push_back(held);
        let setting = |queued: &Held| queued.of(id) == Some(Sort::Setting);
        if self.urgent.iter().filter(|queued| setting(queued)).count() <= CHANGE_QUEUE_LEN {
            return;
        }
        let oldest = self.urgent.iter().position(setting);
        let oldest = oldest.expect("an announced setting past the limit");
        let gone = self
            .urgent
            .remove(oldest)
            .expect("the oldest announced setting");
        self.uncount(&gone.packets);
        let before = self.urgent.range(..oldest).enumerate();
        let lagged = before.rev().find_map(|(at, queued)| match queued.of(id) {
            Some(Sort::Lagged(missed)) => Some((at, missed)),
            Some(Sort::Settings | Sort::Setting | Sort::Other) | None => None,
        });
        let settings = |queued: &Held| matches!(queued.update, Some((_, Sort::Settings)));
        let first = self.urgent.range(..oldest).position(settings);
        let missed = lagged.map_or(1, |(_, missed)| missed + 1);
        let packets = parts(id, &Update::Lagged(missed));
        self.count(&packets);
        let counted = Held {
            update: Some((id, Sort::Lagged(missed))),
            packets,
        };
        match lagged {
            Some((at, _)) => self.replace(at, counted),
            None => self.urgent.insert(first.unwrap_or(oldest), counted),
        }
    }

    /// Drops the oldest sample on the stream, and counts it.
    fn drop_oldest_sample(&mut self) {
        let at = self.stream.iter().position(Packet::is_data);
        let at = at.expect("a sample on the stream past the budget");
        let oldest = self.stream.remove(at).expect("the sample found");
        self.sample_bytes -= oldest.as_bytes().len();
        let stream = oldest.ptype().sample_stream().expect("a sample's stream");
        *self
            .dropped
            .entry((oldest.route(), stream.value()))
            .or_default() += 1;
    }
}

/// Returns the watch id and the part of the update that `packet` carries,
/// if it carries one.
fn part_of(packet: &Packet) -> Option<(u16, Part)> {
    let Payload::ProxyRx(ProxyRx::Reply(reply)) = packet.payload() else {
        return None;
    };
    Some((reply.req_id.value(), decode::<Part>(reply.value).ok()?))
}

impl Outbox {
    /// Queues `packet`, one of the device's, on the stream, behind every
    /// packet queued there before. A sample past the budget drops the oldest
    /// sample.
    pub(super) fn stream(&self, packet: Packet) {
        self.queue(None, vec![packet], Queue::Stream);
    }

    /// Queues `packet`, an answer or a status, on the urgent queue, ahead of
    /// the stream.
    pub(super) fn urgent(&self, packet: Packet) {
        debug_assert!(!packet.is_data(), "a sample is never urgent");
        self.queue(None, vec![packet], Queue::Urgent);
    }

    /// Queues `update` of watch `id` whole, as the packets the client joins
    /// it from, in one step. A metadata update says how to decode the samples
    /// after it, so it goes on the stream, a settings update goes on the
    /// urgent queue in place of the watch's settings update there, an
    /// announced setting goes there as one of at most [`CHANGE_QUEUE_LEN`]
    /// of the watch's, and any other update goes on the urgent queue behind
    /// them.
    pub(super) fn update(&self, id: u16, update: &Update) {
        let (sort, queue) = match update {
            Update::Metadata(_) => (Sort::Other, Queue::Stream),
            Update::Settings(..) => (Sort::Settings, Queue::InPlace(id)),
            Update::Setting(..) => (Sort::Setting, Queue::Announced(id)),
            Update::Lagged(missed) => (Sort::Lagged(*missed), Queue::Urgent),
            Update::Presence(..) | Update::Table(..) | Update::Routes(_) | Update::Recorded(..) => {
                (Sort::Other, Queue::Urgent)
            }
        };
        self.queue(Some((id, sort)), parts(id, update), queue);
    }

    /// Queues `packets`, which carry an update of the watch and sort `update`
    /// names if it names one, on `queue` in one step, unless the client is
    /// let go as too slow or the proxy has stopped.
    fn queue(&self, update: Option<(u16, Sort)>, packets: Vec<Packet>, queue: Queue) {
        let mut queues = lock(&self.queues);
        if queues.other_bytes > HARD_LIMIT || queues.stop != Stop::Running {
            return;
        }
        queues.count(&packets);
        let held = Held { update, packets };
        match queue {
            Queue::Urgent => queues.urgent.push_back(held),
            Queue::Stream => queues.stream.extend(held.packets),
            Queue::InPlace(id) => queues.put_settings(id, held),
            Queue::Announced(id) => queues.announce(id, held),
        }
        while queues.sample_bytes > SAMPLE_BUDGET {
            queues.drop_oldest_sample();
        }
        if queues.other_bytes > HARD_LIMIT {
            queues.end.get_or_insert(ClientError::TooSlow);
        }
        drop(queues);
        self.ready.notify_one();
    }

    /// Lets the client go for `error` once what is queued is written, unless
    /// another reason already waits for the next take.
    pub(super) fn end(&self, error: ClientError) {
        lock(&self.queues).end.get_or_insert(error);
        self.ready.notify_one();
    }

    /// Queues the status that the proxy stopped behind everything queued,
    /// and refuses what comes after it.
    pub(super) fn stop(&self) {
        let mut queues = lock(&self.queues);
        if queues.stop == Stop::Running {
            queues.stop = Stop::Due;
        }
        drop(queues);
        self.ready.notify_one();
    }

    /// Takes the whole urgent queue, and then as much of the front of the
    /// stream as fits under [`TAKE_LIMIT`] bytes, and at least one packet of
    /// it. The take stops only at the end of the stream, or at a packet that
    /// would take it past the limit. A take that reaches the limit inside an
    /// update takes the rest of the update too. Once the stream is empty, the
    /// status that the proxy stopped goes last if it is due. Says how many
    /// samples were dropped since the last take, in a count per stream ahead
    /// of the stream and in all, and the first reason to let the client go
    /// asked for since the last take that handed one.
    pub(super) fn take(&self) -> Taken {
        let mut queues = lock(&self.queues);
        let urgent = std::mem::take(&mut queues.urgent).into_iter();
        let mut packets: VecDeque<Packet> = urgent.flat_map(|held| held.packets).collect();
        queues.uncount(packets.make_contiguous());
        let dropped = std::mem::take(&mut queues.dropped);
        for (&(route, stream), &count) in &dropped {
            packets.push_back(Packet::dropped(stream, count).with_route(route));
        }
        let mut taken = 0;
        while let Some(next) = queues.stream.front() {
            let size = next.as_bytes().len();
            let full = taken > 0 && taken + size > TAKE_LIMIT;
            let inside_update = part_of(next).is_some_and(|(_, part)| part.index > 0);
            if full && !inside_update {
                break;
            }
            let packet = queues.stream.pop_front().expect("the packet in front");
            queues.uncount(std::slice::from_ref(&packet));
            taken += size;
            packets.push_back(packet);
        }
        if queues.stream.is_empty() && queues.stop == Stop::Due {
            packets.push_back(Packet::link(LinkStatus::Stopped));
            queues.stop = Stop::Sent;
        }
        Taken {
            packets,
            dropped: dropped.values().map(|&count| u64::from(count)).sum(),
            end: queues.end.take(),
        }
    }

    /// Checks what the outbox holds. Its byte counts match what it holds,
    /// and the parts of each update follow each other on their queue.
    /// Returns how many packets other than samples it holds, which a test
    /// counts against what it queued, as none is ever dropped. Tests call it
    /// after each step.
    #[cfg(test)]
    pub(super) fn check(&self) -> usize {
        let queues = lock(&self.queues);
        let urgent: Vec<&Packet> = queues
            .urgent
            .iter()
            .flat_map(|held| &held.packets)
            .collect();
        let stream: Vec<&Packet> = queues.stream.iter().collect();
        let (mut sample_bytes, mut other_bytes, mut others) = (0, 0, 0);
        for packet in urgent.iter().chain(&stream) {
            let size = packet.as_bytes().len();
            if packet.is_data() {
                sample_bytes += size;
            } else {
                other_bytes += size;
                others += 1;
            }
        }
        assert_eq!(
            queues.sample_bytes, sample_bytes,
            "the sample bytes are off"
        );
        assert_eq!(queues.other_bytes, other_bytes, "the other bytes are off");
        for queue in [&urgent, &stream] {
            let mut due = None;
            for packet in queue {
                let part = part_of(packet);
                let at = part.as_ref().map(|(id, part)| (*id, part.index));
                if let Some(due) = due.take() {
                    assert_eq!(at, Some(due), "the parts of an update were split");
                }
                if let Some((id, part)) = part {
                    due = (part.index + 1 < part.count).then_some((id, part.index + 1));
                }
            }
            assert_eq!(due, None, "an update ends without its last part");
        }
        others
    }
}

#[cfg(test)]
mod tests;
