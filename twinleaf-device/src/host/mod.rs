//! A device's ports as one sans-IO host: the rings every port reads, each port's place in them,
//! its replies and its link, and the shutdown that drains them, as plain state a driver feeds
//! with what its links did.

use twinleaf_proto::packet::{Lane, Packet};

use crate::egress::{self, Cursor, Egress, Next, Outbound, Place, Refused, Replies, Ring, Slot};

/// The rings every port reads, one for each lane, which tasks on other executors may write.
pub trait Rings {
    /// Appends `packet` to `lane`'s ring, as [`Ring::push`] does.
    fn push(&mut self, lane: Lane, packet: &[u8]) -> Result<(), Refused>;
    /// Where `lane`'s next packet goes.
    fn head(&self, lane: Lane) -> Cursor;
    /// Reads `lane`'s ring at `place`, as [`Ring::read`] does.
    fn read(
        &self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>);
}

/// Rings a host owns outright, for a platform whose every writer runs where the host does.
pub struct Owned<B> {
    control: Ring<B>,
    logs: Ring<B>,
    data: Ring<B>,
}

impl<B> Owned<B> {
    /// Empty rings in `control`, `logs` and `data`.
    pub const fn new(control: B, logs: B, data: B) -> Self {
        Self {
            control: Ring::new(control),
            logs: Ring::new(logs),
            data: Ring::new(data),
        }
    }
}

impl<B: AsRef<[u8]> + AsMut<[u8]>> Owned<B> {
    fn ring(&self, lane: Lane) -> &Ring<B> {
        match lane {
            Lane::Control => &self.control,
            Lane::Event => &self.logs,
            Lane::Data => &self.data,
        }
    }
}

impl<B: AsRef<[u8]> + AsMut<[u8]>> Rings for Owned<B> {
    fn push(&mut self, lane: Lane, packet: &[u8]) -> Result<(), Refused> {
        match lane {
            Lane::Control => self.control.push(packet),
            Lane::Event => self.logs.push(packet),
            Lane::Data => self.data.push(packet),
        }
    }

    fn head(&self, lane: Lane) -> Cursor {
        self.ring(lane).head()
    }

    fn read(
        &self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>) {
        self.ring(lane).read(place, out)
    }
}

/// What a port lost of each lane since boot, each count holding at its most.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Losses {
    /// Control other than replies the control ring overwrote before the port read it.
    pub announcements: u32,
    /// Logs the log ring overwrote before the port read them.
    pub events: u32,
    /// Samples the data ring overwrote before the port read them.
    pub data: u32,
    /// Replies its queue had no slot for.
    pub replies: u32,
}

/// What a port's link does with what the port handed it last.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    /// Nothing: it takes the next packet.
    Ready,
    /// It sends a packet.
    Sending,
    /// It flushes what came before a fence.
    Flushing,
}

/// One port: its places in the rings, its replies and their credits, the fence a shutdown set it,
/// what its link does, whether a host holds it, and what it lost.
pub struct Port<const DEPTH: usize> {
    egress: Egress,
    replies: Replies<[Slot; DEPTH]>,
    fence: Option<Cursor>,
    link: Link,
    open: bool,
    losses: Losses,
}

impl<const DEPTH: usize> Port<DEPTH> {
    /// A port at the first packet of every ring since boot with a credit for each slot, `open` if
    /// a host holds it.
    pub fn new(open: bool) -> Self {
        let mut replies = Replies::new();
        (&mut replies as &mut Replies).open();
        Self {
            egress: Egress::new(),
            replies,
            fence: None,
            link: Link::Ready,
            open,
            losses: Losses::default(),
        }
    }

    /// What the port hands its link next, read from `rings` into `out`: nothing while the link is
    /// busy, and while no host holds the port only a fence's flush, all else discarded.
    pub fn poll(&mut self, rings: &impl Rings, out: &mut [u8; Packet::MAX_SIZE]) -> Next {
        while self.link == Link::Ready {
            let mut lanes = Reading {
                rings,
                replies: &mut self.replies,
                fence: &mut self.fence,
                losses: &mut self.losses,
            };
            let next = self.egress.next(&mut lanes, self.open, out);
            match (next, self.open) {
                (Next::Packet { .. } | Next::Lagged { .. }, true) => self.link = Link::Sending,
                (Next::Flush, true) => self.link = Link::Flushing,
                (Next::Packet { .. } | Next::Lagged { .. }, false) => continue,
                (Next::Flush | Next::Idle, false) | (Next::Idle, true) => {}
            }
            return next;
        }
        Next::Idle
    }

    /// The link took the packet [`Port::poll`] handed it, and its host `collected` it or left it.
    pub fn sent(&mut self, collected: bool) {
        self.egress.sent(collected);
        self.link = Link::Ready;
    }

    /// The link flushed what came before a fence; whether it was flushing.
    pub fn flushed(&mut self) -> bool {
        match self.link {
            Link::Flushing => {
                self.link = Link::Ready;
                true
            }
            Link::Ready | Link::Sending => false,
        }
    }

    /// A host takes the port.
    pub fn connect(&mut self) {
        self.open = true;
    }

    /// Its host lets the port go, the requests waiting or served freeing their slots and the link
    /// what it held; whether it was flushing, which drains it.
    pub fn disconnect(&mut self) -> bool {
        (&mut self.replies as &mut Replies).close();
        self.open = false;
        core::mem::replace(&mut self.link, Link::Ready) == Link::Flushing
    }

    /// Whether a host holds the port.
    pub fn open(&self) -> bool {
        self.open
    }

    /// Its replies and their credits.
    pub fn replies(&mut self) -> &mut Replies {
        &mut self.replies
    }

    /// Queues `reply` after the control before `control`, the control ring's head, counting it
    /// lost if no slot is free.
    pub fn reply(&mut self, control: Cursor, reply: Packet) {
        if !self.replies().push(control, reply) {
            self.losses.replies = self.losses.replies.saturating_add(1);
        }
    }

    /// What it lost.
    pub fn losses(&self) -> Losses {
        self.losses
    }
}

/// One port's lanes as its egress reads them, counting what each ring overwrote first.
struct Reading<'a, R> {
    rings: &'a R,
    replies: &'a mut Replies,
    fence: &'a mut Option<Cursor>,
    losses: &'a mut Losses,
}

impl<R: Rings> Outbound for Reading<'_, R> {
    fn replied(&mut self) -> Option<Cursor> {
        self.replies.queued()
    }

    fn reply(&mut self, out: &mut [u8; Packet::MAX_SIZE]) -> Option<usize> {
        let reply = self.replies.pop()?;
        let reply = reply.as_slice();
        out[..reply.len()].copy_from_slice(reply);
        Some(reply.len())
    }

    fn read(
        &mut self,
        lane: Lane,
        place: &mut Place,
        out: &mut [u8; Packet::MAX_SIZE],
    ) -> (u32, Option<usize>) {
        let (skipped, read) = self.rings.read(lane, place, out);
        let lost = match lane {
            Lane::Control => &mut self.losses.announcements,
            Lane::Event => &mut self.losses.events,
            Lane::Data => &mut self.losses.data,
        };
        *lost = lost.saturating_add(skipped);
        (skipped, read)
    }

    fn fenced(&mut self) -> Option<Cursor> {
        self.fence.take()
    }
}

/// A reset waiting for every port to send what came before its fence, or for its deadline.
pub struct Shutdown {
    deadline: u64,
    drained: usize,
}

impl Shutdown {
    /// Fences each of `ports` at the logs `rings` hold at `now_ns`, to reset once every port has
    /// sent what came before or at [`egress::FENCE_NS`] regardless.
    pub fn new<'a, const DEPTH: usize>(
        ports: impl IntoIterator<Item = &'a mut Port<DEPTH>>,
        rings: &impl Rings,
        now_ns: u64,
    ) -> Self {
        let head = rings.head(Lane::Event);
        ports.into_iter().for_each(|port| port.fence = Some(head));
        Self {
            deadline: now_ns + egress::FENCE_NS,
            drained: 0,
        }
    }

    /// Counts a port drained; whether every one of `ports` has.
    pub fn drained(&mut self, ports: usize) -> bool {
        self.drained += 1;
        self.drained == ports
    }

    /// Whether its deadline has come by `now_ns`.
    pub fn due(&self, now_ns: u64) -> bool {
        self.deadline <= now_ns
    }
}
