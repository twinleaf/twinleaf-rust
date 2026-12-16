//! The simulated device a host is tested against, the layout of `twinleaf-device` machines that
//! `tio simulate` serves.
//!
//! A [`Bench`] runs a layout in process on a clock of its own. [`serve`] serves one over TCP or
//! UDP to one host at a time, a [`Watch`] seeing what it does, and [`Served`] does so from a
//! thread of its own. The faults a test needs are the board's own `test` entries, asked through
//! a proxy or from within by [`Bench::ask`].

mod serve;
#[cfg(test)]
pub(crate) mod tests;
mod watch;

pub use serve::{serve, Listen, Listener, Served};
pub use twinleaf_device::sim::simulated::{Config, SimDevice, UploadKind};
pub use twinleaf_device::sim::Profile;
pub use watch::{Asks, Event, Watch};

use crate::proto::rpc::RpcError;
use crate::proto::DeviceRoute;
use crate::tio::packet::{Packet, Payload};
use std::sync::Arc;
use std::time::Duration;
use twinleaf_device::sim::tree::{Node, Queue};

/// The id of each request [`Bench::call`] makes.
const CALL: u16 = 7;

/// A layout on a clock of its own, which keeps what it sends up in [`Bench::up`].
pub struct Bench {
    /// Nanoseconds since the layout came up, the time each step runs at.
    pub now_ns: u64,
    /// What the layout sent up that nothing has taken, oldest first.
    pub up: Vec<Packet>,
    tree: Node,
    quiet: bool,
    beat: Duration,
    /// The session each device was last seen in, parents before their children.
    sessions: Vec<u32>,
    boot: u32,
    watch: Arc<dyn Watch>,
}

impl std::fmt::Debug for Bench {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bench")
            .field("now_ns", &self.now_ns)
            .field("boot", &self.boot)
            .finish_non_exhaustive()
    }
}

impl Bench {
    /// Boot `boot` of `config`'s layout, which `watch` sees come up.
    ///
    /// # Errors
    ///
    /// Returns what is wrong with the layout.
    pub fn new(config: &Config, boot: u32, watch: Arc<dyn Watch>) -> Result<Bench, String> {
        let rate = config.samplerate.max(config.aux_rate).max(1);
        let beat = (Duration::from_secs(1) / rate)
            .clamp(Duration::from_millis(1), Duration::from_millis(100));
        let tree = Node::of(config, 0)?;
        let mut bench = Bench {
            now_ns: 0,
            up: Vec::new(),
            tree,
            quiet: config.quiet,
            beat,
            sessions: Vec::new(),
            boot,
            watch,
        };
        bench.tick();
        Ok(bench)
    }

    /// How often a served layout runs, once a sample of its fastest stream and at least ten times a
    /// second.
    pub fn beat(&self) -> Duration {
        self.beat
    }

    /// Every device of the layout, parents before their children.
    pub fn devices(&self) -> Vec<&SimDevice> {
        self.tree.devices()
    }

    /// Runs the layout to [`Bench::now_ns`].
    pub fn tick(&mut self) {
        self.step(|tree, now, up| tree.tick(now, up));
    }

    /// Tells every device that a host connected.
    pub fn connected(&mut self) {
        self.step(|tree, now, up| tree.each(now, up, &mut |device, up| device.connected(now, up)));
    }

    /// Hands `packet` from the host down the layout.
    pub fn handle(&mut self, packet: &Packet) {
        let mut raw = [0u8; crate::proto::packet::Packet::MAX_SIZE];
        raw[..packet.as_bytes().len()].copy_from_slice(packet.as_bytes());
        self.step(|tree, now, up| tree.route_down(&mut raw, now, up));
    }

    /// Asks the device at `route` `name` with `args` from within, where no hub or host sees it, and
    /// drops its answer.
    pub fn ask(&mut self, route: DeviceRoute, name: &str, args: &[u8]) {
        self.step(|tree, now, up| {
            tree.each(now, up, &mut |device, up| {
                if device.route == route {
                    device.ask(name, args, now, up);
                }
            })
        });
    }

    /// Calls `name` with `args` at `route` as the host does, and returns its answer, which stays in
    /// [`Bench::up`] with the rest.
    ///
    /// The layout runs on a millisecond at a time until the answer comes.
    ///
    /// # Errors
    ///
    /// Returns the error the device answered with.
    ///
    /// # Panics
    ///
    /// Panics if nothing answers within a second.
    pub fn call(
        &mut self,
        route: DeviceRoute,
        name: &str,
        args: &[u8],
    ) -> Result<Vec<u8>, RpcError> {
        let from = self.up.len();
        self.handle(&Packet::rpc_request(name, args, CALL, route).expect("a request fits"));
        let answer = |packet: &Packet| match packet.payload() {
            Payload::RpcReply(reply) if reply.req_id.value() == CALL => {
                Some(Ok(reply.value.to_vec()))
            }
            Payload::RpcError(error) if error.req_id.value() == CALL => {
                Some(Err(RpcError::from(error.code)))
            }
            _ => None,
        };
        for _ in 0..1000 {
            if let Some(answered) = self.up[from..].iter().find_map(answer) {
                return answered;
            }
            self.now_ns += 1_000_000;
            self.tick();
        }
        panic!("{name} at {route} is not answered within a second")
    }

    /// Runs `act` on the layout at [`Bench::now_ns`], and keeps what came up. A device in a session
    /// not seen before is told to the watch as come up, and asked to stop its carousel in a quiet
    /// layout.
    fn step(&mut self, act: impl FnOnce(&mut Node, u64, &mut Queue)) {
        let (now, mut up) = (self.now_ns, Queue::default());
        act(&mut self.tree, now, &mut up);
        let seen: Vec<(DeviceRoute, u32, u32)> = (self.tree.devices().iter())
            .map(|device| {
                (
                    device.route,
                    device.session().value(),
                    device.sim.control.device.hash(),
                )
            })
            .collect();
        let booted: Vec<_> = (seen.iter().enumerate())
            .filter(|(at, (_, session, _))| self.sessions.get(*at) != Some(session))
            .map(|(_, booted)| *booted)
            .collect();
        self.sessions = seen.iter().map(|(_, session, _)| *session).collect();
        for &(route, session, hash) in &booted {
            self.watch.saw(
                self.boot,
                Event::Booted {
                    route,
                    session,
                    hash,
                },
            );
            if self.quiet {
                self.tree.each(now, &mut up, &mut |device, up| {
                    if device.route == route {
                        device.ask(
                            "dev.metadata.broadcast.period",
                            &0u16.to_le_bytes(),
                            now,
                            up,
                        );
                    }
                });
            }
        }
        let mut notes = Vec::new();
        self.tree
            .each(now, &mut Queue::default(), &mut |device, _| {
                notes.append(&mut device.notes)
            });
        notes
            .iter()
            .for_each(|note| self.watch.saw(self.boot, Event::Note(note)));
        let packet = |raw: Vec<u8>| {
            Packet::from_slice_prefix(&raw)
                .ok()
                .map(|(packet, _)| packet)
        };
        self.up.extend(up.0.into_iter().filter_map(packet));
    }
}
