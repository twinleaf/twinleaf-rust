//! The devices of a layout, as the tree their routes make. A device reaches
//! its children through the hub `twinleaf-device` runs on its ports, as
//! firmware does. A route the layout leaves out is a plain router, which
//! passes packets by their hops and says nothing of its own.

use std::boxed::Box;
use std::collections::BTreeSet;
use std::format;
use std::string::String;
use std::vec::Vec;

use twinleaf_proto::packet::{write_routing, Packet, PacketType, PacketView};
use twinleaf_proto::route::{pop_hop, push_hop};
use twinleaf_proto::rpc::{self, Answer, Request, RpcError};
use twinleaf_proto::{DeviceRoute, RpcRequestId};

use crate::hub::{self, Event, Events, Hub, PortSink, DEADLINE_NS};
use crate::Sink;

use super::simulated::{Config, SimDevice};
use super::Profile;

/// Every hop a route may name.
const PORTS: usize = 256;

/// Requests a hub of the C profile forwards that may wait for an answer at once.
const REMAPS: usize = 40;

/// The hub of the device at a node, as the firmware of its profile runs one.
enum Ports {
    /// The hub `twinleaf-device` runs.
    Current(Box<Hub<(), PORTS>>),
    /// The hub C firmware runs, with what it forwards. It forwards to a child it does not hear,
    /// refuses a request with [`REMAPS`] waiting and lets one lapse for [`DEADLINE_NS`] in silence.
    C(Vec<(u8, RpcRequestId, u64)>),
}

/// Packets a node sends up, in the order it sent them.
#[derive(Default)]
pub struct Queue(pub Vec<Vec<u8>>);

impl Sink for Queue {
    fn send(&mut self, packet: &[u8]) {
        self.0.push(packet.to_vec());
    }
}

/// Packets a hub sends down, with the port each goes to.
#[derive(Default)]
struct Down(Vec<(u8, Vec<u8>)>);

impl PortSink for Down {
    fn send(&mut self, port: u8, packet: &[u8]) {
        self.0.push((port, packet.to_vec()));
    }
}

/// What a hub notices, which the simulator has no use for.
struct Unheeded;

impl Events<()> for Unheeded {
    fn event(&mut self, _event: Event<'_, ()>) {}
}

/// One route of the tree, with or without a device at it.
pub struct Node {
    device: Option<SimDevice>,
    /// The ports of the device here. A route with no device has none.
    hub: Ports,
    children: Vec<(u8, Node)>,
}

impl Node {
    fn passive() -> Self {
        Self {
            device: None,
            hub: Ports::Current(Box::default()),
            children: Vec::new(),
        }
    }

    /// The tree of a device at each route of `config`'s layout, each come up at `now_ns` and
    /// numbered in route order.
    ///
    /// # Errors
    ///
    /// Returns what is wrong with the layout, a route given twice or a route
    /// reached through a port of a device that has nothing plugged into it.
    pub fn of(config: &Config, now_ns: u64) -> Result<Self, String> {
        let routes: BTreeSet<DeviceRoute> = config.layout.iter().copied().collect();
        if routes.len() != config.layout.len() {
            let mut seen = BTreeSet::new();
            let twice = config.layout.iter().find(|route| !seen.insert(**route));
            return Err(format!(
                "the layout gives {} twice",
                twice.expect("a repeat exists")
            ));
        }
        for route in &routes {
            let Some(missing) = missing_parent(&routes, route) else {
                continue;
            };
            if let Some(above) = ancestors(missing).find(|parent| routes.contains(parent)) {
                return Err(format!(
                    "the layout puts {route} behind {missing}, which has no device, on a port \
                     of the device at {above}; a hub reaches nothing through an empty port"
                ));
            }
        }
        let devices = (routes.iter().enumerate())
            .map(|(index, route)| SimDevice::new(config, *route, index, now_ns));
        let mut root = Self::passive();
        for device in devices {
            let mut node = &mut root;
            for &hop in device.route.as_slice() {
                let at = match node.children.iter().position(|(port, _)| *port == hop) {
                    Some(at) => at,
                    None => {
                        node.children.push((hop, Self::passive()));
                        node.children.len() - 1
                    }
                };
                node = &mut node.children[at].1;
            }
            node.hub = match config.profile {
                Profile::Current => Ports::Current(Box::default()),
                Profile::C => Ports::C(Vec::new()),
            };
            node.device = Some(device);
        }
        Ok(root)
    }

    /// Every device of the tree, parents before their children.
    pub fn devices(&self) -> Vec<&SimDevice> {
        let mut devices: Vec<&SimDevice> = self.device.iter().collect();
        for (_, child) in &self.children {
            devices.extend(child.devices());
        }
        devices
    }

    /// Hands a packet from the host to the route it names. `buf` holds the
    /// packet at its start.
    pub fn route_down(&mut self, buf: &mut [u8], now_ns: u64, up: &mut Queue) {
        let Ok((view, len)) = PacketView::parse_prefix(buf) else {
            return;
        };
        let Some(&port) = view.routing.last() else {
            if let Some(device) = &mut self.device {
                device.handle(&buf[..len], now_ns, up);
            }
            return;
        };
        let mut down = Down::default();
        let request = (view.header.ptype == PacketType::RPC_REQ)
            .then(|| Request::parse(view.payload))
            .flatten()
            .map(|request| request.id);
        let forwards = match (&self.device, &mut self.hub) {
            (Some(_), Ports::Current(hub)) => {
                hub.handle(
                    hub::Input::FromHost(buf),
                    now_ns,
                    up,
                    &mut down,
                    &mut Unheeded,
                );
                false
            }
            (Some(_), Ports::C(waiting)) => match request {
                Some(id) if waiting.len() == REMAPS => {
                    let route =
                        DeviceRoute::from_wire(view.routing).expect("a packet's hops fit a route");
                    let mut refused = [0u8; Packet::MAX_SIZE];
                    let len = rpc::write_error(&mut refused, id, RpcError::NoBufs)
                        .expect("an error fits a packet");
                    let len = write_routing(&mut refused, len, route)
                        .expect("a request's route fits its answer");
                    up.send(&refused[..len]);
                    false
                }
                Some(id) => {
                    waiting.push((port, id, now_ns + DEADLINE_NS));
                    true
                }
                None => true,
            },
            (None, Ports::Current(_) | Ports::C(_)) => true,
        };
        if forwards {
            if let Ok((_, len)) = pop_hop(buf) {
                down.0.push((port, buf[..len].to_vec()));
            }
        }
        for (port, packet) in down.0 {
            let Some(child) = self.child(port) else {
                continue;
            };
            let mut sent = Queue::default();
            let mut buf = [0u8; Packet::MAX_SIZE];
            buf[..packet.len()].copy_from_slice(&packet);
            child.route_down(&mut buf, now_ns, &mut sent);
            self.lift(port, sent, now_ns, up);
        }
    }

    /// Sends what is due at `now_ns` from every device of the tree, and lets
    /// each hub unplug the children it stopped hearing.
    pub fn tick(&mut self, now_ns: u64, up: &mut Queue) {
        if let Some(device) = &mut self.device {
            device.tick(now_ns, up);
            match &mut self.hub {
                Ports::Current(hub) => hub.handle(
                    hub::Input::Tick,
                    now_ns,
                    up,
                    &mut Down::default(),
                    &mut Unheeded,
                ),
                Ports::C(waiting) => waiting.retain(|&(_, _, until_ns)| until_ns > now_ns),
            }
        }
        for at in 0..self.children.len() {
            let mut sent = Queue::default();
            let (port, child) = &mut self.children[at];
            let port = *port;
            child.tick(now_ns, &mut sent);
            self.lift(port, sent, now_ns, up);
        }
    }

    /// Does `act` to every device of the tree, and sends up what each sent.
    pub fn each(
        &mut self,
        now_ns: u64,
        up: &mut Queue,
        act: &mut dyn FnMut(&mut SimDevice, &mut Queue),
    ) {
        if let Some(device) = &mut self.device {
            act(device, up);
        }
        for at in 0..self.children.len() {
            let mut sent = Queue::default();
            let (port, child) = &mut self.children[at];
            let port = *port;
            child.each(now_ns, &mut sent, act);
            self.lift(port, sent, now_ns, up);
        }
    }

    fn child(&mut self, port: u8) -> Option<&mut Node> {
        self.children
            .iter_mut()
            .find(|(hop, _)| *hop == port)
            .map(|(_, child)| child)
    }

    /// Sends up what the child on `port` sent, wearing that port. It goes
    /// through the hub of the device here, or straight up if there is none.
    fn lift(&mut self, port: u8, sent: Queue, now_ns: u64, up: &mut Queue) {
        for packet in sent.0 {
            let mut buf = [0u8; Packet::MAX_SIZE];
            buf[..packet.len()].copy_from_slice(&packet);
            if let (Some(_), Ports::Current(hub)) = (&self.device, &mut self.hub) {
                let packet = hub::Input::FromChild {
                    port,
                    packet: &mut buf,
                };
                hub.handle(packet, now_ns, up, &mut Down::default(), &mut Unheeded);
                continue;
            }
            if let Ports::C(waiting) = &mut self.hub {
                let answered = PacketView::parse_prefix(&buf)
                    .ok()
                    .and_then(|(view, _)| Answer::parse(view.header.ptype, view.payload))
                    .map(|answer| (port, answer.req_id()));
                waiting.retain(|&(at, id, _)| Some((at, id)) != answered);
            }
            if let Ok(len) = push_hop(&mut buf, port) {
                up.send(&buf[..len]);
            }
        }
    }
}

/// The routes above `route`, nearest first.
fn ancestors(route: DeviceRoute) -> impl Iterator<Item = DeviceRoute> {
    (0..route.as_slice().len())
        .rev()
        .filter_map(move |len| DeviceRoute::from_hops(&route.as_slice()[..len]).ok())
}

/// The nearest route above `route` that `routes` leaves without a device.
pub fn missing_parent(routes: &BTreeSet<DeviceRoute>, route: &DeviceRoute) -> Option<DeviceRoute> {
    ancestors(*route).find(|parent| !routes.contains(parent))
}
