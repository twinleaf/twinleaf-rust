//! The devices the hub's connection sees, and the RPCs the page calls on
//! them.
//!
//! A watcher per device follows what the proxy keeps of it, its presence,
//! metadata, RPC table and announced settings, and says each on the board as
//! it hears it. None of that asks the device anything. As a table loads,
//! `captures` lists the device's capture RPCs, and `firmware` reads the
//! device's `dev.desc` once. A device as its metadata first names it, or
//! names it anew, and a table that did not load are each a line of the log.
//!
//! A device is named by its route, as `/` or `/0`, which is also how traces
//! name theirs. The routes message lists the devices there are.

use crate::board::Board;
use crate::captures::Captures;
use crate::firmware::Firmware;
use crate::logbook::Logbook;
use crate::loss::Losses;
use crate::protocol::{
    CallReply, GroupInfo, Level, Message, MountInfo, Outcome, Presence, ReadReply, Refusal,
    TableInfo, TableState,
};
use axum::http::StatusCode;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use twinleaf::device::rpc::{self, RpcEnd, RpcInfo, RpcRegistry, RpcValueTypeExt};
use twinleaf::device::{LinkState, MetadataState, RegistryState};
use twinleaf::{Device, DeviceRoute, DeviceTree, RecvError};

/// Says on `board` the devices `tree` hears and what the hub mounted,
/// `mounts`, or `None` for the proxy's default, and watches each device, for
/// as long as the connection lasts. Each drop of a device's link is counted
/// in `losses`, `log` takes the watchers' lines, and as a device's table
/// loads, `firmware` reads what it runs and `captures` lists its capture
/// RPCs.
pub(crate) async fn watch(
    tree: DeviceTree,
    mounts: Option<Vec<MountInfo>>,
    board: Arc<Board>,
    losses: Arc<Losses>,
    log: Arc<Logbook>,
    firmware: Arc<Firmware>,
    captures: Arc<Captures>,
) {
    let routes = tree.routes_updates();
    let mut watched = BTreeSet::new();
    loop {
        let seen = match routes.recv_async().await {
            Ok(seen) => seen,
            Err(RecvError::Lagged(_)) => continue,
            Err(_) => return,
        };
        board.say(Message::Routes {
            routes: seen.iter().map(|route| route.to_string()).collect(),
            mounts: mounts.clone(),
        });
        for route in seen {
            if watched.insert(route) {
                tokio::spawn(watch_device(
                    tree.device(route).expect("a route the tree heard is in it"),
                    route,
                    board.clone(),
                    losses.clone(),
                    log.clone(),
                    firmware.clone(),
                    captures.clone(),
                ));
            }
        }
    }
}

/// Notes the presence `update` of the device at `route` in `losses`, and
/// returns what the page shows of it. The lines of a drop and a return carry
/// the link's newest URL. The proxy says a new URL ahead of the presence it
/// goes with, so `newer`, what the link lane holds unread, is read into
/// `linked` first.
fn note_presence(
    update: twinleaf::device::Presence,
    route: DeviceRoute,
    newer: impl IntoIterator<Item = LinkState>,
    linked: &mut Option<LinkState>,
    losses: &Losses,
) -> Presence {
    if let Some(newest) = newer.into_iter().last() {
        *linked = Some(newest);
    }
    match update {
        twinleaf::device::Presence::Alive { .. } => {
            losses.link_up(route, linked.as_ref());
            Presence::Alive
        }
        twinleaf::device::Presence::Lost { since, cause } => {
            losses.link_down(route, since, cause, linked.as_ref());
            Presence::Lost
        }
        _ => Presence::Connecting,
    }
}

/// Says on `board` what the proxy keeps of `device` as it hears it, until
/// the connection ends, counts each drop of its link in `losses`, and says
/// in `log` what its metadata names it and that a table did not load. Each
/// table that loads has `firmware` read what the device runs and `captures`
/// list its capture RPCs.
async fn watch_device(
    device: Device,
    route: DeviceRoute,
    board: Arc<Board>,
    losses: Arc<Losses>,
    log: Arc<Logbook>,
    firmware: Arc<Firmware>,
    captures: Arc<Captures>,
) {
    let presences = device.presence_updates();
    let link = device.link_updates();
    // What the proxy last said of the device's link, whose URL the lines of
    // its drops and returns carry.
    let mut linked = None;
    let metadata = device.metadata_updates();
    let table = device.rpc_registry_updates();
    let settings = device.settings_updates();
    let mut presence = Presence::Connecting;
    // The name, serial and firmware its metadata gives it.
    let mut named = (None, None, None);
    let at = route.to_string();
    let values_of = |values| Message::Settings {
        route: at.clone(),
        values,
    };
    loop {
        tokio::select! {
            // The presence is read first. As the connection ends, the store
            // marks the device lost and then ends every lane, so the loss is
            // read before another lane says it ended.
            biased;
            update = presences.recv_async() => match update {
                Ok(update) => {
                    let newer = std::iter::from_fn(|| link.try_recv().ok().flatten());
                    presence = note_presence(update, route, newer, &mut linked, &losses);
                }
                Err(RecvError::Lagged(_)) => continue,
                Err(_) => return,
            },
            update = link.recv_async() => match update {
                Ok(newest) => {
                    linked = Some(newest);
                    continue;
                }
                Err(RecvError::Lagged(_)) => continue,
                Err(_) => return,
            },
            update = metadata.recv_async() => match update {
                Ok(MetadataState::Ready(snapshot)) => {
                    let view = snapshot.device();
                    let (name, serial, firmware) = (view.name(), view.serial(), view.firmware());
                    let names = (Some(name.to_string()), Some(serial.to_string()), Some(firmware.to_string()));
                    if named != names {
                        let text = format!("Found {name}, serial {serial}, firmware {firmware}");
                        log.proxy(Level::Info, Some(route), text, None);
                        named = names;
                    }
                }
                Ok(_) | Err(RecvError::Lagged(_)) => continue,
                Err(_) => return,
            },
            update = table.recv_async() => {
                let update = match update {
                    Ok(update) => update,
                    Err(RecvError::Lagged(_)) => continue,
                    Err(_) => return,
                };
                match &update {
                    Ok(registry) => {
                        captures.list(device.clone(), route, registry.clone());
                        firmware.read_installed(device.clone(), route);
                    }
                    Err(error) => {
                        log.proxy(Level::Warn, Some(route), format!("The RPC table did not load. {error}"), None);
                    }
                }
                // The values read with the old table go with it, until the next read.
                board.say(values_of(BTreeMap::new()));
                board.say(table_message(route, &update));
                continue;
            },
            update = settings.recv_async() => {
                match update {
                    Ok(settings) => board.say(values_of(settings_values(settings.rpc_registry(), settings.iter()))),
                    Err(RecvError::Lagged(_)) => {}
                    Err(_) => return,
                }
                continue;
            },
        }
        let (name, serial, firmware) = named.clone();
        board.say(Message::Device {
            route: at.clone(),
            name,
            serial,
            firmware,
            presence,
        });
    }
}

/// What every page is told of the RPC table of the device at `route`, as
/// `update` loaded it or says why it did not.
fn table_message(route: DeviceRoute, update: &RegistryState) -> Message {
    let table = match update {
        Ok(registry) => {
            let groups = registry.groups();
            let path = |index: usize| {
                let mut path: Vec<usize> =
                    std::iter::successors(Some(index), |&at| groups[at].parent).collect();
                path.reverse();
                path
            };
            let mut order: Vec<usize> = (0..groups.len()).collect();
            order.sort_by_key(|&index| path(index));
            let grouped = order
                .iter()
                .flat_map(|&index| &groups[index].entries)
                .filter_map(|name| registry.find(name));
            let rpcs = (registry.iter().filter(|desc| desc.group.is_none()))
                .chain(grouped)
                .filter(|desc| !desc.is_protocol())
                .map(|desc| RpcInfo::new(registry, desc))
                .collect();
            let groups = (groups.iter().enumerate())
                .map(|(index, group)| GroupInfo {
                    name: group.name.clone(),
                    parent: group.parent,
                    depth: path(index).len() - 1,
                    conflict: group.reason.as_ref().map(RpcEnd::from),
                    about: (registry.sentences().of_group(&group.name)).map(str::to_string),
                })
                .collect();
            TableState::Loaded(TableInfo { rpcs, groups })
        }
        Err(error) => TableState::Failed {
            error: error.to_string(),
        },
    };
    Message::Table {
        route: route.to_string(),
        table,
    }
}

/// The settings values every page is told of, each of `values` by name as
/// its RPC replies, decoded by `table`. A value the table does not decode is
/// left out.
fn settings_values<'a>(
    table: &RpcRegistry,
    values: impl IntoIterator<Item = (&'a str, &'a [u8])>,
) -> BTreeMap<String, serde_json::Value> {
    (values.into_iter())
        .filter_map(|(name, reply)| {
            let value = table.find(name)?.meta.kind().decode_shortest(reply).ok()?;
            Some((name.to_string(), value.to_json()))
        })
        .collect()
}

/// The page's view of what the device at `route` made of a call or a read.
fn outcome(route: &str, outcome: rpc::Outcome) -> Outcome {
    let route = route.to_string();
    match outcome {
        rpc::Outcome::Ok(value) => Outcome::Ok {
            route,
            value: value.map_or(serde_json::Value::Null, |value| value.to_json()),
        },
        rpc::Outcome::Error(error) => Outcome::Error {
            route,
            error: error.to_string(),
        },
        rpc::Outcome::Unknown(error) => Outcome::Unknown {
            route,
            error: error.to_string(),
        },
        rpc::Outcome::Refused(why) => Outcome::Refused {
            route,
            error: why.to_string(),
        },
        rpc::Outcome::Skipped => Outcome::Skipped { route },
    }
}

/// Calls `name` with `text`, or with no argument for none, on each of
/// `routes`, as [`DeviceTree::call_each`] does, and returns each device's
/// outcome in the order of `routes`. A route that does not parse refuses
/// the call, and every other route is skipped.
pub(crate) async fn call(
    tree: &DeviceTree,
    name: &str,
    text: Option<&str>,
    agreed: bool,
    routes: &[String],
) -> CallReply {
    let parsed: Vec<Result<DeviceRoute, String>> = routes
        .iter()
        .map(|at| at.parse::<DeviceRoute>().map_err(|error| error.to_string()))
        .collect();
    if parsed.iter().any(Result::is_err) {
        let results = parsed
            .into_iter()
            .zip(routes)
            .map(|(parsed, at)| match parsed {
                Ok(_) => Outcome::Skipped { route: at.clone() },
                Err(error) => Outcome::Refused {
                    route: at.clone(),
                    error,
                },
            })
            .collect();
        return CallReply {
            sent: false,
            results,
        };
    }
    let parsed: Vec<DeviceRoute> = parsed.into_iter().filter_map(Result::ok).collect();
    let each = tree.call_each(name, text, agreed, &parsed).await;
    let sent = !each
        .iter()
        .any(|(_, outcome)| matches!(outcome, rpc::Outcome::Refused(_)));
    let results = each
        .into_iter()
        .zip(routes)
        .map(|((_, each), at)| outcome(at, each))
        .collect();
    CallReply { sent, results }
}

/// The device at `route` and its RPC table as the core holds it, waiting
/// for the table as a call does, or the status and the words of why there
/// is none.
pub(crate) async fn table(
    tree: &DeviceTree,
    route: &str,
) -> Result<(DeviceRoute, Arc<RpcRegistry>), (StatusCode, String)> {
    let parsed = (route.parse::<DeviceRoute>())
        .map_err(|error| (StatusCode::BAD_REQUEST, format!("{route}: {error}")))?;
    let device = (tree.device(parsed))
        .map_err(|error| (StatusCode::BAD_REQUEST, format!("{route}: {error}")))?;
    let table = (device.rpc_registry_async().await)
        .map_err(|why| (StatusCode::SERVICE_UNAVAILABLE, why.to_string()))?;
    Ok((parsed, table))
}

/// Reads each of `names` from the device at `route` at once, for the entries
/// no announcement keeps current, by the table the core holds of it, waiting
/// for it as a call does. A name the device cannot read is left out.
pub(crate) async fn read(
    tree: &DeviceTree,
    route: &str,
    names: &[String],
) -> Result<ReadReply, Refusal> {
    let (parsed, table) =
        (table(tree, route).await).map_err(|(status, why)| Refusal::new(status, why))?;
    let pending: Vec<_> = names
        .iter()
        .filter_map(|name| table.find(name).filter(|desc| desc.is_readable()))
        .map(|desc| {
            (
                desc.full_name.clone(),
                desc.meta.kind(),
                tree.submit(parsed, &desc.full_name, &[]),
            )
        })
        .collect();
    let mut values = BTreeMap::new();
    for (name, kind, reply) in pending {
        let each = rpc::Outcome::of_reply(kind, reply.await);
        values.insert(name, outcome(route, each));
    }
    Ok(ReadReply { values })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::board::tests::Ear;
    use serde_json::json;
    use twinleaf::device::LostCause;

    /// Records what the pages are told of a table that did not load, and
    /// the reply to a call whose answer timed out, which the simulated
    /// device never leaves.
    pub(crate) fn record(recorded: &mut crate::recorded::Recorded) {
        let changed = Err(rpc::RpcRegistryError::TableChanged);
        recorded.frame(&table_message(DeviceRoute::root(), &changed).frame());
        let unknown = outcome("/", rpc::Outcome::Unknown(rpc::CallError::Timeout));
        let results = vec![unknown];
        let reply = CallReply {
            sent: true,
            results,
        };
        recorded.reply("call-unknown", axum::Json(reply));
    }

    /// What the pages are told of the settings the device at `/` of `tree`
    /// announced, with its session, `dev.session`, taken as 1.
    pub(crate) async fn settings(tree: &DeviceTree) -> Message {
        let device = tree.device(DeviceRoute::root()).unwrap();
        let settings = tokio::task::spawn_blocking(move || device.settings());
        let settings = settings.await.unwrap().unwrap();
        let session = 1u32.to_le_bytes();
        let values = (settings.iter()).map(|(name, reply)| match name {
            "dev.session" => (name, &session[..]),
            _ => (name, reply),
        });
        Message::Settings {
            route: DeviceRoute::root().to_string(),
            values: settings_values(settings.rpc_registry(), values),
        }
    }

    /// A loss that comes with a word of the link not read yet is a line of
    /// the drop with that word's URL, and the return's line has it too.
    #[test]
    fn a_loss_with_an_unread_link_carries_that_url() {
        let board = Board::new();
        let mut ear = Ear::of(&board);
        let losses = Losses::new(board.clone(), Logbook::new(board));
        let mut linked = None;
        let mut note = |presence, newer: Vec<LinkState>| {
            note_presence(presence, DeviceRoute::root(), newer, &mut linked, &losses)
        };
        let url = "udp://127.0.0.1:1".to_string();
        let alive = twinleaf::device::Presence::Alive { session: None };
        let lost = twinleaf::device::Presence::Lost {
            since: std::time::Instant::now(),
            cause: Some(LostCause::Quiet),
        };
        note(alive, vec![]);
        let shown = note(lost, vec![LinkState { url: url.clone() }]);
        assert_eq!(shown, Presence::Lost);
        note(alive, vec![]);
        let said = ear.heard(&["log"]);
        let said: Vec<_> = (said.iter())
            .map(|line| (&line["loss"]["url"], line["loss"].get("why")))
            .collect();
        assert_eq!(
            said,
            [(&json!(url), Some(&json!("quiet"))), (&json!(url), None)]
        );
    }
}
