//! The [`Schedule`] of a device's `dev.metadata` queries. It decides whether
//! the device may be asked now and when it is asked again after a failure, and
//! it applies the replies.

use crate::data::{MetadataQuery, PacketParser};
use crate::proto::data as wire;
use crate::proto::rpc as wire_rpc;
use crate::proto::DeviceRoute;
use crate::session::rpc::{CallError, RpcErrorPayload};
use crate::session::RawCallResult;
use std::time::Duration;
use tokio::time::Instant;

/// The delay before the first metadata retry, and the most it doubles up to.
pub(super) const RETRY_FIRST: Duration = Duration::from_millis(250);
const RETRY_MAX: Duration = Duration::from_secs(8);

/// When a device is asked for metadata.
#[derive(Default)]
pub(super) enum Schedule {
    /// It may be asked now.
    #[default]
    Open,
    /// The last query failed. The device is asked again once `until` passes.
    Backoff { until: Instant, delay: Duration },
    /// A backed-off device that has come due. It may be asked again, and
    /// `delay` is what the next failure doubles.
    Due { delay: Duration },
    /// The last query had an OK reply. When the next query names the same
    /// selectors in the same metadata generation, the reply filled nothing,
    /// and the device is backed off as a failed query is. `generation` is the
    /// parser's metadata generation after the reply, which a relearn or a
    /// reset moves on. `delay` is the delay the device had when it was asked,
    /// if any, which that backoff doubles.
    Answered {
        selectors: Vec<wire::MetadataSelector>,
        generation: u32,
        delay: Option<Duration>,
    },
    /// The device answered `NotFound`. Its firmware has no `dev.metadata`.
    Unsupported,
}

/// What a finished `dev.metadata` call left behind.
pub(super) enum Completed {
    /// The reply reached the parser, which may now describe more of its device.
    Applied,
    /// The device's firmware has no `dev.metadata`, learned by this call.
    Unsupported,
    /// The call failed, or answered a query already overtaken. The device keeps
    /// whatever schedule it had.
    BackedOff,
}

impl Schedule {
    /// Whether the device may be asked at `now`. Marks a backoff that has
    /// passed as due, and [`next_retry`](Self::next_retry) then skips it.
    pub(super) fn due(&mut self, now: Instant) -> bool {
        match *self {
            Schedule::Backoff { until, delay } if until <= now => {
                *self = Schedule::Due { delay };
                true
            }
            Schedule::Backoff { .. } | Schedule::Unsupported => false,
            Schedule::Open | Schedule::Due { .. } | Schedule::Answered { .. } => true,
        }
    }

    /// Returns the queries that ask the device at `route` for whatever
    /// metadata `parser` still wants. A query that names the selectors an OK
    /// reply just answered, in the generation that reply left, backs the
    /// device off in place of being asked.
    pub(super) fn queries(
        &mut self,
        parser: &mut PacketParser,
        route: DeviceRoute,
    ) -> Vec<MetadataQuery> {
        let mut asked = Vec::new();
        for query in parser.take_metadata_queries_for(route) {
            if let Schedule::Answered {
                selectors,
                generation,
                ..
            } = self
            {
                if *generation == query.generation() && same_selectors(selectors, &query.selectors)
                {
                    self.back_off(parser, query);
                    continue;
                }
                *self = Schedule::Open;
            }
            asked.push(query);
        }
        asked
    }

    /// Applies a finished call to `parser`, or schedules when to ask again.
    pub(super) fn complete(
        &mut self,
        parser: &mut PacketParser,
        query: MetadataQuery,
        result: RawCallResult,
    ) -> Completed {
        let route = query.route;
        match result {
            Ok(reply) => {
                let delay = match self {
                    Schedule::Due { delay } => Some(*delay),
                    _ => None,
                };
                let current = parser.metadata_generation(route) == Some(query.generation());
                let selectors = query.selectors.clone();
                parser.apply_metadata_reply(query, &reply);
                // A reply to a query a relearn or a reset overtook applies
                // nothing and says nothing of the next query.
                if let Some(generation) = parser.metadata_generation(route).filter(|_| current) {
                    *self = Schedule::Answered {
                        selectors,
                        generation,
                        delay,
                    };
                }
                Completed::Applied
            }
            Err(CallError::DeviceError(RpcErrorPayload {
                error: wire_rpc::RpcError::NotFound,
                ..
            })) => self.give_up(parser, query),
            Err(_) => self.back_off(parser, query),
        }
    }

    /// Returns when a device that is backed off is due again.
    pub(super) fn next_retry(&self) -> Option<Instant> {
        match self {
            Schedule::Backoff { until, .. } => Some(*until),
            _ => None,
        }
    }

    /// Holds the device off for a doubling delay, unless a reset or a new
    /// session already overtook its query.
    fn back_off(&mut self, parser: &mut PacketParser, query: MetadataQuery) -> Completed {
        if !parser.fail_metadata_query(query) {
            return Completed::BackedOff;
        }
        let delay = match self {
            Schedule::Open | Schedule::Answered { delay: None, .. } => RETRY_FIRST,
            Schedule::Backoff { delay, .. }
            | Schedule::Due { delay }
            | Schedule::Answered {
                delay: Some(delay), ..
            } => (*delay * 2).min(RETRY_MAX),
            Schedule::Unsupported => return Completed::BackedOff,
        };
        let until = Instant::now() + delay;
        *self = Schedule::Backoff { until, delay };
        Completed::BackedOff
    }

    /// Stops asking a device whose firmware does not implement `dev.metadata`.
    fn give_up(&mut self, parser: &mut PacketParser, query: MetadataQuery) -> Completed {
        let route = query.route;
        if !parser.fail_metadata_query(query) || matches!(self, Schedule::Unsupported) {
            return Completed::BackedOff;
        }
        *self = Schedule::Unsupported;
        log::warn!("{route} has no dev.metadata; its streams cannot be decoded");
        Completed::Unsupported
    }
}

/// Whether two queries name the same selectors, in any order.
fn same_selectors(a: &[wire::MetadataSelector], b: &[wire::MetadataSelector]) -> bool {
    a.len() == b.len() && a.iter().all(|selector| b.contains(selector))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::fixtures::metadata_records;
    use crate::tio::packet::Packet;

    /// A device that declares no protocol, which the simulator does not play, is asked at once in
    /// a new session, though the query names what its last answer held.
    #[test]
    fn what_is_asked_of_a_new_session_does_not_wait() {
        let (mut schedule, mut parser) = (Schedule::default(), PacketParser::new(false));
        let (route, mut reply) = (DeviceRoute::root(), Vec::new());
        for record in metadata_records(1) {
            let mut frame = [0; wire::MAX_METADATA_REPLY_SIZE];
            let len = record.write_reply_frame(&mut frame).unwrap();
            reply.extend(&frame[..len]);
        }
        let query = schedule.queries(&mut parser, route).pop().unwrap();
        schedule.complete(&mut parser, query, Ok(reply));
        assert!(schedule.queries(&mut parser, route).is_empty());
        let restarted = Packet::heartbeat_session(2, route);
        parser.push_packet(&restarted).unwrap();
        assert_eq!(schedule.queries(&mut parser, route).len(), 1);
    }
}
