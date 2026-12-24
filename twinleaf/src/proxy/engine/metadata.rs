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

    /// An elapsed deadline that stayed in the schedule would make every wait
    /// return at once, spinning for as long as the device stayed uncovered.
    #[test]
    fn a_device_that_comes_due_stops_asking_the_caller_to_wake() {
        let mut parser = PacketParser::new(false);
        let mut schedule = Schedule::Backoff {
            until: Instant::now() - Duration::from_millis(1),
            delay: RETRY_FIRST,
        };

        assert!(schedule.due(Instant::now()));
        assert!(
            schedule.next_retry().is_none(),
            "an elapsed deadline never wakes the caller again"
        );
        let query = parser
            .take_metadata_queries_for(DeviceRoute::root())
            .pop()
            .expect("the device is still bootstrapping");
        schedule.back_off(&mut parser, query);
        assert!(
            matches!(schedule, Schedule::Backoff { delay, .. } if delay == RETRY_FIRST * 2),
            "coming due keeps the delay the next failure doubles"
        );
    }
}
