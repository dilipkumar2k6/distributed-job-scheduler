//! Pure deterministic decision engine for the stateless `deferred-forwarder` (Section 5.2).
//!
//! Evaluates maturity timestamps (`x-deliver-after-ms`), hop-count loop breakers
//! (`x-defer-count >= max_defer_hops`), and hard job deadlines without performing any I/O.

use common_types::{HEADER_DEFER_COUNT, HEADER_DELIVER_AFTER_MS};
use std::collections::HashMap;

/// Routing decision emitted by [`evaluate_deferred_record`] for a deferred Kafka record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardDecision {
    /// Wait `sleep_ms` (capped at 250ms) via local partition pause before forwarding.
    WaitMs(u64),
    /// Re-enqueue back to active `jobs.dispatch.<tier>`.
    ReEnqueueActive,
    /// Break cycle deterministically -> route to `jobs.dlq.<tier>`.
    RouteToDlq,
}

/// Pure, deterministic decision engine for the stateless Delay-Forwarder (Section 5.2).
pub fn evaluate_deferred_record(
    now_ms: i64,
    deliver_after_ms: i64,
    defer_count: u32,
    max_defer_hops: u32,
    deadline_epoch_ms: Option<i64>,
) -> ForwardDecision {
    // 1. Hop-count loop breaker: prevents saturated tenants or broken endpoints from
    //    ping-ponging indefinitely between active and `.deferred` topics.
    if defer_count >= max_defer_hops {
        return ForwardDecision::RouteToDlq;
    }
    // 2. Hard deadline enforcement: expired tasks are dead-lettered immediately instead of
    //    wasting downstream capacity.
    if let Some(deadline) = deadline_epoch_ms {
        if now_ms > deadline {
            return ForwardDecision::RouteToDlq;
        }
    }
    // 3. Not yet mature: cap each local pause at 250ms so the Kafka consumer loop stays
    //    responsive to heartbeats, rebalances, and SIGTERM.
    if now_ms < deliver_after_ms {
        let delta = (deliver_after_ms - now_ms) as u64;
        return ForwardDecision::WaitMs(delta.min(250));
    }
    // 4. Record has matured and is within hop/deadline bounds: re-enqueue to active dispatch.
    ForwardDecision::ReEnqueueActive
}

/// Extracts `(deliver_after_ms, defer_count)` from stringified Kafka headers, defaulting to `0`.
pub fn parse_defer_headers(headers: &HashMap<String, String>) -> (i64, u32) {
    let deliver_after = headers
        .get(HEADER_DELIVER_AFTER_MS)
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    let defer_count = headers
        .get(HEADER_DEFER_COUNT)
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(0);
    (deliver_after, defer_count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_re_enqueues_or_breaks_cycle_deterministically() {
        assert_eq!(
            evaluate_deferred_record(1000, 1500, 1, 20, None),
            ForwardDecision::WaitMs(250) // capped at 250ms to keep heartbeats alive
        );
        assert_eq!(
            evaluate_deferred_record(2000, 1500, 3, 20, None),
            ForwardDecision::ReEnqueueActive
        );
        assert_eq!(
            evaluate_deferred_record(2000, 1500, 20, 20, None),
            ForwardDecision::RouteToDlq
        );
        assert_eq!(
            evaluate_deferred_record(5000, 1500, 2, 20, Some(4000)),
            ForwardDecision::RouteToDlq
        );
    }
}
