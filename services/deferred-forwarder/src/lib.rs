//! Core library for the stateless `deferred-forwarder` service.
//!
//! Organizes the pure delay/loop-breaker decision engine and the async Kafka/DLQ
//! forwarding pipeline for matured `jobs.dispatch.<tier>.deferred` records.

/// Pure deterministic maturity, hop-count loop-breaker, and header parsing logic.
pub mod decision;
/// Async forwarding pipeline: re-enqueues matured records to active dispatch or routes to DLQ.
pub mod forwarder;

pub use decision::{evaluate_deferred_record, parse_defer_headers, ForwardDecision};
pub use forwarder::forward_or_dlq;
