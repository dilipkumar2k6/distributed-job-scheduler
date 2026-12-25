//! Task execution subsystem for `dispatch-worker`.
//!
//! Combines pluggable invocation adapters, two-tier claim-check payload resolution,
//! and the lease-fenced [`task_executor::TaskExecutor`] lifecycle state machine.

/// Pluggable downstream invocation adapters (HTTP, gRPC, Tenant Queue, Sandbox, Event Topic).
pub mod adapters;
/// Two-tier payload resolver (inline fast path vs. S3/MinIO claim-check with LRU cache).
pub mod claim_check;
/// Expired worker lease reaper recovering stalled/crashed executions back to Kafka (Section 9.7).
pub mod lease_reaper;
/// End-to-end task executor with Redis Lua lease fencing, heartbeats, retries, and DLQ routing.
pub mod task_executor;
