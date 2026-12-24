//! Core library for the `dispatch-worker` service.
//!
//! Organizes the non-blocking Kafka dispatch consumer loop, multi-tenant isolation
//! primitives (per-tenant semaphores and circuit breakers), and pluggable task
//! execution pipeline (Redis fencing, claim-check payload resolution, and adapters).

/// Non-blocking Kafka consumer loop with backpressure hysteresis and contiguous offset commits.
pub mod dispatch_loop;
/// Task execution pipeline: Redis lease fencing, claim-check resolution, and invocation adapters.
pub mod execution;
/// Multi-tenant noisy-neighbor isolation: per-tenant concurrency semaphores and circuit breakers.
pub mod isolation;
