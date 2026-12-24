//! Multi-tenant noisy-neighbor isolation primitives for `dispatch-worker`.
//!
//! Ensures a single failing or high-volume tenant cannot exhaust pod concurrency or
//! starve healthy peers sharing the same Kafka partitions.

/// Per-tenant 30-second sliding-window circuit breaker (`Closed` / `Open` / `HalfOpen`).
pub mod circuit_breaker;
/// Lock-free nested global and per-tenant concurrency semaphore with RAII permit release.
pub mod tenant_semaphore;
