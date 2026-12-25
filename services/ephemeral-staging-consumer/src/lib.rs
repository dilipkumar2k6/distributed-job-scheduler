//! Core library for the stateless `ephemeral-staging-consumer` microservice.
//!
//! Organizes the Band 2 (`1s < Δt <= 10s`) Kafka staging consumer that drains
//! `jobs.staging.ephemeral` and pushes vectorized shard batches via Envoy Delta-xDS.

/// Stateless Band 2 consumer handler grouping records by shard and pushing via `StageTaskBatch`.
pub mod consumer;

pub use consumer::EphemeralStagingConsumer;
