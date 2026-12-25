//! Core library for the stateless `buffered-ingestion-consumer` microservice.
//!
//! Organizes the Band 3 (`ACTIVE_PUSH`) & Band 4 (`COLD_SCAN`) Kafka ingestion consumer
//! that drains `jobs.ingress.buffered` into ScyllaDB and stages Band 3 via Envoy Delta-xDS.

/// Stateless Band 3/4 consumer handler persisting to ScyllaDB and pushing Band 3 via `StageTaskBatch`.
pub mod consumer;

pub use consumer::{BufferedIngestionConsumer, BufferedIngestionReport};
