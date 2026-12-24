//! Ingress Service library root (`src/lib.rs` is Cargo's standard library crate entrypoint):
//! 4-band temporal job routing, data sovereignty enforcement, atomic edge idempotency,
//! S3/MinIO payload offloading, and 4-phase distributed cancellation.

pub mod batch_submit_client;
pub mod batch_submit_jobs;
pub mod batch_submit_jobs_rpc;
pub mod cancel_job;
pub mod cancel_job_rpc;
pub mod in_memory_test_claim_check_store;
pub mod in_memory_test_scheduler_node_router;
pub mod ingress_models;
pub mod ingress_service;
pub mod internal_batch_submit_jobs_rpc;
pub mod payload_offload_store;
pub mod scheduler_node_router;

/// Backwards-compatible re-export module for callers importing `ingress_service::ingress::*`.
pub mod ingress {
    pub use crate::in_memory_test_claim_check_store::*;
    pub use crate::in_memory_test_scheduler_node_router::*;
    pub use crate::ingress_models::*;
    pub use crate::ingress_service::*;
    pub use crate::scheduler_node_router::*;
}
