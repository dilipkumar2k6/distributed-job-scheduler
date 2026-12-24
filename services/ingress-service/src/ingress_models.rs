//! Domain types, request/response DTOs, tenant quota policies, and 4-band temporal horizon
//! classification for the Ingress Service.

use common_types::{DataResidency, ExecutionTarget, PriorityTier, RetryPolicy};
use serde::{Deserialize, Serialize};

/// 4-Band Temporal Horizon classification for incoming jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HorizonBand {
    /// `<= 1s`: Fast-path direct to Kafka `jobs.dispatch.<tier>` (complete ScyllaDB bypass).
    Band1Immediate,
    /// `1s < Δt <= 10s`: Complete ScyllaDB bypass — Kafka `jobs.staging.ephemeral` + Scheduler Node RAM.
    Band2NearFuture,
    /// `10s < Δt <= 30m`: ScyllaDB `ACTIVE_PUSH` + push to Scheduler Node RAM Timing Wheel.
    Band3ShortFuture,
    /// `> 30m`: ScyllaDB `COLD_SCAN` only (picked up at `T - 30m` by the Band 4 Frontier Loader).
    Band4FarFuture,
}

impl HorizonBand {
    /// Classifies a target execution timestamp into one of four temporal bands relative to `now_ms`
    /// (canonical Section 6 thresholds):
    /// - `<= 1s` (`1_000ms`): Band 1 — bypasses ScyllaDB & timing wheels entirely (direct to dispatch topic).
    /// - `1s..10s` (`10_000ms`): Band 2 — bypasses ScyllaDB (durable on `jobs.staging.ephemeral` + RAM wheel).
    /// - `10s..30m` (`1_800_000ms`): Band 3 — persisted in ScyllaDB (`ACTIVE_PUSH`) + pushed to RAM wheel.
    /// - `> 30m`: Band 4 — stored cold in ScyllaDB (`COLD_SCAN`) only until `T - 30m`.
    pub fn classify(scheduled_epoch_ms: i64, now_ms: i64) -> Self {
        // Partition execution lead time (delta) into Bands 1 (<=1s), 2 (<=10s), 3 (<=30m), or 4 (>30m).
        let delta = scheduled_epoch_ms - now_ms;
        if delta <= 1_000 {
            Self::Band1Immediate
        } else if delta <= 10_000 {
            Self::Band2NearFuture
        } else if delta <= 1_800_000 {
            Self::Band3ShortFuture
        } else {
            Self::Band4FarFuture
        }
    }
}

/// Per-tenant ingress quota, priority clamping, and hard data residency policy.
#[derive(Debug, Clone)]
pub struct TenantQuotaPolicy {
    pub max_allowed_tier: PriorityTier,
    pub max_batch_size: usize,
    pub data_residency: DataResidency,
}

impl Default for TenantQuotaPolicy {
    fn default() -> Self {
        Self {
            max_allowed_tier: PriorityTier::Tier0,
            max_batch_size: 1_000,
            data_residency: DataResidency::Global,
        }
    }
}

/// Incoming job specification within a `BatchSubmitJobs` request (`POST /v1/jobs/batchSubmit`).
///
/// ## Unified Server-Side `job_id` Generation
/// **No caller — external or internal — ever supplies `job_id`.** All callers deduplicate retries
/// via `idempotency_key` against Edge Redis (`SET NX`), and `ingress-service` always owns `job_id`
/// minting:
/// - **Regular (one-off) jobs**: `ingress-service` mints a time-ordered **UUIDv7**
///   (`TaskExecutionEnvelope::mint_job_id`).
/// - **Recurring child jobs (`is_recurring == true` with `parent_job_id`)**: `ingress-service`
///   deterministically derives **UUIDv5** (`TaskExecutionEnvelope::mint_recurring_job_id`) from
///   `(parent_job_id, scheduled_epoch_ms)` so long-horizon reconciler retries (e.g., 30 days later
///   after Edge Redis TTL expiry) still collapse onto the exact same ScyllaDB `PRIMARY KEY`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitJobItem {
    pub tenant_id: String,
    pub idempotency_key: String,
    pub requested_tier: PriorityTier,
    pub scheduled_epoch_ms: i64,
    #[serde(default)]
    pub deadline_epoch_ms: Option<i64>,
    pub execution_target: ExecutionTarget,
    #[serde(default)]
    pub payload_bytes: Vec<u8>,
    #[serde(default)]
    pub retry_policy: RetryPolicy,
    #[serde(default)]
    pub is_recurring: bool,
    /// Optional parent schedule ID supplied by `recurring-engine` for baton-pass lineage
    /// and deterministic server-side UUIDv5 `job_id` derivation.
    #[serde(default)]
    pub parent_job_id: Option<String>,
    /// Internal-only data-residency tag (`Us`, `Eu`, `Global`) for hard sovereignty fencing.
    ///
    /// - **HTTP API (`POST /v1/jobs/batchSubmit`)**: Stripped unconditionally (`data_residency = None`)
    ///   so `IngressService::tenant_policies` remains the sole authoritative source of truth.
    /// - **In-process tests**: May set `Some(...)` directly when calling `IngressService::submit_batch`.
    #[serde(default)]
    pub data_residency: Option<DataResidency>,
}

/// Per-item outcome returned by `IngressService::submit_batch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitJobResult {
    pub job_id: String,
    pub virtual_shard_id: u32,
    pub assigned_tier: PriorityTier,
    pub clamped: bool,
    pub band: HorizonBand,
    pub deduplicated: bool,
    pub claim_check_uri: Option<String>,
}

/// Per-phase execution report returned by `IngressService::cancel_job`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelJobResult {
    pub job_id: String,
    pub tenant_id: String,
    pub phase1_redis_tombstoned: bool,
    pub phase2_scylla_cancelled: bool,
    pub phase2_wheel_evicted: bool,
    pub phase3_lifecycle_emitted: bool,
}
