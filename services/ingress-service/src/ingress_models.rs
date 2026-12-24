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

/// Incoming job specification within a `BatchSubmitJobs` request.
///
/// ## `job_id` Semantics (Regular vs. Recurring Jobs)
/// - **Regular (one-off) jobs**: External callers **must NOT** choose `job_id`. The public
///   `/v1/jobs/batchSubmit` handler calls `IngressService::submit_public_batch`, which strips
///   any client-supplied `job_id`/`parent_job_id` so the backend always mints a server-side
///   **UUIDv7** (`TaskExecutionEnvelope::mint_job_id`). External callers deduplicate retries via
///   `idempotency_key` only.
/// - **Recurring child jobs**: Only the internal `recurring-engine` supplies `job_id: Some(...)`
///   via the cluster-internal submission path (`/internal/v1/jobs/batchSubmit` or direct
///   `IngressService::submit_batch`), passing a deterministic **UUIDv5** (RFC 9562 SHA-1 hash of
///   `recurring_job_id:next_run_epoch_ms`; see `recurring_engine::cron::deterministic_child_job_id`).
///   Unlike random UUIDv7, UUIDv5 guarantees that concurrent projection pods or stall reconcilers
///   converge on the exact same 128-bit `job_id`—providing 4-layer deduplication across Edge Redis,
///   ScyllaDB `PRIMARY KEY`, Timing Wheel, and Worker Redis even if Edge Redis misses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitJobItem {
    /// Internal-only deterministic `job_id` (UUIDv5) supplied exclusively by `recurring-engine`.
    /// Stripped unconditionally by `IngressService::submit_public_batch` for external requests.
    #[serde(default)]
    pub job_id: Option<String>,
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
    /// Internal-only parent schedule ID supplied by `recurring-engine` for baton-pass projection.
    /// Stripped unconditionally by `IngressService::submit_public_batch` for external requests.
    #[serde(default)]
    pub parent_job_id: Option<String>,
    /// Internal-only data-residency tag (`Us`, `Eu`, `Global`) for hard sovereignty fencing.
    ///
    /// ## Why external clients cannot set this (Option A — Tenant Policy Is Sole Source of Truth)
    /// - **Public API (`/v1/jobs/batchSubmit` → `IngressService::submit_public_batch`)**:
    ///   Stripped unconditionally (`item.data_residency = None`). An untrusted external caller must
    ///   never be allowed to supply `data_residency`, otherwise an EU-regulated tenant could send
    ///   `"data_residency": "Global"` to a US region and bypass its own GDPR fence. Instead, the
    ///   authoritative jurisdiction is always discovered from `IngressService::tenant_policies`
    ///   (synced from Control Plane / verified JWT `home_region` claim at tenant onboarding).
    /// - **Internal callers (`/internal/v1/jobs/batchSubmit` → `IngressService::submit_batch`)**:
    ///   Preserved only for trusted cluster-internal services (e.g., `recurring-engine` propagating
    ///   the parent schedule's residency or internal tests).
    /// - **Enforcement**: Validated against `self.local_region` **before** any Redis, S3, ScyllaDB,
    ///   or Kafka write; mismatches fail closed with `SOVEREIGNTY_VIOLATION` (HTTP `451`).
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
