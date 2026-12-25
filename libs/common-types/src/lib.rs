//! Shared domain types, wire contracts, topic/header constants, retry math,
//! and the Hybrid Logical Clock (HLC) used across all scheduler and worker services.

use chrono::Utc;
use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

/// Canonical Kafka header names used across dispatch-worker & deferred-forwarder.
pub const HEADER_PARTITION_CLASS: &str = "x-partition-class";
/// Target epoch timestamp (ms) after which a deferred message may be re-enqueued.
pub const HEADER_DELIVER_AFTER_MS: &str = "x-deliver-after-ms";
/// Number of times a message has bounced through `.deferred` (guards against infinite loops).
pub const HEADER_DEFER_COUNT: &str = "x-defer-count";
/// Machine-readable reason why a message was deflected to `.deferred`.
pub const HEADER_DEFER_REASON: &str = "x-defer-reason";
/// Deterministic SHA-256 error fingerprint for DLQ grouping and alerting.
pub const HEADER_ERROR_FINGERPRINT: &str = "x-error-fingerprint";
/// Monotonic shard fencing token stamped by the scheduler node at dispatch time.
pub const HEADER_SHARD_FENCING_TOKEN: &str = "x-shard-fencing-token";
/// Kafka topic carrying recurring-job projection events for next-occurrence materialization.
pub const RECURRING_PROJECT_TOPIC: &str = "jobs.recurring.project";
/// Canonical Kafka topic for Band 2 (`1s < Δt <= 10s`) ephemeral staging on `kafka-realtime`.
pub const EPHEMERAL_STAGING_TOPIC: &str = "jobs.staging.ephemeral";
/// Canonical Kafka topic for Band 3/4 buffered ingestion on `kafka-bulk`.
pub const INGRESS_BUFFERED_TOPIC: &str = "jobs.ingress.buffered";

/// Inline payload threshold (2 KB): payloads larger than this use S3/GCS Claim-Check.
pub const INLINE_PAYLOAD_MAX_BYTES: usize = 2048;

/// Ingest path tag stored in `scheduled_jobs.ingest_mode` so the steady-state Loader
/// can skip Band 3 pushed tasks while still reloading them on crash recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IngestMode {
    /// Band 3 near-term job actively pushed to a scheduler node's in-memory timing wheel.
    ActivePush,
    /// Future job loaded lazily from ScyllaDB by the periodic frontier scanner.
    ColdScan,
}

impl IngestMode {
    /// Returns the uppercase CQL column value (`ACTIVE_PUSH` or `COLD_SCAN`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ActivePush => "ACTIVE_PUSH",
            Self::ColdScan => "COLD_SCAN",
        }
    }

    /// Parses a stored CQL `ingest_mode` string, defaulting unknown values to `ColdScan`.
    pub fn from_str_lossy(s: &str) -> Self {
        match s {
            "ACTIVE_PUSH" => Self::ActivePush,
            _ => Self::ColdScan,
        }
    }
}

/// Wire record produced by `ingress-service` onto `jobs.staging.ephemeral` (Band 2,
/// `kafka-realtime`, partitioned by `virtual_shard_id`) and consumed by
/// `services/ephemeral-staging-consumer`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EphemeralStagingMessage {
    pub virtual_shard_id: u32,
    pub is_recurring: bool,
    pub envelope: TaskExecutionEnvelope,
}

/// Wire record produced by `ingress-service` onto `jobs.ingress.buffered` (Bands 3 & 4,
/// `kafka-bulk`, keyed by `tenant_id:job_id`) and consumed by
/// `services/buffered-ingestion-consumer`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BufferedIngressRecord {
    pub virtual_shard_id: u32,
    pub ingest_mode: IngestMode,
    pub is_recurring: bool,
    pub envelope: TaskExecutionEnvelope,
}

/// Priority isolation tier (per-job, never per-tenant).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PriorityTier {
    Tier0,
    Tier1,
    Tier2,
}

/// Hard Data Sovereignty jurisdiction controlling which regional cells may ingest,
/// persist, schedule, execute, or fail over a tenant's jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DataResidency {
    /// Strict US sovereign boundary: `us-east1`, `us-central1`, `us-west1` only.
    Us,
    /// Strict EU sovereign boundary (GDPR): `europe-west1`, `europe-east1` only.
    Eu,
    /// Non-restricted global workload (allowed in any region).
    Global,
}

impl Default for DataResidency {
    fn default() -> Self {
        Self::Global
    }
}

impl DataResidency {
    /// Allowed cloud regions for US-sovereign workloads.
    pub const US_REGIONS: &'static [&'static str] = &["us-east1", "us-central1", "us-west1"];
    /// Allowed cloud regions for EU-sovereign (GDPR) workloads.
    pub const EU_REGIONS: &'static [&'static str] = &["europe-west1", "europe-east1"];

    /// Infers the sovereign jurisdiction of a cloud region identifier.
    pub fn from_region(region: &str) -> Self {
        if region.starts_with("us-") {
            Self::Us
        } else if region.starts_with("europe-") || region.starts_with("eu-") {
            Self::Eu
        } else {
            Self::Global
        }
    }

    /// Returns `true` iff `region` is legally permitted to process data under this residency policy.
    pub fn allows_region(self, region: &str) -> bool {
        match self {
            Self::Global => true,
            Self::Us => Self::US_REGIONS.contains(&region),
            Self::Eu => Self::EU_REGIONS.contains(&region),
        }
    }

    /// Returns the ordered list of sovereign failover regions for this jurisdiction.
    pub fn failover_regions(self) -> &'static [&'static str] {
        match self {
            Self::Us => Self::US_REGIONS,
            Self::Eu => Self::EU_REGIONS,
            Self::Global => Self::US_REGIONS,
        }
    }
}

impl PriorityTier {
    /// Lowercase canonical slug (`tier0`, `tier1`, `tier2`) used in Kafka topics and metrics.
    pub fn as_slug(self) -> &'static str {
        match self {
            Self::Tier0 => "tier0",
            Self::Tier1 => "tier1",
            Self::Tier2 => "tier2",
        }
    }

    /// Primary active Kafka dispatch topic for this priority tier.
    pub fn dispatch_topic(self) -> String {
        format!("jobs.dispatch.{}", self.as_slug())
    }

    /// Backpressure/retry staging topic polled by the deferred-forwarder.
    pub fn deferred_topic(self) -> String {
        format!("jobs.dispatch.{}.deferred", self.as_slug())
    }

    /// Dead-letter queue topic for poison pills and max-retry-exhausted jobs.
    pub fn dlq_topic(self) -> String {
        format!("jobs.dlq.{}", self.as_slug())
    }

    /// Shared Kafka topic receiving append-only job lifecycle state transitions.
    pub fn lifecycle_topic() -> &'static str {
        "jobs.events.lifecycle"
    }

    /// Kafka consumer group ID for active dispatch workers of this tier.
    pub fn consumer_group(self) -> String {
        format!("worker-dispatch-{}", self.as_slug())
    }

    /// Kafka consumer group ID for deferred-forwarder pods of this tier.
    pub fn deferred_consumer_group(self) -> String {
        format!("worker-dispatch-{}-deferred", self.as_slug())
    }

    /// Canonical tier profile defaults from KAFKA_DISPATCH_CONSUMER_DESIGN.md Section 4.1.
    pub fn defaults(self) -> TierProfile {
        match self {
            // Tier 0 (critical): tight poll/drain budgets and smaller batches for ultra-low tail latency.
            Self::Tier0 => TierProfile {
                tier: self,
                max_poll_records: 100,
                fetch_max_bytes: 4 * 1024 * 1024,
                max_poll_interval_ms: 30_000,
                session_timeout_ms: 10_000,
                heartbeat_interval_ms: 3_000,
                poll_timeout_ms: 10,
                max_inflight_per_worker: 500,
                default_max_inflight_per_tenant: 100,
                max_offset_skew: 5_000,
                rebalance_drain_grace_ms: 5_000,
                sigterm_drain_grace_ms: 10_000,
                max_defer_hops: 20,
            },
            // Tier 1 (standard): balanced batching, concurrency, and drain windows for general traffic.
            Self::Tier1 => TierProfile {
                tier: self,
                max_poll_records: 250,
                fetch_max_bytes: 8 * 1024 * 1024,
                max_poll_interval_ms: 60_000,
                session_timeout_ms: 15_000,
                heartbeat_interval_ms: 3_000,
                poll_timeout_ms: 25,
                max_inflight_per_worker: 1_000,
                default_max_inflight_per_tenant: 200,
                max_offset_skew: 5_000,
                rebalance_drain_grace_ms: 5_000,
                sigterm_drain_grace_ms: 15_000,
                max_defer_hops: 20,
            },
            // Tier 2 (bulk): larger fetch batches and higher concurrency tuned for Spot VM workloads.
            Self::Tier2 => TierProfile {
                tier: self,
                max_poll_records: 500,
                fetch_max_bytes: 16 * 1024 * 1024,
                max_poll_interval_ms: 120_000,
                session_timeout_ms: 15_000,
                heartbeat_interval_ms: 3_000,
                poll_timeout_ms: 25,
                max_inflight_per_worker: 1_500,
                default_max_inflight_per_tenant: 300,
                max_offset_skew: 5_000,
                rebalance_drain_grace_ms: 5_000,
                sigterm_drain_grace_ms: 20_000, // Safely inside 30s Spot VM notice (terminationGracePeriodSeconds: 25)
                max_defer_hops: 20,
            },
        }
    }
}

impl fmt::Display for PriorityTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_slug())
    }
}

impl FromStr for PriorityTier {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "0" | "tier0" | "tier_0" | "critical" | "high" => Ok(Self::Tier0),
            "1" | "tier1" | "tier_1" | "standard" => Ok(Self::Tier1),
            "2" | "tier2" | "tier_2" | "bulk" => Ok(Self::Tier2),
            other => Err(format!("unknown priority tier: {other}")),
        }
    }
}

/// Per-tier Kafka consumer, concurrency, offset-skew, and graceful-drain tuning parameters.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct TierProfile {
    pub tier: PriorityTier,
    pub max_poll_records: usize,
    pub fetch_max_bytes: usize,
    pub max_poll_interval_ms: u32,
    pub session_timeout_ms: u32,
    pub heartbeat_interval_ms: u32,
    pub poll_timeout_ms: u64,
    pub max_inflight_per_worker: usize,
    pub default_max_inflight_per_tenant: usize,
    pub max_offset_skew: usize,
    pub rebalance_drain_grace_ms: u64,
    pub sigterm_drain_grace_ms: u64,
    pub max_defer_hops: u32,
}

/// Partition isolation mode governing how backpressure is applied on tenant saturation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PartitionClass {
    /// Interleaved multi-tenant traffic: NEVER paused for a single slow tenant.
    Shared,
    /// Single-tenant partition: paused directly at Kafka broker NVMe on saturation.
    Dedicated,
}

impl Default for PartitionClass {
    fn default() -> Self {
        Self::Shared
    }
}

/// Reason a task was deflected to the `.deferred` topic instead of executing immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeferReason {
    /// Tenant hit its per-worker concurrency semaphore cap on a shared partition.
    SemaphoreSaturated,
    /// Downstream endpoint circuit breaker is currently open.
    CircuitOpen,
    /// Another worker currently holds the Redis execution lease for this job.
    LeaseContention,
    /// Execution failed with a retryable error and is waiting for backoff expiry.
    TransientRetry,
}

impl DeferReason {
    /// Returns the uppercase wire representation stored in `x-defer-reason`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SemaphoreSaturated => "SEMAPHORE_SATURATED",
            Self::CircuitOpen => "CIRCUIT_OPEN",
            Self::LeaseContention => "LEASE_CONTENTION",
            Self::TransientRetry => "TRANSIENT_RETRY",
        }
    }
}

/// Transport/runtime mechanism used by a dispatch worker to invoke a tenant's target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InvocationType {
    HttpWebhook,
    Grpc,
    TenantQueue,
    ServerlessContainer,
    EventTopic,
}

/// Destination endpoint, protocol, authentication, and timeout configuration for a job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionTarget {
    pub invocation_type: InvocationType,
    pub target_endpoint: String,
    #[serde(default = "default_http_method")]
    pub http_method: String,
    #[serde(default)]
    pub grpc_service: Option<String>,
    #[serde(default)]
    pub grpc_method: Option<String>,
    #[serde(default)]
    pub auth_provider: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_heartbeat_cadence_ms")]
    pub heartbeat_cadence_ms: u64,
    #[serde(default)]
    pub event_schema: Option<String>,
}

fn default_http_method() -> String {
    "POST".to_string()
}
fn default_timeout_ms() -> u64 {
    30_000
}
fn default_heartbeat_cadence_ms() -> u64 {
    1_500
}

/// Dual-mode payload representation: inline bytes for small jobs or Claim-Check URI for large payloads.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PayloadDescriptor {
    /// Present for <= 2KB payloads (92% of jobs — zero extra I/O).
    #[serde(default)]
    pub inline_payload: Option<Vec<u8>>,
    /// Present for > 2KB payloads (s3:// or http(s):// regional MinIO/S3/GCS URI).
    #[serde(default)]
    pub claim_check_uri: Option<String>,
    #[serde(default = "default_content_type")]
    pub content_type: String,
}

fn default_content_type() -> String {
    "application/json".to_string()
}

/// Bounded exponential backoff configuration controlling transient failure retries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryPolicy {
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_initial_backoff_ms")]
    pub initial_backoff_ms: u64,
    #[serde(default = "default_max_backoff_ms")]
    pub max_backoff_ms: u64,
    #[serde(default = "default_backoff_multiplier")]
    pub backoff_multiplier: f64,
}

fn default_max_attempts() -> u32 {
    5
}
fn default_initial_backoff_ms() -> u64 {
    1_000
}
fn default_max_backoff_ms() -> u64 {
    30_000
}
fn default_backoff_multiplier() -> f64 {
    2.0
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: default_max_attempts(),
            initial_backoff_ms: default_initial_backoff_ms(),
            max_backoff_ms: default_max_backoff_ms(),
            backoff_multiplier: default_backoff_multiplier(),
        }
    }
}

impl RetryPolicy {
    /// Exponential backoff with full jitter:
    /// t_retry = min(t_max, t_base * multiplier^retry_count) * Uniform(0.5, 1.5),
    /// honoring an explicit Retry-After header when larger.
    pub fn next_backoff_ms(&self, retry_count: u32, retry_after_ms: Option<u64>) -> u64 {
        let mut rng = rand::thread_rng();
        self.next_backoff_ms_with_jitter(retry_count, retry_after_ms, rng.gen_range(0.5..=1.5))
    }

    /// Deterministic variant for unit testing.
    pub fn next_backoff_ms_with_jitter(
        &self,
        retry_count: u32,
        retry_after_ms: Option<u64>,
        jitter_factor: f64,
    ) -> u64 {
        // Cap exponent at 20 to prevent f64 overflow / infinity on extreme retry counts.
        let exp = self
            .backoff_multiplier
            .powi(retry_count.min(20) as i32);
        let raw = ((self.initial_backoff_ms as f64) * exp).min(self.max_backoff_ms as f64);
        // Clamp to >= 1ms so callers never schedule a zero-delay hot retry loop.
        let jittered = (raw * jitter_factor).round().max(1.0) as u64;
        // Respect downstream 429/503 Retry-After hints whenever they exceed our computed backoff.
        match retry_after_ms {
            Some(ra) if ra > jittered => ra,
            _ => jittered,
        }
    }
}

/// Self-contained dispatch payload serialized onto Kafka and ScyllaDB for a scheduled job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskExecutionEnvelope {
    pub job_id: String,
    pub tenant_id: String,
    pub idempotency_key: String,
    pub priority_tier: PriorityTier,
    pub scheduled_epoch_ms: i64,
    #[serde(default)]
    pub deadline_epoch_ms: Option<i64>,
    #[serde(default)]
    pub retry_count: u32,
    pub execution_target: ExecutionTarget,
    #[serde(default)]
    pub payload_descriptor: PayloadDescriptor,
    #[serde(default)]
    pub retry_policy: RetryPolicy,
    #[serde(default)]
    pub traceparent: Option<String>,
    #[serde(default)]
    pub tracestate: Option<String>,
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default)]
    pub data_residency: DataResidency,
}

impl TaskExecutionEnvelope {
    /// Mints a time-ordered UUIDv7 job identifier (`job_<uuidv7>`) for locality in LSM/B-tree indexes.
    /// Mints a k-sortable UUIDv7 job ID (`job_<uuidv7>`) backed by the OS CSPRNG (`getrandom()`).
    ///
    /// Note: Never replace `Uuid::now_v7()` with a non-cryptographic or fixed-seed PRNG; its 74 bits
    /// of per-millisecond CSPRNG entropy keep regional collision probability below ~1 in 1.2M years
    /// at 1M jobs/sec, and all Redis/ScyllaDB/S3 keys are further tenant-namespaced for defense-in-depth.
    pub fn mint_job_id() -> String {
        format!("job_{}", Uuid::now_v7())
    }

    /// Mints a deterministic RFC 9562 **UUIDv5** child `job_id` from `(parent_job_id, scheduled_epoch_ms)`
    /// for recurring schedules. Guarantees that concurrent projection pods or 30s stall-reconciler
    /// retries converge on the exact same `job_id` across Edge Redis, ScyllaDB `PRIMARY KEY`,
    /// Timing Wheel, and Worker Redis even if Edge Redis TTL expires.
    pub fn mint_recurring_job_id(parent_job_id: &str, scheduled_epoch_ms: i64) -> String {
        let name = format!("{parent_job_id}:{scheduled_epoch_ms}");
        format!(
            "job_rec_{}",
            Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes())
        )
    }

    /// Returns `true` if the job carries a hard deadline and `now_ms` has passed it.
    pub fn is_past_deadline(&self, now_ms: i64) -> bool {
        self.deadline_epoch_ms.map(|d| now_ms > d).unwrap_or(false)
    }
}

/// Canonical state machine values emitted to `jobs.events.lifecycle`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobLifecycleState {
    Submitted,
    Staged,
    Dispatched,
    Executing,
    Completed,
    Retrying,
    Failed,
    DeadLettered,
    Cancelled,
    Replayed,
}

/// Immutable audit event emitted on every job state transition for observability and status queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LifecycleEvent {
    pub event_id: String,
    pub job_id: String,
    pub tenant_id: String,
    pub idempotency_key: String,
    pub priority_tier: PriorityTier,
    pub state: JobLifecycleState,
    pub event_epoch_ms: i64,
    pub worker_id: String,
    pub fencing_token: u64,
    pub attempt: u32,
    #[serde(default)]
    pub error_fingerprint: Option<String>,
    #[serde(default)]
    pub error_message: Option<String>,
    pub availability_zone: String,
}

impl LifecycleEvent {
    /// Constructs a timestamped lifecycle event with a fresh UUIDv7 `event_id` from an envelope.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        env: &TaskExecutionEnvelope,
        state: JobLifecycleState,
        worker_id: impl Into<String>,
        fencing_token: u64,
        availability_zone: impl Into<String>,
        error_fingerprint: Option<String>,
        error_message: Option<String>,
    ) -> Self {
        Self {
            event_id: Uuid::now_v7().to_string(),
            job_id: env.job_id.clone(),
            tenant_id: env.tenant_id.clone(),
            idempotency_key: env.idempotency_key.clone(),
            priority_tier: env.priority_tier,
            state,
            event_epoch_ms: Utc::now().timestamp_millis(),
            worker_id: worker_id.into(),
            fencing_token,
            attempt: env.retry_count + 1,
            error_fingerprint,
            error_message,
            availability_zone: availability_zone.into(),
        }
    }
}

/// Deterministic error fingerprint hash (SHA-256 prefix) for DLQ grouping & alerting.
pub fn compute_error_fingerprint(category: &str, detail: &str) -> String {
    // Hash `category:detail` with SHA-256 and keep a 12-hex-char prefix for stable DLQ grouping.
    let mut hasher = Sha256::new();
    hasher.update(category.as_bytes());
    hasher.update(b":");
    hasher.update(detail.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("{}:{}", category, &digest[..12])
}

/// Returns current UTC wall-clock time in milliseconds since the Unix epoch.
pub fn now_epoch_ms() -> i64 {
    Utc::now().timestamp_millis()
}

/// Hybrid Logical Clock (Section 12.4) guaranteeing strictly monotonic causal timestamps
/// `(physical_ms, logical)` even when wall clocks experience NTP backward jumps or cross-AZ skew.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct HlcTimestamp {
    pub physical_ms: i64,
    pub logical: u32,
}

/// Thread-safe Hybrid Logical Clock generator with bounded forward-drift protection.
#[derive(Debug)]
pub struct HybridLogicalClock {
    last: parking_lot::Mutex<HlcTimestamp>,
    max_skew_ms: i64,
}

impl HybridLogicalClock {
    /// Initializes an HLC anchored at `initial_ms` with a maximum tolerated remote forward skew.
    pub fn new(initial_ms: i64, max_skew_ms: i64) -> Self {
        Self {
            last: parking_lot::Mutex::new(HlcTimestamp {
                physical_ms: initial_ms,
                logical: 0,
            }),
            max_skew_ms: max_skew_ms.max(1),
        }
    }

    /// Generates a strictly greater HLC timestamp for a local event.
    pub fn tick(&self, wall_ms: i64) -> HlcTimestamp {
        let mut last = self.last.lock();
        if wall_ms > last.physical_ms {
            // Wall clock advanced: snap physical component forward and reset logical counter.
            last.physical_ms = wall_ms;
            last.logical = 0;
        } else {
            // Wall clock stalled or jumped backward (NTP step): preserve monotonicity via logical++.
            last.logical += 1;
        }
        *last
    }

    /// Merges a remote HLC timestamp, rejecting excessive forward clock drift (`> max_skew_ms`).
    pub fn update(&self, wall_ms: i64, remote: HlcTimestamp) -> Result<HlcTimestamp, String> {
        // Reject messages from peers whose clock is too far in the future so a single
        // misconfigured host cannot poison the entire cluster's physical_ms forward.
        if remote.physical_ms - wall_ms > self.max_skew_ms {
            return Err(format!(
                "clock skew exceeded bound: remote={}ms wall={}ms max_skew={}ms",
                remote.physical_ms, wall_ms, self.max_skew_ms
            ));
        }
        let mut last = self.last.lock();
        let max_phys = wall_ms.max(last.physical_ms).max(remote.physical_ms);
        // Advance the logical tie-breaker strictly past whichever timestamp(s) tied at max_phys
        // so the resulting HLC is strictly greater than both `last` and `remote`.
        let logical = if max_phys == last.physical_ms && max_phys == remote.physical_ms {
            last.logical.max(remote.logical) + 1
        } else if max_phys == last.physical_ms {
            last.logical + 1
        } else if max_phys == remote.physical_ms {
            remote.logical + 1
        } else {
            0
        };
        *last = HlcTimestamp {
            physical_ms: max_phys,
            logical,
        };
        Ok(*last)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tier_topics_and_profiles_match_spec() {
        assert_eq!(PriorityTier::Tier0.dispatch_topic(), "jobs.dispatch.tier0");
        assert_eq!(
            PriorityTier::Tier0.deferred_topic(),
            "jobs.dispatch.tier0.deferred"
        );
        assert_eq!(PriorityTier::Tier1.dlq_topic(), "jobs.dlq.tier1");
        let t0 = PriorityTier::Tier0.defaults();
        assert_eq!(t0.max_poll_records, 100);
        assert_eq!(t0.max_inflight_per_worker, 500);
        assert_eq!(t0.default_max_inflight_per_tenant, 100); // 20% hard cap
        let t2 = PriorityTier::Tier2.defaults();
        assert_eq!(t2.max_poll_records, 500);
        assert_eq!(t2.sigterm_drain_grace_ms, 20_000);
    }

    #[test]
    fn retry_backoff_respects_cap_and_retry_after() {
        let p = RetryPolicy {
            max_attempts: 5,
            initial_backoff_ms: 1_000,
            max_backoff_ms: 10_000,
            backoff_multiplier: 2.0,
        };
        assert_eq!(p.next_backoff_ms_with_jitter(0, None, 1.0), 1_000);
        assert_eq!(p.next_backoff_ms_with_jitter(2, None, 1.5), 6_000);
        assert_eq!(p.next_backoff_ms_with_jitter(10, None, 1.0), 10_000);
        assert_eq!(p.next_backoff_ms_with_jitter(0, Some(7_500), 1.0), 7_500);
    }
}
