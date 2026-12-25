//! Regional Redis Cluster & Standalone clients for the two scheduler Redis tiers:
//! - `scheduler-idemp-redis` ([`LeaseStore`]): atomic Lua execution leases, monotonic fencing tokens,
//!   terminal idempotency keys, and cancellation tombstones.
//! - `scheduler-edge-redis` ([`EdgeStore`]): ingress deduplication and 10s Read-After-Write (RAW) cache.
//!
//! For unit and E2E tests, see [`crate::in_memory_test_edge_store`] and [`crate::in_memory_test_lease_store`].

pub mod in_memory_test_edge_store;
pub mod in_memory_test_lease_store;

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use redis::aio::ConnectionManager;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use redis::Script;

/// Atomic single-slot Lua script (co-located via `{tenant_id:job_id}` Redis Cluster hash tag):
/// Mints a strictly monotonic per-job fencing token (`INCR fence:{tenant_id:job_id}`) and
/// acquires `lease:{tenant_id:job_id}`.
pub const LUA_ACQUIRE_LEASE: &str = r#"
if redis.call("EXISTS", KEYS[1]) == 1 then
  return {0, 0}
end
local token = redis.call("INCR", KEYS[2])
redis.call("EXPIRE", KEYS[2], 86400)
redis.call("SET", KEYS[1], ARGV[1] .. ":" .. tostring(token), "PX", ARGV[2])
return {1, token}
"#;

/// 1.5s CAS heartbeat renewal script: returns 1 if renewed, 0 if lease lost (triggers zombie cancel).
pub const LUA_RENEW_LEASE: &str = r#"
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
else
  return 0
end
"#;

/// CAS lease release script used on graceful SIGTERM/rebalance drain or zombie-safe finalization.
pub const LUA_RELEASE_LEASE: &str = r#"
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
"#;

/// Outcome of a worker's pre-flight barrier + atomic lease acquisition in `scheduler-idemp-redis`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreflightOutcome {
    /// Lease acquired with a strictly monotonic per-job fencing token.
    Acquired { fencing_token: u64 },
    /// Job has an active cancellation tombstone (`cancelled:{job_id}`); drop without executing.
    SkipCancelled,
    /// Job already completed under this `job_id` or `idempotency_key`; drop as duplicate.
    SkipDuplicate,
    /// Another live worker currently holds `lease:{job_id}`; defer rather than double-executing.
    LeaseContention,
}

/// Outcome of a worker's zombie-safe CAS terminal finalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalizeOutcome {
    /// Lease ownership verified, lease released, and terminal idempotency keys persisted.
    Committed,
    /// Worker lost its lease (expired or superseded by a higher fencing token); abort commit.
    FencingRejected,
}

/// Read-only outcome for Scheduler Node crash-recovery Vulnerability Window pre-filtering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryPrefilterStatus {
    /// Safe to load into the timing wheel or dispatch as overdue.
    Clear,
    /// Job was explicitly cancelled (`cancelled:{job_id}` exists).
    Cancelled,
    /// A worker is actively executing this job (`lease:{job_id}` exists).
    ActiveLease,
    /// Job already reached terminal state (`job:term:` or `idemp:` exists).
    Terminal,
}

/// Trait abstracting `scheduler-idemp-redis` so unit tests run identically against `InMemoryTestLeaseStore`.
#[async_trait]
pub trait LeaseStore: Send + Sync {
    /// Health-check connectivity to `scheduler-idemp-redis`.
    async fn ping(&self) -> Result<()>;

    /// Runs the 1-RTT pre-flight check (cancelled / duplicate) and, if clear, atomically
    /// mints a monotonic fencing token and acquires `lease:{job_id}` via [`LUA_ACQUIRE_LEASE`].
    async fn preflight_and_acquire(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
        worker_id: &str,
        lease_ttl_ms: u64,
    ) -> Result<PreflightOutcome>;

    /// Compare-and-swap lease TTL renewal; returns `false` if this worker lost ownership (zombie).
    async fn renew_lease_cas(
        &self,
        tenant_id: &str,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
        lease_ttl_ms: u64,
    ) -> Result<bool>;

    /// Atomically verifies lease ownership, releases the lease, and writes terminal idempotency keys.
    #[allow(clippy::too_many_arguments)]
    async fn finalize_terminal_cas(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
        worker_id: &str,
        fencing_token: u64,
        terminal_status: &str,
        retention_ttl_secs: u64,
    ) -> Result<FinalizeOutcome>;

    /// Compare-and-swap lease release used on graceful drain or retryable failure.
    async fn release_lease_cas(
        &self,
        tenant_id: &str,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
    ) -> Result<bool>;

    /// Non-mutating 1-RTT pipelined check used by Scheduler Node crash recovery
    /// to drop already-completed, active-lease, or cancelled jobs in the vulnerability window.
    async fn check_recovery_prefilter(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
    ) -> Result<RecoveryPrefilterStatus>;

    /// Single-RTT lookup for `GetJobStatus` Tier 1 (`scheduler-idemp-redis`):
    /// returns `"CANCELLED"`, terminal status (`"COMPLETED"` / `"DEAD_LETTERED"` / `"FAILED"`),
    /// `"EXECUTING"` (active worker lease), or `None` if absent.
    async fn get_job_live_status(&self, tenant_id: &str, job_id: &str) -> Result<Option<String>>;

    /// Phase 1 Cancellation Tombstone: writes `cancelled:{tenant_id:job_id}` with TTL (24h default)
    /// into `scheduler-idemp-redis` so any in-flight or redelivered job is dropped before execution.
    async fn set_cancelled_tombstone(
        &self,
        tenant_id: &str,
        job_id: &str,
        ttl_secs: u64,
    ) -> Result<()>;
}

/// Trait abstracting `scheduler-edge-redis` (Edge Idempotency Deduplication + 10s RAW Cache)
/// shared across all `ingress-service` pods in a region.
#[async_trait]
pub trait EdgeStore: Send + Sync {
    /// Atomically claims `edge:idemp:{tenant_id}:{idempotency_key}` -> `candidate_job_id` with TTL.
    /// Returns `(job_id, deduplicated)`:
    /// - `(candidate_job_id, false)` if newly claimed
    /// - `(existing_job_id, true)` if already submitted within the TTL window
    async fn claim_or_get_idempotency(
        &self,
        tenant_id: &str,
        idempotency_key: &str,
        candidate_job_id: &str,
        ttl_secs: u64,
    ) -> Result<(String, bool)>;

    /// Writes the 10s Edge Read-After-Write (RAW) status barrier `job:raw:{tenant_id}:{job_id}`.
    async fn put_raw_status(
        &self,
        tenant_id: &str,
        job_id: &str,
        status_json: &str,
        ttl_secs: u64,
    ) -> Result<()>;

    /// Reads the 10s Edge Read-After-Write (RAW) status barrier.
    async fn get_raw_status(&self, tenant_id: &str, job_id: &str) -> Result<Option<String>>;
}

/// Builds the edge idempotency key; `{tenant_id}` hash tag co-locates tenant keys on one cluster slot.
pub fn edge_idemp_key(tenant_id: &str, idempotency_key: &str) -> String {
    format!("edge:idemp:{{{tenant_id}}}:{idempotency_key}")
}

/// Builds the 10s edge Read-After-Write status key, co-located per `{tenant_id}`.
pub fn edge_raw_key(tenant_id: &str, job_id: &str) -> String {
    format!("job:raw:{{{tenant_id}}}:{job_id}")
}

// Atomic check-and-set Lua script: prevents TOCTOU race where two concurrent ingress
// retries both observe a cache miss and mint two distinct job_ids for one idempotency_key.
const LUA_EDGE_CLAIM_IDEMP: &str = r#"
local existing = redis.call("GET", KEYS[1])
if existing then
  return {1, existing}
end
redis.call("SET", KEYS[1], ARGV[1], "EX", tonumber(ARGV[2]))
return {0, ARGV[1]}
"#;

/// Builds the active execution lease key: `lease:{<tenant_id>:<job_id>}`.
///
/// Defense-in-depth tenant namespacing:
/// 1. Including `tenant_id` guarantees that even a theoretical UUIDv7 collision (e.g., from a
///    broken/cloned VM RNG) or a buggy internal caller can NEVER leak leases, fencing tokens,
///    or cancellation tombstones across tenants.
/// 2. Wrapping `{tenant_id:job_id}` as the Redis Cluster hash tag keeps [`lease_key`] and
///    [`fence_key`] co-located on the exact same hash slot (preventing `CROSSSLOT` errors in
///    [`LUA_ACQUIRE_LEASE`]) while still spreading a whale tenant's jobs evenly across all
///    16,384 Redis Cluster slots.
pub fn lease_key(tenant_id: &str, job_id: &str) -> String {
    format!("lease:{{{tenant_id}:{job_id}}}")
}

/// Builds the monotonic fencing counter key (`fence:{<tenant_id>:<job_id>}`),
/// hash-tag co-located with [`lease_key`] and isolated per tenant.
pub fn fence_key(tenant_id: &str, job_id: &str) -> String {
    format!("fence:{{{tenant_id}:{job_id}}}")
}

/// Builds the Phase-1 cancellation tombstone key (`cancelled:{<tenant_id>:<job_id>}`),
/// checked during worker pre-flight and crash recovery and isolated per tenant.
pub fn cancelled_key(tenant_id: &str, job_id: &str) -> String {
    format!("cancelled:{{{tenant_id}:{job_id}}}")
}

/// Builds the terminal idempotency deduplication key (`idemp:<tenant>:<key>`).
pub fn idemp_key(tenant_id: &str, idempotency_key: &str) -> String {
    format!("idemp:{tenant_id}:{idempotency_key}")
}

/// Builds the per-job terminal state barrier key (`job:term:<tenant>:<job_id>`).
pub fn job_term_key(tenant_id: &str, job_id: &str) -> String {
    format!("job:term:{{{tenant_id}:{job_id}}}")
}

/// Extracts the Redis Cluster hash tag (`{...}`) from a key, if present.
pub fn extract_hash_tag(key: &str) -> Option<&str> {
    // Per Redis Cluster spec, the hash tag is the first non-empty `{...}` substring.
    let start = key.find('{')?;
    let rest = &key[start + 1..];
    let end = rest.find('}')?;
    if end == 0 {
        None
    } else {
        Some(&rest[..end])
    }
}

/// Parses a comma-separated list of Redis seed URLs (e.g., 3-AZ Redis Cluster headless seeds).
pub fn parse_redis_nodes(redis_urls: &str) -> Vec<String> {
    redis_urls
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

#[derive(Clone)]
enum RedisBackend {
    /// Production 3-AZ Redis Cluster mode (3+ primaries + cross-AZ replicas, automatic `MOVED` slot refresh).
    Cluster(ClusterConnection),
    /// Single-node standalone fallback for lightweight local dev.
    Standalone(ConnectionManager),
}

/// Production Redis client for `scheduler-idemp-redis`.
/// Automatically runs in Redis Cluster mode when given multiple comma-separated seed URLs
/// (or a `redis-cluster://` URI), supporting `< 1s` primary failover and `MOVED` redirections.
#[derive(Clone)]
pub struct RedisLeaseStore {
    backend: RedisBackend,
}

impl RedisLeaseStore {
    /// Connects to either a multi-AZ Redis Cluster (when given multiple seed URLs or
    /// `redis-cluster://`) or a single-node Standalone Redis instance.
    pub async fn connect(redis_urls: &str) -> Result<Self> {
        let raw_nodes = parse_redis_nodes(redis_urls);
        if raw_nodes.is_empty() {
            return Err(anyhow!("REDIS_URL must contain at least one Redis node URL"));
        }

        // Normalize custom `redis-cluster://` scheme back to `redis://` for `redis-rs`
        // while remembering that Cluster mode was explicitly requested.
        let explicit_cluster = raw_nodes
            .iter()
            .any(|u| u.starts_with("redis-cluster://") || u.starts_with("rediss-cluster://"));
        let normalized: Vec<String> = raw_nodes
            .into_iter()
            .map(|u| {
                if let Some(rest) = u.strip_prefix("redis-cluster://") {
                    format!("redis://{rest}")
                } else if let Some(rest) = u.strip_prefix("rediss-cluster://") {
                    format!("rediss://{rest}")
                } else {
                    u
                }
            })
            .collect();

        // Auto-select Cluster mode when multiple seed nodes or an explicit cluster URI are given.
        if normalized.len() > 1 || explicit_cluster {
            Self::connect_cluster(normalized).await
        } else {
            // Fall back to a single-node auto-reconnecting ConnectionManager for local dev.
            let client = redis::Client::open(normalized[0].as_str())?;
            let conn = ConnectionManager::new(client).await?;
            Ok(Self {
                backend: RedisBackend::Standalone(conn),
            })
        }
    }

    /// Explicitly connects in Redis Cluster mode using the provided seed node URLs.
    pub async fn connect_cluster(nodes: Vec<String>) -> Result<Self> {
        let client = ClusterClient::new(nodes)?;
        let conn = client.get_async_connection().await?;
        Ok(Self {
            backend: RedisBackend::Cluster(conn),
        })
    }
}

#[async_trait]
impl LeaseStore for RedisLeaseStore {
    async fn ping(&self) -> Result<()> {
        match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                let _: String = redis::cmd("PING").query_async(&mut conn).await?;
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                let _: String = redis::cmd("PING").query_async(&mut conn).await?;
            }
        }
        Ok(())
    }

    async fn preflight_and_acquire(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
        worker_id: &str,
        lease_ttl_ms: u64,
    ) -> Result<PreflightOutcome> {
        // Step 1: Pipelined 1-RTT pre-flight check (cluster_pipe fans out across shards in parallel)
        let (is_cancelled, idemp_val, term_val): (bool, Option<String>, Option<String>) =
            match &self.backend {
                RedisBackend::Cluster(c) => {
                    // Split `{tenant_id:job_id}` keys and `{tenant_id:idempotency_key}` across
                    // concurrent 1-RTT futures so Redis Cluster never rejects CrossSlot pipelines.
                    let mut conn1 = c.clone();
                    let mut conn2 = c.clone();
                    let fut_job = async move {
                        redis::pipe()
                            .cmd("EXISTS")
                            .arg(cancelled_key(tenant_id, job_id))
                            .cmd("GET")
                            .arg(job_term_key(tenant_id, job_id))
                            .query_async::<(bool, Option<String>)>(&mut conn1)
                            .await
                    };
                    let fut_idemp = async move {
                        redis::cmd("GET")
                            .arg(idemp_key(tenant_id, idempotency_key))
                            .query_async::<Option<String>>(&mut conn2)
                            .await
                    };
                    let ((cancelled, term), idemp) = tokio::try_join!(fut_job, fut_idemp)?;
                    (cancelled, idemp, term)
                }
                RedisBackend::Standalone(c) => {
                    let mut conn = c.clone();
                    redis::pipe()
                        .cmd("EXISTS")
                        .arg(cancelled_key(tenant_id, job_id))
                        .cmd("GET")
                        .arg(idemp_key(tenant_id, idempotency_key))
                        .cmd("GET")
                        .arg(job_term_key(tenant_id, job_id))
                        .query_async(&mut conn)
                        .await?
                }
            };

        // Short-circuit before minting a fencing token if the job is cancelled or already terminal.
        if is_cancelled {
            return Ok(PreflightOutcome::SkipCancelled);
        }
        if idemp_val.is_some() || term_val.is_some() {
            return Ok(PreflightOutcome::SkipDuplicate);
        }

        // Step 2: Single-slot atomic Lua script (`{tenant_id:job_id}` hash tag co-locates lease + fence keys)
        let script = Script::new(LUA_ACQUIRE_LEASE);
        let (acquired, token): (i32, u64) = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(tenant_id, job_id))
                    .key(fence_key(tenant_id, job_id))
                    .arg(worker_id)
                    .arg(lease_ttl_ms)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(tenant_id, job_id))
                    .key(fence_key(tenant_id, job_id))
                    .arg(worker_id)
                    .arg(lease_ttl_ms)
                    .invoke_async(&mut conn)
                    .await?
            }
        };

        if acquired == 1 {
            Ok(PreflightOutcome::Acquired {
                fencing_token: token,
            })
        } else {
            Ok(PreflightOutcome::LeaseContention)
        }
    }

    async fn renew_lease_cas(
        &self,
        tenant_id: &str,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
        lease_ttl_ms: u64,
    ) -> Result<bool> {
        // Match exact `worker_id:fencing_token` owner string via Lua CAS before extending TTL.
        let expected = format!("{worker_id}:{fencing_token}");
        let script = Script::new(LUA_RENEW_LEASE);
        let renewed: i32 = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(tenant_id, job_id))
                    .arg(expected)
                    .arg(lease_ttl_ms)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(tenant_id, job_id))
                    .arg(expected)
                    .arg(lease_ttl_ms)
                    .invoke_async(&mut conn)
                    .await?
            }
        };
        Ok(renewed == 1)
    }

    async fn finalize_terminal_cas(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
        worker_id: &str,
        fencing_token: u64,
        terminal_status: &str,
        retention_ttl_secs: u64,
    ) -> Result<FinalizeOutcome> {
        let expected = format!("{worker_id}:{fencing_token}");

        // Verify ownership via CAS release before writing terminal keys (zombie defense)
        let release_script = Script::new(LUA_RELEASE_LEASE);
        let released: i32 = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                release_script
                    .key(lease_key(tenant_id, job_id))
                    .arg(&expected)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                release_script
                    .key(lease_key(tenant_id, job_id))
                    .arg(&expected)
                    .invoke_async(&mut conn)
                    .await?
            }
        };

        if released == 0 {
            return Ok(FinalizeOutcome::FencingRejected);
        }

        // Step 2: Pipeline both terminal idempotency barriers (`idemp:` and `job:term:`) with retention TTL.
        let val = format!("{terminal_status}:{fencing_token}");
        match &self.backend {
            RedisBackend::Cluster(c) => {
                // Execute the two different-slot writes concurrently in 1 RTT (CrossSlot-safe).
                let mut conn1 = c.clone();
                let mut conn2 = c.clone();
                let val_clone = val.clone();
                let fut_idemp = async move {
                    redis::cmd("SET")
                        .arg(idemp_key(tenant_id, idempotency_key))
                        .arg(&val)
                        .arg("EX")
                        .arg(retention_ttl_secs)
                        .query_async::<()>(&mut conn1)
                        .await
                };
                let fut_job = async move {
                    redis::cmd("SET")
                        .arg(job_term_key(tenant_id, job_id))
                        .arg(&val_clone)
                        .arg("EX")
                        .arg(retention_ttl_secs)
                        .query_async::<()>(&mut conn2)
                        .await
                };
                tokio::try_join!(fut_idemp, fut_job)?;
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                let _: () = redis::pipe()
                    .cmd("SET")
                    .arg(idemp_key(tenant_id, idempotency_key))
                    .arg(&val)
                    .arg("EX")
                    .arg(retention_ttl_secs)
                    .cmd("SET")
                    .arg(job_term_key(tenant_id, job_id))
                    .arg(&val)
                    .arg("EX")
                    .arg(retention_ttl_secs)
                    .query_async(&mut conn)
                    .await?;
            }
        }

        Ok(FinalizeOutcome::Committed)
    }

    async fn release_lease_cas(
        &self,
        tenant_id: &str,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
    ) -> Result<bool> {
        // Delete the lease key via Lua CAS only if it is still owned by this exact worker+token.
        let expected = format!("{worker_id}:{fencing_token}");
        let script = Script::new(LUA_RELEASE_LEASE);
        let released: i32 = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(tenant_id, job_id))
                    .arg(expected)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(tenant_id, job_id))
                    .arg(expected)
                    .invoke_async(&mut conn)
                    .await?
            }
        };
        Ok(released == 1)
    }

    async fn check_recovery_prefilter(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
    ) -> Result<RecoveryPrefilterStatus> {
        // Issue a 1-RTT 4-command pipeline checking cancellation, active lease, and terminal barriers.
        let (is_cancelled, has_lease, idemp_val, term_val): (
            bool,
            bool,
            Option<String>,
            Option<String>,
        ) = match &self.backend {
            RedisBackend::Cluster(c) => {
                // Split `{tenant_id:job_id}` keys and `{tenant_id:idempotency_key}` across
                // concurrent 1-RTT futures so Redis Cluster never rejects CrossSlot pipelines.
                let mut conn1 = c.clone();
                let mut conn2 = c.clone();
                let fut_job = async move {
                    redis::pipe()
                        .cmd("EXISTS")
                        .arg(cancelled_key(tenant_id, job_id))
                        .cmd("EXISTS")
                        .arg(lease_key(tenant_id, job_id))
                        .cmd("GET")
                        .arg(job_term_key(tenant_id, job_id))
                        .query_async::<(bool, bool, Option<String>)>(&mut conn1)
                        .await
                };
                let fut_idemp = async move {
                    redis::cmd("GET")
                        .arg(idemp_key(tenant_id, idempotency_key))
                        .query_async::<Option<String>>(&mut conn2)
                        .await
                };
                let ((cancelled, lease, term), idemp) = tokio::try_join!(fut_job, fut_idemp)?;
                (cancelled, lease, idemp, term)
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                redis::pipe()
                    .cmd("EXISTS")
                    .arg(cancelled_key(tenant_id, job_id))
                    .cmd("EXISTS")
                    .arg(lease_key(tenant_id, job_id))
                    .cmd("GET")
                    .arg(idemp_key(tenant_id, idempotency_key))
                    .cmd("GET")
                    .arg(job_term_key(tenant_id, job_id))
                    .query_async(&mut conn)
                    .await?
            }
        };

        // Precedence order: Cancelled > Terminal > ActiveLease > Clear.
        // A cancelled or already-terminal job is permanently skipped during recovery,
        // whereas an ActiveLease job is already running on a healthy worker.
        if is_cancelled {
            Ok(RecoveryPrefilterStatus::Cancelled)
        } else if idemp_val.is_some() || term_val.is_some() {
            Ok(RecoveryPrefilterStatus::Terminal)
        } else if has_lease {
            Ok(RecoveryPrefilterStatus::ActiveLease)
        } else {
            Ok(RecoveryPrefilterStatus::Clear)
        }
    }

    async fn get_job_live_status(&self, tenant_id: &str, job_id: &str) -> Result<Option<String>> {
        // All three keys share the `{tenant_id:job_id}` Redis Cluster hash tag -> single-slot 1-RTT pipeline.
        let (is_cancelled, term_val, has_lease): (bool, Option<String>, bool) = match &self.backend
        {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                redis::pipe()
                    .cmd("EXISTS")
                    .arg(cancelled_key(tenant_id, job_id))
                    .cmd("GET")
                    .arg(job_term_key(tenant_id, job_id))
                    .cmd("EXISTS")
                    .arg(lease_key(tenant_id, job_id))
                    .query_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                redis::pipe()
                    .cmd("EXISTS")
                    .arg(cancelled_key(tenant_id, job_id))
                    .cmd("GET")
                    .arg(job_term_key(tenant_id, job_id))
                    .cmd("EXISTS")
                    .arg(lease_key(tenant_id, job_id))
                    .query_async(&mut conn)
                    .await?
            }
        };

        // Precedence: CANCELLED > Terminal (`COMPLETED`/`DEAD_LETTERED`/`FAILED`) > EXECUTING.
        if is_cancelled {
            return Ok(Some("CANCELLED".to_string()));
        }
        if let Some(raw) = term_val {
            // `job:term:` values are stored as `"<STATUS>:<worker_id>:<token>"` (e.g. "COMPLETED:w1:1").
            let status = raw.split(':').next().unwrap_or("COMPLETED").to_string();
            return Ok(Some(status));
        }
        if has_lease {
            return Ok(Some("EXECUTING".to_string()));
        }
        Ok(None)
    }

    async fn set_cancelled_tombstone(
        &self,
        tenant_id: &str,
        job_id: &str,
        ttl_secs: u64,
    ) -> Result<()> {
        // Write the tenant-namespaced cancellation tombstone with a >= 60s minimum TTL floor.
        let key = cancelled_key(tenant_id, job_id);
        match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                let _: String = redis::cmd("SET")
                    .arg(&key)
                    .arg("1")
                    .arg("EX")
                    .arg(ttl_secs.max(60))
                    .query_async(&mut conn)
                    .await?;
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                let _: String = redis::cmd("SET")
                    .arg(&key)
                    .arg("1")
                    .arg("EX")
                    .arg(ttl_secs.max(60))
                    .query_async(&mut conn)
                    .await?;
            }
        }
        Ok(())
    }
}

/// Production `EdgeStore` backed by regional 3-AZ `scheduler-edge-redis` (Cluster or Standalone).
#[derive(Clone)]
pub struct RedisEdgeStore {
    backend: RedisBackend,
}

impl RedisEdgeStore {
    /// Connects to `scheduler-edge-redis` (Cluster or Standalone depending on `redis_url`).
    pub async fn connect(redis_url: &str) -> Result<Self> {
        let lease_store = RedisLeaseStore::connect(redis_url).await?;
        Ok(Self {
            backend: lease_store.backend,
        })
    }
}

#[async_trait]
impl EdgeStore for RedisEdgeStore {
    async fn claim_or_get_idempotency(
        &self,
        tenant_id: &str,
        idempotency_key: &str,
        candidate_job_id: &str,
        ttl_secs: u64,
    ) -> Result<(String, bool)> {
        // Execute atomic Lua check-and-set to claim the key or return the existing job_id on retry.
        let key = edge_idemp_key(tenant_id, idempotency_key);
        let script = Script::new(LUA_EDGE_CLAIM_IDEMP);
        let (dedup, job_id): (i32, String) = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                script
                    .key(&key)
                    .arg(candidate_job_id)
                    .arg(ttl_secs.max(60))
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                script
                    .key(&key)
                    .arg(candidate_job_id)
                    .arg(ttl_secs.max(60))
                    .invoke_async(&mut conn)
                    .await?
            }
        };
        Ok((job_id, dedup == 1))
    }

    async fn put_raw_status(
        &self,
        tenant_id: &str,
        job_id: &str,
        status_json: &str,
        ttl_secs: u64,
    ) -> Result<()> {
        // Persist the short-lived Read-After-Write status snapshot with a >= 1s TTL floor.
        let key = edge_raw_key(tenant_id, job_id);
        match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                let _: String = redis::cmd("SET")
                    .arg(&key)
                    .arg(status_json)
                    .arg("EX")
                    .arg(ttl_secs.max(1))
                    .query_async(&mut conn)
                    .await?;
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                let _: String = redis::cmd("SET")
                    .arg(&key)
                    .arg(status_json)
                    .arg("EX")
                    .arg(ttl_secs.max(1))
                    .query_async(&mut conn)
                    .await?;
            }
        }
        Ok(())
    }

    async fn get_raw_status(&self, tenant_id: &str, job_id: &str) -> Result<Option<String>> {
        let key = edge_raw_key(tenant_id, job_id);
        let val: Option<String> = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                redis::cmd("GET").arg(&key).query_async(&mut conn).await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                redis::cmd("GET").arg(&key).query_async(&mut conn).await?
            }
        };
        Ok(val)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::in_memory_test_edge_store::InMemoryTestEdgeStore;
    use crate::in_memory_test_lease_store::InMemoryTestLeaseStore;

    #[tokio::test]
    async fn monotonic_fencing_blocks_zombie_worker() {
        let store = InMemoryTestLeaseStore::new();

        // Worker A acquires token 1
        let a = store
            .preflight_and_acquire("job_1", "payments", "idem_1", "worker-A", 5_000)
            .await
            .unwrap();
        assert_eq!(a, PreflightOutcome::Acquired { fencing_token: 1 });

        // Concurrent Worker B sees lease contention
        let contention = store
            .preflight_and_acquire("job_1", "payments", "idem_1", "worker-B", 5_000)
            .await
            .unwrap();
        assert_eq!(contention, PreflightOutcome::LeaseContention);

        // Worker A stalls -> lease expires -> Worker B acquires monotonic token 2
        store.expire_lease_for_test("payments", "job_1");
        let b = store
            .preflight_and_acquire("job_1", "payments", "idem_1", "worker-B", 5_000)
            .await
            .unwrap();
        assert_eq!(b, PreflightOutcome::Acquired { fencing_token: 2 });

        // Zombie Worker A heartbeat & finalization rejected!
        assert!(!store
            .renew_lease_cas("payments", "job_1", "worker-A", 1, 5_000)
            .await
            .unwrap());
        assert_eq!(
            store
                .finalize_terminal_cas("job_1", "payments", "idem_1", "worker-A", 1, "COMPLETED", 3600)
                .await
                .unwrap(),
            FinalizeOutcome::FencingRejected
        );

        // Worker B finalizes cleanly; subsequent redelivery sees SkipDuplicate
        assert_eq!(
            store
                .finalize_terminal_cas("job_1", "payments", "idem_1", "worker-B", 2, "COMPLETED", 3600)
                .await
                .unwrap(),
            FinalizeOutcome::Committed
        );
        assert_eq!(
            store
                .preflight_and_acquire("job_1", "payments", "idem_1", "worker-C", 5_000)
                .await
                .unwrap(),
            PreflightOutcome::SkipDuplicate
        );
    }

    #[tokio::test]
    async fn cancelled_tombstone_prevents_ghost_dispatch() {
        let store = InMemoryTestLeaseStore::new();
        store.mark_cancelled("payments", "job_cancel_9");
        let res = store
            .preflight_and_acquire("job_cancel_9", "payments", "idem_9", "worker-A", 5_000)
            .await
            .unwrap();
        assert_eq!(res, PreflightOutcome::SkipCancelled);
    }

    #[tokio::test]
    async fn tenant_namespacing_isolates_identical_job_ids_across_tenants() {
        let store = InMemoryTestLeaseStore::new();
        let colliding_job_id = "job_01930000-0000-7000-8000-000000000001";

        // Tenant A cancels and holds/completes the job_id; Tenant B must be 100% unaffected.
        store
            .set_cancelled_tombstone("tenant-a", colliding_job_id, 3600)
            .await
            .unwrap();
        assert_eq!(
            store
                .preflight_and_acquire(colliding_job_id, "tenant-a", "idem-a", "worker-1", 5_000)
                .await
                .unwrap(),
            PreflightOutcome::SkipCancelled
        );
        assert_eq!(
            store
                .preflight_and_acquire(colliding_job_id, "tenant-b", "idem-b", "worker-1", 5_000)
                .await
                .unwrap(),
            PreflightOutcome::Acquired { fencing_token: 1 }
        );
    }

    #[test]
    fn hash_tag_colocates_lease_and_fence_keys() {
        let lk = lease_key("payments", "job_abc_123");
        let fk = fence_key("payments", "job_abc_123");
        assert_eq!(extract_hash_tag(&lk), Some("payments:job_abc_123"));
        assert_eq!(extract_hash_tag(&fk), Some("payments:job_abc_123"));
        assert_eq!(extract_hash_tag(&lk), extract_hash_tag(&fk));
    }

    #[test]
    fn parse_redis_nodes_supports_multi_az_seed_csv() {
        let nodes = parse_redis_nodes(
            "redis://redis-0.redis-headless.scheduler.svc:6379, redis://redis-1.redis-headless.scheduler.svc:6379, redis://redis-2.redis-headless.scheduler.svc:6379",
        );
        assert_eq!(nodes.len(), 3);
        assert_eq!(nodes[0], "redis://redis-0.redis-headless.scheduler.svc:6379");
        assert_eq!(nodes[2], "redis://redis-2.redis-headless.scheduler.svc:6379");
    }

    #[tokio::test]
    async fn edge_store_atomic_idempotency_and_raw_barrier() {
        let edge = InMemoryTestEdgeStore::new();
        let (id1, dedup1) = edge
            .claim_or_get_idempotency("acme", "order-42", "job-100", 86_400)
            .await
            .unwrap();
        assert_eq!(id1, "job-100");
        assert!(!dedup1);

        let (id2, dedup2) = edge
            .claim_or_get_idempotency("acme", "order-42", "job-999", 86_400)
            .await
            .unwrap();
        assert_eq!(id2, "job-100");
        assert!(dedup2);

        edge.put_raw_status("acme", "job-100", r#"{"status":"SUBMITTED"}"#, 10)
            .await
            .unwrap();
        assert_eq!(
            edge.get_raw_status("acme", "job-100").await.unwrap().as_deref(),
            Some(r#"{"status":"SUBMITTED"}"#)
        );
    }
}
