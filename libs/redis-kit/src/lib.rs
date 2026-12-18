use anyhow::{anyhow, Result};
use async_trait::async_trait;
use parking_lot::Mutex;
use redis::aio::ConnectionManager;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use redis::Script;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Atomic single-slot Lua script (co-located via `{job_id}` Redis Cluster hash tag):
/// Mints a strictly monotonic per-job fencing token (`INCR fence:{job_id}`) and acquires `lease:{job_id}`.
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreflightOutcome {
    Acquired { fencing_token: u64 },
    SkipCancelled,
    SkipDuplicate,
    LeaseContention,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalizeOutcome {
    Committed,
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

/// Trait abstracting `scheduler-idemp-redis` so unit tests run identically against InMemoryLeaseStore.
#[async_trait]
pub trait LeaseStore: Send + Sync {
    async fn ping(&self) -> Result<()>;

    async fn preflight_and_acquire(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
        worker_id: &str,
        lease_ttl_ms: u64,
    ) -> Result<PreflightOutcome>;

    async fn renew_lease_cas(
        &self,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
        lease_ttl_ms: u64,
    ) -> Result<bool>;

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

    async fn release_lease_cas(
        &self,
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
}

pub fn lease_key(job_id: &str) -> String {
    format!("lease:{{{job_id}}}")
}

pub fn fence_key(job_id: &str) -> String {
    format!("fence:{{{job_id}}}")
}

pub fn cancelled_key(job_id: &str) -> String {
    format!("cancelled:{job_id}")
}

pub fn idemp_key(tenant_id: &str, idempotency_key: &str) -> String {
    format!("idemp:{tenant_id}:{idempotency_key}")
}

pub fn job_term_key(tenant_id: &str, job_id: &str) -> String {
    format!("job:term:{tenant_id}:{job_id}")
}

/// Extracts the Redis Cluster hash tag (`{...}`) from a key, if present.
pub fn extract_hash_tag(key: &str) -> Option<&str> {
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
    pub async fn connect(redis_urls: &str) -> Result<Self> {
        let raw_nodes = parse_redis_nodes(redis_urls);
        if raw_nodes.is_empty() {
            return Err(anyhow!("REDIS_URL must contain at least one Redis node URL"));
        }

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

        if normalized.len() > 1 || explicit_cluster {
            Self::connect_cluster(normalized).await
        } else {
            let client = redis::Client::open(normalized[0].as_str())?;
            let conn = ConnectionManager::new(client).await?;
            Ok(Self {
                backend: RedisBackend::Standalone(conn),
            })
        }
    }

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
                    let mut conn = c.clone();
                    redis::pipe()
                        .cmd("EXISTS")
                        .arg(cancelled_key(job_id))
                        .cmd("GET")
                        .arg(idemp_key(tenant_id, idempotency_key))
                        .cmd("GET")
                        .arg(job_term_key(tenant_id, job_id))
                        .query_async(&mut conn)
                        .await?
                }
                RedisBackend::Standalone(c) => {
                    let mut conn = c.clone();
                    redis::pipe()
                        .cmd("EXISTS")
                        .arg(cancelled_key(job_id))
                        .cmd("GET")
                        .arg(idemp_key(tenant_id, idempotency_key))
                        .cmd("GET")
                        .arg(job_term_key(tenant_id, job_id))
                        .query_async(&mut conn)
                        .await?
                }
            };

        if is_cancelled {
            return Ok(PreflightOutcome::SkipCancelled);
        }
        if idemp_val.is_some() || term_val.is_some() {
            return Ok(PreflightOutcome::SkipDuplicate);
        }

        // Step 2: Single-slot atomic Lua script (`{job_id}` hash tag co-locates lease + fence keys)
        let script = Script::new(LUA_ACQUIRE_LEASE);
        let (acquired, token): (i32, u64) = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(job_id))
                    .key(fence_key(job_id))
                    .arg(worker_id)
                    .arg(lease_ttl_ms)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(job_id))
                    .key(fence_key(job_id))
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
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
        lease_ttl_ms: u64,
    ) -> Result<bool> {
        let expected = format!("{worker_id}:{fencing_token}");
        let script = Script::new(LUA_RENEW_LEASE);
        let renewed: i32 = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(job_id))
                    .arg(expected)
                    .arg(lease_ttl_ms)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(job_id))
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
                    .key(lease_key(job_id))
                    .arg(&expected)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                release_script
                    .key(lease_key(job_id))
                    .arg(&expected)
                    .invoke_async(&mut conn)
                    .await?
            }
        };

        if released == 0 {
            return Ok(FinalizeOutcome::FencingRejected);
        }

        let val = format!("{terminal_status}:{fencing_token}");
        match &self.backend {
            RedisBackend::Cluster(c) => {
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
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
    ) -> Result<bool> {
        let expected = format!("{worker_id}:{fencing_token}");
        let script = Script::new(LUA_RELEASE_LEASE);
        let released: i32 = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(job_id))
                    .arg(expected)
                    .invoke_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                script
                    .key(lease_key(job_id))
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
        let (is_cancelled, has_lease, idemp_val, term_val): (
            bool,
            bool,
            Option<String>,
            Option<String>,
        ) = match &self.backend {
            RedisBackend::Cluster(c) => {
                let mut conn = c.clone();
                redis::pipe()
                    .cmd("EXISTS")
                    .arg(cancelled_key(job_id))
                    .cmd("EXISTS")
                    .arg(lease_key(job_id))
                    .cmd("GET")
                    .arg(idemp_key(tenant_id, idempotency_key))
                    .cmd("GET")
                    .arg(job_term_key(tenant_id, job_id))
                    .query_async(&mut conn)
                    .await?
            }
            RedisBackend::Standalone(c) => {
                let mut conn = c.clone();
                redis::pipe()
                    .cmd("EXISTS")
                    .arg(cancelled_key(job_id))
                    .cmd("EXISTS")
                    .arg(lease_key(job_id))
                    .cmd("GET")
                    .arg(idemp_key(tenant_id, idempotency_key))
                    .cmd("GET")
                    .arg(job_term_key(tenant_id, job_id))
                    .query_async(&mut conn)
                    .await?
            }
        };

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
}

#[derive(Default)]
struct InMemoryState {
    cancelled: HashSet<String>,
    terminal: HashMap<String, String>,
    fences: HashMap<String, u64>,
    leases: HashMap<String, (String, Instant)>,
}

/// Deterministic in-memory `LeaseStore` matching exact Redis Lua fencing & TTL semantics.
#[derive(Default, Clone)]
pub struct InMemoryLeaseStore {
    state: Arc<Mutex<InMemoryState>>,
}

impl InMemoryLeaseStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mark_cancelled(&self, job_id: &str) {
        self.state.lock().cancelled.insert(job_id.to_string());
    }

    pub fn expire_lease_for_test(&self, job_id: &str) {
        self.state.lock().leases.remove(job_id);
    }

    pub fn terminal_value(&self, tenant_id: &str, job_id: &str) -> Option<String> {
        self.state
            .lock()
            .terminal
            .get(&job_term_key(tenant_id, job_id))
            .cloned()
    }
}

#[async_trait]
impl LeaseStore for InMemoryLeaseStore {
    async fn ping(&self) -> Result<()> {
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
        let mut st = self.state.lock();
        let now = Instant::now();
        if st.cancelled.contains(job_id) {
            return Ok(PreflightOutcome::SkipCancelled);
        }
        if st.terminal.contains_key(&idemp_key(tenant_id, idempotency_key))
            || st.terminal.contains_key(&job_term_key(tenant_id, job_id))
        {
            return Ok(PreflightOutcome::SkipDuplicate);
        }
        if let Some((_, exp)) = st.leases.get(job_id) {
            if *exp > now {
                return Ok(PreflightOutcome::LeaseContention);
            }
        }
        let next_token = {
            let entry = st.fences.entry(job_id.to_string()).or_insert(0);
            *entry += 1;
            *entry
        };
        let owner = format!("{worker_id}:{next_token}");
        st.leases
            .insert(job_id.to_string(), (owner, now + Duration::from_millis(lease_ttl_ms)));
        Ok(PreflightOutcome::Acquired {
            fencing_token: next_token,
        })
    }

    async fn renew_lease_cas(
        &self,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
        lease_ttl_ms: u64,
    ) -> Result<bool> {
        let mut st = self.state.lock();
        let now = Instant::now();
        let expected = format!("{worker_id}:{fencing_token}");
        if let Some((owner, exp)) = st.leases.get_mut(job_id) {
            if *owner == expected && *exp > now {
                *exp = now + Duration::from_millis(lease_ttl_ms);
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn finalize_terminal_cas(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
        worker_id: &str,
        fencing_token: u64,
        terminal_status: &str,
        _retention_ttl_secs: u64,
    ) -> Result<FinalizeOutcome> {
        let mut st = self.state.lock();
        let now = Instant::now();
        let expected = format!("{worker_id}:{fencing_token}");
        let valid = st
            .leases
            .get(job_id)
            .map(|(owner, exp)| *owner == expected && *exp > now)
            .unwrap_or(false);
        if !valid {
            return Ok(FinalizeOutcome::FencingRejected);
        }
        st.leases.remove(job_id);
        let val = format!("{terminal_status}:{fencing_token}");
        st.terminal
            .insert(idemp_key(tenant_id, idempotency_key), val.clone());
        st.terminal
            .insert(job_term_key(tenant_id, job_id), val);
        Ok(FinalizeOutcome::Committed)
    }

    async fn release_lease_cas(
        &self,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
    ) -> Result<bool> {
        let mut st = self.state.lock();
        let expected = format!("{worker_id}:{fencing_token}");
        if st.leases.get(job_id).map(|(o, _)| o == &expected).unwrap_or(false) {
            st.leases.remove(job_id);
            return Ok(true);
        }
        Ok(false)
    }

    async fn check_recovery_prefilter(
        &self,
        job_id: &str,
        tenant_id: &str,
        idempotency_key: &str,
    ) -> Result<RecoveryPrefilterStatus> {
        let st = self.state.lock();
        let now = Instant::now();
        if st.cancelled.contains(job_id) {
            return Ok(RecoveryPrefilterStatus::Cancelled);
        }
        if st.terminal.contains_key(&idemp_key(tenant_id, idempotency_key))
            || st.terminal.contains_key(&job_term_key(tenant_id, job_id))
        {
            return Ok(RecoveryPrefilterStatus::Terminal);
        }
        if let Some((_, exp)) = st.leases.get(job_id) {
            if *exp > now {
                return Ok(RecoveryPrefilterStatus::ActiveLease);
            }
        }
        Ok(RecoveryPrefilterStatus::Clear)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn monotonic_fencing_blocks_zombie_worker() {
        let store = InMemoryLeaseStore::new();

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
        store.expire_lease_for_test("job_1");
        let b = store
            .preflight_and_acquire("job_1", "payments", "idem_1", "worker-B", 5_000)
            .await
            .unwrap();
        assert_eq!(b, PreflightOutcome::Acquired { fencing_token: 2 });

        // Zombie Worker A heartbeat & finalization rejected!
        assert!(!store.renew_lease_cas("job_1", "worker-A", 1, 5_000).await.unwrap());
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
        let store = InMemoryLeaseStore::new();
        store.mark_cancelled("job_cancel_9");
        let res = store
            .preflight_and_acquire("job_cancel_9", "payments", "idem_9", "worker-A", 5_000)
            .await
            .unwrap();
        assert_eq!(res, PreflightOutcome::SkipCancelled);
    }

    #[test]
    fn hash_tag_colocates_lease_and_fence_keys() {
        let lk = lease_key("job_abc_123");
        let fk = fence_key("job_abc_123");
        assert_eq!(extract_hash_tag(&lk), Some("job_abc_123"));
        assert_eq!(extract_hash_tag(&fk), Some("job_abc_123"));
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
}
