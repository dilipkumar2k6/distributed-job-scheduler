//! In-memory test double for [`LeaseStore`], kept separate from production `scheduler-idemp-redis` code.

use crate::{
    cancelled_key, fence_key, idemp_key, job_term_key, lease_key, FinalizeOutcome, LeaseStore,
    PreflightOutcome, RecoveryPrefilterStatus,
};
use anyhow::Result;
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default)]
struct InMemoryLeaseState {
    cancelled: HashSet<String>,
    terminal: HashMap<String, String>,
    fences: HashMap<String, u64>,
    leases: HashMap<String, (String, Instant)>,
}

/// Deterministic in-memory test double for [`LeaseStore`] matching exact Redis Lua fencing & TTL
/// semantics. Used exclusively by unit/E2E tests (and empty-config local dev runs). Production
/// always uses [`crate::RedisLeaseStore`].
#[derive(Default, Clone)]
pub struct InMemoryTestLeaseStore {
    state: Arc<Mutex<InMemoryLeaseState>>,
}

impl InMemoryTestLeaseStore {
    /// Creates an empty in-memory test lease store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts a tenant-namespaced cancellation tombstone directly (test helper).
    pub fn mark_cancelled(&self, tenant_id: &str, job_id: &str) {
        self.state
            .lock()
            .cancelled
            .insert(cancelled_key(tenant_id, job_id));
    }

    /// Simulates a lease TTL expiry without waiting for wall-clock time (test helper).
    pub fn expire_lease_for_test(&self, tenant_id: &str, job_id: &str) {
        self.state
            .lock()
            .leases
            .remove(&lease_key(tenant_id, job_id));
    }

    /// Reads the stored terminal barrier value for assertions in tests.
    pub fn terminal_value(&self, tenant_id: &str, job_id: &str) -> Option<String> {
        self.state
            .lock()
            .terminal
            .get(&job_term_key(tenant_id, job_id))
            .cloned()
    }
}

#[async_trait]
impl LeaseStore for InMemoryTestLeaseStore {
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
        let ckey = cancelled_key(tenant_id, job_id);
        let lkey = lease_key(tenant_id, job_id);
        let fkey = fence_key(tenant_id, job_id);
        // Step 1: Pre-flight barriers — short-circuit cancelled or already-terminal jobs.
        if st.cancelled.contains(&ckey) {
            return Ok(PreflightOutcome::SkipCancelled);
        }
        if st.terminal.contains_key(&idemp_key(tenant_id, idempotency_key))
            || st.terminal.contains_key(&job_term_key(tenant_id, job_id))
        {
            return Ok(PreflightOutcome::SkipDuplicate);
        }
        // Step 2: Reject with contention if another worker still holds an unexpired lease.
        if let Some((_, exp)) = st.leases.get(&lkey) {
            if *exp > now {
                return Ok(PreflightOutcome::LeaseContention);
            }
        }
        // Step 3: Mint a strictly monotonic fencing token and record the lease owner + TTL.
        let next_token = {
            let entry = st.fences.entry(fkey).or_insert(0);
            *entry += 1;
            *entry
        };
        let owner = format!("{worker_id}:{next_token}");
        st.leases
            .insert(lkey, (owner, now + Duration::from_millis(lease_ttl_ms)));
        Ok(PreflightOutcome::Acquired {
            fencing_token: next_token,
        })
    }

    async fn renew_lease_cas(
        &self,
        tenant_id: &str,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
        lease_ttl_ms: u64,
    ) -> Result<bool> {
        let mut st = self.state.lock();
        let now = Instant::now();
        // CAS check: renew TTL only if this worker+token still owns an unexpired lease.
        let expected = format!("{worker_id}:{fencing_token}");
        let lkey = lease_key(tenant_id, job_id);
        if let Some((owner, exp)) = st.leases.get_mut(&lkey) {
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
        // Step 1: Verify active lease ownership (zombie worker fencing defense).
        let expected = format!("{worker_id}:{fencing_token}");
        let lkey = lease_key(tenant_id, job_id);
        let valid = st
            .leases
            .get(&lkey)
            .map(|(owner, exp)| *owner == expected && *exp > now)
            .unwrap_or(false);
        if !valid {
            return Ok(FinalizeOutcome::FencingRejected);
        }
        // Step 2: Release the lease and persist both idempotency and per-job terminal barriers.
        st.leases.remove(&lkey);
        let val = format!("{terminal_status}:{fencing_token}");
        st.terminal
            .insert(idemp_key(tenant_id, idempotency_key), val.clone());
        st.terminal
            .insert(job_term_key(tenant_id, job_id), val);
        Ok(FinalizeOutcome::Committed)
    }

    async fn release_lease_cas(
        &self,
        tenant_id: &str,
        job_id: &str,
        worker_id: &str,
        fencing_token: u64,
    ) -> Result<bool> {
        let mut st = self.state.lock();
        // CAS release: delete the lease only if owned by this exact worker+token.
        let expected = format!("{worker_id}:{fencing_token}");
        let lkey = lease_key(tenant_id, job_id);
        if st.leases.get(&lkey).map(|(o, _)| o == &expected).unwrap_or(false) {
            st.leases.remove(&lkey);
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
        // Evaluate recovery precedence: Cancelled > Terminal > ActiveLease > Clear.
        if st.cancelled.contains(&cancelled_key(tenant_id, job_id)) {
            return Ok(RecoveryPrefilterStatus::Cancelled);
        }
        if st.terminal.contains_key(&idemp_key(tenant_id, idempotency_key))
            || st.terminal.contains_key(&job_term_key(tenant_id, job_id))
        {
            return Ok(RecoveryPrefilterStatus::Terminal);
        }
        if let Some((_, exp)) = st.leases.get(&lease_key(tenant_id, job_id)) {
            if *exp > now {
                return Ok(RecoveryPrefilterStatus::ActiveLease);
            }
        }
        Ok(RecoveryPrefilterStatus::Clear)
    }

    async fn get_job_live_status(&self, tenant_id: &str, job_id: &str) -> Result<Option<String>> {
        let st = self.state.lock();
        let now = Instant::now();
        if st.cancelled.contains(&cancelled_key(tenant_id, job_id)) {
            return Ok(Some("CANCELLED".to_string()));
        }
        if let Some(raw) = st.terminal.get(&job_term_key(tenant_id, job_id)) {
            let status = raw.split(':').next().unwrap_or("COMPLETED").to_string();
            return Ok(Some(status));
        }
        if let Some((_, exp)) = st.leases.get(&lease_key(tenant_id, job_id)) {
            if *exp > now {
                return Ok(Some("EXECUTING".to_string()));
            }
        }
        Ok(None)
    }

    async fn set_cancelled_tombstone(
        &self,
        tenant_id: &str,
        job_id: &str,
        _ttl_secs: u64,
    ) -> Result<()> {
        self.state
            .lock()
            .cancelled
            .insert(cancelled_key(tenant_id, job_id));
        Ok(())
    }
}
