//! In-memory test double for [`EdgeStore`], kept separate from production `scheduler-edge-redis` code.

use crate::{edge_idemp_key, edge_raw_key, EdgeStore};
use anyhow::Result;
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default)]
struct InMemoryEdgeState {
    idemp: HashMap<String, (String, Instant)>,
    raw: HashMap<String, (String, Instant)>,
}

/// Deterministic in-memory test double for [`EdgeStore`] matching exact `scheduler-edge-redis`
/// TTL & atomic claim semantics. Used exclusively by unit/E2E tests (and empty-config local dev
/// runs). Production always uses [`crate::RedisEdgeStore`].
#[derive(Default, Clone)]
pub struct InMemoryTestEdgeStore {
    state: Arc<Mutex<InMemoryEdgeState>>,
}

impl InMemoryTestEdgeStore {
    /// Creates an empty in-memory test edge store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl EdgeStore for InMemoryTestEdgeStore {
    async fn claim_or_get_idempotency(
        &self,
        tenant_id: &str,
        idempotency_key: &str,
        candidate_job_id: &str,
        ttl_secs: u64,
    ) -> Result<(String, bool)> {
        let key = edge_idemp_key(tenant_id, idempotency_key);
        let now = Instant::now();
        let mut guard = self.state.lock();
        // Return the existing job_id if an unexpired idempotency claim already exists.
        if let Some((existing, exp)) = guard.idemp.get(&key) {
            if *exp > now {
                return Ok((existing.clone(), true));
            }
        }
        // Otherwise atomically claim the key for `candidate_job_id` with a >= 1s TTL.
        guard.idemp.insert(
            key,
            (
                candidate_job_id.to_string(),
                now + Duration::from_secs(ttl_secs.max(1)),
            ),
        );
        Ok((candidate_job_id.to_string(), false))
    }

    async fn put_raw_status(
        &self,
        tenant_id: &str,
        job_id: &str,
        status_json: &str,
        ttl_secs: u64,
    ) -> Result<()> {
        let key = edge_raw_key(tenant_id, job_id);
        self.state.lock().raw.insert(
            key,
            (
                status_json.to_string(),
                Instant::now() + Duration::from_secs(ttl_secs.max(1)),
            ),
        );
        Ok(())
    }

    async fn get_raw_status(&self, tenant_id: &str, job_id: &str) -> Result<Option<String>> {
        let key = edge_raw_key(tenant_id, job_id);
        let now = Instant::now();
        let guard = self.state.lock();
        Ok(guard
            .raw
            .get(&key)
            .and_then(|(v, exp)| (*exp > now).then(|| v.clone())))
    }
}
