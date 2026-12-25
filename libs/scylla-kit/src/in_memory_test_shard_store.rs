//! In-memory test doubles for `scylla-kit`, kept separate from production ScyllaDB CQL code.

use crate::{
    FrontierCursor, FrontierPage, JobLookupRecord, RecurringDefinitionRow, ScheduledJobRow,
    ShardLeaseRecord, ShardProgressRecord, ShardStore,
};
use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

type PartitionKey = (String, i32, u32);
type ClusterKey = (i64, String);

#[derive(Default)]
struct InMemoryScyllaState {
    jobs: HashMap<PartitionKey, BTreeMap<ClusterKey, ScheduledJobRow>>,
    lookup: HashMap<(String, String), (PartitionKey, ClusterKey)>,
    leases: HashMap<u32, ShardLeaseRecord>,
    progress: HashMap<(String, u32), ShardProgressRecord>,
    recurring: HashMap<String, RecurringDefinitionRow>,
}

/// Deterministic in-memory test double for [`ShardStore`] enforcing exact ScyllaDB clustering
/// order & Paxos LWT semantics. Used exclusively by unit/E2E tests (and empty-config local dev
/// runs). Production always uses [`crate::ScyllaShardStore`].
#[derive(Default, Clone)]
pub struct InMemoryTestShardStore {
    state: Arc<RwLock<InMemoryScyllaState>>,
}

impl InMemoryTestShardStore {
    /// Creates an empty in-memory test shard store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns total scheduled job rows stored across all partitions (test helper).
    pub fn job_count(&self) -> usize {
        self.state
            .read()
            .jobs
            .values()
            .map(BTreeMap::len)
            .sum()
    }

    /// Direct point-lookup helper for E2E tests to assert exact ScyllaDB row state (`job_status`, `ingest_mode`, etc.).
    pub fn get_scheduled_job(&self, tenant_id: &str, job_id: &str) -> Option<ScheduledJobRow> {
        let st = self.state.read();
        let (pk, ck) = st
            .lookup
            .get(&(tenant_id.to_string(), job_id.to_string()))?;
        st.jobs.get(pk)?.get(ck).cloned()
    }
}

#[async_trait]
impl ShardStore for InMemoryTestShardStore {
    async fn upsert_scheduled_job(&self, row: ScheduledJobRow) -> Result<()> {
        let mut st = self.state.write();
        // Dual-write into the primary time-bucket partition map and the O(1) point-lookup index.
        let pk = (
            row.tenant_id.clone(),
            row.time_bucket,
            row.virtual_shard_id as u32,
        );
        let ck = (row.scheduled_time, row.job_id.clone());
        st.lookup
            .insert((row.tenant_id.clone(), row.job_id.clone()), (pk.clone(), ck.clone()));
        st.jobs.entry(pk).or_default().insert(ck, row);
        Ok(())
    }

    async fn lookup_job(&self, tenant_id: &str, job_id: &str) -> Result<Option<JobLookupRecord>> {
        let st = self.state.read();
        let Some((pk, ck)) = st
            .lookup
            .get(&(tenant_id.to_string(), job_id.to_string()))
        else {
            return Ok(None);
        };
        let Some(row) = st.jobs.get(pk).and_then(|part| part.get(ck)) else {
            return Ok(None);
        };
        Ok(Some(JobLookupRecord {
            tenant_id: row.tenant_id.clone(),
            job_id: row.job_id.clone(),
            time_bucket: row.time_bucket,
            virtual_shard_id: row.virtual_shard_id,
            scheduled_time: row.scheduled_time,
            job_status: row.job_status.clone(),
        }))
    }

    async fn mark_job_cancelled(&self, tenant_id: &str, job_id: &str) -> Result<()> {
        let mut st = self.state.write();
        // Resolve the job's partition & clustering coordinates via `lookup`, then mark CANCELLED in place.
        if let Some((pk, ck)) = st
            .lookup
            .get(&(tenant_id.to_string(), job_id.to_string()))
            .cloned()
        {
            if let Some(part) = st.jobs.get_mut(&pk) {
                if let Some(row) = part.get_mut(&ck) {
                    row.job_status = "CANCELLED".to_string();
                }
            }
        }
        Ok(())
    }

    async fn scan_frontier_page(
        &self,
        tenant_id: &str,
        time_bucket: i32,
        virtual_shard_id: u32,
        start_ms: i64,
        end_ms: i64,
        limit: usize,
        cursor: Option<FrontierCursor>,
    ) -> Result<FrontierPage> {
        // Step 1: Locate the `(tenant_id, time_bucket, virtual_shard_id)` partition BTreeMap.
        let st = self.state.read();
        let pk = (tenant_id.to_string(), time_bucket, virtual_shard_id);
        let Some(part) = st.jobs.get(&pk) else {
            return Ok(FrontierPage {
                rows: Vec::new(),
                next_cursor: None,
            });
        };

        // Step 2: Filter to `[start_ms, end_ms)` strictly past the pagination cursor, taking `limit + 1` as lookahead.
        let mut matched: Vec<ScheduledJobRow> = part
            .iter()
            .filter(|((sched_time, job_id), _)| {
                if *sched_time < start_ms || *sched_time >= end_ms {
                    return false;
                }
                if let Some(c) = &cursor {
                    (*sched_time, job_id.as_str())
                        > (c.last_scheduled_time, c.last_job_id.as_str())
                } else {
                    true
                }
            })
            .take(limit.max(1) + 1)
            .map(|(_, row)| row.clone())
            .collect();

        // Step 3: If the lookahead row is present, truncate to `limit` and emit the continuation cursor.
        let next_cursor = if matched.len() > limit {
            matched.truncate(limit);
            matched.last().map(|last| FrontierCursor {
                last_scheduled_time: last.scheduled_time,
                last_job_id: last.job_id.clone(),
            })
        } else {
            None
        };

        Ok(FrontierPage {
            rows: matched,
            next_cursor,
        })
    }

    async fn list_tenants_for_shard(&self, virtual_shard_id: u32) -> Result<Vec<String>> {
        let st = self.state.read();
        // Union distinct tenant IDs across both scheduled job partitions and progress watermarks.
        let mut tenants: Vec<String> = st
            .jobs
            .keys()
            .filter(|(_, _, vsid)| *vsid == virtual_shard_id)
            .map(|(t, _, _)| t.clone())
            .chain(
                st.progress
                    .keys()
                    .filter(|(_, vsid)| *vsid == virtual_shard_id)
                    .map(|(t, _)| t.clone()),
            )
            .collect();
        tenants.sort();
        tenants.dedup();
        Ok(tenants)
    }

    async fn acquire_shard_lease_lwt(&self, mut lease: ShardLeaseRecord) -> Result<bool> {
        let mut st = self.state.write();
        if lease.updated_at_ms == 0 {
            lease.updated_at_ms = Utc::now().timestamp_millis();
        }
        // Enforce strict monotonic fencing: reject unless `new_token > existing_token`.
        match st.leases.get(&lease.virtual_shard_id) {
            Some(existing) if existing.fencing_token >= lease.fencing_token => Ok(false),
            _ => {
                st.leases.insert(lease.virtual_shard_id, lease);
                Ok(true)
            }
        }
    }

    async fn get_shard_lease(&self, virtual_shard_id: u32) -> Result<Option<ShardLeaseRecord>> {
        Ok(self.state.read().leases.get(&virtual_shard_id).cloned())
    }

    async fn list_shard_leases(&self, group_id: Option<&str>) -> Result<Vec<ShardLeaseRecord>> {
        let st = self.state.read();
        let mut leases: Vec<ShardLeaseRecord> = st
            .leases
            .values()
            .filter(|l| group_id.map(|g| l.coordinator_group == g).unwrap_or(true))
            .cloned()
            .collect();
        leases.sort_by_key(|l| l.virtual_shard_id);
        Ok(leases)
    }

    async fn get_shard_progress(
        &self,
        tenant_id: &str,
        virtual_shard_id: u32,
    ) -> Result<Option<ShardProgressRecord>> {
        Ok(self
            .state
            .read()
            .progress
            .get(&(tenant_id.to_string(), virtual_shard_id))
            .cloned())
    }

    async fn checkpoint_watermark_lwt(&self, mut rec: ShardProgressRecord) -> Result<bool> {
        let mut st = self.state.write();
        if rec.updated_at_ms == 0 {
            rec.updated_at_ms = Utc::now().timestamp_millis();
        }
        let key = (rec.tenant_id.clone(), rec.virtual_shard_id);
        match st.progress.get(&key) {
            // Exact ScyllaDB Paxos LWT predicate: `IF lease_fencing_token <= new_token`
            Some(existing) if existing.lease_fencing_token > rec.lease_fencing_token => Ok(false),
            _ => {
                st.progress.insert(key, rec);
                Ok(true)
            }
        }
    }

    async fn upsert_recurring_definition(&self, row: RecurringDefinitionRow) -> Result<()> {
        self.state
            .write()
            .recurring
            .insert(row.schedule_id.clone(), row);
        Ok(())
    }

    async fn list_recurring_definitions(&self) -> Result<Vec<RecurringDefinitionRow>> {
        Ok(self.state.read().recurring.values().cloned().collect())
    }
}
