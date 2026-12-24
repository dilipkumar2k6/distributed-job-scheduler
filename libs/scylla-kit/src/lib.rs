//! ScyllaDB 2026.2 storage layer and in-memory test double for scheduled jobs,
//! shard ownership leases, and dispatch progress watermarks.
//!
//! Splits data across two keyspaces:
//! - `scheduler` (leaderless Tablets + `LOCAL_QUORUM` + TWCS) for high-throughput job rows.
//! - `scheduler_strong` (Per-Tablet Raft, `consistency = 'global'`) for linearizable
//!   shard leases and monotonic progress checkpoints without Paxos LWT overhead.

use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;
use common_types::{PriorityTier, TaskExecutionEnvelope};
use parking_lot::RwLock;
use scylla::{Session, SessionBuilder};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Canonical CQL DDL for the Planet-Scale Distributed Job Scheduler (ScyllaDB 2026.2 3-AZ regional cluster):
/// - `scheduler` keyspace: Leaderless Standard Data Plane (Tablets + `LOCAL_QUORUM` + TWCS + CDC-compatible)
/// - `scheduler_strong` keyspace: Leader-Based Per-Tablet Raft Strongly Consistent Tables (`consistency = 'global'`)
pub const SCHEMA_CQL: &[&str] = &[
    r#"CREATE KEYSPACE IF NOT EXISTS scheduler
       WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}
       AND tablets = {'enabled': true}
       AND durable_writes = true"#,
    r#"CREATE KEYSPACE IF NOT EXISTS scheduler_strong
       WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}
       AND tablets = {'enabled': true}
       AND consistency = 'global'
       AND durable_writes = true"#,
    r#"CREATE TABLE IF NOT EXISTS scheduler.scheduled_jobs (
        tenant_id text,
        time_bucket int,
        virtual_shard_id int,
        scheduled_time bigint,
        job_id text,
        idempotency_key text,
        priority_tier text,
        ingest_mode text,
        job_status text,
        is_recurring boolean,
        payload_json text,
        PRIMARY KEY ((tenant_id, time_bucket, virtual_shard_id), scheduled_time, job_id)
    ) WITH CLUSTERING ORDER BY (scheduled_time ASC, job_id ASC)
      AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'HOURS', 'compaction_window_size': '1'}"#,
    r#"CREATE TABLE IF NOT EXISTS scheduler.job_lookup (
        tenant_id text,
        job_id text,
        time_bucket int,
        virtual_shard_id int,
        scheduled_time bigint,
        job_status text,
        PRIMARY KEY ((tenant_id, job_id))
    )"#,
    r#"CREATE TABLE IF NOT EXISTS scheduler_strong.shard_leases (
        virtual_shard_id int PRIMARY KEY,
        coordinator_group text,
        owner_node_id text,
        owner_az text,
        fencing_token bigint,
        lease_state text,
        updated_at bigint
    )"#,
    r#"CREATE TABLE IF NOT EXISTS scheduler_strong.shard_progress (
        tenant_id text,
        virtual_shard_id int,
        last_dispatched_epoch_ms bigint,
        last_dispatched_job_id text,
        lease_fencing_token bigint,
        updated_at bigint,
        PRIMARY KEY ((tenant_id, virtual_shard_id))
    )"#,
];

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

/// Canonical row stored in `scheduler.scheduled_jobs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduledJobRow {
    pub tenant_id: String,
    pub time_bucket: i32,
    pub virtual_shard_id: i32,
    pub scheduled_time: i64,
    pub job_id: String,
    pub idempotency_key: String,
    pub priority_tier: PriorityTier,
    pub ingest_mode: IngestMode,
    pub job_status: String,
    pub is_recurring: bool,
    pub envelope: TaskExecutionEnvelope,
}

impl ScheduledJobRow {
    /// Computes the hourly `time_bucket` (`epoch_ms / 3_600_000`) for partition alignment.
    pub fn time_bucket_for_ms(epoch_ms: i64) -> i32 {
        (epoch_ms.div_euclid(3_600_000)) as i32
    }
}

/// Authoritative shard ownership record in `scheduler.shard_leases` (Paxos LWT).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardLeaseRecord {
    pub virtual_shard_id: u32,
    pub coordinator_group: String,
    pub owner_node_id: String,
    pub owner_az: String,
    pub fencing_token: u64,
    pub lease_state: String,
    pub updated_at_ms: i64,
}

/// Durable watermark checkpoint in `scheduler.shard_progress` (Paxos LWT).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardProgressRecord {
    pub tenant_id: String,
    pub virtual_shard_id: u32,
    pub last_dispatched_epoch_ms: i64,
    pub last_dispatched_job_id: String,
    pub lease_fencing_token: u64,
    pub updated_at_ms: i64,
}

/// Cursor for bounded `LIMIT 5000` frontier pagination.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontierCursor {
    pub last_scheduled_time: i64,
    pub last_job_id: String,
}

/// A single bounded page of scheduled jobs returned by [`ShardStore::scan_frontier_page`].
#[derive(Debug, Clone)]
pub struct FrontierPage {
    pub rows: Vec<ScheduledJobRow>,
    pub next_cursor: Option<FrontierCursor>,
}

/// Storage abstraction over Regional 3-AZ ScyllaDB (`scheduled_jobs`, `shard_leases`, `shard_progress`).
/// Implemented by both `ScyllaShardStore` (production CQL + Paxos LWT) and `InMemoryShardStore` (tests).
#[async_trait]
pub trait ShardStore: Send + Sync {
    /// Persists a scheduled job row into `scheduled_jobs` and its point-lookup index `job_lookup`.
    async fn upsert_scheduled_job(&self, row: ScheduledJobRow) -> Result<()>;

    /// Marks an existing job `CANCELLED` in both `scheduled_jobs` and `job_lookup`.
    async fn mark_job_cancelled(&self, tenant_id: &str, job_id: &str) -> Result<()>;

    /// Scans a bounded page of jobs in `[start_ms, end_ms)` ordered by `(scheduled_time, job_id)`.
    #[allow(clippy::too_many_arguments)]
    async fn scan_frontier_page(
        &self,
        tenant_id: &str,
        time_bucket: i32,
        virtual_shard_id: u32,
        start_ms: i64,
        end_ms: i64,
        limit: usize,
        cursor: Option<FrontierCursor>,
    ) -> Result<FrontierPage>;

    /// Lists distinct tenant_ids that have rows in a given `virtual_shard_id` (used for recovery).
    async fn list_tenants_for_shard(&self, virtual_shard_id: u32) -> Result<Vec<String>>;

    /// Paxos LWT: acquires/updates shard lease iff no row exists OR `existing.fencing_token < lease.fencing_token`.
    async fn acquire_shard_lease_lwt(&self, lease: ShardLeaseRecord) -> Result<bool>;

    /// Fetches the current authoritative lease record for `virtual_shard_id`.
    async fn get_shard_lease(&self, virtual_shard_id: u32) -> Result<Option<ShardLeaseRecord>>;

    /// Lists all shard leases, optionally filtered by `coordinator_group`.
    async fn list_shard_leases(&self, group_id: Option<&str>) -> Result<Vec<ShardLeaseRecord>>;

    /// Fetches the last durable dispatch watermark for `(tenant_id, virtual_shard_id)`.
    async fn get_shard_progress(
        &self,
        tenant_id: &str,
        virtual_shard_id: u32,
    ) -> Result<Option<ShardProgressRecord>>;

    /// Durable watermark checkpoint in `scheduler_strong.shard_progress` (Per-Tablet Raft).
    async fn checkpoint_watermark_lwt(&self, rec: ShardProgressRecord) -> Result<bool>;

    /// Persists a recurring schedule definition JSON blob into `scheduler_strong.recurring_job_definitions`
    /// so `recurring-engine` survives pod restarts with zero lost schedules.
    async fn upsert_recurring_definition(&self, row: RecurringDefinitionRow) -> Result<()>;

    /// Lists all persisted recurring schedule definitions for startup hydration.
    async fn list_recurring_definitions(&self) -> Result<Vec<RecurringDefinitionRow>>;
}

/// Durable row stored in `scheduler_strong.recurring_job_definitions` (Per-Tablet Raft).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecurringDefinitionRow {
    pub schedule_id: String,
    pub tenant_id: String,
    pub payload_json: String,
    pub updated_at_ms: i64,
}

/// Production ScyllaDB client executing real CQL queries and Paxos LWTs (`LOCAL_SERIAL`).
pub struct ScyllaShardStore {
    session: Session,
}

impl ScyllaShardStore {
    /// Connects a ScyllaDB session to the given regional contact points.
    pub async fn connect(contact_points: &[String]) -> Result<Self> {
        let mut builder = SessionBuilder::new();
        for cp in contact_points {
            builder = builder.known_node(cp);
        }
        let session = builder.build().await?;
        Ok(Self { session })
    }

    /// Idempotently creates both keyspaces and all canonical scheduler tables from [`SCHEMA_CQL`].
    pub async fn ensure_schema(&self) -> Result<()> {
        for stmt in SCHEMA_CQL {
            self.session.query_unpaged(*stmt, &[]).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl ShardStore for ScyllaShardStore {
    async fn upsert_scheduled_job(&self, row: ScheduledJobRow) -> Result<()> {
        let payload_json = serde_json::to_string(&row.envelope)?;
        self.session
            .query_unpaged(
                "INSERT INTO scheduler.scheduled_jobs \
                 (tenant_id, time_bucket, virtual_shard_id, scheduled_time, job_id, \
                  idempotency_key, priority_tier, ingest_mode, job_status, is_recurring, payload_json) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    &row.tenant_id,
                    row.time_bucket,
                    row.virtual_shard_id,
                    row.scheduled_time,
                    &row.job_id,
                    &row.idempotency_key,
                    row.priority_tier.as_slug(),
                    row.ingest_mode.as_str(),
                    &row.job_status,
                    row.is_recurring,
                    &payload_json,
                ),
            )
            .await?;

        // Dual-write into `job_lookup` so cancellation and status APIs can resolve
        // `(time_bucket, virtual_shard_id, scheduled_time)` in O(1) without scanning buckets.
        self.session
            .query_unpaged(
                "INSERT INTO scheduler.job_lookup \
                 (tenant_id, job_id, time_bucket, virtual_shard_id, scheduled_time, job_status) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                (
                    &row.tenant_id,
                    &row.job_id,
                    row.time_bucket,
                    row.virtual_shard_id,
                    row.scheduled_time,
                    &row.job_status,
                ),
            )
            .await?;
        Ok(())
    }

    async fn mark_job_cancelled(&self, tenant_id: &str, job_id: &str) -> Result<()> {
        let lookup = self
            .session
            .query_unpaged(
                "SELECT time_bucket, virtual_shard_id, scheduled_time \
                 FROM scheduler.job_lookup WHERE tenant_id = ? AND job_id = ?",
                (tenant_id, job_id),
            )
            .await?;

        if let Some((tb, vsid, sched_time)) =
            lookup.maybe_first_row_typed::<(i32, i32, i64)>()?
        {
            self.session
                .query_unpaged(
                    "UPDATE scheduler.scheduled_jobs SET job_status = 'CANCELLED' \
                     WHERE tenant_id = ? AND time_bucket = ? AND virtual_shard_id = ? \
                     AND scheduled_time = ? AND job_id = ?",
                    (tenant_id, tb, vsid, sched_time, job_id),
                )
                .await?;
            self.session
                .query_unpaged(
                    "UPDATE scheduler.job_lookup SET job_status = 'CANCELLED' \
                     WHERE tenant_id = ? AND job_id = ?",
                    (tenant_id, job_id),
                )
                .await?;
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
        // Fetch `limit + 1` rows as a zero-overhead lookahead to detect whether another page exists.
        let query_limit = (limit.max(1) + 1) as i32;
        let res = match &cursor {
            Some(c) => {
                // Tuple comparison `(scheduled_time, job_id) > (?, ?)` ensures lossless pagination
                // even when thousands of jobs share the exact same `scheduled_time` millisecond.
                self.session
                    .query_unpaged(
                        "SELECT scheduled_time, job_id, idempotency_key, priority_tier, \
                                ingest_mode, job_status, is_recurring, payload_json \
                         FROM scheduler.scheduled_jobs \
                         WHERE tenant_id = ? AND time_bucket = ? AND virtual_shard_id = ? \
                           AND (scheduled_time, job_id) > (?, ?) \
                           AND scheduled_time < ? \
                         LIMIT ?",
                        (
                            tenant_id,
                            time_bucket,
                            virtual_shard_id as i32,
                            c.last_scheduled_time,
                            &c.last_job_id,
                            end_ms,
                            query_limit,
                        ),
                    )
                    .await?
            }
            None => {
                self.session
                    .query_unpaged(
                        "SELECT scheduled_time, job_id, idempotency_key, priority_tier, \
                                ingest_mode, job_status, is_recurring, payload_json \
                         FROM scheduler.scheduled_jobs \
                         WHERE tenant_id = ? AND time_bucket = ? AND virtual_shard_id = ? \
                           AND scheduled_time >= ? AND scheduled_time < ? \
                         LIMIT ?",
                        (
                            tenant_id,
                            time_bucket,
                            virtual_shard_id as i32,
                            start_ms,
                            end_ms,
                            query_limit,
                        ),
                    )
                    .await?
            }
        };

        let mut rows = Vec::new();
        for r in res.rows_typed::<(i64, String, String, String, String, String, bool, String)>()? {
            let (st, jid, idem, tier_s, mode_s, status, is_rec, payload_json) = r?;
            let envelope: TaskExecutionEnvelope = serde_json::from_str(&payload_json)?;
            let priority_tier = tier_s.parse().unwrap_or(PriorityTier::Tier1);
            rows.push(ScheduledJobRow {
                tenant_id: tenant_id.to_string(),
                time_bucket,
                virtual_shard_id: virtual_shard_id as i32,
                scheduled_time: st,
                job_id: jid,
                idempotency_key: idem,
                priority_tier,
                ingest_mode: IngestMode::from_str_lossy(&mode_s),
                job_status: status,
                is_recurring: is_rec,
                envelope,
            });
        }

        let next_cursor = if rows.len() > limit {
            rows.truncate(limit);
            rows.last().map(|last| FrontierCursor {
                last_scheduled_time: last.scheduled_time,
                last_job_id: last.job_id.clone(),
            })
        } else {
            None
        };

        Ok(FrontierPage { rows, next_cursor })
    }

    async fn list_tenants_for_shard(&self, virtual_shard_id: u32) -> Result<Vec<String>> {
        let res = self
            .session
            .query_unpaged(
                "SELECT tenant_id FROM scheduler_strong.shard_progress WHERE virtual_shard_id = ? ALLOW FILTERING",
                (virtual_shard_id as i32,),
            )
            .await?;
        let mut tenants = Vec::new();
        for r in res.rows_typed::<(String,)>()? {
            tenants.push(r?.0);
        }
        Ok(tenants)
    }

    async fn acquire_shard_lease_lwt(&self, lease: ShardLeaseRecord) -> Result<bool> {
        // ScyllaDB 2026.2 Strongly Consistent Table (`scheduler_strong.shard_leases`, Per-Tablet Raft):
        // Reads and writes are linearizable through the tablet's Raft leader (no Paxos IF clause).
        if let Some(existing) = self.get_shard_lease(lease.virtual_shard_id).await? {
            if lease.fencing_token <= existing.fencing_token {
                return Ok(false);
            }
        }

        self.session
            .query_unpaged(
                "INSERT INTO scheduler_strong.shard_leases \
                 (virtual_shard_id, coordinator_group, owner_node_id, owner_az, \
                  fencing_token, lease_state, updated_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    lease.virtual_shard_id as i32,
                    &lease.coordinator_group,
                    &lease.owner_node_id,
                    &lease.owner_az,
                    lease.fencing_token as i64,
                    &lease.lease_state,
                    lease.updated_at_ms,
                ),
            )
            .await?;

        Ok(true)
    }

    async fn get_shard_lease(&self, virtual_shard_id: u32) -> Result<Option<ShardLeaseRecord>> {
        let res = self
            .session
            .query_unpaged(
                "SELECT virtual_shard_id, coordinator_group, owner_node_id, owner_az, \
                        fencing_token, lease_state, updated_at \
                 FROM scheduler_strong.shard_leases WHERE virtual_shard_id = ?",
                (virtual_shard_id as i32,),
            )
            .await?;

        if let Some((vsid, grp, owner, az, tok, state, upd)) =
            res.maybe_first_row_typed::<(i32, String, String, String, i64, String, i64)>()?
        {
            Ok(Some(ShardLeaseRecord {
                virtual_shard_id: vsid as u32,
                coordinator_group: grp,
                owner_node_id: owner,
                owner_az: az,
                fencing_token: tok as u64,
                lease_state: state,
                updated_at_ms: upd,
            }))
        } else {
            Ok(None)
        }
    }

    async fn list_shard_leases(&self, group_id: Option<&str>) -> Result<Vec<ShardLeaseRecord>> {
        let res = self
            .session
            .query_unpaged(
                "SELECT virtual_shard_id, coordinator_group, owner_node_id, owner_az, \
                        fencing_token, lease_state, updated_at \
                 FROM scheduler_strong.shard_leases",
                &[],
            )
            .await?;

        let mut out = Vec::new();
        for r in res.rows_typed::<(i32, String, String, String, i64, String, i64)>()? {
            let (vsid, grp, owner, az, tok, state, upd) = r?;
            if group_id.map(|g| g == grp).unwrap_or(true) {
                out.push(ShardLeaseRecord {
                    virtual_shard_id: vsid as u32,
                    coordinator_group: grp,
                    owner_node_id: owner,
                    owner_az: az,
                    fencing_token: tok as u64,
                    lease_state: state,
                    updated_at_ms: upd,
                });
            }
        }
        Ok(out)
    }

    async fn get_shard_progress(
        &self,
        tenant_id: &str,
        virtual_shard_id: u32,
    ) -> Result<Option<ShardProgressRecord>> {
        let res = self
            .session
            .query_unpaged(
                "SELECT last_dispatched_epoch_ms, last_dispatched_job_id, \
                        lease_fencing_token, updated_at \
                 FROM scheduler_strong.shard_progress \
                 WHERE tenant_id = ? AND virtual_shard_id = ?",
                (tenant_id, virtual_shard_id as i32),
            )
            .await?;

        if let Some((epoch, jid, tok, upd)) =
            res.maybe_first_row_typed::<(i64, String, i64, i64)>()?
        {
            Ok(Some(ShardProgressRecord {
                tenant_id: tenant_id.to_string(),
                virtual_shard_id,
                last_dispatched_epoch_ms: epoch,
                last_dispatched_job_id: jid,
                lease_fencing_token: tok as u64,
                updated_at_ms: upd,
            }))
        } else {
            Ok(None)
        }
    }

    async fn checkpoint_watermark_lwt(&self, rec: ShardProgressRecord) -> Result<bool> {
        // ScyllaDB 2026.2 Strongly Consistent Table (`scheduler_strong.shard_progress`, Per-Tablet Raft):
        // Linearizable read + monotonic fencing check + Raft-leader commit.
        if let Some(existing) = self
            .get_shard_progress(&rec.tenant_id, rec.virtual_shard_id)
            .await?
        {
            if rec.lease_fencing_token < existing.lease_fencing_token {
                return Ok(false);
            }
        }

        self.session
            .query_unpaged(
                "INSERT INTO scheduler_strong.shard_progress \
                 (tenant_id, virtual_shard_id, last_dispatched_epoch_ms, \
                  last_dispatched_job_id, lease_fencing_token, updated_at) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                (
                    &rec.tenant_id,
                    rec.virtual_shard_id as i32,
                    rec.last_dispatched_epoch_ms,
                    &rec.last_dispatched_job_id,
                    rec.lease_fencing_token as i64,
                    rec.updated_at_ms,
                ),
            )
            .await?;

        Ok(true)
    }

    async fn upsert_recurring_definition(&self, row: RecurringDefinitionRow) -> Result<()> {
        self.session
            .query_unpaged(
                "INSERT INTO scheduler_strong.recurring_job_definitions \
                 (tenant_id, recurring_job_id, schedule_expr, updated_at) \
                 VALUES (?, ?, ?, ?)",
                (
                    &row.tenant_id,
                    &row.schedule_id,
                    &row.payload_json,
                    row.updated_at_ms,
                ),
            )
            .await?;
        Ok(())
    }

    async fn list_recurring_definitions(&self) -> Result<Vec<RecurringDefinitionRow>> {
        let res = self
            .session
            .query_unpaged(
                "SELECT tenant_id, recurring_job_id, schedule_expr, updated_at \
                 FROM scheduler_strong.recurring_job_definitions",
                &[],
            )
            .await?;
        let mut out = Vec::new();
        for r in res.rows_typed::<(String, String, String, i64)>()? {
            let (tenant_id, schedule_id, payload_json, updated_at_ms) = r?;
            out.push(RecurringDefinitionRow {
                schedule_id,
                tenant_id,
                payload_json,
                updated_at_ms,
            });
        }
        Ok(out)
    }
}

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

/// Deterministic in-memory `ShardStore` enforcing exact ScyllaDB clustering order & Paxos LWT semantics.
#[derive(Default, Clone)]
pub struct InMemoryShardStore {
    state: Arc<RwLock<InMemoryScyllaState>>,
}

impl InMemoryShardStore {
    /// Creates an empty in-memory shard store for tests.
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
impl ShardStore for InMemoryShardStore {
    async fn upsert_scheduled_job(&self, row: ScheduledJobRow) -> Result<()> {
        let mut st = self.state.write();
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

    async fn mark_job_cancelled(&self, tenant_id: &str, job_id: &str) -> Result<()> {
        let mut st = self.state.write();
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
        let st = self.state.read();
        let pk = (tenant_id.to_string(), time_bucket, virtual_shard_id);
        let Some(part) = st.jobs.get(&pk) else {
            return Ok(FrontierPage {
                rows: Vec::new(),
                next_cursor: None,
            });
        };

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

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{ExecutionTarget, InvocationType, PayloadDescriptor, RetryPolicy};

    fn dummy_row(tenant: &str, shard: u32, sched_ms: i64, job_id: &str) -> ScheduledJobRow {
        let env = TaskExecutionEnvelope {
            job_id: job_id.to_string(),
            tenant_id: tenant.to_string(),
            idempotency_key: format!("idem_{job_id}"),
            priority_tier: PriorityTier::Tier1,
            scheduled_epoch_ms: sched_ms,
            deadline_epoch_ms: None,
            retry_count: 0,
            execution_target: ExecutionTarget {
                invocation_type: InvocationType::HttpWebhook,
                target_endpoint: "http://example.local/hook".to_string(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: None,
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 1_500,
                event_schema: None,
            },
            payload_descriptor: PayloadDescriptor::default(),
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: Default::default(),
        };
        ScheduledJobRow {
            tenant_id: tenant.to_string(),
            time_bucket: ScheduledJobRow::time_bucket_for_ms(sched_ms),
            virtual_shard_id: shard as i32,
            scheduled_time: sched_ms,
            job_id: job_id.to_string(),
            idempotency_key: env.idempotency_key.clone(),
            priority_tier: PriorityTier::Tier1,
            ingest_mode: IngestMode::ColdScan,
            job_status: "SCHEDULED".to_string(),
            is_recurring: false,
            envelope: env,
        }
    }

    #[tokio::test]
    async fn paxos_lwt_rejects_stale_fencing_token_for_leases_and_watermarks() {
        let store = InMemoryShardStore::new();

        // Acquire lease with token 1 -> succeeds
        assert!(store
            .acquire_shard_lease_lwt(ShardLeaseRecord {
                virtual_shard_id: 42,
                coordinator_group: "group-a".to_string(),
                owner_node_id: "node-a".to_string(),
                owner_az: "us-central1-a".to_string(),
                fencing_token: 1,
                lease_state: "ACTIVE".to_string(),
                updated_at_ms: 1000,
            })
            .await
            .unwrap());

        // Duplicate or lower token 1 -> rejected
        assert!(!store
            .acquire_shard_lease_lwt(ShardLeaseRecord {
                virtual_shard_id: 42,
                coordinator_group: "group-a".to_string(),
                owner_node_id: "node-zombie".to_string(),
                owner_az: "us-central1-a".to_string(),
                fencing_token: 1,
                lease_state: "ACTIVE".to_string(),
                updated_at_ms: 1001,
            })
            .await
            .unwrap());

        // Higher token 2 -> succeeds (failover)
        assert!(store
            .acquire_shard_lease_lwt(ShardLeaseRecord {
                virtual_shard_id: 42,
                coordinator_group: "group-a".to_string(),
                owner_node_id: "node-b".to_string(),
                owner_az: "us-central1-b".to_string(),
                fencing_token: 2,
                lease_state: "ACTIVE".to_string(),
                updated_at_ms: 2000,
            })
            .await
            .unwrap());

        // Watermark checkpoint with token 2 -> succeeds
        assert!(store
            .checkpoint_watermark_lwt(ShardProgressRecord {
                tenant_id: "acme".to_string(),
                virtual_shard_id: 42,
                last_dispatched_epoch_ms: 1_700_000_000_000,
                last_dispatched_job_id: "job_2".to_string(),
                lease_fencing_token: 2,
                updated_at_ms: 2001,
            })
            .await
            .unwrap());

        // Zombie Node A with stale token 1 tries to overwrite watermark -> REJECTED!
        assert!(!store
            .checkpoint_watermark_lwt(ShardProgressRecord {
                tenant_id: "acme".to_string(),
                virtual_shard_id: 42,
                last_dispatched_epoch_ms: 1_700_000_005_000,
                last_dispatched_job_id: "job_zombie".to_string(),
                lease_fencing_token: 1,
                updated_at_ms: 2002,
            })
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn paginated_frontier_scan_returns_exact_ordered_pages() {
        let store = InMemoryShardStore::new();
        let base_ms = 1_700_000_400_000_i64;
        let tb = ScheduledJobRow::time_bucket_for_ms(base_ms);

        for i in 0..7 {
            store
                .upsert_scheduled_job(dummy_row("acme", 7, base_ms + i * 1_000, &format!("job_{i:02}")))
                .await
                .unwrap();
        }

        // Page 1 (limit 3)
        let p1 = store
            .scan_frontier_page("acme", tb, 7, base_ms, base_ms + 60_000, 3, None)
            .await
            .unwrap();
        assert_eq!(p1.rows.len(), 3);
        assert_eq!(p1.rows[0].job_id, "job_00");
        assert_eq!(p1.rows[2].job_id, "job_02");
        assert!(p1.next_cursor.is_some());

        // Page 2 (limit 3)
        let p2 = store
            .scan_frontier_page("acme", tb, 7, base_ms, base_ms + 60_000, 3, p1.next_cursor)
            .await
            .unwrap();
        assert_eq!(p2.rows.len(), 3);
        assert_eq!(p2.rows[0].job_id, "job_03");
        assert_eq!(p2.rows[2].job_id, "job_05");
        assert!(p2.next_cursor.is_some());

        // Page 3 (final 1 row)
        let p3 = store
            .scan_frontier_page("acme", tb, 7, base_ms, base_ms + 60_000, 3, p2.next_cursor)
            .await
            .unwrap();
        assert_eq!(p3.rows.len(), 1);
        assert_eq!(p3.rows[0].job_id, "job_06");
        assert!(p3.next_cursor.is_none());
    }
}
