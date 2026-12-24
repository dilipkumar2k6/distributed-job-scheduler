//! Dual-feeder ingestion pipeline for the Scheduler Node timing wheel.
//!
//! - **Feeder 1 (`StageTaskBatchHandler`)**: Accepts low-latency Band 2 (`< 60s`) and
//!   Band 3 (`1m–1h`) pushes from Ingress with fencing-token validation and O(1) dedup.
//! - **Feeder 2 (`LoaderEngine`)**: Runs cursor-paginated Band 4 steady-state frontier
//!   scans and `< 2s` crash-recovery rehydration with `scheduler-idemp-redis` pre-filtering.

use crate::dispatcher::Dispatcher;
use crate::shard_table::{ShardState, ShardTable};
use crate::wheel::{HierarchicalTimingWheel, StagedTask};
use anyhow::Result;
use common_types::TaskExecutionEnvelope;
use redis_kit::{LeaseStore, RecoveryPrefilterStatus};
use scylla_kit::{IngestMode, ScheduledJobRow, ShardStore};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Batch push request from Ingress (`BatchSubmitJobs`) for Band 2 (< 60s) & Band 3 (1m–1h) jobs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageTaskBatchRequest {
    pub virtual_shard_id: u32,
    pub fencing_token: u64,
    pub tasks: Vec<StageTaskItem>,
}

/// Single task item within a `StageTaskBatchRequest`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageTaskItem {
    pub is_recurring: bool,
    pub envelope: TaskExecutionEnvelope,
}

/// Acknowledgement returned to Ingress after staging a batch into the timing wheel.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageTaskBatchResponse {
    pub staged_count: usize,
    pub deduplicated_count: usize,
    pub accepted_token: u64,
}

/// Rejection reasons returned when a node cannot accept a `StageTaskBatchRequest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StageError {
    NotOwner {
        virtual_shard_id: u32,
        current_owner_hint: Option<String>,
        current_token_hint: Option<u64>,
    },
    StaleFencingToken {
        virtual_shard_id: u32,
        provided_token: u64,
        current_owner_hint: String,
        current_token_hint: u64,
    },
    WatchdogExpired,
}

/// Feeder 1: Hosted `StageTaskBatch` push handler (Bands 2 & 3).
pub struct StageTaskBatchHandler {
    shard_table: Arc<ShardTable>,
    wheel: Arc<HierarchicalTimingWheel>,
    store: Arc<dyn ShardStore>,
}

impl StageTaskBatchHandler {
    /// Creates a push-staging handler wired to the node's `ShardTable`, wheel, and ScyllaDB store.
    pub fn new(
        shard_table: Arc<ShardTable>,
        wheel: Arc<HierarchicalTimingWheel>,
        store: Arc<dyn ShardStore>,
    ) -> Self {
        Self {
            shard_table,
            wheel,
            store,
        }
    }

    /// Validates watchdog liveness, shard ownership, and fencing-token monotonicity,
    /// then inserts each task into the timing wheel with per-shard deduplication.
    pub async fn handle_batch(
        &self,
        req: StageTaskBatchRequest,
        now_ms: i64,
    ) -> Result<StageTaskBatchResponse, StageError> {
        // Reject immediately if the 1.5s monotonic watchdog has expired; this node is
        // partitioned from the Coordinator and must not accept new work.
        if !self.shard_table.is_watchdog_alive() {
            return Err(StageError::WatchdogExpired);
        }

        // If we do not own the shard, query ScyllaDB for an authoritative owner/token hint
        // so Ingress can fast-redirect without waiting for Envoy xDS convergence.
        let Some(owned) = self.shard_table.get(req.virtual_shard_id) else {
            let hint = self
                .store
                .get_shard_lease(req.virtual_shard_id)
                .await
                .ok()
                .flatten();
            return Err(StageError::NotOwner {
                virtual_shard_id: req.virtual_shard_id,
                current_owner_hint: hint.as_ref().map(|h| h.owner_node_id.clone()),
                current_token_hint: hint.map(|h| h.fencing_token),
            });
        };

        // Refuse pushes when the shard is Draining or Revoked (only Active/Loading may accept).
        if owned.state != ShardState::Active && owned.state != ShardState::Loading {
            return Err(StageError::NotOwner {
                virtual_shard_id: req.virtual_shard_id,
                current_owner_hint: None,
                current_token_hint: Some(owned.fencing_token),
            });
        }

        // Reject stale fencing tokens (caller has outdated routing metadata) while allowing
        // `>=` so pushes carrying the current or newly bumped token succeed during handoff.
        if req.fencing_token < owned.fencing_token {
            return Err(StageError::StaleFencingToken {
                virtual_shard_id: req.virtual_shard_id,
                provided_token: req.fencing_token,
                current_owner_hint: self.shard_table.node_id().to_string(),
                current_token_hint: owned.fencing_token,
            });
        }

        // Stage each task into the timing wheel with O(1) per-shard deduplication.
        let mut staged = 0usize;
        let mut deduped = 0usize;
        for item in req.tasks {
            let inserted = self.wheel.insert_if_absent(
                StagedTask {
                    virtual_shard_id: req.virtual_shard_id,
                    is_recurring: item.is_recurring,
                    envelope: item.envelope,
                },
                now_ms,
            );
            if inserted {
                staged += 1;
            } else {
                deduped += 1;
            }
        }

        Ok(StageTaskBatchResponse {
            staged_count: staged,
            deduplicated_count: deduped,
            accepted_token: owned.fencing_token,
        })
    }
}

/// Summary returned by steady-state frontier scan or crash-recovery rehydration.
#[derive(Debug, Default, Clone)]
pub struct LoaderReport {
    pub scanned_rows: usize,
    pub loaded_into_wheel: usize,
    pub skipped_active_push: usize,
    pub skipped_cancelled: usize,
    pub skipped_terminal_or_active_lease: usize,
    pub overdue_dispatched: usize,
    pub pages_fetched: usize,
}

/// Feeder 2: In-Process Band 4 Sliding Frontier Loader + `< 2s` Crash-Recovery Rehydration Engine.
pub struct LoaderEngine {
    shard_table: Arc<ShardTable>,
    wheel: Arc<HierarchicalTimingWheel>,
    store: Arc<dyn ShardStore>,
    redis: Arc<dyn LeaseStore>,
    dispatcher: Arc<Dispatcher>,
    page_limit: usize,
}

impl LoaderEngine {
    /// Creates a frontier & recovery loader with bounded cursor pagination (`page_limit >= 1`).
    pub fn new(
        shard_table: Arc<ShardTable>,
        wheel: Arc<HierarchicalTimingWheel>,
        store: Arc<dyn ShardStore>,
        redis: Arc<dyn LeaseStore>,
        dispatcher: Arc<Dispatcher>,
        page_limit: usize,
    ) -> Self {
        Self {
            shard_table,
            wheel,
            store,
            redis,
            dispatcher,
            page_limit: page_limit.max(1),
        }
    }

    /// Steady-state Band 4 sliding frontier scan (`[frontier_start_ms, frontier_end_ms)`):
    /// - Cursor-paginated (`LIMIT 5000` in prod)
    /// - Skips `IngestMode::ActivePush` rows in memory (already pushed via Band 3)
    /// - Skips `CANCELLED` rows
    /// - Inserts remaining rows via `insert_if_absent()`
    pub async fn scan_steady_state_frontier(
        &self,
        tenant_id: &str,
        virtual_shard_id: u32,
        frontier_start_ms: i64,
        frontier_end_ms: i64,
        now_ms: i64,
    ) -> Result<LoaderReport> {
        let mut report = LoaderReport::default();
        // Bail out early if this node no longer holds an active lease/watchdog for the shard.
        if self.shard_table.active_token(virtual_shard_id).is_none() {
            return Ok(report);
        }

        // Iterate across ScyllaDB hourly time_buckets covering the frontier window so
        // partition scans remain bounded and never trigger cross-partition full-table scans.
        let start_bucket = ScheduledJobRow::time_bucket_for_ms(frontier_start_ms);
        let end_bucket = ScheduledJobRow::time_bucket_for_ms((frontier_end_ms - 1).max(frontier_start_ms));

        for tb in start_bucket..=end_bucket {
            // Cursor-paginate through each hourly bucket and stage non-cancelled Band 4 rows.
            let mut cursor = None;
            loop {
                let page = self
                    .store
                    .scan_frontier_page(
                        tenant_id,
                        tb,
                        virtual_shard_id,
                        frontier_start_ms,
                        frontier_end_ms,
                        self.page_limit,
                        cursor,
                    )
                    .await?;
                report.pages_fetched += 1;

                for row in page.rows {
                    report.scanned_rows += 1;
                    if row.job_status == "CANCELLED" {
                        report.skipped_cancelled += 1;
                        continue;
                    }
                    // In steady-state Band 4 scans, skip ActivePush rows because Ingress
                    // already pushed them directly into RAM (Bands 2 & 3), avoiding duplicate work.
                    if row.ingest_mode == IngestMode::ActivePush {
                        report.skipped_active_push += 1;
                        continue;
                    }
                    let inserted = self.wheel.insert_if_absent(
                        StagedTask {
                            virtual_shard_id,
                            is_recurring: row.is_recurring,
                            envelope: row.envelope,
                        },
                        now_ms,
                    );
                    if inserted {
                        report.loaded_into_wheel += 1;
                    }
                }

                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
        }

        Ok(report)
    }

    /// Crash-Recovery Rehydration (`< 2s` failover takeover):
    /// 1. Marks shard `Loading` with new `fencing_token` (`τ + 1`)
    /// 2. Reads `shard_progress` watermark (`T_watermark`) for every tenant on this shard
    /// 3. Scans `[T_watermark, T_now + 1h)` (including `ACTIVE_PUSH` rows because old RAM died!)
    /// 4. Splits rows into:
    ///    - **Future Zone (`> T_now + 10s`)**: loaded directly into Wheel 2/1
    ///    - **Vulnerability Window (`[T_watermark, T_now + 10s]`)**: pre-filtered against
    ///      `scheduler-idemp-redis` (`cancelled:`, active `lease:`, `job:term:`, `idemp:`)
    ///      - If `Clear` and `scheduled_time <= T_now` -> immediate Overdue catch-up dispatch!
    ///      - If `Clear` and `scheduled_time > T_now` -> staged into Wheel 0/1!
    /// 5. Transitions shard to `Active`.
    pub async fn rehydrate_shard_after_failover(
        &self,
        virtual_shard_id: u32,
        fencing_token: u64,
        now_ms: i64,
        horizon_ms: i64,
    ) -> Result<LoaderReport> {
        let mut report = LoaderReport::default();
        // Enter `Loading` first so `StageTaskBatch` can accept concurrent Band 2/3 pushes
        // with the new fencing token while historical rows are rehydrated from ScyllaDB.
        self.shard_table
            .assign_shard(virtual_shard_id, fencing_token, ShardState::Loading);

        let tenants = self.store.list_tenants_for_shard(virtual_shard_id).await?;
        // Tasks within `[T_watermark, T_now + 10s]` fall inside the Vulnerability Window:
        // they might have been dispatched by the dead node just before its last 500ms watermark.
        let vulnerability_cutoff_ms = now_ms + 10_000;
        let end_ms = now_ms + horizon_ms;

        for tenant_id in tenants {
            // Resume from the last durable Paxos LWT watermark; if no watermark exists yet
            // (brand-new shard/tenant), look back 60s to catch any recent uncheckpointed jobs.
            let start_ms = match self
                .store
                .get_shard_progress(&tenant_id, virtual_shard_id)
                .await?
            {
                Some(prog) => prog.last_dispatched_epoch_ms,
                None => now_ms - 60_000,
            };

            let start_bucket = ScheduledJobRow::time_bucket_for_ms(start_ms);
            let end_bucket = ScheduledJobRow::time_bucket_for_ms(end_ms);

            for tb in start_bucket..=end_bucket {
                let mut cursor = None;
                loop {
                    let page = self
                        .store
                        .scan_frontier_page(
                            &tenant_id,
                            tb,
                            virtual_shard_id,
                            start_ms,
                            end_ms,
                            self.page_limit,
                            cursor,
                        )
                        .await?;
                    report.pages_fetched += 1;

                    for row in page.rows {
                        report.scanned_rows += 1;
                        if row.job_status == "CANCELLED" {
                            report.skipped_cancelled += 1;
                            continue;
                        }

                        // Unlike steady-state Band 4 scans, crash recovery MUST NOT skip
                        // `IngestMode::ActivePush` rows because the crashed owner's RAM wheel is gone.
                        if row.scheduled_time <= vulnerability_cutoff_ms {
                            // Vulnerability Window: pre-filter via scheduler-idemp-redis to avoid
                            // re-dispatching jobs that are already completed, cancelled, or leased.
                            match self
                                .redis
                                .check_recovery_prefilter(
                                    &row.job_id,
                                    &row.tenant_id,
                                    &row.idempotency_key,
                                )
                                .await?
                            {
                                RecoveryPrefilterStatus::Cancelled => {
                                    report.skipped_cancelled += 1;
                                    continue;
                                }
                                RecoveryPrefilterStatus::ActiveLease
                                | RecoveryPrefilterStatus::Terminal => {
                                    report.skipped_terminal_or_active_lease += 1;
                                    continue;
                                }
                                RecoveryPrefilterStatus::Clear => {}
                            }

                            let staged = StagedTask {
                                virtual_shard_id,
                                is_recurring: row.is_recurring,
                                envelope: row.envelope,
                            };

                            if row.scheduled_time <= now_ms {
                                // Overdue catch-up: dispatch immediately with bumped fencing token
                                self.dispatcher.dispatch_single(&staged, fencing_token).await?;
                                report.overdue_dispatched += 1;
                            } else if self.wheel.insert_if_absent(staged, now_ms) {
                                report.loaded_into_wheel += 1;
                            }
                        } else {
                            // Future Zone (> T_now + 10s): load directly into wheel
                            let staged = StagedTask {
                                virtual_shard_id,
                                is_recurring: row.is_recurring,
                                envelope: row.envelope,
                            };
                            if self.wheel.insert_if_absent(staged, now_ms) {
                                report.loaded_into_wheel += 1;
                            }
                        }
                    }

                    cursor = page.next_cursor;
                    if cursor.is_none() {
                        break;
                    }
                }
            }
        }

        // All tenants and hourly buckets are rehydrated; mark the shard Active for normal dispatch.
        self.shard_table
            .set_state(virtual_shard_id, ShardState::Active);
        Ok(report)
    }
}
