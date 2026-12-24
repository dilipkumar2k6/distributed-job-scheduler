//! High-level `SchedulerNode` facade wiring together timing wheels, feeders,
//! shard ownership, Kafka dispatch, and graceful `PrepareHandoff` drains.

use crate::dispatcher::{DispatchReport, Dispatcher};
use crate::feeders::{LoaderEngine, LoaderReport, StageError, StageTaskBatchHandler, StageTaskBatchRequest, StageTaskBatchResponse};
use crate::shard_table::{ShardState, ShardTable};
use crate::wheel::HierarchicalTimingWheel;
use anyhow::Result;
use kafka_kit::producer::DispatchProducer;
use redis_kit::LeaseStore;
use scylla_kit::ShardStore;
use std::sync::Arc;
use std::time::Duration;

/// Complete in-process Scheduler Node orchestrator combining:
/// - `ShardTable` (1,500ms monotonic watchdog)
/// - `HierarchicalTimingWheel` (Wheel 0 10ms / Wheel 1 1s / Wheel 2 1m + dormant Wheel 3/4)
/// - `StageTaskBatchHandler` (Bands 2 & 3 push)
/// - `LoaderEngine` (Band 4 steady-state frontier + `< 2s` crash-recovery rehydration)
/// - `Dispatcher` (Kafka dispatch + WFQ shaper + recurring baton + 500ms Paxos LWT watermark)
pub struct SchedulerNode {
    pub node_id: String,
    pub availability_zone: String,
    pub shard_table: Arc<ShardTable>,
    pub store: Arc<dyn ShardStore>,
    pub wheel: Arc<HierarchicalTimingWheel>,
    pub stage_handler: Arc<StageTaskBatchHandler>,
    pub loader: Arc<LoaderEngine>,
    pub dispatcher: Arc<Dispatcher>,
}

impl SchedulerNode {
    /// Constructs a `SchedulerNode` and wires all internal components around shared
    /// `ShardTable`, `HierarchicalTimingWheel`, and storage/messaging backends.
    pub fn new(
        node_id: impl Into<String>,
        availability_zone: impl Into<String>,
        store: Arc<dyn ShardStore>,
        redis: Arc<dyn LeaseStore>,
        producer: Arc<dyn DispatchProducer>,
        watchdog_timeout: Duration,
        page_limit: usize,
        max_per_tenant_per_tick: usize,
    ) -> Self {
        // Wire shared ShardTable and HierarchicalTimingWheel into Dispatcher, Feeder 1, and Feeder 2.
        let node_id = node_id.into();
        let shard_table = Arc::new(ShardTable::new(node_id.clone(), watchdog_timeout));
        let wheel = Arc::new(HierarchicalTimingWheel::new());
        let dispatcher = Arc::new(Dispatcher::new(
            shard_table.clone(),
            store.clone(),
            producer,
            max_per_tenant_per_tick,
        ));
        let stage_handler = Arc::new(StageTaskBatchHandler::new(
            shard_table.clone(),
            wheel.clone(),
            store.clone(),
        ));
        let loader = Arc::new(LoaderEngine::new(
            shard_table.clone(),
            wheel.clone(),
            store.clone(),
            redis,
            dispatcher.clone(),
            page_limit,
        ));

        Self {
            node_id,
            availability_zone: availability_zone.into(),
            shard_table,
            store,
            wheel,
            stage_handler,
            loader,
            dispatcher,
        }
    }

    /// Stages a Band 2/3 push batch from Ingress into the local timing wheel.
    pub async fn stage_task_batch(
        &self,
        req: StageTaskBatchRequest,
        now_ms: i64,
    ) -> Result<StageTaskBatchResponse, StageError> {
        self.stage_handler.handle_batch(req, now_ms).await
    }

    /// Runs a single tick of Wheel 0 (10ms Tier 0) + Wheel 1 (1s), dispatches due tasks,
    /// and re-stages any WFQ-throttled tasks for the next tick.
    pub async fn tick_dispatch(&self, now_ms: i64) -> Result<DispatchReport> {
        // Pop both Wheel 0 (10ms Tier 0) and Wheel 1 (1s) due tasks, dispatch with WFQ
        // shaping, and re-insert any tenant-throttled tasks so they fire on the next tick.
        let mut due = self.wheel.pop_due_wheel0(now_ms);
        due.extend(self.wheel.pop_due_wheel1(now_ms));
        let (report, deferred) = self.dispatcher.dispatch_batch(due).await?;
        for task in deferred {
            self.wheel.insert_if_absent(task, now_ms);
        }
        Ok(report)
    }

    /// Runs a Band 4 steady-state sliding frontier scan for `(tenant_id, virtual_shard_id)`.
    pub async fn scan_steady_state_frontier(
        &self,
        tenant_id: &str,
        virtual_shard_id: u32,
        start_ms: i64,
        end_ms: i64,
        now_ms: i64,
    ) -> Result<LoaderReport> {
        self.loader
            .scan_steady_state_frontier(tenant_id, virtual_shard_id, start_ms, end_ms, now_ms)
            .await
    }

    /// Rehydrates `virtual_shard_id` from ScyllaDB after failover using the bumped `fencing_token`.
    pub async fn rehydrate_shard_after_failover(
        &self,
        virtual_shard_id: u32,
        fencing_token: u64,
        now_ms: i64,
        horizon_ms: i64,
    ) -> Result<LoaderReport> {
        self.loader
            .rehydrate_shard_after_failover(virtual_shard_id, fencing_token, now_ms, horizon_ms)
            .await
    }

    /// Graceful `PrepareHandoff` maintenance protocol:
    /// 1. Transitions shard to `Draining` (stops new pushes)
    /// 2. Finishes dispatching current due second
    /// 3. Flushes final Paxos LWT watermark to ScyllaDB `shard_progress`
    /// 4. Revokes shard locally so the receiving node takes over cleanly with zero dropped jobs.
    pub async fn prepare_handoff(&self, virtual_shard_id: u32, now_ms: i64) -> Result<DispatchReport> {
        // Dispatch already-due tasks first, then mark Draining to block new pushes,
        // flush the final Paxos LWT watermark so the successor resumes without gaps,
        // and finally revoke local ownership.
        let report = self.tick_dispatch(now_ms).await?;
        self.shard_table
            .set_state(virtual_shard_id, ShardState::Draining);
        let _ = self.dispatcher.flush_watermarks().await?;
        self.shard_table.revoke_shard(virtual_shard_id);
        Ok(report)
    }

    /// Synchronizes local shard ownership against authoritative ScyllaDB `scheduler_strong.shard_leases`.
    /// - Newly assigned shards (or bumped fencing tokens) trigger `RECOVERY` rehydration into RAM.
    /// - Shards reassigned away from this node are revoked locally.
    /// - Refreshes the 1,500ms monotonic watchdog when the lease store is reachable.
    pub async fn sync_owned_shards_from_store(
        &self,
        now_ms: i64,
        horizon_ms: i64,
    ) -> Result<usize> {
        // Fetch authoritative shard leases from ScyllaDB and refresh the 1,500ms monotonic watchdog.
        let leases = self.store.list_shard_leases(None).await?;
        self.shard_table.record_heartbeat_ack();

        // Collect all ACTIVE shard leases currently assigned to this node.
        let mut desired: std::collections::HashMap<u32, u64> = std::collections::HashMap::new();
        for lease in leases {
            if lease.owner_node_id == self.node_id && lease.lease_state == "ACTIVE" {
                desired.insert(lease.virtual_shard_id, lease.fencing_token);
            }
        }

        // Revoke any shard no longer leased to this node.
        for owned in self.shard_table.active_shards() {
            if !desired.contains_key(&owned.virtual_shard_id) {
                self.shard_table.revoke_shard(owned.virtual_shard_id);
            }
        }

        // Rehydrate any newly assigned shard or shard with a newer fencing token.
        let mut synced = 0usize;
        for (shard_id, token) in desired {
            let needs_rehydrate = match self.shard_table.active_token(shard_id) {
                Some(cur) => token > cur,
                None => true,
            };
            if needs_rehydrate {
                let _ = self
                    .rehydrate_shard_after_failover(shard_id, token, now_ms, horizon_ms)
                    .await?;
            }
            synced += 1;
        }
        Ok(synced)
    }

    /// Runs a steady-state Band 4 Frontier Loader sweep (`[now_ms, now_ms + lookahead_ms]`)
    /// across all shards currently owned by this node, streaming due Band 4 jobs into Wheel 1.
    pub async fn run_band4_frontier_sweep(
        &self,
        now_ms: i64,
        lookahead_ms: i64,
    ) -> Result<usize> {
        // Scan each active shard's tenants over `[now_ms, now_ms + lookahead_ms]` to pull
        // upcoming Band 4 jobs from ScyllaDB into the local timing wheel.
        let mut total_staged = 0usize;
        let end_ms = now_ms + lookahead_ms;
        for owned in self.shard_table.active_shards() {
            let tenants = self
                .store
                .list_tenants_for_shard(owned.virtual_shard_id)
                .await?;
            for tenant_id in tenants {
                let rep = self
                    .scan_steady_state_frontier(
                        &tenant_id,
                        owned.virtual_shard_id,
                        now_ms,
                        end_ms,
                        now_ms,
                    )
                    .await?;
                total_staged += rep.loaded_into_wheel;
            }
        }
        Ok(total_staged)
    }
}
