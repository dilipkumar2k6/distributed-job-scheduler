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
    pub wheel: Arc<HierarchicalTimingWheel>,
    pub stage_handler: Arc<StageTaskBatchHandler>,
    pub loader: Arc<LoaderEngine>,
    pub dispatcher: Arc<Dispatcher>,
}

impl SchedulerNode {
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
            store,
            redis,
            dispatcher.clone(),
            page_limit,
        ));

        Self {
            node_id,
            availability_zone: availability_zone.into(),
            shard_table,
            wheel,
            stage_handler,
            loader,
            dispatcher,
        }
    }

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
        let mut due = self.wheel.pop_due_wheel0(now_ms);
        due.extend(self.wheel.pop_due_wheel1(now_ms));
        let (report, deferred) = self.dispatcher.dispatch_batch(due).await?;
        for task in deferred {
            self.wheel.insert_if_absent(task, now_ms);
        }
        Ok(report)
    }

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
        let report = self.tick_dispatch(now_ms).await?;
        self.shard_table
            .set_state(virtual_shard_id, ShardState::Draining);
        let _ = self.dispatcher.flush_watermarks().await?;
        self.shard_table.revoke_shard(virtual_shard_id);
        Ok(report)
    }
}
