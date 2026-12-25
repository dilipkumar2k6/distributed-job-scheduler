//! Stateless Band 3 & Band 4 Buffered Ingestion Consumer handler (`jobs.ingress.buffered`).
//!
//! **Triggered by**: Kafka records produced by `ingress-service` onto `jobs.ingress.buffered`
//! (`kafka-bulk`, keyed by `tenant_id:job_id`) for Band 3 (`10s < Δt <= 30m`, `ACTIVE_PUSH`)
//! and Band 4 (`Δt > 30m`, `COLD_SCAN`) jobs.
//!
//! **Pipeline (Section 6.1)**:
//! 1. `ingress-service` buffers Band 3 & Band 4 jobs onto `jobs.ingress.buffered` to decouple
//!    client `BatchSubmitJobs` tail latency from ScyllaDB write spikes.
//! 2. This stateless consumer drains `jobs.ingress.buffered`, durably persists every row into
//!    ScyllaDB (`scheduled_jobs` + `job_lookup`), and for Band 3 (`ACTIVE_PUSH`) pushes tasks
//!    via `StageTaskBatch` gRPC through Envoy Delta-xDS (`envoy-shard-router:15001`).
//! 3. Band 4 (`COLD_SCAN`) tasks remain solely on ScyllaDB NVMe until pulled by the owning
//!    node's Band 4 Frontier Loader at `T - 30m` (zero Scheduler Node RAM pressure).
//! 4. Kafka offsets are committed **strictly after** ScyllaDB persistence (and Band 3 staging)
//!    succeed, guaranteeing zero lost jobs on pod restarts.

use anyhow::Result;
use common_types::{BufferedIngressRecord, IngestMode};
use ingress_service::scheduler_node_router::SchedulerNodeRouter;
use scheduler_node::feeders::{StageTaskBatchRequest, StageTaskItem};
use scylla_kit::{ScheduledJobRow, ShardStore};
use std::collections::HashMap;
use std::sync::Arc;

/// Summary counters returned by [`BufferedIngestionConsumer::process_batch`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BufferedIngestionReport {
    pub persisted_scylla: usize,
    pub staged_band3: usize,
}

/// Stateless consumer persisting Band 3/4 records from `jobs.ingress.buffered` into ScyllaDB
/// and staging Band 3 (`ACTIVE_PUSH`) records into owning `scheduler-node` pods via Envoy xDS.
pub struct BufferedIngestionConsumer {
    store: Arc<dyn ShardStore>,
    router: Arc<dyn SchedulerNodeRouter>,
}

impl BufferedIngestionConsumer {
    /// Creates a new Band 3/4 Buffered Ingestion Consumer.
    pub fn new(store: Arc<dyn ShardStore>, router: Arc<dyn SchedulerNodeRouter>) -> Self {
        Self { store, router }
    }

    /// Persists every record in `records` to ScyllaDB (`scheduled_jobs` + `job_lookup`), then
    /// flushes one batched `StageTaskBatch` gRPC per shard for Band 3 (`IngestMode::ActivePush`)
    /// items only. Band 4 (`IngestMode::ColdScan`) items remain on ScyllaDB NVMe.
    pub async fn process_batch(
        &self,
        records: Vec<BufferedIngressRecord>,
        now_ms: i64,
    ) -> Result<BufferedIngestionReport> {
        let mut report = BufferedIngestionReport::default();
        if records.is_empty() {
            return Ok(report);
        }

        // Step 1: Durably persist all Band 3 & Band 4 rows to ScyllaDB and collect Band 3 pushes.
        let mut band3_by_shard: HashMap<u32, Vec<StageTaskItem>> = HashMap::new();
        for rec in records {
            let row = ScheduledJobRow {
                tenant_id: rec.envelope.tenant_id.clone(),
                time_bucket: ScheduledJobRow::time_bucket_for_ms(rec.envelope.scheduled_epoch_ms),
                virtual_shard_id: rec.virtual_shard_id as i32,
                scheduled_time: rec.envelope.scheduled_epoch_ms,
                job_id: rec.envelope.job_id.clone(),
                idempotency_key: rec.envelope.idempotency_key.clone(),
                priority_tier: rec.envelope.priority_tier,
                ingest_mode: rec.ingest_mode,
                job_status: "SCHEDULED".to_string(),
                is_recurring: rec.is_recurring,
                envelope: rec.envelope.clone(),
            };
            self.store.upsert_scheduled_job(row).await?;
            report.persisted_scylla += 1;

            // Only Band 3 (ACTIVE_PUSH) is pushed into Scheduler Node RAM; Band 4 (COLD_SCAN)
            // stays durably on ScyllaDB NVMe until the Band 4 Frontier Loader pulls it at T - 30m.
            if rec.ingest_mode == IngestMode::ActivePush {
                band3_by_shard
                    .entry(rec.virtual_shard_id)
                    .or_default()
                    .push(StageTaskItem {
                        is_recurring: rec.is_recurring,
                        envelope: rec.envelope,
                    });
            }
        }

        // Step 2: Flush grouped Band 3 tasks via Envoy Delta-xDS (`x-virtual-shard-id` routing).
        for (shard_id, tasks) in band3_by_shard {
            let count = tasks.len();
            self.router
                .stage_batch(
                    StageTaskBatchRequest {
                        virtual_shard_id: shard_id,
                        fencing_token: 0,
                        tasks,
                    },
                    now_ms,
                )
                .await?;
            report.staged_band3 += count;
        }

        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{
        DataResidency, ExecutionTarget, InvocationType, PayloadDescriptor, PriorityTier,
        RetryPolicy, TaskExecutionEnvelope,
    };
    use ingress_service::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter;
    use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
    use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
    use scheduler_coordinator::xds_server::{ShardRouteEntry, XdsControlPlane};
    use scheduler_node::node::SchedulerNode;
    use scheduler_node::shard_table::ShardState;
    use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
    use std::time::Duration;

    fn mk_env(job_id: &str, scheduled_epoch_ms: i64) -> TaskExecutionEnvelope {
        TaskExecutionEnvelope {
            job_id: job_id.to_string(),
            tenant_id: "tenant-a".to_string(),
            idempotency_key: format!("idem-{job_id}"),
            priority_tier: PriorityTier::Tier1,
            scheduled_epoch_ms,
            deadline_epoch_ms: None,
            retry_count: 0,
            execution_target: ExecutionTarget {
                invocation_type: InvocationType::HttpWebhook,
                target_endpoint: "http://example.internal/hook".to_string(),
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
            data_residency: DataResidency::Us,
        }
    }

    #[tokio::test]
    async fn persists_band3_and_band4_to_scylla_and_stages_only_band3() {
        let now_ms = 1_700_000_000_000_i64;
        let store = Arc::new(InMemoryTestShardStore::new());
        let redis = Arc::new(InMemoryTestLeaseStore::new());
        let kafka = Arc::new(InMemoryTestDispatchProducer::new());
        let xds = XdsControlPlane::new();

        // Register a scheduler node owning virtual shard 3 and publish its xDS route.
        let node = Arc::new(SchedulerNode::new(
            "sched-a",
            "us-central1-a",
            store.clone(),
            redis,
            kafka,
            Duration::from_millis(1_500),
            100,
            100,
        ));
        node.shard_table.assign_shard(3, 1, ShardState::Active);
        xds.publish_upsert(vec![ShardRouteEntry {
            virtual_shard_id: 3,
            owner_node_id: "sched-a".to_string(),
            grpc_endpoint: "http://sched-a:50051".to_string(),
            owner_az: "us-central1-a".to_string(),
            fencing_token: 1,
        }]);

        let router = Arc::new(InMemoryTestSchedulerNodeRouter::with_xds(xds));
        router.register(node.clone());

        // Process one Band 3 (ACTIVE_PUSH) and one Band 4 (COLD_SCAN) record.
        let consumer = BufferedIngestionConsumer::new(store.clone(), router);
        let report = consumer
            .process_batch(
                vec![
                    BufferedIngressRecord {
                        virtual_shard_id: 3,
                        ingest_mode: IngestMode::ActivePush,
                        is_recurring: false,
                        envelope: mk_env("job-b3", now_ms + 60_000),
                    },
                    BufferedIngressRecord {
                        virtual_shard_id: 3,
                        ingest_mode: IngestMode::ColdScan,
                        is_recurring: false,
                        envelope: mk_env("job-b4", now_ms + 3_600_000),
                    },
                ],
                now_ms,
            )
            .await
            .unwrap();

        // Both persisted to ScyllaDB; ONLY Band 3 staged in Scheduler Node RAM.
        assert_eq!(report.persisted_scylla, 2);
        assert_eq!(report.staged_band3, 1);
        assert_eq!(node.wheel.staged_count(), 1);
        assert!(store.get_scheduled_job("tenant-a", "job-b3").is_some());
        assert!(store.get_scheduled_job("tenant-a", "job-b4").is_some());
    }
}
