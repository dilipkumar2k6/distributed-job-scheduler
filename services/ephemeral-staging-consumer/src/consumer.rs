//! Stateless Band 2 Ephemeral Staging Consumer handler (`jobs.staging.ephemeral` -> `StageTaskBatch`).
//!
//! **Triggered by**: Kafka records produced by `ingress-service` onto `jobs.staging.ephemeral`
//! (`kafka-realtime`, partitioned by `virtual_shard_id`) for Band 2 (`1s < Δt <= 10s`) jobs.
//!
//! **Pipeline (Section 6.1)**:
//! 1. `ingress-service` writes Band 2 tasks durably onto `jobs.staging.ephemeral` with zero
//!    ScyllaDB writes, keeping client `BatchSubmitJobs` latency sub-5ms.
//! 2. This stateless consumer pulls records from `jobs.staging.ephemeral`, groups them by
//!    `virtual_shard_id`, and pushes each shard batch via `StageTaskBatch` gRPC through the
//!    Shard-Aware Smart Load Balancer (`envoy-shard-router:15001`).
//! 3. Kafka consumer offsets are committed **strictly after** `StageTaskBatch` returns `OK`,
//!    preserving at-least-once durability while `scheduler-node`'s `insert_if_absent`
//!    deduplicates any `Now() - 10s` failover replays.

use anyhow::Result;
use common_types::EphemeralStagingMessage;
use ingress_service::scheduler_node_router::SchedulerNodeRouter;
use scheduler_node::feeders::{StageTaskBatchRequest, StageTaskItem};
use std::collections::HashMap;
use std::sync::Arc;

/// Stateless consumer forwarding Band 2 records from `jobs.staging.ephemeral` into
/// owning `scheduler-node` RAM timing wheels via Envoy Delta-xDS (`StageTaskBatch`).
pub struct EphemeralStagingConsumer {
    router: Arc<dyn SchedulerNodeRouter>,
}

impl EphemeralStagingConsumer {
    /// Creates a new Band 2 Ephemeral Staging Consumer backed by `router`.
    pub fn new(router: Arc<dyn SchedulerNodeRouter>) -> Self {
        Self { router }
    }

    /// Groups a batch of Band 2 records by `virtual_shard_id` and flushes one `StageTaskBatch`
    /// gRPC call per shard through the Shard-Aware Smart Load Balancer (`envoy-shard-router`).
    pub async fn process_batch(
        &self,
        messages: Vec<EphemeralStagingMessage>,
        now_ms: i64,
    ) -> Result<usize> {
        if messages.is_empty() {
            return Ok(0);
        }

        // Group records by `virtual_shard_id` so each shard owner receives one vectorized RPC.
        let mut by_shard: HashMap<u32, Vec<StageTaskItem>> = HashMap::new();
        let total = messages.len();
        for msg in messages {
            by_shard
                .entry(msg.virtual_shard_id)
                .or_default()
                .push(StageTaskItem {
                    is_recurring: msg.is_recurring,
                    envelope: msg.envelope,
                });
        }

        // Push each shard's batch through Envoy Delta-xDS (`x-virtual-shard-id` header routing).
        for (shard_id, tasks) in by_shard {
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
        }

        Ok(total)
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
            priority_tier: PriorityTier::Tier0,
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
    async fn stages_band2_messages_grouped_by_shard_via_xds_router() {
        let now_ms = 1_700_000_000_000_i64;
        let store = Arc::new(InMemoryTestShardStore::new());
        let redis = Arc::new(InMemoryTestLeaseStore::new());
        let kafka = Arc::new(InMemoryTestDispatchProducer::new());
        let xds = XdsControlPlane::new();

        // Register a scheduler node owning virtual shard 7 and publish its xDS route.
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
        node.shard_table.assign_shard(7, 1, ShardState::Active);
        xds.publish_upsert(vec![ShardRouteEntry {
            virtual_shard_id: 7,
            owner_node_id: "sched-a".to_string(),
            grpc_endpoint: "http://sched-a:50051".to_string(),
            owner_az: "us-central1-a".to_string(),
            fencing_token: 1,
        }]);

        let router = Arc::new(InMemoryTestSchedulerNodeRouter::with_xds(xds));
        router.register(node.clone());

        // Drain two Band 2 records for shard 7 and confirm both land in the node's timing wheel.
        let consumer = EphemeralStagingConsumer::new(router);
        let staged = consumer
            .process_batch(
                vec![
                    EphemeralStagingMessage {
                        virtual_shard_id: 7,
                        is_recurring: false,
                        envelope: mk_env("job-b2-1", now_ms + 3_000),
                    },
                    EphemeralStagingMessage {
                        virtual_shard_id: 7,
                        is_recurring: false,
                        envelope: mk_env("job-b2-2", now_ms + 5_000),
                    },
                ],
                now_ms,
            )
            .await
            .unwrap();

        assert_eq!(staged, 2);
        assert_eq!(node.wheel.staged_count(), 2);
    }
}
