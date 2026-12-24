//! `BatchSubmitJobs` service implementation (`IngressService::submit_public_batch` and
//! `IngressService::submit_batch`).
//!
//! Enforces per-region Data Sovereignty fences, atomic edge idempotency, tenant priority clamping,
//! >2 KB Claim-Check payload offloading, and 4-band temporal horizon routing across Kafka, ScyllaDB,
//! and Scheduler Nodes (via Envoy Delta-xDS shard routes).

use crate::ingress_models::{HorizonBand, SubmitJobItem, SubmitJobResult};
use crate::ingress_service::IngressService;
use anyhow::{anyhow, Result};
use common_types::{
    DataResidency, JobLifecycleState, LifecycleEvent, PayloadDescriptor, PriorityTier,
    TaskExecutionEnvelope, INLINE_PAYLOAD_MAX_BYTES,
};
use scheduler_node::feeders::{StageTaskBatchRequest, StageTaskItem};
use scylla_kit::{IngestMode, ScheduledJobRow};
use std::collections::HashMap;

impl IngressService {

    /// Public HTTP `BatchSubmitJobs` entrypoint (`POST /v1/jobs/batchSubmit`).
    ///
    /// Security & Sovereignty Invariant: Strips `data_residency` unconditionally so
    /// `tenant_policies` remains the sole authoritative source of truth for Data Sovereignty
    /// fencing. `job_id` is not accepted on `SubmitJobItem` at all—it is always minted server-side.
    pub async fn submit_public_batch(
        &self,
        mut items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        // Strip client-supplied data_residency so tenants cannot downgrade their own sovereignty fence.
        for item in &mut items {
            item.data_residency = None;
        }
        self.submit_batch(items, now_ms).await
    }

    /// Core `BatchSubmitJobs` entrypoint: validates sovereignty, mints server-side `job_id`
    /// (`UUIDv7` for regular jobs; deterministic `UUIDv5` for recurring jobs), checks edge
    /// idempotency, clamps tier, offloads >2KB payloads via Claim-Check, routes across Bands 1–4,
    /// and emits `SUBMITTED` lifecycle events.
    pub async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        let mut results = Vec::with_capacity(items.len());
        // Group Band 2/3 pushes by `(virtual_shard_id)` for batched staging RPCs
        let mut pending_pushes: HashMap<u32, Vec<StageTaskItem>> = HashMap::new();

        for item in items {
            // Hard Data Sovereignty Fence: validate residency BEFORE any Redis, S3, ScyllaDB, or
            // Kafka write so regulated EU/US payloads never touch infrastructure outside their jurisdiction.
            let effective_residency = item.data_residency.unwrap_or_else(|| {
                self.tenant_policies
                    .get(&item.tenant_id)
                    .map(|p| p.data_residency)
                    .unwrap_or(DataResidency::Global)
            });
            if !effective_residency.allows_region(&self.local_region) {
                return Err(anyhow!(
                    "SOVEREIGNTY_VIOLATION: tenant '{}' requires {:?} residency (allowed: {:?}), rejected by local region '{}'",
                    item.tenant_id,
                    effective_residency,
                    effective_residency.failover_regions(),
                    self.local_region
                ));
            }

            // Server-side `job_id` minting + atomic edge idempotency claim (24h TTL):
            // - Regular jobs: time-ordered UUIDv7 (`job_<uuidv7>`).
            // - Recurring child jobs: deterministic UUIDv5 (`job_rec_<uuidv5>`) derived from
            //   `(parent_job_id, scheduled_epoch_ms)` so long-horizon reconciler retries remain
            //   idempotent at ScyllaDB's primary key even past Edge Redis TTL.
            let candidate_job_id = match (item.is_recurring, item.parent_job_id.as_deref()) {
                (true, Some(parent_id)) => {
                    TaskExecutionEnvelope::mint_recurring_job_id(parent_id, item.scheduled_epoch_ms)
                }
                _ => TaskExecutionEnvelope::mint_job_id(),
            };
            let (job_id, deduplicated) = self
                .edge_store
                .claim_or_get_idempotency(
                    &item.tenant_id,
                    &item.idempotency_key,
                    &candidate_job_id,
                    86_400,
                )
                .await?;
            if deduplicated {
                // Return the original job_id without re-writing to ScyllaDB, S3, or Kafka.
                let shard = self.compute_virtual_shard(&item.tenant_id, &job_id);
                let (tier, clamped) = self.clamp_tier(&item.tenant_id, item.requested_tier);
                results.push(SubmitJobResult {
                    job_id,
                    virtual_shard_id: shard,
                    assigned_tier: tier,
                    clamped,
                    band: HorizonBand::classify(item.scheduled_epoch_ms, now_ms),
                    deduplicated: true,
                    claim_check_uri: None,
                });
                continue;
            }

            // Enforce per-tenant priority quota clamping, assign deterministic virtual shard,
            // and classify the job into its execution horizon band (Bands 1–4).
            let (assigned_tier, clamped) = self.clamp_tier(&item.tenant_id, item.requested_tier);
            let virtual_shard_id = self.compute_virtual_shard(&item.tenant_id, &job_id);
            let band = HorizonBand::classify(item.scheduled_epoch_ms, now_ms);

            // Payload Claim-Check offload if > 2 KB: keeps Kafka records and Scheduler Node RAM
            // wheels compact and predictable by storing large blobs in regional S3/MinIO.
            let (payload_descriptor, claim_check_uri) =
                if item.payload_bytes.len() > INLINE_PAYLOAD_MAX_BYTES {
                    let uri = self
                        .claim_check
                        .put_payload(&item.tenant_id, &job_id, &item.payload_bytes)
                        .await?;
                    (
                        PayloadDescriptor {
                            inline_payload: None,
                            claim_check_uri: Some(uri.clone()),
                            content_type: "application/octet-stream".to_string(),
                        },
                        Some(uri),
                    )
                } else {
                    (
                        PayloadDescriptor {
                            inline_payload: if item.payload_bytes.is_empty() {
                                None
                            } else {
                                Some(item.payload_bytes)
                            },
                            claim_check_uri: None,
                            content_type: "application/json".to_string(),
                        },
                        None,
                    )
                };

            // Assemble the self-describing execution envelope carried across ScyllaDB, timing wheels, and Kafka.
            let envelope = TaskExecutionEnvelope {
                job_id: job_id.clone(),
                tenant_id: item.tenant_id.clone(),
                idempotency_key: item.idempotency_key.clone(),
                priority_tier: assigned_tier,
                scheduled_epoch_ms: item.scheduled_epoch_ms,
                deadline_epoch_ms: item.deadline_epoch_ms,
                retry_count: 0,
                execution_target: item.execution_target,
                payload_descriptor,
                retry_policy: item.retry_policy,
                traceparent: None,
                tracestate: None,
                parent_job_id: item.parent_job_id,
                data_residency: effective_residency,
            };

            // Write a 10s Read-After-Write (RAW) status entry into shared regional `scheduler-edge-redis`
            // so any ingress pod across all 3 AZs observes SUBMITTED + priority_tier immediately
            // without keeping unbounded per-job state in local pod RAM.
            let raw_json = serde_json::json!({
                "job_id": job_id,
                "tenant_id": item.tenant_id,
                "status": "SUBMITTED",
                "virtual_shard_id": virtual_shard_id,
                "priority_tier": assigned_tier,
                "scheduled_epoch_ms": item.scheduled_epoch_ms,
            })
            .to_string();
            self.edge_store
                .put_raw_status(&item.tenant_id, &job_id, &raw_json, 10)
                .await?;

            match band {
                HorizonBand::Band1Immediate => {
                    // Band 1: Direct fast-path to Kafka jobs.dispatch.<tier>
                    // Partition key = `tenant_id:job_id` (prevents whale-tenant hot partitions!)
                    let payload = serde_json::to_vec(&envelope)?;
                    let headers = HashMap::new();
                    let partition_key = format!("{}:{}", item.tenant_id, job_id);
                    self.producer
                        .send(&assigned_tier.dispatch_topic(), &partition_key, &payload, &headers)
                        .await?;
                }
                HorizonBand::Band2NearFuture => {
                    // Band 2 (1s < Δt <= 10s): Complete ScyllaDB bypass (Section 6.1)!
                    // Persist durably onto Kafka `jobs.staging.ephemeral` (partitioned by
                    // `virtual_shard_id` for Now()-10s crash replay) AND stage into Scheduler Node RAM.
                    let payload = serde_json::to_vec(&envelope)?;
                    let headers = HashMap::new();
                    let shard_key = virtual_shard_id.to_string();
                    self.producer
                        .send("jobs.staging.ephemeral", &shard_key, &payload, &headers)
                        .await?;
                    pending_pushes
                        .entry(virtual_shard_id)
                        .or_default()
                        .push(StageTaskItem {
                            is_recurring: item.is_recurring,
                            envelope: envelope.clone(),
                        });
                }
                HorizonBand::Band3ShortFuture => {
                    // Band 3 (10s < Δt <= 30m): Durable ScyllaDB write (ACTIVE_PUSH) + staged push to Scheduler Node
                    let row = ScheduledJobRow {
                        tenant_id: item.tenant_id.clone(),
                        time_bucket: ScheduledJobRow::time_bucket_for_ms(item.scheduled_epoch_ms),
                        virtual_shard_id: virtual_shard_id as i32,
                        scheduled_time: item.scheduled_epoch_ms,
                        job_id: job_id.clone(),
                        idempotency_key: item.idempotency_key.clone(),
                        priority_tier: assigned_tier,
                        ingest_mode: IngestMode::ActivePush,
                        job_status: "SCHEDULED".to_string(),
                        is_recurring: item.is_recurring,
                        envelope: envelope.clone(),
                    };
                    self.store.upsert_scheduled_job(row).await?;
                    // Group Band 3 tasks by virtual shard so we flush one batched `StageTaskBatch`
                    // RPC per shard owner at the end of the loop instead of N single-task RPCs.
                    pending_pushes
                        .entry(virtual_shard_id)
                        .or_default()
                        .push(StageTaskItem {
                            is_recurring: item.is_recurring,
                            envelope: envelope.clone(),
                        });
                }
                HorizonBand::Band4FarFuture => {
                    // Band 4: Durable ScyllaDB write (COLD_SCAN) only — zero Scheduler Node RAM pressure
                    let row = ScheduledJobRow {
                        tenant_id: item.tenant_id.clone(),
                        time_bucket: ScheduledJobRow::time_bucket_for_ms(item.scheduled_epoch_ms),
                        virtual_shard_id: virtual_shard_id as i32,
                        scheduled_time: item.scheduled_epoch_ms,
                        job_id: job_id.clone(),
                        idempotency_key: item.idempotency_key.clone(),
                        priority_tier: assigned_tier,
                        ingest_mode: IngestMode::ColdScan,
                        job_status: "SCHEDULED".to_string(),
                        is_recurring: item.is_recurring,
                        envelope: envelope.clone(),
                    };
                    self.store.upsert_scheduled_job(row).await?;
                }
            }

            // Emit SUBMITTED lifecycle event onto jobs.events.lifecycle
            let ev = LifecycleEvent::new(
                &envelope,
                JobLifecycleState::Submitted,
                "ingress-service",
                0,
                "regional",
                None,
                None,
            );
            self.producer
                .send(
                    PriorityTier::lifecycle_topic(),
                    &envelope.job_id,
                    &serde_json::to_vec(&ev)?,
                    &HashMap::new(),
                )
                .await?;

            // Record per-item submission outcome for the batch response.
            results.push(SubmitJobResult {
                job_id,
                virtual_shard_id,
                assigned_tier,
                clamped,
                band,
                deduplicated: false,
                claim_check_uri,
            });
        }

        // Flush batched Band 2/3 pushes via the Shard-Aware Smart Load Balancer (Envoy xDS):
        // `batch_submit_jobs` is completely blind to `scheduler-node` pod hostnames/IPs—it passes
        // only `virtual_shard_id`, and `SchedulerNodeRouter` / Envoy routes to the live shard owner.
        for (shard_id, tasks) in pending_pushes {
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

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore;
    use crate::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter;
    use crate::ingress_models::TenantQuotaPolicy;
    use common_types::{ExecutionTarget, RetryPolicy};
    use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
    use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
    use scheduler_coordinator::xds_server::XdsControlPlane;
    use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
    use std::sync::Arc;

    fn mk_ingress() -> IngressService {
        IngressService::new(
            16,
            Arc::new(InMemoryTestShardStore::new()),
            Arc::new(InMemoryTestLeaseStore::new()),
            Arc::new(InMemoryTestDispatchProducer::new()),
            Arc::new(InMemoryTestClaimCheckStore::new()),
            XdsControlPlane::new(),
            Arc::new(InMemoryTestSchedulerNodeRouter::new()),
        )
    }

    fn mk_item(parent_job_id: Option<&str>, idemp: &str, scheduled_epoch_ms: i64) -> SubmitJobItem {
        SubmitJobItem {
            tenant_id: "acme".to_string(),
            idempotency_key: idemp.to_string(),
            requested_tier: PriorityTier::Tier0,
            scheduled_epoch_ms,
            deadline_epoch_ms: None,
            execution_target: ExecutionTarget {
                invocation_type: common_types::InvocationType::HttpWebhook,
                target_endpoint: "https://example.com/hook".to_string(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: None,
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 0,
                event_schema: None,
            },
            payload_bytes: b"{}".to_vec(),
            retry_policy: RetryPolicy::default(),
            is_recurring: parent_job_id.is_some(),
            parent_job_id: parent_job_id.map(ToString::to_string),
            data_residency: None,
        }
    }

    #[tokio::test]
    async fn regular_batch_mints_server_uuidv7_and_deduplicates_via_idempotency_key() {
        let ingress = mk_ingress();
        let now_ms = 1_700_000_000_000;
        let item = mk_item(None, "idem-pub-1", now_ms + 200);

        let res1 = ingress
            .submit_public_batch(vec![item.clone()], now_ms)
            .await
            .unwrap();
        let res2 = ingress
            .submit_public_batch(vec![item], now_ms)
            .await
            .unwrap();
        assert_eq!(res1.len(), 1);
        assert!(res1[0].job_id.starts_with("job_"));
        assert!(!res1[0].deduplicated);
        assert!(res2[0].deduplicated);
        assert_eq!(res1[0].job_id, res2[0].job_id);
    }

    #[tokio::test]
    async fn recurring_batch_derives_deterministic_server_side_uuidv5() {
        let ingress = mk_ingress();
        let now_ms = 1_700_000_000_000;
        let target_ms = now_ms + 200;
        let recurring_item = mk_item(Some("sched_parent_1"), "rec:sched_parent_1:1700000000200", target_ms);

        let res = ingress
            .submit_public_batch(vec![recurring_item], now_ms)
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(
            res[0].job_id,
            TaskExecutionEnvelope::mint_recurring_job_id("sched_parent_1", target_ms),
            "recurring submission must derive deterministic server-side UUIDv5 child job_id"
        );
    }

    #[tokio::test]
    async fn public_batch_strips_client_data_residency_to_prevent_sovereignty_downgrade() {
        let ingress = mk_ingress().with_local_region("us-east1");
        ingress.set_tenant_policy(
            "eu-bank",
            TenantQuotaPolicy {
                max_allowed_tier: PriorityTier::Tier0,
                max_batch_size: 1_000,
                data_residency: DataResidency::Eu,
            },
        );
        let now_ms = 1_700_000_000_000;
        let mut downgrade_attempt = mk_item(None, "idem-gdpr-bypass", now_ms + 200);
        downgrade_attempt.tenant_id = "eu-bank".to_string();
        downgrade_attempt.data_residency = Some(DataResidency::Global);

        let err = ingress
            .submit_public_batch(vec![downgrade_attempt], now_ms)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("SOVEREIGNTY_VIOLATION"),
            "EU tenant must not be able to downgrade its residency to Global via public API"
        );
    }
}
