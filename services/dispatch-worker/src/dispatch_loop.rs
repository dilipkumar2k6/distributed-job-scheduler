use crate::execution::worker_pool::TaskExecutor;
use crate::isolation::circuit_breaker::TenantCircuitBreaker;
use crate::isolation::tenant_semaphore::{AcquireFailure, TenantSemaphoreManager};
use anyhow::Result;
use common_types::{
    compute_error_fingerprint, now_epoch_ms, DeferReason, PartitionClass, PriorityTier,
    TaskExecutionEnvelope, HEADER_DEFER_COUNT, HEADER_ERROR_FINGERPRINT, HEADER_PARTITION_CLASS,
};
use config_kit::DynamicConfigStore;
use futures::StreamExt;
use kafka_kit::flow_control::{FlowControlController, PauseReason};
use kafka_kit::offset_tracker::{PartitionOffsetTracker, TopicPartition};
use rdkafka::consumer::{CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::message::Headers;
use rdkafka::{ClientContext, Message, Offset, TopicPartitionList};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::WorkerMetrics;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Debug)]
pub enum RebalanceEvent {
    Assigned(Vec<TopicPartition>),
    Revoked(Vec<TopicPartition>),
}

/// Custom rdkafka ConsumerContext emitting cooperative rebalance events to the Tokio event loop.
pub struct DispatchConsumerContext {
    rebalance_tx: mpsc::UnboundedSender<RebalanceEvent>,
}

impl ClientContext for DispatchConsumerContext {}

impl ConsumerContext for DispatchConsumerContext {
    fn pre_rebalance(&self, rebalance: &Rebalance<'_>) {
        if let Rebalance::Revoke(tpl) = rebalance {
            let parts = tpl
                .elements()
                .into_iter()
                .map(|e| TopicPartition::new(e.topic(), e.partition()))
                .collect();
            let _ = self.rebalance_tx.send(RebalanceEvent::Revoked(parts));
        }
    }

    fn post_rebalance(&self, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(tpl) = rebalance {
            let parts = tpl
                .elements()
                .into_iter()
                .map(|e| TopicPartition::new(e.topic(), e.partition()))
                .collect();
            let _ = self.rebalance_tx.send(RebalanceEvent::Assigned(parts));
        }
    }
}

pub type DispatchStreamConsumer = StreamConsumer<DispatchConsumerContext>;

#[derive(Debug)]
struct CompletedOffset {
    tp: TopicPartition,
    offset: i64,
}

/// Runs the non-blocking `rdkafka::StreamConsumer` + `tokio::select!` event loop.
#[allow(clippy::too_many_arguments)]
pub async fn run_dispatch_loop(
    tier: PriorityTier,
    brokers: &str,
    client_rack: &str,
    config_store: DynamicConfigStore,
    semaphores: TenantSemaphoreManager,
    circuit_breaker: TenantCircuitBreaker,
    executor: TaskExecutor,
    metrics: Arc<WorkerMetrics>,
    shutdown: CancellationToken,
) -> Result<()> {
    let profile = tier.defaults();
    let topic = tier.dispatch_topic();
    let group_id = tier.consumer_group();

    // Pre-subscribe readiness check: verify Redis connectivity before joining the consumer group!
    executor.lease_store.ping().await?;
    info!(%tier, %group_id, %client_rack, "pre-subscribe Redis readiness check passed");

    let (rebalance_tx, mut rebalance_rx) = mpsc::unbounded_channel::<RebalanceEvent>();
    let ctx = DispatchConsumerContext { rebalance_tx };
    let consumer: DispatchStreamConsumer =
        kafka_kit::build_consumer_config(tier, brokers, &group_id, client_rack)
            .create_with_context(ctx)?;
    consumer.subscribe(&[&topic])?;
    info!(%topic, %group_id, "subscribed to dispatch topic");

    let mut offset_tracker = PartitionOffsetTracker::new(profile.max_offset_skew);
    let mut flow_control = FlowControlController::new(profile.max_inflight_per_worker);
    let mut assigned_partitions: Vec<TopicPartition> = Vec::new();
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<CompletedOffset>();

    let mut watermark_tick = tokio::time::interval(Duration::from_millis(profile.poll_timeout_ms));
    let mut commit_tick = tokio::time::interval(Duration::from_millis(500));

    let mut stream = consumer.stream();

    loop {
        tokio::select! {
            biased;

            // 1. Graceful SIGTERM / Tier 2 Spot VM 30s preemption handler
            _ = shutdown.cancelled() => {
                info!(%tier, drain_ms = profile.sigterm_drain_grace_ms, "SIGTERM received; pausing all partitions and draining in-flight tasks");
                pause_partitions(&consumer, &assigned_partitions);
                let deadline = tokio::time::Instant::now() + Duration::from_millis(profile.sigterm_drain_grace_ms);
                while semaphores.global_inflight() > 0 && tokio::time::Instant::now() < deadline {
                    tokio::select! {
                        Some(done) = done_rx.recv() => {
                            offset_tracker.mark_completed(&done.tp, done.offset);
                        }
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                }
                commit_contiguous_offsets(&consumer, &mut offset_tracker, CommitMode::Sync);
                info!(%tier, remaining_inflight = semaphores.global_inflight(), "cleanly leaving consumer group");
                break;
            }

            // 2. Cooperative rebalance notifications
            Some(rebal) = rebalance_rx.recv() => {
                match rebal {
                    RebalanceEvent::Assigned(parts) => {
                        info!(count = parts.len(), "partitions assigned");
                        for tp in &parts {
                            offset_tracker.on_assigned(tp.clone());
                        }
                        assigned_partitions = parts.clone();
                        flow_control.set_assigned(parts);
                    }
                    RebalanceEvent::Revoked(parts) => {
                        info!(count = parts.len(), "partitions revoked; committing contiguous offsets");
                        pause_partitions(&consumer, &parts);
                        commit_contiguous_offsets(&consumer, &mut offset_tracker, CommitMode::Sync);
                        for tp in &parts {
                            offset_tracker.on_revoked(tp);
                        }
                        assigned_partitions.retain(|p| !parts.contains(p));
                        flow_control.set_assigned(assigned_partitions.clone());
                    }
                }
            }

            // 3. Drain completed offsets from downstream Tokio execution tasks
            Some(done) = done_rx.recv() => {
                offset_tracker.mark_completed(&done.tp, done.offset);
            }

            // 4. Periodic 10-25ms flow-control watermark evaluation (100% pause / 70% resume)
            _ = watermark_tick.tick() => {
                let global_inflight = semaphores.global_inflight();
                metrics
                    .worker_inflight_tasks
                    .with_label_values(&[tier.as_slug(), &executor.availability_zone])
                    .set(global_inflight as i64);

                for tp in &assigned_partitions {
                    flow_control.set_partition_reason(
                        tp,
                        PauseReason::OffsetSkewGuard,
                        offset_tracker.is_skew_exceeded(tp),
                    );
                    if let Some(tenant) = config_store.dedicated_tenant_for(tp.partition) {
                        if semaphores.is_tenant_at_or_above_cap(&tenant) || !circuit_breaker.allow(&tenant) {
                            flow_control.set_partition_reason(tp, PauseReason::DedicatedTenantSaturated, true);
                        } else if semaphores.is_tenant_below_low_watermark(&tenant) {
                            flow_control.set_partition_reason(tp, PauseReason::DedicatedTenantSaturated, false);
                        }
                    }
                }

                let delta = flow_control.evaluate(global_inflight, 0.0);
                if !delta.to_pause.is_empty() {
                    pause_partitions(&consumer, &delta.to_pause);
                }
                if !delta.to_resume.is_empty() {
                    resume_partitions(&consumer, &delta.to_resume);
                }
                for reason in [
                    PauseReason::GlobalHighWatermark,
                    PauseReason::DedicatedTenantSaturated,
                    PauseReason::OffsetSkewGuard,
                ] {
                    metrics
                        .worker_paused_partitions
                        .with_label_values(&[tier.as_slug(), reason.as_str()])
                        .set(flow_control.paused_count_by_reason(reason) as i64);
                }
            }

            // 5. Periodic 500ms async contiguous offset commit
            _ = commit_tick.tick() => {
                commit_contiguous_offsets(&consumer, &mut offset_tracker, CommitMode::Async);
            }

            // 6. Upstream Kafka record arrival (non-blocking via rdkafka StreamConsumer)
            Some(msg_res) = stream.next() => {
                let msg = match msg_res {
                    Ok(m) => m,
                    Err(e) => {
                        error!(error = %e, "kafka stream error");
                        continue;
                    }
                };
                let tp = TopicPartition::new(msg.topic(), msg.partition());
                let offset = msg.offset();
                offset_tracker.mark_in_flight(&tp, offset);

                let raw_bytes = match msg.payload() {
                    Some(b) => b,
                    None => {
                        offset_tracker.mark_completed(&tp, offset);
                        continue;
                    }
                };

                let (part_hint, defer_count) = extract_headers(&msg);
                let env: TaskExecutionEnvelope = match serde_json::from_slice(raw_bytes) {
                    Ok(e) => e,
                    Err(e) => {
                        // Poison pill deserialization error -> immediate DLQ + commit offset
                        let fp = compute_error_fingerprint("DESERIALIZATION_ERROR", &e.to_string());
                        let mut hdrs = HashMap::new();
                        hdrs.insert(HEADER_ERROR_FINGERPRINT.to_string(), fp.clone());
                        let _ = executor.producer.send(&tier.dlq_topic(), "poison-pill", raw_bytes, &hdrs).await;
                        metrics.dlq_routed_total.with_label_values(&[tier.as_slug(), "unknown", &fp]).inc();
                        offset_tracker.mark_completed(&tp, offset);
                        continue;
                    }
                };

                let part_class = config_store.partition_class(tp.partition, part_hint.as_deref());

                // Circuit breaker check
                if !circuit_breaker.allow(&env.tenant_id) {
                    match part_class {
                        PartitionClass::Shared => {
                            metrics.tenant_deflections_total.with_label_values(&[tier.as_slug(), &env.tenant_id, "circuit_open"]).inc();
                            executor.deflect_to_deferred(&env, defer_count + 1, 7_500, DeferReason::CircuitOpen).await;
                            offset_tracker.mark_completed(&tp, offset);
                        }
                        PartitionClass::Dedicated => {
                            flow_control.set_partition_reason(&tp, PauseReason::DedicatedTenantSaturated, true);
                            pause_partitions(&consumer, &[tp.clone()]);
                            executor.deflect_to_deferred(&env, defer_count + 1, 7_500, DeferReason::CircuitOpen).await;
                            offset_tracker.mark_completed(&tp, offset);
                        }
                    }
                    continue;
                }

                // Per-tenant + global semaphore check
                match semaphores.try_acquire(&env.tenant_id) {
                    Ok(permit) => {
                        let exec = executor.clone();
                        let tx = done_tx.clone();
                        let task_shutdown = shutdown.clone();
                        tokio::spawn(async move {
                            exec.execute_task(env, defer_count, permit, task_shutdown).await;
                            let _ = tx.send(CompletedOffset { tp, offset });
                        });
                    }
                    Err(AcquireFailure::TenantSaturated) => {
                        match part_class {
                            PartitionClass::Shared => {
                                metrics.tenant_deflections_total.with_label_values(&[tier.as_slug(), &env.tenant_id, "semaphore"]).inc();
                                let delay_ms = (250u64 * (1u64 << defer_count.min(4))).min(5_000);
                                executor.deflect_to_deferred(&env, defer_count + 1, delay_ms, DeferReason::SemaphoreSaturated).await;
                                offset_tracker.mark_completed(&tp, offset);
                            }
                            PartitionClass::Dedicated => {
                                flow_control.set_partition_reason(&tp, PauseReason::DedicatedTenantSaturated, true);
                                pause_partitions(&consumer, &[tp.clone()]);
                                executor.deflect_to_deferred(&env, defer_count + 1, 500, DeferReason::SemaphoreSaturated).await;
                                offset_tracker.mark_completed(&tp, offset);
                            }
                        }
                    }
                    Err(AcquireFailure::WorkerSaturated) => {
                        // Pause all partitions immediately and deflect this overshoot record cleanly
                        let delta = flow_control.evaluate(profile.max_inflight_per_worker, 0.0);
                        pause_partitions(&consumer, &delta.to_pause);
                        executor.deflect_to_deferred(&env, defer_count + 1, 250, DeferReason::SemaphoreSaturated).await;
                        offset_tracker.mark_completed(&tp, offset);
                    }
                }
            }
        }
    }

    let _ = now_epoch_ms();
    Ok(())
}

fn extract_headers<M: Message>(msg: &M) -> (Option<String>, u32) {
    let mut part_class = None;
    let mut defer_count = 0u32;
    if let Some(hdrs) = msg.headers() {
        for i in 0..hdrs.count() {
            let h = hdrs.get(i);
            if let Some(val) = h.value.and_then(|b| std::str::from_utf8(b).ok()) {
                if h.key == HEADER_PARTITION_CLASS {
                    part_class = Some(val.to_string());
                } else if h.key == HEADER_DEFER_COUNT {
                    defer_count = val.parse().unwrap_or(0);
                }
            }
        }
    }
    (part_class, defer_count)
}

fn pause_partitions(consumer: &DispatchStreamConsumer, parts: &[TopicPartition]) {
    if parts.is_empty() {
        return;
    }
    let mut tpl = TopicPartitionList::new();
    for tp in parts {
        let _ = tpl.add_partition(&tp.topic, tp.partition);
    }
    if let Err(e) = consumer.pause(&tpl) {
        warn!(error = %e, "failed to pause partitions");
    }
}

fn resume_partitions(consumer: &DispatchStreamConsumer, parts: &[TopicPartition]) {
    if parts.is_empty() {
        return;
    }
    let mut tpl = TopicPartitionList::new();
    for tp in parts {
        let _ = tpl.add_partition(&tp.topic, tp.partition);
    }
    if let Err(e) = consumer.resume(&tpl) {
        warn!(error = %e, "failed to resume partitions");
    }
}

fn commit_contiguous_offsets(
    consumer: &DispatchStreamConsumer,
    tracker: &mut PartitionOffsetTracker,
    mode: CommitMode,
) {
    let committable = tracker.collect_committable();
    if committable.is_empty() {
        return;
    }
    let mut tpl = TopicPartitionList::new();
    for (tp, offset) in &committable {
        let _ = tpl.add_partition_offset(&tp.topic, tp.partition, Offset::Offset(*offset));
    }
    match consumer.commit(&tpl, mode) {
        Ok(()) => tracker.mark_all_committed(&committable),
        Err(e) => warn!(error = %e, "kafka contiguous offset commit failed"),
    }
}
