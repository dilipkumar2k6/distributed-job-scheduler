//! Binary entrypoint for the stateless `deferred-forwarder` service.
//!
//! Consumes a tier's `jobs.dispatch.<tier>.deferred` Kafka topic (using KIP-392 rack-aware
//! fetching), pauses the local partition in bounded 250ms slices until `deliver_after_ms`
//! matures, and forwards records back to `jobs.dispatch.<tier>` or to `jobs.dlq.<tier>`.

use anyhow::Result;
use clap::Parser;
use common_types::PriorityTier;
use deferred_forwarder::{forward_or_dlq, parse_defer_headers, ForwardDecision};
use futures::StreamExt;
use kafka_kit::producer::{DispatchProducer, KafkaDispatchProducer};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Headers;
use rdkafka::{Message, TopicPartitionList};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[derive(Parser, Debug)]
#[command(
    name = "deferred-forwarder",
    about = "Lightweight Stateless Delay-Forwarder (.deferred -> active jobs.dispatch.<tier> or DLQ)"
)]
struct Args {
    #[arg(long, env = "WORKER_TIER", default_value = "tier1")]
    tier: PriorityTier,

    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:9092")]
    kafka_brokers: String,

    #[arg(long, env = "NODE_ZONE", default_value = "us-central1-a")]
    availability_zone: String,

    #[arg(long, env = "WORKER_ID", default_value = "deferred-forwarder-local")]
    worker_id: String,

    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9092")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize structured tracing, parse CLI/env config, and resolve tier topic/group names.
    init_tracing();
    let args = Args::parse();
    let profile = args.tier.defaults();
    let deferred_topic = args.tier.deferred_topic();
    let group_id = args.tier.deferred_consumer_group();

    info!(%deferred_topic, %group_id, az = %args.availability_zone, "starting stateless deferred-forwarder");

    // Start background Prometheus metrics HTTP server.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let m_srv = metrics.clone();
    tokio::spawn(async move {
        let _ = serve_metrics(args.metrics_addr, m_srv).await;
    });

    let producer: Arc<dyn DispatchProducer> =
        Arc::new(KafkaDispatchProducer::new(&args.kafka_brokers)?);
    // Pass `availability_zone` as KIP-392 `client.rack` so deferred reads stay local to the AZ.
    let consumer: StreamConsumer = kafka_kit::build_consumer_config(
        args.tier,
        &args.kafka_brokers,
        &group_id,
        &args.availability_zone,
    )
    .create()?;
    consumer.subscribe(&[&deferred_topic])?;

    // Wire Ctrl-C / SIGTERM into a cancellation token for graceful loop exit.
    let shutdown = CancellationToken::new();
    let sig_cancel = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        sig_cancel.cancel();
    });

    let mut stream = consumer.stream();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                info!("SIGTERM received; shutting down deferred-forwarder cleanly");
                break;
            }
            Some(res) = stream.next() => {
                // Unwrap Kafka message and skip empty tombstones.
                let msg = match res {
                    Ok(m) => m,
                    Err(e) => {
                        error!(error = %e, "deferred kafka stream error");
                        continue;
                    }
                };
                let Some(payload) = msg.payload() else {
                    let _ = consumer.commit_message(&msg, CommitMode::Async);
                    continue;
                };

                // Extract UTF-8 Kafka headers to parse maturity timestamp and hop count.
                let mut hdr_map = HashMap::new();
                if let Some(hdrs) = msg.headers() {
                    for i in 0..hdrs.count() {
                        let h = hdrs.get(i);
                        if let Some(val) = h.value.and_then(|b| std::str::from_utf8(b).ok()) {
                            hdr_map.insert(h.key.to_string(), val.to_string());
                        }
                    }
                }
                let (deliver_after_ms, defer_count) = parse_defer_headers(&hdr_map);

                // Re-evaluate until the record either matures and is forwarded or hits DLQ/error.
                loop {
                    match forward_or_dlq(
                        args.tier,
                        &args.worker_id,
                        &args.availability_zone,
                        payload,
                        defer_count,
                        deliver_after_ms,
                        profile.max_defer_hops,
                        &producer,
                        &metrics,
                    ).await {
                        Ok(ForwardDecision::WaitMs(wait_ms)) => {
                            // Local pause (zero spin-loop, keeps heartbeats alive): pausing only
                            // this partition prevents fetching newer records while sleeping <= 250ms.
                            let mut tpl = TopicPartitionList::new();
                            let _ = tpl.add_partition(msg.topic(), msg.partition());
                            let _ = consumer.pause(&tpl);
                            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                            let _ = consumer.resume(&tpl);
                        }
                        Ok(ForwardDecision::ReEnqueueActive) | Ok(ForwardDecision::RouteToDlq) => {
                            // Commit only after the downstream produce to active dispatch or DLQ succeeds.
                            let _ = consumer.commit_message(&msg, CommitMode::Async);
                            break;
                        }
                        Err(e) => {
                            // Leave offset uncommitted on produce error so the record is retried.
                            error!(error = %e, "failed to forward deferred record");
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            break;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
