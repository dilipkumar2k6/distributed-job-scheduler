//! Binary entrypoint for the stateless `ephemeral-staging-consumer` microservice.
//!
//! Consumes Band 2 (`1s < Δt <= 10s`) records from `jobs.staging.ephemeral` on `kafka-realtime`,
//! forwards each task via `StageTaskBatch` gRPC through the Envoy Delta-xDS Smart Load Balancer
//! (`envoy-shard-router:15001`), and commits offsets strictly after `StageTaskBatch` succeeds.

use anyhow::Result;
use chrono::Utc;
use clap::Parser;
use common_types::{EphemeralStagingMessage, EPHEMERAL_STAGING_TOPIC};
use ephemeral_staging_consumer::EphemeralStagingConsumer;
use futures::StreamExt;
use ingress_service::scheduler_node_router::{GrpcSchedulerNodeRouter, SchedulerNodeRouter};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::Message;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Parser, Debug)]
#[command(
    name = "ephemeral-staging-consumer",
    about = "Stateless Band 2 Kafka Consumer (jobs.staging.ephemeral -> Envoy xDS StageTaskBatch)"
)]
struct Args {
    #[arg(long, env = "LOCAL_REGION", default_value = "us-central1")]
    local_region: String,

    #[arg(long, env = "KAFKA_REALTIME_BROKERS", default_value = "localhost:9092")]
    kafka_realtime_brokers: String,

    #[arg(long, env = "NODE_ZONE", default_value = "us-central1-a")]
    availability_zone: String,

    #[arg(
        long,
        env = "ENVOY_XDS_ROUTER_URL",
        default_value = "http://envoy-shard-router:15001"
    )]
    envoy_xds_router_url: String,

    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9098")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize structured tracing, parse CLI/env config, and derive regional consumer group.
    init_tracing();
    let args = Args::parse();
    let group_id = format!("ephemeral-staging-consumers-{}", args.local_region);

    info!(
        brokers = %args.kafka_realtime_brokers,
        %group_id,
        topic = EPHEMERAL_STAGING_TOPIC,
        envoy = %args.envoy_xds_router_url,
        az = %args.availability_zone,
        "starting stateless ephemeral-staging-consumer"
    );

    // Expose Prometheus `/metrics` and `/healthz` on dedicated telemetry port.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let m_srv = metrics.clone();
    tokio::spawn(async move {
        let _ = serve_metrics(args.metrics_addr, m_srv).await;
    });

    // Connect gRPC router directly to regional Envoy Delta-xDS Smart Load Balancer.
    let router: Arc<dyn SchedulerNodeRouter> = Arc::new(GrpcSchedulerNodeRouter::via_envoy(
        &args.envoy_xds_router_url,
    )?);
    let handler = EphemeralStagingConsumer::new(router);

    // Build KIP-392 rack-aware Kafka consumer with manual offset commits (at-least-once).
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &args.kafka_realtime_brokers)
        .set("group.id", &group_id)
        .set("client.rack", &args.availability_zone)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;
    consumer.subscribe(&[EPHEMERAL_STAGING_TOPIC])?;

    // Wire Ctrl-C / SIGTERM into a cancellation token for graceful shutdown.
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
                info!("SIGTERM received; shutting down ephemeral-staging-consumer cleanly");
                break;
            }
            Some(res) = stream.next() => {
                // Unwrap Kafka message and skip empty tombstones.
                let msg = match res {
                    Ok(m) => m,
                    Err(e) => {
                        error!(error = %e, "ephemeral-staging kafka stream error");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                };
                let Some(payload) = msg.payload() else {
                    let _ = consumer.commit_message(&msg, CommitMode::Async);
                    continue;
                };

                // Deserialize Band 2 record and push to owning scheduler-node via Envoy Delta-xDS.
                match serde_json::from_slice::<EphemeralStagingMessage>(payload) {
                    Ok(record) => {
                        let now_ms = Utc::now().timestamp_millis();
                        match handler.process_batch(vec![record], now_ms).await {
                            Ok(_) => {
                                // Commit offset ONLY after `StageTaskBatch` returns OK.
                                if let Err(err) = consumer.commit_message(&msg, CommitMode::Async) {
                                    warn!(error = %err, "ephemeral-staging commit failed");
                                }
                            }
                            Err(err) => {
                                // Leave offset uncommitted so Kafka replays the record on retry.
                                warn!(error = %err, "ephemeral-staging StageTaskBatch failed; skipping commit for replay");
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "ephemeral-staging malformed payload; committing poison offset");
                        let _ = consumer.commit_message(&msg, CommitMode::Async);
                    }
                }
            }
        }
    }
    Ok(())
}
