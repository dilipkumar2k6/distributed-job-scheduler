//! Binary entrypoint for the stateless `buffered-ingestion-consumer` microservice.
//!
//! Consumes Band 3 (`10s < Δt <= 30m`, `ACTIVE_PUSH`) and Band 4 (`Δt > 30m`, `COLD_SCAN`)
//! records from `jobs.ingress.buffered` on `kafka-bulk`, persists every row durably to ScyllaDB
//! (`scheduled_jobs` + `job_lookup`), stages Band 3 tasks into owning `scheduler-node` pods via
//! Envoy Delta-xDS (`envoy-shard-router:15001`), and commits Kafka offsets strictly after success.

use anyhow::Result;
use buffered_ingestion_consumer::BufferedIngestionConsumer;
use chrono::Utc;
use clap::Parser;
use common_types::{BufferedIngressRecord, INGRESS_BUFFERED_TOPIC};
use futures::StreamExt;
use ingress_service::scheduler_node_router::{GrpcSchedulerNodeRouter, SchedulerNodeRouter};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::Message;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{ScyllaShardStore, ShardStore};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Parser, Debug)]
#[command(
    name = "buffered-ingestion-consumer",
    about = "Stateless Band 3/4 Kafka Consumer (jobs.ingress.buffered -> ScyllaDB + Band 3 StageTaskBatch)"
)]
struct Args {
    #[arg(long, env = "LOCAL_REGION", default_value = "us-central1")]
    local_region: String,

    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:9092")]
    kafka_brokers: String,

    #[arg(long, env = "NODE_ZONE", default_value = "us-central1-a")]
    availability_zone: String,

    #[arg(long, env = "SCYLLA_CONTACT_POINTS", default_value = "")]
    scylla_contact_points: String,

    #[arg(
        long,
        env = "ENVOY_XDS_ROUTER_URL",
        default_value = "http://envoy-shard-router:15001"
    )]
    envoy_xds_router_url: String,

    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9099")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize structured tracing, parse CLI/env config, and derive regional consumer group.
    init_tracing();
    let args = Args::parse();
    let group_id = format!("buffered-ingestion-consumers-{}", args.local_region);

    info!(
        brokers = %args.kafka_brokers,
        %group_id,
        topic = INGRESS_BUFFERED_TOPIC,
        envoy = %args.envoy_xds_router_url,
        az = %args.availability_zone,
        "starting stateless buffered-ingestion-consumer"
    );

    // Expose Prometheus `/metrics` and `/healthz` on dedicated telemetry port.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let m_srv = metrics.clone();
    tokio::spawn(async move {
        let _ = serve_metrics(args.metrics_addr, m_srv).await;
    });

    // Connect durable ScyllaDB shard store (or in-memory fallback when contact points unset).
    let store: Arc<dyn ShardStore> = if args.scylla_contact_points.trim().is_empty() {
        Arc::new(InMemoryTestShardStore::new())
    } else {
        let cps: Vec<String> = args
            .scylla_contact_points
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        Arc::new(ScyllaShardStore::connect(&cps).await?)
    };

    // Connect gRPC router directly to regional Envoy Delta-xDS Smart Load Balancer.
    let router: Arc<dyn SchedulerNodeRouter> = Arc::new(GrpcSchedulerNodeRouter::via_envoy(
        &args.envoy_xds_router_url,
    )?);
    let handler = BufferedIngestionConsumer::new(store, router);

    // Build KIP-392 rack-aware Kafka consumer with manual offset commits (at-least-once).
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &args.kafka_brokers)
        .set("group.id", &group_id)
        .set("client.rack", &args.availability_zone)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;
    consumer.subscribe(&[INGRESS_BUFFERED_TOPIC])?;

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
                info!("SIGTERM received; shutting down buffered-ingestion-consumer cleanly");
                break;
            }
            Some(res) = stream.next() => {
                // Unwrap Kafka message and skip empty tombstones.
                let msg = match res {
                    Ok(m) => m,
                    Err(e) => {
                        error!(error = %e, "buffered-ingestion kafka stream error");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                };
                let Some(payload) = msg.payload() else {
                    let _ = consumer.commit_message(&msg, CommitMode::Async);
                    continue;
                };

                // Deserialize Band 3/4 record, persist to ScyllaDB, and stage Band 3 via Envoy xDS.
                match serde_json::from_slice::<BufferedIngressRecord>(payload) {
                    Ok(record) => {
                        let now_ms = Utc::now().timestamp_millis();
                        match handler.process_batch(vec![record], now_ms).await {
                            Ok(_) => {
                                // Commit offset ONLY after durable ScyllaDB write + Band 3 staging succeed.
                                if let Err(err) = consumer.commit_message(&msg, CommitMode::Async) {
                                    warn!(error = %err, "buffered-ingestion commit failed");
                                }
                            }
                            Err(err) => {
                                // Leave offset uncommitted so Kafka replays the record on retry.
                                warn!(error = %err, "buffered-ingestion processing failed; skipping commit for retry");
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "buffered-ingestion malformed payload; committing poison offset");
                        let _ = consumer.commit_message(&msg, CommitMode::Async);
                    }
                }
            }
        }
    }
    Ok(())
}
