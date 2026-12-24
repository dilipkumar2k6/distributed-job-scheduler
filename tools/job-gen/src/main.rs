//! CLI load and fault-scenario generator that publishes synthetic `TaskExecutionEnvelope`
//! messages directly onto Kafka `jobs.dispatch.<tier>` topics.
//!
//! Useful for benchmarking dispatch workers, testing partition classes (`shared` vs. dedicated),
//! and exercising Claim-Check URI resolution without going through HTTP ingress.

use anyhow::Result;
use clap::Parser;
use common_types::{
    now_epoch_ms, ExecutionTarget, InvocationType, PayloadDescriptor, PriorityTier, RetryPolicy,
    TaskExecutionEnvelope, HEADER_PARTITION_CLASS,
};
use kafka_kit::producer::{DispatchProducer, KafkaDispatchProducer};
use std::collections::HashMap;

#[derive(Parser, Debug)]
#[command(name = "job-gen", about = "CLI load & fault-scenario generator for jobs.dispatch.<tier>")]
struct Args {
    #[arg(long, default_value = "localhost:9092")]
    brokers: String,

    #[arg(long, default_value = "tier0")]
    tier: PriorityTier,

    #[arg(long, default_value = "payments")]
    tenant: String,

    #[arg(long, default_value_t = 10)]
    count: usize,

    #[arg(long)]
    job_id: Option<String>,

    #[arg(long, default_value = "http://mock-target.scheduler.svc:8080/execute")]
    target_url: String,

    #[arg(long, default_value = "shared")]
    partition_class: String,

    #[arg(long)]
    claim_check_uri: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let producer = KafkaDispatchProducer::new(&args.brokers)?;
    let topic = args.tier.dispatch_topic();

    for i in 0..args.count {
        // Honor an explicit `--job-id` only for single-job runs (e.g., targeted idempotency/cancel tests);
        // multi-job load runs mint unique UUIDv7 IDs per message.
        let job_id = if args.count == 1 {
            args.job_id
                .clone()
                .unwrap_or_else(TaskExecutionEnvelope::mint_job_id)
        } else {
            TaskExecutionEnvelope::mint_job_id()
        };
        let env = TaskExecutionEnvelope {
            job_id: job_id.clone(),
            tenant_id: args.tenant.clone(),
            idempotency_key: format!("{}-{}", args.tenant, job_id),
            priority_tier: args.tier,
            scheduled_epoch_ms: now_epoch_ms(),
            deadline_epoch_ms: Some(now_epoch_ms() + 300_000),
            retry_count: 0,
            execution_target: ExecutionTarget {
                invocation_type: InvocationType::HttpWebhook,
                target_endpoint: args.target_url.clone(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: Some("mtls_mesh".to_string()),
                timeout_ms: 10_000,
                heartbeat_cadence_ms: 1_500,
                event_schema: None,
            },
            payload_descriptor: PayloadDescriptor {
                // Omit inline bytes when `--claim-check-uri` is supplied to exercise worker S3 hydration.
                inline_payload: if args.claim_check_uri.is_none() {
                    Some(format!(r#"{{"seq":{i},"tenant":"{}"}}"#, args.tenant).into_bytes())
                } else {
                    None
                },
                claim_check_uri: args.claim_check_uri.clone(),
                content_type: "application/json".to_string(),
            },
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: Default::default(),
        };

        let bytes = serde_json::to_vec(&env)?;
        // Attach the partition-class header so workers/brokers can test QoS lane isolation.
        let mut headers = HashMap::new();
        headers.insert(
            HEADER_PARTITION_CLASS.to_string(),
            args.partition_class.clone(),
        );
        producer.send(&topic, &env.tenant_id, &bytes, &headers).await?;
    }

    println!(
        "Published {} jobs for tenant={} to topic={}",
        args.count, args.tenant, topic
    );
    Ok(())
}
