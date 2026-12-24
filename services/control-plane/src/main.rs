//! Operational Control Plane HTTP binary serving the interactive single-page dashboard (`/`)
//! and `/api/v1/*` management endpoints for job submission, 4-phase cancellation, recurring
//! schedules, DLQ triage/replay, live xDS cluster topology, and multi-window SLO evaluations.

use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::Html,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use clap::Parser;
use common_types::{
    compute_error_fingerprint, ExecutionTarget, InvocationType, JobLifecycleState, LifecycleEvent,
    PayloadDescriptor, PriorityTier, RetryPolicy, TaskExecutionEnvelope,
};
use control_plane::service::ControlPlaneService;
use control_plane::store::{ControlPlaneStore, DlqEntry};
use ingress_service::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore;
use ingress_service::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter;
use ingress_service::ingress_models::SubmitJobItem;
use ingress_service::ingress_service::IngressService;
use ingress_service::payload_offload_store::{ClaimCheckStore, S3ClaimCheckStore};
use ingress_service::scheduler_node_router::{HttpSchedulerNodeRouter, SchedulerNodeRouter};
use kafka_kit::build_consumer_config;
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::{DispatchProducer, KafkaDispatchProducer};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::Message;
use recurring_engine::engine::{RecurringEngine, RecurringSchedule};
use redis_kit::in_memory_test_edge_store::InMemoryTestEdgeStore;
use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
use redis_kit::{EdgeStore, LeaseStore, RedisEdgeStore, RedisLeaseStore};
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{ScyllaShardStore, ShardStore};
use std::net::SocketAddr;
use std::sync::Arc;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tracing::{info, warn};

// Embedded single-page operational dashboard served directly at `/` so the Control Plane
// binary has zero external frontend build/asset dependencies.
const DASHBOARD_HTML: &str = r##"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Planet-Scale Distributed Job Scheduler — Control Plane</title>
  <style>
    :root {
      color-scheme: light;
      --bg: #f8fafc;
      --card: #ffffff;
      --border: #e2e8f0;
      --text: #0f172a;
      --muted: #475569;
      --primary: #2563eb;
      --primary-hover: #1d4ed8;
      --danger: #dc2626;
      --ok: #16a34a;
      --warn: #d97706;
    }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); line-height: 1.5; }
    header { background: #0f172a; color: #fff; padding: 1.25rem 2rem; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 1rem; }
    header h1 { margin: 0; font-size: 1.25rem; }
    header p { margin: 0.25rem 0 0; color: #94a3b8; font-size: 0.875rem; }
    main { max-width: 1120px; margin: 1.5rem auto; padding: 0 1.25rem 3rem; }
    .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 0.75rem; margin-bottom: 1.5rem; }
    .stat { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 0.9rem 1rem; }
    .stat .label { font-size: 0.75rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
    .stat .val { font-size: 1.5rem; font-weight: 700; margin-top: 0.2rem; }
    nav.tabs { display: flex; gap: 0.5rem; flex-wrap: wrap; margin-bottom: 1rem; }
    nav.tabs button { padding: 0.55rem 1rem; border: 1px solid var(--border); background: var(--card); border-radius: 8px; cursor: pointer; font-weight: 600; color: var(--text); }
    nav.tabs button[aria-selected="true"] { background: var(--primary); color: #fff; border-color: var(--primary); }
    .panel { display: none; background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 1.25rem; }
    .panel.active { display: block; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 0.9rem; }
    label { display: flex; flex-direction: column; gap: 0.3rem; font-size: 0.85rem; font-weight: 600; color: var(--muted); }
    input, select, textarea { padding: 0.55rem 0.65rem; border: 1px solid #cbd5e1; border-radius: 6px; font: inherit; color: var(--text); background: #fff; }
    .actions { margin-top: 1rem; display: flex; gap: 0.6rem; flex-wrap: wrap; align-items: center; }
    button.btn { padding: 0.55rem 1rem; border-radius: 6px; border: none; background: var(--primary); color: #fff; font-weight: 600; cursor: pointer; }
    button.btn:hover { background: var(--primary-hover); }
    button.btn-secondary { background: #e2e8f0; color: #0f172a; }
    button.btn-danger { background: var(--danger); color: #fff; padding: 0.35rem 0.65rem; font-size: 0.8rem; }
    button.btn-sm { padding: 0.35rem 0.65rem; font-size: 0.8rem; }
    .table-wrap { overflow-x: auto; margin-top: 0.75rem; }
    table { width: 100%; border-collapse: collapse; font-size: 0.875rem; }
    th, td { text-align: left; padding: 0.6rem 0.75rem; border-bottom: 1px solid var(--border); }
    th { background: #f1f5f9; font-size: 0.75rem; text-transform: uppercase; color: var(--muted); }
    .badge { display: inline-block; padding: 0.15rem 0.5rem; border-radius: 999px; font-size: 0.75rem; font-weight: 700; background: #e2e8f0; color: #334155; }
    .badge.SUBMITTED, .badge.ACTIVE, .badge.HEALTHY { background: #dbeafe; color: #1d4ed8; }
    .badge.COMPLETED { background: #dcfce7; color: #15803d; }
    .badge.CANCELLED, .badge.DEAD_LETTERED, .badge.CRITICAL_FAST_BURN { background: #fee2e2; color: #b91c1c; }
    .badge.PAUSED, .badge.REPLAYED, .badge.WARNING_SLOW_BURN { background: #fef3c7; color: #b45309; }
    pre { background: #0f172a; color: #e2e8f0; padding: 0.9rem; border-radius: 8px; overflow-x: auto; font-size: 0.8rem; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Distributed Job Scheduler — Operational Control Plane</h1>
      <p>Interactive Multi-Tier Job Submission, 4-Phase Cancellation, Cron Schedules, DLQ Replay &amp; SLO Monitor</p>
    </div>
    <button class="btn" id="refreshAllBtn" type="button">Refresh Live State</button>
  </header>

  <main>
    <section class="stats" aria-label="Live Analytics Summary">
      <div class="stat"><div class="label">Total Jobs</div><div class="val" id="st-total">0</div></div>
      <div class="stat"><div class="label">Submitted</div><div class="val" id="st-submitted">0</div></div>
      <div class="stat"><div class="label">Completed</div><div class="val" id="st-completed">0</div></div>
      <div class="stat"><div class="label">Cancelled</div><div class="val" id="st-cancelled">0</div></div>
      <div class="stat"><div class="label">Dead-Lettered</div><div class="val" id="st-dlq">0</div></div>
      <div class="stat"><div class="label">Replayed</div><div class="val" id="st-replayed">0</div></div>
      <div class="stat"><div class="label">SLO Health</div><div class="val" id="st-slo">HEALTHY</div></div>
    </section>

    <nav class="tabs" role="tablist">
      <button type="button" role="tab" aria-selected="true" data-tab="submit">1. Submit Job</button>
      <button type="button" role="tab" aria-selected="false" data-tab="jobs">2. Job Explorer &amp; Cancel</button>
      <button type="button" role="tab" aria-selected="false" data-tab="schedules">3. Recurring &amp; Cron</button>
      <button type="button" role="tab" aria-selected="false" data-tab="dlq">4. DLQ Triage &amp; Replay</button>
      <button type="button" role="tab" aria-selected="false" data-tab="cluster">5. Cluster &amp; SLOs</button>
    </nav>

    <section id="tab-submit" class="panel active">
      <h2>Submit Job (4-Band Horizon Routing)</h2>
      <form id="submitForm">
        <div class="grid">
          <label>Tenant ID <input id="f-tenant" value="payments" required></label>
          <label>Idempotency Key <input id="f-idem" value="idem-ui-001" required></label>
          <label>Priority Tier
            <select id="f-tier">
              <option value="TIER0">TIER0 (Real-Time, P99 &lt; 20ms)</option>
              <option value="TIER1" selected>TIER1 (Standard, P99 &lt; 200ms)</option>
              <option value="TIER2">TIER2 (Bulk Batch, P99 &lt; 5s)</option>
            </select>
          </label>
          <label>Schedule Delay (seconds)
            <input id="f-delay" type="number" min="0" value="0">
          </label>
          <label>Webhook Target URL
            <input id="f-endpoint" value="http://mock-target:8080/webhook" required>
          </label>
        </div>
        <label style="margin-top:0.9rem">JSON Payload
          <textarea id="f-payload" rows="2">{"order_id":"ord_123","amount":4999}</textarea>
        </label>
        <div class="actions">
          <button class="btn" type="submit">Submit Job</button>
          <button class="btn btn-secondary" type="button" id="newIdemBtn">Generate New Idempotency Key</button>
        </div>
      </form>
      <pre id="submitOut">Submit a job to inspect its 4-band classification, virtual_shard_id, and dedup status...</pre>
    </section>

    <section id="tab-jobs" class="panel">
      <h2>Job Explorer &amp; 4-Phase Cancellation</h2>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Job ID</th><th>Tenant</th><th>Tier</th><th>State</th><th>Events</th><th>Action</th></tr></thead>
          <tbody id="jobsBody"><tr><td colspan="6">No jobs submitted yet.</td></tr></tbody>
        </table>
      </div>
    </section>

    <section id="tab-schedules" class="panel">
      <h2>Recurring &amp; Cron Schedules</h2>
      <form id="schedForm">
        <div class="grid">
          <label>Schedule ID <input id="s-id" value="sched_hourly_billing" required></label>
          <label>Tenant ID <input id="s-tenant" value="billing" required></label>
          <label>Expression (every:30s or 5-field cron) <input id="s-expr" value="every:30s" required></label>
          <label>Priority Tier
            <select id="s-tier">
              <option value="TIER0">TIER0</option>
              <option value="TIER1" selected>TIER1</option>
              <option value="TIER2">TIER2</option>
            </select>
          </label>
        </div>
        <div class="actions"><button class="btn" type="submit">Create Recurring Schedule</button></div>
      </form>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Schedule ID</th><th>Tenant</th><th>Expr</th><th>Runs Projected</th><th>Status</th><th>Controls</th></tr></thead>
          <tbody id="schedBody"><tr><td colspan="6">No recurring schedules yet.</td></tr></tbody>
        </table>
      </div>
    </section>

    <section id="tab-dlq" class="panel">
      <h2>DLQ Triage &amp; Safe Replay</h2>
      <div class="actions" style="margin-top:0;margin-bottom:0.75rem">
        <button class="btn btn-secondary" type="button" id="simDlqBtn">Simulate Poison-Pill DLQ Entry</button>
      </div>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Job ID</th><th>Tenant</th><th>Tier</th><th>Error Fingerprint</th><th>Error</th><th>Status</th><th>Action</th></tr></thead>
          <tbody id="dlqBody"><tr><td colspan="7">DLQ is empty.</td></tr></tbody>
        </table>
      </div>
    </section>

    <section id="tab-cluster" class="panel">
      <h2>Cluster Topology (Envoy Delta-xDS) &amp; Multi-Window SLOs</h2>
      <h3>SLO Burn-Rate Evaluation</h3>
      <pre id="sloOut">Loading...</pre>
      <h3>Envoy Delta-xDS Shard Routing Table</h3>
      <pre id="topoOut">Loading...</pre>
    </section>
  </main>

  <script>
    document.querySelectorAll('nav.tabs button').forEach(btn => {
      btn.addEventListener('click', () => {
        document.querySelectorAll('nav.tabs button').forEach(b => b.setAttribute('aria-selected', 'false'));
        document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
        btn.setAttribute('aria-selected', 'true');
        document.getElementById('tab-' + btn.dataset.tab).classList.add('active');
        refreshAll();
      });
    });

    function mkCell(text) { const td = document.createElement('td'); td.textContent = text; return td; }
    function mkBadge(text) {
      const span = document.createElement('span');
      span.className = 'badge ' + text;
      span.textContent = text;
      return span;
    }

    document.getElementById('newIdemBtn').addEventListener('click', () => {
      document.getElementById('f-idem').value = 'idem-ui-' + Date.now();
    });

    document.getElementById('submitForm').addEventListener('submit', async (e) => {
      e.preventDefault();
      const delaySec = Number(document.getElementById('f-delay').value || 0);
      const payloadStr = document.getElementById('f-payload').value;
      const bytes = Array.from(new TextEncoder().encode(payloadStr));
      const body = [{
        tenant_id: document.getElementById('f-tenant').value.trim(),
        idempotency_key: document.getElementById('f-idem').value.trim(),
        requested_tier: document.getElementById('f-tier').value,
        scheduled_epoch_ms: Date.now() + delaySec * 1000,
        execution_target: {
          invocation_type: 'HTTP_WEBHOOK',
          target_endpoint: document.getElementById('f-endpoint').value.trim()
        },
        payload_bytes: bytes
      }];
      const res = await fetch('/api/v1/jobs/submit', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body) });
      document.getElementById('submitOut').textContent = JSON.stringify(await res.json(), null, 2);
      await refreshAll();
    });

    document.getElementById('schedForm').addEventListener('submit', async (e) => {
      e.preventDefault();
      const body = {
        schedule_id: document.getElementById('s-id').value.trim(),
        tenant_id: document.getElementById('s-tenant').value.trim(),
        schedule_expr: document.getElementById('s-expr').value.trim(),
        priority_tier: document.getElementById('s-tier').value,
        execution_target: { invocation_type: 'HTTP_WEBHOOK', target_endpoint: 'http://mock-target:8080/cron' },
        overlap_policy: 'SKIP',
        misfire_policy: 'FIRE_ONE',
        max_runs: 100,
        runs_projected: 0,
        status: 'ACTIVE'
      };
      await fetch('/api/v1/schedules', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body) });
      await refreshAll();
    });

    document.getElementById('simDlqBtn').addEventListener('click', async () => {
      await fetch('/api/v1/dlq/simulate', { method: 'POST' });
      await refreshAll();
    });

    async function refreshAll() {
      const [summary, slos, jobs, scheds, dlq, topo] = await Promise.all([
        fetch('/api/v1/analytics/summary').then(r => r.json()),
        fetch('/api/v1/analytics/slos').then(r => r.json()),
        fetch('/api/v1/jobs').then(r => r.json()),
        fetch('/api/v1/schedules').then(r => r.json()),
        fetch('/api/v1/dlq').then(r => r.json()),
        fetch('/api/v1/cluster/topology').then(r => r.json()),
      ]);

      document.getElementById('st-total').textContent = summary.total_jobs;
      document.getElementById('st-submitted').textContent = summary.submitted;
      document.getElementById('st-completed').textContent = summary.completed;
      document.getElementById('st-cancelled').textContent = summary.cancelled;
      document.getElementById('st-dlq').textContent = summary.dead_lettered;
      document.getElementById('st-replayed').textContent = summary.replayed;
      document.getElementById('st-slo').textContent = slos[0] ? slos[0].severity : 'HEALTHY';

      const jobsBody = document.getElementById('jobsBody');
      jobsBody.replaceChildren();
      if (!jobs.length) {
        const tr = document.createElement('tr');
        const td = mkCell('No jobs submitted yet. Use tab 1 to submit a job.');
        td.colSpan = 6; tr.appendChild(td); jobsBody.appendChild(tr);
      } else {
        jobs.forEach(j => {
          const tr = document.createElement('tr');
          tr.appendChild(mkCell(j.job_id));
          tr.appendChild(mkCell(j.tenant_id));
          tr.appendChild(mkCell(j.priority_tier));
          const stTd = document.createElement('td'); stTd.appendChild(mkBadge(j.current_state)); tr.appendChild(stTd);
          tr.appendChild(mkCell(String(j.events.length)));
          const actTd = document.createElement('td');
          if (j.current_state !== 'CANCELLED' && j.current_state !== 'COMPLETED') {
            const btn = document.createElement('button');
            btn.className = 'btn btn-danger';
            btn.textContent = 'Cancel (4-Phase)';
            btn.onclick = async () => {
              await fetch('/api/v1/jobs/' + encodeURIComponent(j.tenant_id) + '/' + encodeURIComponent(j.job_id) + '/cancel', { method: 'POST' });
              await refreshAll();
            };
            actTd.appendChild(btn);
          } else {
            actTd.textContent = '—';
          }
          tr.appendChild(actTd);
          jobsBody.appendChild(tr);
        });
      }

      const schedBody = document.getElementById('schedBody');
      schedBody.replaceChildren();
      if (!scheds.length) {
        const tr = document.createElement('tr');
        const td = mkCell('No recurring schedules yet.');
        td.colSpan = 6; tr.appendChild(td); schedBody.appendChild(tr);
      } else {
        scheds.forEach(s => {
          const tr = document.createElement('tr');
          tr.appendChild(mkCell(s.schedule_id));
          tr.appendChild(mkCell(s.tenant_id));
          tr.appendChild(mkCell(s.schedule_expr));
          tr.appendChild(mkCell(String(s.runs_projected)));
          const stTd = document.createElement('td'); stTd.appendChild(mkBadge(s.status)); tr.appendChild(stTd);
          const actTd = document.createElement('td');
          const b = document.createElement('button');
          b.className = 'btn btn-sm btn-secondary';
          if (s.status === 'ACTIVE') {
            b.textContent = 'Pause';
            b.onclick = async () => { await fetch('/api/v1/schedules/' + encodeURIComponent(s.schedule_id) + '/pause', { method: 'POST' }); await refreshAll(); };
          } else {
            b.textContent = 'Resume';
            b.onclick = async () => { await fetch('/api/v1/schedules/' + encodeURIComponent(s.schedule_id) + '/resume', { method: 'POST' }); await refreshAll(); };
          }
          actTd.appendChild(b);
          tr.appendChild(actTd);
          schedBody.appendChild(tr);
        });
      }

      const dlqBody = document.getElementById('dlqBody');
      dlqBody.replaceChildren();
      if (!dlq.length) {
        const tr = document.createElement('tr');
        const td = mkCell('DLQ is empty. Click "Simulate Poison-Pill DLQ Entry" to test replay.');
        td.colSpan = 7; tr.appendChild(td); dlqBody.appendChild(tr);
      } else {
        dlq.forEach(d => {
          const tr = document.createElement('tr');
          tr.appendChild(mkCell(d.job_id));
          tr.appendChild(mkCell(d.tenant_id));
          tr.appendChild(mkCell(d.priority_tier));
          tr.appendChild(mkCell(d.error_fingerprint));
          tr.appendChild(mkCell(d.error_message));
          const stTd = document.createElement('td'); stTd.appendChild(mkBadge(d.replayed ? 'REPLAYED' : 'DEAD_LETTERED')); tr.appendChild(stTd);
          const actTd = document.createElement('td');
          if (!d.replayed) {
            const b = document.createElement('button');
            b.className = 'btn btn-sm';
            b.textContent = 'Replay';
            b.onclick = async () => { await fetch('/api/v1/dlq/' + encodeURIComponent(d.job_id) + '/replay', { method: 'POST' }); await refreshAll(); };
            actTd.appendChild(b);
          } else {
            actTd.textContent = 'Replayed';
          }
          tr.appendChild(actTd);
          dlqBody.appendChild(tr);
        });
      }

      document.getElementById('sloOut').textContent = JSON.stringify(slos, null, 2);
      document.getElementById('topoOut').textContent = JSON.stringify(topo, null, 2);
    }

    document.getElementById('refreshAllBtn').addEventListener('click', refreshAll);
    refreshAll();
  </script>
</body>
</html>"##;

#[derive(Parser, Debug)]
#[command(name = "control-plane")]
struct Args {
    #[arg(long, env = "LOCAL_REGION", default_value = "us-central1")]
    local_region: String,
    #[arg(long, env = "TOTAL_SHARDS", default_value_t = 64)]
    total_shards: u32,
    #[arg(long, env = "SCYLLA_CONTACT_POINTS", default_value = "")]
    scylla_contact_points: String,
    #[arg(long, env = "REDIS_URL", default_value = "")]
    redis_url: String,
    #[arg(long, env = "EDGE_REDIS_URL", default_value = "")]
    edge_redis_url: String,
    #[arg(long, env = "KAFKA_BROKERS", default_value = "")]
    kafka_brokers: String,
    #[arg(long, env = "S3_ENDPOINT", default_value = "")]
    s3_endpoint: String,
    #[arg(long, env = "S3_BUCKET", default_value = "scheduler-claim-check")]
    s3_bucket: String,
    #[arg(long, env = "SCHEDULER_NODE_PORT", default_value_t = 50051)]
    scheduler_node_port: u16,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:8090")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9097")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Wire production infrastructure clients when configured; fall back to in-memory stores for local runs.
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

    let redis: Arc<dyn LeaseStore> = if args.redis_url.trim().is_empty() {
        Arc::new(InMemoryTestLeaseStore::new())
    } else {
        Arc::new(RedisLeaseStore::connect(&args.redis_url).await?)
    };

    let edge_store: Arc<dyn EdgeStore> = if args.edge_redis_url.trim().is_empty() {
        Arc::new(InMemoryTestEdgeStore::new())
    } else {
        Arc::new(RedisEdgeStore::connect(&args.edge_redis_url).await?)
    };

    let producer: Arc<dyn DispatchProducer> = if args.kafka_brokers.trim().is_empty() {
        Arc::new(InMemoryTestDispatchProducer::new())
    } else {
        Arc::new(KafkaDispatchProducer::new(&args.kafka_brokers)?)
    };

    let claim_check: Arc<dyn ClaimCheckStore> = if args.s3_endpoint.trim().is_empty() {
        Arc::new(InMemoryTestClaimCheckStore::new())
    } else {
        Arc::new(S3ClaimCheckStore::new(&args.s3_endpoint, &args.s3_bucket)?)
    };

    let xds = XdsControlPlane::new();
    let router: Arc<dyn SchedulerNodeRouter> = if args.scylla_contact_points.trim().is_empty() {
        Arc::new(InMemoryTestSchedulerNodeRouter::with_xds(xds.clone()))
    } else {
        Arc::new(HttpSchedulerNodeRouter::direct_with_xds(
            xds.clone(),
            args.scheduler_node_port,
        )?)
    };
    // Keep Control Plane's xDS route table synced with ScyllaDB `shard_leases` so dashboard
    // job submissions, Phase 2 wheel evictions, and cluster topology views reflect live shard owners.
    if !args.scylla_contact_points.trim().is_empty() {
        let xds_sync = xds.clone();
        let store_sync = store.clone();
        let node_port = args.scheduler_node_port;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(500));
            loop {
                interval.tick().await;
                match store_sync.list_shard_leases(None).await {
                    Ok(leases) => {
                        let _ = xds_sync
                            .reconcile_from_leases(&leases, |owner| format!("{owner}:{node_port}"));
                    }
                    Err(err) => warn!(error = %err, "control-plane xds shard_leases sync error"),
                }
            }
        });
    }

    let ingress = Arc::new(
        IngressService::new(
            args.total_shards,
            store.clone(),
            redis,
            producer.clone(),
            claim_check,
            xds.clone(),
            router,
        )
        .with_edge_store(edge_store)
        .with_local_region(args.local_region.clone()),
    );
    let recurring = Arc::new(RecurringEngine::new(ingress.clone()).with_store(store));
    let cp = Arc::new(ControlPlaneService::new(
        Arc::new(ControlPlaneStore::new()),
        ingress,
        recurring,
        xds,
        producer,
    ));

    // Background Kafka consumer ingesting `jobs.events.lifecycle` emitted by all regional pods
    // so the Control Plane Dashboard reflects live cross-pod job transitions & DLQ events.
    if !args.kafka_brokers.trim().is_empty() {
        let brokers = args.kafka_brokers.clone();
        let rack = args.local_region.clone();
        let cp_bg = cp.clone();
        tokio::spawn(async move {
            let cfg = build_consumer_config(
                PriorityTier::Tier1,
                &brokers,
                "control-plane-lifecycle-group",
                &rack,
            );
            match cfg.create::<StreamConsumer>() {
                Ok(consumer) => {
                    if let Err(err) = consumer.subscribe(&[PriorityTier::lifecycle_topic()]) {
                        warn!(error = %err, "control-plane lifecycle kafka subscribe failed");
                        return;
                    }
                    loop {
                        match consumer.recv().await {
                            Ok(msg) => {
                                if let Some(payload) = msg.payload() {
                                    if let Ok(ev) = serde_json::from_slice::<LifecycleEvent>(payload) {
                                        cp_bg.store.ingest_lifecycle_event(ev);
                                    }
                                }
                                let _ = consumer.commit_message(&msg, CommitMode::Async);
                            }
                            Err(err) => warn!(error = %err, "control-plane lifecycle recv error"),
                        }
                    }
                }
                Err(err) => warn!(error = %err, "failed to create control-plane lifecycle consumer"),
            }
        });
    }

    // Expose Prometheus metrics on a dedicated port separate from the dashboard/API listener.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "control-plane metrics server exited");
        }
    });

    let app = Router::new()
        .route("/", get(|| async { Html(DASHBOARD_HTML) }))
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/api/v1/jobs/submit",
            post(
                |State(c): State<Arc<ControlPlaneService>>,
                 Json(mut items): Json<Vec<SubmitJobItem>>| async move {
                    // Enforce public-API invariants on dashboard submissions: server always mints
                    // UUIDv7 `job_id` and `tenant_policies` remains the sole residency source of truth.
                    for item in &mut items {
                        item.job_id = None;
                        item.parent_job_id = None;
                        item.is_recurring = false;
                        item.data_residency = None;
                    }
                    match c.submit_jobs(items, Utc::now().timestamp_millis()).await {
                        Ok(res) => (StatusCode::OK, Json(serde_json::json!({ "results": res }))),
                        Err(e) => {
                            // Surface Data Sovereignty rejections as HTTP 451 (Unavailable For Legal Reasons)
                            // to match Ingress Service semantics.
                            let status = if e.to_string().contains("SOVEREIGNTY_VIOLATION") {
                                StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
                            } else {
                                StatusCode::BAD_REQUEST
                            };
                            (status, Json(serde_json::json!({ "error": e.to_string() })))
                        }
                    }
                },
            ),
        )
        .route(
            "/api/v1/jobs/:tenant_id/:job_id/cancel",
            post(
                |State(c): State<Arc<ControlPlaneService>>,
                 Path((tenant_id, job_id)): Path<(String, String)>| async move {
                    match c.cancel_job(&tenant_id, &job_id).await {
                        Ok(res) => (StatusCode::OK, Json(serde_json::json!(res))),
                        Err(e) => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .route(
            "/api/v1/jobs",
            get(|State(c): State<Arc<ControlPlaneService>>| async move {
                Json(c.store.search_jobs(None, None, None))
            }),
        )
        .route(
            "/api/v1/jobs/:job_id",
            get(
                |State(c): State<Arc<ControlPlaneService>>, Path(job_id): Path<String>| async move {
                    match c.get_job(&job_id) {
                        Some(rec) => (StatusCode::OK, Json(serde_json::json!(rec))),
                        None => (
                            StatusCode::NOT_FOUND,
                            Json(serde_json::json!({ "error": "not found" })),
                        ),
                    }
                },
            ),
        )
        .route(
            "/api/v1/analytics/summary",
            get(|State(c): State<Arc<ControlPlaneService>>| async move { Json(c.analytics()) }),
        )
        .route(
            "/api/v1/analytics/slos",
            get(|State(c): State<Arc<ControlPlaneService>>| async move { Json(c.evaluate_slos()) }),
        )
        .route(
            "/api/v1/dlq",
            get(|State(c): State<Arc<ControlPlaneService>>| async move {
                Json(c.store.list_dlq(None))
            }),
        )
        // Synthetic DLQ injector for interactive dashboard testing of error-fingerprint triage & replay.
        .route(
            "/api/v1/dlq/simulate",
            post(|State(c): State<Arc<ControlPlaneService>>| async move {
                let job_id = format!("job_dlq_{}", Utc::now().timestamp_millis());
                let fp = compute_error_fingerprint("HTTP_500", "downstream_timeout");
                let env = TaskExecutionEnvelope {
                    job_id: job_id.clone(),
                    tenant_id: "payments".to_string(),
                    idempotency_key: format!("idem_{job_id}"),
                    priority_tier: PriorityTier::Tier1,
                    scheduled_epoch_ms: Utc::now().timestamp_millis(),
                    deadline_epoch_ms: None,
                    retry_count: 5,
                    execution_target: ExecutionTarget {
                        invocation_type: InvocationType::HttpWebhook,
                        target_endpoint: "http://mock-target:8080/webhook".to_string(),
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
                    data_residency: Default::default(),
                };
                c.store.ingest_lifecycle_event(LifecycleEvent::new(
                    &env,
                    JobLifecycleState::DeadLettered,
                    "dispatch-worker-0",
                    1,
                    "us-central1-a",
                    Some(fp.clone()),
                    Some("HTTP 500 downstream timeout after 5 attempts".to_string()),
                ));
                c.store.ingest_dlq_entry(DlqEntry {
                    job_id: job_id.clone(),
                    tenant_id: env.tenant_id.clone(),
                    priority_tier: env.priority_tier,
                    error_fingerprint: fp,
                    error_message: "HTTP 500 downstream timeout after 5 attempts".to_string(),
                    envelope: env,
                    replayed: false,
                });
                Json(serde_json::json!({ "simulated_dlq_job_id": job_id }))
            }),
        )
        .route(
            "/api/v1/dlq/:job_id/replay",
            post(
                |State(c): State<Arc<ControlPlaneService>>, Path(job_id): Path<String>| async move {
                    match c.replay_dlq_job(&job_id).await {
                        Ok(env) => (StatusCode::OK, Json(serde_json::json!({ "replayed": env }))),
                        Err(e) => (
                            StatusCode::NOT_FOUND,
                            Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .route(
            "/api/v1/schedules",
            get(|State(c): State<Arc<ControlPlaneService>>| async move { Json(c.list_schedules()) })
                .post(
                    |State(c): State<Arc<ControlPlaneService>>,
                     Json(sched): Json<RecurringSchedule>| async move {
                        let now = Utc::now().timestamp_millis();
                        match c.recurring.create_schedule(sched, now).await {
                            Ok((s, proj)) => {
                                for p in &proj {
                                    c.store.ingest_lifecycle_event(LifecycleEvent {
                                        event_id: format!("ev-rec-{}", p.job_id),
                                        job_id: p.job_id.clone(),
                                        tenant_id: s.tenant_id.clone(),
                                        idempotency_key: format!("rec:{}", s.schedule_id),
                                        priority_tier: p.assigned_tier,
                                        state: JobLifecycleState::Submitted,
                                        event_epoch_ms: now,
                                        worker_id: "recurring-engine".to_string(),
                                        fencing_token: 0,
                                        attempt: 0,
                                        error_fingerprint: None,
                                        error_message: None,
                                        availability_zone: "local".to_string(),
                                    });
                                }
                                (
                                    StatusCode::OK,
                                    Json(serde_json::json!({ "schedule": s, "projected": proj })),
                                )
                            }
                            Err(e) => (
                                StatusCode::BAD_REQUEST,
                                Json(serde_json::json!({ "error": e.to_string() })),
                            ),
                        }
                    },
                ),
        )
        .route(
            "/api/v1/schedules/:id/pause",
            post(
                |State(c): State<Arc<ControlPlaneService>>, Path(id): Path<String>| async move {
                    match c.recurring.pause_schedule(&id) {
                        Ok(s) => (StatusCode::OK, Json(serde_json::json!(s))),
                        Err(e) => (
                            StatusCode::NOT_FOUND,
                            Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .route(
            "/api/v1/schedules/:id/resume",
            post(
                |State(c): State<Arc<ControlPlaneService>>, Path(id): Path<String>| async move {
                    match c.recurring.resume_schedule(&id) {
                        Ok(s) => (StatusCode::OK, Json(serde_json::json!(s))),
                        Err(e) => (
                            StatusCode::NOT_FOUND,
                            Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .route(
            "/api/v1/cluster/topology",
            get(|State(c): State<Arc<ControlPlaneService>>| async move {
                Json(c.cluster_topology())
            }),
        )
        .with_state(cp);

    let listener = tokio::net::TcpListener::bind(args.listen_addr).await?;
    info!(addr = %args.listen_addr, "control-plane dashboard & API listening");
    axum::serve(listener, app).await?;
    Ok(())
}
