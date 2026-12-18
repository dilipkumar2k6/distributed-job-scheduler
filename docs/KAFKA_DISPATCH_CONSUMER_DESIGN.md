# Kafka Dispatch Consumer (`jobs.dispatch.<tier>`) — Production Design Specification

> **Canonical Reference**: `Planet_Scale_Distributed_Job_Scheduler` (`README.md` Sections 9–13, 15, 17)  
> **Status**: Ready for Review & Sign-Off Prior to Implementation

---

## Executive Summary (30-Second Reviewer Brief)

* **Embedded In-Process (No Middle Layer)**: Every Kubernetes Worker pod runs a single **Rust + Tokio** binary (`dispatch-worker`) combining upstream `rdkafka::StreamConsumer` intake with a bounded downstream Tokio execution pool (`500–1,500` concurrent async tasks, zero GC pauses).
* **3 Isolated Priority Tiers**: Separate Kafka topics (`jobs.dispatch.tier0/tier1/tier2`), separate consumer groups, and separate K8s `Deployment`s (`Tier 0`: `N+1` Guaranteed QoS $P99 < 20\text{ms}$; `Tier 1`: Work-Conserving Fair-Share $P99 < 200\text{ms}$; `Tier 2`: Elastic/Spot VMs $P99 < 5\text{s}$).
* **Zero OOM, Zero Rebalance Storms, Zero HoL Blocking**: Bounded fetch configs + `100%/70%` `pause()`/`resume()` while keeping `poll()` alive; shared partitions deflect slow tenants to `jobs.dispatch.<tier>.deferred` (drained back to active topics by a tiny stateless **Delay-Forwarder**), while heavy/noisy tenants pause directly on `DEDICATED` partitions.
* **Effectively-Once Execution via `scheduler-idemp-redis`**: Pipelined pre-flight (`cancelled:`, `idemp:`, `job:term:`), server-minted monotonic fencing tokens (`INCR fence:{job_id}` + `SET lease:{job_id} NX PX 5000`), `1.5s` CAS heartbeats, and zombie-safe terminal finalization (**zero ScyllaDB terminal writes**).
* **Full-Platform Rust Cargo Workspace Monorepo**: Shared `proto/` + `crates/*-kit` + independently deployable `services/` + `kind` 3-AZ Kubernetes harness.

### Quick Navigation
1. [Overall Architecture & Runtime Scope](#1-overall-architecture--runtime-scope) · 2. [Multi-AZ Deployment Topology & Partition Ownership](#2-multi-az-deployment-topology--partition-ownership) · 3. [End-to-End Envelope Lifecycle](#3-end-to-end-envelope-lifecycle) · 4. [Anti-OOM Flow Control & Offset Tracking](#4-anti-oom-flow-control--offset-tracking) · 5. [Cross-Tenant Isolation, Delay-Forwarder & Circuit Breaker](#5-cross-tenant-isolation-delay-forwarder--circuit-breaker) · 6. [Atomic Redis Pre-Flight, Leases & Fencing](#6-atomic-redis-pre-flight-leases--fencing-scheduler-idemp-redis) · 7. [Adapters, Retries, DLQ & Rebalance/Spot Shutdown](#7-adapters-retries-dlq--rebalancespot-shutdown) · 8. [Monorepo Blueprint & Prometheus Telemetry](#8-monorepo-blueprint--prometheus-telemetry) · 9. [Deployment, Automated Testing & Manual Verification](#9-deployment-automated-testing--manual-verification) · 10. [Pre-Implementation Sign-Off](#10-pre-implementation-sign-off)

---

## 1. Overall Architecture & Runtime Scope

![Worker-Tier Kafka Dispatch Consumer — Overall Architecture & Scope](assets/worker_tier_kafka_dispatch_overall_architecture.png)

* **Embedded Inside Every Worker Pod (No Separate Allocator Layer)**: Each Worker pod runs **Tokio** *(Rust's non-blocking async runtime, analogous to Go goroutines or Java virtual threads, multiplexing hundreds to thousands of I/O tasks onto a small OS thread pool via `epoll`/`kqueue`)* to drive **both sides**:
  * **Upstream (Kafka → Worker)**: `librdkafka` runs background C I/O & heartbeat threads, bridged into Tokio by `rdkafka::StreamConsumer` (`consumer.recv().await`). A single lightweight Tokio task uses `tokio::select!` to multiplex incoming records, completion acks, `10–25ms` watermark timers, `500ms` offset commits, and `SIGTERM`—never blocking an OS thread.
  * **Downstream (Worker → Redis / HTTP / gRPC)**: Admitted records acquire a `tokio::sync::Semaphore` permit and spawn onto the same Tokio runtime (`500–1,500` concurrent non-blocking calls, zero GC pauses, zero extra network hop).
* **Topics in Scope**:
  * Active per-tier topics: **`jobs.dispatch.tier0`** ($P99 < 20\text{ms}$), **`jobs.dispatch.tier1`** ($P99 < 200\text{ms}$), **`jobs.dispatch.tier2`** ($P99 < 5\text{s}$).
  * Companion deferral topics (`README.md` Section 13.2): **`jobs.dispatch.tier0.deferred`**, **`jobs.dispatch.tier1.deferred`**, **`jobs.dispatch.tier2.deferred`**.
    * *When `.deferred` is vs. isn't used*: **`DEDICATED`-partition tenants never use `.deferred` for backpressure** (`consumer.pause()` + `poll()` handles it directly at broker NVMe). `.deferred` exists strictly for (1) **`SHARED`-partition tenants** across our 15,000+ microservices (pausing a shared partition for 1 slow tenant would block healthy peers) and (2) **short ($\le 10\text{s}$) single-job transient retries / lease contention**. Keeping `.deferred` per-tier prevents `Tier 0` from ever queuing behind `Tier 2` (with `tier0.deferred` staying near-empty in steady state).

---

## 2. Multi-AZ Deployment Topology & Partition Ownership

Each regional 3-AZ cell runs **three physically isolated Kubernetes Worker `Deployment`s** (one `Deployment` per tier, each scaling to **hundreds–thousands of Worker pods** across Zones 1–3, sharing a Kafka Consumer Group so `P` partitions spread evenly across `M` pods):

![Regional Multi-AZ Worker Fleets & Kafka Consumer Group Topology](assets/kafka_worker_fleets_topology.png)

### 2.1. Core Concept: Kafka Partitions vs. Consumer Groups (Why Both Exist)

To understand how our Worker fleet scales horizontally without duplicate execution, keep these two orthogonal Kafka primitives distinct:

* **Partition (Unit of Storage, Ordering & Max Parallelism)**:
  * A Kafka topic (e.g., `jobs.dispatch.tier0`) is physically sharded into $P$ independent, append-only commit logs called **Partitions** (`P0, P1, ..., P(P-1)`), replicated across all 3 AZs (`RF=3`, `min.insync.replicas=2`).
  * Inside each partition, messages are strictly ordered with monotonically increasing **offsets** (`0, 1, 2, ...`).
  * **Hard Parallelism Rule**: Within any single Consumer Group, **at most 1 consumer pod can own a given partition at a time**. Therefore, $P$ is the hard upper bound on active parallel worker pods (`maxReplicas <= P`).
* **Consumer Group (Unit of Load-Balancing & Logical Subscriber Identity)**:
  * A **Consumer Group** (identified by `group.id`, e.g., `worker-dispatch-tier0`) is a logical fleet of $M$ Worker pods that **cooperate** to divide a topic's $P$ partitions evenly (`~P / M` partitions per pod) so every job is processed by **one** pod in the fleet—never broadcast to all $M$ pods.
  * Kafka tracks committed offsets **per `(group.id, topic, partition)`** in its internal `__consumer_offsets` topic.
  * **Same Group = Competing Workers (Queue Mode)**: All `300` Tier 0 pods share `group.id = worker-dispatch-tier0` so each job runs once.
  * **Different Groups = Independent Broadcast (Pub/Sub Mode)**: Two services with *different* `group.id`s (e.g., `clickhouse-sink` and `s3-audit-archiver` on `jobs.events.lifecycle`) each receive **100% of every message** at their own independent offsets and speed.

| Dimension | **Kafka Partition (`P`)** | **Kafka Consumer Group (`group.id`)** |
| :--- | :--- | :--- |
| **Core Role** | Physical shard of a topic; defines ordering and max concurrency. | Logical team of consumer pods sharing work and offset progress. |
| **Who Owns It** | Hosted on Kafka brokers (`1` leader + `2` cross-AZ ISR followers). | Coordinated by Kafka's Group Coordinator across K8s Worker pods. |
| **Scale Relationship** | Fixed at topic creation (expanded rarely); `P = 12` (`local-kind`) / `P = 1,200` (`gke-prod`). | Elastic pod count `M` scaled by HPA/KEDA (`3 → 12` local; `300 → 1,200` prod). |
| **Offset Tracking** | Offsets `0, 1, 2, ...` are local to each partition. | Committed cursor stored per `(group.id, topic, partition)`. |
| **When `M < P`** | Each pod owns multiple partitions (e.g., `1,200 / 300 = 4` partitions/pod). | All `M` pods stay busy; HPA can scale up to `P` instantly. |
| **When `M > P`** | Still at most `1` pod per partition. | **Excess `M - P` pods sit 100% idle** (wasted RAM/CPU)—why our HPA enforces `maxReplicas <= P`. |
| **When a Pod Crashes** | Partition data is unaffected (safely on broker NVMe). | Group Coordinator incrementally reassigns *only* the dead pod's partitions to surviving pods in the same group. |

> **Concrete Example in Our Design**: On `jobs.dispatch.tier0` (`P = 1,200` partitions in prod), our Deployment `worker-dispatch-tier0` runs `M = 300` pods all configured with `group.id = worker-dispatch-tier0` → each pod owns `4` partitions. When a spike hits, HPA scales `M` from `300 → 600` (`2` partitions/pod) and up to `1,200` (`1` partition/pod) with zero Kafka topic re-partitioning. Meanwhile, `worker-dispatch-tier1` uses a completely separate topic (`jobs.dispatch.tier1`) and separate group (`worker-dispatch-tier1`), so tiers never contend.

### 2.2. Single Partition Ownership & Pod Crash/Restart Failover

![Kafka Single Partition Ownership & Pod Crash/Restart Failover](assets/kafka_single_partition_ownership_failover.png)

* **Single Owner (`generation_id` + 2-Phase `CooperativeStickyAssignor`)**: Old owners revoke and commit (`onPartitionsRevoked`) before the Group Coordinator assigns the partition to a new pod under `generation_id + 1`. Stale pods receive `ILLEGAL_GENERATION`; during abrupt `SIGKILL` overlaps (`session.timeout.ms`), `scheduler-idemp-redis` atomic `lease:{job_id}` + monotonic fencing token ([Section 6](#6-atomic-redis-pre-flight-leases--fencing-scheduler-idemp-redis)) guarantees zero concurrent duplicate execution.
* **Fast Recovery & Crash-Loop Containment**: `SIGTERM` sends `LeaveGroup` for instant rebalance; hard crashes evict after `10–15s`. Incremental rebalancing limits a flapping pod to its own 2–4 partitions (`299` healthy pods never pause), backed by a pre-subscribe Redis/Kafka readiness check and K8s `CrashLoopBackOff`.

### 2.3. Partition-to-Pod Ratio, Multi-Topic Rules & Partition Classes

![Kafka Partition-to-Pod Ratio & Multi-Topic Consumption Rules](assets/kafka_partition_pod_ratio_rules.png)

* **Over-Partitioning (`P > M`)**: We provision `P = 1,200` partitions for `M = 300` steady-state pods (`4` partitions/pod) so HPA/KEDA can scale `4×` instantly without re-partitioning Kafka; each `(topic, partition)` is tracked and paused independently. *(Extra pods beyond `P` sit idle.)*
* **Multi-Topic Rule**: **Never** mix different priority tiers in one pod. Within the same tier, `.deferred` is consumed by a separate tiny stateless **Delay-Forwarder** Deployment (`2–6` pods, zero execution logic) that moves matured records back to active `jobs.dispatch.<tier>`.
* **Partition Classes** (`etcd` watch or header `x-partition-class: shared | dedicated`): `SHARED` partitions carry small/medium tenants (never paused for 1 slow tenant); `DEDICATED` partitions isolate high-volume/anchor/noisy tenants (paused directly at Kafka NVMe).

---

## 3. End-to-End Envelope Lifecycle

![Kafka Dispatch Consumer — End-to-End Envelope Lifecycle](assets/kafka_dispatch_consumer_lifecycle.png)

---

## 4. Anti-OOM Flow Control & Offset Tracking

### 4.1. Tiered Consumer & Concurrency Configuration

| Parameter | Tier 0 | Tier 1 | Tier 2 | Core Role |
| :--- | :--- | :--- | :--- | :--- |
| `enable.auto.commit` | `false` | `false` | `false` | Manual contiguous commits only after durable execution/deferral. |
| `partition.assignment.strategy` | `CooperativeStickyAssignor` | `CooperativeStickyAssignor` | `CooperativeStickyAssignor` | Incremental rebalances without stop-the-world pauses. |
| `client.rack` | `<pod-az>` | `<pod-az>` | `<pod-az>` | Local-AZ In-Sync Replica follower fetch (zero cross-AZ egress). |
| `max.poll.records` | `100` | `250` | `500` | Max records per `poll()` (`20%–33%` of worker cap). |
| `fetch.max.bytes` | `4 MB` | `8 MB` | `16 MB` | Hard wire fetch ceiling per broker response. |
| `max.poll.interval.ms` | `30000` | `60000` | `120000` | Application livelock/deadlock eviction timeout. |
| `session.timeout.ms` / `heartbeat.interval.ms` | `10000 / 3000` | `15000 / 3000` | `15000 / 3000` | Background process-crash detection to Group Coordinator. |
| `max_inflight_per_worker` | `500` | `1,000` | `1,500` | Global pod counting semaphore (drives `100%/70%` pause/resume). |
| `max_inflight_per_tenant` | `100` *(default)* | `200` *(default)* | `300` *(default)* | **Hard** per-tenant semaphore (`20%` of worker cap; `etcd`-overridable). |

<details>
<summary><strong>Expand: Detailed Rationale & Definitions for Every Config Option (Semaphores, KIP-392, In-Sync Replica, High Watermark, Tier Tuning)</strong></summary>

* **`max.poll.records` (`100` vs. `250` vs. `500`)**: Latency-vs.-throughput trade-off. Keep at **`20%–33%` of `max_inflight_per_worker`** so one `poll()` never heavily overshoots the cap. Tier 0 uses `100` (`20%`) for sub-ms iterations ($P99 < 20\text{ms}$) and tiny rebalance drain; Tier 2 uses `500` (`33%`) to amortize Fetch RPCs for bulk throughput.
* **`fetch.max.bytes` (`4 MB` vs. `8 MB` vs. `16 MB`)**: Caps wire/heap buffer allocation (`100` envelopes $\approx 300\text{KB}$ at $\le 3\text{KB}$ each). Lower `4 MB` on Tier 0 avoids GC/allocator spikes and prevents thousands of tasks from sitting buffered in client RAM adding hidden queueing delay; higher `16 MB` on Tier 2 maximizes zero-copy `sendfile` streaming throughput.
* **`max_inflight_per_worker` & Counting Semaphores**: A **counting semaphore** (`tokio::sync::Semaphore`) holds `N` permits (`500 / 1,000 / 1,500`). Tasks acquire 1 permit (`try_acquire`, non-blocking) before executing and release it on completion—protecting pod RAM, CPU, and HTTP/gRPC sockets. Drives `100%` High Watermark (`consumer.pause()`) and `70%` Low Watermark (`consumer.resume()`).
* **`max_inflight_per_tenant` (`100 / 200 / 300` — Hard `20%` Cap)**: Because an already-running HTTP/gRPC call cannot be preempted mid-flight, capping any single tenant at a **hard `20%` per pod** guarantees `80%` of sockets/threads stay immediately available when idle peers wake up. Below `20%`, **work-conserving borrowing** lets active tenants in both Tier 0 (within `N+1` $\le 66\%$ headroom) and Tier 1 (Fair-Share WFQ) borrow idle peer slots. On `SHARED` partitions, saturation deflects to `.deferred`; on `DEDICATED` partitions, it triggers `consumer.pause(tp)` (and anchor/heavy tenants can get dynamic `etcd` overrides up to `100%`).
* **`consumer.pause()` + Continuous `poll()`**: Paused partitions return **0 records** (flat RAM, zero OOM, backlog stays on Kafka NVMe) while continuous `poll(10–25ms)` keeps Group Coordinator heartbeats alive (zero rebalance storms).
* **`max.poll.interval.ms` (`30s` vs. `60s` vs. `120s`)**: Unlike `session.timeout.ms` (detects dead processes via heartbeats), `max.poll.interval.ms` detects a **hung/livelocked event loop** that stopped calling `poll()`. Because our non-blocking loop polls every `10–25ms` even while paused, backpressure never trips it. Tier 0 uses `30s` for faster hung-pod failover (safely above our `5s` rebalance drain); Tier 2 uses `120s` for stability on spot/heavy-batch nodes.
* **`client.rack = <pod-az>` (KIP-392 — Kafka 2.4+ Closest-Replica Fetching)**: By default, consumers always fetch from the Partition Leader even across AZs (paying cross-AZ egress & jitter). With `broker.rack` + `client.rack=<pod-az>`, a Zone 2 worker reads from Zone 2's local **In-Sync Replica** *(a follower caught up within `replica.lag.time.max.ms` holding every committed record up to the **High Watermark**—the highest offset confirmed replicated across all In-Sync Replicas, e.g., offset `102` when Leader's Log End Offset is `105`)*. Automatically falls back to the remote Leader if the local follower drops out of sync. *(Consumer reads only; producers always write to the Leader.)*

</details>

### 4.2. Dual-Watermark Hysteresis & Out-of-Order Offset Tracking
* **Global Pause (`100%` / `70%` Hysteresis)**: Pause all assigned partitions at `100%` of `max_inflight_per_worker` (or `80%` pod RSS); resume only at `<= 70%` to prevent oscillation. Every loop iteration (`10–25ms`) drains completion acks, evaluates watermarks, calls `poll()`, and commits safe offsets async every `500ms`.
* **Contiguous Offset Watermark Tracker (`PartitionOffsetTracker`)**: Because tasks finish **out of order**, each partition tracks `base_offset` (lowest uncommitted in-flight offset) + `completed_set` (bitset/min-heap). When offset `k` finishes, mark `k` and advance `base_offset` while `base_offset ∈ completed_set`. Kafka only commits `base_offset`. If one slow task pins `base_offset` beyond `max_offset_skew = 5,000`, that partition pauses until `base_offset` advances.

---

## 5. Cross-Tenant Isolation, Delay-Forwarder & Circuit Breaker

### 5.1. Shared Deflection vs. Dedicated Pause
* **Path A — `SHARED` Partition**: If Tenant A's circuit breaker is open or `try_acquire(A)` fails, **never pause the partition** and never buffer in RAM. Produce to **`jobs.dispatch.<tier>.deferred`** with `x-deliver-after-ms` (jittered `250ms–2s` for saturation, `5s–10s` for open CB), `x-defer-count`, and `x-defer-reason`; on Kafka ACK, mark the shared offset complete (**`0ms` delay to healthy peers**).
* **Path B — `DEDICATED` Partition**: When `tenant_inflight[X] >= max_inflight_per_tenant[X]`, call `consumer.pause(tp)` directly (resume at `70%`)—zero `.deferred` writes and zero impact on other tenants.

### 5.2. Stateless `.deferred` Delay-Forwarder & 3-Layer Anti-Cycle Guarantee
Instead of duplicating a second execution fleet on `.deferred`, a tiny stateless **Delay-Forwarder** (`worker-dispatch-<tier>-deferred`, `2–6` pods, **zero adapters/leases/Claim-Check**) waits until `Now() >= x-deliver-after-ms` (using local `pause()` up to `250ms`—no spin-loop) and forwards the record **back to active `jobs.dispatch.<tier>`**. Infinite ping-pong cycles are prevented by three guards:
1. **Exponential Jittered Backoff** (`250ms → 500ms → 1s → 2s → 5s`, or `10s` for open CB).
2. **Hard Hop & Deadline Cap**: If `x-defer-count >= 20` OR `Now() > deadline_epoch_ms`, route directly to **`jobs.dlq.<tier>`** (`DEFER_DEADLINE_EXCEEDED`).
3. **Automatic Dedicated-Partition Promotion**: Sustained `tenant_deflections_total` alerts the **Scheduler Coordinator** to isolate that noisy tenant onto a `DEDICATED` partition.

### 5.3. Downstream Tenant Circuit Breaker (`TenantCircuitBreaker`)

![Downstream Tenant Circuit Breaker (Per-Tenant 30s Sliding Window)](assets/downstream_tenant_circuit_breaker.png)

* **30s Sliding Ring Buffer (1s buckets)**: Trips `CLOSED → OPEN` at `samples >= 20` and error/timeout rate `> 50%`; stays `OPEN` for `10s` (zero sockets opened); admits `5` probe tasks in `HALF-OPEN` (`>= 80%` success → `CLOSED`, else re-opens `10s`).

---

## 6. Atomic Redis Pre-Flight, Leases & Fencing (`scheduler-idemp-redis`)

![Atomic Redis Pre-Flight, Lease Heartbeat & Zombie Fencing (scheduler-idemp-redis)](assets/redis_preflight_lease_zombie_fencing.png)

> **Why Kafka Consumers Need `scheduler-idemp-redis` (4 Things Kafka Alone Cannot Do)**:
> (1) **Cancellation Tombstones (`cancelled:{job_id}`, 24h)** — Kafka is append-only; drops cancelled jobs (**Zero Ghost Dispatches**). (2) **Terminal Idempotency Barrier (`idemp:` / `job:term:`, 24h–7d)** — converts at-least-once Kafka into effectively-once execution with zero ScyllaDB writes. (3) **Exclusive 5s Execution Leases (`lease:{job_id}`)** — prevents concurrent duplicate execution & enables `5s` Reaper crash recovery. (4) **Server-Minted Monotonic Fencing (`INCR fence:{job_id}`)** — rejects stalled zombie workers.

* **3-AZ Redis Cluster HA Topology (Section 12.1.7)**: `scheduler-idemp-redis` runs in **Redis Cluster mode** across all 3 Availability Zones (**3 Primaries + 3 Cross-AZ Replicas** in `local-kind`, scaling horizontally in GKE prod), dividing the 16,384 CRC16 hash slots symmetrically (`AZ-a: 0–5460`, `AZ-b: 5461–10922`, `AZ-c: 10923–16383`) with `AOF everysec` and cross-AZ replica promotion in `< 1s–2s`. Workers connect via `redis-rs` `ClusterConnection` (`cluster-async`) seeded with all 3 AZ headless hostnames—automatically refreshing slot maps on `MOVED`/`ASK` redirections during primary failover.
* **Pre-Flight (`< 1.0ms` local-AZ, 2 pipelined RTTs in Redis Cluster)**: Fan out `EXISTS cancelled:{job_id}` + `GET idemp:{tenant}:{key}` + `GET job:term:{tenant}:{job_id}` in parallel across cluster shards via `redis::pipe()` on `ClusterConnection` (if hit → mark offset complete), then execute the `{job_id}` hash-tagged Lua script (guaranteed single-slot co-location for `lease:{job_id}` + `fence:{job_id}`) to atomically check `lease:{job_id}`, mint a strictly monotonic fencing token via `INCR fence:{job_id}` (`1 → 2 → 3`, `24h` TTL outliving expired leases), and set `lease:{job_id} = "{worker_id}:{token}" PX 5000`.
* **1.5s CAS Heartbeat & Zombie Finalizer**: Background task renews `PEXPIRE` via Lua CAS every `1,500ms`; if CAS returns `0`, immediately calls `CancellationToken::cancel()`. On completion, CAS-verifies `lease:{job_id}`, writes `idemp:` + `job:term:`, deletes `lease:{job_id}`, and emits async to **`jobs.events.lifecycle`** (→ ClickHouse / S3). **Zero ScyllaDB terminal writes.**

<details>
<summary><strong>Expand: Exact Redis Lua Scripts (Fencing Lease Acquisition & 1.5s CAS Heartbeat)</strong></summary>

```lua
-- 1. PREFLIGHT_ACQUIRE_LEASE (co-located in 1 CRC16 slot via {job_id} hash tag)
-- KEYS[1] = "lease:{<job_id>}" (5000ms), KEYS[2] = "fence:{<job_id>}" (24h)
-- ARGV[1] = worker_id, ARGV[2] = lease_ttl_ms (5000)
if redis.call("EXISTS", KEYS[1]) == 1 then
  return {0, 0}  -- LEASE_CONTENTION
end
local token = redis.call("INCR", KEYS[2])       -- Server-minted monotonic: 1 -> 2 -> 3
redis.call("EXPIRE", KEYS[2], 86400)
redis.call("SET", KEYS[1], ARGV[1] .. ":" .. tostring(token), "PX", ARGV[2])
return {1, token}
```

```lua
-- 2. CAS_RENEW_LEASE (every 1500ms; returns 0 -> worker cancels local CancellationToken)
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
else
  return 0
end
```

*(Note: Per-job execution fencing tokens are minted by `scheduler-idemp-redis` via `INCR fence:{job_id}`, distinct from Scheduler Shard ownership fencing tokens $\tau$ minted by the Zonal Coordinator Raft Group + ScyllaDB Paxos LWT.)*

</details>

---

## 7. Adapters, Retries, DLQ & Rebalance/Spot Shutdown

* **Ingress Shard-Fencing High-Water-Mark Filter (`README.md` Section 8.4.4)**: Before spawning a worker task or hitting Redis, the consumer maintains `HighestSeenToken[ShardID] = max(HighestSeenToken[ShardID], x-shard-fencing-token)`. Any late zombie envelope carrying `shard_fencing_token < HighestSeenToken[ShardID]` is immediately dropped and its offset marked complete.
* **All 5 Pluggable Execution Adapters (`README.md` Sections 9.3.2 & 9.4)**:
  1. **HTTP/REST Webhook Adapter** (HTTP/2 connection pooling, mTLS, OTel `traceparent` injection)
  2. **High-Performance gRPC Adapter** (HTTP/2 multiplexed Protobuf RPC)
  3. **Tenant Private Queue / BYOW Adapter** (`jobs.tenant.<tenant_id>.<activity_name>` forwarding)
  4. **Ephemeral Sandbox / Serverless Adapter** (Firecracker microVM / AWS Lambda IAM SigV4 / isolated K8s Job)
  5. **CloudEvent / PubSub Fan-Out Adapter (`EVENT_TOPIC`)** (wraps payload as CloudEvents 1.0 and publishes to downstream EventBridge/PubSub/Kafka topics)
* **Claim-Check Payloads**: $\le 2\text{KB}$ (`92%`) run inline; $> 2\text{KB}$ stream from regional S3/GCS via local NVMe LRU cache.
* **Recurring Concurrency Lock Release (`README.md` Section 5.6)**: If `envelope.parent_recurring_job_id` is set (`FORBID`/`REPLACE` rules), the worker releases `lock:recurring:{tenant_id}:{recurring_job_id}` in `scheduler-idemp-redis` upon terminal completion or DLQ routing.
* **Expired-Lease Reaper Service (`README.md` Section 9.7)**: A lightweight companion `services/lease-reaper` scans expired `5s` worker leases (from `SIGKILL`/OOM-killed workers whose partition offset was already advanced past or stuck) and re-enqueues the task to `jobs.dispatch.<tier>` with incremented `retry_count` (or routes directly to `jobs.dlq.<tier>` once `retry_count >= max_retries`).
* **Outcome Mapping**:

| Outcome | Examples | Action |
| :--- | :--- | :--- |
| **Success** | HTTP `200–299`, gRPC `OK`, Queue Ack | CAS-commit Redis `idemp:` + `job:term:`, emit `COMPLETED` to `jobs.events.lifecycle`, mark offset complete. |
| **Transient** | HTTP `429/503/5xx`, gRPC `UNAVAILABLE` / `DEADLINE_EXCEEDED` | $t_{\text{retry}} = \min(t_{\max}, t_{\text{base}} \cdot 2^{\text{retry\_count}}) \cdot \text{Uniform}(0.5, 1.5)$ (honoring `Retry-After`). Route to `.deferred` ($\le 10\text{s}$) or `BatchSubmitJobs` ($> 10\text{s}$) if `retry_count < max_retries`; emit `RETRYING`, mark offset complete. |
| **Poison Pill / Non-Retryable** | HTTP `4xx` (excl. `429`), `INVALID_ARGUMENT`, parse error, `retry_count >= max_retries` | Publish envelope + stack trace + `error_fingerprint` to **`jobs.dlq.<tier>`**, write `DEAD_LETTERED` to `job:term:`, emit `jobs.events.lifecycle`, mark offset complete. |

* **Rebalance & Tier 2 Spot VM Preemption (`30s` Notice)**:
  * `onPartitionsRevoked`: pause revoked partitions → drain in-flight up to `5s` → sync commit `base_offset` → cancel & CAS-release remaining leases.
  * `SIGTERM` / Spot Preemption: Tier 2 runs `terminationGracePeriodSeconds: 25` (inside `30s` cloud warning) → pause all partitions → drain `15–20s` → sync commit all `base_offset`s → send `LeaveGroup` for immediate reassignment → CAS-release unfinished leases for `5s` Reaper recovery.
  * `onPartitionsLost`: skip commit, cancel local contexts, drop trackers.

---

## 8. Monorepo Blueprint & Prometheus Telemetry

Organized as a **single Rust Cargo Workspace Monorepo** for the entire Distributed Job Scheduler (this implementation delivers the **complete Worker tier in a single phase**: `proto/`, shared `crates/`, `services/dispatch-worker`, `services/deferred-forwarder`, `tools/job-gen`, full tests, and `deploy/k8s/`):

```text
distributed-jobs-schedular-design/
├── Cargo.toml                           # Workspace root (shared deps & release profiles)
├── proto/scheduler/v1/                  # jobs.proto, envelope.proto, lifecycle.proto, internal_stage.proto
├── crates/                              # Shared internal Rust libraries (zero duplication across services)
│   ├── common-types/                    # [Worker Scope] JobId (UUIDv7/v5), TenantId, PriorityTier, HLC, Envelope
│   ├── kafka-kit/                       # [Worker Scope] client.rack, CooperativeSticky, OffsetTracker, FlowControl, DLQ/Lifecycle
│   ├── redis-kit/                       # [Worker Scope] Pre-flight pipeline, {job_id} Lua INCR fence + lease, 1.5s CAS heartbeat
│   ├── config-kit/                      # [Worker Scope] Regional etcd watcher (per-tenant caps, SHARED/DEDICATED map)
│   ├── telemetry-kit/                   # [Worker Scope] Prometheus /metrics + OpenTelemetry trace propagation
│   └── scylla-kit/                      # [Future]       ScyllaDB LOCAL_QUORUM driver & Paxos LWT shard_leases
├── services/                            # Independently deployable binaries (1 slim container each)
│   ├── dispatch-worker/                 # [Worker Scope] dispatch_loop, isolation/{semaphore,classifier,cb}, execution/{pool,claim_check (S3+LRU),adapters (HTTP/2, gRPC, Tenant Queue, Sandbox)}
│   ├── deferred-forwarder/              # [Worker Scope] Lightweight stateless Delay-Forwarder (2-6 pods/tier -> active topic or DLQ)
│   ├── ingress-gateway/                 # [Future]       Edge BatchSubmitJobs / GetJobStatus / CancelJob + job:raw
│   ├── ingestion-consumer/              # [Future]       Bands 2/3/4 Kafka consumers -> ScyllaDB + Smart LB push
│   ├── scheduler-node/                  # [Future]       Unified Scheduler Node (4-Tier HTW, Loader, WFQ Deferral)
│   ├── scheduler-coordinator/           # [Future]       Zonal Coordinator 3-AZ Raft + Paxos LWT + Envoy xDS
│   ├── recurring-projector/             # [Future]       Cron/Recurring Projection Consumer & Reconciler
│   ├── lease-reaper/                    # [Future]       Expired lease:{job_id} scanner & re-enqueuer
│   └── dlq-replayer/                    # [Future]       Rate-limited ReplayDLQJobs Control Plane service
├── tools/job-gen/                       # [Worker Scope] CLI load & fault-scenario generator for manual verification
├── tests/dispatch_worker/               # flow_control, cross_tenant_isolation, offset_tracker, idempotency_fencing, claim_check, adapters, deferred_forwarder
└── deploy/k8s/                          # kind-3az.yaml, infra/{kafka,redis,etcd,minio-s3,prometheus,mock-target}, services/{dispatch-worker,deferred-forwarder}
```

* **Prometheus (3 Active Roles)**: (1) Scrapes `/metrics` for Tier SLO alerts (`dispatch_e2e_latency_ms`, `worker_inflight_tasks`, `worker_ram_utilization_ratio`, `worker_paused_partitions`, `lease_fencing_rejections_total`, `dlq_routed_total`), (2) feeds closed-loop lag to upstream Scheduler WFQ and `tenant_deflections_total` to Scheduler Coordinator for dedicated-partition quarantine, and (3) drives K8s HPA/KEDA autoscaling.

---

## 9. Deployment, Automated Testing & Manual Verification

### 9.1. End-to-End Deployment (Local `kind` 3-AZ → Production GKE)
Both local development and cloud production share the exact same **Kustomize** base manifests under `deploy/k8s/`, differing only by overlay (`overlays/local-kind` vs. `overlays/gke-prod`):

1. **Bootstrap 3-AZ Local Cluster (`make k8s-up`)**:
   * Runs `kind create cluster --config deploy/k8s/kind-3az.yaml` provisioning 3 worker nodes labeled `topology.kubernetes.io/zone=us-central1-a|b|c`.
   * Applies `deploy/k8s/infra/`:
     * **3-Broker Rack-Aware Kafka** (`broker.rack` per AZ, `RF=3`, `min.insync.replicas=2`) + a one-shot `kafka-topic-init` Job creating `jobs.dispatch.tier0/1/2`, `jobs.dispatch.tier0/1/2.deferred`, `jobs.dlq.tier0/1/2`, and `jobs.events.lifecycle`.
     * **6-Node Multi-AZ `scheduler-idemp-redis` Cluster** (`StatefulSet/scheduler-idemp-redis` with `replicas: 6`, `topologySpreadConstraints` across 3 AZs = **3 Primaries + 3 Cross-AZ Replicas**, `cluster-enabled yes`, `AOF everysec`, `cluster-node-timeout 2000`, bootstrapped by an idempotent `scheduler-idemp-redis-cluster-init` Job), **3-Node 3-AZ `etcd` Raft Config Store** (`StatefulSet/etcd`, `replicas: 3`, 1 node/AZ), **MinIO (S3-compatible object store for `> 2KB` Claim-Check testing)**, **3-AZ Active-Active HA Prometheus** (`StatefulSet/prometheus`, `replicas: 3`, 1 pod/AZ, unique `external_labels.prometheus_replica` for downstream deduplication, pre-configured to scrape worker `/metrics`), and a **Mock HTTP/2 + gRPC Target** (with configurable latency & error-rate injection endpoints).
2. **Build & Deploy Rust Services (`make deploy-workers`)**:
   * Builds slim multi-stage Docker images for `dispatch-worker` and `deferred-forwarder`, loads them into `kind` (`kind load docker-image`), and applies `deploy/k8s/services/`:
     * `worker-dispatch-tier0` (`N+1` pod anti-affinity across all 3 AZs, Guaranteed QoS, Downward API `NODE_ZONE -> client.rack`).
     * `worker-dispatch-tier1` (Fair-Share WFQ + hard `20%` per-pod semaphore).
     * `worker-dispatch-tier2` (`terminationGracePeriodSeconds: 25` Spot profile + KEDA `ScaledObject` on Kafka lag).
     * `deferred-forwarder-tier0/1/2` (lightweight `2`-pod stateless Delay-Forwarder Deployments).
3. **Production GKE Promotion**: Swap only the overlay (`kubectl apply -k deploy/k8s/overlays/gke-prod`) to point at managed 3-AZ Kafka, 3-AZ Redis Cluster, regional KMS/S3, and dedicated Tier 0 / Spot Tier 2 GKE node pools.

### 9.2. Automated Testing Pyramid (CI Gate)

| Layer | Command | Infrastructure | What It Proves Automatically |
| :--- | :--- | :--- | :--- |
| **1. Fast Unit Tests** | `cargo test --workspace` | None (in-memory, `< 5s`) | `PartitionOffsetTracker` out-of-order commits & `max_offset_skew` pause; `FlowControlController` `100%/70%` hysteresis; `TenantSemaphore` hard `20%` cap; `TenantCircuitBreaker` 30s ring buffer (`CLOSED→OPEN→HALF-OPEN`); jitter backoff math. |
| **2. Live Integration Suite** | `make test-integration` | Local `kind` 3-AZ Kafka + Redis + `etcd` + Mock Target | (a) End-to-end `Tier 0/1/2` dispatch → Redis `job:term:` + `jobs.events.lifecycle`; (b) Anti-OOM `pause()` + `poll()` alive (`0` rebalances, flat RSS); (c) Shared-partition slow Tenant A deflected to `.deferred` while Tenant B executes `< 20ms`; (d) Dedicated-partition Tenant X pauses cleanly; (e) `cancelled:{job_id}` drops job (`0` executions) & duplicate delivery skips; (f) `INCR fence:{job_id}` rejects stale zombie finalize; (g) `max_defer_hops` breaks cycle → `jobs.dlq.<tier>`. |
| **3. Fault & Chaos Suite** | `make test-chaos` | Local `kind` 3-AZ | `SIGKILL` pod kill (`--grace-period=0`) verifies `session.timeout` failover + zero duplicate execution; `SIGTERM` verifies `25s` Spot drain + clean `LeaveGroup`; Mock Target `503` storm verifies circuit breaker trip & recovery. |

### 9.3. Manual Run & Verification Playbook

```bash
# 1. Bring up the full 3-AZ Kubernetes stack & verify all pods and topics are Ready
make k8s-up && make deploy-workers
kubectl get pods -n scheduler -o wide

# 2. Send a mixed-tier workload (Tier 0, Tier 1, Tier 2) using the built-in load generator CLI
cargo run --bin job-gen -- --tier tier0 --tenant payments --count 100
cargo run --bin job-gen -- --tier tier1 --tenant notifications --count 500

# 3. Verify 6-node scheduler-idemp-redis Cluster HA health, terminal barrier, cancellation tombstone, and zero duplicate execution
kubectl exec -n scheduler scheduler-idemp-redis-0 -- redis-cli cluster info | grep -E "cluster_state|cluster_slots_assigned|cluster_known_nodes"
kubectl exec -n scheduler scheduler-idemp-redis-0 -- redis-cli cluster nodes
kubectl exec -n scheduler scheduler-idemp-redis-0 -- redis-cli -c SET "cancelled:job_test_cancel_1" "1" EX 3600
cargo run --bin job-gen -- --tier tier0 --tenant payments --job-id job_test_cancel_1
# Expected: Mock Target receives 0 calls; worker logs SKIP_CANCELLED & commits offset.
# Primary failover drill: kill a Redis primary and verify cross-AZ replica promotion + seamless worker MOVED refresh
kubectl delete pod -n scheduler scheduler-idemp-redis-0 --grace-period=0 --force

# 4. Verify Cross-Tenant Isolation (Slow Tenant A vs. Healthy Tenant B on a SHARED partition)
# Configure Mock Target to add 500ms latency for tenant-a, then flood tenant-a while sending tenant-b
curl -X POST http://localhost:8080/admin/fault -d '{"tenant":"tenant-a","delay_ms":500}'
cargo run --bin job-gen -- --tier tier1 --tenant tenant-a --count 2000 &
cargo run --bin job-gen -- --tier tier1 --tenant tenant-b --count 50
# Expected: tenant-b completes immediately (< 50ms); tenant-a excess deflects to jobs.dispatch.tier1.deferred.

# 5. Verify Spot SIGTERM Drain & Abrupt SIGKILL Failover
kubectl delete pod -n scheduler -l app=worker-dispatch-tier2 --grace-period=25   # Clean drain + LeaveGroup
kubectl delete pod -n scheduler -l app=worker-dispatch-tier0 --grace-period=0 --force  # SIGKILL + Redis lease guard

# 6. Inspect Live Prometheus Metrics & SLOs
kubectl port-forward -n scheduler svc/prometheus 9090:9090
# Query in browser (http://localhost:9090):
#   histogram_quantile(0.99, rate(dispatch_e2e_latency_ms_bucket{tier="tier0"}[1m]))
#   worker_inflight_tasks / worker_paused_partitions / tenant_deflections_total / lease_fencing_rejections_total
```

---

## 10. Pre-Implementation Sign-Off

1. **Language — Rust (`tokio` + `rdkafka` + `redis-rs` + `tonic` / `reqwest`)**: Zero GC pauses for Tier 0 $P99 < 20\text{ms}$, lowest RSS (no 2× GC heap tax), compile-time race safety, and matches our Rust Scheduler Nodes. **Confirmed?**
   <details>
   <summary>Expand: Rust vs. Go vs. Java Comparison</summary>

   | Criterion | **Rust (Recommended)** | Go (`franz-go`) | Java (`kafka-clients`) |
   | :--- | :--- | :--- | :--- |
   | **Tail Latency ($P99 < 20\text{ms}$)** | **Best** — Zero GC pauses; deterministic RAII eliminates GC-induced lease expiries. | Good — Sub-ms GC normally; allocation bursts can add 5–15ms jitter. | Moderate — Needs ZGC/G1 tuning to avoid STW zombie pauses. |
   | **Memory Determinism** | **Best** — Lowest RSS, zero GC headroom tax. | Good — Needs `GOMEMLIMIT` tuning. | Highest RSS (JVM overhead). |
   | **Concurrency Safety** | **Best** — Compile-time `Send`/`Sync`. | Runtime `-race` detector. | Runtime discipline. |
   | **Stack & Build** | Matches Rust Scheduler Nodes; slower compiles + `librdkafka` C dep. | Fastest compile & pure-Go Kafka. | Native Kafka client; slower startup. |

   </details>
2. **Kubernetes Integration Harness (`deploy/k8s/` + `kind` 3-AZ + Kustomize)**: 3-broker rack-aware Kafka (`client.rack` via Downward API) + `scheduler-idemp-redis` + `etcd` + Prometheus + mock HTTP/2 & gRPC target + Tier 0/1/2 Deployments (`N+1`, Fair-Share, Spot `25s` `SIGTERM` + KEDA) + fast `cargo test` unit tests. **Confirmed?**
3. **Complete Single-Phase Worker Scope**: Implement the **entire Worker tier in one phase** inside the Cargo workspace — `proto/`, `crates/{common-types,kafka-kit,redis-kit,config-kit,telemetry-kit}`, `services/dispatch-worker` (all 4 execution adapters: HTTP/2, gRPC, Tenant Queue/BYOW, and Ephemeral Sandbox + full S3/MinIO Claim-Check resolver with local LRU cache), `services/deferred-forwarder`, `tools/job-gen`, full unit/integration/chaos tests, and `deploy/k8s/` manifests. **Confirmed?**
4. **Retry Routing**: Short backoffs ($\le 10\text{s}$) via `jobs.dispatch.<tier>.deferred`; longer backoffs ($> 10\text{s}$) via `BatchSubmitJobs` (Bands 3/4). **Confirmed?**
