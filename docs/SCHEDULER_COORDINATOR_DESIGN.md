# Scheduler Coordinator / Zonal Coordinator (`services/scheduler-coordinator`) — Technical Implementation Specification

> **Canonical Architecture Reference**: `Planet_Scale_Distributed_Job_Scheduler` ([README.md](README.md) Sections 8.1–8.9, 12.1.4).
> **Status**: Ready for Review & Sign-Off Prior to Implementation.

---

## 1. Purpose, Scope & Symmetrical 3-AZ Control-Plane Topology

The **Scheduler Coordinator** (modeled after Meta's ShardManager and Google's Slicer) is a **decoupled compute-tier orchestrator** that maps every active logical compute shard `ShardID = (tenant_id, time_bucket, virtual_shard_id)` to **exactly one** physical **Unified Scheduler Node Pod** with a strictly monotonic fencing token $\tau$.

* **What It Does NOT Manage**: It never manages ScyllaDB, Redis, or Kafka storage partitioning (those clusters self-manage via Gossip/Raft/KRaft).
* **Decentralized Symmetrical Zonal Coordinator Groups (`README.md` Sections 8.6 & 12.1.4)**: Rather than one monolithic coordinator tracking `960,000` shards, each region partitions shard space across independent **3-AZ Zonal Coordinator groups** (`Group A: 0–320K`, `Group B: 320K–640K`, `Group C: 640K–960K`). **Yes — each group runs `3` replicas (`1` Primary + `2` cross-AZ Standbys), so `3 groups × 3 replicas = 9 total Coordinator pods` in the region** (`3` pods per AZ: `1` active primary + `2` hot standbys for the other two groups). Losing an entire AZ impacts only `1/3` of groups (re-elected in `< 500ms`), leaving the other `2/3` untouched *(in `local-kind`, running `1` group = `3` pods suffices for lightweight testing, while `gke-prod` runs `3+` groups = `9+` pods)*:

  | Availability Zone | **Group A (`0–320K`)** | **Group B (`320K–640K`)** | **Group C (`640K–960K`)** | Pods in AZ |
  | :--- | :--- | :--- | :--- | :--- |
  | **`AZ-a` (Zone 1)** | **Primary (Leader)** | Standby | Standby | **3 pods** |
  | **`AZ-b` (Zone 2)** | Standby | **Primary (Leader)** | Standby | **3 pods** |
  | **`AZ-c` (Zone 3)** | Standby | Standby | **Primary (Leader)** | **3 pods** |
  | **Total** | **3 pods** | **3 pods** | **3 pods** | **9 pods total** |

```text
                       Regional 3-AZ etcd Raft Cluster (Leader Leases + Dynamic Policy Store)
                                              │  Lease KeepAlive + Watch (vN)
                                              ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                    ZONAL COORDINATOR GROUP (3 Replicas: 1/AZ — Leader + 2 Standbys)             │
│                                                                                                 │
│  ┌──────────────────────────────┐    ┌───────────────────────────────┐    ┌──────────────────┐  │
│  │ Leader Election & Hydration  │    │ Shard Ring & AZ Bin-Packer    │    │ Health Monitor   │  │
│  │ • etcd Lease (500ms failover)│───►│ • [0, 2^64-1] Completeness    │◄───│ • 500ms gRPC HB  │  │
│  │ • Hydrates from shard_leases │    │ • AZ Anti-Affinity + Churn Cap│    │ • 3 missed=DEAD  │  │
│  └──────────────┬───────────────┘    │ • 10s Orphan Reconciliation   │    │ • Graceful Drain │  │
│                 │                    └──────────────┬────────────────┘    └──────────────────┘  │
│                 │                                   │                                           │
│                 ▼                                   ▼                                           │
│  ┌──────────────────────────────┐    ┌───────────────────────────────────────────────────────┐  │
│  │ ScyllaDB Paxos LWT Committer │    │ Envoy Delta-xDS Control Plane Server (gRPC :18000)    │  │
│  │ • IF fencing_token < τ_new   │    │ • Streams Delta RDS/EDS updates (< 50ms convergence)  │  │
│  │ • Authoritative shard_leases │    │ • ACK/NACK rollback + 30s shard_leases reconciliation │  │
│  └──────────────┬───────────────┘    └───────────────────────────┬───────────────────────────┘  │
└─────────────────┼────────────────────────────────────────────────┼──────────────────────────────┘
                  │ Paxos LWT                                      │ Delta-xDS (RDS/EDS)
                  ▼                                                ▼
   ScyllaDB async_tier_global.shard_leases             Envoy Shard-Aware Smart LB (Data Plane)
```

---

## 2. Leader Election & Durable Source of Truth (`etcd` Lease + ScyllaDB LWT)

### 2.1. Leader Election Trade-Off: `etcd` Raft Leases vs. Embedded Raft (`openraft`)

Both options provide `2/3` multi-AZ Raft majority quorum (`< 500ms` leader failover) while keeping **ScyllaDB `shard_leases` (Paxos LWT)** as the durable shard-assignment source of truth:

| Dimension | **Option A: `etcd` Raft Lease (Recommended for Lean Impl)** | **Option B: Embedded Raft (`openraft` per Zonal Group)** |
| :--- | :--- | :--- |
| **Coordinator Pod State** | **100% Stateless** (zero PVCs, zero WAL fsync, zero Raft snapshots). | **Stateful** (requires NVMe PVC per pod for Raft WAL + log compaction/snapshots). |
| **Failure Isolation** | Shares our **own dedicated regional 3-AZ `etcd` Raft cluster** (`StatefulSet/etcd` in `deploy/k8s/infra/base.yaml`, 1 node/AZ — **never** Kubernetes' internal `kube-system` `etcd`); if our `etcd` loses `2/3` quorum, new leader elections pause (active Scheduler Nodes keep ticking). | **Complete Isolation**: Each Zonal Coordinator group (`Group A/B/C`) runs its own independent 3-node Raft log—immune to our `etcd` Config Store outages. |
| **Operational & Code Weight** | **Lightest in practice**: ~80 lines of `etcd-client` (`LeaseGrant` + `KeepAlive` + `Watch`); zero Raft membership-change bugs on pod replacement. | **Heavier to build & operate**: ~1,500+ lines for `openraft` WAL, snapshot streaming, `AddLearner`/`ChangeMembership` on pod restarts, and Jepsen-style edge cases. |
| **Multi-Purpose Reuse Across Platform** | **High reuse**: One dedicated 3-AZ `etcd` cluster powers **(1)** Zonal Coordinator leader leases, **(2)** Worker live policies (`max_inflight_per_tenant`, `SHARED`/`DEDICATED` partition classes), **(3)** Coordinator declarative topology policies (churn cap, AZ anti-affinity, canary rollouts), and **(4)** Recurring Reconciler Daemon leader election. | **Single-purpose only**: Embedded Raft handles *only* Zonal Coordinator leader election—you still must deploy and operate the regional 3-AZ `etcd` cluster separately for dynamic config, policies, and Reconciler election. |
| **Recommendation** | Best default when regional 3-AZ `etcd` already exists—far simpler and safer to ship with zero PVC management. | Choose if you want strict zero-dependency blast-radius isolation between `etcd` Config Store and Coordinator leader elections (matching `README.md` Sec 12.1.4 literally). |

*(Under Option A, each Zonal Coordinator group runs `3` stateless Rust replicas spread across `AZ-a`, `AZ-b`, `AZ-c`:)*
1. **Leader Election via Regional 3-AZ `etcd` Raft Cluster**:
   * All 3 replicas compete for a per-group lease key (`/scheduler/coordinator/groups/<group_id>/leader`) using `etcd` `LeaseGrant(TTL = 2s)` + `TXN (CreateRevision == 0)` + `KeepAlive(500ms)`.
   * Standby replicas hold a persistent HTTP/2 gRPC **`Watch`** stream on the leader key (zero polling!). **Who triggers the push**: the **`etcd` server's own Raft leader (`lessor`)**—when the active Coordinator leader stops sending `500ms` `KeepAlive` pings, `etcd`'s `2/3` Raft quorum expires the `2s` lease, commits a `DELETE` on the leader key, and **pushes a `WatchResponse(DELETE)` event** directly to all watching standbys, waking them instantly (`< 500ms` failover) to acquire the new lease.
   * Every elected leader receives a monotonic `etcd` `ModRevision` (`coordinator_epoch`), preventing split-brain between an old and new coordinator leader.
2. **Authoritative Durable State in Regional 3-AZ ScyllaDB (`shard_leases`)**:
   * **Scope — Regional (3-AZ), NOT Single-AZ and NOT Global**: `shard_leases` lives in the **regional 3-AZ ScyllaDB cluster** (`NetworkTopologyStrategy`, `RF=3` across `AZ-a/b/c`, `LOCAL_SERIAL` Paxos LWT). It is *not* single-AZ (so losing `AZ-a` never loses lease/fencing-token history) and *not* global cross-region (avoiding `150–300ms` WAN Paxos latency and enforcing GDPR/CCPA regional data sovereignty via region-pinned keyspaces `async_tier_us` / `async_tier_eu`).
   * **Storage Trade-Off — Why ScyllaDB (and Is There a Lighter Option?)**:
     `shard_leases` itself is small (`~96K` active shards $\approx 15\text{–}150\text{ MB}$ with low steady-state writes), whereas `shard_progress` watermarks (`500ms` per active shard) generate **`~192K` writes/sec**:

     | Storage Option | Fit for `shard_leases` (~15–150 MB, low write QPS) | Fit for `shard_progress` (~192K writes/sec) | Ops Overhead |
     | :--- | :--- | :--- | :--- |
     | **Reuse Regional 3-AZ ScyllaDB** *(Current / `README.md`)* | **Good** (Paxos LWT `IF fencing_token < τ`; zero new DB to operate since ScyllaDB already stores `scheduled_jobs`). | **Excellent** (horizontally sharded NVMe LWTs handle `192K/s` easily). | **Zero new infra** (already deployed). |
     | **Reuse Regional 3-AZ `etcd`** *(Compact Range Records)* | **Excellent** if stored as `~1,000` contiguous node-range keys (`< 1 MB` total) with native Raft CAS + Watch. | **Cannot handle** (`etcd` saturates at `~10K–20K` writes/sec). | **Zero new infra** (already deployed). |
     | **Dedicated RDBMS** *(Postgres / Spanner)* | **Good** (ACID SQL). | Needs sharding at `192K/s`. | **High** (adds a brand-new 3-AZ stateful DB tier). |

     *Decision (Adopted)*: We reuse our **existing Regional 3-AZ ScyllaDB cluster** for both `shard_leases` and `shard_progress`—zero additional database infrastructure to operate, uniform Paxos LWT fencing (`LOCAL_SERIAL`), and native scalability for `192K/s` watermark checkpoints.
   * Coordinator replicas store **zero local disk state**. Immediately upon winning the `etcd` lease, the new leader hydrates its in-memory `TopologyState` directly from ScyllaDB `shard_leases` (`LOCAL_QUORUM`) and begins supervising active Scheduler Nodes.
   * All shard assignment mutations commit via **ScyllaDB Paxos Lightweight Transactions (LWT)**:
     ```sql
     CREATE TABLE async_tier_global.shard_leases (
         shard_id         text PRIMARY KEY,
         group_id         text,
         active_node      text,
         active_node_az   text,
         active_endpoint  text,          -- "10.24.1.42:50051" for Envoy EDS
         fencing_token    bigint,        -- Strictly monotonic τ
         lease_expires_at timestamp,
         updated_at       timestamp
     );
     ```
     ```sql
     -- Atomic assignment / failover commit (blocks stale coordinator or node overwrites)
     UPDATE async_tier_global.shard_leases
     SET active_node = ?, active_node_az = ?, active_endpoint = ?,
         fencing_token = ?, lease_expires_at = ?
     WHERE shard_id = ?
     IF fencing_token < ?;
     ```

### 2.2. Why a Single Primary Coordinator Is Critical (Usages, Failure Impact & Leader Discovery)

Even though `scheduler-node` talks to `scheduler-coordinator` over RPC and ScyllaDB `shard_leases` enforces atomic single-row Paxos LWT fencing (`IF fencing_token < τ`), the system **strictly requires a single elected Primary (Leader) Coordinator per group** for all control-plane decisions.

#### 1. What the Primary Owns (Write / Decision Plane vs. Read-Only xDS)

| Responsibility | Primary-Only? | Why |
| :--- | :--- | :--- |
| **Node Registration & Heartbeats** (`POST /v1/nodes/register`, `POST /v1/nodes/heartbeat`) | **Yes (Strict)** | One authoritative view of which `scheduler-node`s are alive (`500ms` heartbeat, `1,500ms` dead-node threshold). |
| **Shard Placement, Failover & `10s` Orphan Audit** | **Yes (Strict)** | Computes globally coherent AZ anti-affinity bin-packing and triggers `< 2.0s` crash failovers without competing writers. |
| **Rebalance Churn-Cap Enforcement** (`max_rebalance_pct_per_min`) | **Yes (Strict)** | Enforces a single global voluntary-rebalance budget so scale-out events never trigger wheel rehydration storms. |
| **Authoritative `shard_leases` Mutations** | **Yes (Strict)** | Monotonically bumps `fencing_token` (`τ -> τ+1`) in ScyllaDB via Paxos LWT. |
| **Envoy xDS Route & Cluster Serving** (`/v3/discovery:routes`, `/v3/discovery:clusters`) | **Read-Only** | Safe even on standbys when synced from ScyllaDB `shard_leases`; the Primary serves the freshest `< 1ms` in-memory snapshot immediately after committing a lease change. |

#### 2. Why ScyllaDB `shard_leases` Alone Cannot Replace a Single Primary
ScyllaDB Paxos LWT (`IF fencing_token < τ`) guarantees **single-row atomic safety** (no two writers can corrupt the same row at the same instant), **not cluster-wide decision coherence**. If all 3 Coordinator replicas acted as active-active writers:
1. **Heartbeat Split-Brain**: `scheduler-node-1` sends its `500ms` heartbeat to Coordinator Pod-A. Pod-B never sees that heartbeat, declares `scheduler-node-1` dead after `1,500ms`, and triggers a false failover.
2. **Shard Ping-Pong / Livelock**: Pod-A assigns shard `42` to `node-1` (`τ=10`), Pod-B reassigns shard `42` to `node-2` (`τ=11`), and Pod-A moves it back (`τ=12`). Every ScyllaDB LWT succeeds, yet `scheduler-node`s thrash endlessly reloading timer wheels and Envoy xDS thrashes routing tables.
3. **Churn-Cap & Anti-Affinity Bypass**: Three independent coordinators with separate local counters can move `3×` the allowed `max_rebalance_pct_per_min` budget simultaneously and violate per-tenant AZ anti-affinity.

#### 3. Criticality & Blast Radius (What Happens When the Primary Crashes?)
The Primary Coordinator is **critical for control-plane agility (failover & rebalancing), but is deliberately off the hot data path**:
* **Hot Data Plane = 100% Uninterrupted (`0ms` downtime)**:
  * `envoy-shard-router` keeps routing Band 1/2 staging and cancellation RPCs using its last-known RDS/CDS shard map cached in RAM.
  * Healthy `scheduler-node`s keep ticking their in-memory Hierarchical Timing Wheels and dispatching due jobs to Kafka.
  * `ingress-service` keeps accepting submissions and persisting Band 3 jobs to ScyllaDB.
* **Control Plane = Brief `< 2s` Pause**:
  * Only *new* node registrations, dead-node shard failovers, and voluntary rebalances pause until `etcd` expires the crashed leader's `2s` lease and a warm standby wins the atomic `POST /v3/kv/txn` (`create_revision == 0`) CAS lock, hydrates from ScyllaDB `shard_leases`, and resumes supervision.

#### 4. Why `scheduler-node` Uses Both Coordinator RPCs AND ScyllaDB `shard_leases`
`scheduler-node` intentionally uses a **dual-channel design**:
1. **Coordinator RPCs (`POST /v1/nodes/register`, `POST /v1/nodes/heartbeat` every `500ms`)**: Push-based liveness & load telemetry (*"I am alive, in `AZ-a`, at `10.24.1.42:50051`, with capacity `C` and current load `L`"*).
2. **ScyllaDB `shard_leases` (`500ms` reconciliation poll)**: Pull-based durable ownership (*"Which virtual shards do I currently own, and what is my authoritative `fencing_token` `τ`?"*). Reading leases directly from ScyllaDB guarantees **zero lost shard assignments** if the Primary crashes mid-reassignment and powers each node's `1,500ms` `CLOCK_MONOTONIC_RAW` split-brain self-fencing watchdog.

#### 5. Leader Discovery Protocol (`etcd` + HTTP `409` Redirect + Headless StatefulSet DNS)
* **Where Leader Identity Lives**: In `etcd` at `/scheduler/leaders/{group_id}` (value = winning coordinator pod's `node_id`, e.g., `scheduler-coordinator-0`). Contenders acquire leadership via atomic `POST /v3/kv/txn` (`create_revision == 0`); losing standbys immediately revoke their unused `etcd` lease.
* **How `scheduler-node` Discovers & Pins the Primary**:
  1. On startup (and after any failover), `scheduler-node` calls the ClusterIP Service `COORDINATOR_URL` (`http://scheduler-coordinator:50052`).
  2. If Kubernetes load-balances the request to a **standby replica**, that standby reads `/scheduler/leaders/{group_id}` from `etcd` (`POST /v3/kv/range`) and rejects the write with **HTTP `409 Conflict`**:
     ```json
     { "error": "not leader", "is_leader": false, "leader_id": "scheduler-coordinator-0" }
     ```
  3. `scheduler-node` immediately redirects to the leader's pod-specific StatefulSet DNS via `COORDINATOR_HEADLESS_DOMAIN` (`http://scheduler-coordinator-0.scheduler-coordinator-headless:50052`) and pins that endpoint for subsequent `500ms` heartbeats until the next `409` or network error triggers automatic re-discovery.
  4. Operators and diagnostic tools can also query `GET /v1/leader` on any coordinator pod (`{ "node_id", "is_leader", "leader_id" }`).

---

## 3. Shard Allocation Engine, Mathematical Invariants & Bin-Packing

### 3.1. Two Strict Mathematical Invariants
1. **Completeness Invariant (Zero Missed Shards)**:
   * Active shard space maps onto a continuous circular hash ring `[0, 2^64 - 1]`, guaranteeing $\bigcup_{k=1}^M \text{Range}(\text{Node}_k) \equiv \mathcal{S}_{\text{active}}$ with zero gaps.
   * **10-Second Continuous Orphan Audit Loop**: Every `10s`, the leader computes $\mathcal{S}_{\text{orphan}} = \mathcal{S}_{\text{active}} \setminus \bigcup \text{AssignedShards}(\text{Node}_k)$ and immediately bin-packs any orphaned shard onto healthy nodes.
2. **Disjointness Invariant (Zero Overlapped Shards)**:
   * $\text{AssignedShards}(\text{Node}_i) \cap \text{AssignedShards}(\text{Node}_j) = \emptyset\ (\forall i \neq j)$, enforced by Paxos LWT `IF fencing_token < τ_new`, the Scheduler Node's `1,500ms` `CLOCK_MONOTONIC_RAW` self-fencing watchdog, and downstream Kafka/ScyllaDB fencing checks.

### 3.2. Load-Aware AZ Anti-Affinity Bin-Packer
When placing or rebalancing shards across Scheduler Nodes:
* **Hard Constraint — AZ Anti-Affinity**: Virtual shards (`0..63`) for the same `tenant_id` are spread symmetrically across `AZ-a`, `AZ-b`, and `AZ-c` so a full AZ outage never takes down `100%` of any tenant's timers.
* **Multi-Dimensional Load Scoring**: Scores candidate nodes using weighted `(active_shards, wheel_task_count, cpu_util, dispatch_qps)` reported in each node's `500ms` heartbeat.
* **Churn-Rate Guardrail (`max_rebalance_pct_per_min`)**: Caps voluntary load-balancing moves (e.g., max `5%` of shards/minute) so scale-out events never trigger mass rehydration storms; **crash-recovery failovers bypass the churn cap** for `< 2.0s` recovery.

---

## 4. Failure Detection (`1.5s`), Monotonic Fencing Handshake & Graceful Handoff

### 4.1. Crash Detection & Two-Phase Failover (`< 2.0s` End-to-End)
1. **500ms Bidirectional gRPC Heartbeat (`HeartbeatStream`)**: Every Scheduler Node streams `(node_id, az, endpoint, active_shards[], tokens[], load_metrics)` every `500ms`.
2. **3 Missed Heartbeats (`1,500ms`) → `DEAD`**: The leader marks the node `DEAD` and extracts all shards owned by that node.
3. **Monotonic Generation Bump & Paxos LWT**: For each orphaned shard, the leader bumps $\tau_{\text{new}} = \tau_{\text{prev}} + 1$, selects the lowest-load healthy target **Node B** respecting AZ anti-affinity, and commits `<shard_id, Node B, τ_new>` to `shard_leases` via Paxos LWT.
4. **Parallel Activation & xDS Push**:
   * Sends `AssignShard(shard_id, τ_new)` to Node B (which runs Crash-Recovery Rehydration and returns `ShardAssignedAck`).
   * Simultaneously pushes the **Delta-xDS** endpoint update (`< 50ms`) to Envoy Smart LB so Band 2 & Band 3 `StageTaskBatch()` RPCs immediately route to Node B with `x-fencing-token: τ_new`.

### 4.2. Planned Maintenance (`PrepareHandoff` Graceful Drain)
When Kubernetes sends `SIGTERM` to a Scheduler Node (or an operator drains a host):
1. Node sends `DrainNodeRequest` to its Zonal Coordinator.
2. Coordinator marks the node `DRAINING` (excluded from new placements) and pairs each shard with a destination Node B.
3. Sends `PrepareHandoff(shard_id)` to Node A (Node A stops Loader, finishes the current `1s` Wheel 1 tick, commits final LWT watermark, and drops Wheel 2–4).
4. Coordinator bumps $\tau \to \tau + 1$, commits `shard_leases`, assigns Node B, and pushes Delta-xDS (`0` dropped ticks, `0` network wheel-state transfer).

---

## 5. Envoy Delta-xDS Control Plane Server (`< 50ms` Smart LB Sync)

### 5.1. The Problem: How Do Callers Find the Exact Scheduler Node Owning `Shard 42`?
When a Band 2 (`ephemeral-consumer`) or Band 3 (`ingestion-consumer`) pod receives a new task for **`Shard 42`**, it must send `StageTaskBatch(x-shard-id: 42)` to the **exact Scheduler Node** currently owning `Shard 42` (say **Node B**, `10.24.1.42:50051`):
* **Why a normal Kubernetes Service (round-robin LB) fails**: Round-robin sends `Shard 42` to random pods (Node A or Node C) that do *not* own `Shard 42`'s timing wheel—causing rejections and retries.
* **Why querying ScyllaDB `shard_leases` on every RPC fails**: At `1,000,000 RPCs/sec`, querying ScyllaDB on every hop adds `2–5ms` latency and hammers the DB with 1M reads/sec.
* **Why static config files fail**: Shards move dynamically whenever a Scheduler Node crashes (`1.5s` failover) or scales out.

### 5.2. The Solution: Envoy Smart LB (RAM Table) Fed by Delta-xDS Push (`< 50ms`)
We put **Envoy Proxy (Shard-Aware Smart LB)** in front of the Scheduler Nodes—**deployed symmetrically in every Availability Zone** (`AZ-a/b/c`, so callers hit a local-AZ Envoy instance), while **each Envoy holds the full regional 3-AZ shard map in local RAM** (`shard_id → {SchedulerNode_IP:50051, fencing_token: τ}`, routing every `StageTaskBatch()` RPC in **`< 100ns` with `0` hot-path DB queries**, including seamless cross-AZ failover if `AZ-a` goes dark).

To keep Envoy's RAM table fresh without restarting Envoy or shipping a huge full snapshot on every change, `scheduler-coordinator` embeds an **Envoy Delta-xDS gRPC Server (`:18000`)**:

```text
1. Envoy Smart LB opens a persistent HTTP/2 gRPC stream to scheduler-coordinator (:18000).
2. [Node A crashes] → Coordinator reassigns Shard 42 to Node B (τ = 102) in ScyllaDB shard_leases.
3. Coordinator pushes ONLY the changed delta ("Shard 42 → 10.24.1.42:50051, τ = 102") to Envoy (< 50ms).
4. Envoy atomically swaps its in-memory route table (0 dropped connections) and sends ACK (v102).
5. Next StageTaskBatch(x-shard-id: 42) routes straight to Node B in < 100ns!
   (Any in-flight RPC hitting old Node A during the <50ms window gets STALE_FENCING_TOKEN and retries on Node B in <5ms.)
```

### 5.3. Implementation Mechanics
* **Protocol**: Implements `envoy.service.discovery.v3.AggregatedDiscoveryService::DeltaAggregatedResources` on `:18000`:
  * **Delta RDS (Route Discovery)**: maps `x-shard-id` header ranges to logical shard clusters.
  * **Delta EDS (Endpoint Discovery)**: maps each cluster to the exact owning pod `IP:50051`, AZ locality, and `fencing_token: τ` metadata.
* **Lock-Free Snapshot & Incremental Diffing**: Maintains `ArcSwap<XdsSnapshot>` versioned by monotonic `version_info = v<N>`; every `shard_leases` LWT commit broadcasts only the changed shard delta over `tokio::sync::broadcast` to all connected Envoy proxies.
* **ACK / NACK Rollback & 30s Safety Audit**: If Envoy returns a `NACK` (invalid delta), Envoy safely stays on `v<N-1>` and increments `coordinator_xds_nack_total`. Every `30s`, the coordinator reconciles its xDS snapshot against ScyllaDB `shard_leases` to heal any missed push.

### 5.4. Current Implementation: Native Envoy v3 REST-xDS (`api_type: REST`) vs. gRPC Delta-xDS
In the current codebase and Kubernetes manifests, `scheduler-coordinator:18000` implements Envoy's official **v3 REST-JSON xDS** transport (`api_type: REST`, `transport_api_version: V3`) paired with a regional 3-AZ **`envoy-shard-router`** deployment (`deploy/k8s/services/envoy-shard-router/`):

```text
ScyllaDB (scheduler_strong.shard_leases)
        ▲
        │  1. Authoritative LWT writes & 30s reconciliation (CQL)
scheduler-coordinator (:18000 — in-memory XdsControlPlane)
        │
        │  2. Envoy v3 REST-xDS (POST /v3/discovery:routes & :clusters, refresh_delay: 1s)
        ▼
envoy-shard-router (:15001 — 3-AZ Deployment, caches routes in local RAM)
        │
        │  3. Hot data-plane RPCs: Ingress sends x-virtual-shard-id -> Envoy injects x-shard-fencing-token
        ▼
scheduler-node (:50051 — validates fencing token & inserts into Timing Wheel)
```

* **Why Envoy never queries ScyllaDB directly**: Envoy has no CQL driver and speaks only xDS. Pulling from `scheduler-coordinator:18000` reads directly from coordinator RAM (zero ScyllaDB fan-out even with 50+ Envoy pods), and Envoy caches the last-known-good table in its own RAM so data-plane routing continues uninterrupted even if `scheduler-coordinator` restarts.
* **The 4 xDS Endpoints on `scheduler-coordinator:18000` (Purpose & How They Relate)**:

  All 4 endpoints read from (or report back to) the exact same in-memory `XdsControlPlane` state (`services/scheduler-coordinator/src/xds_server.rs`), split into **two pairs**:

  | Endpoint | Method | Caller | Protocol Role & Purpose |
  | :--- | :---: | :--- | :--- |
  | **`/v3/discovery:clusters`** | `POST` | `envoy-shard-router` *(auto, every `1s`)* | **Envoy v3 CDS (Cluster Discovery — *"Where are the nodes?"*)**: Returns one `STRICT_DNS` Envoy `Cluster` per unique owning `scheduler-node` pod (e.g., `scheduler_node_scheduler_node_0 → scheduler-node-0.scheduler-node-headless:50051`). |
  | **`/v3/discovery:routes`** | `POST` | `envoy-shard-router` *(auto, every `1s`)* | **Envoy v3 RDS (Route Discovery — *"Which shard goes to which node?"*)**: Returns `RouteConfiguration` (`scheduler_shard_routes`) mapping `x-virtual-shard-id: <shard_id>` → the matching CDS cluster name, and stamps `x-shard-fencing-token: <τ>` onto upstream requests. |
  | **`/xds/snapshot`** | `GET` | Control Plane Dashboard / SREs / E2E tests | **Diagnostic Snapshot**: Returns the raw human-readable `XdsSnapshot { version, routes }` JSON (not consumed by stock Envoy; powers the Dashboard's *Cluster & SLOs* topology view and debugging). |
  | **`/xds/ack`** | `POST` | Custom xDS clients / tests / future gRPC ADS | **ACK / NACK Version Tracker**: Accepts `{ envoy_id, version, nack_reason? }` to record each proxy's converged version or record a `NACK` and return the last-known-good `rollback_version` without corrupting live routing. |

  **How CDS and RDS work together in Envoy**:
  1. **CDS (`/v3/discovery:clusters`)** registers the upstream destinations (`scheduler_node_*` clusters and their `:50051` endpoints).
  2. **RDS (`/v3/discovery:routes`)** references those exact cluster names in its `x-virtual-shard-id` header-match rules.
  3. Because both are rendered from the same `XdsControlPlane` lock with the same monotonic `version_info`, every cluster referenced by RDS is guaranteed to exist in CDS; `/xds/snapshot` exposes that exact underlying table for operators, and `/xds/ack` tracks proxy convergence/rollback against those version numbers.
* **Ingress & Scheduler Node Integration**:
  * `ingress-service` (`ENVOY_XDS_ROUTER_URL=http://envoy-shard-router:15001`) is **100% blind** to `scheduler-node` pod hostnames; `batch_submit_jobs` and `cancel_job` simply send `x-virtual-shard-id: <shard_id>` to Envoy.
  * `scheduler-node` (`POST /v1/stage`) reads `x-shard-fencing-token` injected by Envoy RDS whenever `req.fencing_token == 0`.
* **REST-xDS vs. gRPC Delta-xDS (Detailed Comparison)**:

| Dimension | v3 REST-xDS (`api_type: REST`) *(implemented)* | v3 gRPC Delta-xDS (`api_type: DELTA_GRPC`) *(future upgrade)* |
| :--- | :--- | :--- |
| **Transport & Wire Format** | Standard HTTP/1.1 or HTTP/2 `POST` with JSON payloads (`/v3/discovery:routes`, `/v3/discovery:clusters`). | Persistent bidirectional HTTP/2 gRPC stream (`AggregatedDiscoveryService::DeltaAggregatedResources`) with binary Protobuf. |
| **Push vs. Pull** | **Pull (Polling)**: Envoy polls `scheduler-coordinator:18000` on a fixed timer (`refresh_delay: 1s`). | **Push (Event-Driven)**: Coordinator pushes updates immediately the instant a shard lease commits in ScyllaDB. |
| **Payload Model** | **State-of-the-World (SOTW)**: Every response sends the full list of all shard routes/clusters for the region. | **Incremental Delta**: Sends **only** the changed shard(s) (`resources` upserted + `removed_resources` deleted). |
| **Failover Convergence** | `~1s` worst-case (bounded by `refresh_delay: 1s`, plus `409 Conflict` fast retry if an in-flight RPC hits the old node). | **`< 50ms`** across all Envoy pods simultaneously. |
| **Bandwidth & CPU at Scale** | Great for `64–1,024` shards per region (`~50–200 KB` JSON per poll). Becomes heavy at `10,000+` shards × `50+` Envoy pods. | Scales effortlessly to `10,000+` shards × `100+` Envoy pods because each failover sends a tiny `< 1 KB` protobuf delta. |
| **ACK / NACK Rollback** | Envoy validates the full JSON snapshot; if invalid, retains previous routes and retries on next poll. | Native per-nonce `DeltaDiscoveryRequest` ACK/NACK over the live gRPC stream with instant rollback tracking. |
| **Implementation Complexity** | Low — works natively with stock `envoyproxy/envoy:v1.31-latest` and plain Axum JSON handlers (zero Envoy protobuf codegen). | Medium — requires compiling `envoy-api` / `data-plane-api` `.proto` definitions with `tonic` + `prost`. |
| **When to Upgrade** | Ideal for local/regional clusters (`<= 1,024` shards) where `1s` route refresh + `409` retry meets SLOs. | Upgrade to `DELTA_GRPC` when scaling beyond `2,048+` shards/region or targeting `< 50ms` zero-retry failover convergence. |

---

## 6. Declarative Configuration Plane (`etcd` Watch + Immutable Fallback)

* **Dynamic Policy Watch**: The coordinator maintains a long-lived `etcd` Watch stream on `/scheduler/config/coordinator/` for versioned JSON policies (`config_version = vN`):
  * `max_rebalance_pct_per_min`, `heartbeat_timeout_ms` (`1500`), `az_anti_affinity_enforced` (`true`), `hot_shard_qps_threshold`, `loader_horizon_minutes` (`30`).
* **Data-Plane Immunity**: Every accepted policy is persisted to a local immutable snapshot (`/var/run/coordinator/last_known_good_policy.json`). If `etcd`'s config keyspace or GitOps pipeline suffers an outage, coordinators continue failing over shards and streaming xDS deltas uninterrupted using the last-known-good snapshot.

---

## 7. Monorepo Codebase Blueprint (`services/scheduler-coordinator`)

```text
distributed-jobs-schedular-design/
├── proto/scheduler/v1/
│   ├── coordinator.proto             # [New] RegisterSchedulerNode, HeartbeatStream, AssignShard, PrepareHandoff, DrainNode
│   └── envoy_xds.proto               # [New/Vendor] Envoy DeltaDiscoveryRequest / DeltaDiscoveryResponse (ADS/RDS/EDS)
├── crates/
│   ├── common-types/                 # [Reuse] ShardId, NodeId, AvailabilityZone
│   ├── config-kit/                   # [Reuse + Extend] etcd policy watch + local immutable snapshot fallback
│   ├── scylla-kit/                   # [Reuse] shard_leases LWT CRUD + full topology hydration
│   └── telemetry-kit/                # [Reuse] Prometheus /metrics, /healthz, /readyz
└── services/scheduler-coordinator/
    ├── Cargo.toml
    └── src/
        ├── main.rs                   # CLI/env bootstrap, etcd leader loop, tonic servers (:50052 + :18000 xDS)
        ├── election.rs               # etcd LeaseGrant + TXN + 500ms KeepAlive + Watch leader failover (<500ms)
        ├── state.rs                  # Authoritative TopologyState hydrated from ScyllaDB shard_leases
        ├── allocator/
        │   ├── ring.rs               # Continuous [0, 2^64-1] hash ring + 10s orphan reconciliation loop
        │   └── bin_packer.rs         # Load-aware AZ anti-affinity placement + rebalance churn-rate limiter
        ├── health_monitor.rs         # 500ms heartbeat tracker, 1.5s DEAD detection, graceful handoff orchestrator
        ├── grpc_server.rs            # SchedulerNode control RPCs (Register, HeartbeatStream, DrainNode)
        └── xds_server.rs             # Envoy Delta-xDS (ADS/RDS/EDS) gRPC server + ArcSwap snapshot + 30s audit
```

---

## 8. Telemetry, Deployment & Automated Verification

### 8.1. Key Prometheus Metrics (`/metrics` on `:9094`)
* `coordinator_is_leader{group_id, az}` (Gauge `0|1`) & `coordinator_leader_elections_total{group_id}`
* `coordinator_active_nodes{az}` & `coordinator_assigned_shards{az}` & `coordinator_orphan_shards_detected_total`
* `coordinator_failover_duration_ms` (Histogram: SLO `< 2,000ms`) & `coordinator_lwt_cas_failures_total`
* `smartlb_xds_sync_lag_ms{az}` (Histogram: P0 page if `> 100ms`) & `coordinator_xds_nack_total`

### 8.2. Kubernetes Deployment (`deploy/k8s/services/scheduler-coordinator/`)
* **`StatefulSet` (`replicas: 3` per Zonal Coordinator group)** with strict 3-AZ `topologySpreadConstraints` (`maxSkew: 1` on `topology.kubernetes.io/zone`, `whenUnsatisfiable: DoNotSchedule`) so 1 peer lives in each AZ.
* Exposes `:50052` (Scheduler Node control gRPC), `:18000` (Envoy Delta-xDS gRPC), and `:9094` (Prometheus `/metrics`).
* Connects directly to the existing 3-node 3-AZ `etcd` Raft `StatefulSet` in `deploy/k8s/infra/base.yaml` and ScyllaDB `shard_leases`.

### 8.3. Automated Testing Pyramid
1. **Unit Tests (`cargo test -p scheduler-coordinator`)**: Ring completeness (`0` gaps across `960K` shards), disjointness invariant, AZ anti-affinity bin-packing under full AZ loss, churn-rate cap enforcement, `1.5s` missed-heartbeat `DEAD` transition, Paxos LWT stale-token rejection, and Delta-xDS incremental diff + NACK rollback.
2. **Integration & Chaos Tests (`local-kind`)**:
   * **Leader Kill**: `SIGKILL` active Zonal Coordinator leader pod → verify standby wins `etcd` lease in `< 500ms`, hydrates `shard_leases` from ScyllaDB, and resumes heartbeats with `0` dropped shards.
   * **Scheduler Node Crash**: `SIGKILL` a `scheduler-node` pod → verify Coordinator detects `DEAD` at `1.5s`, bumps $\tau \to \tau + 1$ in `shard_leases`, reassigns shards to a surviving AZ node, and pushes Delta-xDS to Envoy in `< 50ms`.

---

## 9. Pre-Implementation Sign-Off

1. **Leader Election & Consensus**: Use our existing 3-AZ **`etcd` Raft cluster (`LeaseGrant` + `KeepAlive` + `Watch`)** for Zonal Coordinator leader election + **ScyllaDB Paxos LWT (`shard_leases`)** as the durable source of truth (zero custom Raft state-machine bugs). **Confirmed?**
2. **Envoy Delta-xDS Integration**: Implement native `DeltaAggregatedResources` (RDS/EDS on `:18000`) directly inside `scheduler-coordinator` so Envoy Smart LB converges in `< 50ms`. **Confirmed?**
3. **Implementation Order**: Build `crates/scylla-kit` + `proto/scheduler/v1/coordinator.proto` first, then `services/scheduler-coordinator` and `services/scheduler-node` together with full unit + E2E tests and `deploy/k8s/` manifests (matching our single-phase Rust worker workflow). **Confirmed?**
