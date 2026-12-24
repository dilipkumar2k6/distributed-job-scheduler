# Redis Cluster Architecture: Multi-Jurisdiction, Multi-Region & 3-AZ Read/Write Mechanics

> **Status**: Production Architecture Specification — **Redis `7.4` Cluster Mode** with **3 Workload-Isolated 6-Node 3-AZ Clusters per Region** (`envoy-rls-redis`, `scheduler-edge-redis`, `scheduler-idemp-redis`)  
> **Scope**: Multi-Jurisdiction Data Sovereignty (US & EU), 5-Region Cell Topology (15 Redis Clusters Total), 3-AZ Symmetrical Hash-Slot Sharding, Data/Control/Management Planes, Atomic Lua Fencing Writes, Read Paths, and `< 1s` Single-AZ Failover.

---

## 1. Executive Summary: The 3-Plane Redis `7.4` Cluster Architecture

At **1.5M+ jobs/sec**, per-job pre-flight checks, atomic Lua execution leases, 1.5s heartbeats, cancellation tombstones, and Envoy rate-limit checks generate **several million Redis ops/sec per region** — far beyond any single-primary Redis Sentinel node. We deploy **3 physically isolated 6-node (3 Primaries + 3 Cross-AZ Replicas) 3-AZ Redis `7.4` Clusters per region** (**15 isolated Redis Clusters** across **2 legal jurisdictions**: `3 US` + `2 EU`):

| Plane | Components & Ports | Consensus / Execution Model | Responsibilities in Our Scheduler |
| :--- | :--- | :--- | :--- |
| **1. Data Plane** | 6 Redis `7.4` pods per cluster (`:6379` client RESP) | **16,384 CRC16 Hash Slots** sharded across **3 Primaries** (1 primary per AZ) + **3 Cross-AZ Replicas** | Sub-millisecond (`< 0.5ms` P99) sliding-window rate limits, Edge Read-After-Write (RAW) barriers, atomic Lua execution leases (`{job_id}` hash tags), cancellation tombstones, and terminal idempotency keys. |
| **2. Control Plane** | Embedded **Redis Cluster Bus** (`:16379` gossip & failover election) | **Majority Primary Quorum (`2/3` Primaries — zero Sentinel fleet)** | Detects failed primaries (`cluster-node-timeout 2000`), elects exactly **1** surviving cross-AZ replica per lost primary in `< 1s`, and propagates slot-map updates via `MOVED`/`ASK` redirections. |
| **3. Management Plane** | `cluster-init-job`, persistent AOF (`appendonly yes`, `appendfsync everysec`) on PVCs, `PodDisruptionBudget` (`minAvailable: 4`), Prometheus exporters | **Strictly Regional & Sovereign** | Automated 6-node cluster topology bootstrap (`--cluster-replicas 1`), crash-safe AOF persistence across pod restarts, voluntary drain quorum protection, and memory/eviction/slot health telemetry. |

---

## 2. Redis Sentinel vs. Redis Cluster (Why We Chose Cluster Mode)

**Redis Sentinel** is Redis's traditional **single-primary High Availability (HA) watchdog**. It runs as a separate fleet of **3+ lightweight Sentinel processes** (that store **no data** themselves) whose sole job is to continuously monitor **1 single Redis Primary** and its read-only Replicas. If that single Primary crashes, the Sentinels vote (`2/3` quorum), promote one Replica to be the new Primary, and tell clients where the new Primary is.

Sentinel solves **availability**, **not sharding** — all writes still funnel through **1 single-threaded Redis core** (~100K ops/sec, 1 machine's RAM), which is why we use **Redis Cluster** instead:

| Dimension | **Redis Sentinel (1 Primary + N Replicas)** | **Redis Cluster (3+ Sharded Primaries + Cross-AZ Replicas — Chosen)** |
| :--- | :--- | :--- |
| **Write & RAM Scaling** | Bottlenecks on 1 single-threaded primary (~100K ops/sec). | Linear horizontal scaling across 16,384 hash slots (`M >= 3` primaries → millions of ops/sec). |
| **AZ Outage Blast Radius** | If the primary's AZ dies, **100% of writes pause** during failover. | Only **1/3 of hash slots** fail over (`< 1s`); the other `2/3` continue serving uninterrupted. |
| **Operational Footprint** | Requires a separate 3-node Sentinel fleet to manage failover. | Built-in gossip quorum (`:16379`) across the 6-node cluster with zero external Sentinel pods. |
| **Multi-Key Lua Scripts** | Works natively without hash tags. | Supported atomically via **`{hash_tag}` slot co-location** (e.g., `lease:{job_id}` + `fence:{job_id}` always hash to the exact same slot). |

---

## 3. Single-Unit Architecture: One Self-Contained 6-Node 3-AZ Redis Cluster

Before looking at workload isolation across 3 regional clusters or 5 sovereign regions, understand **one atomic deployment unit** — a single, physically isolated **6-node (3 Primaries + 3 Cross-AZ Replicas) 3-AZ Redis `7.4` Cluster**:

```text
┌─────────────────────────── ONE 6-NODE 3-AZ REDIS CLUSTER UNIT ───────────────────────────────────┐
│                                                                                                  │
│   ┌─────────────────────────┐   ┌─────────────────────────┐   ┌─────────────────────────┐        │
│   │ AZ-a (2 Pods)           │   │ AZ-b (2 Pods)           │   │ AZ-c (2 Pods)           │        │
│   │  • pod-0: Primary A     │   │  • pod-1: Primary B     │   │  • pod-2: Primary C     │        │
│   │    (slots 0–5460)       │   │    (slots 5461–10922)   │   │    (slots 10923–16383)  │        │
│   │  • pod-3: Replica of C  │   │  • pod-4: Replica of A  │   │  • pod-5: Replica of B  │        │
│   │  • AOF PVC (/data)      │   │  • AOF PVC (/data)      │   │  • AOF PVC (/data)      │        │
│   └────────────┬────────────┘   └────────────┬────────────┘   └────────────┬────────────┘        │
│                └─────────────────────────────┼─────────────────────────────┘                     │
│                                              │                                                   │
│   Client Port (:6379 RESP) | Cluster Bus (:16379 gossip & 2/3 primary failover quorum)           │
│   Hash-Tag Co-Location: `{job_id}` pins lease/fence/cancelled keys to the exact same slot        │
│   Availability Guard: PodDisruptionBudget (minAvailable: 4) + DoNotSchedule 3-AZ spread          │
└──────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Kubernetes Placement & Durability (`deploy/k8s/infra/redis/*/statefulset.yaml`)
- **Region Pinning (`nodeSelector`)**: Pins all 6 pods strictly to `topology.kubernetes.io/jurisdiction` + `topology.kubernetes.io/region`.
- **Hard 3-AZ Spread (`topologySpreadConstraints`)**: `maxSkew: 1` on `topology.kubernetes.io/zone` with `whenUnsatisfiable: DoNotSchedule` (2 pods per AZ).
- **Persistent AOF Storage (`volumeClaimTemplates`)**: Dedicated PVC mounted at `/data` with `appendonly yes` and `appendfsync everysec` (`nodes.conf` + AOF persist across restarts).
- **Quorum Protection (`PodDisruptionBudget`)**: `minAvailable: 4` prevents voluntary node drains from breaking primary majority quorum.
- **How This Unit Scales Globally**: Inside each region we stamp out **3 workload-isolated copies** (`envoy-rls-redis`, `scheduler-edge-redis`, `scheduler-idemp-redis`); across our 5 sovereign regions (3 US + 2 EU), that gives **15 identical, air-gapped units**.

### 3.1. Replica Factor Trade-Off: `1P+1R` (6 Nodes, Chosen) vs. `1P+2R` (9 Nodes)

In consensus databases like Raft (`etcd`, ScyllaDB Raft) or MongoDB replica sets, **each shard votes independently**, so 1 Primary + 1 Secondary (`2` nodes) cannot form a majority quorum — you *must* run 3 nodes (`1P+2S`) per shard.

**Redis Cluster works differently**: only the **Primaries across all shards vote** on failover. Because our cluster has **3 Primaries** (one in each AZ), losing an entire AZ (e.g., AZ-a) still leaves **2 of 3 Primaries** alive in AZ-b and AZ-c to form a majority quorum and promote AZ-a's **1 cross-AZ Replica** in `< 1s`. That is why **`1P+1R` (6 nodes, `--cluster-replicas 1`)** is the industry default across AWS ElastiCache and GCP Memorystore — while **`1P+2R` (9 nodes, `--cluster-replicas 2`)** is an optional Tier-0 upgrade:

| Dimension | **`1P+1R` (6 Nodes, 2 Pods/AZ) — Chosen** | **`1P+2R` (9 Nodes, 3 Pods/AZ) — Tier-0 Optional** |
| :--- | :--- | :--- |
| **Cluster Topology** | 3 Primaries + 3 Replicas (`--cluster-replicas 1`, `minAvailable: 4` PDB) | 3 Primaries + 6 Replicas (`--cluster-replicas 2`, `minAvailable: 6` PDB) — **1 copy of every slot in all 3 AZs** |
| **RAM & Compute Cost** | `2×` raw dataset (industry default for RAM-priced Redis) | `3×` raw dataset (**+50% RAM & pod cost**) |
| **Single-AZ Crash Survival** | **Yes** (`< 1s` failover via `2/3` Primary quorum) | **Yes** (`< 1s` failover via `2/3` Primary quorum) |
| **Extended AZ Outage / Double-Failure Risk** | While the dead AZ is offline, the promoted Primary temporarily runs with **0 replicas** until the dead AZ recovers; a 2nd failure on that exact promoted pod causes slot downtime. | Even during a multi-hour AZ outage, the promoted Primary **still has a live standby Replica in the 3rd AZ** — zero single-point-of-failure window. |
| **Local-AZ `READONLY` Reads** | 2 of 3 AZs hold a copy of any given slot | **All 3 AZs** hold a local copy of every slot (zero cross-AZ `READONLY` reads) |
| **Best Fit in Our Stack** | Ideal for **`envoy-rls-redis`** (`1s–60s` counters), **`scheduler-edge-redis`** (`10s` RAW cache), and cost-balanced **`scheduler-idemp-redis`** | Consider upgrading **`scheduler-idemp-redis`** only if compliance/SLA forbids even a temporary 0-replica window during a multi-hour AZ outage (change `replicas: 6 → 9`, `--cluster-replicas 1 → 2`, `minAvailable: 4 → 6`). |

---

## 4. Multi-Jurisdiction Architecture (Strict Data Sovereignty)

Transient job payloads (`scheduler-edge-redis`), tenant rate-limit identities (`envoy-rls-redis`), cancellation tombstones, and idempotency keys (`scheduler-idemp-redis`) must never cross legal borders (**GDPR** in EU, **CCPA** in US).

![Multi-AZ Redis Clusters (RLS, Edge RAW & Idempotency/Lease — Sovereignty)](assets/zonal_7_redis_clusters_multi_az.png)

### Sovereignty Enforcement Controls
1. **Zero Cross-Region Replication**: All 3 Redis Clusters are strictly pinned inside their regional VPC (`topology.kubernetes.io/jurisdiction` + `topology.kubernetes.io/region`). No cross-region or cross-border Redis replication exists.
2. **Bounded TTL Hygiene**: Every key carries a strict bounded TTL (listed in Section 5), eliminating unbounded PII retention in RAM.
3. **Edge Admission Gate (`HTTP 451`)**: Sovereign Envoy Geo-LB + `ingress-service` block misrouted cross-border requests before any key is read or written in Redis.

---

## 5. Multi-Region & Workload Isolation: Why 3 Separate Redis Clusters Per Region (15 Clusters Total)

Sharing one Redis cluster across incompatible workloads risks a bursty tenant rate-limit flood evicting active worker execution leases or terminal idempotency barriers (which would cause duplicate job execution!). Every region therefore isolates **three dedicated 6-node 3-AZ Redis Clusters**:

| Regional Cluster | PVC / Pod | Keyspace & Patterns | TTL Range | Why Isolated? |
| :--- | :---: | :--- | :---: | :--- |
| **`envoy-rls-redis`** | `10Gi` | `rl:{tenant_id}:*` (Envoy Rate Limit Service sliding-window counters) | `1s – 60s` | Absorbs DDoS & noisy-neighbor ingress spikes (`< 0.5ms` P99); eviction here never affects job correctness. |
| **`scheduler-edge-redis`** | `20Gi` | `job:raw:{tenant_id}:{job_id}`, `edge:idemp:{tenant_id}:{key}` | `10s – 24h` | Bridges the async Read-After-Write window between Edge `BatchSubmitJobs` ACK and ScyllaDB persistence. |
| **`scheduler-idemp-redis`** | `20Gi` | `lease:{job_id}`, `fence:{job_id}`, `cancelled:{job_id}`, `idemp:{tenant_id}:{key}`, `job:term:{tenant_id}:{job_id}` | `5s – 7d` | **Correctness-critical fencing & exactly-once execution tier** — strictly shielded from ingress/RLS memory pressure. |

---

## 6. What Is Lua, Lua Scripting & Lua Fencing in Redis?

### What Is Lua?
**Lua** is a tiny, fast scripting language (similar in simplicity to JavaScript or Python) that is **embedded directly inside the Redis server**. Instead of an application sending 4 separate network calls (`GET` → `GET` → `SET` → `SET`) back and forth to Redis, you send a short Lua script once (`EVAL` / `EVALSHA`), and **Redis runs all the steps inside the server itself in a single shot**.

### Why Do We Need Lua Scripts in Redis? (Preventing Race Conditions)
Without Lua, checking multiple keys and then writing a lock has a dangerous **race condition** between network hops:
1. Worker 1 asks Redis: *"Is `job-42` cancelled?"* → Redis replies *"No"*.
2. **Microseconds later**, before Worker 1's next network call arrives, a user cancels `job-42` (or Worker 2 grabs the lease).
3. Worker 1 sends `SET lease:{job-42} worker-1` → **Bug!** Worker 1 now executes a cancelled or duplicate job.

Because Redis executes commands on a **single thread** and runs every Lua script **atomically from start to finish**, **no other client command can interleave** between lines of a running Lua script. All checks and writes happen as **one indivisible transaction** in **1 network round-trip**.

### Lua Scripting Basics for Redis (2-Minute Primer)

If you have never seen Lua before, you only need **5 tiny rules** to read and write Redis Lua scripts:

| Lua Concept | Syntax / Example | Plain-English Meaning |
| :--- | :--- | :--- |
| **Local Variables** | `local count = 0` | Always use `local` (avoids leaking global state). |
| **1-Based Arrays (`KEYS` & `ARGV`)** | `KEYS[1]`, `ARGV[1]` | Lua arrays start at **`1`** (not `0`!). `KEYS` holds Redis key names (so Redis Cluster knows which slot to route to); `ARGV` holds plain values (TTLs, tokens, IDs). |
| **Calling Redis Commands** | `redis.call("GET", KEYS[1])` | Runs any standard Redis command directly inside the server. |
| **Conditionals & Comments** | `if x == 1 then ... end` / `-- note` | Uses `then ... end` instead of `{ ... }`; `--` starts a comment. |
| **String-to-Number Conversion** | `tonumber(val or "0")` | Redis returns values as strings (or `false` when missing); `tonumber(... or "0")` safely converts missing keys to `0`. |

**Beginner Example — Atomic Increment with Auto-Expiry (5 Lines):**
Suppose you want to increment a tenant's rate-limit counter and set a 60-second expiry **only on the first request**:

```lua
-- KEYS[1] = "rl:{acme}:min"   ARGV[1] = "60" (TTL in seconds)
local current = redis.call("INCR", KEYS[1])        -- 1. Atomically increment counter
if current == 1 then                               -- 2. If this is the very first request...
  redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1])) -- 3. ...attach the 60s TTL
end
return current                                     -- 4. Return the updated count
```

**How to Run It via `EVAL` (or `EVALSHA` in Production):**
```bash
# Syntax: EVAL "<lua_script>" <number_of_keys> <KEYS[1]...> <ARGV[1]...>
redis-cli EVAL \
  'local c = redis.call("INCR", KEYS[1]); if c == 1 then redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1])) end; return c' \
  1 "rl:{acme}:min" 60
```
*(In production, clients upload the script once via `SCRIPT LOAD` to get its SHA1 hash and call `EVALSHA <sha1> ...` so the script text isn't resent over the network on every request.)*

### What Is "Lua Fencing"?
**Fencing** assigns a strictly increasing number (`fencing_token`: `1`, `2`, `3`, ...) to each ownership turn. If an old **"zombie" worker** freezes (e.g., GC pause or network stall) while holding token `1`, a new worker takes over with token `2`. When the zombie wakes up and tries to lease or commit with token `1`, **Lua Fencing** rejects it atomically inside Redis:

```lua
-- Runs atomically inside Redis in 1 single step (all keys co-located via {job-42})
if redis.call("EXISTS", KEYS[1]) == 1 then return "CANCELLED" end   -- cancelled:{job-42}
if redis.call("EXISTS", KEYS[2]) == 1 then return "COMPLETED" end   -- job:term:{job-42}

local current_token = tonumber(redis.call("GET", KEYS[3]) or "0")   -- fence:{job-42}
local incoming_token = tonumber(ARGV[1])
if incoming_token < current_token then return "FENCED_ZOMBIE" end   -- Reject stale worker!

redis.call("SET", KEYS[3], incoming_token, "PX", ARGV[2])           -- Record latest token
return redis.call("SET", KEYS[4], ARGV[3], "NX", "PX", ARGV[4])     -- Acquire lease:{job-42}
```

### What Is a "Lua Execution Lease"?
An **Execution Lease** is a **time-limited lock** (`lease:{job_id}`, TTL `5s–10s`) proving that **exactly one worker** is actively running a job right now. Wrapping the lease lifecycle in atomic Lua scripts guarantees crash recovery and zero duplicate execution across three steps:

1. **Acquire (`SET ... NX PX 5000`)**: Before calling the target webhook/gRPC service, a worker runs the Lua script above to check `cancelled` / `completed` / `fencing_token` and claim `lease:{job_id}` only if no other worker holds it (`NX`).
2. **Renew (Heartbeat every `1.5s–2s`)**: While the job runs, the worker sends a Lua heartbeat that verifies `GET lease:{job_id} == my_worker_id` before extending the TTL. If the worker pod crashes or its AZ loses power, heartbeats stop and the lease **auto-expires in 5s–10s** so another healthy worker can safely pick up the job.
3. **Commit Terminal & Release**: When execution finishes, a final atomic Lua script verifies `owner == my_worker_id` and `incoming_token >= fence_token`, writes the durable terminal barrier (`job:term:{job_id}`, TTL `24h–7d`), and deletes `lease:{job_id}` in one indivisible step — blocking any zombie whose lease had already expired.

### Why Is Redis Single-Threaded (Written in C) — and Does It Bottleneck Performance?
Redis (and its embedded Lua engine) is written in **ANSI C** with zero garbage-collection pauses. Its design is a deliberate performance trade-off:
- **Why Single-Threaded Is Faster Per Core**: Because Redis operates in RAM (nanoseconds per op), removing **mutex locks, thread context switches, and CPU cache-line contention** lets 1 C core sustain **~100K+ ops/sec** at `< 0.5ms` P99 *and* gives us **lock-free atomic Lua scripts** for free. *(Since Redis 6.0+, network socket read/write I/O **is** multi-threaded via `io-threads`; only in-memory command execution stays single-threaded.)*
- **How We Avoid the 1-Core Bottleneck**:
  1. **Horizontal Sharding (Redis Cluster)**: Instead of pushing millions of ops/sec through 1 core, Redis Cluster spreads 16,384 hash slots across multiple independent single-threaded Primaries (true multi-core / multi-node parallelism).
  2. **Strictly `O(1)` Lua Scripts**: Because a slow command or loop blocks that shard's thread, our Lua fencing and lease scripts execute only a handful of `O(1)` `EXISTS`/`GET`/`SET` operations (completing in microseconds).

---

## 7. How Writes Work (Atomic Lua Fencing & Cross-AZ Replication)

Every write is routed by the cluster-aware client directly to the **single Primary** owning `CRC16(hash_tag) % 16384`:

![Redis Pre-Flight Lease & Zombie Fencing](assets/redis_preflight_lease_zombie_fencing.png)

```text
Worker Pod (any AZ)
   │  1. Computes slot = CRC16("job-42") % 16384 -> routes directly to Slot Primary (e.g., pod-0 in AZ-a)
   ▼
Primary Shard (AZ-a, single-threaded atomic execution)
   ├──► Executes Atomic Lua Script across co-located keys ({job-42}):
   │      1. Reject if `cancelled:{job-42}` or `job:term:{job-42}` exists
   │      2. Reject if `fence:{job-42}` > incoming fencing_token (zombie fence!)
   │      3. SET `lease:{job-42}` NX PX 5000 + update `fence:{job-42}`
   ├──► Appends command to local AOF (/data, fsync everysec)
   ├──► Returns OK to Worker (< 0.5ms)
   └──► Asynchronously streams mutation over <1ms AZ link ──► Cross-AZ Replica (AZ-b or AZ-c)
```

- **Why `{hash_tag}` Co-Location Is Mandatory**: In Redis Cluster, multi-key Lua scripts require all accessed keys to live on the **same hash slot**. Wrapping `{job_id}` (or `{tenant_id}`) in braces guarantees `lease:{job_id}`, `fence:{job_id}`, and `cancelled:{job_id}` always execute atomically on a single primary core with zero distributed locks.

---

## 8. How Reads Work (Primary Strong Reads vs. Local-AZ Replica Reads)

| Read Pattern | Target Node | Consistency & Cross-AZ Trade-Off | Used For |
| :--- | :--- | :--- | :--- |
| **Linearizable Primary Read** *(Default)* | Slot's **Primary** pod (may be local-AZ `1/3` of the time, or `< 1ms` cross-AZ `2/3` of the time) | Always sees the exact latest committed lease, fencing token, or cancellation tombstone — zero replication lag. | `scheduler-idemp-redis` pre-flight fencing, lease checks, cancellation checks, and `MGET` recovery pre-filter. |
| **Local-AZ Replica Read (`READONLY`)** *(Optional)* | Same-AZ **Replica** pod | Minimizes cross-AZ read traffic with `< 1ms` eventual consistency lag. | Best-effort `scheduler-edge-redis` status lookups (`GetJobStatus` Tier 1 cache). |

- **Cluster Slot-Map Refresh**: If a client hits a stale node during a failover or resharding, Redis responds with `MOVED <slot> <new-primary-host>:6379` (or `ASK` during migration), and the cluster-aware client refreshes its in-memory slot table automatically.

---

## 9. Single-AZ Crash & Self-Healing (`< 1s` Failover)

| Impact When AZ-a Goes Dark | Autonomous Mitigation & Recovery | Recovery SLO |
| :--- | :--- | :---: |
| **Primary A (`slots 0–5460`) + 1 Replica in AZ-a drop offline** | Primaries B (AZ-b) and C (AZ-c) retain a **`2/3` majority quorum** (`cluster-node-timeout 2000`). | **`< 1s` failover** |
| **Single-Winner Promotion** | Surviving quorum elects Primary A's **cross-AZ replica** in AZ-b or AZ-c as the sole new Primary for `0–5460`. | **`0` split-brain** |
| **Blast Radius Containment** | Slots `5461–16383` (`2/3` of the cluster) are **100% untouched** and never pause. | **`0s` for `2/3` of slots** |
| **Client Rerouting & In-Flight Leases** | Clients receive `MOVED` and auto-refresh slot maps. Any worker lease lost during the brief `< 1ms` async replication gap expires in `5s–10s` and is safely re-enqueued by the Reaper (guarded by terminal idempotency). | **`< 10s` full job recovery** |
| **AZ-a Recovery** | AZ-a pods restart with persistent `/data` PVCs, rejoin as replicas of the promoted primaries, and resync automatically. | **`0s` downtime** |

### 9.1. Full-Region Disaster Recovery: Why Zero Cross-Region Redis Replication Is Safe

Because Redis is strictly regional (zero cross-region replication), normal operation has **zero cross-region Redis traffic** — every tenant's traffic stays pinned inside its home region (`< 1ms`).

If an **entire region** (all 3 AZs, e.g., `us-east1`) goes dark and Sovereign Envoy Geo-LB fails traffic over to the paired in-jurisdiction region (`us-central1`, `RTO < 30s`), **`us-central1`'s Redis starts cold (empty) for `us-east1`'s tenants**. This is intentional and safe across all three clusters:

| Regional Cluster | Cold-Start Behavior in Failover Region (`us-central1`) | Why Zero Data Loss / Safe? |
| :--- | :--- | :--- |
| **`envoy-rls-redis`** | Starts with fresh sliding-window rate-limit counters (`1s–60s`). | Purely transient throttle state — warms back up within seconds with zero correctness impact. |
| **`scheduler-edge-redis`** | Cache misses on the `10s` Edge Read-After-Write (RAW) barrier. | Cleanly falls through to `us-central1`'s **CDC-replicated ScyllaDB** (`scheduled_jobs` & `job_lookup`). |
| **`scheduler-idemp-redis`** | Old `5s–10s` leases, tombstones, and recent terminal barriers are not present. | Old `5s–10s` leases from dead `us-east1` have already expired during the `< 30s` failover; durable cancellations and job status come from **CDC-replicated ScyllaDB** (`job_status = 'CANCELLED'`); and downstream target APIs enforce final end-to-end deduplication via the `idempotency_key` header. |

In short: **ScyllaDB CDC + Kafka MirrorMaker 2** carry durable intra-jurisdiction DR state across regions, avoiding cross-WAN Redis replication latency and split-brain complexity.

---

## 10. Implementation & Deployment Reference

| Cluster / Component | File | Purpose |
| :--- | :--- | :--- |
| **`scheduler-idemp-redis`** | [`deploy/k8s/infra/redis/scheduler-idemp-redis/`](../deploy/k8s/infra/redis/scheduler-idemp-redis/) | 6-node 3-AZ StatefulSet (`20Gi` PVCs, AOF), ConfigMap, headless & ClusterIP services, `minAvailable: 4` PDB, `cluster-init-job` |
| **`scheduler-edge-redis`** | [`deploy/k8s/infra/redis/scheduler-edge-redis/`](../deploy/k8s/infra/redis/scheduler-edge-redis/) | 6-node 3-AZ StatefulSet (`20Gi` PVCs, AOF), ConfigMap, services, `minAvailable: 4` PDB, `cluster-init-job` |
| **`envoy-rls-redis`** | [`deploy/k8s/infra/redis/envoy-rls-redis/`](../deploy/k8s/infra/redis/envoy-rls-redis/) | 6-node 3-AZ StatefulSet (`10Gi` PVCs, AOF), ConfigMap, services, `minAvailable: 4` PDB, `cluster-init-job` |
| **Rust Redis Fencing & Lua Scripts** | [`libs/redis-kit/`](../libs/redis-kit/) | Atomic Lua lease/fencing/tombstone/terminal scripts, non-mutating 1-RTT `check_recovery_prefilter`, and Edge RAW barrier |
