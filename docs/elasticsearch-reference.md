# Elasticsearch Reference (7.x / 8.x)

Reference document for the Cluster Assessment Tool. Covers architecture, configuration, sizing best practices, and the APIs used to collect cluster information.

## Cluster Architecture

### Node Roles

Elasticsearch nodes can have one or more roles. Each role determines what the node does in the cluster.

| Role | Description | Typical Use |
|------|-------------|-------------|
| `master` | Manages cluster state, shard allocation, index creation/deletion | Dedicated master nodes for cluster stability |
| `data` | Stores data, executes searches and aggregations | Generic data node (pre-7.10 style) |
| `data_hot` | Stores most recent, frequently queried time-series data | Fast SSDs, high CPU |
| `data_warm` | Stores older, less-frequently queried data | Larger disks, moderate CPU |
| `data_cold` | Stores rarely queried data | High-capacity storage, low CPU |
| `data_frozen` | Partially mounted searchable snapshots | Minimal local storage, data lives in snapshot repo |
| `data_content` | Stores non-time-series data (e.g., product catalogs) | Balanced resources |
| `ingest` | Runs ingest pipelines to pre-process documents | CPU-intensive, moderate RAM |
| `ml` | Runs machine learning jobs | CPU/RAM heavy, often dedicated |
| `transform` | Runs transform jobs | CPU-intensive |
| `remote_cluster_client` | Connects to remote clusters for cross-cluster search/replication | Often combined with other roles |
| `coordinating` (no role set) | Routes requests, reduces search results, distributes bulk indexing | Load balancer role |
| `voting_only` | Participates in master elections but cannot be elected master | Tie-breaking in large clusters |

**Configuration example:**
```yaml
node.roles: [ master, data_hot, ingest, transform ]
```

A node with an empty `node.roles: []` acts as a coordinating-only node.

### Common Cluster Topologies

| Cluster Type | Typical Layout |
|---|---|
| Small (dev/test) | 1-3 nodes, all roles |
| Medium (production) | 3 dedicated masters + N data nodes + optional ingest/coordinating |
| Large (high-throughput) | 3 dedicated masters + hot/warm/cold data tiers + dedicated ingest + coordinating nodes |
| Time-series (ILM-driven) | Hot → Warm → Cold → Frozen tiers with automatic rollover |

### Data Tiers (7.10+)

Data tiers replace the older hot-warm architecture using index-level allocation filtering. Each tier corresponds to a node role:

- **Hot tier** (`data_hot`): Active writes + frequent searches. Fast storage.
- **Warm tier** (`data_warm`): No writes, moderate search frequency. Cost-effective storage.
- **Cold tier** (`data_cold`): Infrequent searches. High-density storage.
- **Frozen tier** (`data_frozen`): Searchable snapshots. Data resides in object storage, only cached locally.
- **Content tier** (`data_content`): Non-time-series data. Balanced resources.

## Sizing Best Practices

### JVM Heap

- **Default rule:** Set Xms = Xmx = 50% of available RAM, capped at 31GB (compressed oops threshold)
- **Never exceed 50% of physical RAM** — the other 50% is used by the OS for filesystem cache (critical for search performance)
- **Minimum production heap:** 1GB (but most plans start at 2-4GB)

### Shards per GB of Heap

**Target: ≤ 20 shards per GB of heap memory**

| Heap Size | Max Recommended Shards (per node) |
|-----------|-----------------------------------|
| 4 GB | 80 |
| 8 GB | 160 |
| 16 GB | 320 |
| 31 GB | 620 |

This includes both primary and replica shards. System indices with low overhead can be excluded.

If a node exceeds this ratio, consider:
- Adding more data nodes
- Reducing index shard count
- Merging small indices (shrink API or ILM shrink action)

### Shard Sizing

**Target: 10-50 GB per shard (primary)**

| Shard Size | Assessment |
|---|---|
| < 1 GB | Oversharded — significant per-shard overhead |
| 1-10 GB | Acceptable for low-volume indices |
| 10-50 GB | Ideal range |
| 50-100 GB | Acceptable but approaching upper bound |
| > 100 GB | Too large — recovery time and merge overhead increase significantly |

**For time-series data:** ILM rollover typically targets `max_primary_shard_size: 50gb` with `min_primary_shard_size: 1gb`.

### Number of Shards per Index

General guidance:
- **Small data (< few GB):** 1 primary shard
- **Tens of GB:** ~5 primary shards
- **Hundreds of GB:** data_GB ÷ 10 (e.g., 250 GB → 25 shards)
- **Terabytes:** data_GB ÷ 20-50

Over-sharding is the most common sizing mistake. Each shard carries:
- Segment metadata in heap
- Thread pool overhead
- Cluster state size (tracked by master)
- Per-shard recovery cost

### Disk Space

**Watermark defaults:**
- **Low watermark** (85%): ES stops allocating new shards to the node
- **High watermark** (90%): ES starts relocating shards away from the node
- **Flood stage** (95%): ES marks all indices on the node as read-only

**Recommendation:** Plan for ≤ 80% disk utilization to leave headroom for merges, recovery, and growth.

**Total disk needed:**
```
disk = total_primary_data × (1 + replica_count) × 1.25 (headroom)
```

### Memory per Shard (Frozen Tier)

The frozen tier autoscaling decider uses ~32 MB per shard as the memory budget (based on 2000 shards per 64 GB node). This applies only to partially mounted searchable snapshot indices.

### Thread Pools

Key thread pools to assess:
- `search`: Sized to `int((available_processors * 3) / 2) + 1`, queue size 1000
- `write` (bulk/index): Sized to `available_processors`, queue size 10000
- `get`: Sized to `available_processors`, queue size 1000

Thread pool rejections indicate the node is overwhelmed — a signal to scale out.

## APIs Used for Assessment

### Cluster-Level Information

| API | What It Provides |
|-----|-----------------|
| `GET /` | Version, cluster name, Elastic Cloud detection (build_flavor, tagline) |
| `GET /_cluster/stats` | Aggregate node counts by role, total docs/shards/storage, OS/JVM info, mapping field type counts |
| `GET /_cluster/settings?include_defaults=true` | All cluster settings (persistent, transient, defaults) |
| `GET /_cluster/health` | Cluster status (green/yellow/red), node count, shard counts, active/relocating/initializing |
| `GET /_nodes/stats` | Per-node JVM heap usage, indexing/search rates, thread pool stats, OS metrics |
| `GET /_nodes/_all/info` | Node roles, OS info, JVM settings, available processors, bound addresses |

### Index-Level Information

| API | What It Provides |
|-----|-----------------|
| `GET /_cat/indices?format=json&bytes=b` | Per-index: health, status, doc count, size, shard/replica counts |
| `GET /_cat/shards?format=json&bytes=b` | Per-shard: index, shard ID, primary/replica, size, node assignment |
| `GET /<index>/_mapping` | Full field mappings (types, analyzers, nested structures) |
| `GET /<index>/_settings` | Index settings (shard count, refresh interval, allocation rules, ILM policy) |
| `GET /_cat/templates?format=json` | Index templates list |
| `GET /_index_template` | Composable index templates (7.8+) |
| `GET /_component_template` | Component templates (7.8+) |

### Workload Information

| API | What It Provides |
|-----|-----------------|
| `GET /_nodes/stats/indices` | Per-node indexing rate (index_total, index_time_in_millis), search rate (query_total, query_time_in_millis) |
| `GET /_nodes/stats/thread_pool` | Thread pool active/rejected/completed counts — indicates saturation |
| `GET /_cat/nodes?h=name,heap.percent,ram.percent,cpu,load_1m,load_5m,load_15m` | Quick node resource snapshot |

### Document Sampling

| API | What It Provides |
|-----|-----------------|
| `GET /<index>/_search` with `"query": {"function_score": {"random_score": {}}}` | Random document sample from an index |
| `GET /<index>/_search` with `"preference": "_shards:<N>"` | Route query to a specific shard |

Combined: random sample from a specific shard for structural analysis.

### Plugins and Features

| API | What It Provides |
|-----|-----------------|
| `GET /_cat/plugins?format=json` | Installed plugins per node |
| `GET /_nodes/plugins` | Detailed plugin info (name, version, class) |
| `GET /_ilm/policy` | All ILM policies (lifecycle phases, actions, timing) |
| `GET /_ingest/pipeline` | All ingest pipelines (processors, conditions) |

## Elastic Cloud Detection

The root `/` response on Elastic Cloud includes:
- `"build_flavor": "default"` (vs. `"oss"` for open-source builds)
- `"tagline": "You Know, for Search"` — present in both, not distinguishing
- The `X-Found-Handling-Cluster` response header is present on Elastic Cloud
- `/_license` API returns license type (`enterprise`, `platinum`, `gold`, `basic`, `trial`)

On Elastic Cloud, some APIs return limited information:
- `_nodes` may not show actual hardware specs
- Snapshot repository APIs may be restricted
- Cluster settings may omit infrastructure-level configs

## Version Differences (7.x vs 8.x)

| Feature | 7.x | 8.x |
|---------|-----|-----|
| Data tiers | Introduced in 7.10 | Full support, default for new indices |
| Composable index templates | Introduced in 7.8 | Preferred, legacy templates deprecated |
| Security | Optional (Basic+) | Enabled by default |
| Type mappings | Single type per index (`_doc`), multi-type removed | Types fully removed |
| Frozen tier | Introduced in 7.12 (searchable snapshots) | Mature, partially mounted by default |
| ILM | Available since 6.6, mature in 7.x | Stable, minor additions |
| Heap auto-sizing | Manual | Automatic (50% capped at 31GB) in ES 7.11+ |
| API key auth | Available | Default mechanism |

## Key Metrics for Sizing Recommendations

When the assessment tool collects data, these are the critical metrics that feed into the Aiven plan recommendation:

1. **Total data volume** (primary + replicas) → drives disk plan selection
2. **Total shard count** ÷ heap per node → validates shard-to-heap ratio
3. **Average shard size** → identifies over/under-sharding
4. **Node count by role** → maps to Aiven node count (consolidating roles)
5. **Indexing rate** (docs/sec across cluster) → drives CPU/IO plan selection
6. **Search rate** (queries/sec) → drives CPU/memory plan selection
7. **Heap utilization %** → indicates if nodes are memory-bound
8. **Disk utilization %** → indicates growth headroom
9. **Thread pool rejections** → indicates nodes are at capacity
10. **ILM policies** → determines if tiering is needed (warm/cold)
11. **Replica count** → affects total storage and recovery behavior
12. **Field count per index** → indicates mapping complexity (affects heap)
