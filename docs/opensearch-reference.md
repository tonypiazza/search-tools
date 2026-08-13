# OpenSearch Reference

Reference document for the Cluster Assessment Tool. Covers OpenSearch architecture, node roles, sizing best practices, key differences from Elasticsearch, plugin ecosystem, and migration considerations relevant to mapping an ES cluster profile to an equivalent OpenSearch deployment.

## Origin and Version History

OpenSearch is an open-source fork of Elasticsearch 7.10.2 and Kibana 7.10.2, created by Amazon in 2021 after Elastic changed the Elasticsearch license from Apache 2.0 to SSPL/Elastic License. OpenSearch is licensed under Apache 2.0.

### Version Timeline

| Version | Base | Key Changes |
|---------|------|-------------|
| 1.0.0 (Jul 2021) | Fork of ES 7.10.2 | Initial release; renamed `master` node role to `cluster_manager`; bundled security plugin (free/open); ISM replaces ILM |
| 1.1.0 (Oct 2021) | — | Cross-cluster replication (CCR), bucket-level alerting |
| 1.2.0 (Dec 2021) | — | Notifications plugin, observability improvements |
| 1.3.x (Mar 2022) | — | Segment replication (experimental), drag-and-drop dashboards |
| 2.0.0 (May 2022) | — | Breaking changes: removed deprecated APIs, Lucene 9.1, removed mapping types fully, document-level alerting |
| 2.1–2.4 (2022) | — | Point-in-time search, searchable snapshots, flat object field type, search pipelines |
| 2.5–2.9 (2023) | — | Segment replication GA, search backpressure, remote-backed storage, k-NN improvements |
| 2.10–2.15 (2023-2024) | — | Concurrent segment search, remote cluster state, tiered caching, batch ingestion |
| 2.16–2.19 (2024) | — | Derived field type, query insights, star-tree index (experimental), adaptive shard selection |
| 3.0.0 (2024) | — | Major version bump; Lucene 10.x; removed additional deprecated APIs and settings |
| 3.1–3.6 (2024-2025) | — | Star-tree GA, rule-based auto-tagging, HTTP/3 support, gRPC transport, pull-based ingestion, bitmap64 queries |

**Current latest:** OpenSearch 3.6.0 (April 2025). The 2.x branch continues maintenance releases (2.19.x) in parallel.

### Lucene Versions

| OpenSearch | Lucene |
|------------|--------|
| 1.x | 8.10.x (same as ES 7.10) |
| 2.x | 9.x |
| 3.x | 10.x |

## Architecture Overview

OpenSearch's architecture is fundamentally identical to Elasticsearch 7.10.2:

- **Cluster:** A collection of nodes that jointly hold data and provide search/indexing capability.
- **Node:** A single JVM instance participating in a cluster.
- **Index:** A logical namespace of documents, divided into shards.
- **Shard:** A Lucene index. Each index has primary shards (read/write) and replica shards (read-only copies).
- **Segment:** Immutable on-disk data structures within a shard (written during refresh, merged in background).

### Cluster Formation

- Nodes discover each other via seed hosts (unicast discovery).
- A quorum of cluster_manager-eligible nodes elects a cluster_manager.
- The cluster_manager manages cluster state (metadata, shard allocation table, index mappings).
- Cluster state is replicated to all nodes.

### Request Routing

Any node can receive client requests (coordinating role). The node routes the request to the relevant shard(s), aggregates results, and returns to the client. This is the same scatter-gather model as Elasticsearch.

## Node Roles

OpenSearch uses the same `node.roles` list mechanism as Elasticsearch 7.9+, configured in `opensearch.yml`.

| Role | Description | ES Equivalent |
|------|-------------|---------------|
| `cluster_manager` | Manages cluster state, shard allocation, index creation/deletion | `master` |
| `data` | Stores data, executes searches and aggregations | `data` |
| `ingest` | Runs ingest pipelines to pre-process documents | `ingest` |
| `coordinating` (empty roles list) | Routes requests, reduces search results | Same |
| `ml` | Runs machine learning jobs (anomaly detection, etc.) | `ml` |
| `remote_cluster_client` | Connects to remote clusters for cross-cluster search/replication | `remote_cluster_client` |
| `search` | Dedicated search node for searchable snapshots (OS 2.4+) | `data_frozen` (loosely) |
| `warm` | Stores less-frequently accessed data (allocation awareness) | `data_warm` |

**Configuration example:**
```yaml
node.roles: [ cluster_manager, data, ingest ]
```

A node with `node.roles: []` acts as a coordinating-only node.

### Key Difference: `cluster_manager` vs `master`

OpenSearch 1.0+ renamed the `master` role to `cluster_manager` to use inclusive terminology. For backward compatibility:
- OpenSearch 1.x accepts both `master` and `cluster_manager` in `node.roles`
- OpenSearch 2.0+ deprecates `master`; `cluster_manager` is canonical
- The REST API uses `cluster_manager` in endpoint paths (e.g., `/_cluster/cluster_manager` instead of `/_cluster/master`)
- Internal cluster state uses `cluster_manager`

### Data Tiers

OpenSearch does NOT have the same formalized data tier system as Elasticsearch 7.10+. Instead:
- **Hot/warm architecture** is supported via shard allocation awareness and `node.attr.temp: hot|warm`
- The `search` role (OS 2.4+) serves a function similar to ES frozen tier for searchable snapshots
- There are no `data_hot`, `data_warm`, `data_cold`, `data_frozen`, `data_content` role names
- Tiering is driven by ISM policies that move indices between nodes using allocation rules

### Common Cluster Topologies

| Cluster Type | Typical Layout |
|---|---|
| Small (dev/test) | 1-3 nodes, all roles |
| Medium (production) | 3 dedicated cluster_manager + N data nodes + optional ingest/coordinating |
| Large (high-throughput) | 3 dedicated cluster_manager + hot/warm data nodes + dedicated ingest + coordinating nodes |
| Time-series (ISM-driven) | Hot nodes → Warm nodes via ISM policy-driven allocation changes |

## Sizing Best Practices

These recommendations apply to OpenSearch identically to Elasticsearch (same underlying engine).

### JVM Heap

- **Rule:** Set Xms = Xmx = 50% of available RAM, capped at 31-32 GB (compressed oops threshold)
- **Never exceed 50% of physical RAM** — remaining memory is used by the OS for filesystem cache (critical for search)
- **Minimum production heap:** 1 GB (most deployments start at 4-8 GB)

### Shard Sizing

**Target: 10-50 GB per primary shard**

| Workload Type | Recommended Shard Size |
|---|---|
| Search-latency-sensitive | 10-30 GB |
| Write-heavy (logs/analytics) | 30-50 GB |

**Formula for calculating primary shard count:**
```
(Source data + growth room) * (1 + indexing overhead ~10%) / desired_shard_size = primary shards
```

### Shards per GB of Heap

**Target: no more than 25 shards per GB of Java heap (per node)**

| Heap Size | Max Recommended Shards (per node) |
|-----------|-----------------------------------|
| 4 GB | 100 |
| 8 GB | 200 |
| 16 GB | 400 |
| 32 GB | 800 |

This includes primary + replica shards on that node.

### Maximum Shards per Node

- OpenSearch 1.x through 2.15: hard limit of **1,000 shards per node** (`cluster.max_shards_per_node`)
- OpenSearch 2.17+: **1,000 shards per 16 GB of JVM heap**, up to a maximum of **4,000 shards per node**

### Storage Calculation

**Formula:**
```
Source data * (1 + number_of_replicas) * 1.45 = minimum storage requirement
```

Breakdown of the 1.45 multiplier:
- 1.1x for indexing overhead (segment metadata, doc values, stored fields)
- Divided by 0.95 (5% Linux reserved space)
- Divided by 0.80 (20% headroom for merges, recovery, growth)

### Disk Watermarks (same as ES)

| Watermark | Default Threshold | Behavior |
|---|---|---|
| Low | 85% | Stops allocating new shards to the node |
| High | 90% | Starts relocating shards away from the node |
| Flood stage | 95% | Marks indices as read-only |

**Recommendation:** Plan for <= 80% disk utilization.

### Instance Sizing Guideline

For general workloads: ~2 vCPU cores and 8 GB RAM per 100 GB of storage requirement. Adjust upward for:
- Heavy aggregations
- Frequent document updates
- High query concurrency
- Many shards

### Cluster Minimums

- Minimum 3 nodes to avoid split-brain
- If using dedicated cluster_manager nodes: minimum 3 cluster_managers + 2 data nodes
- For HA: spread across availability zones (ideally 3)

## Key Differences from Elasticsearch

### API Compatibility

OpenSearch 1.x is broadly API-compatible with Elasticsearch 7.10.2. Most client libraries for ES 7.10 work with OpenSearch 1.x with minimal changes.

**What stayed the same:**
- Document CRUD APIs (`_doc`, `_bulk`, `_mget`, `_search`)
- Query DSL (bool, match, term, range, nested, etc.)
- Aggregation framework (terms, histogram, date_histogram, composite, etc.)
- `_cat` APIs
- `_cluster/health`, `_cluster/stats`, `_cluster/settings`
- `_nodes/stats`, `_nodes/info`
- Index settings and mappings APIs
- `_analyze` API
- Multi-search and multi-get
- Scroll and search-after pagination
- Ingest pipeline APIs

**What changed:**
- `/master` endpoints renamed to `/cluster_manager` (e.g., `GET /_cat/master` -> `GET /_cat/cluster_manager`)
- X-Pack APIs removed (security, ML, monitoring, alerting replaced by OpenSearch plugins)
- `_xpack` endpoint removed
- License API removed (no licensing in OpenSearch)
- ILM APIs removed (replaced by ISM)
- Watcher APIs removed (replaced by Alerting plugin)
- Some response field names changed (`master_node` -> `cluster_manager_node` in cluster state)
- Default distribution includes security plugin (no Basic/Gold/Platinum tiers)

**OpenSearch 2.0 breaking changes:**
- Removed all deprecated ES 7.x APIs
- Removed mapping types completely
- Parameter validation stricter
- Some settings renamed with `opensearch.` prefix

### Security: Built-in Plugin vs X-Pack

| Feature | Elasticsearch | OpenSearch |
|---------|--------------|------------|
| Provider | X-Pack (commercial, Basic+ tier) | Security plugin (free, Apache 2.0, bundled) |
| Authentication | Native realm, LDAP, SAML, OIDC, PKI, Kerberos | HTTP Basic, LDAP, Active Directory, SAML, OIDC, JWT, Kerberos, Client Certs, Proxy |
| Authorization | Role-based (RBAC) | Role-based (RBAC) with fine-grained access control |
| Document-level security | Platinum+ | Built-in |
| Field-level security | Platinum+ | Built-in |
| Field masking | Not available | Built-in (hash/mask field values) |
| Audit logging | Gold+ | Built-in |
| Encryption (TLS) | Basic+ | Built-in |
| Multi-tenancy | Spaces (Kibana) | Built into Security plugin (OpenSearch Dashboards) |
| REST layer authorization | Yes | Yes |
| Configuration | `elasticsearch.yml` + Kibana | `opensearch.yml` + `securityconfig/` YAML files or REST API |
| Default state | Disabled pre-8.x; enabled 8.0+ | Always enabled (can be disabled) |

### Index State Management (ISM) vs Index Lifecycle Management (ILM)

ISM is OpenSearch's equivalent of Elasticsearch's ILM. Both automate index lifecycle operations but have different configuration models.

| Aspect | ES ILM | OpenSearch ISM |
|--------|--------|----------------|
| Policy model | Phases (hot, warm, cold, frozen, delete) with actions | States + transitions (arbitrary state machine) |
| State machine | Fixed phase order | Arbitrary transitions between any states |
| Rollover | Action within hot phase | Action within any state |
| Supported actions | rollover, shrink, forcemerge, readonly, allocate, migrate, searchable_snapshot, delete, set_priority, unfollow | rollover, delete, force_merge, shrink, read_only, read_write, replica_count, snapshot, index_priority, allocation, close, open, notification |
| Transition triggers | `min_age`, `max_size`, `max_docs`, `max_primary_shard_size` | `min_index_age`, `min_doc_count`, `min_size`, `min_rollover_age`, cron schedule, custom conditions |
| Policy attachment | Via index setting `index.lifecycle.name` | Via ISM template (pattern match) or explicit attachment |
| API prefix | `/_ilm/policy` | `/_plugins/_ism/policies` |
| Retry | Automatic with configurable retries | Configurable retry with backoff |
| Explain | `/_ilm/explain` | `/_plugins/_ism/explain` |
| Error handling | Phase-level retry | ISM error prevention framework |

**Mapping ILM to ISM:**
- ILM hot phase -> ISM "hot" state with rollover action
- ILM warm phase -> ISM "warm" state with replica_count + allocation actions
- ILM cold phase -> ISM "cold" state with read_only + allocation actions
- ILM delete phase -> ISM "delete" state with delete action
- ILM `min_age` -> ISM transition condition `min_index_age`
- ILM `max_primary_shard_size` -> ISM transition condition `min_size`

### Alerting and Monitoring

| Feature | Elasticsearch | OpenSearch |
|---------|--------------|------------|
| Alerting | Watcher (X-Pack, Gold+) | Alerting plugin (free, bundled) |
| Anomaly detection | ML (X-Pack, Platinum+) | Anomaly Detection plugin (free, bundled) |
| Monitoring/metrics | Monitoring (X-Pack) | No built-in equivalent; use external (Prometheus exporter, Datadog) |
| APM | Elastic APM | No equivalent |
| SIEM | Elastic Security | Security Analytics plugin |

### Field Types and Mappings

OpenSearch supports all field types from ES 7.10.2 plus additional types added in later versions:

**Types present in both (ES 7.10 / OS 1.x+):**
- text, keyword, long, integer, short, byte, double, float, half_float, scaled_float
- date, date_nanos, boolean, binary, integer_range, float_range, long_range, double_range, date_range, ip_range
- object, nested, geo_point, geo_shape, ip, completion, token_count, percolator, join, rank_feature, rank_features
- dense_vector, sparse_vector, search_as_you_type, alias, flattened (= flat_object in OS)

**OpenSearch-specific types (not in ES 7.10):**
- `flat_object` (OS 2.3+) — equivalent to ES `flattened`, stores JSON objects as flat key-value pairs
- `unsigned_long` (OS 1.x+)
- `knn_vector` (OS 1.x+) — equivalent to ES `dense_vector` but uses different k-NN plugin
- `match_only_text` (OS 2.12+) — space-efficient text that only supports match queries
- `constant_keyword` (OS 2.x+)
- `wildcard` (OS 2.x+)
- `version` (OS 2.x+)
- `semantic` (OS 2.16+) — for neural/semantic search
- `derived` (OS 2.15+) — computed fields
- `star_tree` (OS 2.18+) — pre-aggregated metric index
- `xy_point`, `xy_shape` (OS 2.x+) — Cartesian coordinate types

**Mapping differences:**
- `_type` field fully removed in OS 2.0 (removed in ES 8.0)
- ES `flattened` type = OS `flat_object` (different name, same concept)
- ES `dense_vector` uses built-in ANN; OS `knn_vector` uses k-NN plugin (Lucene, NMSLIB, or Faiss engine)
- ES `data_stream` and OS `data_stream` are compatible concepts but ISM vs ILM drives lifecycle

### Search and Query Compatibility

The query DSL is fully compatible between ES 7.10 and OpenSearch 1.x. Key points:

**Fully compatible:**
- All leaf queries: match, multi_match, term, terms, range, prefix, wildcard, regexp, fuzzy, ids, exists
- All compound queries: bool, boosting, constant_score, dis_max, function_score
- Nested and has_child/has_parent queries
- All aggregations: metric, bucket, pipeline
- Suggesters: term, phrase, completion
- Highlighters: unified, plain, fvh
- Sort, rescore, collapse
- Search after, scroll, point-in-time (OS 2.4+)

**OpenSearch additions (not in ES 7.10):**
- Neural search queries (`neural`, `neural_sparse`) via ML Commons
- Search pipelines (request/response processors)
- Conversational search / RAG
- Concurrent segment search (OS 2.12+)
- Query insights (OS 2.12+)

**Not available in OpenSearch:**
- ES runtime fields (partially available as `derived` fields in OS 2.15+)
- ES EQL (Event Query Language) — not ported
- ES frozen tier partial mount queries — replaced by `search` node role
- ES Async search — available but implemented differently

## Plugin Ecosystem

### Bundled Plugins (ship with OpenSearch distribution)

| Plugin | Purpose | ES Equivalent |
|--------|---------|---------------|
| Security | Auth, RBAC, TLS, audit, DLS/FLS | X-Pack Security (commercial) |
| Index State Management (ISM) | Index lifecycle automation | ILM (built-in) |
| Alerting | Monitors, triggers, notifications | Watcher (X-Pack, Gold+) |
| Anomaly Detection | ML-based anomaly detection on streaming data | ML (X-Pack, Platinum+) |
| SQL / PPL | SQL and Piped Processing Language query interfaces | SQL (X-Pack, Basic) |
| k-NN | Vector similarity search (NMSLIB, Faiss, Lucene) | Built-in dense_vector + ANN |
| Observability | Trace analytics, metrics correlation | Elastic Observability (commercial) |
| Notifications | Centralized notification channels (SNS, Slack, email, webhook) | Watcher notifications |
| Security Analytics | SIEM-like threat detection | Elastic Security (commercial) |
| Cross-Cluster Replication | Replicate indices across clusters | CCR (X-Pack, Platinum+) |
| ML Commons | Model hosting, inference, embeddings | ML (X-Pack, Platinum+) |
| Asynchronous Search | Long-running search requests | Async Search (built-in) |
| Reporting | Generate PDF/CSV reports from Dashboards | Reporting (X-Pack) |
| Geospatial | Extended geo capabilities | Built-in geo features |
| Performance Analyzer | JVM/OS/index metrics collection | Monitoring (X-Pack) |
| Neural Search | Semantic/vector search integration | Built-in 8.x kNN |
| Search Relevance | Comparison and tuning tools | N/A |
| Flow Framework | Workflow automation for AI/ML pipelines | N/A |

### Optional Plugins (installable separately)

| Plugin | Purpose |
|--------|---------|
| `analysis-icu` | ICU-based text analysis |
| `analysis-kuromoji` | Japanese text analysis |
| `analysis-phonetic` | Phonetic token filter |
| `analysis-smartcn` | Chinese text analysis |
| `analysis-stempel` | Polish text analysis |
| `analysis-ukrainian` | Ukrainian text analysis |
| `ingest-attachment` | Extract content from binary attachments (Apache Tika) |
| `mapper-annotated-text` | Text with annotation markup |
| `mapper-murmur3` | Murmur3 hash field |
| `mapper-size` | `_size` field (document size in bytes) |
| `repository-s3` | Snapshot/restore to S3 |
| `repository-azure` | Snapshot/restore to Azure Blob |
| `repository-gcs` | Snapshot/restore to GCS |
| `repository-hdfs` | Snapshot/restore to HDFS |
| `transport-nio` | NIO-based transport |
| `discovery-ec2` | EC2-based node discovery |
| `discovery-gce` | GCE-based node discovery |
| `store-smb` | SMB filesystem store |

## Migration Considerations (ES to OpenSearch)

### Compatibility Matrix

| Source ES Version | Target OpenSearch | Migration Path |
|---|---|---|
| ES 7.0–7.10.2 | OpenSearch 1.x | Direct upgrade (rolling or snapshot/restore) |
| ES 7.11–7.17 | OpenSearch 1.x | Snapshot/restore (index-compatible); some features may not map |
| ES 6.x | OpenSearch 1.x | Reindex via snapshot from 6.8 (indices must be 6.x format) |
| ES 8.x | OpenSearch 2.x | Snapshot/restore with potential reindexing; API and mapping changes |

### Breaking Changes to Address

**Settings renames:**
- `discovery.zen.minimum_master_nodes` -> handled automatically by voting configuration
- `node.master: true` -> `node.roles: [cluster_manager]`
- All `*.master.*` cluster state fields -> `*.cluster_manager.*`
- `cluster.initial_master_nodes` -> `cluster.initial_cluster_manager_nodes`

**API endpoint changes:**
- `/_xpack/*` -> removed
- `/_ilm/*` -> `/_plugins/_ism/*`
- `/_watcher/*` -> `/_plugins/_alerting/*`
- `/_ml/*` -> `/_plugins/_ml/*` (different feature set)
- `/_security/*` -> `/_plugins/_security/*`
- `/_cat/master` -> `/_cat/cluster_manager`
- `/_cluster/master` -> `/_cluster/cluster_manager`
- `/_license` -> removed (no licensing)

**Feature gaps (ES features with no OpenSearch equivalent):**
- Frozen tier / partially mounted searchable snapshots (partial equivalent via `search` role)
- Runtime fields (partial via `derived` field type in OS 2.15+)
- EQL (Event Query Language)
- ES|QL (new ES query language)
- Elastic Agent / Fleet
- APM Server integration
- Transforms (available in OS but under `/_plugins/_transform`)
- Enrich processor (available but different API path)
- Data streams (supported, but lifecycle via ISM not ILM)
- Snapshot lifecycle management (SLM) -> available in OS as part of ISM snapshot action

**Client library changes:**
- Official Elasticsearch clients (7.14+) include product-check headers that reject non-Elasticsearch servers
- Use `opensearch-py`, `opensearch-java`, `opensearch-js`, `opensearch-go`, or `opensearch-rs` client libraries
- Alternatively, use ES 7.10.x clients (before product-check was added)
- REST API is wire-compatible for most operations

### Migration Tools

1. **OpenSearch Migration Assistant** — orchestrates end-to-end migration from ES to OS
2. **Snapshot/Restore** — take ES snapshot, restore into OS cluster (index format must be compatible)
3. **Reindex from Remote** — use `_reindex` API with remote source cluster
4. **Logstash** — read from ES, write to OS (change output plugin)

### ILM to ISM Conversion

When migrating, ILM policies must be manually converted to ISM policies:

```json
// ES ILM Policy
{
  "policy": {
    "phases": {
      "hot": { "actions": { "rollover": { "max_size": "50gb", "max_age": "30d" } } },
      "warm": { "min_age": "30d", "actions": { "shrink": { "number_of_shards": 1 }, "forcemerge": { "max_num_segments": 1 } } },
      "delete": { "min_age": "90d", "actions": { "delete": {} } }
    }
  }
}

// Equivalent OpenSearch ISM Policy
{
  "policy": {
    "description": "Hot-warm-delete lifecycle",
    "default_state": "hot",
    "states": [
      {
        "name": "hot",
        "actions": [{ "rollover": { "min_size": "50gb", "min_index_age": "30d" } }],
        "transitions": [{ "state_name": "warm", "conditions": { "min_index_age": "30d" } }]
      },
      {
        "name": "warm",
        "actions": [
          { "shrink": { "num_new_shards": 1 } },
          { "force_merge": { "max_num_segments": 1 } }
        ],
        "transitions": [{ "state_name": "delete", "conditions": { "min_index_age": "90d" } }]
      },
      {
        "name": "delete",
        "actions": [{ "delete": {} }],
        "transitions": []
      }
    ],
    "ism_template": [{ "index_patterns": ["logs-*"], "priority": 100 }]
  }
}
```

## Aiven for OpenSearch Specifics

### Constraints

- All nodes have all roles (no dedicated cluster_manager, ingest, or coordinating nodes unless on OS 2.19+ with limited role separation)
- Plan-based sizing: plan (CPU/RAM/disk) x node count
- 50% of plan RAM is allocated to JVM heap
- Maximum ~20 shards per GB of heap (Aiven recommendation)
- Security plugin always enabled, cannot be disabled
- No shell/JVM access; tuning via cluster settings API only
- Snapshot management automated (daily, configurable retention)
- Available versions vary by plan tier

### Mapping ES Cluster to Aiven Plan

1. **Collapse node roles:** ES dedicated master + data + ingest + coordinating -> Aiven "all-roles" nodes. Total node count should match data node count (cluster_managers and coordinators are implicit).
2. **Select plan tier:** Based on HA requirements (Business = 3 nodes multi-AZ; Premium = 6+ nodes).
3. **Select plan size:** Driven by whichever is the binding constraint:
   - Disk: `total_data * (1 + replicas) * 1.45 / node_count`
   - Heap: `total_shards / 20` = minimum heap GB -> select plan with that heap
   - CPU: based on indexing/search rate
4. **Validate shard ratio:** Ensure `total_shards / (nodes * heap_per_node_GB) <= 20`
5. **Flag incompatibilities:** ILM->ISM conversion, missing plugins, unsupported field types, ES-specific features (frozen tier, EQL, runtime fields)
