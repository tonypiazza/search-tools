# Cluster Profile Schema v1.0

This document defines the JSON structure produced by `cluster-assess`.

## Signed Envelope

The profile is always wrapped in a signed envelope:

```json
{
  "profile": { ... },
  "integrity": {
    "algorithm": "ed25519",
    "key_id": "v1-2026",
    "signature": "base64-encoded-ed25519-signature-of-profile-json",
    "signed_at": "2026-05-08T14:30:00Z",
    "tool_version": "0.1.0",
    "tool_build": "abc123"
  }
}
```

### `integrity`
| Field | Description |
|-------|-------------|
| `algorithm` | Signature algorithm (always `ed25519` for now) |
| `key_id` | Identifies which signing key was used; allows key rotation |
| `signature` | Base64-encoded Ed25519 signature over the raw `profile` JSON bytes |
| `signed_at` | UTC timestamp when the signature was produced |
| `tool_version` | Semantic version of `cluster-assess` that produced this profile |
| `tool_build` | Build hash for traceability |

### Verification
- **Aiven upload endpoint**: Verifies signature using public key registry before accepting. Rejects unknown/revoked `key_id` values.
- **`cluster-recommend`**: Verifies signature before processing. Warns if `signed_at` exceeds a staleness threshold.
- **Key rotation**: New tool versions can ship with a new `key_id`. Old keys can be revoked server-side without breaking newer binaries.

---

## Profile Body

```json
{
  "version": "1.0",
  "generated_at": "2026-05-08T14:30:00Z",
  "tool_version": "0.1.0",

  "source": {
    "type": "self-managed | elastic-cloud",
    "version": "8.12.1",
    "cluster_name": "production",
    "cluster_uuid": "xxxx-xxxx",
    "environment": {
      "reported": "on-prem",
      "inferred": "unknown",
      "signals": {
        "node_hostname_pattern": "esnode-*.corp.internal",
        "availability_zones": [],
        "kubernetes": false
      }
    }
  },

  "nodes": {
    "total": 12,
    "by_role": {
      "master": 3,
      "data": 6,
      "data_hot": 4,
      "data_warm": 2,
      "data_cold": 0,
      "data_frozen": 0,
      "ingest": 2,
      "coordinating": 1,
      "ml": 2,
      "transform": 1
    },
    "topologies": [
      {
        "roles": ["data_hot", "ingest"],
        "count": 4,
        "heap_gb": 31,
        "cpu_cores": 8,
        "ram_gb": 64,
        "disk_gb": 1000,
        "disk_type": "ssd",
        "os": "linux",
        "jvm_version": "17"
      }
    ]
  },

  "indices": {
    "total_count": 450,
    "total_docs": 2500000000,
    "total_size_bytes": 1800000000000,
    "total_primary_shards": 2700,
    "total_replica_shards": 2700,
    "items": [
      {
        "name": "logs-2026.05.08",
        "docs": 50000000,
        "size_bytes": 40000000000,
        "primary_shards": 5,
        "replicas": 1,
        "health": "green",
        "state": "open",
        "settings": {
          "refresh_interval": "30s",
          "ilm_policy": "hot-warm-delete",
          "codec": "best_compression",
          "routing_allocation": {}
        },
        "mapping": {
          "total_fields": 120,
          "max_depth": 4,
          "fields": [
            { "path": "@timestamp", "type": "date", "format": "epoch_millis" },
            { "path": "message", "type": "text", "analyzer": "standard", "fields": { "raw": "keyword" } },
            { "path": "host.name", "type": "keyword" },
            { "path": "metrics.cpu", "type": "float" },
            { "path": "tags", "type": "keyword", "is_array": true },
            { "path": "geo.location", "type": "geo_point" },
            { "path": "attributes", "type": "flattened" },
            { "path": "items", "type": "nested", "properties_count": 5 }
          ]
        },
        "sampling": {
          "shards": [
            {
              "shard_id": 0,
              "docs_sampled": 1000,
              "doc_size_bytes": {
                "min": 200,
                "max": 15000,
                "avg": 2100,
                "p50": 1800,
                "p95": 8500
              },
              "field_density": {
                "avg": 0.72,
                "min": 0.45
              },
              "sparsity": {
                "total_fields": 120,
                "frequently_absent_fields": 18,
                "frequently_absent_ratio": 0.15
              },
              "nesting_depth": {
                "max": 4,
                "avg": 2.1
              },
              "array_lengths": {
                "max": 150,
                "avg": 3.2
              },
              "field_value_sizes": [
                { "path": "message", "avg_bytes": 450 },
                { "path": "host.name", "avg_bytes": 22 }
              ]
            }
          ]
        }
      }
    ]
  },

  "templates": {
    "index_templates": [
      {
        "name": "logs-template",
        "index_patterns": ["logs-*"],
        "priority": 200,
        "composed_of": ["logs-mappings", "logs-settings"],
        "settings": {
          "number_of_shards": 5,
          "number_of_replicas": 1
        },
        "ilm_policy": "hot-warm-delete"
      }
    ],
    "component_templates": [
      {
        "name": "logs-mappings",
        "used_by": ["logs-template"]
      }
    ]
  },

  "ilm_policies": [
    {
      "name": "hot-warm-delete",
      "phases": {
        "hot": { "max_age": "7d", "max_size": "50gb", "actions": ["rollover", "forcemerge"] },
        "warm": { "min_age": "30d", "actions": ["shrink", "readonly"] },
        "delete": { "min_age": "90d" }
      },
      "used_by_indices": 120
    }
  ],

  "ingest_pipelines": [
    {
      "name": "geoip-enrich",
      "processors": ["geoip", "set", "rename", "script"],
      "used_by_indices": 45
    }
  ],

  "plugins": ["analysis-icu", "repository-s3", "ingest-attachment"],

  "cluster_settings": {
    "persistent": {
      "cluster.routing.allocation.awareness.attributes": "zone",
      "action.auto_create_index": "true"
    },
    "transient": {}
  },

  "workload": {
    "snapshot_timestamp": "2026-05-08T14:30:00Z",
    "indexing": {
      "docs_per_sec": 25000,
      "bytes_per_sec": 52000000
    },
    "search": {
      "queries_per_sec": 1200,
      "fetch_per_sec": 3500,
      "scroll_open": 12
    },
    "thread_pool_rejections": {
      "write": 0,
      "search": 14,
      "get": 0
    },
    "gc": {
      "young_collections_per_sec": 12.5,
      "old_collections_per_sec": 0.02,
      "young_time_ms_per_sec": 85,
      "old_time_ms_per_sec": 2
    },
    "memory_pressure": {
      "avg_heap_used_percent": 72,
      "max_heap_used_percent": 89
    }
  },

  "monitoring": {
    "available": true,
    "range_days": 7,
    "peak_indexing_docs_per_sec": 45000,
    "peak_search_queries_per_sec": 3200,
    "avg_cpu_percent": 45,
    "peak_cpu_percent": 88,
    "avg_disk_used_percent": 62,
    "peak_disk_used_percent": 78
  },

  "deprecations": {
    "available": true,
    "source": "index",
    "total_count": 47,
    "items": [
      {
        "level": "critical",
        "message": "Index [logs-old] was created with version 6.8.0 and is not compatible with 8.0",
        "url": "https://ela.st/migrate-6x-indices",
        "resolve_during_rolling_upgrade": false,
        "category": "index_settings",
        "affected_indices": ["logs-old"]
      },
      {
        "level": "warning",
        "message": "Setting [index.mapping.single_type] is deprecated",
        "url": "https://ela.st/deprecated-settings",
        "resolve_during_rolling_upgrade": true,
        "category": "index_settings",
        "affected_indices": ["metrics-2024.01", "metrics-2024.02"]
      }
    ],
    "by_level": { "critical": 2, "warning": 35, "info": 10 },
    "by_category": {
      "index_settings": 20,
      "mapping": 12,
      "analysis": 8,
      "cluster_settings": 5,
      "ml": 2
    }
  },

  "provisioning_assessment": {
    "confidence": "high",
    "confidence_reason": "7 days of monitoring data available",
    "overall": "mixed",
    "signals": [
      {
        "resource": "heap",
        "status": "over-provisioned",
        "detail": "avg 35%, peak 52% over 7d",
        "evidence": { "avg_percent": 35, "peak_percent": 52, "threshold_low": 40, "threshold_high": 75 }
      },
      {
        "resource": "cpu",
        "status": "right-sized",
        "detail": "avg 45%, peak 78% over 7d",
        "evidence": { "avg_percent": 45, "peak_percent": 78, "threshold_low": 30, "threshold_high": 85 }
      },
      {
        "resource": "disk",
        "status": "under-provisioned",
        "detail": "78% used, approaching high watermark (85%)",
        "evidence": { "used_percent": 78, "watermark_high": 85, "growth_rate_gb_per_day": 12.5 }
      },
      {
        "resource": "search_throughput",
        "status": "under-provisioned",
        "detail": "14 search rejections observed",
        "evidence": { "rejections": 14, "queries_per_sec": 1200 }
      },
      {
        "resource": "indexing_throughput",
        "status": "right-sized",
        "detail": "0 write rejections, steady throughput",
        "evidence": { "rejections": 0, "docs_per_sec": 25000 }
      },
      {
        "resource": "gc_pressure",
        "status": "right-sized",
        "detail": "old GC infrequent (0.02/sec), young GC normal",
        "evidence": { "old_gc_per_sec": 0.02, "old_gc_time_ms_per_sec": 2, "threshold_old_gc": 0.5 }
      }
    ]
  }
}
```

## Field Reference

### `source`
| Field | Description |
|-------|-------------|
| `type` | `self-managed` or `elastic-cloud` |
| `version` | Elasticsearch version string |
| `cluster_name` | Cluster name (hashed if anonymized) |
| `cluster_uuid` | Cluster UUID |
| `environment.reported` | User-provided value via `--environment` flag: `aws`, `gcp`, `azure`, `on-prem`, or empty if not specified |
| `environment.inferred` | Best-effort detection: `aws`, `gcp`, `azure`, `elastic-cloud`, or `unknown` |
| `environment.signals.node_hostname_pattern` | Generalized hostname pattern observed across nodes |
| `environment.signals.availability_zones` | List of zone/AZ values found in node attributes |
| `environment.signals.kubernetes` | Whether K8s-style hostnames were detected |

### `nodes`
| Field | Description |
|-------|-------------|
| `total` | Total node count |
| `by_role` | Count of nodes assigned to each role |
| `topologies` | Distinct hardware/role combinations with counts |

### `indices.items[]`
| Field | Description |
|-------|-------------|
| `name` | Index name (hashed if anonymized) |
| `docs` | Document count |
| `size_bytes` | Primary store size in bytes |
| `primary_shards` | Number of primary shards |
| `replicas` | Replica count (per primary) |
| `health` | green/yellow/red |
| `state` | open/closed |
| `settings` | Relevant index settings |
| `mapping` | Mapping metadata and full field list |
| `sampling` | Per-shard document sampling statistics |

### `indices.items[].mapping.fields[]`
| Field | Description |
|-------|-------------|
| `path` | Dot-notation field path |
| `type` | ES field type (keyword, text, long, date, nested, etc.) |
| `analyzer` | Analyzer name (text fields only) |
| `format` | Format string (date fields only) |
| `fields` | Multi-field sub-fields (e.g. `.raw`) |
| `is_array` | True if field is used as an array (detected from samples) |
| `properties_count` | Number of sub-properties (nested/object types only) |

### `indices.items[].sampling.shards[]`
| Field | Description |
|-------|-------------|
| `shard_id` | Shard number |
| `docs_sampled` | Number of documents sampled |
| `doc_size_bytes` | Size distribution (min/max/avg/p50/p95) |
| `field_density` | Ratio of populated fields to total mapped fields |
| `sparsity` | Count and ratio of frequently absent fields |
| `nesting_depth` | Max and avg depth of nested structures |
| `array_lengths` | Max and avg array cardinality |
| `field_value_sizes` | Per-field average byte sizes |

### `workload`
Point-in-time snapshot from `_nodes/stats`.

### `monitoring`
Historical metrics from `.monitoring-*` indices (if available). Provides peak/avg values over the available time range.

### `deprecations`
| Field | Description |
|-------|-------------|
| `available` | Whether deprecation data was accessible |
| `source` | `index` (ES 8.x `.logs-deprecation.*`) or `api` (ES 7.x `_migration/deprecations`) |
| `total_count` | Total deprecation entries found |
| `items[]` | Individual deprecation entries |
| `by_level` | Counts grouped by severity (critical/warning/info) |
| `by_category` | Counts grouped by category |

### `deprecations.items[]`
| Field | Description |
|-------|-------------|
| `level` | `critical`, `warning`, or `info` |
| `message` | Deprecation description |
| `url` | Link to documentation |
| `resolve_during_rolling_upgrade` | Whether this resolves automatically during upgrade |
| `category` | One of: `index_settings`, `mapping`, `analysis`, `cluster_settings`, `ml`, `plugins` |
| `affected_indices` | List of indices affected (if applicable) |

### `provisioning_assessment`
| Field | Description |
|-------|-------------|
| `confidence` | `high` (monitoring data available) or `low` (point-in-time snapshot only) |
| `confidence_reason` | Why the confidence level was assigned |
| `overall` | `over-provisioned`, `right-sized`, `under-provisioned`, or `mixed` |
| `signals[]` | Per-resource assessments |

### `provisioning_assessment.signals[]`
| Field | Description |
|-------|-------------|
| `resource` | One of: `heap`, `cpu`, `disk`, `search_throughput`, `indexing_throughput`, `gc_pressure`, `shard_density` |
| `status` | `over-provisioned`, `right-sized`, or `under-provisioned` |
| `detail` | Human-readable explanation |
| `evidence` | Numeric values and thresholds used to make the determination |

#### Assessment thresholds
| Resource | Over-provisioned | Right-sized | Under-provisioned |
|----------|-----------------|-------------|-------------------|
| Heap (avg) | < 40% | 40-75% | > 75% |
| CPU (peak) | < 30% | 30-85% | > 85% |
| Disk used | < 30% | 30-80% | > 80% (or approaching watermark) |
| GC (old) | — | < 0.5/sec | > 0.5/sec or > 50ms/sec |
| Thread pool | — | 0 rejections | > 0 rejections |
| Shards/heap | < 5 per GB | 5-20 per GB | > 20 per GB |

## Anonymization

When `--anonymize` is set, the following fields are SHA-256 hashed (truncated to 12 chars):
- `source.cluster_name`
- `nodes.topologies[].os` (hostname portion only)
- `indices.items[].name`
- `indices.items[].mapping.fields[].path`
- `templates.index_templates[].name`
- `templates.index_templates[].index_patterns`
- `templates.component_templates[].name`
- `ilm_policies[].name`
- `ingest_pipelines[].name`

UUIDs, numeric values, and structural metadata are NOT anonymized.
