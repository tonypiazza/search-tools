# Search Tools

A suite of Go CLI tools for assessing Elasticsearch/OpenSearch clusters and recommending Aiven for OpenSearch migration plans.

## Tools

| <div style="width: 170px">Tool</div> | Purpose |
|------|---------|
| `cluster-ingest` | High-performance bulk data loader (local files or URL streaming) |
| `cluster-simulate` | Generate realistic live traffic against a cluster |
| `cluster-verify` | Check a replayed index against its source using cluster-simulate's ground-truth log |
| `cluster-assess` | Continuously observe cluster workload and produce a signed profile |
| `cluster-recommend` | Generate Aiven plan recommendations from a profile (PDF, JSON, or text) |
| `cluster-mock` | Serve a configurable mock cluster for testing the assess/discover layer |

## Workflow

```bash
# 1. Load data into the cluster (if needed for testing)
cluster-ingest \
  --host https://es.example.com:9200 \
  --auth basic --user admin --pass secret \
  --config configs/github-archive.json \
  --url-pattern "https://data.gharchive.org/{date}-{hour}.json.gz" \
  --start 2024-01-01 --end 2024-01-07 \
  --batch-size 5000 --workers 8

# 2. Generate continuous workload (leave running)
cluster-simulate \
  --host https://es.example.com:9200 \
  --auth basic --user admin --pass secret \
  --mode balanced --write-rate 500 --read-rate 200 --workers 8

# 3. Assess the cluster (runs until Ctrl+C or --duration)
cluster-assess \
  --host https://es.example.com:9200 \
  --auth basic --user admin --pass secret \
  --duration 30m --output profile.json

# 4. Generate recommendation
cluster-recommend \
  --profile profile.json \
  --project my-project --cloud google-us-central1 \
  --token $AIVEN_TOKEN \
  --pdf recommendation.pdf --page-size letter
```

## Supported Source Clusters

- Elasticsearch 7.x, 8.x (self-managed)
- Elastic Cloud
- OpenSearch 1.x, 2.x, 3.x (self-managed)
- AWS Managed OpenSearch Service
- Aiven for OpenSearch

Auto-detected from the cluster's root endpoint response.

## Authentication

All cluster-facing tools default to basic auth. Available methods:

```bash
--auth basic --user <user> --pass <pass>       # Basic (default)
--auth apikey --apikey <key>                   # API key
--auth cert --cert <path> --key <path>         # mTLS
--auth none                                    # No auth (must be explicit)
```

TLS options:

```bash
--ca <path>        # Trust a custom CA certificate (all cluster-facing tools)
--insecure         # Skip TLS verification (cluster-ingest, cluster-simulate)
```

## cluster-ingest

Bulk loads data from local files or streaming URLs with config-driven routing, field extraction, and time bucketing.

```bash
# From local files
cluster-ingest --source-pattern "/path/to/data/*.json.gz" --config ingest.json ...

# Stream from URLs (no disk needed)
cluster-ingest --url-pattern "https://example.com/{date}-{hour}.json.gz" \
  --start 2024-01-01 --end 2024-01-07 --config ingest.json ...
```

Add `--require-validation md5` (or `crc32c`) to abort the run if any remote
source file is missing its checksum or fails verification. Checksums come from
the GCS `x-goog-hash` response header; in strict mode all files are HEAD-checked
before any data is downloaded. Applies to `--url-pattern` mode only. Without the
flag, files are still validated against their md5 best-effort (mismatches are
warned and skipped).

### Ingest Config

```json
{
  "index_pattern": "{type}-{created_at|daily}",
  "include_types": ["PushEvent", "PullRequestEvent"],
  "route_field": "type",
  "time_field": "created_at",
  "template": {"shards": 3, "replicas": 1},
  "mappings": {
    "PushEvent": {
      "include": ["id", "created_at"],
      "flatten": {"actor.login": "user_login", "repo.name": "repo_name"}
    }
  }
}
```

## cluster-simulate

Generates realistic read/write traffic based on the cluster's actual data.

```bash
cluster-simulate \
  --host https://... --auth basic --user admin --pass secret \
  --mode write-heavy --write-rate 500 --read-rate 50 --workers 8 \
  --burst-multiplier 3
```

Modes: `write-heavy`, `read-heavy`, `balanced`

Bursting: `--burst-multiplier N` randomly spikes traffic to Nx the baseline rate at unpredictable intervals, simulating real-world traffic patterns.

Introspects the cluster to build queries matching actual field types and index structures. Runs until Ctrl+C or `--duration`.

Document IDs: each write gets `id` = `_id` = `<prefix>-<n>` (`--id-prefix`, default `sim-<UTC start>`), so replayed writes overwrite instead of duplicating. If the source system lets the cluster assign IDs, use `--auto-ids` to omit `_id` and reproduce its append-only indexing path.

### Source-generated ID scenarios

These flags produce the request shapes that test a Migration Assistant traffic replayer run with `--preserve-source-generated-ids`, which copies `_id`s the source generated into the replayed writes. Each is off by default; with none of them the workload is plain bulk `index` writes as above.

| Flag | Requests |
|------|----------|
| `--single-write-ratio F` | Fraction of docs written one at a time with `POST /<index>/_doc`, without an ID |
| `--beats-bulk-ratio F` | Fraction of bulk requests sent like Beats: `create` lines without `_id`, to `/_bulk?filter_path=errors,items.*.error,items.*.status,items.*.failure_store`, so the response carries no `_id` |
| `--mixed-bulk-ratio F` | Fraction of bulk requests mixing `index` and `create` lines with and without `_id`, plus `update` and `delete` lines for due follow-ups |
| `--update-ratio F` | Fraction of source-generated `_id`s the client received that later get an update: `POST /<index>/_update/<id>`, or an `update` line in a mixed bulk |
| `--delete-ratio F` | As `--update-ratio`, for `DELETE /<index>/_doc/<id>` or a `delete` line |
| `--followup-delay D` | Minimum time between a write and its update or delete (default `10s`), so the follow-up is captured in a later record |
| `--ground-truth FILE` | One JSON line per request sent (input for `cluster-verify`) |
| `--failure-ratio F` | Fraction of docs written with `"sim-type-conflict"` in a top-level number, date or boolean field of the mapping (`@timestamp` for the data stream), so the source rejects them. Expected: `SOURCE_STATUS_NOT_OK` for single writes; `SOURCE_ITEM_FAILED` for bulk lines without `_id` (`HAD_ID` with one) |
| `--single-write-query-ratio F` | Fraction of single writes with a random mix of `refresh`, `routing`, `op_type=index\|create` and, with `--pipeline`, `pipeline`. The replayer must keep them, adding `op_type=create` only when `op_type` is absent. Updates and deletes of a routed doc carry its routing |
| `--pipeline NAME` | Ingest pipeline single writes may name. It must already exist on the source and the target (Migration Assistant doesn't migrate pipelines) |
| `--gzip-bulk-ratio F` | Fraction of bulk requests sent with a gzip body and `Content-Encoding: gzip` |
| `--new-connection-ratio F` | Fraction of requests sent with `Connection: close` instead of on a reused connection. Logged as `connection: "close"`, to correlate with `SOURCE_RESPONSE_UNAVAILABLE` |
| `--data-stream NAME` | Existing data stream to also write to: single writes, and bulk `create` lines (with `@timestamp`). A data stream takes no updates or deletes by `_id`, no `index` actions and no custom routing, so its docs get none |
| `--data-stream-ratio F` | Fraction of write requests sent to `--data-stream` instead of the write index (default `0.5`) |

Follow-ups only use `_id`s the source returned to the client. Docs written with `filter_path` never get one. With `--ground-truth`, every written doc also gets a unique `sim_doc_seq` field. `cluster-verify` uses it to pair a source doc with its target copy when the `_id` differs.

The ground-truth log starts with a header line naming the write index. Each request line after it has `seq`, `ts`, `kind` (`single`, `bulk`, `update`, `delete` or `read`), `method`, `path` and `status` (0 if no response arrived; each retry is its own line). It also has `index` (the index or data stream written to), `content_encoding` and `connection` when set, `type_conflict` for a deliberately rejected doc, and `selected`, whether the replayer selects the request, and `expected_outcome`, the `replaySourceGeneratedIdRequests` outcome it predicts. `expected_outcome` is null when the request isn't selected or got no response. A `single` line adds `returned_id` and `doc_seq` (the doc's `sim_doc_seq`); `update` and `delete` lines add `target_id` (and `update_doc`). A `bulk` line adds one entry per action line: `op`, `index`, `id`, `routing`, `had_id`, `type_conflict`, `item_status`, `returned_id` (null under `filter_path`), `doc_seq` for `index` and `create` lines, and `predicted` (the `replaySourceGeneratedIdBulkItems` outcome). It also adds `predicted_items`, the totals of those.

## cluster-verify

Compares an index on a source and a target cluster after a replay has drained, using the log written by `cluster-simulate --ground-truth`.

```bash
cluster-verify \
  --source-host http://source:9200 --source-auth none \
  --target-host https://target:9200 --target-auth basic --target-user admin --target-pass secret \
  --ground-truth gt.jsonl
```

Point `--source-host` at the source cluster itself, not the capture proxy. Each cluster takes the usual connection flags with a `--source-` or `--target-` prefix. `--index` selects the index or data stream to compare (default: the write index named in the log). For a run with `--data-stream`, run it once for the index and once with `--index <data stream>`. An `--index` the run didn't write to is an error, except for a log from before the log named each request's index, where `--index` renames its one index (an alias, say). The predicted counter totals cover the whole run either way.

It scrolls every `_id` on both sides with `_source: false`. It then fetches `_source` with `_mget` for the docs the run wrote and for any doc on only one side, using each doc's concrete index and routing from the scroll (`_mget` can't address a data stream by name, and a routed doc needs its routing), keeping only a hash and the `sim_doc_seq` of each. Docs are paired by `_id`, or by `sim_doc_seq` when the `_id` differs. It reports per category:

- docs the run wrote: present on both with the same `_source` (updated docs must also carry the update on the source), or missing or different on either side;
- deleted docs present on either side;
- `filter_path` docs on the source whose target copy has another `_id`. These are expected divergence, because the client never learned their `_id`s;
- docs on the target under a different `_id` than on the source. This covers written docs, docs deleted on the source (the replayed delete missed the target copy), and writes the client got no answer to. A replayer without the source response (`SOURCE_RESPONSE_UNAVAILABLE`) can't preserve the `_id`, so `--allow-unpreserved N` lets up to N through. Set it to that counter's value. The default, 0, fails on any;
- updates and deletes that got no response or a 5xx, which are not checked because their effect on the source is unknown;
- docs whose routing differs between source and target, or that are in a data stream on one side and a plain index on the other (a data stream's template that wasn't migrated). Neither shows in `_source`;
- any other doc on only one side, including a second target copy of one source doc.

It then prints the counter totals the log predicts, for comparison with the replayer's metrics. `SOURCE_RESPONSE_UNAVAILABLE` depends on capture timing, so it isn't predicted.

Exit status: 0 on pass, 1 on unexpected differences, 2 if verification could not run.

### Testing a replayer with these tools

1. Create the write index on the source with some documents (the simulator samples them), and migrate its metadata to the target. Its mapping must not be `dynamic: strict`: the simulator adds `created_at` and `sim_doc_seq`. For `--data-stream`, create the index template and data stream first; for `--pipeline`, create the pipeline on both clusters.
2. Run `cluster-simulate` through the capture proxy with `--auto-ids`, the scenario ratios and `--ground-truth`.
3. Let the replayer drain, then run `cluster-verify` against the source and target directly.
4. Compare its predicted counter totals with the replayer's `replaySourceGeneratedIdRequests` and `replaySourceGeneratedIdBulkItems` metrics.

A dry run with `cluster-verify` pointed at the source as both source and target must pass.

## cluster-assess

Continuously observes cluster workload metrics and produces a signed profile.

```bash
cluster-assess \
  --host https://... --auth basic --user admin --pass secret \
  --duration 30m --output profile.json
```

Collects: cluster topology, node specs, all index metadata/mappings, ILM/ISM policies, templates, plugins, vector search configuration (k-NN engine, dimensions, method, space type, memory stats), authentication configuration (security enabled, auth methods, TLS), ML workloads (anomaly detectors, trained models, data frame analytics, connectors), document sampling statistics. Continuously observes indexing rates, search rates, heap pressure, GC collection rates, thread pool rejections.

Classifies workload as: `write-heavy`, `write-dominant`, `balanced`, `read-dominant`, `read-heavy`, or `idle`.

Additional flags:

- `--upload <email>` — upload the profile to Aiven, associated with the given email address
- `--environment <aws|gcp|azure|on-prem>` — override the auto-detected cluster environment
- `--sample-percent <n>` — percentage of documents to sample per shard (default 1)
- `--sample-max <n>` — maximum documents to sample per shard (default 1000)
- `--burst-factor <n>` — override the observed burst factor (must be > 1.0; default 1.5 when no monitoring data)

The profile is anonymized by default using a random salt. A mapping file is written locally for looking up original index names when needed (`profile_idx_map.json` in the current directory, or `<output>_idx_map.json` when using `--output`). Retain this file — it is the only way to reverse anonymized names. It should not be shared externally.

### Profile Signing

Profiles are signed with an Ed25519 key so `cluster-recommend` can detect tampering. `make build` embeds the private key from `SIGNING_KEY` (default `~/.config/search-tools/signing/v1-2026.pem`, never committed); the public key is in `internal/signing/keys/`. A build without the private key signs with an ephemeral key under key ID `dev`, and `cluster-recommend` rejects those profiles unless run with `--skip-verify`.

Detects cloud environment via [ipinfo.io](https://ipinfo.io) IP lookup (GCP, AWS, Azure) when node IPs are public or connection IP is identifiable.

### Recording and Replay (VCR)

Record all API responses for test replay:

```bash
cluster-assess \
  --host https://... --auth basic --user admin --pass secret \
  --duration 30m \
  --record ./fixtures/my-cluster.jsonl \
  --output /dev/null
```

Replay a recording instantly (no live cluster needed):

```bash
cluster-assess \
  --host http://dummy:9200 \
  --auth none \
  --replay ./fixtures/my-cluster.jsonl.gz \
  --output profile.json
```

Replay matches responses by method+path, uses the recorded duration automatically, and completes in under 1 second regardless of original recording length. Files can be gzipped for storage.

### Sample Output

```json
{
  "version": "1.0",
  "generated_at": "2026-05-10T19:25:47Z",
  "tool_version": "0.1.0",
  "source": {
    "type": "self-managed",
    "distribution": "elasticsearch",
    "version": "8.19.15",
    "cluster_name": "es-test-cluster",
    "cluster_uuid": "0oHX0i5mSLedVDkHqrDckg",
    "environment": {
      "inferred": "on-prem"
    }
  },
  "nodes": {
    "total": 3,
    "by_role": {"data": 3, "ingest": 3, "master": 3},
    "topologies": [
      {
        "roles": ["data", "ingest", "master"],
        "count": 3,
        "heap_gb": 2,
        "cpu_cores": 2,
        "ram_gb": 4,
        "disk_gb": 78.5,
        "os": "Debian GNU/Linux 12 (bookworm)",
        "jvm_version": "26"
      }
    ]
  },
  "indices": {
    "total_count": 28,
    "total_docs": 27989958,
    "total_size_bytes": 10130287449,
    "total_primary_shards": 84,
    "total_replica_shards": 84
  },
  "workload": {
    "classification": {
      "pattern": "write-dominant",
      "read_ratio": 0.22,
      "write_ratio": 0.78,
      "burst_factor": 0
    },
    "indexing": {"docs_per_sec": 999.9},
    "search": {"queries_per_sec": 287.3, "fetch_per_sec": 88.4},
    "memory_pressure": {
      "avg_heap_used_percent": 36.4,
      "max_heap_used_percent": 61.7
    }
  },
  "authentication": {
    "security_enabled": true,
    "tls_enabled": true,
    "auth_methods": ["native", "ldap"]
  },
  "vector_search": {
    "enabled": true,
    "plugin_version": "2.11.0",
    "indices": [
      {
        "name": "embeddings",
        "fields": [
          {
            "name": "content_vector",
            "dimension": 768,
            "engine": "faiss",
            "method": "hnsw",
            "space_type": "l2",
            "parameters": {"ef_construction": 256, "m": 16}
          }
        ]
      }
    ],
    "stats": {
      "total_graph_memory_bytes": 1073741824,
      "graph_count": 12,
      "cache_capacity_reached": false,
      "circuit_breaker_triggered": false
    }
  },
  "provisioning_assessment": {
    "overall": "mixed",
    "signals": [
      {"resource": "heap", "status": "over-provisioned", "detail": "avg 36%, peak 62%"},
      {"resource": "shard_density", "status": "under-provisioned", "detail": "28.0 shards/GB heap"}
    ]
  }
}
```

## cluster-recommend

Generates sizing recommendations from a cluster profile using live Aiven plan data.

```bash
# Text output
cluster-recommend --profile profile.json --project my-project --cloud aws-us-east-1 \
  --token $AIVEN_TOKEN

# PDF report
cluster-recommend --profile profile.json --project my-project --cloud google-us-central1 \
  --token $AIVEN_TOKEN --pdf report.pdf --page-size A4

# JSON output
cluster-recommend --profile profile.json --project my-project --cloud google-us-central1 \
  --token $AIVEN_TOKEN --json

# Pipe directly from assess (no intermediate file)
cluster-assess --host https://... --auth basic --user admin --pass secret \
  --duration 30m | \
  cluster-recommend --profile - --project my-project --cloud aws-us-east-1 \
  --token $AIVEN_TOKEN
```

### Sizing Strategies

- `--strategy workload` (default) — sizes to observed throughput and peaks
- `--strategy resources` — replicates source hardware capacity

`--explain` adds Claude-generated commentary explaining the recommendation (Claude API integration is not yet wired up).

### Output

- Recommended standard plan with monthly cost
- Custom plan recommendation (contact Aiven sales for pricing)
- Alternative plans with binding constraint notes
- ILM-to-ISM conversion analysis (Direct/Partial/Manual/Unsupported)
- ML workload migration notes (anomaly detection, trained models, data frame analytics, connectors)
- Vector search compatibility flags (engine warmup, memory pressure, circuit breaker)
- Authentication incompatibility flags (LDAP, Kerberos, AD not supported on Aiven)
- BYOC (Bring Your Own Cloud) eligibility for AWS/GCP targets
- Migration notes and incompatibilities
- PDF with Aiven branding, QR code, page numbers, and professional formatting

## cluster-mock

Serves a configurable in-memory OpenSearch/Elasticsearch cluster that the discover
layer can assess — useful for testing `cluster-assess` without a live cluster. It
exposes discovery endpoints (`/`, `/_cluster/*`, `/_cat/indices`, `/_nodes`,
`/{index}/_settings`, `/{index}/_mapping`, `/_plugins/_knn/stats`, and
distribution-gated ILM/ISM, security, and ML endpoints) with self-consistent stats.

```bash
# Default 3-node cluster on :9200
cluster-mock

# Custom topology and indices, as Elasticsearch, with fault injection
cluster-mock \
  --config cluster.json \
  --distribution elasticsearch --version 8.15.0 \
  --listen :9201 \
  --avg-latency 20ms --latency-variance 10ms \
  --error-rate 0.05 --seed 42
```

Flags:

- `--config <path>` — JSON cluster config (topology + indices); default is a 3-node cluster
- `--distribution <opensearch|elasticsearch>` — override the reported distribution
- `--version <string>` — override the reported version string
- `--listen <addr>` — listen address (default `:9200`)
- `--error-rate <0..1>` — probability of injecting a 503 on each request
- `--avg-latency <dur>` / `--latency-variance <dur>` — artificial latency and jitter
- `--seed <n>` — RNG seed for deterministic latency/error injection (default 1)
- `--knn-circuit-breaker` — report the k-NN circuit breaker as triggered
- `--bulk-rejection-rate <0..1>` — fraction of bulk items rejected with a per-item 429 (HTTP 200)

## Install

```bash
make
```

Binaries are written to `bin/`.

## Test

```bash
go test ./...
```

### Using Recorded Fixtures in Tests

```go
client, _ := discover.NewClient(discover.ClientConfig{
    Host:       "http://dummy:9200",
    Auth:       discover.AuthNone,
    ReplayFile: "./fixtures/es-gke-4node.jsonl.gz",
})
```
