# Cluster Mock Binary Plan

This document outlines the plan for creating the `cluster-mock` binary, a standalone mock server designed to simulate an OpenSearch/Elasticsearch cluster for testing purposes. The goal is to provide a configurable mock implementation that can be used to exercise the `cluster-assess`, `cluster-recommend`, `cluster-simulate`, and `cluster-ingest` binaries without requiring a real cluster.

## Goals

*   **API Mocking:** Mock the OpenSearch/Elasticsearch API endpoints actually used by the other binaries in the repository (see API Inventory below).
*   **Configurable Behavior:** Provide flags to influence the mock server's behavior, allowing for realistic simulation of network conditions and error scenarios.
*   **Self-Contained:** The binary will require no external dependencies beyond the Go standard library.
*   **Easy to Use:** The binary will be easy to deploy and configure, mirroring the structure of the other `cmd/` binaries.

## Architecture

The `cluster-mock` binary will be structured similarly to the other binaries in the repository. It will consist of the following components:

*   **Entry Point (`cmd/cluster-mock/main.go`):** Parses command-line flags, initializes the mock server, and starts listening for connections.
*   **Configuration:** A struct holding the mock server configuration (topology, index set, latency/error behavior).
*   **API Handlers:** A set of HTTP handlers, each corresponding to a mocked API endpoint, that process requests and return appropriate responses.
*   **Data Generation Engine:** A component responsible for generating realistic responses (node stats, index stats, bulk item results) consistent with the configured topology.
*   **Error Handling:** A consistent mechanism for managing errors during request processing.

## API Inventory

The mock must satisfy the callers below. Distribution detection keys off `GET /` (`version.distribution`, `version.number`), so the mock should return a coherent set for whichever distribution is being simulated.

### Read-only discovery (cluster-assess)
*   `GET /` — `version.number`, `version.distribution`
*   `GET /_cluster/stats` — cluster name/uuid, `status`, `nodes.count.*`, `nodes.os.mem.*`, `nodes.jvm.mem.*`, `indices.*`
*   `GET /_cluster/settings?include_defaults=true&flat_settings=true` — `persistent`, `transient`, `defaults`
*   `GET /_nodes` — per-node `name`, `roles`, `attributes`, `os.*`, `jvm.*`, `settings.path.data`
*   `GET /_nodes/stats/fs` — per-node `fs.total.{total,free,available}_in_bytes`
*   `GET /_nodes/stats/indices,jvm,thread_pool,os` — indexing/search totals, heap, gc collectors, cpu, thread_pool rejections
*   `GET /_nodes/stats/transport` — `transport.server_open`
*   `GET /_nodes/plugins` — per-node `plugins[].{name,version}` (k-NN, security)
*   `GET /_cat/indices` (several `h=` / `s=` variants, `bytes=b`, `format=json`) — index, health, status, docs.count, store.size, pri, rep
*   `GET /_cat/indices/.monitoring-*` — monitoring index detection
*   `GET /<index>/_settings` — `number_of_shards`, `number_of_replicas`, `refresh_interval`, `codec`, `lifecycle.name`, routing allocation
*   `GET /<index>/_mapping` — `_source.enabled`, `properties` (field types incl. `knn_vector` method/dimension)
*   `GET /_index_template`, `GET /_component_template`
*   `GET /_ilm/policy` (ES), `GET /_plugins/_ism/policies` (OS)
*   `GET /_ingest/pipeline`
*   Security/auth: `GET /_xpack`, `GET /_security/_authenticate`, `GET /_plugins/_security/authinfo`, `GET /_plugins/_security/api/securityconfig`, `GET /_license`
*   Monitoring search: `POST /.monitoring-*/_search` (min/max ts + peak aggregations)
*   Deprecations: `POST /.logs-deprecation.*/_search`, `GET /_migration/deprecations`
*   ML (ES): `GET /_ml/anomaly_detectors`, `GET /_ml/trained_models`, `GET /_ml/data_frame/analytics`
*   ML (OS): `POST /_plugins/_ml/models/_search`, `POST /_plugins/_anomaly_detection/detectors/_search`, `POST /_plugins/_ml/connectors/_search`
*   Vector: `GET /_plugins/_knn/stats`, `GET /_plugins/_knn/models/_search`
*   Sampling: `POST /<index>/_search?preference=_shards:<id>`

> Note: most of these are OpenSearch-only or Elasticsearch-only. The mock should return `404`/empty for the endpoints that don't belong to the simulated distribution, matching real cluster behavior the callers already tolerate.

### Workload + ingest (cluster-simulate, cluster-ingest)
*   `GET /_cat/indices` (largest-first variant) — index, docs.count, store.size
*   `GET /<index>/_mapping`
*   `GET|POST /<index>/_search` (incl. `size=<n>` doc sampling) — `hits.total.value`, `hits.hits[]._source`
*   `POST /_bulk` — `errors`, `items[].index.{status,error}`
*   `GET /_all/_settings/index.number_of_replicas`, `PUT /_all/_settings`, `PUT /<index>/_settings`
*   `PUT /_index_template/<name>`

## Configuration Flags

*   `--listen`: Address/port to listen on.
*   `--distribution`: `opensearch` or `elasticsearch`, with a corresponding `--version`, to drive distribution-specific responses.
*   `--topology`: Path to a file (or inline spec) describing nodes, roles, and hardware so `/_nodes`, `/_nodes/stats`, and `/_cluster/stats` stay mutually consistent.
*   `--index-settings`: Path to a file with index definitions (settings + mappings) to return from `/_cat/indices`, `/<index>/_settings`, and `/<index>/_mapping`.
*   `--data-source`: A JSON file or directory used to generate `_search`/sampling responses.
*   `--simulate-errors`: Randomly introduce errors (500, 404) for mock API endpoints.
*   `--avg-latency`: Introduce an average delay (ms), with configurable variance, before responding, to simulate network latency.
*   `--seed`: Seed the random number generator so error injection, latency, and generated data are deterministic for repeatable tests.

## Implementation Phases

1.  **API Inventory and Mock Strategy:** Confirm the endpoint inventory above against the current code; decide which endpoints return generated vs. static data, and which are no-ops.
2.  **Design and Architecture:** Define the binary structure, configuration mechanism, topology/index model, and API handler routing.
3.  **Implementation:** Develop the `cluster-mock` binary, implement API handlers, the data generation engine, latency/error injection, and consistent error handling.
4.  **Testing:** Add unit tests for handlers and an integration test that runs each of the four binaries against the mock to confirm they complete successfully.
