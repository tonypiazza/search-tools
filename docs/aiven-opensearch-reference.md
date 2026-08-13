# Aiven for OpenSearch -- Comprehensive Service Documentation

> Research compiled: 2026-05-08
> Sources: Aiven official documentation, pricing pages, and MCP documentation search

---

## 1. Service Plan Tiers

Aiven for OpenSearch offers four plan tiers (note: there is no "Hobbyist" plan for OpenSearch):

| Plan | Nodes | High Availability | Backup Retention | SLA |
|------|-------|-------------------|------------------|-----|
| **Free** | 1 (single VM) | None (limited) | Single backup for DR | None |
| **Startup** | 1 (single VM) | None (limited) | Hourly: 24h; Daily: 3 days | 99.99% uptime |
| **Business** | 3 VMs | Yes (multi-AZ) | Hourly: 24h; Daily: 14 days | 99.99% uptime |
| **Premium** | 6-15 VMs | Yes (multi-AZ) | Hourly: 24h; Daily: 30 days | 99.99% uptime |

### Key Differences:
- **Free/Startup**: Single-node; if the node is lost, a replacement is created and data restored from backup (downtime occurs)
- **Business/Premium**: Multi-node with replicas (`number_of_replicas >= 1`); nodes distributed across availability zones; automatic failover with no administrator intervention required

---

## 2. Plan Sizing (CPU/RAM/Disk Combinations)

### Free Plan
- 2 CPU, 4 GB RAM, 20 GB storage
- Restricted to DigitalOcean cloud only

### Startup Plans
- 1 dedicated VM
- Range: 2-16 CPU, 4-64 GB RAM per VM
- Storage: 80 GB - 5.12 TB total cluster storage
- Starting at ~$90/month ($0.12/hour)

### Business Plans
- 3 dedicated VMs
- Range: 2-16 CPU, 4-64 GB RAM per VM
- Storage: 240 GB - 15.36 TB total cluster storage (3x single-node equivalent)
- Starting at ~$275/month ($0.38/hour)

### Premium Plans
- 6-15 dedicated VMs
- Range: 4-16 CPU, 8-64 GB RAM per VM
- Storage: 1.05 TB - 76.8 TB total cluster storage
- Starting at ~$1,140/month ($1.56/hour)

### Dynamic Disk Sizing
- Storage can be expanded up to 3x the plan's base allocation at additional cost
- Adjustable through the Aiven Console without plan switching

### Custom Plans
- Available for workloads that exceed standard plans
- Minimum $5,000 USD/month
- Contact Aiven sales for custom node counts, configurations

---

## 3. Node Architecture

### Default Architecture (Standard Plans)
By default, **every OpenSearch node performs all roles**: cluster management, data storage, and query processing. There are no separate coordinating-only nodes in standard deployments.

### Dedicated Node Roles (Limited Availability -- OpenSearch 2.19+)
A newer feature allows separation of concerns:

**Cluster Manager Nodes** (equivalent to dedicated master nodes):
- Manage cluster state and metadata
- Coordinate node membership
- Handle index creation/deletion, shard allocation
- Run on smaller instances optimized for coordination
- Do NOT store data or handle search requests
- Must be configured in odd numbers (quorum requirement)
- Automatically distributed across availability zones
- Excluded from DNS routing for client connections

**Data Nodes**:
- Store and index data
- Execute search queries and aggregations
- Run ingest pipelines
- Handle client requests and coordinate distributed requests (coordinator role)
- Provide internal DNS routing
- Run on larger instances with more storage/compute

**Important**: There are NO standalone coordinating-only nodes -- the coordinator role is bundled into each data node.

### Multi-AZ Distribution
- Business/Premium nodes are distributed evenly across availability zones
- Each node is zone-aware, ensuring primary and replica shards reside on different zones
- OpenSearch Dashboards is served on every node (no dedicated dashboard nodes)

---

## 4. Constraints and Limitations

### No Shell Access
- Cannot SSH into nodes
- Cannot access or modify YAML configuration files directly
- Cannot modify JVM options directly
- Only supported options available through Advanced Configuration in Aiven Console

### JVM Heap Allocation
- **50% of available RAM** is allocated to JVM heap
- Remaining 50% reserved for OS and in-memory data structure caching (filesystem cache)
- Example: `business-8` plan (8 GB RAM) = 4 GB JVM heap

### Shard Limits
- Default cluster-wide shard limit: **1,024 shards total**
- `cluster_max_shards_per_node` is configurable: range **100-10,000**
- Recommended guideline: **20 shards or fewer per GB of JVM heap**
  - Example: 8 GB RAM node -> 4 GB heap -> max 80 shards recommended
- Individual shard size should be **10-50 GB** (exceeding 50 GB risks recovery issues)
- Excessive shards can cause hourly snapshots to continuously create/delete backups

### Maximum Nodes Per Service
- Premium plans: up to 15 nodes in standard plans
- Custom plans available for larger clusters (contact sales)
- No explicit documented maximum beyond what is offered in plan tiers

### Plugin Availability
Only pre-approved plugins are available; **custom plugins cannot be installed**:

| Plugin | Description |
|--------|-------------|
| Anomaly Detection | Identifies unusual data patterns |
| Asynchronous Search | Long-running search queries |
| ICU Analysis | International character support |
| Index Management (ISM) | Index lifecycle policies |
| Ingest Attachment | Document attachment processing |
| Job Scheduler | Automated task scheduling |
| k-NN | Vector similarity search |
| Kuromoji | Japanese language analysis |
| Mapper Size | Document field size tracking |
| Neural Search | AI-powered semantic search |
| OpenSearch Alerting | Alert configuration |
| OpenSearch Notifications | Alert delivery |
| OpenSearch Observability | Monitoring/diagnostics |
| OpenSearch Security | RBAC, SAML, OIDC |
| OpenSearch Security Analytics | Threat detection |
| OpenSearch SQL | SQL query interface |
| Phonetic Analysis | Sound-based text matching |
| Cross-Cluster Replication | Active-passive replication |
| Dashboards Reports | Automated reporting |
| Dashboards Gantt Charts | Timeline visualization |
| Dashboards Trace Analytics | Request tracing |

### API Restrictions

**Blocked/Limited Endpoints:**
- `/_cluster/*`: GET only (limited to specific read-only endpoints)
- `/_tasks`: GET only; cannot cancel tasks
- `/_nodes`: GET only
- `/_snapshot`: No direct access (Aiven-managed)
- `/_cat/repositories`: No access

**Allowed Cluster Endpoints (read-only):**
- `/_cluster/allocation/explain/`
- `/_cluster/health/`
- `/_cluster/pending_tasks/`
- `/_cluster/stats/`
- `/_cluster/state/`
- `/_cluster/settings/`

**ACL Limitations:**
- ACL rules can only be defined using index patterns
- Index-level access control only
- Cannot create custom permission sets
- Rules for top-level APIs like `_bulk` or `_search` are not enforced at ACL level

### Connection Requirements
- HTTPS only (no HTTP)
- User authentication always required

---

## 5. ISM (Index State Management)

ISM is available via the `opensearch-index-management` plugin (included across OpenSearch 1, 2, and 3).

### Configurable ISM Parameters:

| Parameter | Description |
|-----------|-------------|
| `ism_enabled` | Enable/disable ISM |
| `ism_history_enabled` | Enable/disable audit history indexing |
| `ism_history_max_age` | Max age (hours) before rolling over audit history index |
| `ism_history_max_docs` | Max documents before rolling over audit history index |
| `ism_history_rollover_check_period` | Time between rollover checks (hours) |
| `ism_history_rollover_retention_period` | How long audit history indices are kept (days) |

### Key Points:
- Users create their own ISM policies through the OpenSearch API or Dashboards
- No pre-configured policies are applied by Aiven by default (users define their own)
- ISM can automate index rollover, deletion, forced merges, snapshots, etc.
- ISM policies are managed entirely through the OpenSearch API (not Aiven Console)

---

## 6. Security

### Always-On Security
The **security plugin is always present** in every Aiven for OpenSearch service. Basic authentication is always required.

### Two Access Control Models:

**1. Aiven ACLs (Default/Simple)**
- Managed through Aiven Console, API, CLI, Terraform, or K8s Operator
- Index-pattern-based rules only
- Simpler to manage but less granular

**2. OpenSearch Security Management (Advanced)**
- Enables full OpenSearch Security plugin features
- Once enabled, **cannot be disabled**
- After enabling, access controls managed exclusively through OpenSearch Security Dashboard/API (not Aiven Console)

### OpenSearch Security Features (when enabled):
- Role-Based Access Control (RBAC)
- SAML integration (external IdPs like Okta, Azure AD)
- OpenID Connect (OIDC) authentication
- Document-level security
- Field-level security
- User and role mapping
- Field masking
- Multi-tenancy
- Audit logging

### Reserved System Users (cannot be deleted/modified):
- `avnadmin`
- `metrics_user_datadog`
- `osd_internal_user`
- `replication_user`
- `os-sec-admin`

---

## 7. Backup and Restore

### Automated Snapshots

| Plan | Hourly Backups | Daily Backups |
|------|---------------|---------------|
| Free | Single backup for DR | -- |
| Startup | 24-hour retention | 3-day retention |
| Business | 24-hour retention | 14-day retention |
| Premium | 24-hour retention | 30-day retention |

### Key Details:
- Backups are fully automated and Aiven-managed
- Frequency and retention are fixed per plan (not configurable)
- Restore supports: daily backups OR hourly backups from the previous 24 hours
- No direct `/_snapshot` API access to Aiven-managed repositories (prefixed `aiven_repo`)
- Cannot create/delete snapshots in Aiven-managed repositories
- Excessive shard counts can impact backup performance (continuous snapshot cycling)

### Restore Process:
- Performed through Aiven Console or API
- Can restore to the same service or fork to a new service
- Point-in-time restore based on available snapshots

---

## 8. Cross-Cluster Replication (CCR)

### Availability
- **Limited availability** (may require contacting Aiven)
- **Not available** on Free or Startup plans
- Requires **Business or Premium** plan

### How It Works:
- **Active-passive model**: follower service pulls all data from leader
- Replicates: all indexes, mappings, metadata, index creation/deletion, new data
- Follower clusters can be in **different regions and different cloud providers**

### Setup Requirements:
- Follower must use the **same service plan** as the leader at creation time (can change later)
- Created via Aiven Console or API with `opensearch_cross_cluster_replication` integration type

### Limitations:
- Maintenance and major version upgrades must be performed manually on both leader and follower
- Replication pauses during node recycle events
- To delete the CCR integration, you must delete the follower cluster service
- Cannot promote follower to leader (must create new standalone service)

### Supported Versions:
- OpenSearch 1.3.x, 2.17.x, 2.19.x, 3.3.x

---

## 9. OpenSearch Dashboards

### Included -- Not a Separate Service
- OpenSearch Dashboards is **automatically included** with every Aiven for OpenSearch service
- No separate billing or service creation required
- Accessible via browser using the service URI from the Overview page

### Configuration Options:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `enabled` | true | Enable/disable Dashboards |
| `max_old_space_size` | 128 MiB | Max memory for Dashboards Node.js process |
| `opensearch_request_timeout` | 30000 ms | Timeout for Dashboards-to-OpenSearch requests (5000-120000 ms) |
| `multiple_data_source_enabled` | true | Enable multiple data sources |
| `session_keepalive` | true | Reset session TTL on activity |
| `session_ttl` | 1h | Session time-to-live |

### Notes:
- Dashboards remains available even during maintenance updates (versions 1.3.13+ and 2.10+)
- Public access can be configured independently for Dashboards vs. OpenSearch API
- Dashboards is served on every node (no dedicated dashboard nodes)

---

## 10. Available OpenSearch Versions

| Version | Status | EOL Date | After EOL |
|---------|--------|----------|-----------|
| **1.3.x** | Available | 2026-07-26 | Auto-upgrade to 2.19 |
| **2.17.x** | Available | 2026-07-26 | Auto-upgrade to 2.19 |
| **2.19.x** | Current/Recommended | Not set | -- |
| **3.3.x** | Latest | Not set | -- |

### Upgrade Paths:
- 1.3 -> 2.19 -> 3.3
- 2.17 -> 2.19 -> 3.3
- Upgrading from 1.x to 3.x requires reindexing (index version cannot be more than one major version lower)

---

## 11. Cloud and Region Availability

### Supported Cloud Providers:
| Provider | Regions Available |
|----------|-------------------|
| **Amazon Web Services (AWS)** | 27+ regions globally |
| **Google Cloud (GCP)** | 35+ regions globally |
| **Microsoft Azure** | 40+ regions globally |
| **DigitalOcean** | 9 regions |
| **UpCloud** | 14 regions |

### Geographic Coverage:
- North America, South America, Europe, Africa, Asia-Pacific, Australia, Middle East

### Restrictions:
- Free plan: DigitalOcean only
- Paid plans: All cloud providers available
- Not all plans may be available in all regions (check via `avn cloud list` or API)
- BYOC (Bring Your Own Cloud) option also available

---

## 12. Pricing Model

### Billing Structure:
- **Hourly billing** (charged per hour of usage)
- **Per-node pricing** (price is per VM, multiplied by node count in plan)
- No upfront commitments required (pay-as-you-go)

### Factors Affecting Price:
1. **Plan tier** (Startup < Business < Premium)
2. **Plan size** (CPU/RAM/disk combination within a tier)
3. **Cloud provider** (AWS, GCP, Azure, DO, UpCloud)
4. **Region** (prices vary by geographic region)
5. **Dynamic disk sizing** (additional storage beyond base allocation)
6. **Number of nodes** (Premium plans with more nodes cost more)

### Approximate Starting Prices:
| Plan | Starting Monthly | Starting Hourly |
|------|-----------------|-----------------|
| Free | $0 | $0 |
| Startup | ~$90 | ~$0.12 |
| Business | ~$275 | ~$0.38 |
| Premium | ~$1,140 | ~$1.56 |

### Custom Plans:
- Starting at $5,000/month
- Available for workloads exceeding standard plan configurations

---

## 13. Service Integrations

### Log Integration (OpenSearch as sink)
- Receive logs from other Aiven services (Kafka, PostgreSQL, Caching, Grafana, etc.)
- Centralized log analysis and search

### Prometheus Metrics
- Export OpenSearch cluster metrics to Prometheus
- Covers cluster health, replication status, performance metrics
- OpenSearch-specific metrics available

### Datadog Integration
- Send OpenSearch metrics to Datadog
- Configurable options:
  - `cluster_stats_enabled` -- Cluster monitoring
  - `index_stats_enabled` -- Index monitoring
  - `pending_task_stats_enabled` -- Pending task monitoring
  - `pshard_stats_enabled` -- Primary shard monitoring
- Log shipping to Datadog via RSyslog integration

### Kafka Connect
- OpenSearch Sink Connector available through Aiven for Apache Kafka Connect
- Stream data from Kafka topics directly into OpenSearch indices

### Other Integrations:
- RSyslog (log forwarding)
- Grafana (visualization/dashboards using OpenSearch as data source)
- Service integration framework supports connecting multiple Aiven services

---

## Key Considerations for Migration from Elasticsearch

When recommending the right Aiven OpenSearch plan for an existing Elasticsearch workload:

1. **Memory/Heap**: Aiven allocates 50% of RAM to JVM heap (same as ES best practice). Match your current heap allocation to pick the right plan size.

2. **Shard Planning**: Follow the 20 shards/GB heap guideline. Count current shards and ensure the target plan can accommodate them.

3. **Node Count**: Business (3 nodes) vs Premium (6-15 nodes). If the current ES cluster has >3 data nodes, Premium or custom plans are needed.

4. **Storage**: Account for replication. Business plans store data across 3 nodes with replicas; effective usable storage is roughly total/2 (with 1 replica).

5. **No Dedicated Coordinating Nodes**: Standard Aiven plans do not offer standalone coordinating nodes. If the current ES cluster relies on them for heavy aggregation workloads, test whether data nodes handle the combined load.

6. **Plugin Compatibility**: Verify all currently-used ES plugins have OpenSearch equivalents in Aiven's supported list.

7. **API Compatibility**: Note blocked APIs (especially `/_snapshot`, task cancellation). Automation scripts may need adjustment.

8. **Version Path**: If migrating from ES 7.x, OpenSearch 2.x provides the most compatible migration path (based on ES 7.10 fork).
