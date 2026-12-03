# cluster-convert: ILM to ISM Conversion Design

## Motivation

`cluster-recommend` tells customers how many of their Elasticsearch ILM policies
need converting to OpenSearch ISM, but gives them nothing to act on. The PDF linked
to `https://aiven.io/docs/products/opensearch/howto/migrate-ilm-to-ism`, which
returns 404, and Aiven has no ILM-to-ISM guide (no ILM, ISM, or lifecycle page in
`https://aiven.io/docs/llms.txt`). The closest page, `migrate-ism-policies`, covers
reattaching existing ISM policies after an OpenSearch snapshot restore.

The profile cannot drive a conversion: `cluster-assess` keeps only phase `min_age`
and action names (`internal/discover/templates.go`), drops every action parameter,
and anonymizes policy names. A converter must read the source cluster directly.

Upstream, `opensearch-project/opensearch-migrations#1088` requests the same
conversion; it has been open since 2024-10-22 with no comments or linked PRs.

## Scope

- New binary `cluster-convert`, in the `cluster-*` family, with two subcommands:
  `ilm-to-ism` (read source, write bundle) and `apply` (push bundle to a target).
- Converting and applying are always separate steps. The bundle on disk is the
  review point between them; chaining is `cluster-convert ilm-to-ism ... &&
  cluster-convert apply ...`.
- The customer runs both steps. Output uses real (not anonymized) names and stays
  with the customer.
- `apply` targets any OpenSearch 1.0+ cluster through the standard ISM API
  (`_plugins/_ism`). Nothing Aiven-specific.
- Authentication: the existing client modes only (basic, apikey, cert, none). AWS
  SigV4 for IAM-only Amazon OpenSearch Service is out of scope for v1.
- Index templates are reported on, never modified.
- The bundle format is generic so later converters (index templates, ingest
  pipelines, SLM, ...) can add features to it. Only `ilm-to-ism` is built now.

## Commands

```bash
# 1. Read the source Elasticsearch, write the bundle
cluster-convert ilm-to-ism --host https://es.example.com:9200 --auth basic --user ro --pass ...

# 2. Apply a bundle to an OpenSearch target
cluster-convert apply --host https://os.example.com:9200 --auth basic --user admin --pass ... \
  [--bundle DIR] [--dry-run] [--overwrite]
```

Connection flags match `cluster-assess`: `--host`, `--auth basic|apikey|cert|none`,
`--user`, `--pass`, `--apikey`, `--cert`, `--key`, `--ca`. Each command talks to one
cluster only.

### `ilm-to-ism`

- Reads the source only (`GET _ilm/policy`, index settings, index templates). Never
  writes to the source.
- `--bundle DIR` defaults to `./convert-bundle-YYYYMMDDHHMMSS` (local time). If
  `DIR` is an existing bundle, the `ilm-to-ism/` feature folder is added to it;
  the command refuses if that folder already exists. It never overwrites.
- `--include-builtin` also converts Elastic built-in policies that no user index
  uses. By default these are skipped and listed as skipped. Built-in detection is
  `isBuiltInILMPolicy` in `internal/discover/templates.go` (`_meta.managed`, dot
  prefix, `@lifecycle` suffix, known 7.x names).
- `--record FILE` / `--replay FILE` as in `cluster-assess`.
- Exit codes: `0` everything converted to `ready/`; `2` bundle written but some
  policies are in `needs-review/`; `1` error.

### `apply`

- Writes to the target only; never contacts the source.
- `--bundle DIR` defaults to the newest `convert-bundle-*` directory in the current
  directory (timestamp names sort correctly by name). The chosen bundle is printed
  first. No bundle found is an error.
- Runs for real by default; `--dry-run` changes nothing. Both operations are safe to
  repeat (see "Apply flow").
- Exit codes: `0` all done; `2` finished with conflicts, item failures, or indices
  missing on the target; `1` error.

## Bundle format

```
convert-bundle-20261130152048/
├── README.md                  # customer-facing: counts, what to review, the next command
├── plan.json                  # machine-readable plan, one section per feature
├── apply-20261201093000.json  # one log per apply run (written by apply)
└── ilm-to-ism/
    ├── ready/                 # valid ISM policies; apply reads only these
    │   └── <policy_id>.json
    ├── needs-review/          # held back; edit, then move to ready/ to sign off
    │   ├── <policy_id>.json
    │   └── <policy_id>.md     # each unconverted action and why
    └── template-changes.md
```

- Feature folders are named after the subcommand that wrote them.
- `ready/<policy_id>.json` is exactly the body for
  `PUT _plugins/_ism/policies/<policy_id>`:
  `{"policy": {"description", "default_state", "states", "ism_template"}}`.
  `policy_id` is the ILM policy name. A customer can apply these with `curl` alone.
- `plan.json`:
  ```json
  {
    "format_version": 1,
    "tool_version": "...",
    "created_at": "...",
    "source": {"cluster_name": "...", "distribution": "elasticsearch", "version": "7.17.24"},
    "features": [
      {
        "kind": "ilm-to-ism",
        "policies": [{"id": "...", "status": "ready|needs-review|skipped-builtin", "file": "..."}],
        "index_assignments": [{"index": "...", "policy_id": "..."}]
      }
    ]
  }
  ```
  `index_assignments` comes from each source index's `index.lifecycle.name`.
  `apply` takes the policy set from the files in `ready/`, not from `plan.json`, so
  editing or moving a policy file is enough.
- `template-changes.md`: for each source index template that sets
  `index.lifecycle.name`, the settings to remove (`index.lifecycle.*`) and to add
  (`plugins.index_state_management.rollover_alias` where the policy rolls over).
  It also lists source indices whose names break ISM's rollover naming rule
  `^.*-\d+$`.
- `README.md`: counts per status, the policies needing review, skipped built-ins,
  the dropped implicit `migrate` actions, and the exact `apply` command to run next.

## Conversion rules

Verified against the Elasticsearch 7.17 ILM docs and the OpenSearch ISM docs
(`docs.opensearch.org/latest/im-plugin/ism/policies/` and `.../policies-operations/`).

### Structure

- Each ILM phase becomes an ISM state, in ILM order hot → warm → cold → frozen →
  delete. Phases with no actions are skipped. `default_state` is the first state.
  The last state has no transitions.
- **Timing.** ILM measures a phase's `min_age` from rollover once the index has
  rolled over, otherwise from creation (ILM rollover docs: a delete phase with
  `min_age: 1d` "deletes the index one day after it rolls over"). ISM has both
  `min_rollover_age` and `min_index_age`. If the policy has a rollover action,
  transitions after the rollover state use `min_rollover_age`; otherwise they use
  `min_index_age`. Using `min_index_age` everywhere would keep every index longer
  than intended by the length of its hot period.
- `ism_template.index_patterns` comes from the source index templates whose
  settings reference the policy; `ism_template.priority` takes the template's
  priority. A policy referenced by no template gets no `ism_template`.

### Actions

| ILM | ISM | Status |
|---|---|---|
| `rollover` max_age / max_size / max_primary_shard_size / max_docs | `rollover` min_index_age / min_size / min_primary_shard_size / min_doc_count | ready. Conditions OR'd on both sides. ES 8 `min_*` gating conditions → needs-review |
| `forcemerge` max_num_segments | `force_merge` max_num_segments | ready. `index_codec` → needs-review |
| `shrink` number_of_shards / max_primary_shard_size | `shrink` num_new_shards / max_shard_size | ready |
| `readonly` | `read_only` | ready |
| `set_priority` priority | `index_priority` priority | ready |
| `allocate` number_of_replicas / require / include / exclude | `replica_count` + `allocation` | ready |
| `delete` | `delete` | ready |
| `migrate` with no options (including the one ILM injects into warm/cold) | dropped, noted in README | ready |
| `migrate` with explicit options | needs-review | target needs explicit node attributes |
| `wait_for_snapshot` | needs-review | ILM waits for an SLM policy run; ISM `snapshot` takes its own snapshot, which changes the meaning |
| `searchable_snapshot`, `freeze`, frozen phase, `downsample`, `unfollow` | needs-review | no equivalent with the same meaning |
| any unrecognized action | needs-review | |

A needs-review policy is still converted as far as possible into
`needs-review/<id>.json`, with every unconverted action explained in the `.md`.

### Shared mapping table

`internal/recommend/ilm-ism-mapping.json` moves to `internal/convert/ilmism/` and
both `cluster-recommend` and `cluster-convert` read it, so the PDF's counts and the
converter cannot disagree. Its `wait_for_snapshot` entry is corrected from
"supported" to needs-review (`manual`).

## Apply flow

1. **Load the bundle.** Read `plan.json` and each feature's `ready/` files. Any
   unparseable file or unknown `kind` stops the run before the target is contacted.
   Features are applied in a fixed dependency order defined in the tool (only
   `ilm-to-ism` today).
2. **Check the target.** `GET /` must report OpenSearch 1.0 or later; otherwise stop.
3. **Create policies**, one at a time. `GET _plugins/_ism/policies/<id>`, then:
   - absent → create
   - present and equal → skip as unchanged. Equality is judged after removing
     server-added fields (`retry` defaults, `last_updated_time`, `schema_version`).
   - present and different → report a conflict, leave it alone. `--overwrite`
     updates it with the existing `if_seq_no` / `if_primary_term`.
4. **Attach existing indices.** For each `index_assignments` entry whose policy now
   exists on the target, `GET _plugins/_ism/explain/<index>`:
   - index missing → report "not on target yet" (normal before data migration)
   - unmanaged → `POST _plugins/_ism/add/<index>` `{"policy_id": ...}`, always by
     exact index name, never a wildcard (the ISM docs warn wildcards can catch system
     indices such as `.opendistro-security`)
   - managed by this policy → skip
   - managed by another policy → report, never change
5. **Record.** Print a summary and write `apply-<timestamp>.json` into the bundle
   listing every create, skip, conflict, attach, failure and missing index.

`--dry-run` performs steps 1, 2 and the read-only checks of steps 3 and 4, and
prints what would change. Where the target supports the ISM Simulate policy API,
each policy is also validated server-side.

## Error handling

- `ilm-to-ism` writes to a temporary directory and renames it to the bundle name
  only on success, so a failed read never leaves a partial bundle. When adding to an
  existing bundle, the feature folder is written to a temporary name and renamed.
- A policy the rules cannot interpret goes to `needs-review/` with the reason; it
  never aborts the run.
- `apply` continues past single-item failures (recorded, exit `2`), and stops on
  connection or auth failure (exit `1`). The apply log shows what was done before
  the stop; re-running is safe.

## Code layout

| Path | Purpose |
|---|---|
| `cmd/cluster-convert/main.go` | cobra root, `ilm-to-ism` and `apply` subcommands, connection flags |
| `internal/convert/bundle/` | generic bundle: create, load, `plan.json`, feature-kind registry and apply order. No ILM knowledge |
| `internal/convert/ilmism/` | source policy reading, conversion rules, mapping table, apply handler for `kind: ilm-to-ism` |
| `internal/discover/` | reused client, auth, record/replay. `isBuiltInILMPolicy` is exported. New function returns full ILM policy bodies; profile collection is unchanged |
| `internal/recommend/` | reads the mapping table from `ilmism` |

## Testing

1. Rule tests: one table-driven test per action mapping; explicit tests of the
   timing rule (`min_rollover_age` with rollover, `min_index_age` without); one test
   per needs-review trigger.
2. Golden files: ILM policy JSON in, expected ISM JSON out, for realistic shapes
   (Elastic's hot/warm/cold/delete defaults, rollover-only, rollover + delete).
3. Replay fixtures recorded from ES 7.17 and 8.x clusters with custom policies. The
   existing `fixtures/es-gke-4node.jsonl.gz` has only built-in policies.
4. `apply` logic against an `httptest` fake target: absent, equal, conflict,
   `--overwrite`, missing index, unmanaged, managed by this policy, managed by
   another policy, item failure, connection failure.
5. End-to-end against real OpenSearch in Docker (latest 2.x and 1.3): every golden
   output must be accepted by `PUT`, plus the open questions below.

## Open questions (resolved by the end-to-end test)

- Whether ISM rollover on data-stream backing indices needs a rollover alias.
- Which OpenSearch version introduced rollover `any_of`, which ES 8 `min_*` gating
  conditions would map to.
- Attaching policies to old indices:
  - a snapshot-restored index already past its delete age would be deleted by ISM
    within minutes (matching the source's intent, but surprising)
  - reindexed indices get new creation dates, extending retention
  - how ISM treats indices that already rolled over on the source

  Depending on results, `--dry-run` lists indices that would move straight to
  delete, and `apply` gains `--skip-expired`.
- What ISM returns when creating a policy that already exists (the docs only cover
  updates needing `if_seq_no`). The apply flow checks existence first, so this does
  not affect correctness.
