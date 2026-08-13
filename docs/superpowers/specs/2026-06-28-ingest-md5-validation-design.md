# Checksum Validation for Remote Ingest — Design

## Motivation

When `cluster-ingest` downloads source files from a remote host (e.g. GH Archive
in `--url-pattern` / stream mode), downloads occasionally arrive corrupt. Those
corrupt files get ingested before anyone notices. Validating each downloaded
file against a published checksum would prevent corrupt data from reaching the
cluster.

## Checksum source (verified against GH Archive)

GH Archive is served from Google Cloud Storage. Checksums are **not** sibling
`.md5` files (`<url>.md5` returns 404). Instead, GCS returns them as a
**response header** on the object itself, present on both `HEAD` and `GET`:

```
$ curl -sI https://data.gharchive.org/2024-01-01-15.json.gz
x-goog-hash: crc32c=+eA3qw==
x-goog-hash: md5=t/Pfcq4SBbvd9UQHayKGOA==
```

Notes:
- The header appears **once per algorithm** (Go's `http.Header` collapses them
  into a `[]string` under key `X-Goog-Hash`). Some servers also send a single
  comma-joined value (`crc32c=...,md5=...`); handle both.
- Each value is `<algo>=<base64>`, where `<base64>` is the standard-base64
  encoding of the **raw digest bytes** (16 bytes for md5, 4 for crc32c) — NOT
  hex. The base64 may contain `=` padding, so split each entry on the **first**
  `=` only.
- `crc32c` uses the **Castagnoli** polynomial (GCS standard).
- Both `crc32c` and `md5` are present on GH Archive's (non-composite) objects.
  In general GCS guarantees `crc32c` on all objects; `md5` is absent on
  composite objects. The mock and tests cover the "hash absent" path anyway.

## Scope

- **Remote/stream mode only** (`--url-pattern`). Local-file mode
  (`--source-pattern`) is out of scope: a local file has already survived its
  download and has no `x-goog-hash` header. A future change could add
  filesystem-sidecar validation separately.
- Algorithms: `md5` and `crc32c` (both exposed by GH Archive). The flag is
  value-typed so more could be added later.

## Behavior

Validation **always runs** in stream mode (best-effort by default). The
`--require-validation` flag escalates from lenient (warn/skip) to strict
(abort) and selects the algorithm to *require*.

### Flag

- `--require-validation` (string, default `""`). Accepted values: `md5`,
  `crc32c`. Any other non-empty value is a startup error.
- Invoked space-separated to match the project's flag style, e.g.
  `--require-validation md5` (cobra also accepts `=`; docs/tests use the space
  form for consistency with `--auth basic`).
- If set while in **local** mode (`--source-pattern`, no `--url-pattern`), the
  CLI errors at startup:
  `--require-validation only applies to --url-pattern (remote) ingestion`.

### Default (no flag) — best-effort md5

Each source file is validated against the **md5** digest found in its own `GET`
response's `x-goog-hash` header:
- header present, match → ingest.
- header present, mismatch → **warn and skip** the file (its docs count as
  skipped); continue to the next URL.
- md5 absent from the header → **warn and ingest** unvalidated.

No separate up-front pass in lenient mode; validation is inline on the GET.

### Strict (`--require-validation md5` or `crc32c`) — two phases

1. **Phase 1 — HEAD all URLs first.** Before downloading any source body,
   `HEAD` every URL and extract the required algorithm's base64 digest from
   `x-goog-hash`. Fetched concurrently (bounded by `--workers`; HEAD bodies are
   empty). If **any** URL lacks the required hash (missing header, non-200 HEAD,
   or that algo absent), **abort before downloading any source body**, listing a
   sample of the offending URLs. This preserves the "know before downloading
   gigabytes" guarantee.
2. **Phase 2 — GET, verify, then ingest.** Downloads remain **sequential** (one
   file at a time). For each file, compute the required algorithm's digest
   **while streaming** (a `hash.Hash` tees off `resp.Body` before gzip
   decompression — what `x-goog-hash` digests), but **buffer that file's parsed
   bulk batches** instead of sending them as produced. Read the expected digest
   from **this GET's own** `x-goog-hash` (most accurate — it describes the exact
   bytes received). After EOF:
   - match → flush the buffered batches into the existing `batchCh` for the
     parallel sender workers.
   - mismatch → discard the buffered batches (never sent) and **abort the run**
     with a clear message (url, expected, actual).
   - required hash absent from the GET response (should not happen since Phase 1
     confirmed it on HEAD, but handle defensively) → **abort** (strict).

   Because downloads are sequential, **at most one file's batches are buffered at
   a time** — bounded, independent of date range. A GH Archive hourly file
   decompresses to at most a few hundred MB of JSON; that is the memory ceiling
   and is acceptable for the guarantee.

### Guarantee (strict)

No document from a missing-checksum or corrupt file is ever sent to the cluster:
missing hashes abort in Phase 1 before any body download; mismatches discard the
buffer before any send in Phase 2.

## Architecture / components

All changes in `internal/ingest/stream.go` and CLI wiring in
`cmd/cluster-ingest/main.go`. No changes to `ingest.go` (local mode) or
`sendBulk`.

- **`StreamConfig`** gains `RequireValidation string` (`""` = lenient md5,
  `"md5"`/`"crc32c"` = strict with that algo).
- **`parseGoogHashes(values []string) map[string]string`** — parse the
  `X-Goog-Hash` header values (each possibly comma-joined) into
  `{algo: base64digest}`. Splits entries on `,`, each on the first `=`.
- **`newHasher(algo string) (hash.Hash, error)`** — `md5.New()` for `"md5"`,
  `crc32.New(crc32.MakeTable(crc32.Castagnoli))` for `"crc32c"`. Both implement
  `hash.Hash`; the digest is compared as `base64.StdEncoding.EncodeToString(sum)`.
- **`fetchHeadHashes(ctx, httpClient, urls, workers, algo) (present map[string]string, missing []string)`**
  — Phase-1 HEAD fan-out. `present[url] = base64digest`; `missing` lists URLs
  whose HEAD lacked the algo.
- **`processURL(...)` → `fileResult{batches []bulkBatch; docCount, skipped int; hashes map[string]string}`**
  — buffers batches; tees `resp.Body` through the algo's hasher; also records
  the GET response's parsed `x-goog-hash` map so the caller can read the
  expected digest. (In lenient mode the algo is always md5.)
- **`RunStream`** orchestrates: pick algo (`md5` default, or the strict value);
  if strict, run Phase 1 HEAD and abort on any missing; then the sequential
  Phase 2 loop with verify/flush/discard/abort.

### Why hash raw bytes, and why read the GET's own header

The `x-goog-hash` digest covers the **stored object bytes** = the compressed
`.json.gz`. So the hasher tees `resp.Body` BEFORE the gzip reader. The expected
value is read from the GET response (Phase 2) because it describes exactly the
bytes that response delivered; the Phase-1 HEAD is only for the strict
early-abort decision.

## Error handling

- Strict, Phase 1, any missing required hash → return error:
  `aborting: N source file(s) missing <algo> checksum in x-goog-hash (e.g. <url>, ...); `
  `remove --require-validation to ingest without strict validation`. No body
  download occurs.
- Strict, Phase 2, mismatch → return error:
  `aborting: <algo> checksum mismatch for <url> (expected <b64>, got <b64>)`.
  Buffered batches discarded; senders stopped; run stops.
- Lenient, md5 absent → `Warning: no md5 in x-goog-hash for <url>, ingesting unvalidated`.
- Lenient, mismatch → `Warning: md5 mismatch for <url> (expected/got), skipping file`;
  docs counted as skipped.
- HEAD transport error / non-200 in strict mode → treated as "missing" (aborts).

## Stats / reporting

- A mismatched, skipped file in lenient mode adds its parsed doc count to the
  existing `Stats.DocsSkipped`. No new `Stats` fields for the first cut.
- Phase-1 strict abort and lenient warnings go to stderr (consistent with
  existing per-URL warnings).

## Testing

Using `net/http/httptest` (matches repo style). A mock GCS-like server serves
gzipped NDJSON bodies and sets `x-goog-hash` per file, with knobs to omit or
corrupt the md5/crc32c for a given file; HEAD and GET both honor the knobs. A
mock `_bulk` endpoint records received doc ids to assert the guarantee.

1. **`parseGoogHashes`**: multi-value form (`["crc32c=..","md5=.."]`),
   comma-joined single value, base64 with `=` padding (split on first `=`),
   missing algo, junk.
2. **`newHasher`**: md5 and crc32c produce digests whose base64 matches a
   known-good value computed independently; unknown algo errors.
3. **`fetchHeadHashes`**: some HEADs carry the algo, some don't → correct
   `present` map + `missing` list; race-clean under `-race`.
4. **`processURL`**: buffers batches, computes the algo digest over the raw
   gzip bytes (assert it equals the body's known base64 md5), records the GET's
   `x-goog-hash`, filters excluded docs.
5. **Strict, missing (md5 and crc32c variants)**: HEAD lacks the hash → abort,
   and the mock `_bulk` endpoint received **zero** docs (assert count 0).
6. **Strict, mismatch**: corrupted file → abort; corrupt file's docs never
   reached `_bulk`.
7. **Strict, all valid**: every file validates → normal ingest, all docs
   indexed; covered for both `md5` and `crc32c`.
8. **Lenient, missing md5**: warn + still ingested.
9. **Lenient, mismatch**: corrupt file skipped, a later valid file still
   ingested.
10. **CLI**: `--require-validation md5` with `--source-pattern` → startup error;
    `--require-validation foo` → startup error; `crc32c` accepted in stream mode.

## Out of scope (YAGNI)

- Local-file checksum validation.
- Algorithms beyond md5/crc32c (flag is value-typed for future additions).
- Persisting/caching checksums; parallelizing source-file downloads (unchanged:
  sequential).
