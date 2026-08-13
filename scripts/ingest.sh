#!/bin/bash
# Run cluster-ingest as a one-shot in-cluster Job against the ES source cluster.
#
# Runs INSIDE the cluster (not from your laptop) so it reaches the ES service over
# service DNS and validates TLS against the ECK CA -- works whether or not the
# cluster's external endpoint is private (PSC).
#
# The plumbing (image, host, auth, CA mount, ingest config) is baked in; everything
# you pass on the command line is forwarded straight to cluster-ingest.
#
# Usage (--config is required; use --flag=value form):
#   scripts/ingest.sh --config=configs/github-archive.json \
#     --url-pattern='https://data.gharchive.org/{date}-{hour}.json.gz' \
#     --start=2024-01-01 --end=2024-01-07 --workers=8 --batch-size=5000
#
# cluster-ingest requires a data source: --url-pattern (stream from URLs) OR
# --source-pattern (local files). Neither is baked in -- pass one explicitly.
# Note: --flag value (space) also works, but --flag=value renders cleaner in the Job manifest.
#
# When --url-pattern is used, this wrapper auto-adds --require-validation crc32c so a
# transient download failure aborts the run instead of silently skipping a file. Pass
# --require-validation explicitly (md5/crc32c) to override, including to opt back out.
#
# --config points to a LOCAL ingest config file (relative to the repo root). The wrapper
# consumes it, pushes it into the cluster as the `ingest-config` ConfigMap on every run
# (so it always reflects the file), and mounts it at the container's own --config path.
# All OTHER flags are forwarded straight to cluster-ingest.
#
# Prereqs (must already exist in the target namespace -- ECK auto-creates both):
#   - secret  es-source-es-elastic-user       (key: elastic)
#   - secret  es-source-es-http-certs-public   (key: ca.crt)
#
# Env overrides:
#   NAMESPACE      (default: default)
#   IMAGE          (default: us-central1-docker.pkg.dev/aiven-sa-demo/search-tools/cluster-ingest:latest)
#   HOST           (default: https://es-source-es-http:9200)
#   FOLLOW         (default: 1) -- stream logs after the Job starts

set -euo pipefail

NAMESPACE="${NAMESPACE:-default}"
IMAGE="${IMAGE:-us-central1-docker.pkg.dev/aiven-sa-demo/search-tools/cluster-ingest:latest}"
HOST="${HOST:-https://es-source-es-http:9200}"
FOLLOW="${FOLLOW:-1}"

usage() {
  echo "Usage: $0 --config=<local-config> <cluster-ingest flags...>"
  echo "Example: $0 --config=configs/github-archive.json --start=2024-01-01 --end=2024-01-07 --workers=8"
  echo ""
  echo "--config is a LOCAL file (relative to repo root); the wrapper mounts it into the cluster."
  echo "All other flags forward to cluster-ingest (use --flag=value form). Baked in: --host, --auth, --user, --pass, --ca."
}

# Parse args: intercept --config (the LOCAL file) and forward everything else to cluster-ingest.
SOURCE_CONFIG=""
passthrough=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --config) SOURCE_CONFIG="$2"; shift 2 ;;
    --config=*) SOURCE_CONFIG="${1#--config=}"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) passthrough+=("$1"); shift ;;
  esac
done

if [[ -z "${SOURCE_CONFIG}" ]]; then
  echo "Error: --config <local ingest config file> is required."
  echo ""
  usage
  exit 1
fi
if [[ ${#passthrough[@]} -eq 0 ]]; then
  echo "Error: no cluster-ingest flags given (e.g. --start/--end)."
  echo ""
  usage
  exit 1
fi

# Remote (--url-pattern) ingestion streams files off the network, where a single
# transient download error otherwise counts as a silent `skipped` and leaves a gap
# in the loaded data. Default to strict checksum validation (crc32c, the hash GCS
# serves natively) so such a failure ABORTS the run instead of being missed. Only
# auto-added when the caller hasn't already specified --require-validation, so an
# explicit choice (md5, or intentionally omitting it) is never overridden.
has_url_pattern=0
has_require_validation=0
for a in "${passthrough[@]}"; do
  case "$a" in
    --url-pattern|--url-pattern=*)               has_url_pattern=1 ;;
    --require-validation|--require-validation=*) has_require_validation=1 ;;
  esac
done
if [[ "${has_url_pattern}" -eq 1 && "${has_require_validation}" -eq 0 ]]; then
  passthrough+=(--require-validation crc32c)
  echo "Note: --url-pattern detected; adding --require-validation crc32c (override by passing --require-validation explicitly)."
fi

# Resolve the config relative to the repo root (this script lives in scripts/).
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
case "${SOURCE_CONFIG}" in
  /*) CONFIG_PATH="${SOURCE_CONFIG}" ;;
  *)  CONFIG_PATH="${REPO_ROOT}/${SOURCE_CONFIG}" ;;
esac
if [[ ! -f "${CONFIG_PATH}" ]]; then
  echo "Error: ingest config not found: ${CONFIG_PATH}"
  exit 1
fi

# Render the passthrough args as YAML list items, indented to sit under `args:` (8 spaces).
user_args=""
for a in "${passthrough[@]}"; do
  user_args+="        - ${a}"$'\n'
done

echo "Launching cluster-ingest Job"
echo "  Namespace: ${NAMESPACE}"
echo "  Image:     ${IMAGE}"
echo "  Host:      ${HOST}"
echo "  Config:    ${SOURCE_CONFIG}"
echo "  Extra args: ${passthrough[*]}"
echo ""

# Push the ingest config into the cluster as the `ingest-config` ConfigMap (idempotent;
# re-created each run so it always reflects the local file).
kubectl create configmap ingest-config -n "${NAMESPACE}" \
  --from-file=config.json="${CONFIG_PATH}" \
  --dry-run=client -o yaml | kubectl apply -n "${NAMESPACE}" -f -

# Create a uniquely-named Job. The plumbing flags (--host/--auth/--user/--pass/--ca/--config)
# are prepended; user flags follow and can override them (last flag wins in most CLI parsers).
job_name=$(kubectl create -n "${NAMESPACE}" -o jsonpath='{.metadata.name}' -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  generateName: cluster-ingest-
spec:
  ttlSecondsAfterFinished: 3600
  backoffLimit: 2
  template:
    spec:
      restartPolicy: OnFailure
      containers:
      - name: ingest
        image: ${IMAGE}
        args:
        - --host=${HOST}
        - --auth=basic
        - --user=elastic
        - --pass=\$(PASS)
        - --ca=/etc/tls/ca.crt
        - --config=/etc/ingest/config.json
${user_args}        env:
        - name: PASS
          valueFrom:
            secretKeyRef:
              name: es-source-es-elastic-user
              key: elastic
        volumeMounts:
        - name: config
          mountPath: /etc/ingest
          readOnly: true
        - name: es-ca
          mountPath: /etc/tls
          readOnly: true
        resources:
          requests:
            cpu: "1"
            memory: 1Gi
          limits:
            cpu: "2"
            memory: 2Gi
      volumes:
      - name: config
        configMap:
          name: ingest-config
      - name: es-ca
        secret:
          secretName: es-source-es-http-certs-public
          items:
          - key: ca.crt
            path: ca.crt
EOF
)

echo "Created Job: ${job_name}"

if [[ "${FOLLOW}" == "1" ]]; then
  echo "Waiting for pod to start..."
  kubectl wait -n "${NAMESPACE}" --for=condition=ready pod \
    -l "job-name=${job_name}" --timeout=120s 2>/dev/null || true
  echo "--- logs (${job_name}) ---"
  kubectl logs -n "${NAMESPACE}" -f "job/${job_name}"
fi
