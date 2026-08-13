# Running from GCP Cloud Shell

GCP Cloud Shell provides a Debian environment with Go pre-installed in the same network as your GKE cluster. This gives better throughput and avoids download timeouts.

## Create GKE Cluster

```bash
CLUSTER_NAME="es-source-$(whoami | tr '_' '-')-$(date +%Y%m%d)"
BUCKET_NAME="aiven-sa-demo-es-snapshots"

gcloud container clusters create $CLUSTER_NAME \
  --zone us-central1-c \
  --machine-type e2-standard-4 \
  --num-nodes 3 \
  --disk-size 50 \
  --scopes storage-rw,compute-rw,logging-write,monitoring
```

Notes:
- `storage-rw` scope is required if you plan to use GCS snapshot repositories. Scopes cannot be changed after node pool creation.
- Single zone is used here for cost savings. For production, use `--region us-central1 --num-nodes 1` to spread nodes across zones for high availability.

## Deploy Elasticsearch

```bash
# Install ECK operator
kubectl create -f https://download.elastic.co/downloads/eck/2.14.0/crds.yaml
kubectl apply -f https://download.elastic.co/downloads/eck/2.14.0/operator.yaml

# Deploy cluster
kubectl apply -f deploy/elasticsearch-eck.yaml

# Wait for pods to be ready
kubectl get pods -w -l elasticsearch.k8s.elastic.co/cluster-name=es-source
```

Once all pods are running, set environment variables for subsequent commands:

```bash
ES_PASSWORD=$(kubectl get secret es-source-es-elastic-user -o jsonpath='{.data.elastic}' | base64 -d)
ES_HOST=$(kubectl get svc es-source-es-http -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
```

## Register Snapshot Repository

Create a GCS bucket and register it as a snapshot repo so you can snapshot the loaded data later.

```bash
gcloud storage buckets create gs://$BUCKET_NAME --location=us-central1

curl -k -u elastic:$ES_PASSWORD -XPUT "https://$ES_HOST:9200/_snapshot/gcs-backup" \
  -H "Content-Type: application/json" \
  -d "{\"type\":\"gcs\",\"settings\":{\"bucket\":\"$BUCKET_NAME\"}}"
```

## Load Data

You can either load the raw data or restore from a snapshot (which is way faster).

### Load Raw Data

Build and push containers (one time, or when code changes):

```bash
gcloud artifacts repositories create search-tools --repository-format=docker --location=us-central1 --quiet 2>/dev/null
gcloud builds submit
```

Run the ingest job. The wrapper pushes the chosen config into the cluster as a ConfigMap,
then launches a one-shot in-cluster Job that connects over TLS (validating the ECK CA):

```bash
scripts/ingest.sh --config=configs/github-archive.json \
  --url-pattern='https://data.gharchive.org/{date}-{hour}.json.gz' \
  --start=2024-01-01 --end=2024-01-07 --workers=8 --batch-size=5000
```

The script streams the Job's logs by default (set `FOLLOW=0` to skip). The Job auto-deletes
1 hour after completion; logs persist in Cloud Logging. All `cluster-ingest` flags are
forwarded through the wrapper.

### Restore from Snapshot

To restore on a fresh cluster (instead of re-ingesting):

```bash
curl -k -u elastic:$ES_PASSWORD -XPOST "https://$ES_HOST:9200/_snapshot/gcs-backup/baseline/_restore"
```

The snapshot repo must be registered on the new cluster first (see Register Snapshot Repository above).

## Take Snapshot (after loading data)

```bash
curl -u elastic:$ES_PASSWORD -XPUT "http://$ES_HOST:9200/_snapshot/gcs-backup/baseline?wait_for_completion=true"
```

Takes ~90 seconds for the full dataset.

## Verify Data

```bash
curl -k -u elastic:$ES_PASSWORD "https://$ES_HOST:9200/_cat/count?v"
```

Expected: ~29.7M docs.

## Simulate Traffic

Start continuous traffic against the cluster (runs until killed):

```bash
kubectl apply -f deploy/cluster-simulate/deployment.yaml
```

Check status:

```bash
kubectl logs -f deployment/cluster-simulate
```

Stop when ready:

```bash
kubectl delete deployment cluster-simulate
```

## Teardown

```bash
# Delete Elasticsearch
kubectl delete elasticsearch es-source

# Delete GKE cluster
gcloud container clusters delete $CLUSTER_NAME --zone us-central1-c --quiet
```

## Notes

- Use the GKE Job for ingest — Cloud Shell VMs may be terminated during long-running processes.
- Cloud Shell VMs are ephemeral — binaries and logs are preserved in your home directory across sessions but not across VM resets.
- The ingest job uses the internal ES service DNS (`es-source-es-http:9200`) and pulls the password from the Kubernetes secret automatically.
