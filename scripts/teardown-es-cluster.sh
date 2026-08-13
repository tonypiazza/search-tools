#!/bin/bash
# Teardown the 3-node Elasticsearch test cluster

set -e

echo "Deleting VMs..."
gcloud compute instances delete es-node-1 --zone=us-central1-a --quiet &
gcloud compute instances delete es-node-2 --zone=us-central1-b --quiet &
gcloud compute instances delete es-node-3 --zone=us-central1-c --quiet &
wait

echo "Deleting firewall rules..."
gcloud compute firewall-rules delete es-cluster-internal --quiet 2>/dev/null || true
gcloud compute firewall-rules delete es-cluster-external --quiet 2>/dev/null || true

echo "Done. Cluster torn down."
