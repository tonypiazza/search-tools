#!/bin/bash
# Delete the GKE cluster entirely
set -e

CLUSTER_NAME="search-tools-test"
ZONE="us-central1-a"

echo "Deleting GKE cluster $CLUSTER_NAME..."
gcloud container clusters delete $CLUSTER_NAME \
  --zone=$ZONE \
  --quiet

echo "Done. Cluster deleted."
