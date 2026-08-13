#!/bin/bash
# Create a standard GKE cluster for testing
set -e

CLUSTER_NAME="search-tools-test"
REGION="us-central1"
ZONE="us-central1-a"
PROJECT=$(gcloud config get-value project)
MACHINE_TYPE="e2-standard-2"
NUM_NODES=3

echo "Creating GKE Standard cluster..."
echo "  Project:  $PROJECT"
echo "  Cluster:  $CLUSTER_NAME"
echo "  Zone:     $ZONE"
echo "  Nodes:    $NUM_NODES x $MACHINE_TYPE"
echo ""

gcloud container clusters create $CLUSTER_NAME \
  --zone=$ZONE \
  --project=$PROJECT \
  --machine-type=$MACHINE_TYPE \
  --num-nodes=$NUM_NODES \
  --disk-size=50GB \
  --quiet

echo ""
echo "Configuring kubectl..."
gcloud container clusters get-credentials $CLUSTER_NAME \
  --zone=$ZONE \
  --project=$PROJECT

echo ""
echo "GKE Standard cluster ready."
echo "  kubectl context: $(kubectl config current-context)"
