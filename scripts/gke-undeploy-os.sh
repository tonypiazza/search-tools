#!/bin/bash
# Undeploy OpenSearch from GKE (keeps cluster running)
set -e

echo "Uninstalling OpenSearch..."
helm uninstall os-source 2>/dev/null || true

echo "Deleting PVCs..."
kubectl delete pvc -l app.kubernetes.io/name=opensearch 2>/dev/null || true

echo "Done."
