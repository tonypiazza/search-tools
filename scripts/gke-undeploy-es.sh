#!/bin/bash
# Undeploy Elasticsearch from GKE (keeps cluster running)
set -e

echo "Uninstalling Elasticsearch..."
helm uninstall es-source 2>/dev/null || true

echo "Deleting PVCs..."
kubectl delete pvc -l app=elasticsearch-master 2>/dev/null || true

echo "Done."
