#!/bin/bash
# Deploy OpenSearch on GKE via Helm using values file
set -e

RELEASE_NAME="os-source"
NAMESPACE="default"
VALUES_FILE="deploy/opensearch-values.yaml"

echo "Adding OpenSearch Helm repo..."
helm repo add opensearch https://opensearch-project.github.io/helm-charts/ 2>/dev/null || true
helm repo update

echo ""
echo "Deploying OpenSearch using $VALUES_FILE..."
helm install $RELEASE_NAME opensearch/opensearch \
  -f $VALUES_FILE \
  --namespace $NAMESPACE

echo ""
echo "Waiting for pods to be ready (this may take a few minutes)..."
kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=opensearch --timeout=600s

echo ""
echo "Getting connection details..."
EXTERNAL_IP=""
for attempt in $(seq 1 20); do
  EXTERNAL_IP=$(kubectl get svc ${RELEASE_NAME}-opensearch -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null)
  if [ -n "$EXTERNAL_IP" ]; then
    break
  fi
  echo "  Waiting for external IP (attempt $attempt)..."
  sleep 10
done

echo ""
echo "Testing connection..."
curl -s -u "admin:admin" "http://${EXTERNAL_IP}:9200/_cluster/health?pretty" 2>/dev/null || echo "Connection test pending..."

echo ""
echo "═══════════════════════════════════════════════════════════"
echo "  OpenSearch Deployed on GKE"
echo "═══════════════════════════════════════════════════════════"
echo ""
echo "  Endpoint: http://${EXTERNAL_IP}:9200"
echo "  Username: admin"
echo "  Password: admin"
echo ""
echo "  Use with assess tool:"
echo "    ./bin/cluster-assess --host http://${EXTERNAL_IP}:9200 --user admin --pass admin --no-upload -o profile.json"
echo ""
echo "  Undeploy: ./scripts/gke-undeploy-os.sh"
echo "  Delete cluster: ./scripts/gke-delete.sh"
echo ""
echo "═══════════════════════════════════════════════════════════"
