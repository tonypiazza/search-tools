#!/bin/bash
# Deploy Elasticsearch on GKE via Helm using values file
set -e

RELEASE_NAME="es-source"
NAMESPACE="default"
VALUES_FILE="deploy/elasticsearch-values.yaml"

echo "Adding Elastic Helm repo..."
helm repo add elastic https://helm.elastic.co 2>/dev/null || true
helm repo update

echo ""
echo "Deploying Elasticsearch using $VALUES_FILE..."
helm install $RELEASE_NAME elastic/elasticsearch \
  -f $VALUES_FILE \
  --namespace $NAMESPACE

echo ""
echo "Waiting for pods to be ready (this may take a few minutes)..."
kubectl wait --for=condition=ready pod -l app=elasticsearch-master --timeout=600s

echo ""
echo "Getting connection details..."
ES_PASSWORD=$(kubectl get secrets elasticsearch-master-credentials -ojsonpath='{.data.password}' | base64 -d)
EXTERNAL_IP=""
for attempt in $(seq 1 20); do
  EXTERNAL_IP=$(kubectl get svc elasticsearch-master -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null)
  if [ -n "$EXTERNAL_IP" ]; then
    break
  fi
  echo "  Waiting for external IP (attempt $attempt)..."
  sleep 10
done

echo ""
echo "Testing connection..."
curl -s -u "elastic:${ES_PASSWORD}" "http://${EXTERNAL_IP}:9200/_cluster/health?pretty" 2>/dev/null || echo "Connection test pending..."

echo ""
echo "═══════════════════════════════════════════════════════════"
echo "  Elasticsearch Deployed on GKE"
echo "═══════════════════════════════════════════════════════════"
echo ""
echo "  Endpoint: http://${EXTERNAL_IP}:9200"
echo "  Username: elastic"
echo "  Password: $ES_PASSWORD"
echo ""
echo "  Use with assess tool:"
echo "    ./bin/cluster-assess --host http://${EXTERNAL_IP}:9200 --user elastic --pass '${ES_PASSWORD}' --no-upload -o profile.json"
echo ""
echo "  Undeploy: ./scripts/gke-undeploy-es.sh"
echo "  Delete cluster: ./scripts/gke-delete.sh"
echo ""
echo "═══════════════════════════════════════════════════════════"
