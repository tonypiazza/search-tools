#!/bin/bash
# Provision a 3-node Elasticsearch 8.x cluster on GCP
# Nodes spread across 3 availability zones in us-central1

set -e

PROJECT=$(gcloud config get-value project)
REGION="us-central1"
ZONES=("us-central1-a" "us-central1-b" "us-central1-c")
MACHINE_TYPE="e2-medium"
DISK_SIZE="80GB"
ES_VERSION="8.17.0"
CLUSTER_NAME="es-test-cluster"
NETWORK_TAG="es-cluster"

echo "Project: $PROJECT"
echo "Region: $REGION"
echo "ES Version: $ES_VERSION"
echo ""

# 1. Firewall rules (skip if already exist)
echo "Ensuring firewall rules..."
gcloud compute firewall-rules describe ${NETWORK_TAG}-internal &>/dev/null || \
  gcloud compute firewall-rules create ${NETWORK_TAG}-internal \
    --allow=tcp:9200,tcp:9300 \
    --source-tags=${NETWORK_TAG} \
    --target-tags=${NETWORK_TAG} \
    --description="Allow ES inter-node communication" \
    --quiet

MY_IP=$(curl -s ifconfig.me)
gcloud compute firewall-rules describe ${NETWORK_TAG}-external &>/dev/null || \
  gcloud compute firewall-rules create ${NETWORK_TAG}-external \
    --allow=tcp:9200 \
    --source-ranges="${MY_IP}/32" \
    --target-tags=${NETWORK_TAG} \
    --description="Allow external access to ES API (restricted to provisioner IP)" \
    --quiet
echo "  Firewall restricted to: ${MY_IP}"

# 2. Create startup script
SCRIPT_DIR=$(mktemp -d)
for i in 0 1 2; do
  NODE_NAME="es-node-$((i+1))"
  cat > "$SCRIPT_DIR/startup-${NODE_NAME}.sh" <<SCRIPT
#!/bin/bash
set -e

# Install Elasticsearch
apt-get update -qq
apt-get install -y -qq apt-transport-https gnupg2
wget -qO - https://artifacts.elastic.co/GPG-KEY-elasticsearch | gpg --dearmor -o /usr/share/keyrings/elasticsearch-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/elasticsearch-keyring.gpg] https://artifacts.elastic.co/packages/8.x/apt stable main" > /etc/apt/sources.list.d/elastic-8.x.list
apt-get update -qq
apt-get install -y -qq elasticsearch

# Generate transport SSL certificate
/usr/share/elasticsearch/bin/elasticsearch-certutil ca --out /etc/elasticsearch/elastic-stack-ca.p12 --pass "" --silent
/usr/share/elasticsearch/bin/elasticsearch-certutil cert --ca /etc/elasticsearch/elastic-stack-ca.p12 --ca-pass "" --out /etc/elasticsearch/elastic-certificates.p12 --pass "" --silent
chown elasticsearch:elasticsearch /etc/elasticsearch/elastic-*.p12
chmod 660 /etc/elasticsearch/elastic-*.p12

# Configure Elasticsearch
cat > /etc/elasticsearch/elasticsearch.yml <<EOF
cluster.name: ${CLUSTER_NAME}
node.name: ${NODE_NAME}
node.roles: [master, data, ingest]

path.data: /var/lib/elasticsearch
path.logs: /var/log/elasticsearch

network.host: 0.0.0.0

discovery.seed_hosts: ["es-node-1", "es-node-2", "es-node-3"]
cluster.initial_master_nodes: ["es-node-1", "es-node-2", "es-node-3"]

xpack.security.enabled: true
xpack.security.http.ssl.enabled: false
xpack.security.transport.ssl.enabled: true
xpack.security.transport.ssl.verification_mode: none
xpack.security.transport.ssl.keystore.path: elastic-certificates.p12
xpack.security.transport.ssl.truststore.path: elastic-certificates.p12
EOF

# Set JVM heap to 2GB (50% of 4GB RAM)
cat > /etc/elasticsearch/jvm.options.d/heap.options <<EOF
-Xms2g
-Xmx2g
EOF

# Enable and start
systemctl daemon-reload
systemctl enable elasticsearch
systemctl start elasticsearch
SCRIPT
done

# 3. Create VMs
echo ""
echo "Creating VMs..."
for i in 0 1 2; do
  NODE_NAME="es-node-$((i+1))"
  ZONE="${ZONES[$i]}"
  echo "  Creating $NODE_NAME in $ZONE..."
  gcloud compute instances create $NODE_NAME \
    --zone=$ZONE \
    --machine-type=$MACHINE_TYPE \
    --boot-disk-size=$DISK_SIZE \
    --boot-disk-type=pd-ssd \
    --image-family=debian-12 \
    --image-project=debian-cloud \
    --tags=$NETWORK_TAG \
    --metadata-from-file=startup-script="$SCRIPT_DIR/startup-${NODE_NAME}.sh" \
    --quiet
done

# Cleanup temp files
rm -rf "$SCRIPT_DIR"

# 4. Wait for cluster to form
echo ""
echo "Waiting for ES to install and cluster to form (this takes 2-3 minutes)..."
sleep 150

# 5. Get external IP of first node
NODE1_IP=$(gcloud compute instances describe es-node-1 --zone=us-central1-a --format='get(networkInterfaces[0].accessConfigs[0].natIP)')

# 6. Set elastic user password
# Falls back to the ES-generated password below; override via env if needed.
ES_PASSWORD="${ES_PASSWORD:-CHANGE_ME}"
echo ""
echo "Setting elastic user password..."
for attempt in $(seq 1 10); do
  RESET_OUTPUT=$(gcloud compute ssh es-node-1 --zone=us-central1-a --command="sudo /usr/share/elasticsearch/bin/elasticsearch-reset-password -u elastic -b -s" 2>/dev/null)
  if [ -n "$RESET_OUTPUT" ]; then
    ES_PASSWORD="$RESET_OUTPUT"
    echo "  Password set successfully"
    break
  fi
  echo "  Attempt $attempt: ES not ready yet, waiting 15s..."
  sleep 15
done

# 7. Check cluster health
echo ""
echo "Checking cluster health..."
for attempt in $(seq 1 5); do
  if curl -s -u "elastic:${ES_PASSWORD}" --connect-timeout 5 "http://$NODE1_IP:9200/_cluster/health?pretty" 2>/dev/null | grep -q "status"; then
    curl -s -u "elastic:${ES_PASSWORD}" "http://$NODE1_IP:9200/_cluster/health?pretty"
    break
  fi
  echo "  Attempt $attempt: waiting 15s..."
  sleep 15
done

echo ""
echo "═══════════════════════════════════════════════════════════"
echo "  Elasticsearch Cluster Provisioned"
echo "═══════════════════════════════════════════════════════════"
echo ""
echo "  Cluster:  $CLUSTER_NAME"
echo "  Version:  $ES_VERSION"
echo "  Nodes:    3 (master + data + ingest)"
echo "  Zones:    ${ZONES[*]}"
echo ""
echo "  Endpoint: http://$NODE1_IP:9200"
echo "  Username: elastic"
echo "  Password: $ES_PASSWORD"
echo ""
echo "  Test:     curl -u elastic:${ES_PASSWORD} http://$NODE1_IP:9200"
echo "  Health:   curl -u elastic:${ES_PASSWORD} http://$NODE1_IP:9200/_cluster/health?pretty"
echo "  Nodes:    curl -u elastic:${ES_PASSWORD} http://$NODE1_IP:9200/_cat/nodes?v"
echo ""
echo "  Use with assess tool:"
echo "    ./bin/cluster-assess --host http://$NODE1_IP:9200 --user elastic --pass '${ES_PASSWORD}' --no-upload -o profile.json"
echo ""
echo "  Teardown:"
echo "    ./scripts/teardown-es-cluster.sh"
echo ""
echo "═══════════════════════════════════════════════════════════"
