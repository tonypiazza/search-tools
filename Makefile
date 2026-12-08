.PHONY: build test unit-test e2e-test clean

# Prerequisites: go, jq, make

BINDIR := bin
BINS := cluster-assess cluster-recommend cluster-simulate cluster-verify cluster-ingest cluster-mock
# Release signing key for cluster-assess profiles (PEM, PKCS#8 Ed25519). Kept outside the
# repo. When absent, cluster-assess builds as a development binary with an ephemeral key.
SIGNING_KEY ?= $(HOME)/.config/search-tools/signing/v1-2026.pem
ASSESS_LDFLAGS := $(if $(wildcard $(SIGNING_KEY)),-X github.com/aiven/cluster-assess/internal/signing.privateKeyPEM=$(shell base64 < $(SIGNING_KEY) | tr -d '\n'))
JQ_EXTRACT := if (.profile | type) == "string" then (.profile | fromjson) else .profile end

build:
	@for bin in $(BINS); do \
		echo "Building $$bin..."; \
		if [ $$bin = cluster-assess ]; then ldflags="$(ASSESS_LDFLAGS)"; else ldflags=; fi; \
		go build -ldflags="$$ldflags" -o $(BINDIR)/$$bin ./cmd/$$bin/; \
	done
	@$(if $(ASSESS_LDFLAGS),echo "Done (cluster-assess signs with the release key).",echo "Done (no signing key at $(SIGNING_KEY); cluster-assess is a development build).")

test: unit-test e2e-test

unit-test:
	@echo "Running unit tests..."
	@go test ./... -count=1

e2e-test: build
	@echo "Running end-to-end tests..."
	@echo ""
	@echo "=== Replay: ES GKE 4-node cluster ==="
	@$(BINDIR)/cluster-assess \
		--host "http://dummy:9200" \
		--auth none \
		--replay ./fixtures/es-gke-4node.jsonl.gz \
		-o /tmp/e2e-profile.json 2>/dev/null
	@cat /tmp/e2e-profile.json | jq -r '$(JQ_EXTRACT) | "distribution=\(.source.distribution)\nnodes=\(.nodes.total)\nindices=\(.indices.total_count)\ntotal_docs=\(.indices.total_docs)\nworkload_pattern=\(.workload.classification.pattern)\nburst_factor=\(.workload.classification.burst_factor)\nindexing_rate=\(.workload.indexing.docs_per_sec | floor)\nsearch_rate=\(.workload.search.queries_per_sec | floor)\nheap_avg=\(.workload.memory_pressure.avg_heap_used_percent | floor)\nheap_max=\(.workload.memory_pressure.max_heap_used_percent | floor)\nsecurity_enabled=\(.authentication.security_enabled)\nauth_methods=\(.authentication.auth_methods | sort | join(","))\nilm_policies=\(.ilm_policies | length)"' > /tmp/e2e-actual.txt
	@if diff -q testdata/es-gke-4node.expected /tmp/e2e-actual.txt > /dev/null 2>&1; then \
		echo "  [PASS] All values match expected."; \
	else \
		echo "  [FAIL] Output differs from expected:"; \
		diff testdata/es-gke-4node.expected /tmp/e2e-actual.txt; \
		exit 1; \
	fi
	@echo ""
	@echo "All end-to-end tests passed."

clean:
	@rm -rf $(BINDIR)
	@rm -f /tmp/e2e-profile.json /tmp/e2e-actual.txt
	@echo "Cleaned."
