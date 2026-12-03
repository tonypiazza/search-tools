FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /cluster-assess ./cmd/cluster-assess/

# alpine, not scratch (unlike cluster-ingest and cluster-simulate). Those run as
# unattended workloads with fixed arguments; this one is driven interactively with
# 'kubectl exec' so an operator can assess the source, then the target, then re-run after a
# backfill. That needs a shell, and ca-certificates come from the base rather than a COPY.
FROM alpine:3.20
RUN apk add --no-cache ca-certificates
LABEL org.opencontainers.image.source="https://github.com/aiven/search-tools"
LABEL org.opencontainers.image.title="cluster-assess"
LABEL org.opencontainers.image.description="Assess a cluster for migration to Aiven for OpenSearch"
COPY --from=build /cluster-assess /usr/local/bin/cluster-assess
# ENTRYPOINT so the image also works as a one-shot Job. The interactive pod manifest
# overrides it with 'sleep infinity'.
ENTRYPOINT ["cluster-assess"]
