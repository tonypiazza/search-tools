FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /cluster-simulate ./cmd/cluster-simulate/

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/aiven/search-tools"
LABEL org.opencontainers.image.title="cluster-simulate"
LABEL org.opencontainers.image.description="Elasticsearch cluster simulation service"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /etc/passwd /etc/passwd
COPY --from=build /cluster-simulate /usr/local/bin/cluster-simulate
USER nobody
ENTRYPOINT ["cluster-simulate"]
