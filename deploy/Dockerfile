# Production image of dynafdb: the server (dynafdb) and the admin tool
# (dynafdbctl), linked with cgo against libfdb_c 7.4.8.
#
# Build from the repository root (the context is the whole module):
#   container build -f deploy/Dockerfile -t dynafdb:dev .      # Apple container
#   docker build -f deploy/Dockerfile -t dynafdb:dev .         # elsewhere
# Release builds add --build-arg VERSION=1.0.0 --build-arg COMMIT=<sha>.
#
# Runtime: debian bookworm-slim, libfdb_c and fdbcli from the official
# foundationdb-clients package (checksums pinned below), user 10001 without
# a shell. The cluster file comes from the environment (FDB_CLUSTER_FILE)
# or -cluster-file; on Kubernetes it is the ConfigMap the operator writes
# (deploy/k8s).

# Base images are pinned by digest; Dependabot proposes the new ones.
ARG FDB_VERSION=7.4.8

# --- libfdb_c, headers and fdbcli, from the release .deb ---
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS fdb
ARG FDB_VERSION
ARG TARGETARCH
# sha256 of foundationdb-clients_7.4.8-1_<arch>.deb (GitHub release
# assets *.deb.sha256, fetched 2026-12-21).
ARG FDB_SHA256_AMD64=4a97efef549c583c3938266cfa71a17199421be5747c2cf0a4cca65b8e64fb63
ARG FDB_SHA256_ARM64=e5f664d631b7339ce67110b71baab365272a062f2494e2b22e0c19689cdaab87
RUN set -eux; \
    case "$TARGETARCH" in \
      arm64) A=aarch64; S=$FDB_SHA256_ARM64 ;; \
      amd64) A=amd64; S=$FDB_SHA256_AMD64 ;; \
      *) echo "unsupported arch $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    apt-get update; apt-get install -y --no-install-recommends ca-certificates curl; \
    rm -rf /var/lib/apt/lists/*; \
    f="foundationdb-clients_${FDB_VERSION}-1_${A}.deb"; \
    curl -fsSLo "/tmp/$f" "https://github.com/apple/foundationdb/releases/download/${FDB_VERSION}/$f"; \
    echo "$S  /tmp/$f" | sha256sum -c -; \
    mkdir /fdb; dpkg-deb -x "/tmp/$f" /fdb; rm "/tmp/$f"

# --- build ---
FROM golang:1.26.12-bookworm@sha256:d82c8c8dab5c865232fec0667bc1d1e7796800739ec1cac0c9ba88dd744adeb0 AS build
COPY --from=fdb /fdb/usr/include/foundationdb /usr/include/foundationdb
COPY --from=fdb /fdb/usr/lib/libfdb_c.so /usr/lib/libfdb_c.so
RUN ldconfig
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/root/go/pkg/mod go mod download
COPY cmd ./cmd
COPY internal ./internal
ENV CGO_ENABLED=1 GOFLAGS=-buildvcs=false
ARG VERSION=dev
ARG COMMIT=
RUN --mount=type=cache,target=/root/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    V=github.com/qneyrat/dynafdb/internal/version; \
    export LDFLAGS="-s -w -X $V.Version=$VERSION -X $V.Commit=$COMMIT"; \
    go build -trimpath -ldflags="$LDFLAGS" -o /out/dynafdb ./cmd/dynafdb && \
    go build -trimpath -ldflags="$LDFLAGS" -o /out/dynafdbctl ./cmd/dynafdbctl

# --- runtime ---
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
ARG FDB_VERSION
LABEL org.opencontainers.image.title="dynafdb" \
      org.opencontainers.image.description="DynamoDB API on FoundationDB" \
      org.opencontainers.image.source="https://github.com/qneyrat/dynafdb" \
      io.foundationdb.client.version="${FDB_VERSION}"
RUN set -eux; \
    apt-get update; apt-get install -y --no-install-recommends ca-certificates tini; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd --system --gid 10001 dynafdb; \
    useradd --system --uid 10001 --gid 10001 --home-dir /nonexistent --shell /usr/sbin/nologin dynafdb; \
    mkdir -p /etc/foundationdb /var/log/dynafdb; chown 10001:10001 /var/log/dynafdb
COPY --from=fdb /fdb/usr/lib/libfdb_c.so /usr/lib/libfdb_c.so
COPY --from=fdb /fdb/usr/bin/fdbcli /usr/bin/fdbcli
RUN ldconfig
COPY --from=build /out/dynafdb /out/dynafdbctl /usr/local/bin/
ENV FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster
USER 10001:10001
EXPOSE 8000
# tini reaps fdbcli children and forwards SIGTERM (graceful drain: 10 s).
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/dynafdb"]
CMD ["-listen", ":8000", "-roles", "api,worker"]
