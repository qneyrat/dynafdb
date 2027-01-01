# Dev image: Go toolchain + FoundationDB client and server in one container.
# The server listens on 127.0.0.1 inside the container; code runs here via `docker exec`.
FROM golang:1.26.12-bookworm

ARG FDB_VERSION=7.4.8
ARG TARGETARCH

RUN set -eux; \
    case "$TARGETARCH" in arm64) A=aarch64 ;; amd64) A=amd64 ;; *) echo "arch $TARGETARCH"; exit 1 ;; esac; \
    apt-get update; apt-get install -y --no-install-recommends ca-certificates curl python3 python3-venv procps; \
    rm -rf /var/lib/apt/lists/*; \
    cd /tmp; \
    for p in clients server; do \
      curl -fsSLO "https://github.com/apple/foundationdb/releases/download/${FDB_VERSION}/foundationdb-${p}_${FDB_VERSION}-1_${A}.deb"; \
      dpkg-deb -x "foundationdb-${p}_${FDB_VERSION}-1_${A}.deb" /; \
    done; \
    rm -f /tmp/*.deb; \
    ldconfig; \
    mkdir -p /etc/foundationdb /var/lib/foundationdb/data /var/log/foundationdb

COPY entrypoint.sh /usr/local/bin/fdb-entrypoint.sh
RUN chmod +x /usr/local/bin/fdb-entrypoint.sh

ENV GOFLAGS=-buildvcs=false
WORKDIR /src
ENTRYPOINT ["/usr/local/bin/fdb-entrypoint.sh"]
CMD ["sleep", "infinity"]
