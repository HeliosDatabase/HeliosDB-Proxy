# HeliosProxy Production Image
# Multi-stage build for optimized image size

# =============================================================================
# Stage 1: Build
# =============================================================================
# The Debian release of the runtime stage: a newer one would link against a newer glibc.
FROM rust:1-bookworm AS builder

WORKDIR /build

# Install build dependencies
RUN apt-get update && apt-get install -y \
    cmake \
    clang \
    libclang-dev \
    libssl-dev \
    pkg-config \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

# Copy source code
COPY . .

# Build release binary with all features + postgres topology, OADS, and observability
RUN cargo build --release \
    --features "all-features,postgres-topology,oads,observability" \
    -p heliosdb-proxy

# =============================================================================
# Stage 2: Runtime
# =============================================================================
FROM debian:bookworm-slim

ARG VERSION=3.5.1
ARG REVISION=unknown
ARG CREATED=unknown

LABEL org.opencontainers.image.title="HeliosProxy" \
      org.opencontainers.image.description="Apache-2.0 Rust PostgreSQL wire proxy: failover-safe Transaction Replay, RLS-aware pooling, causal LSN reads, 1-hop 16,384-slot sharding, catalog-verified cache, WASM plugins, and HTTP/GraphQL/MCP gateways." \
      org.opencontainers.image.source="https://github.com/HeliosDatabase/HeliosDB-Proxy" \
      org.opencontainers.image.url="https://www.heliosdb.com/heliosproxy.html" \
      org.opencontainers.image.documentation="https://github.com/HeliosDatabase/HeliosDB-Proxy/tree/main/docs" \
      org.opencontainers.image.vendor="HeliosDB" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}" \
      io.modelcontextprotocol.server.name="io.github.HeliosDatabase/heliosdb-proxy"

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -m -u 1000 helios

# Create directories
RUN mkdir -p /etc/helios /var/lib/helios && \
    chown -R helios:helios /etc/helios /var/lib/helios

# Copy binary from builder
COPY --from=builder /build/target/release/heliosdb-proxy /usr/local/bin/

# Set ownership
RUN chown helios:helios /usr/local/bin/heliosdb-proxy

USER helios

WORKDIR /var/lib/helios

# Default ports: 6432 (PostgreSQL wire connections), 9090 (Admin/metrics API).
# Optional opt-in gateway ports: 9091 (GraphQL), 9092 (MCP), 9093 (HTTP /sql).
EXPOSE 6432 9090

# Health check against admin API
HEALTHCHECK --interval=10s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -f http://localhost:9090/health || exit 1

# Default command
ENTRYPOINT ["/usr/local/bin/heliosdb-proxy"]
CMD ["--config", "/etc/helios/proxy.toml"]
