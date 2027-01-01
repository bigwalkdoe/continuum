# Continuum - Dockerfile
#
# Build:
#   docker build -t continuum .
# Run:
#   docker run -p 8080:8080 continuum

FROM rust:1.100-slim AS builder
WORKDIR /build

# Install build dependencies.
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy manifests first for dependency caching.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY continuum ./continuum

# Build the binaries in release mode.
RUN cargo build --release --bin continuum --bin continuum-migrate

# Runtime image.
FROM debian:bookworm-slim
WORKDIR /app
RUN apt-get update && apt-get install -y \
    ca-certificates && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 continuum \
    && useradd --system --uid 10001 --gid 10001 --home-dir /app --shell /usr/sbin/nologin continuum \
    && chown -R continuum:continuum /app
COPY --from=builder /build/target/release/continuum /usr/local/bin/continuum
COPY --from=builder /build/target/release/continuum-migrate /usr/local/bin/continuum-migrate
COPY db/schema.sql /app/db/schema.sql
COPY db/migrations /app/migrations
RUN chown continuum:continuum /usr/local/bin/continuum /usr/local/bin/continuum-migrate /app/db/schema.sql

EXPOSE 8080
ENV RUST_LOG=info
ENV HOST=0.0.0.0
ENV PORT=8080
# Containers must bind 0.0.0.0 for port mapping; opt in explicitly (see issue #6).
ENV CONTINUUM_ALLOW_REMOTE=1

USER continuum:continuum
# No ENTRYPOINT: the deploy release_command must be able to run
# continuum-migrate directly instead of appending to the server entrypoint.
CMD ["continuum", "--host", "0.0.0.0", "--port", "8080"]
