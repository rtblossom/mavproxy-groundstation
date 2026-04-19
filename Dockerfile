FROM rust:1-slim-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config ca-certificates build-essential git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY migrations ./migrations
RUN cargo build --release --bin collector

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home /var/lib/collector collector \
    && mkdir -p /var/lib/collector /etc/collector \
    && chown -R collector:collector /var/lib/collector

COPY --from=builder /build/target/release/collector /usr/local/bin/collector
COPY config/collector.example.toml /etc/collector/config.toml

USER collector
WORKDIR /var/lib/collector

EXPOSE 14550/udp

ENTRYPOINT ["/usr/local/bin/collector"]
CMD ["--config", "/etc/collector/config.toml"]
