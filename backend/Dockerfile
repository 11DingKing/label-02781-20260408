# Stage 1: Build
FROM rust:1.88-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY src/ src/

RUN cargo build --release && cp target/release/p2p-punch /app/p2p-punch

# Stage 2: Runtime
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/p2p-punch /app/p2p-punch

EXPOSE 9900/udp

ENTRYPOINT ["/app/p2p-punch"]
CMD ["server", "--port", "9900", "--no-tui"]
