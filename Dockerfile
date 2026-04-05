FROM rust:1.86-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release -p rise-indexer -p rise-rpc

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/target/release/rise-indexer /usr/local/bin/rise-indexer
COPY --from=builder /src/target/release/rise-rpc /usr/local/bin/rise-rpc
ENV RUST_LOG=info
EXPOSE 8545
CMD ["rise-indexer"]
