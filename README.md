# RISE JSON-RPC Cache PoC

This repository contains a proof-of-concept Rust indexer + JSON-RPC server for RISE Testnet.

Goal:
- Avoid repeated calls to `https://testnet.riselabs.xyz` by caching `eth_getTransactionByHash` and `eth_getTransactionReceipt` results.
- Index real-time transactions using the RISE shreds websocket stream (`wss://testnet.riselabs.xyz/ws`).
- Best-effort backfill for a configurable recent range.

## Components

- `rise-indexer`: Connects to the RISE shreds websocket and writes transaction/receipt data into a local embedded `sled` KV store.
- `rise-rpc`: Exposes an Ethereum JSON-RPC HTTP endpoint and serves:
  - `eth_getTransactionByHash` (cache-first)
  - `eth_getTransactionReceipt` (cache-first)
  - all other methods: direct proxy to `https://testnet.riselabs.xyz`

## Quickstart

1. Create a virtual environment (optional) and ensure you have Rust installed.
2. Start the indexer:
   - `cargo run -p rise-indexer -- --db-path ./rise.db`
   - optional: disable startup backfill with `-- --no-backfill`
3. Start the RPC server:
   - `cargo run -p rise-rpc -- --db-path ./rise.db --listen 0.0.0.0:8545`

## Notes

- Reorg handling, deep correctness guarantees, and advanced indexing are out of scope (PoC only).
- Cache entries inserted from shreds may be incomplete; on cache “miss” or “incomplete”, the server falls back to upstream and stores the full upstream result.

- Backfill is best-effort: it queries `eth_getBlockByNumber` for a recent range and then fetches tx + receipt from upstream.

### Websocket + RPC endpoints
- Upstream JSON-RPC (HTTP): `https://testnet.riselabs.xyz`
- Shreds websocket (WSS): `wss://testnet.riselabs.xyz/ws` (see: https://docs.risechain.com/docs/builders/shreds/watching-events)

## References

- RISE shreds watching events: https://docs.risechain.com/docs/builders/shreds/watching-events

