# RISE JSON-RPC Cache PoC

This repository contains a proof-of-concept Rust indexer + JSON-RPC server for RISE Testnet.

Goal:
- Avoid repeated calls to `https://testnet.riselabs.xyz` by caching `eth_getTransactionByHash` and `eth_getTransactionReceipt` results.
- Index real-time transactions using the RISE shreds websocket stream (`wss://testnet.riselabs.xyz/ws`).
- Best-effort backfill.

## Components

- `rise-indexer`: Connects to the RISE shreds websocket and writes transaction/receipt data into a local postgres database.
- `rise-rpc`: Exposes an Ethereum JSON-RPC HTTP endpoint and serves:
  - `eth_getTransactionByHash` (cache-first)
  - `eth_getTransactionReceipt` (cache-first)
  - all other methods: direct proxy to `https://testnet.riselabs.xyz`

## Quickstart

To run this in Docker: 
docker compose down -v && docker compose up --build -d

Note: you may need to set: 
	"experimental": "enabled"
in your ~/.json/config.json file

After the container is up, you can execute the rpc at the endpoint: http://0.0.0.0:8545

## Future improvements

- Currently the code is inserting into the Postgres database whenever there is a new info. In the future, we need to insert in batches instead of doing this.

- Better handling of error when querying testnet rpc when backfilling.

- Should use params [block_number, true] instead of [block_number, false] when querying eth_getBlockByNumber for backfilling