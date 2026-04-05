use anyhow::{anyhow, Context};
use futures_util::{SinkExt, StreamExt};
use rise_common::{WatchNewHeadsNotification, WatchShredNotification};
use serde::Deserialize;
use serde::Deserializer;
use serde_json::json;
use std::sync::mpsc;
use tokio_postgres::types::ToSql;
use tokio_postgres::NoTls;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};

fn hex_to_i64<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    // Trim potential "0x" prefix and parse
    i64::from_str_radix(s.trim_start_matches("0x"), 16).map_err(serde::de::Error::custom)
}

/// Fields from `eth_getTransactionByHash` only (camelCase in JSON).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EthTransaction {
    block_hash: String,
    #[serde(deserialize_with = "hex_to_i64")]
    block_number: i64,
    from: String,
    gas: String,
    gas_price: String,
    hash: String,
    input: String,
    nonce: String,
    /// Null for contract-creation txs.
    to: Option<String>,
    #[serde(deserialize_with = "hex_to_i64")]
    transaction_index: i64,
    value: String,
    v: String,
    r: String,
    s: String,
    #[serde(rename = "type")]
    type_: String,
}

#[derive(Debug, Deserialize)]
struct EthReceipt {
    status: String,
    cumulative_gas_used: Option<String>,
    logs: Vec<EthLog>,
    #[serde(rename = "type")]
    type_: String,
    gas_used: Option<String>,
    #[serde(rename = "logsBloom")]
    logs_bloom: String,
    #[serde(rename = "contractAddress")]
    contract_address: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EthLog {
    #[serde(rename = "blockHash")]
    block_hash: String,
    #[serde(rename = "blockNumber", deserialize_with = "hex_to_i64")]
    block_number: i64,
    #[serde(rename = "blockTimestamp", deserialize_with = "hex_to_i64")]
    block_timestamp: i64,
    #[serde(rename = "transactionHash")]
    transaction_hash: String,
    #[serde(rename = "transactionIndex", deserialize_with = "hex_to_i64")]
    transaction_index: i64,
    #[serde(rename = "logIndex", deserialize_with = "hex_to_i64")]
    log_index: i64,
    removed: bool,
    address: String,
    topics: Vec<String>,
    data: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info,rise-indexer=info".to_string()),
        )
        .init();

    let db_path = parse_arg("--db-path").unwrap_or_else(|| "./rise.db".to_string());
    let http_rpc = std::env::var("RISE_HTTP_RPC")
        .unwrap_or_else(|_| "https://testnet.riselabs.xyz".to_string());
    let ws_url = std::env::var("RISE_SHREDS_WS")
        .unwrap_or_else(|_| "wss://testnet.riselabs.xyz/ws".to_string());

    info!("Connecting DB at {db_path}");

    let (first_blk_sender, first_blk_receiver) = mpsc::channel();

    tokio::spawn(async move {
        if let Err(e) = backfill_recent_blocks(&http_rpc, None, first_blk_receiver).await {
            warn!("Backfill failed (continuing to shreds): {e:?}");
        }
    });

    info!("Connecting to shreds websocket: {ws_url}");
    loop {
        match run_shreds_indexer(&ws_url, first_blk_sender.clone()).await {
            Ok(()) => {}
            Err(e) => {
                error!("Shreds indexer stopped: {e:?}");
                // PoC-friendly debug: print backtrace when `RUST_BACKTRACE=1` is enabled.
            }
        }
        // Basic reconnect loop for PoC.
        info!("Reconnecting in 60s...");
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}

fn parse_arg(name: &str) -> Option<String> {
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        if arg == name {
            return it.next();
        }
    }
    None
}

async fn fetch_rpc(
    client: &reqwest::Client,
    http_rpc: &str,
    body: serde_json::Value,
) -> anyhow::Result<serde_json::Value> {
    let res = client
        .post(http_rpc)
        .json(&body)
        .send()
        .await
        .with_context(|| format!("POST {http_rpc}"))?;
    let json: serde_json::Value = res.json().await?;
    Ok(json)
}

async fn rpc_result_from_value(v: &serde_json::Value) -> anyhow::Result<serde_json::Value> {
    v.get("result")
        .cloned()
        .ok_or_else(|| anyhow!("upstream response missing result field: {v}"))
}

async fn backfill_recent_blocks(
    http_rpc: &str,
    backfill_depth: Option<i64>,
    first_blk_receiver: mpsc::Receiver<i64>,
) -> anyhow::Result<()> {
    let latest_blk = first_blk_receiver.recv()?;
    let http_client = reqwest::Client::new();
    let pg_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "host=localhost user=postgres".to_string());
    let (pg, pg_connection) = tokio_postgres::connect(&pg_url, NoTls)
        .await
        .with_context(|| format!("postgres connect for backfill ({pg_url})"))?;
    tokio::spawn(async move {
        if let Err(e) = pg_connection.await {
            warn!("Postgres connection (backfill) closed: {e}");
        }
    });

    let start = match backfill_depth {
        Some(depth) => {
            if latest_blk >= depth {
                latest_blk - depth
            } else {
                0
            }
        }
        None => 0,
    };

    info!("Backfill range: [{start}, {latest_blk}]");

    // For PoC, do sequential blocks to keep it simple.
    let mut last_log_blk = std::time::Instant::now();
    for b in (start..latest_blk).rev() {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;

        let block_hex = format!("{:#x}", b);
        let req = json!({
          "jsonrpc":"2.0",
          "id": 1,
          "method":"eth_getBlockByNumber",
          "params":[block_hex, false]
        });
        let resp = fetch_rpc(&http_client, http_rpc, req).await?;
        let result = resp.get("result").cloned().unwrap_or(json!(null));
        let Some(txs) = result.get("transactions").and_then(|v| v.as_array()) else {
            continue;
        };

        // Fetch each tx hash + receipt and store full upstream results.
        for tx_hash_v in txs {
            let Some(tx_hash) = tx_hash_v.as_str() else {
                continue;
            };

            let http_client = http_client.clone();
            let http_rpc = http_rpc.to_string();
            let tx_hash = tx_hash.to_string();

            /*
            // example transaction receipt received
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "type": "0x0",
                        "status": "0x1",
                        "cumulativeGasUsed": "0x1a8caef",
                        "logs": [
                            {
                                "address": "0xa9f8ec6c787208235aec7c6af50f1cfce10319fb",
                                "topics": [
                                    "0x91b555b0d6e41c11a3e63bf27ce5de22d51f82ff6127a7aa895593945a344b5c",
                                    "0x0000000000000000000000006b3cb699940a1a1814c71b8260a01eac86f26572",
                                    "0x0000000000000000000000000000000000000000000000000000000000000008",
                                    "0x00000000000000000000000000000000000000000000000000000000000001ef"
                                ],
                                "data": "0x00000000000000000000000000000000000000000000000000000000000000080000000000000000000000000000000000000000000000000000000000059dc70000000000000000000000000000000000000000000000000000000000005f91000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000c80000000000000000000000000000000000000000000000000000000000000000",
                                "blockHash": "0x8dc45d6ef30510d569781168369a1661084368553e017abfcc401b4e3e8f4e6c",
                                "blockNumber": "0x266b80c",
                                "blockTimestamp": "0x69d21284",
                                "transactionHash": "0xfc9587a60247efa28906838cbbdf8e883c9607ec086bf97453441892b00f851f",
                                "transactionIndex": "0xc",
                                "logIndex": "0x1b",
                                "removed": false
                            },
                            {
                                "address": "0xa9f8ec6c787208235aec7c6af50f1cfce10319fb",
                                "topics": [
                                    "0xf7b18698806ec4ab9851e42e979093cc480295ec9e0caf87a2c95f6abf4a86ed",
                                    "0x0000000000000000000000006b3cb699940a1a1814c71b8260a01eac86f26572",
                                    "0x0000000000000000000000000000000000000000000000000000000000000008"
                                ],
                                "data": "0xa11392ad776598cdca9497ec46a0d47087f3dd2d8e9e57acf34aaf727cdf860e",
                                "blockHash": "0x8dc45d6ef30510d569781168369a1661084368553e017abfcc401b4e3e8f4e6c",
                                "blockNumber": "0x266b80c",
                                "blockTimestamp": "0x69d21284",
                                "transactionHash": "0xfc9587a60247efa28906838cbbdf8e883c9607ec086bf97453441892b00f851f",
                                "transactionIndex": "0xc",
                                "logIndex": "0x1c",
                                "removed": false
                            },
                            {
                                "address": "0x980b8621b8e03c3f396e1dc34c00b14d84f2a20f",
                                "topics": [
                                    "0x5c6bff7f0535a18bc908904aa66c925dab9def3004848a2e4bea1ba0e42240a4",
                                    "0x0000000000000000000000006b3cb699940a1a1814c71b8260a01eac86f26572",
                                    "0x0000000000000000000000000000000000000000000000000000000000000008",
                                    "0x000000000000000000000000000000000000000000000000119342ee71497545"
                                ],
                                "data": "0x00000000000000000000000000000000000000000000000000000000000001ef0000000000000000000000001ace6ed713cf442667283e03e9707455c9c1b064",
                                "blockHash": "0x8dc45d6ef30510d569781168369a1661084368553e017abfcc401b4e3e8f4e6c",
                                "blockNumber": "0x266b80c",
                                "blockTimestamp": "0x69d21284",
                                "transactionHash": "0xfc9587a60247efa28906838cbbdf8e883c9607ec086bf97453441892b00f851f",
                                "transactionIndex": "0xc",
                                "logIndex": "0x1d",
                                "removed": false
                            }
                        ],
                        "logsBloom": "0x00000000000000000000000000000000000000000000000000000000000000000000000008000000000000000000000000000000000080000000000000000000000010000000010000000000000000000000000000000000000000000000000400000000000080000000000000000800000004000000000000000000000000000080000000010000010000000000000000000000000000000000000000000000000000000020400000000000000000000400010000000000000800000000000060000000000000100000000002040000000000000000002000000000000000000000000000000000000000000000010000000022000000000000000000000001",
                        "transactionHash": "0xfc9587a60247efa28906838cbbdf8e883c9607ec086bf97453441892b00f851f",
                        "transactionIndex": "0xc",
                        "blockHash": "0x8dc45d6ef30510d569781168369a1661084368553e017abfcc401b4e3e8f4e6c",
                        "blockNumber": "0x266b80c",
                        "gasUsed": "0x3b2fc1",
                        "effectiveGasPrice": "0x9",
                        "blobGasUsed": "0x0",
                        "from": "0x0ea45befd1d7e9d28fd31847f23f556e97bb34db",
                        "to": "0x980b8621b8e03c3f396e1dc34c00b14d84f2a20f",
                        "contractAddress": null,
                        "l1GasPrice": "0x853461",
                        "l1GasUsed": "0xa68",
                        "l1Fee": "0x0",
                        "l1BaseFeeScalar": "0x0",
                        "l1BlobBaseFee": "0x80654",
                        "l1BlobBaseFeeScalar": "0x0",
                        "daFootprintGasScalar": "0x0"
                    }
                }
             */

            /*
              eth_getTransactionByHash
              {
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "type": "0x0",
                    "chainId": "0xaa39db",
                    "nonce": "0xb362a7",
                    "gasPrice": "0x9",
                    "gas": "0x7bdfb6",
                    "to": "0x980b8621b8e03c3f396e1dc34c00b14d84f2a20f",
                    "value": "0x0",
                    "input": "0xf22aeaaa0000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000007325000200016771c017e44842119342ee714975451ace6ed713cf442667283e03e9707455c9c1b06469d22092000000000815608c9b815333b16472eac7756c04e2ed321cbcc12aaa44135492bef330b34040f9b8bf14b4c47be5f524a20bb2609def16000de1b48c62de023dbe5fc5075c910000000000000000000000000000",
                    "r": "0xb076704c716d7f7d731bdac432d879c6cedae106a8c642138d8b46f713fe36cc",
                    "s": "0x5390d1c84d9743d2297c43ff4b424eabab7dd2499ec777d40230d9260cc77e7a",
                    "v": "0x15473da",
                    "hash": "0xfc9587a60247efa28906838cbbdf8e883c9607ec086bf97453441892b00f851f",
                    "blockHash": "0x8dc45d6ef30510d569781168369a1661084368553e017abfcc401b4e3e8f4e6c",
                    "blockNumber": "0x266b80c",
                    "transactionIndex": "0xc",
                    "from": "0x0ea45befd1d7e9d28fd31847f23f556e97bb34db"
                }
            }
             */

            // eth_getTransactionByHash + eth_getTransactionReceipt → one DB row
            match fetch_and_store_tx(&http_client, &http_rpc, &tx_hash).await {
                Ok(tx_val) => {
                    let tx = match serde_json::from_value::<EthTransaction>(tx_val) {
                        Ok(t) => t,
                        Err(e) => {
                            warn!("Backfill deserialize EthTransaction for {tx_hash}: {e}");
                            continue;
                        }
                    };
                    match fetch_and_store_receipt(&http_client, &http_rpc, &tx_hash).await {
                        Ok(receipt_val) => {
                            let receipt = match serde_json::from_value::<EthReceipt>(receipt_val) {
                                Ok(r) => r,
                                Err(e) => {
                                    warn!("Backfill deserialize receipt for {tx_hash}: {e}");
                                    continue;
                                }
                            };
                            let params_transaction: &[&(dyn ToSql + Sync)] = &[
                                &tx.block_hash,
                                &tx.block_number,
                                &tx.from,
                                &tx.gas,
                                &tx.gas_price,
                                &tx.hash,
                                &tx.input,
                                &tx.nonce,
                                &tx.to,
                                &tx.transaction_index,
                                &tx.value,
                                &tx.v,
                                &tx.r,
                                &tx.s,
                                &tx.type_,
                                &receipt.gas_used,
                                &receipt.cumulative_gas_used,
                                &receipt.logs_bloom,
                                &receipt.contract_address,
                            ];
                            if let Err(e) = pg
                                    .execute(
                                        r#"INSERT INTO transactions (
                                        block_hash,
                                        block_number,
                                        "from",
                                        gas,
                                        gas_price,
                                        hash,
                                        input,
                                        nonce,
                                        "to",
                                        transaction_index,
                                        value,
                                        v,
                                        r,
                                        s,
                                        "type",
                                        gas_used,
                                        cumulative_gas_used,
                                        logs_bloom,
                                        contract_address
                                        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)"#,
                                        params_transaction,
                                    )
                                    .await
                                {
                                    warn!("Backfill INSERT transactions for {tx_hash}: {e}");
                                }

                            for log in receipt.logs {
                                let params_log: &[&(dyn ToSql + Sync)] = &[
                                    &log.transaction_hash,
                                    &log.log_index,
                                    &log.address,
                                    &log.data,
                                    &log.topics,
                                ];
                                if let Err(e) = pg
                                    .execute(
                                        "INSERT INTO logs (
                                            transaction_hash, log_index, address, data, topics
                                            ) VALUES ($1, $2, $3, $4, $5)",
                                        params_log,
                                    )
                                    .await
                                {
                                    warn!("Backfill INSERT logs for {tx_hash}: {e}");
                                }
                            }
                        }
                        Err(e) => {
                            warn!("Backfill receipt fetch failed for {tx_hash}: {e:?}");
                        }
                    }
                }
                Err(e) => {
                    warn!("Backfill tx fetch failed for {tx_hash}: {e:?}");
                }
            };
        }
        if last_log_blk.elapsed().as_secs() > 3 {
            last_log_blk = std::time::Instant::now();
            info!("Latest log block for backfill: {b}");
        }
    }
    Ok(())
}

async fn fetch_and_store_tx(
    client: &reqwest::Client,
    http_rpc: &str,
    tx_hash: &str,
) -> anyhow::Result<serde_json::Value> {
    let req = json!({
      "jsonrpc":"2.0",
      "id": 1,
      "method":"eth_getTransactionByHash",
      "params":[tx_hash]
    });
    let resp = fetch_rpc(client, http_rpc, req).await?;
    let result = resp.get("result").cloned().unwrap_or(json!(null));
    Ok(result)
}

async fn fetch_and_store_receipt(
    client: &reqwest::Client,
    http_rpc: &str,
    tx_hash: &str,
) -> anyhow::Result<serde_json::Value> {
    let req = json!({
      "jsonrpc":"2.0",
      "id": 1,
      "method":"eth_getTransactionReceipt",
      "params":[tx_hash]
    });
    let resp = fetch_rpc(client, http_rpc, req).await?;
    let result = resp.get("result").cloned().unwrap_or(json!(null));
    Ok(result)
}

async fn run_shreds_indexer(
    ws_url: &str,
    first_blk_received: mpsc::Sender<i64>,
) -> anyhow::Result<()> {
    let (ws_stream, _) = connect_async(ws_url)
        .await
        .with_context(|| format!("connect websocket {ws_url}"))?;
    let (mut write, mut read) = ws_stream.split();

    // Subscribe to shreds.
    let subscribe_shreds = json!({
      "jsonrpc":"2.0",
      "id": 1,
      "method":"eth_subscribe",
      "params":["shreds", true]
    });
    write
        .send(Message::Text(subscribe_shreds.to_string()))
        .await?;
    let subscribe_new_heads = json!({
      "jsonrpc":"2.0",
      "id": 1,
      "method":"eth_subscribe",
      "params":["newHeads"]
    });
    write
        .send(Message::Text(subscribe_new_heads.to_string()))
        .await?;
    let mut blk_curr_idx = std::collections::HashMap::<i64, i64>::new(); // 2. Establish the connection
    let (client, connection) =
        tokio_postgres::connect("host=localhost user=postgres", NoTls).await?;
    info!("Connected to postgres");
    // 3. The connection object handles communication; spawn it as a background task
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            info!("Connection closed with error: {}", e);
        }
    });

    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    let mut blocks_to_process = std::collections::HashMap::<i64, (String, String, u8)>::new();
    let mut latest_finished_block = -1;
    let mut curr_block = -1;
    let mut last_log_shred = std::time::Instant::now();
    let mut first_shred_received = false;

    while let Some(msg) = read.next().await {
        let msg = msg?;
        let text = match msg {
            Message::Text(t) => t,
            Message::Binary(b) => String::from_utf8_lossy(&b).to_string(),
            _ => continue,
        };

        let parsed: serde_json::Value = serde_json::from_str(&text)?;
        // We only care about eth_subscription notifications.
        if parsed.get("method").and_then(|v| v.as_str()) != Some("eth_subscription") {
            continue;
        }
        let mut last_cum_gas_used: u32 = 0;

        match serde_json::from_value::<WatchShredNotification>(parsed.clone()) {
            Ok(notif) => {
                if last_log_shred.elapsed().as_secs() > 30 {
                    last_log_shred = std::time::Instant::now();
                    info!("Latest log shred: {}", curr_block);
                }
                let shred = notif.params.result;
                let block_number = shred.blockNumber as i64;
                if !first_shred_received {
                    first_shred_received = true;
                    first_blk_received.send(block_number).unwrap();
                }
                if block_number > curr_block {
                    latest_finished_block = curr_block;
                    curr_block = block_number;
                    last_cum_gas_used = 0;
                }
                if !blk_curr_idx.contains_key(&block_number) {
                    blk_curr_idx.insert(block_number, 0);
                }
                let transaction_index = blk_curr_idx.get_mut(&block_number).unwrap();

                for txw in shred.transactions {
                    // parse hexadecimal to u32
                    let receipt_cumulative_gas_used = u32::from_str_radix(
                        &txw.receipt
                            .cumulative_gas_used
                            .clone()
                            .map(|s| s.strip_prefix("0x").unwrap_or("0").to_string().clone())
                            .unwrap_or("0".to_string()),
                        16,
                    )
                    .unwrap_or_else(|e| {
                        error!("Error parsing receipt cumulative gas used: {e}",);
                        0
                    });
                    if receipt_cumulative_gas_used < last_cum_gas_used {
                        error!(
                            "Receipt cumulative gas used is less than last cumulative gas used: {}",
                            receipt_cumulative_gas_used
                        );
                    }
                    // insert into postgres
                    /*
                     blockHash: DATA, 32 Bytes - hash of the block where this transaction was in. null when its pending.
                     blockNumber: QUANTITY - block number where this transaction was in. null when its pending.
                     from: DATA, 20 Bytes - address of the sender.
                     gas: QUANTITY - gas provided by the sender.
                     gasPrice: QUANTITY - gas price provided by the sender in Wei.
                     hash: DATA, 32 Bytes - hash of the transaction.
                     input: DATA - the data send along with the transaction.
                     nonce: QUANTITY - the number of transactions made by the sender prior to this one.
                     to: DATA, 20 Bytes - address of the receiver. null when its a contract creation transaction.
                     transactionIndex: QUANTITY - integer of the transactions index position in the block. null when its pending.
                     value: QUANTITY - value transferred in Wei.
                     v: QUANTITY - ECDSA recovery id
                     r: QUANTITY - ECDSA signature r
                     s: QUANTITY - ECDSA signature s
                    */
                    match client
                        .execute(
                            "INSERT INTO transactions (
                            block_hash,
                            block_number,
                            
                            \"from\",
                            gas,
                            gas_price,
                            hash,
                            input,
                            nonce,
                            \"to\",
                            transaction_index,
                            value,
                            v,
                            r,
                            s,
                            \"type\",
                            gas_used,
                            cumulative_gas_used,
                            logs_bloom,
                            contract_address
                            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)",
                            &[
                                // gonna add blockhash later
                                &"",
                                &block_number.clone(),
                                &txw.transaction.signer,
                                &txw.transaction.gas,
                                &txw.transaction.gasPrice,
                                &txw.transaction.hash,
                                &txw.transaction.input,
                                &txw.transaction.nonce,
                                &txw.transaction.to,
                                &transaction_index.clone(),
                                &txw.transaction.value,
                                &txw.transaction.v,
                                &txw.transaction.r,
                                &txw.transaction.s,
                                &txw.transaction.tx_type,
                                // need to calculate gas used later
                                // convert to hexadecimal
                                &format!("{:#x}", receipt_cumulative_gas_used - last_cum_gas_used),
                                &txw.receipt.cumulative_gas_used,
                                // calculate logs bloom later
                                &"",
                                // default to null
                                &"",
                            ],
                        )
                        .await {
                            Ok(_) => (),
                            Err(e) => {
                                error!("Error inserting transaction: {}", e);
                            },
                        };
                    /*
                                  transactionHash : DATA, 32 Bytes - hash of the transaction.
                    transactionIndex: QUANTITY - integer of the transactions index position in the block.
                    blockHash: DATA, 32 Bytes - hash of the block where this transaction was in.
                    blockNumber: QUANTITY - block number where this transaction was in.
                    from: DATA, 20 Bytes - address of the sender.
                    to: DATA, 20 Bytes - address of the receiver. null when its a contract creation transaction.
                    cumulativeGasUsed : QUANTITY - The total amount of gas used when this transaction was executed in the block.
                    effectiveGasPrice : QUANTITY - The sum of the base fee and tip paid per unit of gas.
                    gasUsed : QUANTITY - The amount of gas used by this specific transaction alone.
                    contractAddress : DATA, 20 Bytes - The contract address created, if the transaction was a contract creation, otherwise null.
                    logs: Array - Array of log objects, which this transaction generated.
                    logsBloom: DATA, 256 Bytes - Bloom filter for light clients to quickly retrieve related logs.
                    type: QUANTITY - integer of the transaction type, 0x0 for legacy transactions, 0x1 for access list types, 0x2 for dynamic fees. */
                    let mut log_index = 0;
                    for log in txw.receipt.logs {
                        // logs removed default to false
                        log_index += 1;
                        match client
                            .execute(
                                "INSERT INTO logs (
                            transaction_hash, log_index, address, data, topics
                            ) VALUES ($1, $2, $3, $4, $5)",
                                &[
                                    &txw.transaction.hash,
                                    &(log_index as i64),
                                    &log.address,
                                    &log.data,
                                    &log.topics,
                                ],
                            )
                            .await
                        {
                            Ok(_) => (),
                            Err(e) => {
                                error!("Error inserting log: {}", e);
                            }
                        };
                    }
                    last_cum_gas_used = receipt_cumulative_gas_used;
                    *transaction_index += 1;
                }
            }
            Err(_) => {
                let notif: WatchNewHeadsNotification = serde_json::from_value(parsed)?;
                let head = notif.params.result;
                let new_head = head.number;
                let block_hash = head.hash;
                let logs_bloom = head.logs_bloom;
                let block_num = if let Some(h) = new_head.strip_prefix("0x") {
                    i64::from_str_radix(h, 16).with_context(|| {
                        format!("parse newHeads block number (hex): {new_head:?}")
                    })?
                } else {
                    new_head.parse::<i64>().with_context(|| {
                        format!("parse newHeads block number (decimal): {new_head:?}")
                    })?
                };
                blocks_to_process.insert(block_num, (block_hash, logs_bloom, 0));
                let mut blocks_to_remove = Vec::<i64>::new();
                for (block_number, (block_hash, logs_bloom, num_attempts)) in
                    blocks_to_process.iter_mut()
                {
                    if *block_number <= latest_finished_block {
                        info!(
                            "Updating block hash from transactions of finished block: {}",
                            latest_finished_block
                        );
                        // add more information about the transaction
                        client
                            .execute(
                                "UPDATE transactions SET block_hash = $1, logs_bloom = $2 WHERE block_number = $3",
                                &[&block_hash.clone(), &logs_bloom.clone(), &block_number],
                            )
                            .await?;
                        blocks_to_remove.push(*block_number);
                    } else {
                        if *num_attempts < 100 {
                            *num_attempts += 1;
                        } else {
                            blocks_to_remove.push(*block_number);
                        }
                    }
                }
                for block_number in blocks_to_remove {
                    blocks_to_process.remove(&block_number);
                }
            }
        }
    }

    Ok(())
}
