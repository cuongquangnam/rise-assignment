use anyhow::Context;
use serde::de::Deserializer;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sled;

#[derive(Debug, Clone)]
pub struct Db {
    pub tx_cache: sled::Tree,
    pub receipt_cache: sled::Tree,
}

pub async fn connect_db(db_path: &str) -> anyhow::Result<Db> {
    let db = sled::open(db_path).with_context(|| format!("open sled db at {db_path}"))?;
    let tx_cache = db.open_tree("tx_cache").context("open tx_cache tree")?;
    let receipt_cache = db
        .open_tree("receipt_cache")
        .context("open receipt_cache tree")?;
    Ok(Db {
        tx_cache,
        receipt_cache,
    })
}

fn unix_now() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub async fn upsert_tx(db: &Db, hash: &str, payload: &Value, complete: bool) -> anyhow::Result<()> {
    let entry = json!({
      "payload": payload,
      "complete": complete,
      "updated_at_unix": unix_now(),
    });
    db.tx_cache
        .insert(hash.as_bytes(), entry.to_string().as_bytes())?;

    Ok(())
}

pub async fn upsert_receipt(
    db: &Db,
    tx_hash: &str,
    payload: &Value,
    complete: bool,
) -> anyhow::Result<()> {
    let entry = json!({
      "payload": payload,
      "complete": complete,
      "updated_at_unix": unix_now(),
    });
    db.receipt_cache
        .insert(tx_hash.as_bytes(), entry.to_string().as_bytes())?;

    Ok(())
}

pub async fn get_tx(db: &Db, hash: &str) -> anyhow::Result<Option<(Value, bool)>> {
    let v = db.tx_cache.get(hash.as_bytes())?;
    Ok(v.map(|bytes| {
        let s = String::from_utf8_lossy(&bytes).to_string();
        let entry: Value = serde_json::from_str(&s).unwrap_or_else(|_| json!({}));
        let payload = entry.get("payload").cloned().unwrap_or(json!(null));
        let complete = entry
            .get("complete")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        (payload, complete)
    }))
}

pub async fn get_receipt(db: &Db, tx_hash: &str) -> anyhow::Result<Option<(Value, bool)>> {
    let v = db.receipt_cache.get(tx_hash.as_bytes())?;
    Ok(v.map(|bytes| {
        let s = String::from_utf8_lossy(&bytes).to_string();
        let entry: Value = serde_json::from_str(&s).unwrap_or_else(|_| json!({}));
        let payload = entry.get("payload").cloned().unwrap_or(json!(null));
        let complete = entry
            .get("complete")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        (payload, complete)
    }))
}

// JSON-RPC request/response types.
#[derive(Debug, Deserialize, Serialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub method: String,
    pub params: Option<Value>,
    pub id: Value,
}

#[derive(Debug, Serialize)]
pub struct JsonRpcResponse<T: Serialize> {
    pub jsonrpc: &'static str,
    pub result: Option<T>,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
}

impl<T: Serialize> JsonRpcResponse<T> {
    pub fn ok(result: T, id: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            result: Some(result),
            id,
            error: None,
        }
    }

    pub fn ok_null(id: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            result: None,
            id,
            error: None,
        }
    }

    pub fn err(code: i64, message: impl Into<String>, id: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            result: None,
            id,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
            }),
        }
    }
}

// Minimal shred models (subset) based on RISE watching-events docs.
fn deserialize_u64_from_any<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let v = Value::deserialize(deserializer).map_err(serde::de::Error::custom)?;
    match v {
        Value::Number(n) => n
            .as_u64()
            .ok_or_else(|| serde::de::Error::custom("u64 number out of range")),
        Value::String(s) => {
            let s = s.trim();
            if let Some(hex) = s.strip_prefix("0x") {
                u64::from_str_radix(hex, 16).map_err(serde::de::Error::custom)
            } else {
                s.parse::<u64>().map_err(serde::de::Error::custom)
            }
        }
        _ => Err(serde::de::Error::custom("expected u64 as number or string")),
    }
}

#[derive(Debug, Deserialize)]
pub struct WatchShredNotification {
    pub jsonrpc: String,
    pub method: String,
    pub params: WatchShredParams,
}

// "hash": "0x11a61aa80c490fb710f85a88719963c206bbc482be6dbfe4abe39c2d1323a529",
//             "parentHash": "0x96d5663db88883099a2077c41edfcbee0bbd8d48bb725d87e2836440b6d0da47",
//             "sha3Uncles": "0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347",
//             "miner": "0x4200000000000000000000000000000000000011",
//             "stateRoot": "0xd6353a7c593be1ece85845a3df8f0bb8612f99e629cd8c3424cefbac0850cd99",
//             "transactionsRoot": "0x5976182761759e251ba187023c2160fad8084508d0cb962d7ecd5aa430fb41b7",
//             "receiptsRoot": "0xee0eebf0a76eed4fc936771e3de093c8f8f192dcac20cb023bc59dce98e8c4b0",
//             "logsBloom": "0xfd35d845f6d301fa2c7e72ff8ff3fdddb0efff9cef067aabd63fbe3dd9d6e776c75e6edac3ff5e2f6b9f9bbd3fcf77cfb3fffdfbf65fe2b4deac29702de676f87fbff1dd2f4bdfbea892ffeb7aff0def3b7f979d1eb74df91f67bdfffd56780fa8d4bfb8b6bffa7c59f8eff3fca3fc97f7d20edadd5effa2667ffdff6f9dcf555ff7bbc43db5f9bf2bcde7bbcf56ffb2b9bcb947f8e7db6b5faffff4bf9deebca7fdf715cf56ffb93bf1a9fe3ff587bfef4bef8daff7847751f8592f658bfcfbeddd73babab09e36bfdc7f9ebadff31dfe6ffa5cd71f6eb6ffbb2d3bf766ed6b6dd733fee9d7f910bfb7435c4f0a5bfff5fdd3ab71fa1b57f7dfdcd37ddcf86f",
//             "difficulty": "0x0",
//             "number": "0x26576ba",
//             "gasLimit": "0x59682f00",
//             "gasUsed": "0x2a92da26",
//             "timestamp": "0x69d0d132",
//             "extraData": "0x0100000001000000010000000000000009",
//             "mixHash": "0x5811b08977220a916c75e62deb680c69c20c0f0da139f6267ef800248459e6d5",
//             "nonce": "0x0000000000000000",
//             "baseFeePerGas": "0x9",
//             "withdrawalsRoot": "0x5a9724b1bb64b3c7810e2065a6ead20905b888b460e62f35ded9f85d9258d25f",
//             "blobGasUsed": "0x0",
//             "excessBlobGas": "0x0",
//             "parentBeaconBlockRoot": "0xa1872ee7f78012ad90a2249cf6718dfd1fd13bd5af4d3a92e56569fb385a0877",
//             "requestsHash": "0xe3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
//             "size": "0x32eaa"

#[derive(Debug, Deserialize)]
pub struct WatchNewHeadsNotification {
    pub jsonrpc: String,
    pub method: String,
    /// Same envelope as shreds: `params` is `{ "subscription", "result" }`, not the header itself.
    pub params: WatchNewHeadsParams,
}

#[derive(Debug, Deserialize)]
pub struct WatchNewHeadsParams {
    pub subscription: String,
    pub result: WatchNewHeadsResult,
}

#[derive(Debug, Deserialize)]
pub struct WatchNewHeadsResult {
    pub hash: String,
    #[serde(rename = "parentHash")]
    pub parent_hash: String,
    #[serde(rename = "sha3Uncles")]
    pub sha3_uncles: String,
    pub miner: String,
    #[serde(rename = "stateRoot")]
    pub state_root: String,
    #[serde(rename = "transactionsRoot")]
    pub transactions_root: String,
    #[serde(rename = "receiptsRoot")]
    pub receipts_root: String,
    #[serde(rename = "logsBloom")]
    pub logs_bloom: String,
    pub difficulty: String,
    pub number: String,
    #[serde(rename = "gasLimit")]
    pub gas_limit: String,
    #[serde(rename = "gasUsed")]
    pub gas_used: String,
    pub timestamp: String,
    #[serde(rename = "extraData")]
    pub extra_data: String,
    #[serde(rename = "mixHash")]
    pub mix_hash: String,
    pub nonce: String,
    #[serde(rename = "baseFeePerGas")]
    pub base_fee_per_gas: String,
    #[serde(rename = "withdrawalsRoot")]
    pub withdrawals_root: String,
    #[serde(rename = "blobGasUsed")]
    pub blob_gas_used: String,
    #[serde(rename = "excessBlobGas")]
    pub excess_blob_gas: String,
    #[serde(rename = "parentBeaconBlockRoot")]
    pub parent_beacon_block_root: String,
    #[serde(rename = "requestsHash")]
    pub requests_hash: String,
    pub size: String,
}

#[derive(Debug, Deserialize)]
pub struct WatchShredParams {
    pub subscription: String,
    pub result: ShredNotificationResult,
}

#[derive(Debug, Deserialize)]
pub struct ShredNotificationResult {
    // Docs show these as bigint, but websocket payload often sends hex strings like "0xaa39db".
    pub blockTimestamp: u64,
    pub blockNumber: u64,
    // "shredIdx" in docs; keep both names tolerant.
    #[serde(
        rename = "shredIdx",
        alias = "shredIndex",
        deserialize_with = "deserialize_u64_from_any"
    )]
    pub shredIdx: u64,
    #[serde(default)]
    #[serde(deserialize_with = "deserialize_u64_from_any")]
    pub startingLogIndex: u64,
    pub transactions: Vec<ShredTransactionWithReceipt>,
    #[serde(default)]
    pub stateChanges: Value,
}

#[derive(Debug, Deserialize)]
pub struct ShredTransactionWithReceipt {
    pub transaction: ShredTransaction,
    pub receipt: ShredReceipt,
}

#[derive(Debug, Deserialize)]
pub struct ShredTransaction {
    pub hash: String,
    #[serde(rename = "signer")]
    pub signer: String,
    pub to: Option<String>,
    pub value: Option<String>,

    // Optional fields in shred notification (docs show types may vary).
    #[serde(default)]
    pub gas: Option<String>,

    #[serde(default)]
    pub nonce: Option<String>,

    #[serde(default)]
    pub status: Option<String>,

    #[serde(default)]
    pub cumulativeGasUsed: Option<String>,

    // Raw type key is usually "type" in json. Use alias.
    #[serde(rename = "type")]
    pub tx_type: String,

    #[serde(default)]
    pub chainId: Option<String>,

    #[serde(default)]
    pub input: Option<String>,

    #[serde(default)]
    pub accessList: Option<Value>,
    // gas price fields are type-specific; keep as optional.
    #[serde(default)]
    pub gasPrice: Option<String>,
    #[serde(default)]
    pub maxFeePerGas: Option<String>,
    #[serde(default)]
    pub maxPriorityFeePerGas: Option<String>,
    #[serde(default)]
    pub v: Option<String>,
    #[serde(default)]
    pub r: Option<String>,
    #[serde(default)]
    pub s: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ShredReceipt {
    pub status: String,
    #[serde(rename = "cumulativeGasUsed")]
    pub cumulative_gas_used: Option<String>,
    pub logs: Vec<ShredLog>,
    #[serde(rename = "type")]
    pub type_: Option<String>,
    #[serde(rename = "gasUsed")]
    pub gas_used: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ShredLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
}

// Build the Ethereum JSON-RPC transaction and receipt objects from shred notification data.
// This is intentionally best-effort for a PoC.
pub fn shred_to_eth_transaction(block_number: u64, tx: &ShredTransaction) -> Value {
    // In Ethereum JSON-RPC, `blockNumber` is a hex string (`0x...`).

    json!({
      "hash": tx.hash,
      "nonce": tx.nonce.clone().unwrap_or_else(|| "0x0".to_string()),
      "blockHash": null,
      "blockNumber": block_number.to_string(),
      "transactionIndex": null,
      "from": tx.signer,
      "to": tx.to,
      "value": tx.value.clone().unwrap_or_else(|| "0x0".to_string()),
      // gasLimit
      "gas": tx.gas.clone().unwrap_or_else(|| "0x0".to_string()),
      // Legacy vs EIP-1559 fields: include whichever exists.
      "gasPrice": tx.gasPrice.clone(),
      "maxFeePerGas": tx.maxFeePerGas.clone(),
      "maxPriorityFeePerGas": tx.maxPriorityFeePerGas.clone(),
      "input": tx.input.clone().unwrap_or_else(|| "0x".to_string()),
      "type": tx.tx_type,
      "accessList": tx.accessList.clone(),
      "chainId": tx.chainId.clone().unwrap_or_else(|| "0x0".to_string()),
      // v/r/s missing in shred feed for PoC.
      "v": null,
      "r": null,
      "s": null,
    })
}
