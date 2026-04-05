use serde::de::Deserializer;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Libpq connection string or URL. Use `postgresql://user:pass@postgres:5432/db` in Docker Compose.
pub fn database_url() -> String {
    std::env::var("DATABASE_URL").unwrap_or_else(|_| "host=localhost user=postgres".to_string())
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

#[derive(Debug, Deserialize)]
pub struct WatchShredParams {
    pub subscription: String,
    pub result: ShredNotificationResult,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShredNotificationResult {
    pub block_timestamp: u64,
    pub block_number: u64,
    // "shredIdx" in docs; keep both names tolerant.
    #[serde(deserialize_with = "deserialize_u64_from_any")]
    pub shred_idx: u64,
    #[serde(deserialize_with = "deserialize_u64_from_any")]
    pub starting_log_index: u64,
    pub transactions: Vec<ShredTransactionWithReceipt>,
    pub state_changes: Value,
}

#[derive(Debug, Deserialize)]
pub struct ShredTransactionWithReceipt {
    pub transaction: ShredTransaction,
    pub receipt: ShredReceipt,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShredTransaction {
    pub hash: String,
    pub signer: String,
    pub to: Option<String>,
    pub value: Option<String>,
    pub gas: Option<String>,
    pub nonce: Option<String>,
    pub status: Option<String>,
    pub cumulative_gas_used: Option<String>,
    #[serde(rename = "type")]
    pub tx_type: String,
    pub chain_id: Option<String>,
    pub input: Option<String>,
    pub access_list: Option<Value>,
    pub gas_price: Option<String>,
    pub max_fee_per_gas: Option<String>,
    pub max_priority_fee_per_gas: Option<String>,
    pub v: Option<String>,
    pub r: Option<String>,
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
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ShredLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
}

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
#[serde(rename_all = "camelCase")]
pub struct WatchNewHeadsResult {
    pub hash: String,
    pub parent_hash: String,
    pub sha3_uncles: String,
    pub miner: String,
    pub state_root: String,
    pub transactions_root: String,
    pub receipts_root: String,
    pub logs_bloom: String,
    pub difficulty: String,
    pub number: String,
    pub gas_limit: String,
    pub gas_used: String,
    pub timestamp: String,
    pub extra_data: String,
    pub mix_hash: String,
    pub nonce: String,
    pub base_fee_per_gas: String,
    pub withdrawals_root: String,
    pub blob_gas_used: String,
    pub excess_blob_gas: String,
    pub parent_beacon_block_root: String,
    pub requests_hash: String,
    pub size: String,
}
