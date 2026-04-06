use axum::response::IntoResponse;
use axum::response::Response;
use axum::{extract::State, routing::post, Json, Router};
use moka::future::Cache;
use rise_common::{database_url, JsonRpcRequest, JsonRpcResponse};
use serde_json::{json, Value};
use std::net::SocketAddr;
use tokio_postgres::Client;
use tokio_postgres::NoTls;
use tracing::info;

const TRANSACTION_BY_HASH_RESPONSE_FIELDS: [&str; 14] = [
    "blockHash",
    "blockNumber",
    "from",
    "gas",
    "gasPrice",
    "hash",
    "input",
    "nonce",
    "to",
    "transactionIndex",
    "value",
    "v",
    "r",
    "s",
];

const TRANSACTION_RECEIPT_RESPONSE_FIELDS: [&str; 15] = [
    "type",
    "status",
    "cumulativeGasUsed",
    "logs",
    "logsBloom",
    "transactionHash",
    "transactionIndex",
    "blockHash",
    "blockNumber",
    "gasUsed",
    "effectiveGasPrice",
    "blobGasUsed",
    "from",
    "to",
    "contractAddress",
];

const LOGS_RESPONSE_FIELDS: [&str; 10] = [
    "address",
    "topics",
    "data",
    "blockHash",
    "blockNumber",
    "blockTimestamp",
    "transactionHash",
    "transactionIndex",
    "logIndex",
    "removed",
];

#[derive(Clone)]
struct AppState {
    upstream: String,
    tx_cache: Cache<String, Value>,
    receipt_cache: Cache<String, Value>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_file(true)
        .with_line_number(true)
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info,rise-rpc=info".to_string()),
        )
        .init();

    let listen = parse_arg("--listen").unwrap_or_else(|| "0.0.0.0:8545".to_string());
    let upstream = std::env::var("RISE_HTTP_RPC")
        .unwrap_or_else(|_| "https://testnet.riselabs.xyz".to_string());
    let tx_cache: Cache<String, Value> = Cache::builder()
        .max_capacity(10_000)
        .time_to_live(std::time::Duration::from_secs(30))
        .build();
    let receipt_cache: Cache<String, Value> = Cache::builder()
        .max_capacity(10_000)
        .time_to_live(std::time::Duration::from_secs(30))
        .build();

    let state = AppState {
        upstream,
        tx_cache,
        receipt_cache,
    };

    let app = Router::new()
        .route("/", post(rpc_handler))
        .with_state(state);

    let addr: SocketAddr = listen.parse()?;
    info!("Listening on http://{listen}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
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

async fn proxy_upstream(
    upstream: &str,
    client: &reqwest::Client,
    req: &JsonRpcRequest,
) -> anyhow::Result<Value> {
    let body = serde_json::to_value(req)?;
    let res = client.post(upstream).json(&body).send().await?;
    let v: Value = res.json().await?;
    Ok(v)
}

fn jsonrpc_id(v: &JsonRpcRequest) -> Value {
    v.id.clone()
}

async fn get_tx_from_db(
    client: &Client,
    hash: &str,
) -> anyhow::Result<Option<tokio_postgres::Row>> {
    let result = client
        .query("SELECT * from transactions where hash = $1", &[&hash])
        .await?;
    Ok(result.get(0).map(|row| row.to_owned()))
}

async fn get_receipt_response_from_db(
    client: &Client,
    tx_hash: &str,
) -> anyhow::Result<Option<Value>> {
    let transaction_result = get_tx_from_db(client, tx_hash).await?;
    let logs_result = client
        .query(
            "SELECT * from logs where transaction_hash = $1",
            &[&tx_hash],
        )
        .await?;
    let transaction = transaction_result.map(|row| row_to_json(&row));
    if transaction.is_none() {
        return Err(anyhow::anyhow!("Transaction not found"));
    } else {
        let mut transaction = transaction.unwrap();
        let mut logs: Vec<Value> = logs_result
            .into_iter()
            .map(|row| {
                let log = row_to_json(&row);
                let mut response_log = Value::Object(serde_json::Map::new());
                for field in LOGS_RESPONSE_FIELDS {
                    if field == "blockHash" {
                        response_log[field] = transaction["blockHash"].clone();
                    } else if field == "blockNumber" {
                        response_log[field] = transaction["blockNumber"].clone();
                    } else if field == "blockTimestamp" {
                        response_log[field] = transaction["blockTimestamp"].clone();
                    } else if field == "transactionHash" {
                        response_log[field] = transaction["hash"].clone();
                    } else if field == "transactionIndex" {
                        response_log[field] = transaction["transactionIndex"].clone();
                    } else if field == "removed" {
                        response_log[field] = json!(false);
                    } else {
                        response_log[field] = log[field].clone();
                    }
                    response_log[field] = log[field].clone();
                }
                response_log
            })
            .collect();
        /*
          // example log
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
        */
        for log in logs.iter_mut() {
            log["blockHash"] = transaction["blockHash"].clone();
            log["blockNumber"] = transaction["blockNumber"].clone();
            log["blockTimestamp"] = transaction["blockTimestamp"].clone();
            log["transactionHash"] = transaction["hash"].clone();
            log["transactionIndex"] = transaction["transactionIndex"].clone();
            log["removed"] = json!(false);
        }
        transaction["logs"] = Value::Array(logs);
        // With `serde_json` feature `preserve_order`, `Map` is an IndexMap: JSON keys serialize in this loop order.
        let mut response = Value::Object(serde_json::Map::new());
        for field in TRANSACTION_RECEIPT_RESPONSE_FIELDS {
            if field == "transactionHash" {
                response[field] = transaction["hash"].clone();
            } else if field == "effectiveGasPrice" {
                response[field] = transaction["gasPrice"].clone();
            } else {
                response[field] = transaction[field].clone();
            }
        }
        Ok(Some(response))
    }
}

async fn rpc_handler(State(state): State<AppState>, Json(req): Json<JsonRpcRequest>) -> Response {
    let method = req.method.as_str();
    let id = jsonrpc_id(&req);
    let (client, connection) = match tokio_postgres::connect(&database_url(), NoTls).await {
        std::result::Result::Ok((client, connection)) => (client, connection),
        Err(e) => {
            return Json(JsonRpcResponse::<Value>::err(
                -32602,
                "Connection error",
                id,
            ))
            .into_response();
        }
    };
    let reqwest_client = reqwest::Client::new();
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            info!("Connection closed with error: {}", e);
        }
    });

    match method {
        "eth_getTransactionByHash" => {
            let hash = req
                .params
                .as_ref()
                .and_then(|p| p.as_array())
                .and_then(|arr| arr.get(0))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());

            if hash.is_none() {
                return Json(JsonRpcResponse::<Value>::err(-32602, "Invalid params", id))
                    .into_response();
            }
            let hash = hash.unwrap();
            let tx = state.tx_cache.get(&hash).await;
            if tx.is_some() {
                info!("Cache is hit for tx {hash}");
                return Json(JsonRpcResponse::ok(tx.unwrap(), id)).into_response();
            }

            match get_tx_from_db(&client, &hash).await {
                std::result::Result::Ok(Some(row)) => {
                    let tx = row_to_json(&row);
                    // only select fields in eth_getTransactionByHash response
                    let mut response = Value::Object(serde_json::Map::new());
                    for field in TRANSACTION_BY_HASH_RESPONSE_FIELDS {
                        response[field] = tx[field].clone();
                    }
                    state.tx_cache.insert(hash, tx.clone()).await;
                    return Json(JsonRpcResponse::ok(tx, id)).into_response();
                }
                _ => {
                    if let Ok(upstream_v) =
                        fetch_upstream_result(&state, &reqwest_client, &req).await
                    {
                        state.tx_cache.insert(hash, upstream_v.clone()).await;
                        return Json(upstream_v).into_response();
                    }
                    return Json(JsonRpcResponse::<Value>::err(
                        -32602,
                        "Transaction not found",
                        id,
                    ))
                    .into_response();
                }
            }
        }

        "eth_getTransactionReceipt" => {
            // temporarily return None
            let hash = req
                .params
                .as_ref()
                .and_then(|p| p.as_array())
                .and_then(|arr| arr.get(0))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());

            if hash.is_none() {
                return Json(JsonRpcResponse::<Value>::err(-32602, "Invalid params", id))
                    .into_response();
            }
            let hash = hash.unwrap();
            let transaction_receipt = get_receipt_response_from_db(&client, &hash).await;
            let receipt = state.receipt_cache.get(&hash).await;
            if receipt.is_some() {
                info!("Cache is hit for receipt {hash}");
                return Json(JsonRpcResponse::ok(receipt.unwrap(), id)).into_response();
            }

            match transaction_receipt {
                std::result::Result::Ok(Some(receipt)) => {
                    state.receipt_cache.insert(hash, receipt.clone()).await;
                    return Json(JsonRpcResponse::ok(receipt, id)).into_response();
                }
                _ => {
                    if let Ok(upstream_v) =
                        fetch_upstream_result(&state, &reqwest_client, &req).await
                    {
                        state.receipt_cache.insert(hash, upstream_v.clone()).await;
                        return Json(upstream_v).into_response();
                    }
                    return Json(JsonRpcResponse::<Value>::err(
                        -32602,
                        "Transaction receipt not found",
                        id,
                    ))
                    .into_response();
                }
            }
        }

        _ => {
            // For other RPC methods: direct proxy.
            if let Ok(upstream_v) = fetch_upstream_result(&state, &reqwest_client, &req).await {
                return Json(upstream_v).into_response();
            }
            return Json(JsonRpcResponse::<Value>::err(
                -32000,
                "proxy error".to_string(),
                id,
            ))
            .into_response();
        }
    }
}

async fn fetch_upstream_result(
    state: &AppState,
    client: &reqwest::Client,
    req: &JsonRpcRequest,
) -> anyhow::Result<Value> {
    let upstream_v = proxy_upstream(&state.upstream, client, req).await?;
    let result = upstream_v
        .get("result")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("upstream response missing result: {upstream_v}"))?;
    Ok(result)
}

pub fn row_to_json(row: &tokio_postgres::Row) -> Value {
    use tokio_postgres::types::Type;
    let mut map = Value::Object(serde_json::Map::new());

    for column in row.columns() {
        let name = column.name();
        // convert column name to camel case
        let column_type = column.type_();

        let value = match *column_type {
            Type::BOOL => row.try_get::<_, bool>(name).map(|v| json!(v)),
            Type::INT4 => row.try_get::<_, i32>(name).map(|v| json!(v)),
            Type::INT8 => row.try_get::<_, i64>(name).map(|v| json!(v)),
            Type::FLOAT4 => row.try_get::<_, f32>(name).map(|v| json!(v)),
            Type::FLOAT8 => row.try_get::<_, f64>(name).map(|v| json!(v)),
            Type::TEXT | Type::VARCHAR | Type::NAME => {
                row.try_get::<_, String>(name).map(|v| json!(v))
            }
            Type::TEXT_ARRAY => row.try_get::<_, Vec<String>>(name).map(|v| json!(v)),
            // Fallback for types not explicitly handled
            _ => row.try_get::<_, String>(name).map(|v| json!(v)),
        }
        .unwrap_or(Value::Null);

        map[snake_to_camel(name)] = value;
    }

    map
}

fn snake_to_camel(s: &str) -> String {
    let mut result = String::new();
    let mut capitalize_next = false;

    for (i, c) in s.chars().enumerate() {
        if c == '_' {
            capitalize_next = true;
        } else if i == 0 {
            // Keep the first character lowercase for camelCase
            result.push(c);
        } else if capitalize_next {
            result.push(c.to_ascii_uppercase());
            capitalize_next = false;
        } else {
            result.push(c);
        }
    }
    result
}
