-- Schema expected by rise-indexer INSERTs (adjust if you extend columns).

CREATE TABLE IF NOT EXISTS transactions (
    block_hash TEXT,
    block_number BIGINT,
    "from" TEXT,
    gas TEXT,
    gas_price TEXT,
    "hash" TEXT PRIMARY KEY,
    input TEXT,
    nonce TEXT,
    "to" TEXT,
    transaction_index BIGINT,
    value TEXT,
    v TEXT,
    r TEXT,
    s TEXT,
    "type" TEXT,
    gas_used TEXT,
    cumulative_gas_used TEXT,
    logs_bloom TEXT,
    contract_address TEXT
);

CREATE TABLE IF NOT EXISTS logs (
    transaction_hash TEXT NOT NULL,
    log_index BIGINT NOT NULL,
    address TEXT,
    data TEXT,
    topics TEXT[]
);

CREATE INDEX IF NOT EXISTS idx_logs_transaction_hash ON logs (transaction_hash);
