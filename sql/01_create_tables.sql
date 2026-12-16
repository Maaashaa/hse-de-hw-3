CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS etl.batch_inputs (
    batch_id TEXT PRIMARY KEY,
    batch_order INTEGER NOT NULL UNIQUE,
    source_updated_at DATE,
    input_hash TEXT NOT NULL,
    row_count INTEGER NOT NULL CHECK (row_count > 0),
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS stg.economic_indicators_raw (
    batch_id TEXT NOT NULL REFERENCES etl.batch_inputs(batch_id),
    row_num INTEGER NOT NULL,
    payload JSONB NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (batch_id, row_num)
);

CREATE TABLE IF NOT EXISTS ods.economic_indicators (
    country_code VARCHAR(3) NOT NULL,
    country_name TEXT NOT NULL,
    indicator_code VARCHAR(50) NOT NULL,
    indicator_name TEXT NOT NULL,
    year SMALLINT NOT NULL,
    value NUMERIC,
    source_updated_at DATE,
    last_batch_id TEXT NOT NULL REFERENCES etl.batch_inputs(batch_id),
    last_batch_order INTEGER NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (country_code, indicator_code, year)
);

CREATE TABLE IF NOT EXISTS etl.processed_batches (
    batch_id TEXT PRIMARY KEY REFERENCES etl.batch_inputs(batch_id),
    inserted_rows INTEGER NOT NULL,
    updated_rows INTEGER NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
