-- Stage 3 analytical warehouse targets (issue #15).
-- Apply explicitly to the dedicated SmartStock Pipeline database.
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS pipeline_audit;

-- Durable loader audit. Apply as the database owner; grant the loader role
-- USAGE on pipeline_audit and the required DML permissions separately.
CREATE TABLE IF NOT EXISTS pipeline_audit.load_runs (
    load_run_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    manifest_sha256 CHAR(64) NOT NULL,
    code_version TEXT NOT NULL DEFAULT 'unknown',
    status TEXT NOT NULL CHECK (status IN ('STARTED', 'SUCCESS', 'FAILED', 'SKIPPED_DUPLICATE')),
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    duration_ms BIGINT CHECK (duration_ms IS NULL OR duration_ms >= 0),
    validation_report JSONB NOT NULL DEFAULT '[]'::jsonb,
    error_code TEXT,
    error_message TEXT
);
ALTER TABLE pipeline_audit.load_runs
    ADD COLUMN IF NOT EXISTS code_version TEXT NOT NULL DEFAULT 'unknown';
CREATE TABLE IF NOT EXISTS pipeline_audit.load_table_log (
    load_run_id TEXT NOT NULL REFERENCES pipeline_audit.load_runs(load_run_id) ON DELETE CASCADE,
    table_name TEXT NOT NULL,
    records_received BIGINT NOT NULL CHECK (records_received >= 0),
    records_loaded BIGINT NOT NULL CHECK (records_loaded >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    records_unprocessed BIGINT NOT NULL DEFAULT 0 CHECK (records_unprocessed >= 0),
    records_rolled_back BIGINT NOT NULL DEFAULT 0 CHECK (records_rolled_back >= 0),
    records_inserted BIGINT NOT NULL CHECK (records_inserted >= 0),
    records_updated BIGINT NOT NULL CHECK (records_updated >= 0),
    records_deleted BIGINT NOT NULL CHECK (records_deleted >= 0),
    status TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'SKIPPED_DUPLICATE')),
    PRIMARY KEY (load_run_id, table_name)
);
ALTER TABLE pipeline_audit.load_table_log
    ADD COLUMN IF NOT EXISTS records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    ADD COLUMN IF NOT EXISTS records_unprocessed BIGINT NOT NULL DEFAULT 0 CHECK (records_unprocessed >= 0),
    ADD COLUMN IF NOT EXISTS records_rolled_back BIGINT NOT NULL DEFAULT 0 CHECK (records_rolled_back >= 0);
CREATE TABLE IF NOT EXISTS pipeline_audit.committed_batches (
    batch_id TEXT PRIMARY KEY,
    manifest_sha256 CHAR(64) NOT NULL,
    transformation_run_id TEXT NOT NULL,
    load_run_id TEXT NOT NULL UNIQUE REFERENCES pipeline_audit.load_runs(load_run_id),
    committed_at TIMESTAMPTZ NOT NULL,
    source_snapshot_created_at TIMESTAMPTZ,
    transformation_created_at TIMESTAMPTZ
);
ALTER TABLE pipeline_audit.committed_batches
    ADD COLUMN IF NOT EXISTS source_snapshot_created_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS transformation_created_at TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS warehouse.dim_product (
    product_id INTEGER PRIMARY KEY,
    product_name TEXT NOT NULL CHECK (btrim(product_name) <> ''),
    category TEXT,
    unit_price NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    reorder_level INTEGER CHECK (reorder_level >= 0),
    product_status TEXT,
    updated_at TIMESTAMP WITHOUT TIME ZONE,
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS warehouse.dim_order (
    order_id INTEGER PRIMARY KEY,
    customer_id INTEGER,
    order_date DATE NOT NULL,
    order_status TEXT NOT NULL,
    reported_total_amount NUMERIC CHECK (reported_total_amount >= 0),
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS warehouse.fact_order_item (
    order_item_id INTEGER PRIMARY KEY,
    order_id INTEGER NOT NULL REFERENCES warehouse.dim_order(order_id),
    product_id INTEGER NOT NULL REFERENCES warehouse.dim_product(product_id),
    order_date DATE NOT NULL,
    order_status TEXT NOT NULL,
    quantity NUMERIC NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    line_amount NUMERIC(12,2) NOT NULL CHECK (line_amount >= 0),
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS warehouse.fact_inventory_snapshot (
    inventory_id INTEGER PRIMARY KEY,
    product_id INTEGER NOT NULL REFERENCES warehouse.dim_product(product_id),
    quantity_on_hand INTEGER NOT NULL CHECK (quantity_on_hand >= 0),
    reorder_level INTEGER CHECK (reorder_level >= 0),
    last_updated TIMESTAMP WITHOUT TIME ZONE,
    stock_level TEXT,
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS warehouse.fact_stock_movement (
    movement_id INTEGER PRIMARY KEY,
    product_id INTEGER NOT NULL REFERENCES warehouse.dim_product(product_id),
    movement_date TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    movement_month CHAR(7) NOT NULL CHECK (movement_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    movement_year INTEGER NOT NULL,
    movement_direction TEXT NOT NULL CHECK (movement_direction IN ('IN', 'OUT')),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    reference_id INTEGER,
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS warehouse.agg_monthly_product_demand (
    order_month CHAR(7) NOT NULL CHECK (order_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    product_id INTEGER NOT NULL REFERENCES warehouse.dim_product(product_id),
    quantity_sold NUMERIC NOT NULL CHECK (quantity_sold >= 0),
    movement_class TEXT,
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_month, product_id)
);
CREATE TABLE IF NOT EXISTS warehouse.agg_monthly_order_sales (
    order_month CHAR(7) PRIMARY KEY CHECK (order_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    order_count INTEGER NOT NULL CHECK (order_count >= 0),
    sales_amount NUMERIC NOT NULL CHECK (sales_amount >= 0),
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS warehouse.agg_monthly_product_movement (
    movement_month CHAR(7) NOT NULL CHECK (movement_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    product_id INTEGER NOT NULL REFERENCES warehouse.dim_product(product_id),
    quantity_in INTEGER NOT NULL CHECK (quantity_in >= 0),
    quantity_out INTEGER NOT NULL CHECK (quantity_out >= 0),
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (movement_month, product_id)
);
CREATE TABLE IF NOT EXISTS warehouse.agg_annual_stock_in (
    movement_year INTEGER NOT NULL,
    product_id INTEGER NOT NULL REFERENCES warehouse.dim_product(product_id),
    quantity_in INTEGER NOT NULL CHECK (quantity_in >= 0),
    batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (movement_year, product_id)
);

-- Preserve the owner-approved unconstrained source precision for order totals
-- and ordered quantities when upgrading an earlier DECIMAL/INTEGER warehouse.
ALTER TABLE warehouse.dim_order
    ALTER COLUMN reported_total_amount TYPE NUMERIC USING reported_total_amount::NUMERIC;
ALTER TABLE warehouse.fact_order_item
    ALTER COLUMN quantity TYPE NUMERIC USING quantity::NUMERIC;
ALTER TABLE warehouse.agg_monthly_product_demand
    ALTER COLUMN quantity_sold TYPE NUMERIC USING quantity_sold::NUMERIC;
ALTER TABLE warehouse.agg_monthly_order_sales
    ALTER COLUMN sales_amount TYPE NUMERIC USING sales_amount::NUMERIC;

CREATE INDEX IF NOT EXISTS fact_order_item_order_id_idx ON warehouse.fact_order_item(order_id);
CREATE INDEX IF NOT EXISTS fact_order_item_product_id_idx ON warehouse.fact_order_item(product_id);
CREATE INDEX IF NOT EXISTS fact_order_item_order_date_idx ON warehouse.fact_order_item(order_date);
CREATE INDEX IF NOT EXISTS fact_inventory_snapshot_product_id_idx ON warehouse.fact_inventory_snapshot(product_id);
CREATE INDEX IF NOT EXISTS fact_stock_movement_product_date_idx ON warehouse.fact_stock_movement(product_id, movement_date);
CREATE INDEX IF NOT EXISTS agg_monthly_product_demand_product_idx ON warehouse.agg_monthly_product_demand(product_id);
CREATE INDEX IF NOT EXISTS agg_monthly_product_movement_product_idx ON warehouse.agg_monthly_product_movement(product_id);
CREATE INDEX IF NOT EXISTS agg_annual_stock_in_product_idx ON warehouse.agg_annual_stock_in(product_id);
CREATE INDEX IF NOT EXISTS dim_product_batch_id_idx ON warehouse.dim_product(batch_id);
CREATE INDEX IF NOT EXISTS dim_order_batch_id_idx ON warehouse.dim_order(batch_id);
CREATE INDEX IF NOT EXISTS fact_order_item_batch_id_idx ON warehouse.fact_order_item(batch_id);
CREATE INDEX IF NOT EXISTS fact_inventory_snapshot_batch_id_idx ON warehouse.fact_inventory_snapshot(batch_id);
CREATE INDEX IF NOT EXISTS fact_stock_movement_batch_id_idx ON warehouse.fact_stock_movement(batch_id);
CREATE INDEX IF NOT EXISTS agg_monthly_product_demand_batch_id_idx ON warehouse.agg_monthly_product_demand(batch_id);
CREATE INDEX IF NOT EXISTS agg_monthly_order_sales_batch_id_idx ON warehouse.agg_monthly_order_sales(batch_id);
CREATE INDEX IF NOT EXISTS agg_monthly_product_movement_batch_id_idx ON warehouse.agg_monthly_product_movement(batch_id);
CREATE INDEX IF NOT EXISTS agg_annual_stock_in_batch_id_idx ON warehouse.agg_annual_stock_in(batch_id);
