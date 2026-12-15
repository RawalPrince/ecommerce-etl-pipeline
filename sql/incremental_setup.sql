
CREATE SCHEMA IF NOT EXISTS incremental;

-- ============================================================
-- WATERMARK CONTROL TABLE
-- ============================================================

CREATE TABLE IF NOT EXISTS incremental.watermarks (
    pipeline_name VARCHAR(100) PRIMARY KEY,
    last_change_id BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (last_change_id >= 0)
);

INSERT INTO incremental.watermarks (
    pipeline_name,
    last_change_id
)
VALUES ('customer_order_incremental', 0)
ON CONFLICT (pipeline_name) DO NOTHING;


-- ============================================================
-- SIMULATED SOURCE CHANGE TABLE
-- ============================================================

CREATE TABLE IF NOT EXISTS incremental.source_changes (
    change_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_key VARCHAR(150) UNIQUE NOT NULL,
    entity_type VARCHAR(20) NOT NULL,
    business_key VARCHAR(32) NOT NULL,
    payload JSONB NOT NULL,
    source_updated_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),
    CHECK (entity_type IN ('CUSTOMER', 'ORDER'))
);


-- ============================================================
-- INCREMENTAL CUSTOMER DIMENSION
-- ============================================================

CREATE TABLE IF NOT EXISTS incremental.dim_customer (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id VARCHAR(32) UNIQUE NOT NULL,
    customer_unique_id VARCHAR(32) NOT NULL,
    zip_code_prefix VARCHAR(5),
    city VARCHAR(100),
    state CHAR(2),
    geolocation_key BIGINT
        REFERENCES warehouse.dim_geolocation(geolocation_key),
    last_change_id BIGINT NOT NULL DEFAULT 0,
    source_updated_at TIMESTAMPTZ
);


-- ============================================================
-- INCREMENTAL ORDER FACT
-- ============================================================

CREATE TABLE IF NOT EXISTS incremental.fact_orders (
    order_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id VARCHAR(32) UNIQUE NOT NULL,
    customer_key BIGINT NOT NULL
        REFERENCES incremental.dim_customer(customer_key),
    purchase_date_key INTEGER NOT NULL
        REFERENCES warehouse.dim_date(date_key),
    order_status VARCHAR(20) NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP NOT NULL,
    delivery_days NUMERIC(10,2),
    delivery_delay_days NUMERIC(10,2),
    last_change_id BIGINT NOT NULL DEFAULT 0,
    source_updated_at TIMESTAMPTZ
);


-- ============================================================
-- INCREMENTAL AUDIT METRICS
-- ============================================================

CREATE TABLE IF NOT EXISTS incremental.batch_metrics (
    run_id BIGINT PRIMARY KEY
        REFERENCES audit.pipeline_runs(run_id),
    low_watermark BIGINT NOT NULL,
    high_watermark BIGINT NOT NULL,
    extracted_records BIGINT NOT NULL,
    inserted_records BIGINT NOT NULL,
    updated_records BIGINT NOT NULL,
    unchanged_records BIGINT NOT NULL,
    duration_seconds NUMERIC(12,4),
    CHECK (
        extracted_records =
        inserted_records +
        updated_records +
        unchanged_records
    )
);


-- ============================================================
-- INITIAL SNAPSHOT
-- ============================================================

DO $$
BEGIN

    IF NOT EXISTS (
        SELECT 1
        FROM incremental.dim_customer
    ) THEN

        INSERT INTO incremental.dim_customer (
            customer_key,
            customer_id,
            customer_unique_id,
            zip_code_prefix,
            city,
            state,
            geolocation_key
        )
        OVERRIDING SYSTEM VALUE
        SELECT
            customer_key,
            customer_id,
            customer_unique_id,
            zip_code_prefix,
            city,
            state,
            geolocation_key
        FROM warehouse.dim_customer;

        PERFORM setval(
            pg_get_serial_sequence(
                'incremental.dim_customer',
                'customer_key'
            ),
            COALESCE(
                (SELECT MAX(customer_key)
                 FROM incremental.dim_customer),
                1
            ),
            EXISTS (
                SELECT 1
                FROM incremental.dim_customer
            )
        );

    END IF;


    IF NOT EXISTS (
        SELECT 1
        FROM incremental.fact_orders
    ) THEN

        INSERT INTO incremental.fact_orders (
            order_key,
            order_id,
            customer_key,
            purchase_date_key,
            order_status,
            order_purchase_timestamp,
            order_approved_at,
            order_delivered_carrier_date,
            order_delivered_customer_date,
            order_estimated_delivery_date,
            delivery_days,
            delivery_delay_days
        )
        OVERRIDING SYSTEM VALUE
        SELECT
            o.order_key,
            o.order_id,
            ic.customer_key,
            o.purchase_date_key,
            o.order_status,
            o.order_purchase_timestamp,
            o.order_approved_at,
            o.order_delivered_carrier_date,
            o.order_delivered_customer_date,
            o.order_estimated_delivery_date,
            o.delivery_days,
            o.delivery_delay_days
        FROM warehouse.fact_orders o
        JOIN warehouse.dim_customer wc
            ON o.customer_key = wc.customer_key
        JOIN incremental.dim_customer ic
            ON wc.customer_id = ic.customer_id;

        PERFORM setval(
            pg_get_serial_sequence(
                'incremental.fact_orders',
                'order_key'
            ),
            COALESCE(
                (SELECT MAX(order_key)
                 FROM incremental.fact_orders),
                1
            ),
            EXISTS (
                SELECT 1
                FROM incremental.fact_orders
            )
        );

    END IF;

END $$;


CREATE INDEX IF NOT EXISTS idx_inc_orders_customer
ON incremental.fact_orders(customer_key);

CREATE INDEX IF NOT EXISTS idx_inc_orders_date
ON incremental.fact_orders(purchase_date_key);

CREATE INDEX IF NOT EXISTS idx_inc_changes_entity
ON incremental.source_changes(entity_type, change_id);


SELECT
    'Customer dimension' AS table_name,
    COUNT(*) AS records
FROM incremental.dim_customer

UNION ALL

SELECT
    'Order fact',
    COUNT(*)
FROM incremental.fact_orders;

