
-- DAY 7: RELIABILITY INFRASTRUCTURE

-- Independent reference dimensions

CREATE TABLE IF NOT EXISTS incremental.dim_geolocation
(LIKE warehouse.dim_geolocation INCLUDING ALL);

CREATE TABLE IF NOT EXISTS incremental.dim_date
(LIKE warehouse.dim_date INCLUDING ALL);

INSERT INTO incremental.dim_geolocation
OVERRIDING SYSTEM VALUE
SELECT *
FROM warehouse.dim_geolocation
ON CONFLICT DO NOTHING;

INSERT INTO incremental.dim_date
SELECT *
FROM warehouse.dim_date
ON CONFLICT DO NOTHING;

SELECT setval(
    pg_get_serial_sequence(
        'incremental.dim_geolocation',
        'geolocation_key'
    ),
    COALESCE(MAX(geolocation_key), 1),
    COUNT(*) > 0
)
FROM incremental.dim_geolocation;

-- Remove cross-schema foreign keys

DO $$
DECLARE
    item RECORD;
BEGIN
    FOR item IN
        SELECT
            conname,
            conrelid::regclass AS table_name
        FROM pg_constraint
        WHERE contype = 'f'
          AND conrelid IN (
              'incremental.dim_customer'::regclass,
              'incremental.fact_orders'::regclass
          )
          AND confrelid IN (
              'warehouse.dim_geolocation'::regclass,
              'warehouse.dim_date'::regclass
          )
    LOOP
        EXECUTE format(
            'ALTER TABLE %s DROP CONSTRAINT %I',
            item.table_name,
            item.conname
        );
    END LOOP;
END $$;

ALTER TABLE incremental.dim_customer
DROP CONSTRAINT IF EXISTS fk_inc_customer_geo;

ALTER TABLE incremental.dim_customer
ADD CONSTRAINT fk_inc_customer_geo
FOREIGN KEY (geolocation_key)
REFERENCES incremental.dim_geolocation(geolocation_key);

ALTER TABLE incremental.fact_orders
DROP CONSTRAINT IF EXISTS fk_inc_order_date;

ALTER TABLE incremental.fact_orders
ADD CONSTRAINT fk_inc_order_date
FOREIGN KEY (purchase_date_key)
REFERENCES incremental.dim_date(date_key);

-- Versioned source event stream

CREATE TABLE IF NOT EXISTS incremental.reliability_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_key VARCHAR(150) NOT NULL UNIQUE,
    entity_type VARCHAR(20) NOT NULL
        CHECK (entity_type IN ('CUSTOMER', 'ORDER')),
    business_key VARCHAR(32) NOT NULL,
    source_version BIGINT NOT NULL
        CHECK (source_version > 0),
    payload JSONB NOT NULL,
    arrived_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp()
);

-- Last accepted source version for each business record

CREATE TABLE IF NOT EXISTS incremental.entity_versions (
    entity_type VARCHAR(20) NOT NULL,
    business_key VARCHAR(32) NOT NULL,
    source_version BIGINT NOT NULL,
    payload JSONB NOT NULL,
    last_event_id BIGINT NOT NULL
        REFERENCES incremental.reliability_events(event_id),
    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),
    PRIMARY KEY (entity_type, business_key)
);

-- Durable event processing outcomes

CREATE TABLE IF NOT EXISTS incremental.event_outcomes (
    event_id BIGINT PRIMARY KEY
        REFERENCES incremental.reliability_events(event_id),
    run_id BIGINT NOT NULL
        REFERENCES audit.pipeline_runs(run_id),
    status VARCHAR(20) NOT NULL CHECK (
        status IN (
            'APPLIED',
            'STALE',
            'DUPLICATE',
            'DEFERRED',
            'REJECTED'
        )
    ),
    reason TEXT,
    attempts INTEGER NOT NULL DEFAULT 1,
    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp()
);

-- Quarantine and deferred event storage

CREATE TABLE IF NOT EXISTS incremental.quarantine (
    event_id BIGINT PRIMARY KEY
        REFERENCES incremental.reliability_events(event_id),
    status VARCHAR(20) NOT NULL CHECK (
        status IN ('DEFERRED', 'REJECTED', 'RESOLVED')
    ),
    reason TEXT NOT NULL,
    payload JSONB NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 1,
    first_seen_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),
    last_seen_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp()
);

-- Reliability batch metrics

CREATE TABLE IF NOT EXISTS incremental.reliability_metrics (
    run_id BIGINT PRIMARY KEY
        REFERENCES audit.pipeline_runs(run_id),
    low_watermark BIGINT NOT NULL,
    high_watermark BIGINT NOT NULL,
    new_events BIGINT NOT NULL,
    retried_events BIGINT NOT NULL,
    applied BIGINT NOT NULL,
    stale BIGINT NOT NULL,
    duplicates BIGINT NOT NULL,
    deferred BIGINT NOT NULL,
    rejected BIGINT NOT NULL,
    CHECK (high_watermark >= low_watermark),
    CHECK (
        new_events + retried_events =
        applied + stale + duplicates + deferred + rejected
    )
);

INSERT INTO incremental.watermarks (
    pipeline_name,
    last_change_id
)
VALUES ('reliability_incremental', 0)
ON CONFLICT (pipeline_name) DO NOTHING;

CREATE INDEX IF NOT EXISTS idx_reliability_entity
ON incremental.reliability_events (
    entity_type,
    business_key,
    source_version
);

CREATE INDEX IF NOT EXISTS idx_quarantine_status
ON incremental.quarantine(status);

SELECT
    pipeline_name,
    last_change_id
FROM incremental.watermarks
ORDER BY pipeline_name;

