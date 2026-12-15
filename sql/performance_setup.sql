
CREATE SCHEMA IF NOT EXISTS performance;

-- Composite index

CREATE INDEX IF NOT EXISTS idx_d9_orders_customer_date
ON warehouse.fact_orders (
    customer_key,
    purchase_date_key
);

-- Partial index

CREATE INDEX IF NOT EXISTS idx_d9_canceled_orders
ON warehouse.fact_orders (
    purchase_date_key
)
WHERE order_status = 'canceled';

-- Covering index

CREATE INDEX IF NOT EXISTS idx_d9_sales_product_cover
ON warehouse.fact_sales (
    product_key,
    date_key
)
INCLUDE (
    price,
    freight_value
);

-- Composite covering index

CREATE INDEX IF NOT EXISTS idx_d9_payments_customer_date
ON warehouse.fact_payments (
    customer_key,
    date_key
)
INCLUDE (
    payment_value
);

-- Materialized view: daily sales

CREATE MATERIALIZED VIEW IF NOT EXISTS
performance.mv_daily_sales AS

SELECT
    date_key,
    COUNT(*) AS total_items,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(price) AS product_value,
    SUM(freight_value) AS freight_value,
    SUM(total_item_value) AS total_value
FROM warehouse.fact_sales
GROUP BY date_key;

CREATE UNIQUE INDEX IF NOT EXISTS
idx_d9_mv_daily_sales_date
ON performance.mv_daily_sales(date_key);

-- Materialized view: product performance

CREATE MATERIALIZED VIEW IF NOT EXISTS
performance.mv_product_sales AS

SELECT
    p.product_key,
    p.product_id,
    p.category_name_english,
    COUNT(s.sales_key) AS total_items,
    SUM(s.price) AS product_value,
    SUM(s.freight_value) AS freight_value,
    SUM(s.total_item_value) AS total_value
FROM warehouse.dim_product p
JOIN warehouse.fact_sales s
    ON p.product_key = s.product_key
GROUP BY
    p.product_key,
    p.product_id,
    p.category_name_english;

CREATE UNIQUE INDEX IF NOT EXISTS
idx_d9_mv_product_sales_key
ON performance.mv_product_sales(product_key);

-- Partitioning demonstration

CREATE TABLE IF NOT EXISTS
performance.fact_sales_partitioned (
    sales_key BIGINT NOT NULL,
    order_id VARCHAR(32) NOT NULL,
    order_item_id INTEGER NOT NULL,
    customer_key BIGINT NOT NULL,
    product_key BIGINT NOT NULL,
    seller_key BIGINT NOT NULL,
    date_key INTEGER NOT NULL,
    shipping_limit_date TIMESTAMP NOT NULL,
    price NUMERIC(12,2) NOT NULL,
    freight_value NUMERIC(12,2) NOT NULL,
    total_item_value NUMERIC(13,2)
        GENERATED ALWAYS AS (
            price + freight_value
        ) STORED,
    PRIMARY KEY (date_key, sales_key)
)
PARTITION BY RANGE (date_key);

CREATE TABLE IF NOT EXISTS
performance.fact_sales_2016
PARTITION OF performance.fact_sales_partitioned
FOR VALUES FROM (20160101) TO (20170101);

CREATE TABLE IF NOT EXISTS
performance.fact_sales_2017
PARTITION OF performance.fact_sales_partitioned
FOR VALUES FROM (20170101) TO (20180101);

CREATE TABLE IF NOT EXISTS
performance.fact_sales_2018
PARTITION OF performance.fact_sales_partitioned
FOR VALUES FROM (20180101) TO (20190101);

CREATE TABLE IF NOT EXISTS
performance.fact_sales_default
PARTITION OF performance.fact_sales_partitioned
DEFAULT;

-- Equivalent unpartitioned comparison table

CREATE TABLE IF NOT EXISTS
performance.fact_sales_unpartitioned (
    LIKE performance.fact_sales_partitioned
    INCLUDING ALL
);

-- Rebuild only Day 9 analytical copies

TRUNCATE TABLE
    performance.fact_sales_partitioned,
    performance.fact_sales_unpartitioned;

INSERT INTO performance.fact_sales_partitioned (
    sales_key,
    order_id,
    order_item_id,
    customer_key,
    product_key,
    seller_key,
    date_key,
    shipping_limit_date,
    price,
    freight_value
)
SELECT
    sales_key,
    order_id,
    order_item_id,
    customer_key,
    product_key,
    seller_key,
    date_key,
    shipping_limit_date,
    price,
    freight_value
FROM warehouse.fact_sales;

INSERT INTO performance.fact_sales_unpartitioned (
    sales_key,
    order_id,
    order_item_id,
    customer_key,
    product_key,
    seller_key,
    date_key,
    shipping_limit_date,
    price,
    freight_value
)
SELECT
    sales_key,
    order_id,
    order_item_id,
    customer_key,
    product_key,
    seller_key,
    date_key,
    shipping_limit_date,
    price,
    freight_value
FROM warehouse.fact_sales;

REFRESH MATERIALIZED VIEW
performance.mv_daily_sales;

REFRESH MATERIALIZED VIEW
performance.mv_product_sales;

ANALYZE warehouse.fact_orders;
ANALYZE warehouse.fact_sales;
ANALYZE warehouse.fact_payments;

ANALYZE performance.fact_sales_partitioned;
ANALYZE performance.fact_sales_unpartitioned;
ANALYZE performance.mv_daily_sales;
ANALYZE performance.mv_product_sales;

