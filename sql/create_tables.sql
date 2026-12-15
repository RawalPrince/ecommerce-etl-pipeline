
-- =============================================
-- E-COMMERCE DATA ENGINEERING PROJECT
-- Database: ecommerce_dw
-- Layer: Staging
-- =============================================

CREATE SCHEMA IF NOT EXISTS staging;

-- =============================================
-- 1. CUSTOMERS TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id VARCHAR(32) PRIMARY KEY,
    customer_unique_id VARCHAR(32) NOT NULL,
    customer_zip_code_prefix VARCHAR(5) NOT NULL,
    customer_city VARCHAR(100) NOT NULL,
    customer_state CHAR(2) NOT NULL
);

-- =============================================
-- 2. ORDERS TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.orders (
    order_id VARCHAR(32) PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP NOT NULL,

    FOREIGN KEY (customer_id)
        REFERENCES staging.customers(customer_id)
);

-- =============================================
-- 3. PRODUCTS TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.products (
    product_id VARCHAR(32) PRIMARY KEY,
    product_category_name VARCHAR(100),
    product_name_lenght INTEGER,
    product_description_lenght INTEGER,
    product_photos_qty INTEGER,
    product_weight_g NUMERIC(12,2),
    product_length_cm NUMERIC(10,2),
    product_height_cm NUMERIC(10,2),
    product_width_cm NUMERIC(10,2)
);

-- =============================================
-- 4. SELLERS TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.sellers (
    seller_id VARCHAR(32) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(5) NOT NULL,
    seller_city VARCHAR(100) NOT NULL,
    seller_state CHAR(2) NOT NULL
);

-- =============================================
-- 5. ORDER ITEMS TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.order_items (
    order_id VARCHAR(32) NOT NULL,
    order_item_id INTEGER NOT NULL,
    product_id VARCHAR(32) NOT NULL,
    seller_id VARCHAR(32) NOT NULL,
    shipping_limit_date TIMESTAMP NOT NULL,
    price NUMERIC(12,2) NOT NULL,
    freight_value NUMERIC(12,2) NOT NULL,

    PRIMARY KEY (order_id, order_item_id),

    FOREIGN KEY (order_id)
        REFERENCES staging.orders(order_id),

    FOREIGN KEY (product_id)
        REFERENCES staging.products(product_id),

    FOREIGN KEY (seller_id)
        REFERENCES staging.sellers(seller_id),

    CHECK (price >= 0),
    CHECK (freight_value >= 0)
);

-- =============================================
-- 6. PAYMENTS TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.payments (
    order_id VARCHAR(32) NOT NULL,
    payment_sequential INTEGER NOT NULL,
    payment_type VARCHAR(30) NOT NULL,
    payment_installments INTEGER NOT NULL,
    payment_value NUMERIC(12,2) NOT NULL,

    PRIMARY KEY (order_id, payment_sequential),

    FOREIGN KEY (order_id)
        REFERENCES staging.orders(order_id),

    CHECK (payment_value >= 0)
);

-- =============================================
-- 7. REVIEWS TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.reviews (
    review_id VARCHAR(32) NOT NULL,
    order_id VARCHAR(32) NOT NULL,
    review_score SMALLINT NOT NULL,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP NOT NULL,
    review_answer_timestamp TIMESTAMP NOT NULL,

    PRIMARY KEY (review_id, order_id),

    FOREIGN KEY (order_id)
        REFERENCES staging.orders(order_id),

    CHECK (review_score BETWEEN 1 AND 5)
);

-- =============================================
-- 8. GEOLOCATION TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.geolocation (
    geolocation_zip_code_prefix VARCHAR(5) NOT NULL,
    geolocation_lat DOUBLE PRECISION NOT NULL,
    geolocation_lng DOUBLE PRECISION NOT NULL,
    geolocation_city VARCHAR(150) NOT NULL,
    geolocation_state CHAR(2) NOT NULL
);

-- =============================================
-- 9. CATEGORY TRANSLATION TABLE
-- =============================================

CREATE TABLE IF NOT EXISTS staging.category_translation (
    product_category_name VARCHAR(100) PRIMARY KEY,
    product_category_name_english VARCHAR(100) NOT NULL
);




-- =============================================
-- WAREHOUSE LAYER
-- =============================================

CREATE SCHEMA IF NOT EXISTS warehouse;

-- =============================================
-- DIMENSION TABLES
-- =============================================

-- 1. Geolocation Dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_geolocation (
    geolocation_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    zip_code_prefix VARCHAR(5) UNIQUE NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    city VARCHAR(150),
    state CHAR(2),

    CHECK (latitude BETWEEN -90 AND 90),
    CHECK (longitude BETWEEN -180 AND 180)
);


-- 2. Customer Dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_customer (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id VARCHAR(32) UNIQUE NOT NULL,
    customer_unique_id VARCHAR(32) NOT NULL,
    zip_code_prefix VARCHAR(5),
    city VARCHAR(100),
    state CHAR(2),
    geolocation_key BIGINT,

    FOREIGN KEY (geolocation_key)
        REFERENCES warehouse.dim_geolocation(geolocation_key)
);


-- 3. Product Dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_product (
    product_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id VARCHAR(32) UNIQUE NOT NULL,
    category_name_portuguese VARCHAR(100),
    category_name_english VARCHAR(100) NOT NULL,
    product_name_length INTEGER,
    product_description_length INTEGER,
    product_photos_qty INTEGER,
    product_weight_g NUMERIC(12,2),
    product_length_cm NUMERIC(10,2),
    product_height_cm NUMERIC(10,2),
    product_width_cm NUMERIC(10,2)
);


-- 4. Seller Dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_seller (
    seller_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id VARCHAR(32) UNIQUE NOT NULL,
    zip_code_prefix VARCHAR(5),
    city VARCHAR(100),
    state CHAR(2),
    geolocation_key BIGINT,

    FOREIGN KEY (geolocation_key)
        REFERENCES warehouse.dim_geolocation(geolocation_key)
);


-- 5. Date Dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE UNIQUE NOT NULL,
    day INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(15) NOT NULL,
    quarter INTEGER NOT NULL,
    year INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    day_name VARCHAR(15) NOT NULL,
    week_of_year INTEGER NOT NULL,
    is_weekend BOOLEAN NOT NULL
);


-- =============================================
-- FACT TABLES
-- =============================================

-- 6. Orders Fact Table

CREATE TABLE IF NOT EXISTS warehouse.fact_orders (
    order_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id VARCHAR(32) UNIQUE NOT NULL,
    customer_key BIGINT NOT NULL,
    purchase_date_key INTEGER NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP NOT NULL,
    delivery_days NUMERIC(10,2),
    delivery_delay_days NUMERIC(10,2),

    FOREIGN KEY (customer_key)
        REFERENCES warehouse.dim_customer(customer_key),

    FOREIGN KEY (purchase_date_key)
        REFERENCES warehouse.dim_date(date_key)
);


-- 7. Sales Fact Table

CREATE TABLE IF NOT EXISTS warehouse.fact_sales (
    sales_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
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
        GENERATED ALWAYS AS (price + freight_value) STORED,

    UNIQUE (order_id, order_item_id),

    FOREIGN KEY (order_id)
        REFERENCES warehouse.fact_orders(order_id),

    FOREIGN KEY (customer_key)
        REFERENCES warehouse.dim_customer(customer_key),

    FOREIGN KEY (product_key)
        REFERENCES warehouse.dim_product(product_key),

    FOREIGN KEY (seller_key)
        REFERENCES warehouse.dim_seller(seller_key),

    FOREIGN KEY (date_key)
        REFERENCES warehouse.dim_date(date_key),

    CHECK (price >= 0),
    CHECK (freight_value >= 0)
);


-- 8. Payments Fact Table

CREATE TABLE IF NOT EXISTS warehouse.fact_payments (
    payment_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL,
    customer_key BIGINT NOT NULL,
    date_key INTEGER NOT NULL,
    payment_sequential INTEGER NOT NULL,
    payment_type VARCHAR(30) NOT NULL,
    payment_installments INTEGER NOT NULL,
    payment_value NUMERIC(12,2) NOT NULL,

    UNIQUE (order_id, payment_sequential),

    FOREIGN KEY (order_id)
        REFERENCES warehouse.fact_orders(order_id),

    FOREIGN KEY (customer_key)
        REFERENCES warehouse.dim_customer(customer_key),

    FOREIGN KEY (date_key)
        REFERENCES warehouse.dim_date(date_key),

    CHECK (payment_value >= 0)
);


-- 9. Reviews Fact Table

CREATE TABLE IF NOT EXISTS warehouse.fact_reviews (
    review_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    review_id VARCHAR(32) NOT NULL,
    order_id VARCHAR(32) NOT NULL,
    customer_key BIGINT NOT NULL,
    date_key INTEGER NOT NULL,
    review_score SMALLINT NOT NULL,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP NOT NULL,
    review_answer_timestamp TIMESTAMP NOT NULL,

    UNIQUE (review_id, order_id),

    FOREIGN KEY (order_id)
        REFERENCES warehouse.fact_orders(order_id),

    FOREIGN KEY (customer_key)
        REFERENCES warehouse.dim_customer(customer_key),

    FOREIGN KEY (date_key)
        REFERENCES warehouse.dim_date(date_key),

    CHECK (review_score BETWEEN 1 AND 5)
);



-- =============================================
-- AUDIT LAYER
-- =============================================

CREATE SCHEMA IF NOT EXISTS audit;

-- =============================================
-- 1. PIPELINE EXECUTION LOGS
-- =============================================

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_name VARCHAR(100) NOT NULL,
    start_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    end_time TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL DEFAULT 'RUNNING',

    records_extracted BIGINT DEFAULT 0,
    records_transformed BIGINT DEFAULT 0,
    records_loaded BIGINT DEFAULT 0,
    records_rejected BIGINT DEFAULT 0,

    error_message TEXT,

    CHECK (
        status IN ('RUNNING', 'SUCCESS', 'FAILED')
    )
);


-- =============================================
-- 2. DATA QUALITY LOGS
-- =============================================

CREATE TABLE IF NOT EXISTS audit.data_quality_logs (
    log_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id BIGINT NOT NULL,
    table_name VARCHAR(100) NOT NULL,
    check_name VARCHAR(100) NOT NULL,
    check_type VARCHAR(50) NOT NULL,

    total_records BIGINT,
    failed_records BIGINT,
    status VARCHAR(20) NOT NULL,
    details TEXT,

    checked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    FOREIGN KEY (run_id)
        REFERENCES audit.pipeline_runs(run_id),

    CHECK (
        status IN ('PASSED', 'FAILED', 'WARNING')
    )
);


-- =============================================
-- 3. ERROR LOGS
-- =============================================

CREATE TABLE IF NOT EXISTS audit.error_logs (
    error_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id BIGINT NOT NULL,
    pipeline_stage VARCHAR(20) NOT NULL,
    table_name VARCHAR(100),
    error_type VARCHAR(100),
    error_message TEXT NOT NULL,
    stack_trace TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    FOREIGN KEY (run_id)
        REFERENCES audit.pipeline_runs(run_id),

    CHECK (
        pipeline_stage IN (
            'EXTRACT',
            'TRANSFORM',
            'LOAD',
            'VALIDATION'
        )
    )
);


-- =============================================
-- AUDIT INDEXES
-- =============================================

CREATE INDEX IF NOT EXISTS idx_quality_run_id
    ON audit.data_quality_logs(run_id);

CREATE INDEX IF NOT EXISTS idx_error_run_id
    ON audit.error_logs(run_id);

CREATE INDEX IF NOT EXISTS idx_pipeline_start_time
    ON audit.pipeline_runs(start_time);
