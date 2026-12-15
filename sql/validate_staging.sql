
\echo '============================================================'
\echo 'STAGING DATA QUALITY VALIDATION'
\echo '============================================================'

BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- ==========================================
-- 1. RECORD COUNT VALIDATION
-- ==========================================

\echo '1. RECORD COUNT VALIDATION'

WITH checks AS (
    SELECT 'customers' AS table_name,
           99441 AS expected,
           COUNT(*) AS actual
    FROM staging.customers

    UNION ALL
    SELECT 'orders', 99441, COUNT(*)
    FROM staging.orders

    UNION ALL
    SELECT 'products', 32951, COUNT(*)
    FROM staging.products

    UNION ALL
    SELECT 'sellers', 3095, COUNT(*)
    FROM staging.sellers

    UNION ALL
    SELECT 'order_items', 112650, COUNT(*)
    FROM staging.order_items

    UNION ALL
    SELECT 'payments', 103886, COUNT(*)
    FROM staging.payments

    UNION ALL
    SELECT 'reviews', 99224, COUNT(*)
    FROM staging.reviews

    UNION ALL
    SELECT 'geolocation', 1000163, COUNT(*)
    FROM staging.geolocation

    UNION ALL
    SELECT 'category_translation', 71, COUNT(*)
    FROM staging.category_translation
)

SELECT *,
       actual - expected AS difference,
       CASE
           WHEN actual = expected THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 2. PRIMARY KEY VALIDATION
-- ==========================================

\echo '2. PRIMARY KEY VALIDATION'

WITH checks AS (
    SELECT 'customers' AS table_name,
           COUNT(*) - COUNT(DISTINCT customer_id)
           AS duplicate_keys
    FROM staging.customers

    UNION ALL
    SELECT 'orders',
           COUNT(*) - COUNT(DISTINCT order_id)
    FROM staging.orders

    UNION ALL
    SELECT 'products',
           COUNT(*) - COUNT(DISTINCT product_id)
    FROM staging.products

    UNION ALL
    SELECT 'sellers',
           COUNT(*) - COUNT(DISTINCT seller_id)
    FROM staging.sellers

    UNION ALL
    SELECT 'order_items',
           COUNT(*) -
           COUNT(DISTINCT (order_id, order_item_id))
    FROM staging.order_items

    UNION ALL
    SELECT 'payments',
           COUNT(*) -
           COUNT(DISTINCT (order_id, payment_sequential))
    FROM staging.payments

    UNION ALL
    SELECT 'reviews',
           COUNT(*) -
           COUNT(DISTINCT (review_id, order_id))
    FROM staging.reviews

    UNION ALL
    SELECT 'category_translation',
           COUNT(*) -
           COUNT(DISTINCT product_category_name)
    FROM staging.category_translation
)

SELECT *,
       CASE
           WHEN duplicate_keys = 0 THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 3. FOREIGN KEY VALIDATION
-- ==========================================

\echo '3. FOREIGN KEY VALIDATION'

WITH checks AS (
    SELECT 'orders -> customers' AS relationship,
           COUNT(*) AS orphan_records
    FROM staging.orders o
    LEFT JOIN staging.customers c
        ON o.customer_id = c.customer_id
    WHERE c.customer_id IS NULL

    UNION ALL
    SELECT 'order_items -> orders', COUNT(*)
    FROM staging.order_items i
    LEFT JOIN staging.orders o
        ON i.order_id = o.order_id
    WHERE o.order_id IS NULL

    UNION ALL
    SELECT 'order_items -> products', COUNT(*)
    FROM staging.order_items i
    LEFT JOIN staging.products p
        ON i.product_id = p.product_id
    WHERE p.product_id IS NULL

    UNION ALL
    SELECT 'order_items -> sellers', COUNT(*)
    FROM staging.order_items i
    LEFT JOIN staging.sellers s
        ON i.seller_id = s.seller_id
    WHERE s.seller_id IS NULL

    UNION ALL
    SELECT 'payments -> orders', COUNT(*)
    FROM staging.payments p
    LEFT JOIN staging.orders o
        ON p.order_id = o.order_id
    WHERE o.order_id IS NULL

    UNION ALL
    SELECT 'reviews -> orders', COUNT(*)
    FROM staging.reviews r
    LEFT JOIN staging.orders o
        ON r.order_id = o.order_id
    WHERE o.order_id IS NULL
)

SELECT *,
       CASE
           WHEN orphan_records = 0 THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 4. MONETARY RECONCILIATION
-- ==========================================

\echo '4. MONETARY RECONCILIATION (BRL)'

WITH checks AS (
    SELECT 'Total item price' AS metric,
           13591643.70 AS expected,
           SUM(price) AS actual
    FROM staging.order_items

    UNION ALL
    SELECT 'Total freight value',
           2251909.54,
           SUM(freight_value)
    FROM staging.order_items

    UNION ALL
    SELECT 'Total payment value',
           16008872.12,
           SUM(payment_value)
    FROM staging.payments
)

SELECT *,
       actual - expected AS difference,
       CASE
           WHEN actual = expected THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 5. NULL VALUE PRESERVATION
-- ==========================================

\echo '5. NULL VALUE PRESERVATION'

WITH checks AS (
    SELECT 'Missing approval timestamp' AS metric,
           160 AS expected,
           COUNT(*) AS actual
    FROM staging.orders
    WHERE order_approved_at IS NULL

    UNION ALL
    SELECT 'Missing carrier delivery', 1783, COUNT(*)
    FROM staging.orders
    WHERE order_delivered_carrier_date IS NULL

    UNION ALL
    SELECT 'Missing customer delivery', 2965, COUNT(*)
    FROM staging.orders
    WHERE order_delivered_customer_date IS NULL

    UNION ALL
    SELECT 'Missing product category', 610, COUNT(*)
    FROM staging.products
    WHERE product_category_name IS NULL

    UNION ALL
    SELECT 'Missing product weight', 2, COUNT(*)
    FROM staging.products
    WHERE product_weight_g IS NULL

    UNION ALL
    SELECT 'Missing review title', 87656, COUNT(*)
    FROM staging.reviews
    WHERE review_comment_title IS NULL

    UNION ALL
    SELECT 'Missing review message', 58247, COUNT(*)
    FROM staging.reviews
    WHERE review_comment_message IS NULL
)

SELECT *,
       CASE
           WHEN actual = expected THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 6. BUSINESS RULE VALIDATION
-- ==========================================

\echo '6. BUSINESS RULE VALIDATION'

WITH checks AS (
    SELECT 'Negative item prices' AS metric,
           0 AS expected,
           COUNT(*) AS actual
    FROM staging.order_items
    WHERE price < 0

    UNION ALL
    SELECT 'Negative freight values', 0, COUNT(*)
    FROM staging.order_items
    WHERE freight_value < 0

    UNION ALL
    SELECT 'Negative payment values', 0, COUNT(*)
    FROM staging.payments
    WHERE payment_value < 0

    UNION ALL
    SELECT 'Invalid review scores', 0, COUNT(*)
    FROM staging.reviews
    WHERE review_score NOT BETWEEN 1 AND 5

    UNION ALL
    SELECT 'Zero payment records', 9, COUNT(*)
    FROM staging.payments
    WHERE payment_value = 0

    UNION ALL
    SELECT 'Orders without items', 775, COUNT(*)
    FROM staging.orders o
    WHERE NOT EXISTS (
        SELECT 1
        FROM staging.order_items i
        WHERE i.order_id = o.order_id
    )

    UNION ALL
    SELECT 'Orders without payments', 1, COUNT(*)
    FROM staging.orders o
    WHERE NOT EXISTS (
        SELECT 1
        FROM staging.payments p
        WHERE p.order_id = o.order_id
    )

    UNION ALL
    SELECT 'Orders without reviews', 768, COUNT(*)
    FROM staging.orders o
    WHERE NOT EXISTS (
        SELECT 1
        FROM staging.reviews r
        WHERE r.order_id = o.order_id
    )
)

SELECT *,
       CASE
           WHEN actual = expected THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 7. GEOLOCATION VALIDATION
-- ==========================================

\echo '7. GEOLOCATION VALIDATION'

WITH checks AS (
    SELECT 'Original geolocation records' AS metric,
           1000163 AS expected,
           COUNT(*) AS actual
    FROM staging.geolocation

    UNION ALL
    SELECT 'Duplicate geolocation records',
           261831,
           COUNT(*) - COUNT(DISTINCT (
               geolocation_zip_code_prefix,
               geolocation_lat,
               geolocation_lng,
               geolocation_city,
               geolocation_state
           ))
    FROM staging.geolocation

    UNION ALL
    SELECT 'Unique ZIP prefixes',
           19015,
           COUNT(DISTINCT geolocation_zip_code_prefix)
    FROM staging.geolocation

    UNION ALL
    SELECT 'Invalid global coordinates', 0, COUNT(*)
    FROM staging.geolocation
    WHERE geolocation_lat NOT BETWEEN -90 AND 90
       OR geolocation_lng NOT BETWEEN -180 AND 180
)

SELECT *,
       CASE
           WHEN actual = expected THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 8. ZIP CODE VALIDATION
-- ==========================================

\echo '8. ZIP CODE VALIDATION'

WITH checks AS (
    SELECT 'Invalid customer ZIP codes' AS metric,
           0 AS expected,
           COUNT(*) AS actual
    FROM staging.customers
    WHERE customer_zip_code_prefix !~ '^[0-9]{5}$'

    UNION ALL
    SELECT 'Invalid seller ZIP codes', 0, COUNT(*)
    FROM staging.sellers
    WHERE seller_zip_code_prefix !~ '^[0-9]{5}$'

    UNION ALL
    SELECT 'Invalid geolocation ZIP codes', 0, COUNT(*)
    FROM staging.geolocation
    WHERE geolocation_zip_code_prefix !~ '^[0-9]{5}$'

    UNION ALL
    SELECT 'Customer ZIP codes with leading zeros',
           23995,
           COUNT(*)
    FROM staging.customers
    WHERE customer_zip_code_prefix LIKE '0%'
)

SELECT *,
       CASE
           WHEN actual = expected THEN 'PASSED'
           ELSE 'FAILED'
       END AS status
FROM checks;


-- ==========================================
-- 9. DATABASE STORAGE ANALYSIS
-- ==========================================

\echo '9. DATABASE STORAGE ANALYSIS'

SELECT
    tablename,
    pg_size_pretty(
        pg_table_size(
            format('%I.%I', schemaname, tablename)::regclass
        )
    ) AS table_size,
    pg_size_pretty(
        pg_indexes_size(
            format('%I.%I', schemaname, tablename)::regclass
        )
    ) AS index_size,
    pg_size_pretty(
        pg_total_relation_size(
            format('%I.%I', schemaname, tablename)::regclass
        )
    ) AS total_size
FROM pg_tables
WHERE schemaname = 'staging'
ORDER BY pg_total_relation_size(
    format('%I.%I', schemaname, tablename)::regclass
) DESC;

COMMIT;

\echo '============================================================'
\echo 'STAGING VALIDATION QUERIES COMPLETED'
\echo 'Review all validation statuses above'
\echo '============================================================'

