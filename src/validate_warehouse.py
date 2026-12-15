import time
from decimal import Decimal

from psycopg2 import sql

if __package__:
    from .database import get_engine
    from .load import (
        EXPECTED_WAREHOUSE_COUNTS,
        setup_logging,
        logger
    )
else:
    from database import get_engine
    from load import (
        EXPECTED_WAREHOUSE_COUNTS,
        setup_logging,
        logger
    )


# ==========================================
# VALIDATION ENGINE
# ==========================================

def run_check(cursor, results, name, query, expected=0):

    start = time.perf_counter()

    cursor.execute(query)
    actual = cursor.fetchone()[0]

    passed = actual == expected

    results.append({
        "check": name,
        "expected": expected,
        "actual": actual,
        "status": "PASSED" if passed else "FAILED"
    })

    message = (
        f"{'PASSED' if passed else 'FAILED'} | "
        f"{name} | Expected: {expected} | "
        f"Actual: {actual} | "
        f"Duration: {time.perf_counter() - start:.3f}s"
    )

    if passed:
        logger.info(message)
    else:
        logger.error(message)


# ==========================================
# 1. WAREHOUSE RECORD COUNTS
# ==========================================

def validate_record_counts(cursor, results):

    logger.info("SECTION 1: RECORD COUNTS")

    for table, expected in EXPECTED_WAREHOUSE_COUNTS.items():

        query = sql.SQL(
            "SELECT COUNT(*) FROM {}"
        ).format(
            sql.Identifier("warehouse", table)
        )

        run_check(
            cursor,
            results,
            f"{table} record count",
            query,
            expected
        )


# ==========================================
# 2. DIMENSION ROW-LEVEL VALIDATION
# ==========================================

def validate_dimensions(cursor, results):

    logger.info("SECTION 2: DIMENSION RECONCILIATION")

    run_check(cursor, results, "Customer row mismatches", """
        SELECT COUNT(*)
        FROM staging.customers s
        FULL OUTER JOIN warehouse.dim_customer w
            ON s.customer_id = w.customer_id
        WHERE s.customer_id IS NULL
           OR w.customer_id IS NULL
           OR s.customer_unique_id
                IS DISTINCT FROM w.customer_unique_id
           OR s.customer_zip_code_prefix
                IS DISTINCT FROM w.zip_code_prefix
           OR LOWER(TRIM(s.customer_city))
                IS DISTINCT FROM w.city
           OR UPPER(TRIM(s.customer_state))
                IS DISTINCT FROM w.state;
    """)

    run_check(cursor, results, "Seller row mismatches", """
        SELECT COUNT(*)
        FROM staging.sellers s
        FULL OUTER JOIN warehouse.dim_seller w
            ON s.seller_id = w.seller_id
        WHERE s.seller_id IS NULL
           OR w.seller_id IS NULL
           OR s.seller_zip_code_prefix
                IS DISTINCT FROM w.zip_code_prefix
           OR LOWER(TRIM(s.seller_city))
                IS DISTINCT FROM w.city
           OR UPPER(TRIM(s.seller_state))
                IS DISTINCT FROM w.state;
    """)

    run_check(cursor, results, "Product row mismatches", """
        SELECT COUNT(*)
        FROM staging.products s
        FULL OUTER JOIN warehouse.dim_product w
            ON s.product_id = w.product_id
        WHERE s.product_id IS NULL
           OR w.product_id IS NULL
           OR LOWER(TRIM(s.product_category_name))
                IS DISTINCT FROM w.category_name_portuguese
           OR s.product_name_lenght
                IS DISTINCT FROM w.product_name_length
           OR s.product_description_lenght
                IS DISTINCT FROM w.product_description_length
           OR s.product_photos_qty
                IS DISTINCT FROM w.product_photos_qty
           OR s.product_weight_g
                IS DISTINCT FROM w.product_weight_g
           OR s.product_length_cm
                IS DISTINCT FROM w.product_length_cm
           OR s.product_height_cm
                IS DISTINCT FROM w.product_height_cm
           OR s.product_width_cm
                IS DISTINCT FROM w.product_width_cm;
    """)

    run_check(cursor, results, "Category translation mismatches", """
        SELECT COUNT(*)
        FROM warehouse.dim_product p
        LEFT JOIN staging.category_translation t
            ON p.category_name_portuguese =
               LOWER(TRIM(t.product_category_name))
        WHERE p.category_name_english IS DISTINCT FROM
            CASE
                WHEN p.category_name_portuguese =
                    'pc_gamer'
                THEN 'gaming_pc'

                WHEN p.category_name_portuguese =
                    'portateis_cozinha_e_preparadores_de_alimentos'
                THEN 'portable_kitchen_and_food_preparation'

                ELSE COALESCE(
                    LOWER(TRIM(t.product_category_name_english)),
                    'unknown'
                )
            END;
    """)

    run_check(cursor, results, "Customer geography mismatches", """
        SELECT COUNT(*)
        FROM warehouse.dim_customer c
        LEFT JOIN warehouse.dim_geolocation g
            ON c.zip_code_prefix = g.zip_code_prefix
        WHERE c.geolocation_key
            IS DISTINCT FROM g.geolocation_key;
    """)

    run_check(cursor, results, "Seller geography mismatches", """
        SELECT COUNT(*)
        FROM warehouse.dim_seller s
        LEFT JOIN warehouse.dim_geolocation g
            ON s.zip_code_prefix = g.zip_code_prefix
        WHERE s.geolocation_key
            IS DISTINCT FROM g.geolocation_key;
    """)

    run_check(cursor, results, "Invalid Brazil coordinates", """
        SELECT COUNT(*)
        FROM warehouse.dim_geolocation
        WHERE latitude NOT BETWEEN -34 AND 6
           OR longitude NOT BETWEEN -74 AND -28;
    """)

    run_check(cursor, results, "Invalid date attributes", """
        SELECT COUNT(*)
        FROM warehouse.dim_date
        WHERE date_key IS DISTINCT FROM
                TO_CHAR(full_date, 'YYYYMMDD')::INTEGER
           OR day IS DISTINCT FROM
                EXTRACT(DAY FROM full_date)::INTEGER
           OR month IS DISTINCT FROM
                EXTRACT(MONTH FROM full_date)::INTEGER
           OR year IS DISTINCT FROM
                EXTRACT(YEAR FROM full_date)::INTEGER
           OR quarter IS DISTINCT FROM
                EXTRACT(QUARTER FROM full_date)::INTEGER
           OR day_of_week IS DISTINCT FROM
                EXTRACT(ISODOW FROM full_date)::INTEGER
           OR week_of_year IS DISTINCT FROM
                EXTRACT(WEEK FROM full_date)::INTEGER
           OR is_weekend IS DISTINCT FROM
                (EXTRACT(ISODOW FROM full_date) >= 6);
    """)

    run_check(cursor, results, "Missing calendar dates", """
        SELECT COUNT(*)
        FROM GENERATE_SERIES(
            DATE '2016-01-01',
            DATE '2018-12-31',
            INTERVAL '1 day'
        ) AS calendar(calendar_date)
        LEFT JOIN warehouse.dim_date d
            ON calendar.calendar_date::DATE = d.full_date
        WHERE d.date_key IS NULL;
    """)


# ==========================================
# 3. FACT ROW-LEVEL VALIDATION
# ==========================================

def validate_fact_rows(cursor, results):

    logger.info("SECTION 3: FACT ROW RECONCILIATION")

    run_check(cursor, results, "Order row mismatches", """
        SELECT COUNT(*)
        FROM staging.orders s
        FULL OUTER JOIN warehouse.fact_orders w
            ON s.order_id = w.order_id
        LEFT JOIN warehouse.dim_customer c
            ON w.customer_key = c.customer_key
        WHERE s.order_id IS NULL
           OR w.order_id IS NULL
           OR s.customer_id
                IS DISTINCT FROM c.customer_id
           OR LOWER(TRIM(s.order_status))
                IS DISTINCT FROM w.order_status
           OR s.order_purchase_timestamp
                IS DISTINCT FROM w.order_purchase_timestamp
           OR s.order_approved_at
                IS DISTINCT FROM w.order_approved_at
           OR s.order_delivered_carrier_date
                IS DISTINCT FROM w.order_delivered_carrier_date
           OR s.order_delivered_customer_date
                IS DISTINCT FROM w.order_delivered_customer_date
           OR s.order_estimated_delivery_date
                IS DISTINCT FROM w.order_estimated_delivery_date
           OR w.purchase_date_key IS DISTINCT FROM
                TO_CHAR(
                    s.order_purchase_timestamp,
                    'YYYYMMDD'
                )::INTEGER;
    """)

    run_check(cursor, results, "Sales row mismatches", """
        SELECT COUNT(*)
        FROM staging.order_items s
        FULL OUTER JOIN warehouse.fact_sales w
            ON s.order_id = w.order_id
           AND s.order_item_id = w.order_item_id
        LEFT JOIN warehouse.dim_product p
            ON w.product_key = p.product_key
        LEFT JOIN warehouse.dim_seller seller
            ON w.seller_key = seller.seller_key
        WHERE s.order_id IS NULL
           OR w.order_id IS NULL
           OR s.product_id
                IS DISTINCT FROM p.product_id
           OR s.seller_id
                IS DISTINCT FROM seller.seller_id
           OR s.shipping_limit_date
                IS DISTINCT FROM w.shipping_limit_date
           OR s.price IS DISTINCT FROM w.price
           OR s.freight_value
                IS DISTINCT FROM w.freight_value
           OR (s.price + s.freight_value)
                IS DISTINCT FROM w.total_item_value;
    """)

    run_check(cursor, results, "Payment row mismatches", """
        SELECT COUNT(*)
        FROM staging.payments s
        FULL OUTER JOIN warehouse.fact_payments w
            ON s.order_id = w.order_id
           AND s.payment_sequential = w.payment_sequential
        WHERE s.order_id IS NULL
           OR w.order_id IS NULL
           OR s.payment_value
                IS DISTINCT FROM w.payment_value
           OR s.payment_installments
                IS DISTINCT FROM w.payment_installments
           OR w.payment_type IS DISTINCT FROM
                CASE
                    WHEN LOWER(TRIM(s.payment_type)) =
                        'not_defined'
                    THEN 'unknown'
                    ELSE LOWER(TRIM(s.payment_type))
                END;
    """)

    run_check(cursor, results, "Review row mismatches", """
        SELECT COUNT(*)
        FROM staging.reviews s
        FULL OUTER JOIN warehouse.fact_reviews w
            ON s.review_id = w.review_id
           AND s.order_id = w.order_id
        WHERE s.review_id IS NULL
           OR w.review_id IS NULL
           OR s.review_score
                IS DISTINCT FROM w.review_score
           OR s.review_creation_date
                IS DISTINCT FROM w.review_creation_date
           OR s.review_answer_timestamp
                IS DISTINCT FROM w.review_answer_timestamp
           OR NULLIF(
                REGEXP_REPLACE(
                    s.review_comment_title,
                    '^[[:space:]]+|[[:space:]]+$',
                    '',
                    'g'
                ), ''
              ) IS DISTINCT FROM w.review_comment_title
           OR NULLIF(
                REGEXP_REPLACE(
                    s.review_comment_message,
                    '^[[:space:]]+|[[:space:]]+$',
                    '',
                    'g'
                ), ''
              ) IS DISTINCT FROM w.review_comment_message;
    """)


# ==========================================
# 4. CROSS-FACT KEY CONSISTENCY
# ==========================================

def validate_fact_relationships(cursor, results):

    logger.info("SECTION 4: FACT RELATIONSHIPS")

    for table in ["fact_sales", "fact_payments"]:

        query = sql.SQL("""
            SELECT COUNT(*)
            FROM {} f
            LEFT JOIN warehouse.fact_orders o
                ON f.order_id = o.order_id
            WHERE o.order_id IS NULL
               OR f.customer_key
                    IS DISTINCT FROM o.customer_key
               OR f.date_key
                    IS DISTINCT FROM o.purchase_date_key
        """).format(
            sql.Identifier("warehouse", table)
        )

        run_check(
            cursor,
            results,
            f"{table} relationship mismatches",
            query
        )

    run_check(cursor, results, "Review relationship mismatches", """
        SELECT COUNT(*)
        FROM warehouse.fact_reviews r
        LEFT JOIN warehouse.fact_orders o
            ON r.order_id = o.order_id
        WHERE o.order_id IS NULL
           OR r.customer_key
                IS DISTINCT FROM o.customer_key
           OR r.date_key IS DISTINCT FROM
                TO_CHAR(
                    r.review_creation_date,
                    'YYYYMMDD'
                )::INTEGER;
    """)


# ==========================================
# 5. MONETARY RECONCILIATION
# ==========================================

def validate_monetary_totals(cursor, results):

    logger.info("SECTION 5: MONETARY RECONCILIATION")

    checks = [
        (
            "Total item price",
            "SELECT SUM(price) FROM warehouse.fact_sales",
            Decimal("13591643.70")
        ),
        (
            "Total freight",
            "SELECT SUM(freight_value) FROM warehouse.fact_sales",
            Decimal("2251909.54")
        ),
        (
            "Total item value",
            "SELECT SUM(total_item_value) FROM warehouse.fact_sales",
            Decimal("15843553.24")
        ),
        (
            "Total payments",
            "SELECT SUM(payment_value) FROM warehouse.fact_payments",
            Decimal("16008872.12")
        )
    ]

    for name, query, expected in checks:

        run_check(
            cursor,
            results,
            name,
            query,
            expected
        )


# ==========================================
# 6. BUSINESS RULE VALIDATION
# ==========================================

def validate_business_rules(cursor, results):

    logger.info("SECTION 6: BUSINESS RULES")

    checks = [
        (
            "Unknown product categories",
            """
            SELECT COUNT(*)
            FROM warehouse.dim_product
            WHERE category_name_english = 'unknown'
            """,
            610
        ),
        (
            "Customers without geography",
            """
            SELECT COUNT(*)
            FROM warehouse.dim_customer
            WHERE geolocation_key IS NULL
            """,
            279
        ),
        (
            "Sellers without geography",
            """
            SELECT COUNT(*)
            FROM warehouse.dim_seller
            WHERE geolocation_key IS NULL
            """,
            7
        ),
        (
            "Zero payments",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_payments
            WHERE payment_value = 0
            """,
            9
        ),
        (
            "Unknown payment types",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_payments
            WHERE payment_type = 'unknown'
            """,
            3
        ),
        (
            "Missing delivery timestamps",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_orders
            WHERE order_delivered_customer_date IS NULL
            """,
            2965
        ),
        (
            "Invalid review scores",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_reviews
            WHERE review_score NOT BETWEEN 1 AND 5
            """,
            0
        ),
        (
            "Negative monetary values",
            """
            SELECT
                (
                    SELECT COUNT(*)
                    FROM warehouse.fact_sales
                    WHERE price < 0 OR freight_value < 0
                )
                +
                (
                    SELECT COUNT(*)
                    FROM warehouse.fact_payments
                    WHERE payment_value < 0
                )
            """,
            0
        )
    ]

    for name, query, expected in checks:

        run_check(
            cursor,
            results,
            name,
            query,
            expected
        )

    for table, expected in [
        ("fact_sales", 775),
        ("fact_payments", 1),
        ("fact_reviews", 768)
    ]:

        query = sql.SQL("""
            SELECT COUNT(*)
            FROM warehouse.fact_orders o
            WHERE NOT EXISTS (
                SELECT 1
                FROM {} f
                WHERE f.order_id = o.order_id
            )
        """).format(
            sql.Identifier("warehouse", table)
        )

        run_check(
            cursor,
            results,
            f"Orders without {table}",
            query,
            expected
        )


# ==========================================
# MAIN VALIDATION RUNNER
# ==========================================

def main():

    setup_logging()

    start_time = time.perf_counter()

    engine = None
    connection = None
    results = []

    try:

        logger.info("=" * 60)
        logger.info("WAREHOUSE RECONCILIATION STARTED")
        logger.info("=" * 60)

        engine = get_engine()
        connection = engine.raw_connection()

        connection.driver_connection.autocommit = False

        with connection.cursor() as cursor:

            cursor.execute("""
                SET TRANSACTION
                ISOLATION LEVEL REPEATABLE READ,
                READ ONLY;
            """)

            validate_record_counts(cursor, results)

            validate_dimensions(cursor, results)

            validate_fact_rows(cursor, results)

            validate_fact_relationships(cursor, results)

            validate_monetary_totals(cursor, results)

            validate_business_rules(cursor, results)

        connection.commit()

        passed = sum(
            result["status"] == "PASSED"
            for result in results
        )

        failed = len(results) - passed

        logger.info("=" * 60)
        logger.info("WAREHOUSE VALIDATION SUMMARY")
        logger.info("=" * 60)

        logger.info(f"Total checks: {len(results)}")
        logger.info(f"Passed checks: {passed}")
        logger.info(f"Failed checks: {failed}")

        logger.info(
            f"Pass rate: {passed / len(results) * 100:.2f}%"
        )

        if failed:

            for result in results:

                if result["status"] == "FAILED":

                    logger.error(
                        f"FAILED CHECK | {result['check']} | "
                        f"Expected: {result['expected']} | "
                        f"Actual: {result['actual']}"
                    )

            raise RuntimeError(
                f"{failed} warehouse validation checks failed"
            )

        logger.info(
            "WAREHOUSE RECONCILIATION STATUS: SUCCESS"
        )

    except Exception:

        if connection is not None:
            connection.rollback()

        logger.exception(
            "WAREHOUSE RECONCILIATION FAILED"
        )

        raise

    finally:

        if connection is not None:
            connection.close()

        if engine is not None:
            engine.dispose()

        logger.info(
            f"Total execution time: "
            f"{time.perf_counter() - start_time:.2f}s"
        )

        logger.info("DATABASE CONNECTION CLOSED")


if __name__ == "__main__":
    main()
