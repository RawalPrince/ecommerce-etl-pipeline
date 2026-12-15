import time

if __package__:
    from .database import get_engine
    from .load import setup_logging, logger
else:
    from database import get_engine
    from load import setup_logging, logger


# ==========================================
# SURROGATE KEY MAPPING QUERIES
# ==========================================

MAPPING_QUERIES = {

    "fact_orders": """
        SELECT
            COUNT(*) AS total_records,

            COUNT(*) FILTER (
                WHERE c.customer_key IS NULL
            ) AS missing_customer_keys,

            COUNT(*) FILTER (
                WHERE d.date_key IS NULL
            ) AS missing_date_keys

        FROM staging.orders o

        LEFT JOIN warehouse.dim_customer c
            ON o.customer_id = c.customer_id

        LEFT JOIN warehouse.dim_date d
            ON o.order_purchase_timestamp::date
               = d.full_date
    """,

    "fact_sales": """
        SELECT
            COUNT(*) AS total_records,

            COUNT(*) FILTER (
                WHERE c.customer_key IS NULL
            ) AS missing_customer_keys,

            COUNT(*) FILTER (
                WHERE p.product_key IS NULL
            ) AS missing_product_keys,

            COUNT(*) FILTER (
                WHERE s.seller_key IS NULL
            ) AS missing_seller_keys,

            COUNT(*) FILTER (
                WHERE d.date_key IS NULL
            ) AS missing_date_keys,

            COUNT(*) FILTER (
                WHERE o.order_id IS NULL
            ) AS missing_source_orders

        FROM staging.order_items i

        LEFT JOIN staging.orders o
            ON i.order_id = o.order_id

        LEFT JOIN warehouse.dim_customer c
            ON o.customer_id = c.customer_id

        LEFT JOIN warehouse.dim_product p
            ON i.product_id = p.product_id

        LEFT JOIN warehouse.dim_seller s
            ON i.seller_id = s.seller_id

        LEFT JOIN warehouse.dim_date d
            ON o.order_purchase_timestamp::date
               = d.full_date
    """,

    "fact_payments": """
        SELECT
            COUNT(*) AS total_records,

            COUNT(*) FILTER (
                WHERE c.customer_key IS NULL
            ) AS missing_customer_keys,

            COUNT(*) FILTER (
                WHERE d.date_key IS NULL
            ) AS missing_date_keys,

            COUNT(*) FILTER (
                WHERE o.order_id IS NULL
            ) AS missing_source_orders

        FROM staging.payments p

        LEFT JOIN staging.orders o
            ON p.order_id = o.order_id

        LEFT JOIN warehouse.dim_customer c
            ON o.customer_id = c.customer_id

        LEFT JOIN warehouse.dim_date d
            ON o.order_purchase_timestamp::date
               = d.full_date
    """,

    "fact_reviews": """
        SELECT
            COUNT(*) AS total_records,

            COUNT(*) FILTER (
                WHERE c.customer_key IS NULL
            ) AS missing_customer_keys,

            COUNT(*) FILTER (
                WHERE d.date_key IS NULL
            ) AS missing_date_keys,

            COUNT(*) FILTER (
                WHERE o.order_id IS NULL
            ) AS missing_source_orders

        FROM staging.reviews r

        LEFT JOIN staging.orders o
            ON r.order_id = o.order_id

        LEFT JOIN warehouse.dim_customer c
            ON o.customer_id = c.customer_id

        LEFT JOIN warehouse.dim_date d
            ON r.review_creation_date::date
               = d.full_date
    """
}


EXPECTED_FACT_COUNTS = {
    "fact_orders": 99441,
    "fact_sales": 112650,
    "fact_payments": 103886,
    "fact_reviews": 99224
}


# ==========================================
# VALIDATE SINGLE FACT MAPPING
# ==========================================

def validate_fact_mapping(cursor, table_name):

    start_time = time.perf_counter()

    cursor.execute(
        MAPPING_QUERIES[table_name]
    )

    columns = [
        column[0]
        for column in cursor.description
    ]

    values = cursor.fetchone()

    result = dict(zip(columns, values))

    expected = EXPECTED_FACT_COUNTS[table_name]

    actual = result["total_records"]

    logger.info("=" * 60)

    logger.info(
        f"VALIDATING KEY MAPPING | {table_name}"
    )

    logger.info(
        f"Expected records: {expected:,}"
    )

    logger.info(
        f"Mapped records: {actual:,}"
    )

    if actual != expected:

        raise ValueError(
            f"{table_name}: Record count mismatch. "
            "Possible join fan-out or missing records."
        )

    for metric, value in result.items():

        if metric == "total_records":
            continue

        logger.info(
            f"{metric}: {value:,}"
        )

        if value != 0:

            raise ValueError(
                f"{table_name}: "
                f"{metric} = {value:,}"
            )

    duration = (
        time.perf_counter() - start_time
    )

    logger.info(
        f"KEY MAPPING STATUS: PASSED | "
        f"{table_name}"
    )

    logger.info(
        f"Validation duration: {duration:.4f}s"
    )

    return result


# ==========================================
# DISPLAY SAMPLE MAPPED SALES
# ==========================================

def display_sample_mapping(cursor):

    cursor.execute("""
        SELECT
            LEFT(i.order_id, 12) AS order_id,
            i.order_item_id,
            c.customer_key,
            p.product_key,
            s.seller_key,
            d.date_key,
            i.price,
            i.freight_value

        FROM staging.order_items i

        JOIN staging.orders o
            ON i.order_id = o.order_id

        JOIN warehouse.dim_customer c
            ON o.customer_id = c.customer_id

        JOIN warehouse.dim_product p
            ON i.product_id = p.product_id

        JOIN warehouse.dim_seller s
            ON i.seller_id = s.seller_id

        JOIN warehouse.dim_date d
            ON o.order_purchase_timestamp::date
               = d.full_date

        ORDER BY i.order_id, i.order_item_id

        LIMIT 5;
    """)

    logger.info("=" * 60)
    logger.info("SAMPLE MAPPED SALES RECORDS")
    logger.info("=" * 60)

    columns = [
        column[0]
        for column in cursor.description
    ]

    for row in cursor.fetchall():

        record = dict(zip(columns, row))

        logger.info(record)


# ==========================================
# MAIN FUNCTION
# ==========================================

def main():

    setup_logging()

    start_time = time.perf_counter()

    engine = None
    connection = None

    try:

        logger.info("=" * 60)

        logger.info(
            "SURROGATE KEY MAPPING VALIDATION STARTED"
        )

        logger.info("=" * 60)

        engine = get_engine()

        connection = engine.raw_connection()

        connection.autocommit = False

        with connection.cursor() as cursor:

            cursor.execute("""
                SET TRANSACTION
                ISOLATION LEVEL REPEATABLE READ,
                READ ONLY;
            """)

            summary = {}

            for table_name in MAPPING_QUERIES:

                summary[table_name] = (
                    validate_fact_mapping(
                        cursor,
                        table_name
                    )
                )

            display_sample_mapping(cursor)

            total_records = sum(
                result["total_records"]
                for result in summary.values()
            )

            expected_total = sum(
                EXPECTED_FACT_COUNTS.values()
            )

            if total_records != expected_total:

                raise ValueError(
                    "Overall mapping count mismatch"
                )

        connection.commit()

        logger.info("=" * 60)

        logger.info(
            "SURROGATE KEY MAPPING SUMMARY"
        )

        logger.info("=" * 60)

        for table_name, result in summary.items():

            logger.info(
                f"{table_name} | "
                f"Mapped: "
                f"{result['total_records']:,} | "
                f"Status: PASSED"
            )

        logger.info(
            f"Total fact records mapped: "
            f"{total_records:,}"
        )

        logger.info(
            "Missing mandatory keys: 0"
        )

        logger.info(
            "SURROGATE KEY MAPPING STATUS: SUCCESS"
        )

        logger.info(
            "No fact records inserted"
        )

    except Exception:

        logger.exception(
            "SURROGATE KEY MAPPING FAILED"
        )

        if connection is not None:
            connection.rollback()

        raise

    finally:

        if connection is not None:
            connection.close()

        if engine is not None:
            engine.dispose()

        duration = (
            time.perf_counter() - start_time
        )

        logger.info(
            f"Total execution time: {duration:.2f}s"
        )


if __name__ == "__main__":
    main()
