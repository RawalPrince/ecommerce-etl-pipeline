import csv
import time
from decimal import Decimal

from psycopg2 import sql

if __package__:
    from .database import get_engine
    from .load import (
        PROCESSED_DATA_DIR,
        EXPECTED_WAREHOUSE_COUNTS,
        setup_logging,
        logger
    )
else:
    from database import get_engine
    from load import (
        PROCESSED_DATA_DIR,
        EXPECTED_WAREHOUSE_COUNTS,
        setup_logging,
        logger
    )


# ==========================================
# FACT TABLE CONFIGURATION
# ==========================================

FACT_TABLES = [
    "fact_orders",
    "fact_sales",
    "fact_payments",
    "fact_reviews"
]


# ==========================================
# TEMPORARY TABLE DEFINITIONS
# ==========================================

TEMP_TABLES = {

    "fact_orders": """
        CREATE TEMP TABLE temp_fact_orders (
            order_id VARCHAR(32) PRIMARY KEY,
            customer_id VARCHAR(32) NOT NULL,
            purchase_date_key INTEGER NOT NULL,
            order_status VARCHAR(20) NOT NULL,
            order_purchase_timestamp TIMESTAMP NOT NULL,
            order_approved_at TIMESTAMP,
            order_delivered_carrier_date TIMESTAMP,
            order_delivered_customer_date TIMESTAMP,
            order_estimated_delivery_date TIMESTAMP NOT NULL,
            delivery_days NUMERIC(10,2),
            delivery_delay_days NUMERIC(10,2)
        ) ON COMMIT DROP;
    """,

    "fact_sales": """
        CREATE TEMP TABLE temp_fact_sales (
            order_id VARCHAR(32) NOT NULL,
            order_item_id INTEGER NOT NULL,
            customer_id VARCHAR(32) NOT NULL,
            product_id VARCHAR(32) NOT NULL,
            seller_id VARCHAR(32) NOT NULL,
            date_key INTEGER NOT NULL,
            shipping_limit_date TIMESTAMP NOT NULL,
            price NUMERIC(12,2) NOT NULL,
            freight_value NUMERIC(12,2) NOT NULL,
            PRIMARY KEY (order_id, order_item_id)
        ) ON COMMIT DROP;
    """,

    "fact_payments": """
        CREATE TEMP TABLE temp_fact_payments (
            order_id VARCHAR(32) NOT NULL,
            customer_id VARCHAR(32) NOT NULL,
            date_key INTEGER NOT NULL,
            payment_sequential INTEGER NOT NULL,
            payment_type VARCHAR(30) NOT NULL,
            payment_installments INTEGER NOT NULL,
            payment_value NUMERIC(12,2) NOT NULL,
            PRIMARY KEY (order_id, payment_sequential)
        ) ON COMMIT DROP;
    """,

    "fact_reviews": """
        CREATE TEMP TABLE temp_fact_reviews (
            review_id VARCHAR(32) NOT NULL,
            order_id VARCHAR(32) NOT NULL,
            customer_id VARCHAR(32) NOT NULL,
            date_key INTEGER NOT NULL,
            review_score SMALLINT NOT NULL,
            review_comment_title TEXT,
            review_comment_message TEXT,
            review_creation_date TIMESTAMP NOT NULL,
            review_answer_timestamp TIMESTAMP NOT NULL,
            PRIMARY KEY (review_id, order_id)
        ) ON COMMIT DROP;
    """
}


# ==========================================
# FACT INSERT QUERIES
# ==========================================

INSERT_QUERIES = {

    "fact_orders": """
        INSERT INTO warehouse.fact_orders (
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
        SELECT
            o.order_id,
            c.customer_key,
            d.date_key,
            o.order_status,
            o.order_purchase_timestamp,
            o.order_approved_at,
            o.order_delivered_carrier_date,
            o.order_delivered_customer_date,
            o.order_estimated_delivery_date,
            o.delivery_days,
            o.delivery_delay_days
        FROM pg_temp.temp_fact_orders o
        JOIN warehouse.dim_customer c
            ON o.customer_id = c.customer_id
        JOIN warehouse.dim_date d
            ON o.purchase_date_key = d.date_key
           AND o.order_purchase_timestamp::date = d.full_date;
    """,

    "fact_sales": """
        INSERT INTO warehouse.fact_sales (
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
            i.order_id,
            i.order_item_id,
            c.customer_key,
            p.product_key,
            s.seller_key,
            d.date_key,
            i.shipping_limit_date,
            i.price,
            i.freight_value
        FROM pg_temp.temp_fact_sales i
        JOIN warehouse.dim_customer c
            ON i.customer_id = c.customer_id
        JOIN warehouse.dim_product p
            ON i.product_id = p.product_id
        JOIN warehouse.dim_seller s
            ON i.seller_id = s.seller_id
        JOIN warehouse.dim_date d
            ON i.date_key = d.date_key
        JOIN warehouse.fact_orders o
            ON i.order_id = o.order_id
           AND c.customer_key = o.customer_key
           AND d.date_key = o.purchase_date_key;
    """,

    "fact_payments": """
        INSERT INTO warehouse.fact_payments (
            order_id,
            customer_key,
            date_key,
            payment_sequential,
            payment_type,
            payment_installments,
            payment_value
        )
        SELECT
            p.order_id,
            c.customer_key,
            d.date_key,
            p.payment_sequential,
            p.payment_type,
            p.payment_installments,
            p.payment_value
        FROM pg_temp.temp_fact_payments p
        JOIN warehouse.dim_customer c
            ON p.customer_id = c.customer_id
        JOIN warehouse.dim_date d
            ON p.date_key = d.date_key
        JOIN warehouse.fact_orders o
            ON p.order_id = o.order_id
           AND c.customer_key = o.customer_key
           AND d.date_key = o.purchase_date_key;
    """,

    "fact_reviews": """
        INSERT INTO warehouse.fact_reviews (
            review_id,
            order_id,
            customer_key,
            date_key,
            review_score,
            review_comment_title,
            review_comment_message,
            review_creation_date,
            review_answer_timestamp
        )
        SELECT
            r.review_id,
            r.order_id,
            c.customer_key,
            d.date_key,
            r.review_score,
            r.review_comment_title,
            r.review_comment_message,
            r.review_creation_date,
            r.review_answer_timestamp
        FROM pg_temp.temp_fact_reviews r
        JOIN warehouse.dim_customer c
            ON r.customer_id = c.customer_id
        JOIN warehouse.dim_date d
            ON r.date_key = d.date_key
           AND r.review_creation_date::date = d.full_date
        JOIN warehouse.fact_orders o
            ON r.order_id = o.order_id
           AND c.customer_key = o.customer_key;
    """
}


# ==========================================
# RECORD COUNT
# ==========================================

def get_record_count(cursor, schema, table):

    cursor.execute(
        sql.SQL("SELECT COUNT(*) FROM {}").format(
            sql.Identifier(schema, table)
        )
    )

    return cursor.fetchone()[0]


# ==========================================
# VALIDATE EMPTY FACT TABLES
# ==========================================

def validate_empty_facts(cursor):

    cursor.execute(
        sql.SQL("""
            LOCK TABLE {}
            IN SHARE ROW EXCLUSIVE MODE
        """).format(
            sql.SQL(", ").join(
                sql.Identifier("warehouse", table)
                for table in FACT_TABLES
            )
        )
    )

    for table in FACT_TABLES:

        count = get_record_count(
            cursor,
            "warehouse",
            table
        )

        if count != 0:
            raise RuntimeError(
                f"warehouse.{table} already contains "
                f"{count:,} records"
            )

        logger.info(
            f"EMPTY TABLE CHECK PASSED | {table}"
        )


# ==========================================
# VALIDATE DIMENSION TABLES
# ==========================================

def validate_dimensions(cursor):

    dimensions = [
        "dim_customer",
        "dim_product",
        "dim_seller",
        "dim_date",
        "dim_geolocation"
    ]

    # Prevent concurrent dimension modifications
    cursor.execute(
        sql.SQL("""
            LOCK TABLE {} IN SHARE MODE
        """).format(
            sql.SQL(", ").join(
                sql.Identifier("warehouse", table)
                for table in dimensions
            )
        )
    )

    for table in dimensions:

        actual = get_record_count(
            cursor,
            "warehouse",
            table
        )

        expected = EXPECTED_WAREHOUSE_COUNTS[table]

        if actual != expected:
            raise ValueError(
                f"Dimension count mismatch: {table}"
            )

        logger.info(
            f"DIMENSION CHECK PASSED | "
            f"{table} | {actual:,}"
        )


# ==========================================
# COPY PROCESSED CSV INTO TEMP TABLE
# ==========================================

def copy_fact_csv(cursor, table):

    file_path = (
        PROCESSED_DATA_DIR / f"{table}.csv"
    )

    if not file_path.is_file():
        raise FileNotFoundError(file_path)

    temp_table = f"temp_{table}"

    cursor.execute(TEMP_TABLES[table])

    with file_path.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        csv_columns = next(csv.reader(file), [])

    cursor.execute(
        sql.SQL("SELECT * FROM {} LIMIT 0").format(
            sql.Identifier("pg_temp", temp_table)
        )
    )

    database_columns = [
        column[0]
        for column in cursor.description
    ]

    if (
        len(csv_columns) != len(database_columns)
        or set(csv_columns) != set(database_columns)
    ):
        raise ValueError(
            f"CSV column mismatch: {table} | "
            f"CSV: {csv_columns} | "
            f"Expected: {database_columns}"
        )

    copy_query = sql.SQL("""
        COPY {} ({})
        FROM STDIN
        WITH (
            FORMAT CSV,
            HEADER TRUE,
            ENCODING 'UTF8'
        )
    """).format(
        sql.Identifier("pg_temp", temp_table),
        sql.SQL(", ").join(
            sql.Identifier(column)
            for column in csv_columns
        )
    )

    with file_path.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        cursor.copy_expert(
            copy_query.as_string(cursor),
            file
        )

    actual = get_record_count(
        cursor,
        "pg_temp",
        temp_table
    )

    expected = EXPECTED_WAREHOUSE_COUNTS[table]

    if actual != expected:
        raise ValueError(
            f"Temporary table count mismatch: {table}"
        )

    # Update temporary table statistics
    cursor.execute(
        sql.SQL("ANALYZE {}").format(
            sql.Identifier("pg_temp", temp_table)
        )
    )

    logger.info(
        f"TEMP TABLE LOADED | {table} | "
        f"{actual:,} records"
    )

    return actual


# ==========================================
# LOAD SINGLE FACT TABLE
# ==========================================

def load_fact_table(cursor, table):

    start_time = time.perf_counter()

    logger.info("=" * 60)
    logger.info(f"FACT LOADING STARTED | {table}")

    source_count = copy_fact_csv(
        cursor,
        table
    )

    cursor.execute(
        INSERT_QUERIES[table]
    )

    inserted_count = cursor.rowcount

    actual_count = get_record_count(
        cursor,
        "warehouse",
        table
    )

    expected_count = (
        EXPECTED_WAREHOUSE_COUNTS[table]
    )

    if not (
        source_count
        == inserted_count
        == actual_count
        == expected_count
    ):
        raise ValueError(
            f"Fact reconciliation failed: {table} | "
            f"Source: {source_count:,} | "
            f"Inserted: {inserted_count:,} | "
            f"Actual: {actual_count:,} | "
            f"Expected: {expected_count:,}"
        )

    duration = time.perf_counter() - start_time

    logger.info(
        f"FACT LOADED | {table} | "
        f"{actual_count:,} records"
    )

    logger.info(
        f"RECONCILIATION PASSED | {table}"
    )

    logger.info(
        f"Duration: {duration:.2f}s"
    )

    return actual_count


# ==========================================
# MONETARY RECONCILIATION
# ==========================================

def validate_monetary_values(cursor):

    checks = [

        (
            "Total item price",
            "SELECT SUM(price) FROM warehouse.fact_sales",
            Decimal("13591643.70")
        ),

        (
            "Total freight value",
            "SELECT SUM(freight_value) FROM warehouse.fact_sales",
            Decimal("2251909.54")
        ),

        (
            "Total item value",
            "SELECT SUM(total_item_value) FROM warehouse.fact_sales",
            Decimal("15843553.24")
        ),

        (
            "Total payment value",
            "SELECT SUM(payment_value) FROM warehouse.fact_payments",
            Decimal("16008872.12")
        )
    ]

    for metric, query, expected in checks:

        cursor.execute(query)

        actual = cursor.fetchone()[0]

        if actual != expected:
            raise ValueError(
                f"{metric} mismatch | "
                f"Expected: {expected} | "
                f"Actual: {actual}"
            )

        logger.info(
            f"MONETARY VALIDATION PASSED | "
            f"{metric} | BRL {actual:,.2f}"
        )


# ==========================================
# BUSINESS RULE VALIDATION
# ==========================================

def validate_business_rules(cursor):

    checks = [

        (
            "Orders without items",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_orders o
            WHERE NOT EXISTS (
                SELECT 1
                FROM warehouse.fact_sales s
                WHERE s.order_id = o.order_id
            )
            """,
            775
        ),

        (
            "Orders without payments",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_orders o
            WHERE NOT EXISTS (
                SELECT 1
                FROM warehouse.fact_payments p
                WHERE p.order_id = o.order_id
            )
            """,
            1
        ),

        (
            "Orders without reviews",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_orders o
            WHERE NOT EXISTS (
                SELECT 1
                FROM warehouse.fact_reviews r
                WHERE r.order_id = o.order_id
            )
            """,
            768
        ),

        (
            "Zero payments preserved",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_payments
            WHERE payment_value = 0
            """,
            9
        ),

        (
            "Missing delivery timestamps preserved",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_orders
            WHERE order_delivered_customer_date IS NULL
            """,
            2965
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
            "Invalid review scores",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_reviews
            WHERE review_score NOT BETWEEN 1 AND 5
            """,
            0
        ),

        (
            "Invalid delivery duration",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_orders
            WHERE delivery_days < 0
            """,
            0
        ),

        (
            "Incorrect generated item values",
            """
            SELECT COUNT(*)
            FROM warehouse.fact_sales
            WHERE total_item_value
                IS DISTINCT FROM price + freight_value
            """,
            0
        )
    ]

    for metric, query, expected in checks:

        cursor.execute(query)

        actual = cursor.fetchone()[0]

        if actual != expected:
            raise ValueError(
                f"{metric} mismatch | "
                f"Expected: {expected} | "
                f"Actual: {actual}"
            )

        logger.info(
            f"BUSINESS RULE PASSED | "
            f"{metric} | {actual:,}"
        )


# ==========================================
# LOAD ALL FACT TABLES
# ==========================================

def load_all_facts(cursor):

    summary = {}

    for table in FACT_TABLES:

        summary[table] = load_fact_table(
            cursor,
            table
        )

    validate_monetary_values(cursor)

    validate_business_rules(cursor)

    expected_total = sum(
        EXPECTED_WAREHOUSE_COUNTS[table]
        for table in FACT_TABLES
    )

    actual_total = sum(summary.values())

    if actual_total != expected_total:
        raise ValueError(
            "Overall fact record count mismatch"
        )

    logger.info(
        "OVERALL FACT RECONCILIATION: PASSED"
    )

    return summary


# ==========================================
# MAIN FUNCTION
# ==========================================

def main():

    setup_logging()

    start_time = time.perf_counter()

    engine = None
    connection = None
    committed = False

    try:

        logger.info("=" * 60)
        logger.info("FACT LOADING PIPELINE STARTED")
        logger.info("=" * 60)

        engine = get_engine()

        connection = engine.raw_connection()

        connection.autocommit = False

        with connection.cursor() as cursor:

            validate_dimensions(cursor)

            validate_empty_facts(cursor)

            summary = load_all_facts(cursor)

        connection.commit()
        committed = True

        logger.info("TRANSACTION COMMITTED")

        logger.info("=" * 60)
        logger.info("FACT LOADING SUMMARY")
        logger.info("=" * 60)

        for table, count in summary.items():

            logger.info(
                f"{table} | "
                f"Records: {count:,} | "
                f"Status: PASSED"
            )

        logger.info(
            f"Total fact tables: {len(summary)}"
        )

        logger.info(
            f"Total fact records: "
            f"{sum(summary.values()):,}"
        )

        logger.info(
            "FACT LOADING STATUS: SUCCESS"
        )

    except Exception:

        logger.exception(
            "FACT LOADING PIPELINE FAILED"
        )

        if connection is not None and not committed:

            connection.rollback()

            logger.warning(
                "TRANSACTION ROLLED BACK"
            )

        elif committed:

            logger.warning(
                "Fact data was already committed"
            )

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

        logger.info(
            "DATABASE CONNECTION CLOSED"
        )


if __name__ == "__main__":
    main()
