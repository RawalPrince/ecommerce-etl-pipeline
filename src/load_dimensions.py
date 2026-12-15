import csv
import time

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
# DIMENSION CONFIGURATION
# ==========================================

DIMENSION_COLUMNS = {

    "dim_geolocation": [
        "zip_code_prefix",
        "latitude",
        "longitude",
        "city",
        "state"
    ],

    "dim_product": [
        "product_id",
        "category_name_portuguese",
        "category_name_english",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ],

    "dim_date": [
        "date_key",
        "full_date",
        "day",
        "month",
        "month_name",
        "quarter",
        "year",
        "day_of_week",
        "day_name",
        "week_of_year",
        "is_weekend"
    ],

    "dim_customer": [
        "customer_id",
        "customer_unique_id",
        "zip_code_prefix",
        "city",
        "state"
    ],

    "dim_seller": [
        "seller_id",
        "zip_code_prefix",
        "city",
        "state"
    ]
}


# ==========================================
# COPY CSV INTO POSTGRESQL
# ==========================================

def copy_dimension_csv(
    cursor,
    dimension_name,
    target_schema,
    target_table
):

    file_path = (
        PROCESSED_DATA_DIR
        / f"{dimension_name}.csv"
    )

    if not file_path.is_file():
        raise FileNotFoundError(file_path)

    expected_columns = (
        DIMENSION_COLUMNS[dimension_name]
    )

    with file_path.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        actual_columns = next(
            csv.reader(file),
            []
        )

    if (
        len(actual_columns) != len(expected_columns)
        or set(actual_columns) != set(expected_columns)
    ):
        raise ValueError(
            f"CSV column mismatch: {dimension_name}"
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
        sql.Identifier(
            target_schema,
            target_table
        ),
        sql.SQL(", ").join(
            sql.Identifier(column)
            for column in actual_columns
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

    logger.info(
        f"COPY COMPLETED | {dimension_name}"
    )


# ==========================================
# VERIFY EMPTY DIMENSIONS
# ==========================================

def validate_empty_dimensions(cursor):

    lock_query = sql.SQL(
        "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE"
    ).format(
        sql.SQL(", ").join(
            sql.Identifier("warehouse", table)
            for table in DIMENSION_COLUMNS
        )
    )

    cursor.execute(lock_query)

    for table_name in DIMENSION_COLUMNS:

        cursor.execute(
            sql.SQL(
                "SELECT COUNT(*) FROM {}"
            ).format(
                sql.Identifier(
                    "warehouse",
                    table_name
                )
            )
        )

        count = cursor.fetchone()[0]

        if count != 0:
            raise RuntimeError(
                f"warehouse.{table_name} already "
                f"contains {count:,} records"
            )

        logger.info(
            f"EMPTY TABLE CHECK PASSED | "
            f"warehouse.{table_name}"
        )


# ==========================================
# VALIDATE DIMENSION RECORD COUNT
# ==========================================

def validate_dimension_count(cursor, table_name):

    cursor.execute(
        sql.SQL(
            "SELECT COUNT(*) FROM {}"
        ).format(
            sql.Identifier(
                "warehouse",
                table_name
            )
        )
    )

    actual = cursor.fetchone()[0]

    expected = (
        EXPECTED_WAREHOUSE_COUNTS[table_name]
    )

    if actual != expected:

        raise ValueError(
            f"{table_name} count mismatch | "
            f"Expected: {expected:,} | "
            f"Actual: {actual:,}"
        )

    logger.info(
        f"RECONCILIATION PASSED | "
        f"{table_name} | {actual:,} records"
    )

    return actual


# ==========================================
# LOAD INDEPENDENT DIMENSIONS
# ==========================================

def load_independent_dimensions(cursor):

    summary = {}

    for table_name in [
        "dim_geolocation",
        "dim_product",
        "dim_date"
    ]:

        start_time = time.perf_counter()

        copy_dimension_csv(
            cursor,
            table_name,
            "warehouse",
            table_name
        )

        summary[table_name] = (
            validate_dimension_count(
                cursor,
                table_name
            )
        )

        duration = (
            time.perf_counter() - start_time
        )

        logger.info(
            f"DIMENSION LOADED | {table_name} | "
            f"Duration: {duration:.2f}s"
        )

    return summary


# ==========================================
# LOAD CUSTOMER DIMENSION
# ==========================================

def load_customer_dimension(cursor):

    cursor.execute("""
        CREATE TEMP TABLE temp_dim_customer (
            customer_id VARCHAR(32) PRIMARY KEY,
            customer_unique_id VARCHAR(32) NOT NULL,
            zip_code_prefix VARCHAR(5),
            city VARCHAR(100),
            state CHAR(2)
        ) ON COMMIT DROP;
    """)

    copy_dimension_csv(
        cursor,
        "dim_customer",
        "pg_temp",
        "temp_dim_customer"
    )

    cursor.execute("""
        INSERT INTO warehouse.dim_customer (
            customer_id,
            customer_unique_id,
            zip_code_prefix,
            city,
            state,
            geolocation_key
        )
        SELECT
            c.customer_id,
            c.customer_unique_id,
            c.zip_code_prefix,
            c.city,
            c.state,
            g.geolocation_key
        FROM pg_temp.temp_dim_customer c
        LEFT JOIN warehouse.dim_geolocation g
            ON c.zip_code_prefix = g.zip_code_prefix;
    """)

    return validate_dimension_count(
        cursor,
        "dim_customer"
    )


# ==========================================
# LOAD SELLER DIMENSION
# ==========================================

def load_seller_dimension(cursor):

    cursor.execute("""
        CREATE TEMP TABLE temp_dim_seller (
            seller_id VARCHAR(32) PRIMARY KEY,
            zip_code_prefix VARCHAR(5),
            city VARCHAR(100),
            state CHAR(2)
        ) ON COMMIT DROP;
    """)

    copy_dimension_csv(
        cursor,
        "dim_seller",
        "pg_temp",
        "temp_dim_seller"
    )

    cursor.execute("""
        INSERT INTO warehouse.dim_seller (
            seller_id,
            zip_code_prefix,
            city,
            state,
            geolocation_key
        )
        SELECT
            s.seller_id,
            s.zip_code_prefix,
            s.city,
            s.state,
            g.geolocation_key
        FROM pg_temp.temp_dim_seller s
        LEFT JOIN warehouse.dim_geolocation g
            ON s.zip_code_prefix = g.zip_code_prefix;
    """)

    return validate_dimension_count(
        cursor,
        "dim_seller"
    )


# ==========================================
# VALIDATE GEOLOCATION MAPPING
# ==========================================

def validate_geolocation_mapping(cursor):

    checks = {
        "dim_customer": 279,
        "dim_seller": 7
    }

    for table_name, expected_missing in checks.items():

        cursor.execute(
            sql.SQL("""
                SELECT
                    COUNT(*) FILTER (
                        WHERE geolocation_key IS NOT NULL
                    ),
                    COUNT(*) FILTER (
                        WHERE geolocation_key IS NULL
                    )
                FROM {}
            """).format(
                sql.Identifier(
                    "warehouse",
                    table_name
                )
            )
        )

        matched, unmatched = cursor.fetchone()

        logger.info(
            f"GEOLOCATION MAPPING | {table_name} | "
            f"Matched: {matched:,} | "
            f"Unmatched: {unmatched:,}"
        )

        if unmatched != expected_missing:

            raise ValueError(
                f"Geolocation mapping mismatch: "
                f"{table_name} | "
                f"Expected unmatched: {expected_missing} | "
                f"Actual unmatched: {unmatched}"
            )

        logger.info(
            f"GEOLOCATION VALIDATION PASSED | "
            f"{table_name}"
        )


# ==========================================
# VALIDATE SURROGATE KEYS
# ==========================================

def validate_surrogate_keys(cursor):

    key_columns = {
        "dim_geolocation": "geolocation_key",
        "dim_product": "product_key",
        "dim_customer": "customer_key",
        "dim_seller": "seller_key",
        "dim_date": "date_key"
    }

    for table_name, key_column in key_columns.items():

        cursor.execute(
            sql.SQL("""
                SELECT
                    COUNT(*),
                    COUNT(DISTINCT {})
                FROM {}
            """).format(
                sql.Identifier(key_column),
                sql.Identifier(
                    "warehouse",
                    table_name
                )
            )
        )

        total, unique_keys = cursor.fetchone()

        if total != unique_keys:

            raise ValueError(
                f"Invalid keys: {table_name}"
            )

        logger.info(
            f"DIMENSION KEY VALIDATION PASSED | "
            f"{table_name} | "
            f"Unique keys: {unique_keys:,}"
        )


# ==========================================
# LOAD ALL DIMENSIONS
# ==========================================

def load_all_dimensions(cursor):

    summary = load_independent_dimensions(
        cursor
    )

    summary["dim_customer"] = (
        load_customer_dimension(cursor)
    )

    summary["dim_seller"] = (
        load_seller_dimension(cursor)
    )

    validate_geolocation_mapping(cursor)

    validate_surrogate_keys(cursor)

    expected_total = sum(
        EXPECTED_WAREHOUSE_COUNTS[table]
        for table in DIMENSION_COLUMNS
    )

    actual_total = sum(summary.values())

    if actual_total != expected_total:

        raise ValueError(
            "Total dimension record count mismatch"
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
        logger.info("DIMENSION LOADING STARTED")
        logger.info("=" * 60)

        engine = get_engine()

        connection = engine.raw_connection()

        connection.autocommit = False

        with connection.cursor() as cursor:

            validate_empty_dimensions(cursor)

            summary = load_all_dimensions(
                cursor
            )

        connection.commit()
        committed = True

        logger.info("TRANSACTION COMMITTED")

        logger.info("=" * 60)
        logger.info("DIMENSION LOADING SUMMARY")
        logger.info("=" * 60)

        for table_name, count in summary.items():

            logger.info(
                f"{table_name} | "
                f"Records: {count:,} | "
                f"Status: PASSED"
            )

        logger.info(
            f"Total dimensions: {len(summary)}"
        )

        logger.info(
            f"Total dimension records: "
            f"{sum(summary.values()):,}"
        )

        logger.info(
            "DIMENSION LOADING STATUS: SUCCESS"
        )

    except Exception:

        logger.exception(
            "DIMENSION LOADING FAILED"
        )

        if connection is not None and not committed:

            connection.rollback()

            logger.warning(
                "TRANSACTION ROLLED BACK"
            )

        elif committed:

            logger.warning(
                "Dimension data was already committed"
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
