import sys
from pathlib import Path
from decimal import Decimal

import pytest
from psycopg2 import sql


# ==========================================
# PROJECT IMPORTS
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

sys.path.insert(0, str(BASE_DIR / "src"))

from database import get_engine

from load import (
    EXPECTED_STAGING_COUNTS,
    EXPECTED_WAREHOUSE_COUNTS
)

from optimize_database import INDEXES

from validate_warehouse import (
    validate_record_counts,
    validate_dimensions,
    validate_fact_rows,
    validate_fact_relationships,
    validate_monetary_totals,
    validate_business_rules
)


# ==========================================
# DATABASE FIXTURES
# ==========================================

@pytest.fixture(scope="module")
def engine():

    database_engine = get_engine()

    yield database_engine

    database_engine.dispose()


@pytest.fixture(scope="module")
def connection(engine):

    conn = engine.raw_connection()

    conn.driver_connection.autocommit = False

    try:

        with conn.cursor() as cursor:

            cursor.execute("""
                SET TRANSACTION
                ISOLATION LEVEL REPEATABLE READ,
                READ ONLY
            """)

            cursor.execute(
                "SELECT current_database()"
            )

            assert cursor.fetchone()[0] == (
                "ecommerce_dw"
            )

        yield conn

    finally:

        conn.rollback()
        conn.close()


@pytest.fixture
def cursor(connection):

    with connection.cursor() as db_cursor:

        yield db_cursor


def scalar(cursor, query, params=None):

    cursor.execute(query, params)

    return cursor.fetchone()[0]


# ==========================================
# SECTION 1: DATABASE CONNECTIVITY
# ==========================================

def test_database_connection(cursor):

    assert scalar(
        cursor,
        "SELECT 1"
    ) == 1


def test_database_name(cursor):

    assert scalar(
        cursor,
        "SELECT current_database()"
    ) == "ecommerce_dw"


@pytest.mark.parametrize(
    "schema",
    ["staging", "warehouse", "audit"]
)
def test_schema_exists(cursor, schema):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM information_schema.schemata
        WHERE schema_name = %s
        """,
        (schema,)
    ) == 1


@pytest.mark.parametrize(
    "schema, expected",
    [
        ("staging", 9),
        ("warehouse", 9),
        ("audit", 3)
    ]
)
def test_schema_table_counts(
    cursor, schema, expected
):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = %s
          AND table_type = 'BASE TABLE'
        """,
        (schema,)
    ) == expected


# ==========================================
# SECTION 2: STAGING RECORD COUNTS
# ==========================================

@pytest.mark.parametrize(
    "table, expected",
    list(EXPECTED_STAGING_COUNTS.items())
)
def test_staging_record_counts(
    cursor, table, expected
):

    query = sql.SQL(
        "SELECT COUNT(*) FROM {}"
    ).format(
        sql.Identifier("staging", table)
    )

    assert scalar(
        cursor, query
    ) == expected


# ==========================================
# SECTION 3: WAREHOUSE RECORD COUNTS
# ==========================================

@pytest.mark.parametrize(
    "table, expected",
    list(EXPECTED_WAREHOUSE_COUNTS.items())
)
def test_warehouse_record_counts(
    cursor, table, expected
):

    query = sql.SQL(
        "SELECT COUNT(*) FROM {}"
    ).format(
        sql.Identifier("warehouse", table)
    )

    assert scalar(
        cursor, query
    ) == expected


# ==========================================
# SECTION 4: PRIMARY KEY UNIQUENESS
# ==========================================

WAREHOUSE_PRIMARY_KEYS = [
    ("dim_customer", "customer_key"),
    ("dim_product", "product_key"),
    ("dim_seller", "seller_key"),
    ("dim_date", "date_key"),
    ("dim_geolocation", "geolocation_key"),
    ("fact_orders", "order_key"),
    ("fact_sales", "sales_key"),
    ("fact_payments", "payment_key"),
    ("fact_reviews", "review_key")
]


@pytest.mark.parametrize(
    "table, key",
    WAREHOUSE_PRIMARY_KEYS
)
def test_primary_key_uniqueness(
    cursor, table, key
):

    query = sql.SQL("""
        SELECT
            COUNT(*) - COUNT(DISTINCT {})
        FROM {}
    """).format(
        sql.Identifier(key),
        sql.Identifier("warehouse", table)
    )

    assert scalar(cursor, query) == 0


# ==========================================
# SECTION 5: BUSINESS KEY UNIQUENESS
# ==========================================

BUSINESS_KEYS = [
    ("dim_customer", ["customer_id"]),
    ("dim_product", ["product_id"]),
    ("dim_seller", ["seller_id"]),
    ("dim_geolocation", ["zip_code_prefix"]),
    ("fact_orders", ["order_id"]),
    ("fact_sales", ["order_id", "order_item_id"]),
    (
        "fact_payments",
        ["order_id", "payment_sequential"]
    ),
    ("fact_reviews", ["review_id", "order_id"])
]


@pytest.mark.parametrize(
    "table, columns",
    BUSINESS_KEYS
)
def test_business_key_uniqueness(
    cursor, table, columns
):

    query = sql.SQL("""
        SELECT COUNT(*)
        FROM (
            SELECT {}
            FROM {}
            GROUP BY {}
            HAVING COUNT(*) > 1
        ) AS duplicates
    """).format(
        sql.SQL(", ").join(
            sql.Identifier(c) for c in columns
        ),
        sql.Identifier("warehouse", table),
        sql.SQL(", ").join(
            sql.Identifier(c) for c in columns
        )
    )

    assert scalar(cursor, query) == 0


# ==========================================
# SECTION 6: FOREIGN KEY INTEGRITY
# ==========================================

FOREIGN_KEYS = [
    (
        "dim_customer", "geolocation_key",
        "dim_geolocation", "geolocation_key"
    ),
    (
        "dim_seller", "geolocation_key",
        "dim_geolocation", "geolocation_key"
    ),
    (
        "fact_orders", "customer_key",
        "dim_customer", "customer_key"
    ),
    (
        "fact_orders", "purchase_date_key",
        "dim_date", "date_key"
    ),
    (
        "fact_sales", "order_id",
        "fact_orders", "order_id"
    ),
    (
        "fact_sales", "customer_key",
        "dim_customer", "customer_key"
    ),
    (
        "fact_sales", "product_key",
        "dim_product", "product_key"
    ),
    (
        "fact_sales", "seller_key",
        "dim_seller", "seller_key"
    ),
    (
        "fact_sales", "date_key",
        "dim_date", "date_key"
    ),
    (
        "fact_payments", "order_id",
        "fact_orders", "order_id"
    ),
    (
        "fact_payments", "customer_key",
        "dim_customer", "customer_key"
    ),
    (
        "fact_payments", "date_key",
        "dim_date", "date_key"
    ),
    (
        "fact_reviews", "order_id",
        "fact_orders", "order_id"
    ),
    (
        "fact_reviews", "customer_key",
        "dim_customer", "customer_key"
    ),
    (
        "fact_reviews", "date_key",
        "dim_date", "date_key"
    )
]


@pytest.mark.parametrize(
    "child, child_key, parent, parent_key",
    FOREIGN_KEYS
)
def test_foreign_key_integrity(
    cursor,
    child,
    child_key,
    parent,
    parent_key
):

    query = sql.SQL("""
        SELECT COUNT(*)
        FROM {} c
        LEFT JOIN {} p
            ON c.{} = p.{}
        WHERE c.{} IS NOT NULL
          AND p.{} IS NULL
    """).format(
        sql.Identifier("warehouse", child),
        sql.Identifier("warehouse", parent),
        sql.Identifier(child_key),
        sql.Identifier(parent_key),
        sql.Identifier(child_key),
        sql.Identifier(parent_key)
    )

    assert scalar(cursor, query) == 0


# ==========================================
# SECTION 7: MONETARY VALIDATION
# ==========================================

@pytest.mark.parametrize(
    "table, column, expected",
    [
        (
            "fact_sales",
            "price",
            Decimal("13591643.70")
        ),
        (
            "fact_sales",
            "freight_value",
            Decimal("2251909.54")
        ),
        (
            "fact_sales",
            "total_item_value",
            Decimal("15843553.24")
        ),
        (
            "fact_payments",
            "payment_value",
            Decimal("16008872.12")
        )
    ]
)
def test_monetary_totals(
    cursor, table, column, expected
):

    query = sql.SQL("""
        SELECT SUM({})
        FROM {}
    """).format(
        sql.Identifier(column),
        sql.Identifier("warehouse", table)
    )

    assert scalar(
        cursor, query
    ) == expected


def test_generated_item_value(cursor):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM warehouse.fact_sales
        WHERE total_item_value
            IS DISTINCT FROM price + freight_value
        """
    ) == 0


# ==========================================
# SECTION 8: AUDIT VALIDATION
# ==========================================

def test_successful_audit_run_exists(cursor):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM audit.pipeline_runs
        WHERE status = 'SUCCESS'
          AND records_loaded = 2121717
        """
    ) >= 1


def test_failed_audit_run_exists(cursor):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM audit.pipeline_runs
        WHERE status = 'FAILED'
          AND records_loaded = 0
        """
    ) >= 1


def test_successful_run_quality_logs(cursor):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM (
            SELECT r.run_id
            FROM audit.pipeline_runs r
            JOIN audit.data_quality_logs q
                ON r.run_id = q.run_id
            WHERE r.status = 'SUCCESS'
            GROUP BY r.run_id
            HAVING COUNT(*) FILTER (
                WHERE q.status = 'PASSED'
                  AND q.check_type = 'RECONCILIATION'
            ) >= 18
            AND COUNT(*) FILTER (
                WHERE q.status = 'PASSED'
                  AND q.check_type = 'MONETARY'
            ) >= 4
            AND COUNT(*) FILTER (
                WHERE q.status = 'FAILED'
            ) = 0
        ) AS validated_runs
        """
    ) >= 1


def test_failed_run_error_log(cursor):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM audit.error_logs e
        JOIN audit.pipeline_runs r
            ON e.run_id = r.run_id
        WHERE r.status = 'FAILED'
          AND e.error_message IS NOT NULL
        """
    ) >= 1


def test_completed_audit_timestamps(cursor):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM audit.pipeline_runs
        WHERE status IN ('SUCCESS', 'FAILED')
          AND (
              end_time IS NULL
              OR end_time < start_time
          )
        """
    ) == 0


# ==========================================
# SECTION 9: INDEX VALIDATION
# ==========================================

@pytest.mark.parametrize(
    "index_name, table, columns",
    INDEXES
)
def test_performance_index_exists(
    cursor, index_name, table, columns
):

    assert scalar(
        cursor,
        """
        SELECT COUNT(*)
        FROM pg_indexes
        WHERE schemaname = 'warehouse'
          AND tablename = %s
          AND indexname = %s
        """,
        (table, index_name)
    ) == 1


# ==========================================
# SECTION 10: WAREHOUSE RECONCILIATION
# ==========================================

@pytest.mark.parametrize(
    "validator, expected_checks",
    [
        (validate_record_counts, 9),
        (validate_dimensions, 9),
        (validate_fact_rows, 4),
        (validate_fact_relationships, 3),
        (validate_monetary_totals, 4),
        (validate_business_rules, 11)
    ]
)
def test_warehouse_reconciliation(
    cursor, validator, expected_checks
):

    results = []

    validator(cursor, results)

    assert len(results) == expected_checks

    failures = [
        result
        for result in results
        if result["status"] != "PASSED"
    ]

    assert not failures, failures


# ==========================================
# SECTION 11: OVERALL RECORD COUNTS
# ==========================================

def test_total_staging_records(cursor):

    total = 0

    for table in EXPECTED_STAGING_COUNTS:

        query = sql.SQL(
            "SELECT COUNT(*) FROM {}"
        ).format(
            sql.Identifier("staging", table)
        )

        total += scalar(cursor, query)

    assert total == 1550922


def test_total_warehouse_records(cursor):

    total = 0

    for table in EXPECTED_WAREHOUSE_COUNTS:

        query = sql.SQL(
            "SELECT COUNT(*) FROM {}"
        ).format(
            sql.Identifier("warehouse", table)
        )

        total += scalar(cursor, query)

    assert total == 570795


