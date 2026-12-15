
import sys
from pathlib import Path
from datetime import datetime
from decimal import Decimal

import pytest

BASE_DIR = Path(__file__).resolve().parent.parent

sys.path.insert(
    0,
    str(BASE_DIR / "src")
)

from database import get_engine

from incremental_load import (
    normalize_text,
    normalize_zip,
    validate_id,
    parse_timestamp,
    calculate_days,
    transform_customer,
    transform_order
)


# ============================================================
# UNIT TESTS
# ============================================================

def test_normalize_text():

    assert normalize_text(
        " SAO PAULO "
    ) == "sao paulo"


def test_normalize_empty_text():

    assert normalize_text(" ") is None


def test_normalize_zip():

    assert normalize_zip("1001") == "01001"


def test_invalid_zip():

    with pytest.raises(ValueError):
        normalize_zip("ABC")


def test_valid_business_key():

    assert validate_id("a" * 32) == "a" * 32


def test_invalid_business_key():

    with pytest.raises(ValueError):
        validate_id("C001")


def test_timestamp_parsing():

    assert parse_timestamp(
        "2018-08-01T10:00:00"
    ) == datetime(2018, 8, 1, 10)


def test_null_timestamp():

    assert parse_timestamp(None) is None


def test_delivery_duration():

    assert calculate_days(
        datetime(2018, 8, 5),
        datetime(2018, 8, 1)
    ) == Decimal("4.00")


def test_missing_delivery_duration():

    assert calculate_days(
        None,
        datetime(2018, 8, 1)
    ) is None


def test_customer_transformation():

    result = transform_customer({
        "customer_id": "a" * 32,
        "customer_unique_id": "b" * 32,
        "zip_code_prefix": "1001",
        "city": " SAO PAULO ",
        "state": "sp"
    })

    assert result["city"] == "sao paulo"
    assert result["state"] == "SP"
    assert result["zip_code_prefix"] == "01001"


def test_invalid_customer_state():

    with pytest.raises(ValueError):

        transform_customer({
            "customer_id": "a" * 32,
            "customer_unique_id": "b" * 32,
            "zip_code_prefix": "01001",
            "city": "sao paulo",
            "state": "INVALID"
        })


def test_order_transformation():

    result = transform_order({
        "order_id": "a" * 32,
        "customer_id": "b" * 32,
        "order_status": "DELIVERED",
        "order_purchase_timestamp":
            "2018-08-01T00:00:00",
        "order_delivered_customer_date":
            "2018-08-05T00:00:00",
        "order_estimated_delivery_date":
            "2018-08-04T00:00:00"
    })

    assert result["purchase_date_key"] == 20180801
    assert result["order_status"] == "delivered"
    assert result["delivery_days"] == Decimal("4.00")
    assert result["delivery_delay_days"] == Decimal("1.00")


def test_invalid_order_status():

    with pytest.raises(ValueError):

        transform_order({
            "order_status": "INVALID"
        })


# ============================================================
# DATABASE FIXTURE
# ============================================================

@pytest.fixture(scope="module")
def connection():

    engine = get_engine()
    conn = engine.raw_connection()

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

            assert cursor.fetchone()[0] == "ecommerce_dw"

        yield conn

    finally:

        conn.rollback()
        conn.close()
        engine.dispose()


def scalar(connection, query):

    with connection.cursor() as cursor:

        cursor.execute(query)

        return cursor.fetchone()[0]


# ============================================================
# DATABASE INTEGRATION TESTS
# ============================================================

def test_incremental_schema_exists(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM information_schema.schemata
        WHERE schema_name = 'incremental'
    """) == 1


def test_watermark_exists(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.watermarks
        WHERE pipeline_name =
            'customer_order_incremental'
    """) == 1


def test_watermark_matches_source(connection):

    assert scalar(connection, """
        SELECT
            w.last_change_id =
            COALESCE(
                (SELECT MAX(change_id)
                 FROM incremental.source_changes),
                0
            )
        FROM incremental.watermarks w
        WHERE pipeline_name =
            'customer_order_incremental'
    """) is True


def test_customer_uniqueness(connection):

    assert scalar(connection, """
        SELECT COUNT(*) - COUNT(DISTINCT customer_id)
        FROM incremental.dim_customer
    """) == 0


def test_order_uniqueness(connection):

    assert scalar(connection, """
        SELECT COUNT(*) - COUNT(DISTINCT order_id)
        FROM incremental.fact_orders
    """) == 0


def test_customer_surrogate_key_stability(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM warehouse.dim_customer w
        LEFT JOIN incremental.dim_customer i
            ON w.customer_id = i.customer_id
        WHERE i.customer_key
            IS DISTINCT FROM w.customer_key
    """) == 0


def test_order_surrogate_key_stability(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM warehouse.fact_orders w
        LEFT JOIN incremental.fact_orders i
            ON w.order_id = i.order_id
        WHERE i.order_key
            IS DISTINCT FROM w.order_key
    """) == 0


def test_order_foreign_keys(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.fact_orders o
        LEFT JOIN incremental.dim_customer c
            ON o.customer_key = c.customer_key
        WHERE c.customer_key IS NULL
    """) == 0


def test_date_foreign_keys(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.fact_orders o
        LEFT JOIN warehouse.dim_date d
            ON o.purchase_date_key = d.date_key
        WHERE d.date_key IS NULL
    """) == 0


def test_original_customer_snapshot(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM warehouse.dim_customer
    """) == 99441


def test_original_order_snapshot(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM warehouse.fact_orders
    """) == 99441


def test_new_customers_loaded(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.dim_customer i
        WHERE NOT EXISTS (
            SELECT 1
            FROM warehouse.dim_customer w
            WHERE w.customer_id = i.customer_id
        )
    """) >= 100


def test_new_orders_loaded(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.fact_orders i
        WHERE NOT EXISTS (
            SELECT 1
            FROM warehouse.fact_orders w
            WHERE w.order_id = i.order_id
        )
    """) >= 100


def test_successful_incremental_audit(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM audit.pipeline_runs
        WHERE pipeline_name =
            'customer_order_incremental'
          AND status = 'SUCCESS'
    """) >= 1


def test_failed_incremental_audit(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM audit.pipeline_runs
        WHERE pipeline_name =
            'customer_order_incremental'
          AND status = 'FAILED'
          AND records_loaded = 0
    """) >= 1


def test_incremental_error_logging(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM audit.error_logs e
        JOIN audit.pipeline_runs r
            ON e.run_id = r.run_id
        WHERE r.pipeline_name =
            'customer_order_incremental'
          AND r.status = 'FAILED'
    """) >= 1


def test_no_change_batch(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.batch_metrics
        WHERE extracted_records = 0
          AND inserted_records = 0
          AND updated_records = 0
          AND low_watermark = high_watermark
    """) >= 1


def test_batch_metric_reconciliation(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.batch_metrics
        WHERE extracted_records <>
            inserted_records +
            updated_records +
            unchanged_records
    """) == 0


def test_watermark_never_decreases(connection):

    assert scalar(connection, """
        SELECT COUNT(*)
        FROM incremental.batch_metrics
        WHERE high_watermark < low_watermark
    """) == 0


def test_customer_latest_change_applied(connection):

    assert scalar(connection, """
        WITH latest AS (
            SELECT DISTINCT ON (business_key)
                business_key,
                change_id,
                payload
            FROM incremental.source_changes
            WHERE entity_type = 'CUSTOMER'
            ORDER BY business_key, change_id DESC
        )
        SELECT COUNT(*)
        FROM latest l
        LEFT JOIN incremental.dim_customer c
            ON l.business_key = c.customer_id
        WHERE c.last_change_id
                IS DISTINCT FROM l.change_id
           OR c.city IS DISTINCT FROM
                LOWER(TRIM(l.payload->>'city'))
           OR c.state IS DISTINCT FROM
                UPPER(TRIM(l.payload->>'state'))
           OR c.zip_code_prefix IS DISTINCT FROM
                LPAD(l.payload->>'zip_code_prefix', 5, '0')
           OR c.customer_unique_id IS DISTINCT FROM
                l.payload->>'customer_unique_id'
    """) == 0


def test_order_latest_change_applied(connection):

    assert scalar(connection, """
        WITH latest AS (
            SELECT DISTINCT ON (business_key)
                business_key,
                change_id,
                payload
            FROM incremental.source_changes
            WHERE entity_type = 'ORDER'
            ORDER BY business_key, change_id DESC
        )
        SELECT COUNT(*)
        FROM latest l
        LEFT JOIN incremental.fact_orders o
            ON l.business_key = o.order_id
        LEFT JOIN incremental.dim_customer c
            ON o.customer_key = c.customer_key
        WHERE o.last_change_id
                IS DISTINCT FROM l.change_id
           OR o.order_status IS DISTINCT FROM
                LOWER(TRIM(l.payload->>'order_status'))
           OR c.customer_id IS DISTINCT FROM
                l.payload->>'customer_id'
           OR o.order_estimated_delivery_date
                IS DISTINCT FROM
                (l.payload->>'order_estimated_delivery_date')
                ::TIMESTAMP
    """) == 0

