import sys
from pathlib import Path

import pytest

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src"),
)

from database import get_engine

from simulate_reliability import (
    CUSTOMER_ID,
    LATE_CUSTOMER_ID,
    ORDER_ID,
    LATE_ORDER_ID,
    INVALID_ID,
    get_events,
)


@pytest.fixture(scope="module")
def connection():
    engine = get_engine()
    conn = engine.raw_connection()

    with conn.cursor() as cursor:
        cursor.execute(
            """
            SET TRANSACTION
            ISOLATION LEVEL REPEATABLE READ
            READ ONLY
            """
        )

        cursor.execute("SELECT current_database()")
        assert cursor.fetchone()[0] == "ecommerce_dw"

    yield conn

    conn.rollback()
    conn.close()
    engine.dispose()


def scalar(connection, query, params=()):
    with connection.cursor() as cursor:
        cursor.execute(query, params)
        return cursor.fetchone()[0]


def event_status(connection, event_key):
    return scalar(
        connection,
        """
        SELECT o.status
        FROM incremental.event_outcomes o
        JOIN incremental.reliability_events e
          ON e.event_id = o.event_id
        WHERE e.event_key = %s
        """,
        (event_key,),
    )


def test_initial_event_count():
    assert len(get_events("initial")) == 8


def test_unique_event_keys(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*) - COUNT(DISTINCT event_key)
        FROM incremental.reliability_events
        """,
    ) == 0


def test_customer_inserted(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.dim_customer
        WHERE customer_id = %s
        """,
        (CUSTOMER_ID,),
    ) == 1


def test_order_inserted(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.fact_orders
        WHERE order_id = %s
        """,
        (ORDER_ID,),
    ) == 1


def test_latest_order_version(connection):
    assert scalar(
        connection,
        """
        SELECT source_version
        FROM incremental.entity_versions
        WHERE entity_type = 'ORDER'
          AND business_key = %s
        """,
        (ORDER_ID,),
    ) == 3


def test_stale_event_skipped(connection):
    assert event_status(
        connection,
        "day7-order-v2-late",
    ) == "STALE"


def test_duplicate_version_skipped(connection):
    assert event_status(
        connection,
        "day7-order-v3-duplicate",
    ) == "DUPLICATE"


def test_order_not_overwritten(connection):
    assert scalar(
        connection,
        """
        SELECT order_status
        FROM incremental.fact_orders
        WHERE order_id = %s
        """,
        (ORDER_ID,),
    ) == "delivered"


def test_conflicting_version_rejected(connection):
    assert event_status(
        connection,
        "day7-order-v3-conflict",
    ) == "REJECTED"


def test_invalid_customer_rejected(connection):
    assert event_status(
        connection,
        "day7-invalid-customer",
    ) == "REJECTED"


def test_invalid_customer_not_loaded(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.dim_customer
        WHERE customer_id = %s
        """,
        (INVALID_ID,),
    ) == 0


def test_late_customer_loaded(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.dim_customer
        WHERE customer_id = %s
        """,
        (LATE_CUSTOMER_ID,),
    ) == 1


def test_late_order_recovered(connection):
    assert event_status(
        connection,
        "day7-late-order",
    ) == "APPLIED"


def test_deferred_event_retried(connection):
    assert scalar(
        connection,
        """
        SELECT o.attempts
        FROM incremental.event_outcomes o
        JOIN incremental.reliability_events e
          ON e.event_id = o.event_id
        WHERE e.event_key = 'day7-late-order'
        """,
    ) >= 2


def test_quarantine_resolved(connection):
    assert scalar(
        connection,
        """
        SELECT q.status
        FROM incremental.quarantine q
        JOIN incremental.reliability_events e
          ON e.event_id = q.event_id
        WHERE e.event_key = 'day7-late-order'
        """,
    ) == "RESOLVED"


def test_late_order_customer_mapping(connection):
    assert scalar(
        connection,
        """
        SELECT c.customer_id
        FROM incremental.fact_orders o
        JOIN incremental.dim_customer c
          ON c.customer_key = o.customer_key
        WHERE o.order_id = %s
        """,
        (LATE_ORDER_ID,),
    ) == LATE_CUSTOMER_ID


def test_recovery_update(connection):
    assert scalar(
        connection,
        """
        SELECT city
        FROM incremental.dim_customer
        WHERE customer_id = %s
        """,
        (CUSTOMER_ID,),
    ) == "campinas"


def test_recovery_version(connection):
    assert scalar(
        connection,
        """
        SELECT source_version
        FROM incremental.entity_versions
        WHERE entity_type = 'CUSTOMER'
          AND business_key = %s
        """,
        (CUSTOMER_ID,),
    ) == 2


def test_watermark_reconciliation(connection):
    assert scalar(
        connection,
        """
        SELECT last_change_id = (
            SELECT MAX(event_id)
            FROM incremental.reliability_events
        )
        FROM incremental.watermarks
        WHERE pipeline_name =
            'reliability_incremental'
        """,
    )


def test_all_events_accounted_for(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.reliability_events e
        LEFT JOIN incremental.event_outcomes o
          ON o.event_id = e.event_id
        WHERE o.event_id IS NULL
        """,
    ) == 0


def test_batch_metrics(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.reliability_metrics
        WHERE new_events + retried_events <>
              applied + stale + duplicates +
              deferred + rejected
        """,
    ) == 0


def test_no_change_batch(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.reliability_metrics
        WHERE new_events = 0
          AND retried_events = 0
          AND applied = 0
        """,
    ) >= 1


def test_failure_audit(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM audit.pipeline_runs
        WHERE pipeline_name =
            'reliability_incremental'
          AND status = 'FAILED'
        """,
    ) >= 2


def test_success_audit(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM audit.pipeline_runs
        WHERE pipeline_name =
            'reliability_incremental'
          AND status = 'SUCCESS'
        """,
    ) >= 4


def test_reference_dimension_isolation(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM pg_constraint c
        JOIN pg_class src
          ON src.oid = c.conrelid
        JOIN pg_namespace sn
          ON sn.oid = src.relnamespace
        JOIN pg_class dst
          ON dst.oid = c.confrelid
        JOIN pg_namespace dn
          ON dn.oid = dst.relnamespace
        WHERE c.contype = 'f'
          AND sn.nspname = 'incremental'
          AND dn.nspname = 'warehouse'
        """,
    ) == 0


def test_original_warehouse_unchanged(connection):
    assert scalar(
        connection,
        "SELECT COUNT(*) FROM warehouse.fact_orders",
    ) == 99441


def test_no_orphan_orders(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.fact_orders o
        LEFT JOIN incremental.dim_customer c
          ON c.customer_key = o.customer_key
        WHERE c.customer_key IS NULL
        """,
    ) == 0


def test_rejected_events_retained(connection):
    assert scalar(
        connection,
        """
        SELECT COUNT(*)
        FROM incremental.quarantine
        WHERE status = 'REJECTED'
        """,
    ) >= 2
