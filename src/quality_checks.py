from decimal import Decimal

from database import get_engine
from load import (
    EXPECTED_STAGING_COUNTS,
    EXPECTED_WAREHOUSE_COUNTS,
)


def run_check(
    cursor,
    results,
    name,
    query,
    expected,
    params=(),
):
    cursor.execute(query, params)
    actual = cursor.fetchone()[0]

    result = {
        "check_name": name,
        "expected": expected,
        "actual": actual,
        "status": (
            "PASSED"
            if actual == expected
            else "FAILED"
        ),
    }

    results.append(result)
    return result


def run_quality_checks():
    engine = get_engine()
    connection = engine.raw_connection()
    results = []

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SET TRANSACTION
                ISOLATION LEVEL REPEATABLE READ
                READ ONLY
                """
            )

            for table, count in (
                EXPECTED_STAGING_COUNTS.items()
            ):
                run_check(
                    cursor,
                    results,
                    f"staging.{table} record count",
                    f"SELECT COUNT(*) FROM staging.{table}",
                    count,
                )

            for table, count in (
                EXPECTED_WAREHOUSE_COUNTS.items()
            ):
                run_check(
                    cursor,
                    results,
                    f"warehouse.{table} record count",
                    f"SELECT COUNT(*) FROM warehouse.{table}",
                    count,
                )

            checks = [
                (
                    "Total product value",
                    """
                    SELECT SUM(price)
                    FROM warehouse.fact_sales
                    """,
                    Decimal("13591643.70"),
                ),
                (
                    "Total freight value",
                    """
                    SELECT SUM(freight_value)
                    FROM warehouse.fact_sales
                    """,
                    Decimal("2251909.54"),
                ),
                (
                    "Total payment value",
                    """
                    SELECT SUM(payment_value)
                    FROM warehouse.fact_payments
                    """,
                    Decimal("16008872.12"),
                ),
                (
                    "Invalid generated item values",
                    """
                    SELECT COUNT(*)
                    FROM warehouse.fact_sales
                    WHERE total_item_value
                          <> price + freight_value
                    """,
                    0,
                ),
                (
                    "Duplicate incremental customers",
                    """
                    SELECT COUNT(*) -
                           COUNT(DISTINCT customer_id)
                    FROM incremental.dim_customer
                    """,
                    0,
                ),
                (
                    "Duplicate incremental orders",
                    """
                    SELECT COUNT(*) -
                           COUNT(DISTINCT order_id)
                    FROM incremental.fact_orders
                    """,
                    0,
                ),
                (
                    "Orphan incremental orders",
                    """
                    SELECT COUNT(*)
                    FROM incremental.fact_orders o
                    LEFT JOIN incremental.dim_customer c
                      ON c.customer_key = o.customer_key
                    WHERE c.customer_key IS NULL
                    """,
                    0,
                ),
                (
                    "Invalid review scores",
                    """
                    SELECT COUNT(*)
                    FROM warehouse.fact_reviews
                    WHERE review_score NOT BETWEEN 1 AND 5
                    """,
                    0,
                ),
                (
                    "Negative delivery duration",
                    """
                    SELECT COUNT(*)
                    FROM warehouse.fact_orders
                    WHERE delivery_days < 0
                    """,
                    0,
                ),
                (
                    "Reliability watermark bounds",
                    """
                    SELECT COUNT(*)
                    FROM incremental.watermarks
                    WHERE pipeline_name =
                        'reliability_incremental'
                      AND last_change_id >
                          (
                              SELECT COALESCE(MAX(event_id), 0)
                              FROM incremental.reliability_events
                          )
                    """,
                    0,
                ),
                (
                    "Unaccounted processed events",
                    """
                    SELECT COUNT(*)
                    FROM incremental.reliability_events e
                    LEFT JOIN incremental.event_outcomes o
                      ON e.event_id = o.event_id
                    WHERE e.event_id <= (
                        SELECT last_change_id
                        FROM incremental.watermarks
                        WHERE pipeline_name =
                            'reliability_incremental'
                    )
                    AND o.event_id IS NULL
                    """,
                    0,
                ),
                (
                    "Reliability batch reconciliation",
                    """
                    SELECT COUNT(*)
                    FROM incremental.reliability_metrics
                    WHERE new_events + retried_events <>
                          applied + stale + duplicates +
                          deferred + rejected
                    """,
                    0,
                ),
                (
                    "Incorrect source version metadata",
                    """
                    SELECT COUNT(*)
                    FROM incremental.entity_versions v
                    JOIN incremental.reliability_events e
                      ON e.event_id = v.last_event_id
                    WHERE v.source_version <> e.source_version
                       OR v.business_key <> e.business_key
                       OR v.entity_type <> e.entity_type
                       OR v.payload IS DISTINCT FROM e.payload
                    """,
                    0,
                ),
                (
                    "Cross-schema incremental foreign keys",
                    """
                    SELECT COUNT(*)
                    FROM pg_constraint c
                    JOIN pg_class s
                      ON s.oid = c.conrelid
                    JOIN pg_namespace sn
                      ON sn.oid = s.relnamespace
                    JOIN pg_class d
                      ON d.oid = c.confrelid
                    JOIN pg_namespace dn
                      ON dn.oid = d.relnamespace
                    WHERE c.contype = 'f'
                      AND sn.nspname = 'incremental'
                      AND dn.nspname = 'warehouse'
                    """,
                    0,
                ),
                (
                    "Deferred quarantine consistency",
                    """
                    SELECT COUNT(*)
                    FROM incremental.quarantine q
                    JOIN incremental.event_outcomes o
                      ON q.event_id = o.event_id
                    WHERE q.status = 'DEFERRED'
                      AND o.status <> 'DEFERRED'
                    """,
                    0,
                ),
            ]

            for name, query, expected in checks:
                run_check(
                    cursor,
                    results,
                    name,
                    query,
                    expected,
                )

        return results

    finally:
        connection.rollback()
        connection.close()
        engine.dispose()


def summarize_results(results):
    passed = sum(
        row["status"] == "PASSED"
        for row in results
    )

    return {
        "total": len(results),
        "passed": passed,
        "failed": len(results) - passed,
    }


if __name__ == "__main__":
    results = run_quality_checks()

    for row in results:
        print(
            f'{row["status"]:6} | '
            f'{row["check_name"]} | '
            f'expected={row["expected"]} | '
            f'actual={row["actual"]}'
        )

    summary = summarize_results(results)
    print(summary)

    if summary["failed"]:
        raise SystemExit(1)
