import csv
import json
import sys

from pathlib import Path

import pytest


BASE_DIR = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(BASE_DIR / "src"),
)

from database import get_engine


REPORT_DIR = BASE_DIR / "logs" / "day9"


@pytest.fixture(scope="module")
def engine():
    value = get_engine()
    yield value
    value.dispose()


def scalar(engine, query, params=()):
    with engine.connect() as connection:
        return connection.exec_driver_sql(
            query, params
        ).scalar_one()


@pytest.mark.parametrize(
    "index_name",
    [
        "idx_d9_orders_customer_date",
        "idx_d9_canceled_orders",
        "idx_d9_sales_product_cover",
        "idx_d9_payments_customer_date",
    ],
)
def test_indexes_exist(engine, index_name):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM pg_indexes
        WHERE schemaname = 'warehouse'
          AND indexname = %s
        """,
        (index_name,),
    ) == 1


def test_partial_index(engine):
    assert scalar(
        engine,
        """
        SELECT i.indpred IS NOT NULL
        FROM pg_index i
        JOIN pg_class c
            ON c.oid = i.indexrelid
        WHERE c.relname =
            'idx_d9_canceled_orders'
        """
    )


def test_covering_index(engine):
    assert scalar(
        engine,
        """
        SELECT i.indnatts > i.indnkeyatts
        FROM pg_index i
        JOIN pg_class c
            ON c.oid = i.indexrelid
        WHERE c.relname =
            'idx_d9_sales_product_cover'
        """
    )


@pytest.mark.parametrize(
    "view_name",
    [
        "mv_daily_sales",
        "mv_product_sales",
    ],
)
def test_materialized_views(engine, view_name):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM pg_matviews
        WHERE schemaname = 'performance'
          AND matviewname = %s
          AND ispopulated
        """,
        (view_name,),
    ) == 1


def test_daily_sales_item_count(engine):
    assert scalar(
        engine,
        """
        SELECT SUM(total_items)
        FROM performance.mv_daily_sales
        """
    ) == 112650


def test_daily_sales_reconciliation(engine):
    assert scalar(
        engine,
        """
        SELECT
            (
                SELECT SUM(product_value)
                FROM performance.mv_daily_sales
            ) = (
                SELECT SUM(price)
                FROM warehouse.fact_sales
            )
        """
    )


def test_product_sales_reconciliation(engine):
    assert scalar(
        engine,
        """
        SELECT
            (
                SELECT SUM(total_value)
                FROM performance.mv_product_sales
            ) = (
                SELECT SUM(total_item_value)
                FROM warehouse.fact_sales
            )
        """
    )


def test_partitioned_table(engine):
    assert scalar(
        engine,
        """
        SELECT relkind = 'p'
        FROM pg_class
        WHERE oid =
            'performance.fact_sales_partitioned'
            ::regclass
        """
    )


def test_partition_count(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM pg_inherits
        WHERE inhparent =
            'performance.fact_sales_partitioned'
            ::regclass
        """
    ) == 4


def test_partitioned_record_count(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM performance.fact_sales_partitioned
        """
    ) == 112650


def test_unpartitioned_record_count(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM performance.fact_sales_unpartitioned
        """
    ) == 112650


def test_default_partition_empty(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM performance.fact_sales_default
        """
    ) == 0


def test_partition_monetary_reconciliation(engine):
    assert scalar(
        engine,
        """
        SELECT
            (
                SELECT SUM(total_item_value)
                FROM performance.fact_sales_partitioned
            ) = (
                SELECT SUM(total_item_value)
                FROM warehouse.fact_sales
            )
        """
    )


def test_partition_row_equivalence(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM (
            (
                SELECT *
                FROM performance.fact_sales_partitioned

                EXCEPT ALL

                SELECT *
                FROM warehouse.fact_sales
            )
            UNION ALL
            (
                SELECT *
                FROM warehouse.fact_sales

                EXCEPT ALL

                SELECT *
                FROM performance.fact_sales_partitioned
            )
        ) differences
        """
    ) == 0


def test_partition_pruning(engine):
    with engine.connect() as connection:
        plan = connection.exec_driver_sql(
            """
            EXPLAIN (FORMAT JSON)
            SELECT SUM(price)
            FROM performance.fact_sales_partitioned
            WHERE date_key
                BETWEEN 20180101 AND 20181231
            """
        ).scalar_one()

    text = json.dumps(plan)

    assert "fact_sales_2018" in text
    assert "fact_sales_2017" not in text
    assert "fact_sales_2016" not in text
    assert "fact_sales_default" not in text


@pytest.fixture(scope="module")
def benchmark_results():
    with (
        REPORT_DIR / "benchmark_results.csv"
    ).open() as file:
        return list(csv.DictReader(file))


def test_benchmark_count(benchmark_results):
    assert len(benchmark_results) == 12


def test_query_equivalence(benchmark_results):
    assert all(
        row["equivalent_results"] == "True"
        for row in benchmark_results
    )


def test_positive_execution_times(
    benchmark_results,
):
    assert all(
        float(row["before_ms"]) >= 0
        and float(row["after_ms"]) >= 0
        for row in benchmark_results
    )


def test_execution_plans(benchmark_results):
    for row in benchmark_results:
        name = row["benchmark"]

        for phase in ["before", "after"]:
            path = (
                REPORT_DIR
                / "execution_plans"
                / f"{name}_{phase}.json"
            )

            plan = json.loads(path.read_text())

            assert "Plan" in plan
            assert "Execution Time" in plan


def test_bulk_loading_results():
    with (
        REPORT_DIR / "bulk_loading_results.csv"
    ).open() as file:
        rows = list(csv.DictReader(file))

    assert len(rows) == 3

    assert {
        row["method"] for row in rows
    } == {
        "row_by_row",
        "batch_insert",
        "copy",
    }

    assert all(
        int(row["records"]) == 10000
        and row["reconciled"] == "True"
        for row in rows
    )


def test_storage_report():
    with (
        REPORT_DIR / "storage_report.csv"
    ).open() as file:
        rows = list(csv.DictReader(file))

    assert len(rows) > 0

    assert all(
        int(row["total_bytes"]) >= 0
        for row in rows
    )


def test_summary_report():
    summary = json.loads(
        (REPORT_DIR / "summary.json").read_text()
    )

    assert summary["total_query_benchmarks"] == 12

    assert summary["all_results_equivalent"]

    assert (
        summary["improved_queries"]
        + summary["non_improved_queries"]
        == 12
    )


def test_original_warehouse_preserved(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM warehouse.fact_orders
        """
    ) == 99441


def test_original_sales_preserved(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM warehouse.fact_sales
        """
    ) == 112650


def test_reliability_events_preserved(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM incremental.reliability_events
        """
    ) >= 10
