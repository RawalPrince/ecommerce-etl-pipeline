import csv
import hashlib
import json
import statistics
import time

from io import StringIO
from pathlib import Path

from database import get_engine


BASE_DIR = Path(__file__).resolve().parents[1]
REPORT_DIR = BASE_DIR / "logs" / "day9"
PLAN_DIR = REPORT_DIR / "execution_plans"

REPETITIONS = 7

INDEXES = [
    "idx_d9_orders_customer_date",
    "idx_d9_canceled_orders",
    "idx_d9_sales_product_cover",
    "idx_d9_payments_customer_date",
]

BENCHMARKS = {}


def save_csv(path, rows):
    if not rows:
        return

    with path.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0]),
        )
        writer.writeheader()
        writer.writerows(rows)


def fetch_scalar(cursor, query, params=()):
    cursor.execute(query, params)
    return cursor.fetchone()[0]


def result_digest(cursor, query):
    cursor.execute(query)

    rows = sorted(
        repr(row)
        for row in cursor.fetchall()
    )

    digest = hashlib.sha256()

    for row in rows:
        digest.update(row.encode("utf-8"))
        digest.update(b"\n")

    return digest.hexdigest()


def configure_benchmarks(cursor):
    customer = fetch_scalar(
        cursor,
        """
        SELECT customer_key
        FROM warehouse.fact_orders
        GROUP BY customer_key
        ORDER BY COUNT(*) DESC, customer_key
        LIMIT 1
        """,
    )

    product = fetch_scalar(
        cursor,
        """
        SELECT product_key
        FROM warehouse.fact_sales
        GROUP BY product_key
        ORDER BY COUNT(*) DESC, product_key
        LIMIT 1
        """,
    )

    BENCHMARKS.update({
        "customer_orders": f"""
            SELECT
                order_id,
                order_status,
                purchase_date_key
            FROM warehouse.fact_orders
            WHERE customer_key = {int(customer)}
              AND purchase_date_key >= 20170101
            ORDER BY purchase_date_key, order_id
        """,

        "canceled_orders": """
            SELECT
                purchase_date_key,
                COUNT(*) AS total_orders
            FROM warehouse.fact_orders
            WHERE order_status = 'canceled'
              AND purchase_date_key
                  BETWEEN 20180101 AND 20181231
            GROUP BY purchase_date_key
        """,

        "product_sales": f"""
            SELECT
                SUM(price),
                SUM(freight_value)
            FROM warehouse.fact_sales
            WHERE product_key = {int(product)}
              AND date_key
                  BETWEEN 20170101 AND 20181231
        """,

        "customer_payments": f"""
            SELECT SUM(payment_value)
            FROM warehouse.fact_payments
            WHERE customer_key = {int(customer)}
              AND date_key >= 20170101
        """,
    })


def explain_query(cursor, query):
    cursor.execute(
        """
        EXPLAIN (
            ANALYZE,
            BUFFERS,
            FORMAT JSON
        )
        """ + query
    )

    result = cursor.fetchone()[0]

    if isinstance(result, str):
        result = json.loads(result)

    return result[0]


def collect_nodes(plan):
    nodes = [plan["Node Type"]]

    for child in plan.get("Plans", []):
        nodes.extend(collect_nodes(child))

    return nodes


def measure_query(cursor, name, phase, query):
    # Warm-up execution

    explain_query(cursor, query)

    measurements = [
        explain_query(cursor, query)
        for _ in range(REPETITIONS)
    ]

    times = [
        item["Execution Time"]
        for item in measurements
    ]

    representative = min(
        measurements,
        key=lambda item: abs(
            item["Execution Time"]
            - statistics.median(times)
        ),
    )

    plan = representative["Plan"]

    path = PLAN_DIR / f"{name}_{phase}.json"

    path.write_text(
        json.dumps(
            representative,
            indent=2,
            default=str,
        )
    )

    return {
        "median_ms": statistics.median(times),
        "min_ms": min(times),
        "max_ms": max(times),
        "shared_hit_blocks": plan.get(
            "Shared Hit Blocks", 0
        ),
        "shared_read_blocks": plan.get(
            "Shared Read Blocks", 0
        ),
        "plan_nodes": ", ".join(
            collect_nodes(plan)
        ),
    }


def compare(
    name,
    category,
    before,
    after,
    equivalent,
):
    baseline = before["median_ms"]
    optimized = after["median_ms"]

    improvement = (
        (baseline - optimized)
        / baseline * 100
        if baseline > 0
        else 0
    )

    return {
        "benchmark": name,
        "category": category,
        "before_ms": round(baseline, 4),
        "after_ms": round(optimized, 4),
        "improvement_percent": round(
            improvement, 2
        ),
        "speedup": round(
            baseline / optimized, 2
        ) if optimized > 0 else None,
        "before_min_ms": before["min_ms"],
        "before_max_ms": before["max_ms"],
        "after_min_ms": after["min_ms"],
        "after_max_ms": after["max_ms"],
        "before_shared_hit_blocks":
            before["shared_hit_blocks"],
        "after_shared_hit_blocks":
            after["shared_hit_blocks"],
        "before_shared_read_blocks":
            before["shared_read_blocks"],
        "after_shared_read_blocks":
            after["shared_read_blocks"],
        "before_plan": before["plan_nodes"],
        "after_plan": after["plan_nodes"],
        "equivalent_results": equivalent,
    }


def remove_day9_indexes(cursor):
    # Existing Day 5 indexes are preserved.

    for index in INDEXES:
        cursor.execute(
            f"DROP INDEX IF EXISTS warehouse.{index}"
        )


def setup_performance_objects(cursor):
    sql_path = (
        BASE_DIR
        / "sql"
        / "performance_setup.sql"
    )

    cursor.execute(sql_path.read_text())


def benchmark_indexes(cursor):
    print("\n===== INDEX BENCHMARKS =====")

    configure_benchmarks(cursor)
    remove_day9_indexes(cursor)

    for table in [
        "fact_orders",
        "fact_sales",
        "fact_payments",
    ]:
        cursor.execute(
            f"ANALYZE warehouse.{table}"
        )

    baseline = {}
    baseline_digests = {}

    for name, query in BENCHMARKS.items():
        baseline_digests[name] = result_digest(
            cursor, query
        )

        baseline[name] = measure_query(
            cursor,
            name,
            "before",
            query,
        )

    setup_performance_objects(cursor)

    results = []

    for name, query in BENCHMARKS.items():
        optimized = measure_query(
            cursor,
            name,
            "after",
            query,
        )

        equivalent = (
            baseline_digests[name]
            == result_digest(cursor, query)
        )

        results.append(
            compare(
                name,
                "INDEX",
                baseline[name],
                optimized,
                equivalent,
            )
        )

    return results


def benchmark_pair(
    cursor,
    name,
    category,
    before_query,
    after_query,
):
    equivalent = (
        result_digest(cursor, before_query)
        == result_digest(cursor, after_query)
    )

    if not equivalent:
        raise AssertionError(
            f"Non-equivalent queries: {name}"
        )

    before = measure_query(
        cursor,
        name,
        "before",
        before_query,
    )

    after = measure_query(
        cursor,
        name,
        "after",
        after_query,
    )

    return compare(
        name,
        category,
        before,
        after,
        equivalent,
    )


def benchmark_query_rewrites(cursor):
    print("\n===== QUERY REWRITE BENCHMARKS =====")

    results = []

    # Correlated subquery versus pre-aggregated JOIN.
    # Restrict both queries to the same customer set.

    before = """
        SELECT
            c.customer_key,
            (
                SELECT SUM(p.payment_value)
                FROM warehouse.fact_payments p
                WHERE p.customer_key = c.customer_key
            ) AS total_payment
        FROM warehouse.dim_customer c
        WHERE c.customer_key <= 10000
    """

    after = """
        SELECT
            c.customer_key,
            p.total_payment
        FROM warehouse.dim_customer c
        LEFT JOIN (
            SELECT
                customer_key,
                SUM(payment_value) AS total_payment
            FROM warehouse.fact_payments
            WHERE customer_key <= 10000
            GROUP BY customer_key
        ) p
            ON c.customer_key = p.customer_key
        WHERE c.customer_key <= 10000
    """

    results.append(
        benchmark_pair(
            cursor,
            "correlated_subquery_vs_join",
            "QUERY_REWRITE",
            before,
            after,
        )
    )

    # Materialized CTE versus inlined CTE.

    before = """
        WITH sales AS MATERIALIZED (
            SELECT *
            FROM warehouse.fact_sales
        )
        SELECT SUM(price)
        FROM sales
        WHERE date_key = 20180115
    """

    after = """
        WITH sales AS NOT MATERIALIZED (
            SELECT *
            FROM warehouse.fact_sales
        )
        SELECT SUM(price)
        FROM sales
        WHERE date_key = 20180115
    """

    results.append(
        benchmark_pair(
            cursor,
            "cte_materialization",
            "QUERY_REWRITE",
            before,
            after,
        )
    )

    # Calculate window functions after aggregation.

    before = """
        SELECT DISTINCT
            date_key,
            SUM(price) OVER (
                PARTITION BY date_key
            ) AS daily_sales
        FROM warehouse.fact_sales
    """

    after = """
        SELECT
            date_key,
            SUM(price) AS daily_sales
        FROM warehouse.fact_sales
        GROUP BY date_key
    """

    results.append(
        benchmark_pair(
            cursor,
            "window_vs_group_by",
            "QUERY_REWRITE",
            before,
            after,
        )
    )

    return results


def benchmark_materialized_views(cursor):
    print("\n===== MATERIALIZED VIEW BENCHMARKS =====")

    results = []

    before = """
        SELECT
            date_key,
            COUNT(*) AS total_items,
            COUNT(DISTINCT order_id) AS total_orders,
            SUM(price) AS product_value,
            SUM(freight_value) AS freight_value,
            SUM(total_item_value) AS total_value
        FROM warehouse.fact_sales
        GROUP BY date_key
    """

    after = """
        SELECT
            date_key,
            total_items,
            total_orders,
            product_value,
            freight_value,
            total_value
        FROM performance.mv_daily_sales
    """

    results.append(
        benchmark_pair(
            cursor,
            "daily_sales_materialized_view",
            "MATERIALIZED_VIEW",
            before,
            after,
        )
    )

    before = """
        SELECT
            p.product_key,
            p.product_id,
            p.category_name_english,
            COUNT(s.sales_key),
            SUM(s.price),
            SUM(s.freight_value),
            SUM(s.total_item_value)
        FROM warehouse.dim_product p
        JOIN warehouse.fact_sales s
            ON p.product_key = s.product_key
        GROUP BY
            p.product_key,
            p.product_id,
            p.category_name_english
    """

    after = """
        SELECT
            product_key,
            product_id,
            category_name_english,
            total_items,
            product_value,
            freight_value,
            total_value
        FROM performance.mv_product_sales
    """

    results.append(
        benchmark_pair(
            cursor,
            "product_sales_materialized_view",
            "MATERIALIZED_VIEW",
            before,
            after,
        )
    )

    return results


def benchmark_partitioning(cursor):
    print("\n===== PARTITIONING BENCHMARKS =====")

    results = []

    filters = {
        "single_year": """
            WHERE date_key
                BETWEEN 20180101 AND 20181231
        """,
        "single_month": """
            WHERE date_key
                BETWEEN 20180101 AND 20180131
        """,
        "all_years": "",
    }

    for name, condition in filters.items():
        before = f"""
            SELECT COUNT(*), SUM(price)
            FROM performance.fact_sales_unpartitioned
            {condition}
        """

        after = f"""
            SELECT COUNT(*), SUM(price)
            FROM performance.fact_sales_partitioned
            {condition}
        """

        results.append(
            benchmark_pair(
                cursor,
                f"partition_{name}",
                "PARTITIONING",
                before,
                after,
            )
        )

    return results


def benchmark_bulk_loading(cursor):
    print("\n===== BULK LOADING BENCHMARK =====")

    cursor.execute(
        """
        SELECT
            sales_key,
            product_key,
            date_key,
            price
        FROM warehouse.fact_sales
        ORDER BY sales_key
        LIMIT 10000
        """
    )

    rows = cursor.fetchall()

    cursor.execute(
        """
        CREATE TEMP TABLE d9_load_benchmark (
            sales_key BIGINT PRIMARY KEY,
            product_key BIGINT NOT NULL,
            date_key INTEGER NOT NULL,
            price NUMERIC(12,2) NOT NULL
        )
        ON COMMIT DROP
        """
    )

    insert_sql = """
        INSERT INTO d9_load_benchmark
        VALUES (%s, %s, %s, %s)
    """

    expected_total = sum(
        row[3] for row in rows
    )

    results = []

    from psycopg2.extras import execute_values

    for method in [
        "row_by_row",
        "batch_insert",
        "copy",
    ]:
        durations = []

        for _ in range(3):
            cursor.execute(
                "TRUNCATE d9_load_benchmark"
            )

            started = time.perf_counter()

            if method == "row_by_row":
                for row in rows:
                    cursor.execute(
                        insert_sql, row
                    )

            elif method == "batch_insert":
                execute_values(
                    cursor,
                    """
                    INSERT INTO d9_load_benchmark
                    VALUES %s
                    """,
                    rows,
                    page_size=1000,
                )

            else:
                buffer = StringIO()

                writer = csv.writer(buffer)
                writer.writerows(rows)
                buffer.seek(0)

                cursor.copy_expert(
                    """
                    COPY d9_load_benchmark
                    FROM STDIN
                    WITH (FORMAT CSV)
                    """,
                    buffer,
                )

            duration = (
                time.perf_counter() - started
            )

            durations.append(duration)

            cursor.execute(
                """
                SELECT COUNT(*), SUM(price)
                FROM d9_load_benchmark
                """
            )

            count, total = cursor.fetchone()

            assert count == len(rows)
            assert total == expected_total

        median = statistics.median(durations)

        results.append({
            "method": method,
            "records": len(rows),
            "median_seconds": round(median, 6),
            "records_per_second": round(
                len(rows) / median, 2
            ),
            "reconciled": True,
        })

    return results


def benchmark_refresh_cost(cursor):
    results = {}

    for view in [
        "mv_daily_sales",
        "mv_product_sales",
    ]:
        started = time.perf_counter()

        cursor.execute(
            f"""
            REFRESH MATERIALIZED VIEW
            performance.{view}
            """
        )

        results[view] = round(
            time.perf_counter() - started,
            6,
        )

    return results


def main():
    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    PLAN_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    engine = get_engine()
    connection = engine.raw_connection()

    started = time.perf_counter()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SET TRANSACTION
                ISOLATION LEVEL REPEATABLE READ
                """
            )

            cursor.execute(
                "SELECT current_database()"
            )

            if cursor.fetchone()[0] != "ecommerce_dw":
                raise RuntimeError(
                    "Unexpected database"
                )

            cursor.execute(
                "SET LOCAL lock_timeout = '10s'"
            )

            results = benchmark_indexes(cursor)

            results.extend(
                benchmark_query_rewrites(cursor)
            )

            results.extend(
                benchmark_materialized_views(cursor)
            )

            results.extend(
                benchmark_partitioning(cursor)
            )

            bulk_results = benchmark_bulk_loading(
                cursor
            )

            refresh_cost = benchmark_refresh_cost(
                cursor
            )

            assert all(
                row["equivalent_results"]
                for row in results
            )

        connection.commit()

        save_csv(
            REPORT_DIR / "benchmark_results.csv",
            results,
        )

        save_csv(
            REPORT_DIR / "bulk_loading_results.csv",
            bulk_results,
        )

        improved = [
            row for row in results
            if row["improvement_percent"] > 0
        ]

        best = max(
            results,
            key=lambda row:
                row["improvement_percent"],
        )

        summary = {
            "total_query_benchmarks": len(results),
            "improved_queries": len(improved),
            "non_improved_queries":
                len(results) - len(improved),
            "all_results_equivalent": True,
            "repetitions_per_query": REPETITIONS,
            "best_benchmark": best["benchmark"],
            "best_improvement_percent":
                best["improvement_percent"],
            "materialized_view_refresh_seconds":
                refresh_cost,
            "duration_seconds": round(
                time.perf_counter() - started,
                3,
            ),
        }

        (REPORT_DIR / "summary.json").write_text(
            json.dumps(summary, indent=2)
        )

        print("\n===== QUERY PERFORMANCE RESULTS =====")

        for row in results:
            print(
                f'{row["benchmark"]:36} | '
                f'{row["before_ms"]:10.4f} ms -> '
                f'{row["after_ms"]:10.4f} ms | '
                f'{row["improvement_percent"]:8.2f}%'
            )

        print("\n===== BULK LOADING RESULTS =====")

        for row in bulk_results:
            print(row)

        print("\n===== PERFORMANCE SUMMARY =====")
        print(json.dumps(summary, indent=2))

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()
        engine.dispose()


if __name__ == "__main__":
    main()
