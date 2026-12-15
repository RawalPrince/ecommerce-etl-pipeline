import csv
import json
import time
import statistics
from pathlib import Path

from psycopg2 import sql

if __package__:
    from .database import get_engine
    from .load import setup_logging, logger
else:
    from database import get_engine
    from load import setup_logging, logger


BASE_DIR = Path(__file__).resolve().parent.parent
REPORT_DIR = BASE_DIR / "logs" / "performance"

BENCHMARK_RUNS = 5


# ==========================================
# INDEX CONFIGURATION
# ==========================================

INDEXES = [
    (
        "idx_bench_sales_date",
        "fact_sales",
        ["date_key"]
    ),
    (
        "idx_bench_sales_product",
        "fact_sales",
        ["product_key"]
    ),
    (
        "idx_bench_sales_seller",
        "fact_sales",
        ["seller_key"]
    ),
    (
        "idx_bench_orders_status_date",
        "fact_orders",
        ["order_status", "purchase_date_key"]
    ),
    (
        "idx_bench_payments_customer",
        "fact_payments",
        ["customer_key"]
    ),
    (
        "idx_bench_reviews_date",
        "fact_reviews",
        ["date_key"]
    ),
    (
        "idx_bench_customer_unique",
        "dim_customer",
        ["customer_unique_id"]
    )
]


# ==========================================
# BENCHMARK QUERIES
# ==========================================

QUERIES = {

    "daily_sales": """
        SELECT
            date_key,
            COUNT(*) AS items_sold,
            SUM(price) AS sales
        FROM warehouse.fact_sales
        WHERE date_key = 20171124
        GROUP BY date_key
    """,

    "product_sales": """
        SELECT
            product_key,
            COUNT(*) AS items_sold,
            SUM(price) AS sales
        FROM warehouse.fact_sales
        WHERE product_key = (
            SELECT MIN(product_key)
            FROM warehouse.dim_product
        )
        GROUP BY product_key
    """,

    "seller_sales": """
        SELECT
            seller_key,
            COUNT(*) AS items_sold,
            SUM(price) AS sales
        FROM warehouse.fact_sales
        WHERE seller_key = (
            SELECT MIN(seller_key)
            FROM warehouse.dim_seller
        )
        GROUP BY seller_key
    """,

    "cancelled_orders": """
        SELECT
            order_id,
            order_status,
            purchase_date_key
        FROM warehouse.fact_orders
        WHERE order_status = 'canceled'
          AND purchase_date_key
              BETWEEN 20170101 AND 20171231
    """,

    "customer_payments": """
        SELECT
            customer_key,
            SUM(payment_value) AS total_paid
        FROM warehouse.fact_payments
        WHERE customer_key = (
            SELECT MIN(customer_key)
            FROM warehouse.dim_customer
        )
        GROUP BY customer_key
    """,

    "daily_reviews": """
        SELECT
            date_key,
            COUNT(*) AS total_reviews,
            AVG(review_score) AS average_score
        FROM warehouse.fact_reviews
        WHERE date_key = 20171201
        GROUP BY date_key
    """,

    "repeat_customer_lookup": """
        SELECT
            customer_id,
            customer_unique_id,
            city,
            state
        FROM warehouse.dim_customer
        WHERE customer_unique_id = (
            SELECT customer_unique_id
            FROM warehouse.dim_customer
            WHERE customer_key = (
                SELECT MIN(customer_key)
                FROM warehouse.dim_customer
            )
        )
    """,

    "full_sales_aggregation": """
        SELECT
            SUM(price) AS total_sales,
            SUM(freight_value) AS total_freight
        FROM warehouse.fact_sales
    """
}


# ==========================================
# SAFETY CHECK
# ==========================================

def validate_database(cursor):

    cursor.execute("SELECT current_database()")

    database = cursor.fetchone()[0]

    if database != "ecommerce_dw":
        raise RuntimeError(
            f"Unsafe database: {database}"
        )

    logger.info(
        f"DATABASE VALIDATED | {database}"
    )


# ==========================================
# DISPLAY EXISTING INDEXES
# ==========================================

def display_indexes(cursor):

    cursor.execute("""
        SELECT
            tablename,
            indexname,
            indexdef
        FROM pg_indexes
        WHERE schemaname = 'warehouse'
        ORDER BY tablename, indexname
    """)

    rows = cursor.fetchall()

    for table, name, definition in rows:

        logger.info(
            f"INDEX | {table} | {name}"
        )

    logger.info(
        f"Total warehouse indexes: {len(rows)}"
    )


# ==========================================
# REMOVE PREVIOUS BENCHMARK INDEXES
# ==========================================

def drop_benchmark_indexes(cursor):

    for index_name, _, _ in INDEXES:

        cursor.execute(
            sql.SQL(
                "DROP INDEX IF EXISTS {}"
            ).format(
                sql.Identifier(
                    "warehouse",
                    index_name
                )
            )
        )

    logger.info(
        "Previous benchmark indexes removed"
    )


# ==========================================
# UPDATE PLANNER STATISTICS
# ==========================================

def analyze_tables(cursor):

    tables = sorted({
        table
        for _, table, _ in INDEXES
    })

    for table in tables:

        cursor.execute(
            sql.SQL("ANALYZE {}").format(
                sql.Identifier(
                    "warehouse",
                    table
                )
            )
        )

    logger.info(
        "PostgreSQL planner statistics updated"
    )


# ==========================================
# CREATE INDEXES
# ==========================================

def create_indexes(cursor):

    start = time.perf_counter()

    for index_name, table, columns in INDEXES:

        query = sql.SQL("""
            CREATE INDEX {}
            ON {} ({})
        """).format(
            sql.Identifier(index_name),
            sql.Identifier("warehouse", table),
            sql.SQL(", ").join(
                sql.Identifier(column)
                for column in columns
            )
        )

        cursor.execute(query)

        logger.info(
            f"INDEX CREATED | {index_name}"
        )

    logger.info(
        f"Index creation time: "
        f"{time.perf_counter() - start:.3f}s"
    )


# ==========================================
# EXTRACT EXECUTION PLAN NODE TYPES
# ==========================================

def get_plan_nodes(plan):

    nodes = [plan["Node Type"]]

    for child in plan.get("Plans", []):

        nodes.extend(
            get_plan_nodes(child)
        )

    return nodes


# ==========================================
# EXECUTE EXPLAIN ANALYZE
# ==========================================

def explain_query(cursor, query):

    cursor.execute(
        "EXPLAIN "
        "(ANALYZE, BUFFERS, FORMAT JSON) "
        + query
    )

    return cursor.fetchone()[0][0]


# ==========================================
# BENCHMARK INDIVIDUAL QUERY
# ==========================================

def benchmark_query(cursor, name, query, phase):

    # Warm-up execution
    explain_query(cursor, query)

    times = []
    planning_times = []
    plans = []

    for _ in range(BENCHMARK_RUNS):

        result = explain_query(
            cursor,
            query
        )

        times.append(
            result["Execution Time"]
        )

        planning_times.append(
            result["Planning Time"]
        )

        plans.append(result)

    median_time = statistics.median(times)

    representative_plan = min(
        plans,
        key=lambda p: abs(
            p["Execution Time"] - median_time
        )
    )

    root = representative_plan["Plan"]

    nodes = get_plan_nodes(root)

    output_file = (
        REPORT_DIR
        / f"{name}_{phase}.json"
    )

    with output_file.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            representative_plan,
            file,
            indent=4
        )

    result = {
        "query": name,
        "median_ms": median_time,
        "min_ms": min(times),
        "max_ms": max(times),
        "planning_ms": statistics.median(
            planning_times
        ),
        "shared_hit_blocks": root.get(
            "Shared Hit Blocks", 0
        ),
        "shared_read_blocks": root.get(
            "Shared Read Blocks", 0
        ),
        "plan_nodes": " -> ".join(nodes)
    }

    logger.info(
        f"{phase.upper()} | {name} | "
        f"Median: {median_time:.3f}ms"
    )

    logger.info(
        f"PLAN | {result['plan_nodes']}"
    )

    return result


# ==========================================
# BENCHMARK ALL QUERIES
# ==========================================

def benchmark_all(cursor, phase):

    results = {}

    for name, query in QUERIES.items():

        results[name] = benchmark_query(
            cursor,
            name,
            query,
            phase
        )

    return results


# ==========================================
# INDEX STORAGE ANALYSIS
# ==========================================

def display_index_storage(cursor):

    cursor.execute("""
        SELECT
            indexrelname,
            pg_relation_size(indexrelid),
            pg_size_pretty(
                pg_relation_size(indexrelid)
            )
        FROM pg_stat_user_indexes
        WHERE schemaname = 'warehouse'
          AND LEFT(indexrelname, 10) =
              'idx_bench_'
        ORDER BY indexrelname
    """)

    total_bytes = 0

    for name, size_bytes, pretty_size in (
        cursor.fetchall()
    ):

        total_bytes += size_bytes

        logger.info(
            f"INDEX STORAGE | "
            f"{name} | {pretty_size}"
        )

    logger.info(
        f"Total benchmark index storage: "
        f"{total_bytes / 1024 / 1024:.2f} MB"
    )


# ==========================================
# COMPARE BENCHMARK RESULTS
# ==========================================

def compare_results(before, after):

    report = []

    logger.info("=" * 60)
    logger.info("PERFORMANCE COMPARISON")
    logger.info("=" * 60)

    for name in QUERIES:

        old = before[name]["median_ms"]
        new = after[name]["median_ms"]

        improvement = (
            (old - new) / old * 100
            if old > 0
            else 0
        )

        speedup = (
            old / new
            if new > 0
            else None
        )

        logger.info(
            f"{name} | "
            f"Before: {old:.3f}ms | "
            f"After: {new:.3f}ms | "
            f"Improvement: {improvement:.2f}%"
        )

        report.append({
            "query": name,
            "before_ms": old,
            "after_ms": new,
            "improvement_percent": round(
                improvement, 2
            ),
            "speedup": (
                round(speedup, 2)
                if speedup is not None
                else ""
            ),
            "before_plan": before[name][
                "plan_nodes"
            ],
            "after_plan": after[name][
                "plan_nodes"
            ],
            "before_hit_blocks": before[name][
                "shared_hit_blocks"
            ],
            "after_hit_blocks": after[name][
                "shared_hit_blocks"
            ],
            "before_read_blocks": before[name][
                "shared_read_blocks"
            ],
            "after_read_blocks": after[name][
                "shared_read_blocks"
            ]
        })

    return report


# ==========================================
# SAVE PERFORMANCE REPORT
# ==========================================

def save_report(report):

    output_file = (
        REPORT_DIR
        / "benchmark_results.csv"
    )

    with output_file.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(report[0].keys())
        )

        writer.writeheader()
        writer.writerows(report)

    logger.info(
        f"BENCHMARK REPORT SAVED | "
        f"{output_file}"
    )


# ==========================================
# MAIN
# ==========================================

def main():

    setup_logging()

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    start = time.perf_counter()

    engine = None
    connection = None

    try:

        logger.info("=" * 60)
        logger.info(
            "DATABASE OPTIMIZATION STARTED"
        )
        logger.info("=" * 60)

        engine = get_engine()

        connection = engine.raw_connection()

        connection.driver_connection.autocommit = False

        with connection.cursor() as cursor:

            validate_database(cursor)

            cursor.execute(
                "SET LOCAL lock_timeout = '10s'"
            )

            drop_benchmark_indexes(cursor)

            analyze_tables(cursor)

            logger.info("=" * 60)
            logger.info("EXISTING INDEXES")

            display_indexes(cursor)

            logger.info("=" * 60)
            logger.info("BASELINE BENCHMARK")

            before = benchmark_all(
                cursor,
                "before"
            )

            logger.info("=" * 60)
            logger.info("CREATING INDEXES")

            create_indexes(cursor)

            analyze_tables(cursor)

            logger.info("=" * 60)
            logger.info("OPTIMIZED BENCHMARK")

            after = benchmark_all(
                cursor,
                "after"
            )

            display_index_storage(cursor)

            report = compare_results(
                before,
                after
            )

        connection.commit()

        save_report(report)

        logger.info("=" * 60)
        logger.info(
            "DATABASE OPTIMIZATION STATUS: SUCCESS"
        )

        logger.info(
            f"Indexes created: {len(INDEXES)}"
        )

        logger.info(
            f"Queries benchmarked: {len(QUERIES)}"
        )

        logger.info(
            f"Measured executions: "
            f"{len(QUERIES) * BENCHMARK_RUNS * 2}"
        )

    except Exception:

        if connection is not None:
            connection.rollback()

        logger.exception(
            "DATABASE OPTIMIZATION FAILED"
        )

        raise

    finally:

        if connection is not None:
            connection.close()

        if engine is not None:
            engine.dispose()

        logger.info(
            f"Total execution time: "
            f"{time.perf_counter() - start:.2f}s"
        )

        logger.info(
            "DATABASE CONNECTION CLOSED"
        )


if __name__ == "__main__":
    main()
