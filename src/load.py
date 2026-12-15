from pathlib import Path
import logging
import time

from sqlalchemy import text

if __package__:
    from .database import get_engine
else:
    from database import get_engine


# ==========================================
# PROJECT PATHS
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

RAW_DATA_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DATA_DIR = BASE_DIR / "data" / "processed"
LOG_DIR = BASE_DIR / "logs"

LOG_FILE = LOG_DIR / "loading.log"

PIPELINE_NAME = "ecommerce_etl"


# ==========================================
# LOGGING CONFIGURATION
# ==========================================

logger = logging.getLogger("ecommerce_etl.load")


def setup_logging():

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    logger.setLevel(logging.INFO)
    logger.propagate = False

    if logger.handlers:
        return

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    file_handler = logging.FileHandler(
        LOG_FILE,
        mode="a",
        encoding="utf-8"
    )

    console_handler = logging.StreamHandler()

    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


# ==========================================
# STAGING TABLE CONFIGURATION
# ==========================================

STAGING_TABLES = {
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation":
        "product_category_name_translation.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv"
}


# ==========================================
# WAREHOUSE TABLE CONFIGURATION
# ==========================================

WAREHOUSE_TABLES = {
    "dim_geolocation": "dim_geolocation.csv",
    "dim_product": "dim_product.csv",
    "dim_date": "dim_date.csv",
    "dim_customer": "dim_customer.csv",
    "dim_seller": "dim_seller.csv",
    "fact_orders": "fact_orders.csv",
    "fact_sales": "fact_sales.csv",
    "fact_payments": "fact_payments.csv",
    "fact_reviews": "fact_reviews.csv"
}


# ==========================================
# EXPECTED STAGING RECORD COUNTS
# ==========================================

EXPECTED_STAGING_COUNTS = {
    "customers": 99441,
    "products": 32951,
    "sellers": 3095,
    "geolocation": 1000163,
    "category_translation": 71,
    "orders": 99441,
    "order_items": 112650,
    "payments": 103886,
    "reviews": 99224
}


# ==========================================
# EXPECTED WAREHOUSE RECORD COUNTS
# ==========================================

EXPECTED_WAREHOUSE_COUNTS = {
    "dim_geolocation": 19011,
    "dim_product": 32951,
    "dim_date": 1096,
    "dim_customer": 99441,
    "dim_seller": 3095,
    "fact_orders": 99441,
    "fact_sales": 112650,
    "fact_payments": 103886,
    "fact_reviews": 99224
}


AUDIT_TABLES = [
    "pipeline_runs",
    "data_quality_logs",
    "error_logs"
]


# ==========================================
# FILE VALIDATION
# ==========================================

def validate_input_file(file_path):

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Required file not found: {file_path}"
        )

    if file_path.stat().st_size == 0:
        raise ValueError(
            f"Empty input file: {file_path}"
        )

    logger.info(
        f"FILE VALIDATION PASSED | {file_path.name}"
    )


def validate_all_input_files():

    logger.info("Validating raw source files")

    for filename in STAGING_TABLES.values():
        validate_input_file(
            RAW_DATA_DIR / filename
        )

    logger.info("Validating processed files")

    for filename in WAREHOUSE_TABLES.values():
        validate_input_file(
            PROCESSED_DATA_DIR / filename
        )

    logger.info("All 18 loading input files validated")


# ==========================================
# DATABASE VALIDATION
# ==========================================

def validate_database_tables(engine):

    expected_tables = {
        "staging": list(STAGING_TABLES),
        "warehouse": list(WAREHOUSE_TABLES),
        "audit": AUDIT_TABLES
    }

    query = text("""
        SELECT
            table_schema,
            table_name
        FROM information_schema.tables
        WHERE table_schema IN (
            'staging',
            'warehouse',
            'audit'
        )
        AND table_type = 'BASE TABLE'
    """)

    with engine.connect() as connection:

        result = connection.execute(query)

        existing_tables = {
            (row[0], row[1])
            for row in result
        }

    for schema, tables in expected_tables.items():

        for table in tables:

            if (schema, table) not in existing_tables:
                raise RuntimeError(
                    f"Missing database table: "
                    f"{schema}.{table}"
                )

        logger.info(
            f"SCHEMA VALIDATION PASSED | "
            f"{schema} | {len(tables)} tables"
        )

    logger.info(
        "All 21 required database tables validated"
    )


# ==========================================
# LOADING PLAN
# ==========================================

def display_loading_plan():

    logger.info("=" * 60)
    logger.info("STAGING LOADING PLAN")
    logger.info("=" * 60)

    for table, count in EXPECTED_STAGING_COUNTS.items():

        logger.info(
            f"staging.{table} | "
            f"Expected records: {count:,}"
        )

    logger.info("=" * 60)
    logger.info("WAREHOUSE LOADING PLAN")
    logger.info("=" * 60)

    for table, count in EXPECTED_WAREHOUSE_COUNTS.items():

        logger.info(
            f"warehouse.{table} | "
            f"Expected records: {count:,}"
        )

    staging_total = sum(
        EXPECTED_STAGING_COUNTS.values()
    )

    warehouse_total = sum(
        EXPECTED_WAREHOUSE_COUNTS.values()
    )

    logger.info("=" * 60)
    logger.info("LOADING SUMMARY")
    logger.info("=" * 60)

    logger.info(
        f"Staging tables: {len(STAGING_TABLES)}"
    )

    logger.info(
        f"Warehouse tables: {len(WAREHOUSE_TABLES)}"
    )

    logger.info(
        f"Expected staging records: {staging_total:,}"
    )

    logger.info(
        f"Expected warehouse records: {warehouse_total:,}"
    )

    logger.info(
        f"Total expected records: "
        f"{staging_total + warehouse_total:,}"
    )


# ==========================================
# MAIN FUNCTION
# ==========================================

def main():

    setup_logging()

    start_time = time.perf_counter()

    engine = None

    try:

        logger.info("=" * 60)
        logger.info("DATABASE LOADING PRECHECK STARTED")
        logger.info("=" * 60)

        validate_all_input_files()

        engine = get_engine()

        validate_database_tables(engine)

        display_loading_plan()

        logger.info("=" * 60)
        logger.info("LOADING PRECHECK STATUS: SUCCESS")
        logger.info("No database records modified")
        logger.info("=" * 60)

    except Exception:

        logger.exception(
            "DATABASE LOADING PRECHECK FAILED"
        )

        raise

    finally:

        if engine is not None:
            engine.dispose()

        duration = time.perf_counter() - start_time

        logger.info(
            f"Execution time: {duration:.2f} seconds"
        )

        logger.info(f"Log file: {LOG_FILE}")


if __name__ == "__main__":
    main()