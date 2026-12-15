import argparse
import time

from psycopg2 import sql

if __package__:
    from .database import get_engine

    from .load import (
        STAGING_TABLES,
        WAREHOUSE_TABLES,
        EXPECTED_STAGING_COUNTS,
        EXPECTED_WAREHOUSE_COUNTS,
        validate_all_input_files,
        validate_database_tables,
        setup_logging,
        logger
    )

    from .load_staging import load_all_staging_tables
    from .load_dimensions import load_all_dimensions
    from .load_facts import load_all_facts

else:
    from database import get_engine

    from load import (
        STAGING_TABLES,
        WAREHOUSE_TABLES,
        EXPECTED_STAGING_COUNTS,
        EXPECTED_WAREHOUSE_COUNTS,
        validate_all_input_files,
        validate_database_tables,
        setup_logging,
        logger
    )

    from load_staging import load_all_staging_tables
    from load_dimensions import load_all_dimensions
    from load_facts import load_all_facts


# ==========================================
# CONFIGURATION
# ==========================================

EXPECTED_DATABASE = "ecommerce_dw"

EXPECTED_TOTAL = (
    sum(EXPECTED_STAGING_COUNTS.values())
    + sum(EXPECTED_WAREHOUSE_COUNTS.values())
)


class IntentionalFailure(RuntimeError):
    pass


# ==========================================
# DATABASE SAFETY CHECK
# ==========================================

def validate_target_database(cursor):

    cursor.execute("SELECT current_database()")

    database_name = cursor.fetchone()[0]

    if database_name != EXPECTED_DATABASE:

        raise RuntimeError(
            f"Unsafe target database: {database_name}"
        )

    logger.info(
        f"TARGET DATABASE VALIDATED | {database_name}"
    )


# ==========================================
# CAPTURE DATABASE STATE
# ==========================================

def capture_snapshot(cursor):

    snapshot = {}

    configurations = {
        "staging": EXPECTED_STAGING_COUNTS,
        "warehouse": EXPECTED_WAREHOUSE_COUNTS
    }

    for schema, tables in configurations.items():

        for table in tables:

            cursor.execute(
                sql.SQL(
                    "SELECT COUNT(*) FROM {}"
                ).format(
                    sql.Identifier(schema, table)
                )
            )

            snapshot[f"{schema}.{table}"] = (
                cursor.fetchone()[0]
            )

    cursor.execute("""
        SELECT
            SUM(price),
            SUM(freight_value),
            SUM(total_item_value)
        FROM warehouse.fact_sales
    """)

    snapshot["sales_totals"] = cursor.fetchone()

    cursor.execute("""
        SELECT SUM(payment_value)
        FROM warehouse.fact_payments
    """)

    snapshot["payment_total"] = cursor.fetchone()[0]

    return snapshot


# ==========================================
# LOCK PROJECT DATA TABLES
# ==========================================

def lock_data_tables(cursor):

    tables = [
        sql.Identifier("staging", table)
        for table in STAGING_TABLES
    ]

    tables.extend(
        sql.Identifier("warehouse", table)
        for table in WAREHOUSE_TABLES
    )

    cursor.execute(
        sql.SQL("""
            LOCK TABLE {}
            IN ACCESS EXCLUSIVE MODE
        """).format(
            sql.SQL(", ").join(tables)
        )
    )

    logger.info("PROJECT DATA TABLES LOCKED")


# ==========================================
# TRUNCATE DATA TABLES
# ==========================================

def truncate_data_tables(cursor):

    tables = [
        sql.Identifier("staging", table)
        for table in STAGING_TABLES
    ]

    tables.extend(
        sql.Identifier("warehouse", table)
        for table in WAREHOUSE_TABLES
    )

    truncate_query = sql.SQL("""
        TRUNCATE TABLE {}
        RESTART IDENTITY
        RESTRICT
    """).format(
        sql.SQL(", ").join(tables)
    )

    cursor.execute(truncate_query)

    logger.info(
        f"TRUNCATE COMPLETED | {len(tables)} tables"
    )

    logger.info("Identity sequences restarted")
    logger.info("Audit tables preserved")


# ==========================================
# VALIDATE FINAL RECORD COUNTS
# ==========================================

def validate_final_counts(snapshot):

    total_records = 0

    configurations = {
        "staging": EXPECTED_STAGING_COUNTS,
        "warehouse": EXPECTED_WAREHOUSE_COUNTS
    }

    for schema, tables in configurations.items():

        for table, expected in tables.items():

            table_name = f"{schema}.{table}"

            actual = snapshot[table_name]

            if actual != expected:

                raise ValueError(
                    f"{table_name} count mismatch | "
                    f"Expected: {expected:,} | "
                    f"Actual: {actual:,}"
                )

            total_records += actual

            logger.info(
                f"FINAL RECONCILIATION PASSED | "
                f"{table_name} | {actual:,}"
            )

    if total_records != EXPECTED_TOTAL:

        raise ValueError(
            "Overall record count mismatch"
        )

    return total_records


# ==========================================
# INTENTIONAL FAILURE INJECTION
# ==========================================

def inject_failure(selected_stage, current_stage):

    if selected_stage == current_stage:

        raise IntentionalFailure(
            f"Intentional failure after {current_stage}"
        )


# ==========================================
# FULL REFRESH
# ==========================================

def run_full_refresh(fail_after=None):

    setup_logging()

    start_time = time.perf_counter()

    engine = None
    connection = None

    before_snapshot = None
    committed = False

    try:

        logger.info("=" * 60)
        logger.info("FULL REFRESH PIPELINE STARTED")
        logger.info("=" * 60)

        validate_all_input_files()

        engine = get_engine()

        validate_database_tables(engine)

        connection = engine.raw_connection()

        connection.driver_connection.autocommit = False

        with connection.cursor() as cursor:

            validate_target_database(cursor)

            # Avoid waiting indefinitely for table locks
            cursor.execute(
                "SET LOCAL lock_timeout = '10s'"
            )

            lock_data_tables(cursor)

            before_snapshot = capture_snapshot(cursor)

            logger.info(
                "PRE-REFRESH DATABASE SNAPSHOT CAPTURED"
            )

            # All operations share one transaction
            truncate_data_tables(cursor)

            inject_failure(
                fail_after,
                "truncate"
            )

            # PHASE 1: STAGING
            logger.info("=" * 60)
            logger.info("PHASE 1: STAGING LOADING")

            staging_summary = (
                load_all_staging_tables(cursor)
            )

            staging_total = sum(
                result["loaded_records"]
                for result in staging_summary.values()
            )

            inject_failure(
                fail_after,
                "staging"
            )

            # PHASE 2: DIMENSIONS
            logger.info("=" * 60)
            logger.info("PHASE 2: DIMENSION LOADING")

            dimension_summary = (
                load_all_dimensions(cursor)
            )

            dimension_total = sum(
                dimension_summary.values()
            )

            inject_failure(
                fail_after,
                "dimensions"
            )

            # PHASE 3: FACTS
            logger.info("=" * 60)
            logger.info("PHASE 3: FACT LOADING")

            fact_summary = load_all_facts(cursor)

            fact_total = sum(
                fact_summary.values()
            )

            inject_failure(
                fail_after,
                "facts"
            )

            # PHASE 4: FINAL VALIDATION
            logger.info("=" * 60)
            logger.info("PHASE 4: FINAL VALIDATION")

            after_snapshot = capture_snapshot(cursor)

            total_records = validate_final_counts(
                after_snapshot
            )

            same_summary = (
                before_snapshot == after_snapshot
            )

            logger.info(
                f"Previous and refreshed counts/totals "
                f"match: {same_summary}"
            )

            inject_failure(
                fail_after,
                "validation"
            )

        # One commit for the complete refresh
        connection.commit()

        committed = True

        logger.info("FULL REFRESH TRANSACTION COMMITTED")

        logger.info("=" * 60)
        logger.info("FULL REFRESH SUMMARY")
        logger.info("=" * 60)

        logger.info(
            f"Staging records: {staging_total:,}"
        )

        logger.info(
            f"Dimension records: {dimension_total:,}"
        )

        logger.info(
            f"Fact records: {fact_total:,}"
        )

        logger.info(
            f"Total records: {total_records:,}"
        )

        logger.info(
            f"Counts and monetary totals unchanged: "
            f"{same_summary}"
        )

        logger.info("FULL REFRESH STATUS: SUCCESS")

        return after_snapshot

    except Exception as error:

        if connection is not None and not committed:

            connection.rollback()

            logger.warning(
                "FULL REFRESH TRANSACTION ROLLED BACK"
            )

            if before_snapshot is not None:

                with connection.cursor() as cursor:

                    cursor.execute("""
                        SET TRANSACTION
                        ISOLATION LEVEL REPEATABLE READ,
                        READ ONLY
                    """)

                    restored_snapshot = (
                        capture_snapshot(cursor)
                    )

                connection.commit()

                if restored_snapshot != before_snapshot:

                    raise RuntimeError(
                        "Rollback snapshot verification failed"
                    ) from error

                logger.info(
                    "ROLLBACK VERIFICATION PASSED"
                )

                logger.info(
                    "Previous record counts and "
                    "monetary totals restored"
                )

        elif committed:

            logger.warning(
                "Refresh already committed"
            )

        if isinstance(error, IntentionalFailure):

            logger.info(str(error))

            logger.info(
                "INTENTIONAL FAILURE TEST: PASSED"
            )

            return None

        logger.exception("FULL REFRESH STATUS: FAILED")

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

        logger.info("DATABASE CONNECTION CLOSED")


# ==========================================
# COMMAND LINE INTERFACE
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="Transactional ETL full refresh"
    )

    parser.add_argument(
        "--fail-after",
        choices=[
            "truncate",
            "staging",
            "dimensions",
            "facts",
            "validation"
        ],
        default=None,
        help="Simulate failure at a selected stage"
    )

    args = parser.parse_args()

    run_full_refresh(
        fail_after=args.fail_after
    )


if __name__ == "__main__":
    main()
