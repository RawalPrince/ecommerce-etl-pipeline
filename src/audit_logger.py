import argparse
import time
import traceback

from sqlalchemy import text

if __package__:
    from .database import get_engine
    from .full_refresh import run_full_refresh
    from .load import (
        setup_logging,
        logger,
        EXPECTED_STAGING_COUNTS,
        EXPECTED_WAREHOUSE_COUNTS
    )
else:
    from database import get_engine
    from full_refresh import run_full_refresh
    from load import (
        setup_logging,
        logger,
        EXPECTED_STAGING_COUNTS,
        EXPECTED_WAREHOUSE_COUNTS
    )


PIPELINE_NAME = "ecommerce_full_refresh"


class SimulatedPipelineFailure(RuntimeError):
    pass


# ==========================================
# AUDIT LOGGER
# ==========================================

class AuditLogger:

    def __init__(self, engine):
        self.engine = engine

    # ======================================
    # START PIPELINE RUN
    # ======================================

    def start_run(self, pipeline_name):

        query = text("""
            INSERT INTO audit.pipeline_runs (
                pipeline_name,
                start_time,
                status
            )
            VALUES (
                :pipeline_name,
                clock_timestamp(),
                'RUNNING'
            )
            RETURNING run_id
        """)

        with self.engine.begin() as conn:

            run_id = conn.execute(
                query,
                {"pipeline_name": pipeline_name}
            ).scalar_one()

        logger.info(
            f"AUDIT RUN CREATED | Run ID: {run_id}"
        )

        return run_id

    # ======================================
    # DATA QUALITY LOGGING
    # ======================================

    def log_quality(
        self,
        run_id,
        table_name,
        check_name,
        check_type,
        total_records,
        failed_records,
        status,
        details
    ):

        query = text("""
            INSERT INTO audit.data_quality_logs (
                run_id,
                table_name,
                check_name,
                check_type,
                total_records,
                failed_records,
                status,
                details
            )
            VALUES (
                :run_id,
                :table_name,
                :check_name,
                :check_type,
                :total_records,
                :failed_records,
                :status,
                :details
            )
        """)

        with self.engine.begin() as conn:

            conn.execute(
                query,
                {
                    "run_id": run_id,
                    "table_name": table_name,
                    "check_name": check_name,
                    "check_type": check_type,
                    "total_records": total_records,
                    "failed_records": failed_records,
                    "status": status,
                    "details": details
                }
            )

        logger.info(
            f"QUALITY LOG SAVED | "
            f"{table_name} | {check_name} | {status}"
        )

    # ======================================
    # ERROR LOGGING
    # ======================================

    def log_error(
        self,
        run_id,
        pipeline_stage,
        error,
        stack_trace=None,
        table_name=None
    ):

        query = text("""
            INSERT INTO audit.error_logs (
                run_id,
                pipeline_stage,
                table_name,
                error_type,
                error_message,
                stack_trace
            )
            VALUES (
                :run_id,
                :pipeline_stage,
                :table_name,
                :error_type,
                :error_message,
                :stack_trace
            )
        """)

        with self.engine.begin() as conn:

            conn.execute(
                query,
                {
                    "run_id": run_id,
                    "pipeline_stage": pipeline_stage,
                    "table_name": table_name,
                    "error_type": type(error).__name__,
                    "error_message": str(error),
                    "stack_trace": stack_trace
                }
            )

        logger.info(
            f"ERROR LOG SAVED | Run ID: {run_id}"
        )

    # ======================================
    # FINISH PIPELINE RUN
    # ======================================

    def finish_run(
        self,
        run_id,
        status,
        records_extracted=0,
        records_transformed=0,
        records_loaded=0,
        records_rejected=0,
        error_message=None
    ):

        query = text("""
            UPDATE audit.pipeline_runs
            SET
                end_time = clock_timestamp(),
                status = :status,
                records_extracted = :extracted,
                records_transformed = :transformed,
                records_loaded = :loaded,
                records_rejected = :rejected,
                error_message = :error_message
            WHERE run_id = :run_id
              AND status = 'RUNNING'
        """)

        with self.engine.begin() as conn:

            result = conn.execute(
                query,
                {
                    "run_id": run_id,
                    "status": status,
                    "extracted": records_extracted,
                    "transformed": records_transformed,
                    "loaded": records_loaded,
                    "rejected": records_rejected,
                    "error_message": error_message
                }
            )

            if result.rowcount != 1:
                raise RuntimeError(
                    "Unable to finalize audit run"
                )

        logger.info(
            f"AUDIT RUN FINISHED | "
            f"Run ID: {run_id} | Status: {status}"
        )


# ==========================================
# STORE TABLE RECONCILIATION RESULTS
# ==========================================

def log_reconciliation(audit, run_id, snapshot):

    configurations = {
        "staging": EXPECTED_STAGING_COUNTS,
        "warehouse": EXPECTED_WAREHOUSE_COUNTS
    }

    for schema, tables in configurations.items():

        for table, expected in tables.items():

            table_name = f"{schema}.{table}"
            actual = snapshot[table_name]

            difference = abs(actual - expected)

            status = (
                "PASSED"
                if difference == 0
                else "FAILED"
            )

            audit.log_quality(
                run_id=run_id,
                table_name=table_name,
                check_name="record_count_reconciliation",
                check_type="RECONCILIATION",
                total_records=actual,
                failed_records=None,
                status=status,
                details=(
                    f"Expected={expected}; "
                    f"Actual={actual}; "
                    f"Difference={difference}"
                )
            )


# ==========================================
# STORE MONETARY VALIDATION RESULTS
# ==========================================

def log_monetary_checks(audit, run_id, snapshot):

    from decimal import Decimal

    price, freight, total = snapshot["sales_totals"]

    checks = [
        (
            "warehouse.fact_sales",
            "total_item_price",
            price,
            Decimal("13591643.70")
        ),
        (
            "warehouse.fact_sales",
            "total_freight_value",
            freight,
            Decimal("2251909.54")
        ),
        (
            "warehouse.fact_sales",
            "total_item_value",
            total,
            Decimal("15843553.24")
        ),
        (
            "warehouse.fact_payments",
            "total_payment_value",
            snapshot["payment_total"],
            Decimal("16008872.12")
        )
    ]

    for table, name, actual, expected in checks:

        audit.log_quality(
            run_id=run_id,
            table_name=table,
            check_name=name,
            check_type="MONETARY",
            total_records=snapshot[table],
            failed_records=None,
            status=(
                "PASSED"
                if actual == expected
                else "FAILED"
            ),
            details=(
                f"Expected={expected}; Actual={actual}"
            )
        )


# ==========================================
# AUDITED PIPELINE EXECUTION
# ==========================================

def run_audited_pipeline(fail_after=None):

    setup_logging()

    start_time = time.perf_counter()

    engine = get_engine()
    audit = AuditLogger(engine)

    run_id = None
    data_committed = False

    try:

        with engine.connect() as conn:

            database = conn.execute(
                text("SELECT current_database()")
            ).scalar_one()

            if database != "ecommerce_dw":
                raise RuntimeError(
                    f"Unsafe database: {database}"
                )

        run_id = audit.start_run(PIPELINE_NAME)

        snapshot = run_full_refresh(
            fail_after=fail_after
        )

        if snapshot is None:

            raise SimulatedPipelineFailure(
                f"Intentional failure after {fail_after}; "
                "rollback verified by full_refresh"
            )

        data_committed = True

        log_reconciliation(
            audit,
            run_id,
            snapshot
        )

        log_monetary_checks(
            audit,
            run_id,
            snapshot
        )

        staging_total = sum(
            snapshot[f"staging.{table}"]
            for table in EXPECTED_STAGING_COUNTS
        )

        warehouse_total = sum(
            snapshot[f"warehouse.{table}"]
            for table in EXPECTED_WAREHOUSE_COUNTS
        )

        audit.finish_run(
            run_id=run_id,
            status="SUCCESS",
            records_loaded=(
                staging_total + warehouse_total
            )
        )

        logger.info(
            "AUDITED PIPELINE STATUS: SUCCESS"
        )

    except Exception as error:

        stack_trace = traceback.format_exc()

        if data_committed:

            logger.exception(
                "DATA COMMITTED BUT AUDIT FINALIZATION FAILED"
            )

            # Do not falsely report a data rollback.
            # Leave the run for audit reconciliation.
            raise

        if run_id is not None:

            try:

                audit.log_error(
                    run_id=run_id,
                    pipeline_stage="LOAD",
                    error=error,
                    stack_trace=stack_trace
                )

                audit.finish_run(
                    run_id=run_id,
                    status="FAILED",
                    records_loaded=0,
                    error_message=str(error)
                )

            except Exception:

                logger.exception(
                    "DATABASE AUDIT LOGGING FAILED"
                )

                raise

        if isinstance(
            error,
            SimulatedPipelineFailure
        ):

            logger.info(
                "INTENTIONAL FAILURE AUDIT TEST: PASSED"
            )

        else:

            logger.exception(
                "AUDITED PIPELINE STATUS: FAILED"
            )

            raise

    finally:

        engine.dispose()

        logger.info(
            f"Total execution time: "
            f"{time.perf_counter() - start_time:.2f}s"
        )


# ==========================================
# COMMAND LINE INTERFACE
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="Audited full refresh pipeline"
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
        default=None
    )

    args = parser.parse_args()

    run_audited_pipeline(
        fail_after=args.fail_after
    )


if __name__ == "__main__":
    main()
