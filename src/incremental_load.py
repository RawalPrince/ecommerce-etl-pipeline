
import argparse
import re
import time
import traceback

from datetime import datetime
from decimal import Decimal

from database import get_engine
from load import setup_logging, logger


PIPELINE_NAME = "customer_order_incremental"

VALID_ORDER_STATUSES = {
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "canceled",
    "unavailable"
}


class IntentionalFailure(RuntimeError):
    pass


# ============================================================
# TRANSFORMATION HELPERS
# ============================================================

def normalize_text(value):

    if value is None:
        return None

    return str(value).strip().lower() or None


def normalize_zip(value):

    if value is None:
        return None

    value = str(value).strip().zfill(5)

    if not re.fullmatch(r"[0-9]{5}", value):
        raise ValueError(f"Invalid ZIP code: {value}")

    return value


def validate_id(value):

    if not isinstance(value, str):
        raise ValueError("Invalid business key")

    if not re.fullmatch(r"[a-f0-9]{32}", value):
        raise ValueError(f"Invalid business key: {value}")

    return value


def parse_timestamp(value):

    if value is None:
        return None

    result = datetime.fromisoformat(value)

    if result.tzinfo is not None:
        raise ValueError(
            "Expected timezone-naive Olist timestamp"
        )

    return result


def calculate_days(end, start):

    if end is None or start is None:
        return None

    return (
        Decimal(str((end - start).total_seconds()))
        / Decimal("86400")
    ).quantize(Decimal("0.01"))


def transform_customer(payload):

    state = str(payload["state"]).strip().upper()

    if not re.fullmatch(r"[A-Z]{2}", state):
        raise ValueError("Invalid customer state")

    city = normalize_text(payload["city"])

    if not city:
        raise ValueError("Missing customer city")

    return {
        "customer_id":
            validate_id(payload["customer_id"]),
        "customer_unique_id":
            validate_id(payload["customer_unique_id"]),
        "zip_code_prefix":
            normalize_zip(payload["zip_code_prefix"]),
        "city": city,
        "state": state
    }


def transform_order(payload):

    status = normalize_text(
        payload["order_status"]
    )

    if status not in VALID_ORDER_STATUSES:
        raise ValueError(
            f"Invalid order status: {status}"
        )

    purchase = parse_timestamp(
        payload["order_purchase_timestamp"]
    )

    approved = parse_timestamp(
        payload.get("order_approved_at")
    )

    carrier = parse_timestamp(
        payload.get("order_delivered_carrier_date")
    )

    delivered = parse_timestamp(
        payload.get("order_delivered_customer_date")
    )

    estimated = parse_timestamp(
        payload["order_estimated_delivery_date"]
    )

    if purchase is None or estimated is None:
        raise ValueError(
            "Missing required order timestamps"
        )

    delivery_days = calculate_days(
        delivered, purchase
    )

    if (
        delivery_days is not None
        and delivery_days < 0
    ):
        delivery_days = None

    return {
        "order_id":
            validate_id(payload["order_id"]),
        "customer_id":
            validate_id(payload["customer_id"]),
        "order_status": status,
        "purchase_date_key":
            int(purchase.strftime("%Y%m%d")),
        "order_purchase_timestamp": purchase,
        "order_approved_at": approved,
        "order_delivered_carrier_date": carrier,
        "order_delivered_customer_date": delivered,
        "order_estimated_delivery_date": estimated,
        "delivery_days": delivery_days,
        "delivery_delay_days":
            calculate_days(delivered, estimated)
    }


# ============================================================
# WATERMARK MANAGEMENT
# ============================================================

def get_watermark(cursor):

    cursor.execute("""
        SELECT last_change_id
        FROM incremental.watermarks
        WHERE pipeline_name = %s
        FOR UPDATE
    """, (PIPELINE_NAME,))

    result = cursor.fetchone()

    if result is None:
        raise RuntimeError(
            "Watermark has not been initialized"
        )

    return result[0]


def get_high_watermark(cursor, low):

    # Block source writers while determining and
    # processing the current source boundary.

    cursor.execute("""
        LOCK TABLE incremental.source_changes
        IN SHARE MODE
    """)

    cursor.execute("""
        SELECT COALESCE(MAX(change_id), %s)
        FROM incremental.source_changes
    """, (low,))

    return max(low, cursor.fetchone()[0])


def update_watermark(cursor, high):

    cursor.execute("""
        UPDATE incremental.watermarks
        SET
            last_change_id = %s,
            updated_at = clock_timestamp()
        WHERE pipeline_name = %s
    """, (high, PIPELINE_NAME))

    if cursor.rowcount != 1:
        raise RuntimeError("Watermark update failed")


# ============================================================
# INCREMENTAL EXTRACTION
# ============================================================

def extract_changes(cursor, low, high):

    cursor.execute("""
        SELECT
            change_id,
            entity_type,
            business_key,
            payload,
            source_updated_at
        FROM incremental.source_changes
        WHERE change_id > %s
          AND change_id <= %s
        ORDER BY change_id
    """, (low, high))

    return cursor.fetchall()


# ============================================================
# CUSTOMER UPSERT
# ============================================================

def upsert_customer(
    cursor,
    change_id,
    source_updated_at,
    data
):

    cursor.execute("""
        SELECT geolocation_key
        FROM warehouse.dim_geolocation
        WHERE zip_code_prefix = %s
    """, (data["zip_code_prefix"],))

    geography = cursor.fetchone()

    geo_key = geography[0] if geography else None

    cursor.execute("""
        SELECT
            customer_key,
            customer_unique_id,
            zip_code_prefix,
            city,
            state,
            geolocation_key,
            last_change_id
        FROM incremental.dim_customer
        WHERE customer_id = %s
    """, (data["customer_id"],))

    existing = cursor.fetchone()

    values = (
        data["customer_unique_id"],
        data["zip_code_prefix"],
        data["city"],
        data["state"],
        geo_key
    )

    if existing and existing[-1] >= change_id:
        return "unchanged"

    if existing is None:
        action = "inserted"
    elif tuple(existing[1:6]) == values:
        action = "unchanged"
    else:
        action = "updated"

    cursor.execute("""
        INSERT INTO incremental.dim_customer (
            customer_id,
            customer_unique_id,
            zip_code_prefix,
            city,
            state,
            geolocation_key,
            last_change_id,
            source_updated_at
        )
        VALUES (
            %s, %s, %s, %s,
            %s, %s, %s, %s
        )
        ON CONFLICT (customer_id)
        DO UPDATE SET
            customer_unique_id =
                EXCLUDED.customer_unique_id,
            zip_code_prefix =
                EXCLUDED.zip_code_prefix,
            city = EXCLUDED.city,
            state = EXCLUDED.state,
            geolocation_key =
                EXCLUDED.geolocation_key,
            last_change_id =
                EXCLUDED.last_change_id,
            source_updated_at =
                EXCLUDED.source_updated_at
        WHERE incremental.dim_customer.last_change_id
              < EXCLUDED.last_change_id
        RETURNING customer_key
    """, (
        data["customer_id"],
        *values,
        change_id,
        source_updated_at
    ))

    result = cursor.fetchone()

    if result is None:
        raise RuntimeError("Customer UPSERT failed")

    if existing and result[0] != existing[0]:
        raise RuntimeError(
            "Customer surrogate key changed"
        )

    return action


# ============================================================
# ORDER UPSERT
# ============================================================

def upsert_order(
    cursor,
    change_id,
    source_updated_at,
    data
):

    cursor.execute("""
        SELECT customer_key
        FROM incremental.dim_customer
        WHERE customer_id = %s
    """, (data["customer_id"],))

    customer = cursor.fetchone()

    if customer is None:
        raise ValueError(
            f"Missing customer: {data['customer_id']}"
        )

    customer_key = customer[0]

    cursor.execute("""
        SELECT COUNT(*)
        FROM warehouse.dim_date
        WHERE date_key = %s
    """, (data["purchase_date_key"],))

    if cursor.fetchone()[0] != 1:
        raise ValueError(
            "Purchase date missing from date dimension"
        )

    cursor.execute("""
        SELECT
            order_key,
            customer_key,
            purchase_date_key,
            order_status,
            order_purchase_timestamp,
            order_approved_at,
            order_delivered_carrier_date,
            order_delivered_customer_date,
            order_estimated_delivery_date,
            delivery_days,
            delivery_delay_days,
            last_change_id
        FROM incremental.fact_orders
        WHERE order_id = %s
    """, (data["order_id"],))

    existing = cursor.fetchone()

    values = (
        customer_key,
        data["purchase_date_key"],
        data["order_status"],
        data["order_purchase_timestamp"],
        data["order_approved_at"],
        data["order_delivered_carrier_date"],
        data["order_delivered_customer_date"],
        data["order_estimated_delivery_date"],
        data["delivery_days"],
        data["delivery_delay_days"]
    )

    if existing and existing[-1] >= change_id:
        return "unchanged"

    if existing is None:
        action = "inserted"
    elif tuple(existing[1:11]) == values:
        action = "unchanged"
    else:
        action = "updated"

    cursor.execute("""
        INSERT INTO incremental.fact_orders (
            order_id,
            customer_key,
            purchase_date_key,
            order_status,
            order_purchase_timestamp,
            order_approved_at,
            order_delivered_carrier_date,
            order_delivered_customer_date,
            order_estimated_delivery_date,
            delivery_days,
            delivery_delay_days,
            last_change_id,
            source_updated_at
        )
        VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s
        )
        ON CONFLICT (order_id)
        DO UPDATE SET
            customer_key =
                EXCLUDED.customer_key,
            purchase_date_key =
                EXCLUDED.purchase_date_key,
            order_status =
                EXCLUDED.order_status,
            order_purchase_timestamp =
                EXCLUDED.order_purchase_timestamp,
            order_approved_at =
                EXCLUDED.order_approved_at,
            order_delivered_carrier_date =
                EXCLUDED.order_delivered_carrier_date,
            order_delivered_customer_date =
                EXCLUDED.order_delivered_customer_date,
            order_estimated_delivery_date =
                EXCLUDED.order_estimated_delivery_date,
            delivery_days =
                EXCLUDED.delivery_days,
            delivery_delay_days =
                EXCLUDED.delivery_delay_days,
            last_change_id =
                EXCLUDED.last_change_id,
            source_updated_at =
                EXCLUDED.source_updated_at
        WHERE incremental.fact_orders.last_change_id
              < EXCLUDED.last_change_id
        RETURNING order_key
    """, (
        data["order_id"],
        *values,
        change_id,
        source_updated_at
    ))

    result = cursor.fetchone()

    if result is None:
        raise RuntimeError("Order UPSERT failed")

    if existing and result[0] != existing[0]:
        raise RuntimeError(
            "Order surrogate key changed"
        )

    return action


# ============================================================
# DATA QUALITY VALIDATION
# ============================================================

def validate_incremental(
    cursor,
    metrics,
    before_counts
):

    checks = []

    def check(name, query, expected, params=None):

        cursor.execute(query, params)

        actual = cursor.fetchone()[0]

        if actual != expected:

            raise RuntimeError(
                f"{name} | Expected={expected} | "
                f"Actual={actual}"
            )

        checks.append((name, expected, actual))

        logger.info(
            f"PASSED | {name} | Actual={actual}"
        )

    check(
        "customer_record_count",
        """
        SELECT COUNT(*)
        FROM incremental.dim_customer
        """,
        before_counts["customers"]
        + metrics["customer_inserted"]
    )

    check(
        "order_record_count",
        """
        SELECT COUNT(*)
        FROM incremental.fact_orders
        """,
        before_counts["orders"]
        + metrics["order_inserted"]
    )

    check(
        "duplicate_customers",
        """
        SELECT COUNT(*) - COUNT(DISTINCT customer_id)
        FROM incremental.dim_customer
        """,
        0
    )

    check(
        "duplicate_orders",
        """
        SELECT COUNT(*) - COUNT(DISTINCT order_id)
        FROM incremental.fact_orders
        """,
        0
    )

    check(
        "orphan_orders",
        """
        SELECT COUNT(*)
        FROM incremental.fact_orders o
        LEFT JOIN incremental.dim_customer c
            ON o.customer_key = c.customer_key
        WHERE c.customer_key IS NULL
        """,
        0
    )

    check(
        "invalid_order_dates",
        """
        SELECT COUNT(*)
        FROM incremental.fact_orders
        WHERE purchase_date_key IS DISTINCT FROM
            TO_CHAR(
                order_purchase_timestamp,
                'YYYYMMDD'
            )::INTEGER
        """,
        0
    )

    check(
        "negative_delivery_duration",
        """
        SELECT COUNT(*)
        FROM incremental.fact_orders
        WHERE delivery_days < 0
        """,
        0
    )

    check(
        "customer_geography_mismatches",
        """
        SELECT COUNT(*)
        FROM incremental.dim_customer c
        LEFT JOIN warehouse.dim_geolocation g
            ON c.zip_code_prefix = g.zip_code_prefix
        WHERE c.geolocation_key
            IS DISTINCT FROM g.geolocation_key
        """,
        0
    )

    processed = (
        metrics["inserted"]
        + metrics["updated"]
        + metrics["unchanged"]
    )

    if processed != metrics["extracted"]:
        raise RuntimeError(
            "Extracted/processed reconciliation failed"
        )

    checks.append((
        "event_count_reconciliation",
        metrics["extracted"],
        processed
    ))

    return checks


# ============================================================
# AUDIT LOGGING
# ============================================================

def start_audit_run(connection):

    with connection.cursor() as cursor:

        cursor.execute("""
            INSERT INTO audit.pipeline_runs (
                pipeline_name,
                status,
                start_time
            )
            VALUES (
                %s,
                'RUNNING',
                clock_timestamp()
            )
            RETURNING run_id
        """, (PIPELINE_NAME,))

        run_id = cursor.fetchone()[0]

    connection.commit()

    return run_id


def finish_success(
    cursor,
    run_id,
    low,
    high,
    metrics,
    checks,
    duration
):

    cursor.execute("""
        INSERT INTO incremental.batch_metrics (
            run_id,
            low_watermark,
            high_watermark,
            extracted_records,
            inserted_records,
            updated_records,
            unchanged_records,
            duration_seconds
        )
        VALUES (
            %s, %s, %s, %s,
            %s, %s, %s, %s
        )
    """, (
        run_id,
        low,
        high,
        metrics["extracted"],
        metrics["inserted"],
        metrics["updated"],
        metrics["unchanged"],
        round(duration, 4)
    ))

    for name, expected, actual in checks:

        cursor.execute("""
            INSERT INTO audit.data_quality_logs (
                run_id,
                table_name,
                check_name,
                check_type,
                status,
                details
            )
            VALUES (
                %s, %s, %s,
                'INCREMENTAL',
                'PASSED',
                %s
            )
        """, (
            run_id,
            "incremental",
            name,
            f"Expected={expected}; Actual={actual}"
        ))

    cursor.execute("""
        UPDATE audit.pipeline_runs
        SET
            status = 'SUCCESS',
            end_time = clock_timestamp(),
            records_extracted = %s,
            records_transformed = %s,
            records_loaded = %s
        WHERE run_id = %s
          AND status = 'RUNNING'
    """, (
        metrics["extracted"],
        metrics["extracted"],
        metrics["inserted"] + metrics["updated"],
        run_id
    ))

    if cursor.rowcount != 1:
        raise RuntimeError(
            "Audit finalization failed"
        )


def finish_failure(
    connection,
    run_id,
    error,
    stack_trace,
    extracted,
    stage
):

    with connection.cursor() as cursor:

        cursor.execute("""
            INSERT INTO audit.error_logs (
                run_id,
                pipeline_stage,
                error_type,
                error_message,
                stack_trace
            )
            VALUES (%s, %s, %s, %s, %s)
        """, (
            run_id,
            stage,
            type(error).__name__,
            str(error),
            stack_trace
        ))

        cursor.execute("""
            UPDATE audit.pipeline_runs
            SET
                status = 'FAILED',
                end_time = clock_timestamp(),
                records_extracted = %s,
                records_loaded = 0,
                error_message = %s
            WHERE run_id = %s
              AND status = 'RUNNING'
        """, (
            extracted,
            str(error),
            run_id
        ))

    connection.commit()


# ============================================================
# MAIN INCREMENTAL PIPELINE
# ============================================================

def run_incremental(fail_after=None):

    setup_logging()

    start = time.perf_counter()

    engine = get_engine()
    connection = engine.raw_connection()

    run_id = None
    committed = False
    stage = "LOAD"

    metrics = {
        "extracted": 0,
        "inserted": 0,
        "updated": 0,
        "unchanged": 0,
        "customer_inserted": 0,
        "order_inserted": 0
    }

    try:

        connection.driver_connection.autocommit = False

        with connection.cursor() as cursor:

            cursor.execute("SELECT current_database()")

            if cursor.fetchone()[0] != "ecommerce_dw":
                raise RuntimeError("Unsafe database")

        connection.rollback()

        run_id = start_audit_run(connection)

        with connection.cursor() as cursor:

            cursor.execute(
                "SET LOCAL lock_timeout = '10s'"
            )

            # Serialize incremental pipeline executions.

            low = get_watermark(cursor)

            stage = "EXTRACT"

            high = get_high_watermark(cursor, low)

            logger.info(
                f"WATERMARK | Low={low} | High={high}"
            )

            changes = extract_changes(
                cursor, low, high
            )

            metrics["extracted"] = len(changes)

            logger.info(
                f"EXTRACTED EVENTS | {len(changes)}"
            )

            cursor.execute("""
                SELECT COUNT(*)
                FROM incremental.dim_customer
            """)

            customer_count = cursor.fetchone()[0]

            cursor.execute("""
                SELECT COUNT(*)
                FROM incremental.fact_orders
            """)

            order_count = cursor.fetchone()[0]

            before_counts = {
                "customers": customer_count,
                "orders": order_count
            }

            # Load dimensions before dependent facts.
            # Preserve change order within each entity.

            for entity in ("CUSTOMER", "ORDER"):

                for event in changes:

                    (
                        change_id,
                        entity_type,
                        business_key,
                        payload,
                        source_updated_at
                    ) = event

                    if entity_type != entity:
                        continue

                    stage = "TRANSFORM"

                    if entity == "CUSTOMER":

                        data = transform_customer(payload)

                        if (
                            data["customer_id"]
                            != business_key
                        ):
                            raise ValueError(
                                "Customer event key mismatch"
                            )

                        stage = "LOAD"

                        action = upsert_customer(
                            cursor,
                            change_id,
                            source_updated_at,
                            data
                        )

                        if action == "inserted":
                            metrics[
                                "customer_inserted"
                            ] += 1

                    else:

                        data = transform_order(payload)

                        if data["order_id"] != business_key:
                            raise ValueError(
                                "Order event key mismatch"
                            )

                        stage = "LOAD"

                        action = upsert_order(
                            cursor,
                            change_id,
                            source_updated_at,
                            data
                        )

                        if action == "inserted":
                            metrics["order_inserted"] += 1

                    metrics[action] += 1

                logger.info(
                    f"ENTITY PROCESSING COMPLETE | {entity}"
                )

                if (
                    fail_after == "customers"
                    and entity == "CUSTOMER"
                ):
                    raise IntentionalFailure(
                        "Failure after customer loading"
                    )

            stage = "VALIDATION"

            checks = validate_incremental(
                cursor,
                metrics,
                before_counts
            )

            stage = "LOAD"

            update_watermark(cursor, high)

            if fail_after == "watermark":

                raise IntentionalFailure(
                    "Failure after watermark update"
                )

            finish_success(
                cursor,
                run_id,
                low,
                high,
                metrics,
                checks,
                time.perf_counter() - start
            )

        # Data, watermark and success audit commit together.

        connection.commit()
        committed = True

        logger.info("=" * 60)
        logger.info("INCREMENTAL PIPELINE SUMMARY")
        logger.info("=" * 60)

        for key, value in metrics.items():

            logger.info(f"{key}: {value}")

        logger.info(f"Previous watermark: {low}")
        logger.info(f"Committed watermark: {high}")

        logger.info(
            "INCREMENTAL PIPELINE STATUS: SUCCESS"
        )

        return metrics

    except Exception as error:

        stack_trace = traceback.format_exc()

        if not committed:

            connection.rollback()

            logger.info(
                "INCREMENTAL TRANSACTION ROLLED BACK"
            )

            if run_id is not None:

                try:

                    finish_failure(
                        connection,
                        run_id,
                        error,
                        stack_trace,
                        metrics["extracted"],
                        stage
                    )

                except Exception:

                    connection.rollback()

                    logger.exception(
                        "Failure audit could not be saved"
                    )

                    raise error

        if isinstance(error, IntentionalFailure):

            logger.info(
                "INTENTIONAL FAILURE INJECTED"
            )

            return None

        logger.exception(
            "INCREMENTAL PIPELINE STATUS: FAILED"
        )

        raise

    finally:

        connection.close()
        engine.dispose()

        logger.info(
            f"Execution time: "
            f"{time.perf_counter() - start:.3f}s"
        )


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--fail-after",
        choices=["customers", "watermark"],
        default=None
    )

    args = parser.parse_args()

    run_incremental(
        fail_after=args.fail_after
    )

