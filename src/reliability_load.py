import argparse
import hashlib
import json
import time
import traceback
from collections import Counter

from psycopg2 import Error
from psycopg2.extras import Json

from database import get_engine
from load import setup_logging, logger
from incremental_load import (
    transform_customer,
    transform_order,
)

PIPELINE_NAME = "reliability_incremental"

RETRYABLE_CODES = {
    "40001",  # Serialization failure
    "40P01",  # Deadlock
    "55P03",  # Lock unavailable
}


class IntentionalFailure(Exception):
    pass


class DeferredEvent(Exception):
    pass


class RejectedEvent(Exception):
    pass


def start_run(cursor):
    cursor.execute(
        """
        INSERT INTO audit.pipeline_runs (
            pipeline_name, status
        )
        VALUES (%s, 'RUNNING')
        RETURNING run_id
        """,
        (PIPELINE_NAME,),
    )
    return cursor.fetchone()[0]


def get_watermarks(cursor):
    cursor.execute(
        """
        SELECT last_change_id
        FROM incremental.watermarks
        WHERE pipeline_name = %s
        FOR UPDATE
        """,
        (PIPELINE_NAME,),
    )

    low = cursor.fetchone()[0]

    cursor.execute(
        """
        LOCK TABLE incremental.reliability_events
        IN SHARE MODE
        """
    )

    cursor.execute(
        """
        SELECT COALESCE(MAX(event_id), 0)
        FROM incremental.reliability_events
        """
    )

    high = max(low, cursor.fetchone()[0])

    return low, high


def extract_events(cursor, low, high):
    cursor.execute(
        """
        SELECT
            event_id,
            entity_type,
            business_key,
            source_version,
            payload
        FROM incremental.reliability_events
        WHERE event_id > %s
          AND event_id <= %s
        ORDER BY event_id
        """,
        (low, high),
    )
    new_events = cursor.fetchall()

    cursor.execute(
        """
        SELECT
            e.event_id,
            e.entity_type,
            e.business_key,
            e.source_version,
            e.payload
        FROM incremental.reliability_events e
        JOIN incremental.quarantine q
          ON q.event_id = e.event_id
        WHERE q.status = 'DEFERRED'
          AND e.event_id <= %s
        ORDER BY e.event_id
        """,
        (low,),
    )
    deferred_events = cursor.fetchall()

    events = new_events + deferred_events

    # Process dimensions before dependent facts.
    events.sort(
        key=lambda row: (
            0 if row[1] == "CUSTOMER" else 1,
            row[0],
        )
    )

    return events, len(new_events), len(deferred_events)


def check_version(
    cursor,
    entity_type,
    business_key,
    version,
    payload,
):
    cursor.execute(
        """
        SELECT source_version, payload
        FROM incremental.entity_versions
        WHERE entity_type = %s
          AND business_key = %s
        FOR UPDATE
        """,
        (entity_type, business_key),
    )

    existing = cursor.fetchone()

    if existing is None:
        return "NEW"

    existing_version, existing_payload = existing

    if version < existing_version:
        return "STALE"

    if version == existing_version:
        if payload == existing_payload:
            return "DUPLICATE"

        raise RejectedEvent(
            "Conflicting payload for the same source version"
        )

    return "NEW"


def apply_customer(cursor, business_key, payload):
    data = transform_customer(payload)

    if data["customer_id"] != business_key:
        raise RejectedEvent("Customer business key mismatch")

    cursor.execute(
        """
        SELECT geolocation_key
        FROM incremental.dim_geolocation
        WHERE zip_code_prefix = %s
        """,
        (data["zip_code_prefix"],),
    )

    geo = cursor.fetchone()
    geolocation_key = geo[0] if geo else None

    cursor.execute(
        """
        INSERT INTO incremental.dim_customer (
            customer_id,
            customer_unique_id,
            zip_code_prefix,
            city,
            state,
            geolocation_key
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (customer_id)
        DO UPDATE SET
            customer_unique_id =
                EXCLUDED.customer_unique_id,
            zip_code_prefix =
                EXCLUDED.zip_code_prefix,
            city = EXCLUDED.city,
            state = EXCLUDED.state,
            geolocation_key =
                EXCLUDED.geolocation_key
        """,
        (
            data["customer_id"],
            data["customer_unique_id"],
            data["zip_code_prefix"],
            data["city"],
            data["state"],
            geolocation_key,
        ),
    )


def apply_order(cursor, business_key, payload):
    data = transform_order(payload)

    if data["order_id"] != business_key:
        raise RejectedEvent("Order business key mismatch")

    cursor.execute(
        """
        SELECT customer_key
        FROM incremental.dim_customer
        WHERE customer_id = %s
        """,
        (data["customer_id"],),
    )

    customer = cursor.fetchone()

    if customer is None:
        raise DeferredEvent(
            "Required customer dimension is missing"
        )

    cursor.execute(
        """
        SELECT 1
        FROM incremental.dim_date
        WHERE date_key = %s
        """,
        (data["purchase_date_key"],),
    )

    if cursor.fetchone() is None:
        raise DeferredEvent(
            "Required calendar date is missing"
        )

    cursor.execute(
        """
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
            delivery_delay_days
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s
        )
        ON CONFLICT (order_id)
        DO UPDATE SET
            customer_key = EXCLUDED.customer_key,
            purchase_date_key =
                EXCLUDED.purchase_date_key,
            order_status = EXCLUDED.order_status,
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
            delivery_days = EXCLUDED.delivery_days,
            delivery_delay_days =
                EXCLUDED.delivery_delay_days
        """,
        (
            data["order_id"],
            customer[0],
            data["purchase_date_key"],
            data["order_status"],
            data["order_purchase_timestamp"],
            data["order_approved_at"],
            data["order_delivered_carrier_date"],
            data["order_delivered_customer_date"],
            data["order_estimated_delivery_date"],
            data["delivery_days"],
            data["delivery_delay_days"],
        ),
    )


def save_version(cursor, event):
    event_id, entity_type, key, version, payload = event

    cursor.execute(
        """
        INSERT INTO incremental.entity_versions (
            entity_type,
            business_key,
            source_version,
            payload,
            last_event_id
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (entity_type, business_key)
        DO UPDATE SET
            source_version = EXCLUDED.source_version,
            payload = EXCLUDED.payload,
            last_event_id = EXCLUDED.last_event_id,
            updated_at = clock_timestamp()
        WHERE incremental.entity_versions.source_version
              < EXCLUDED.source_version
        """,
        (
            entity_type,
            key,
            version,
            Json(payload),
            event_id,
        ),
    )

    if cursor.rowcount != 1:
        raise RuntimeError("Version update was not applied")


def record_outcome(
    cursor,
    event,
    run_id,
    status,
    reason=None,
):
    event_id, _, _, _, payload = event

    cursor.execute(
        """
        INSERT INTO incremental.event_outcomes (
            event_id, run_id, status, reason
        )
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (event_id)
        DO UPDATE SET
            run_id = EXCLUDED.run_id,
            status = EXCLUDED.status,
            reason = EXCLUDED.reason,
            attempts =
                incremental.event_outcomes.attempts + 1,
            processed_at = clock_timestamp()
        """,
        (event_id, run_id, status, reason),
    )

    if status in ("DEFERRED", "REJECTED"):
        cursor.execute(
            """
            INSERT INTO incremental.quarantine (
                event_id, status, reason, payload
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (event_id)
            DO UPDATE SET
                status = EXCLUDED.status,
                reason = EXCLUDED.reason,
                attempts =
                    incremental.quarantine.attempts + 1,
                last_seen_at = clock_timestamp()
            """,
            (
                event_id,
                status,
                reason,
                Json(payload),
            ),
        )
    else:
        cursor.execute(
            """
            UPDATE incremental.quarantine
            SET status = 'RESOLVED',
                last_seen_at = clock_timestamp()
            WHERE event_id = %s
              AND status = 'DEFERRED'
            """,
            (event_id,),
        )


def process_event(cursor, event, run_id):
    event_id, entity_type, key, version, payload = event

    cursor.execute("SAVEPOINT event_processing")

    try:
        if not isinstance(payload, dict):
            raise RejectedEvent(
                "Event payload must be a JSON object"
            )

        status = check_version(
            cursor,
            entity_type,
            key,
            version,
            payload,
        )

        if status == "NEW":
            if entity_type == "CUSTOMER":
                apply_customer(cursor, key, payload)
            elif entity_type == "ORDER":
                apply_order(cursor, key, payload)
            else:
                raise RejectedEvent("Unknown entity type")

            save_version(cursor, event)
            status = "APPLIED"

        reason = None

    except DeferredEvent as exc:
        cursor.execute(
            "ROLLBACK TO SAVEPOINT event_processing"
        )
        status = "DEFERRED"
        reason = str(exc)

    except (
        RejectedEvent,
        ValueError,
        KeyError,
        TypeError,
    ) as exc:
        cursor.execute(
            "ROLLBACK TO SAVEPOINT event_processing"
        )
        status = "REJECTED"
        reason = str(exc)

    cursor.execute("RELEASE SAVEPOINT event_processing")

    record_outcome(
        cursor,
        event,
        run_id,
        status,
        reason,
    )

    logger.info(
        "Event %s | %s | version=%s | %s",
        event_id,
        entity_type,
        version,
        status,
    )

    return status


def validate_batch(cursor, high, metrics, total):
    if sum(metrics.values()) != total:
        raise RuntimeError("Event reconciliation failed")

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM incremental.reliability_events e
        LEFT JOIN incremental.event_outcomes o
          ON o.event_id = e.event_id
        WHERE e.event_id <= %s
          AND o.event_id IS NULL
        """,
        (high,),
    )

    if cursor.fetchone()[0] != 0:
        raise RuntimeError("Unaccounted source events")

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM incremental.fact_orders o
        LEFT JOIN incremental.dim_customer c
          ON c.customer_key = o.customer_key
        WHERE c.customer_key IS NULL
        """
    )

    if cursor.fetchone()[0] != 0:
        raise RuntimeError("Orphan orders detected")

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM incremental.entity_versions v
        JOIN incremental.reliability_events e
          ON e.event_id = v.last_event_id
        WHERE v.source_version <> e.source_version
           OR v.business_key <> e.business_key
           OR v.entity_type <> e.entity_type
           OR v.payload IS DISTINCT FROM e.payload
        """
    )

    if cursor.fetchone()[0] != 0:
        raise RuntimeError("Source version mismatch")


def capture_snapshot(cursor):
    tables = (
        "incremental.dim_customer",
        "incremental.fact_orders",
        "incremental.entity_versions",
        "incremental.event_outcomes",
        "incremental.quarantine",
        "incremental.reliability_metrics",
    )

    result = {}

    # Ordered row-level SHA-256 digest.
    # Identity sequence counters and audit attempts
    # are intentionally excluded.

    for table in tables:
        cursor.execute(
            f"""
            SELECT to_jsonb(t)::text
            FROM {table} t
            ORDER BY to_jsonb(t)::text
            """
        )

        digest = hashlib.sha256()
        count = 0

        while True:
            rows = cursor.fetchmany(5000)

            if not rows:
                break

            for row in rows:
                digest.update(row[0].encode("utf-8"))
                digest.update(b"\n")
                count += 1

        result[table] = {
            "count": count,
            "digest": digest.hexdigest(),
        }

    cursor.execute(
        """
        SELECT last_change_id
        FROM incremental.watermarks
        WHERE pipeline_name = %s
        """,
        (PIPELINE_NAME,),
    )

    result["watermark"] = cursor.fetchone()[0]

    return result


def execute_batch(fail_after=None):
    engine = get_engine()
    connection = engine.raw_connection()
    connection.driver_connection.autocommit = False

    run_id = None
    committed = False

    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")

            if cursor.fetchone()[0] != "ecommerce_dw":
                raise RuntimeError("Unexpected database")

            run_id = start_run(cursor)

        connection.commit()

        with connection.cursor() as cursor:
            cursor.execute(
                "SET LOCAL lock_timeout = '10s'"
            )

            low, high = get_watermarks(cursor)

            events, new_count, retry_count = extract_events(
                cursor, low, high
            )

            metrics = Counter({
                "APPLIED": 0,
                "STALE": 0,
                "DUPLICATE": 0,
                "DEFERRED": 0,
                "REJECTED": 0,
            })

            for event in events:
                status = process_event(
                    cursor, event, run_id
                )
                metrics[status] += 1

            if fail_after == "events":
                raise IntentionalFailure(
                    "Failure after event processing"
                )

            validate_batch(
                cursor,
                high,
                metrics,
                len(events),
            )

            cursor.execute(
                """
                UPDATE incremental.watermarks
                SET last_change_id = %s,
                    updated_at = clock_timestamp()
                WHERE pipeline_name = %s
                """,
                (high, PIPELINE_NAME),
            )

            if fail_after == "watermark":
                raise IntentionalFailure(
                    "Failure after watermark update"
                )

            cursor.execute(
                """
                INSERT INTO
                    incremental.reliability_metrics (
                        run_id,
                        low_watermark,
                        high_watermark,
                        new_events,
                        retried_events,
                        applied,
                        stale,
                        duplicates,
                        deferred,
                        rejected
                    )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s
                )
                """,
                (
                    run_id,
                    low,
                    high,
                    new_count,
                    retry_count,
                    metrics["APPLIED"],
                    metrics["STALE"],
                    metrics["DUPLICATE"],
                    metrics["DEFERRED"],
                    metrics["REJECTED"],
                ),
            )

            cursor.execute(
                """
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
                    %s,
                    'incremental.reliability_events',
                    'Batch reconciliation',
                    'RELIABILITY',
                    %s,
                    0,
                    'PASSED',
                    %s
                )
                """,
                (
                    run_id,
                    len(events),
                    json.dumps(dict(metrics)),
                ),
            )

            cursor.execute(
                """
                UPDATE audit.pipeline_runs
                SET status = 'SUCCESS',
                    end_time = clock_timestamp(),
                    records_extracted = %s,
                    records_transformed = %s,
                    records_loaded = %s,
                    records_rejected = %s
                WHERE run_id = %s
                """,
                (
                    new_count,
                    len(events),
                    metrics["APPLIED"],
                    metrics["REJECTED"],
                    run_id,
                ),
            )

        connection.commit()
        committed = True

        logger.info(
            "Watermark: %s -> %s", low, high
        )
        logger.info(
            "New events: %s | Retried: %s",
            new_count,
            retry_count,
        )
        logger.info(
            "Batch metrics: %s", dict(metrics)
        )

        return dict(metrics)

    except Exception as exc:
        stack = traceback.format_exc()

        if not committed:
            connection.rollback()

            if run_id is not None:
                try:
                    with connection.cursor() as cursor:
                        cursor.execute(
                            """
                            UPDATE audit.pipeline_runs
                            SET status = 'FAILED',
                                end_time =
                                    clock_timestamp(),
                                error_message = %s
                            WHERE run_id = %s
                              AND status = 'RUNNING'
                            """,
                            (str(exc), run_id),
                        )

                        cursor.execute(
                            """
                            INSERT INTO audit.error_logs (
                                run_id,
                                pipeline_stage,
                                error_type,
                                error_message,
                                stack_trace
                            )
                            VALUES (
                                %s, 'LOAD', %s, %s, %s
                            )
                            """,
                            (
                                run_id,
                                type(exc).__name__,
                                str(exc),
                                stack,
                            ),
                        )

                    connection.commit()

                except Exception:
                    connection.rollback()
                    logger.exception(
                        "Could not finalize failure audit"
                    )

        raise

    finally:
        connection.close()
        engine.dispose()


def run_with_retry(max_attempts=3):
    for attempt in range(1, max_attempts + 1):
        try:
            return execute_batch()

        except Error as exc:
            if (
                exc.pgcode not in RETRYABLE_CODES
                or attempt == max_attempts
            ):
                raise

            delay = 2 ** (attempt - 1)

            logger.warning(
                "Transient database error. "
                "Retry %s/%s in %s seconds",
                attempt,
                max_attempts,
                delay,
            )

            time.sleep(delay)


def read_snapshot():
    engine = get_engine()
    connection = engine.raw_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SET TRANSACTION
                ISOLATION LEVEL REPEATABLE READ
                READ ONLY
                """
            )
            return capture_snapshot(cursor)

    finally:
        connection.rollback()
        connection.close()
        engine.dispose()


def verify_rollback(stage):
    before = read_snapshot()

    try:
        execute_batch(fail_after=stage)

    except IntentionalFailure:
        after = read_snapshot()

        if before != after:
            raise AssertionError(
                "Rollback changed persisted business data"
            )

        logger.info(
            "ROLLBACK VERIFIED: %s", stage
        )

    else:
        raise AssertionError(
            "Expected failure was not raised"
        )


def main():
    setup_logging()

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--verify-rollback",
        choices=["events", "watermark"],
    )

    args = parser.parse_args()

    if args.verify_rollback:
        verify_rollback(args.verify_rollback)
    else:
        run_with_retry()


if __name__ == "__main__":
    main()
