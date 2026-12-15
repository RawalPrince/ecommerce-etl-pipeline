import argparse
import hashlib
from copy import deepcopy

from psycopg2.extras import Json

from database import get_engine
from load import setup_logging, logger


def make_id(value):
    return hashlib.md5(
        value.encode("utf-8")
    ).hexdigest()


CUSTOMER_ID = make_id("day7-customer")
LATE_CUSTOMER_ID = make_id("day7-late-customer")
ORDER_ID = make_id("day7-order")
LATE_ORDER_ID = make_id("day7-late-order")
INVALID_ID = make_id("day7-invalid-customer")


def customer_payload(customer_id):
    return {
        "customer_id": customer_id,
        "customer_unique_id": make_id(
            customer_id + "-person"
        ),
        "zip_code_prefix": "01001",
        "city": "sao paulo",
        "state": "SP",
    }


def order_payload(order_id, customer_id, status):
    delivered = (
        "2018-08-05 12:00:00"
        if status == "delivered"
        else None
    )

    carrier = (
        "2018-08-02 12:00:00"
        if status in ("shipped", "delivered")
        else None
    )

    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "order_status": status,
        "order_purchase_timestamp":
            "2018-08-01 10:00:00",
        "order_approved_at":
            "2018-08-01 11:00:00",
        "order_delivered_carrier_date": carrier,
        "order_delivered_customer_date": delivered,
        "order_estimated_delivery_date":
            "2018-08-10 00:00:00",
    }


def publish(
    cursor,
    key,
    entity,
    business_key,
    version,
    payload,
):
    cursor.execute(
        """
        INSERT INTO incremental.reliability_events (
            event_key,
            entity_type,
            business_key,
            source_version,
            payload
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (event_key) DO NOTHING
        RETURNING event_id
        """,
        (
            key,
            entity,
            business_key,
            version,
            Json(payload),
        ),
    )

    result = cursor.fetchone()

    if result:
        logger.info(
            "Published %s | event_id=%s",
            key,
            result[0],
        )
        return 1

    logger.info("Duplicate event key skipped: %s", key)
    return 0


def get_events(phase):
    if phase == "initial":
        customer = customer_payload(CUSTOMER_ID)

        order_v1 = order_payload(
            ORDER_ID,
            CUSTOMER_ID,
            "processing",
        )

        order_v3 = order_payload(
            ORDER_ID,
            CUSTOMER_ID,
            "delivered",
        )

        order_v2 = order_payload(
            ORDER_ID,
            CUSTOMER_ID,
            "shipped",
        )

        conflicting = deepcopy(order_v3)
        conflicting["order_status"] = "canceled"

        invalid = customer_payload(INVALID_ID)
        invalid["state"] = "INVALID"

        late_order = order_payload(
            LATE_ORDER_ID,
            LATE_CUSTOMER_ID,
            "processing",
        )

        return [
            (
                "day7-customer-v1",
                "CUSTOMER",
                CUSTOMER_ID,
                1,
                customer,
            ),
            (
                "day7-order-v1",
                "ORDER",
                ORDER_ID,
                1,
                order_v1,
            ),
            (
                "day7-order-v3",
                "ORDER",
                ORDER_ID,
                3,
                order_v3,
            ),
            (
                "day7-order-v2-late",
                "ORDER",
                ORDER_ID,
                2,
                order_v2,
            ),
            (
                "day7-order-v3-duplicate",
                "ORDER",
                ORDER_ID,
                3,
                order_v3,
            ),
            (
                "day7-order-v3-conflict",
                "ORDER",
                ORDER_ID,
                3,
                conflicting,
            ),
            (
                "day7-invalid-customer",
                "CUSTOMER",
                INVALID_ID,
                1,
                invalid,
            ),
            (
                "day7-late-order",
                "ORDER",
                LATE_ORDER_ID,
                1,
                late_order,
            ),
        ]

    if phase == "late-customer":
        return [
            (
                "day7-late-customer-v1",
                "CUSTOMER",
                LATE_CUSTOMER_ID,
                1,
                customer_payload(LATE_CUSTOMER_ID),
            )
        ]

    if phase == "recovery":
        customer = customer_payload(CUSTOMER_ID)
        customer["city"] = "campinas"

        return [
            (
                "day7-customer-v2",
                "CUSTOMER",
                CUSTOMER_ID,
                2,
                customer,
            )
        ]

    raise ValueError("Unknown phase")


def simulate(phase):
    setup_logging()

    engine = get_engine()
    connection = engine.raw_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")

            if cursor.fetchone()[0] != "ecommerce_dw":
                raise RuntimeError("Unexpected database")

            # Serialize publishers before assigning IDs.
            cursor.execute(
                """
                LOCK TABLE
                    incremental.reliability_events
                IN SHARE ROW EXCLUSIVE MODE
                """
            )

            events = get_events(phase)

            count = sum(
                publish(cursor, *event)
                for event in events
            )

        connection.commit()

        logger.info(
            "Phase: %s | New events: %s",
            phase,
            count,
        )

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()
        engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--phase",
        required=True,
        choices=[
            "initial",
            "late-customer",
            "recovery",
        ],
    )

    args = parser.parse_args()
    simulate(args.phase)
