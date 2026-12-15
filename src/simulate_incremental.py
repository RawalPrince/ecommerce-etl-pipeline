
import argparse
import hashlib
from datetime import datetime, timedelta

from psycopg2.extras import Json

from database import get_engine
from load import setup_logging, logger


def generate_id(value):

    return hashlib.md5(
        value.encode("utf-8")
    ).hexdigest()


def publish_event(
    cursor,
    event_key,
    entity_type,
    business_key,
    payload
):

    cursor.execute("""
        INSERT INTO incremental.source_changes (
            event_key,
            entity_type,
            business_key,
            payload
        )
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (event_key) DO NOTHING
        RETURNING change_id
    """, (
        event_key,
        entity_type,
        business_key,
        Json(payload)
    ))

    result = cursor.fetchone()

    if result:

        logger.info(
            f"EVENT CREATED | "
            f"ID={result[0]} | "
            f"Entity={entity_type}"
        )

        return 1

    logger.info(
        f"EVENT ALREADY EXISTS | {event_key}"
    )

    return 0


def generate_batch(batch_name, count=100):

    if count < 1:
        raise ValueError("Count must be positive")

    setup_logging()

    engine = get_engine()
    connection = engine.raw_connection()

    created = 0

    try:

        with connection.cursor() as cursor:

            cursor.execute("SELECT current_database()")

            if cursor.fetchone()[0] != "ecommerce_dw":
                raise RuntimeError("Unsafe database")

            # Serialize source publishers so change IDs
            # cannot be committed out of sequence.

            cursor.execute("""
                LOCK TABLE incremental.source_changes
                IN SHARE ROW EXCLUSIVE MODE
            """)

            cursor.execute("""
                SELECT
                    customer_id,
                    customer_unique_id,
                    zip_code_prefix,
                    city,
                    state
                FROM warehouse.dim_customer
                ORDER BY customer_key
                LIMIT %s
            """, (count,))

            existing_customers = cursor.fetchall()

            cursor.execute("""
                SELECT
                    o.order_id,
                    c.customer_id,
                    o.order_purchase_timestamp,
                    o.order_approved_at,
                    o.order_delivered_carrier_date,
                    o.order_delivered_customer_date,
                    o.order_estimated_delivery_date
                FROM warehouse.fact_orders o
                JOIN warehouse.dim_customer c
                    ON o.customer_key = c.customer_key
                WHERE o.order_status = 'delivered'
                ORDER BY o.order_key
                LIMIT %s
            """, (count,))

            existing_orders = cursor.fetchall()

            if (
                len(existing_customers) != count
                or len(existing_orders) != count
            ):
                raise RuntimeError(
                    "Insufficient source records"
                )

            # ------------------------------------------------
            # NEW CUSTOMERS
            # ------------------------------------------------

            for i in range(count):

                customer_id = generate_id(
                    f"{batch_name}-customer-{i}"
                )

                unique_id = generate_id(
                    f"{batch_name}-person-{i}"
                )

                _, _, zip_code, city, state = (
                    existing_customers[i]
                )

                payload = {
                    "customer_id": customer_id,
                    "customer_unique_id": unique_id,
                    "zip_code_prefix": zip_code,
                    "city": city,
                    "state": state
                }

                created += publish_event(
                    cursor,
                    f"{batch_name}-new-customer-{i}",
                    "CUSTOMER",
                    customer_id,
                    payload
                )

            # ------------------------------------------------
            # UPDATED CUSTOMERS
            # ------------------------------------------------

            for i, customer in enumerate(
                existing_customers
            ):

                customer_id, unique_id, _, _, _ = (
                    customer
                )

                payload = {
                    "customer_id": customer_id,
                    "customer_unique_id": unique_id,
                    "zip_code_prefix": "01001",
                    "city": "sao paulo",
                    "state": "SP"
                }

                created += publish_event(
                    cursor,
                    f"{batch_name}-updated-customer-{i}",
                    "CUSTOMER",
                    customer_id,
                    payload
                )

            # ------------------------------------------------
            # NEW ORDERS
            # ------------------------------------------------

            for i in range(count):

                order_id = generate_id(
                    f"{batch_name}-order-{i}"
                )

                customer_id = generate_id(
                    f"{batch_name}-customer-{i}"
                )

                purchase = (
                    datetime(2018, 8, 1, 10, 0)
                    + timedelta(minutes=i)
                )

                payload = {
                    "order_id": order_id,
                    "customer_id": customer_id,
                    "order_status": "processing",
                    "order_purchase_timestamp":
                        purchase.isoformat(),
                    "order_approved_at":
                        purchase.isoformat(),
                    "order_delivered_carrier_date": None,
                    "order_delivered_customer_date": None,
                    "order_estimated_delivery_date":
                        (purchase + timedelta(days=10))
                        .isoformat()
                }

                created += publish_event(
                    cursor,
                    f"{batch_name}-new-order-{i}",
                    "ORDER",
                    order_id,
                    payload
                )

            # ------------------------------------------------
            # UPDATED ORDERS
            # Simulate corrected delivery estimates
            # ------------------------------------------------

            for i, order in enumerate(existing_orders):

                (
                    order_id,
                    customer_id,
                    purchase,
                    approved,
                    carrier,
                    delivered,
                    estimated
                ) = order

                payload = {
                    "order_id": order_id,
                    "customer_id": customer_id,
                    "order_status": "delivered",
                    "order_purchase_timestamp":
                        purchase.isoformat(),
                    "order_approved_at":
                        approved.isoformat()
                        if approved else None,
                    "order_delivered_carrier_date":
                        carrier.isoformat()
                        if carrier else None,
                    "order_delivered_customer_date":
                        delivered.isoformat()
                        if delivered else None,
                    "order_estimated_delivery_date":
                        (estimated + timedelta(days=1))
                        .isoformat()
                }

                created += publish_event(
                    cursor,
                    f"{batch_name}-updated-order-{i}",
                    "ORDER",
                    order_id,
                    payload
                )

        connection.commit()

        logger.info(
            f"SOURCE BATCH COMMITTED | "
            f"Batch={batch_name} | "
            f"New events={created}"
        )

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()
        engine.dispose()

    return created


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch",
        default="batch_001"
    )

    parser.add_argument(
        "--count",
        type=int,
        default=100
    )

    args = parser.parse_args()

    generate_batch(
        args.batch,
        args.count
    )

