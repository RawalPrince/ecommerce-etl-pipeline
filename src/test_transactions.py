import time

from psycopg2 import sql, errors

if __package__:
    from .database import get_engine
    from .load import (
        setup_logging,
        logger,
        EXPECTED_STAGING_COUNTS,
        EXPECTED_WAREHOUSE_COUNTS
    )
else:
    from database import get_engine
    from load import (
        setup_logging,
        logger,
        EXPECTED_STAGING_COUNTS,
        EXPECTED_WAREHOUSE_COUNTS
    )


# ==========================================
# VALIDATION HELPER
# ==========================================

def require(condition, message):

    if not condition:
        raise AssertionError(message)


# ==========================================
# PERMANENT DATABASE SNAPSHOT
# ==========================================

def capture_database_snapshot(connection):

    snapshot = {}

    with connection.cursor() as cursor:

        cursor.execute("""
            SET TRANSACTION
            ISOLATION LEVEL REPEATABLE READ,
            READ ONLY;
        """)

        configurations = {
            "staging": EXPECTED_STAGING_COUNTS,
            "warehouse": EXPECTED_WAREHOUSE_COUNTS
        }

        for schema, tables in configurations.items():

            for table, expected in tables.items():

                cursor.execute(
                    sql.SQL(
                        "SELECT COUNT(*) FROM {}"
                    ).format(
                        sql.Identifier(schema, table)
                    )
                )

                actual = cursor.fetchone()[0]

                require(
                    actual == expected,
                    f"Unexpected count: {schema}.{table}"
                )

                snapshot[f"{schema}.{table}"] = actual

        cursor.execute("""
            SELECT
                SUM(price),
                SUM(freight_value),
                SUM(total_item_value)
            FROM warehouse.fact_sales;
        """)

        snapshot["sales_totals"] = cursor.fetchone()

        cursor.execute("""
            SELECT SUM(payment_value)
            FROM warehouse.fact_payments;
        """)

        snapshot["payment_total"] = cursor.fetchone()[0]

    connection.commit()

    return snapshot


# ==========================================
# CREATE SAFE TEMPORARY TEST TABLES
# ==========================================

def create_test_tables(connection):

    with connection.cursor() as cursor:

        cursor.execute("""
            CREATE TEMP TABLE transaction_test_customers (
                customer_id INTEGER PRIMARY KEY,
                customer_name VARCHAR(100) NOT NULL
            ) ON COMMIT PRESERVE ROWS;
        """)

        cursor.execute("""
            CREATE TEMP TABLE transaction_test_orders (
                order_id INTEGER PRIMARY KEY,
                customer_id INTEGER NOT NULL,
                amount NUMERIC(12,2) NOT NULL,

                FOREIGN KEY (customer_id)
                    REFERENCES transaction_test_customers(
                        customer_id
                    ),

                CHECK (amount >= 0)

            ) ON COMMIT PRESERVE ROWS;
        """)

    connection.commit()

    logger.info("TEMPORARY TEST TABLES CREATED")


# ==========================================
# COUNT TEST RECORDS
# ==========================================

def count_records(connection, table):

    with connection.cursor() as cursor:

        cursor.execute(
            sql.SQL(
                "SELECT COUNT(*) FROM {}"
            ).format(
                sql.Identifier("pg_temp", table)
            )
        )

        return cursor.fetchone()[0]


# ==========================================
# RESET TEMPORARY TEST DATA
# ==========================================

def reset_test_data(connection):

    connection.rollback()

    with connection.cursor() as cursor:

        cursor.execute("""
            TRUNCATE TABLE
                pg_temp.transaction_test_orders,
                pg_temp.transaction_test_customers;
        """)

    connection.commit()


# ==========================================
# TEST 1: SUCCESSFUL COMMIT
# ==========================================

def test_successful_commit(connection):

    reset_test_data(connection)

    with connection.cursor() as cursor:

        cursor.execute("""
            INSERT INTO pg_temp.transaction_test_customers
            VALUES (1, 'Test Customer');
        """)

    connection.commit()

    require(
        count_records(
            connection,
            "transaction_test_customers"
        ) == 1,
        "Committed record was not preserved"
    )

    connection.commit()


# ==========================================
# TEST 2: PYTHON EXCEPTION AND ROLLBACK
# ==========================================

def test_python_exception_rollback(connection):

    reset_test_data(connection)

    try:

        with connection.cursor() as cursor:

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_customers
                VALUES (1, 'Rollback Customer');
            """)

            raise RuntimeError(
                "Intentional pipeline failure"
            )

    except RuntimeError:

        connection.rollback()

    require(
        count_records(
            connection,
            "transaction_test_customers"
        ) == 0,
        "Rollback failed"
    )

    connection.commit()


# ==========================================
# TEST 3: DUPLICATE PRIMARY KEY
# ==========================================

def test_duplicate_primary_key(connection):

    reset_test_data(connection)

    try:

        with connection.cursor() as cursor:

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_customers
                VALUES (1, 'Customer A');
            """)

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_customers
                VALUES (1, 'Customer B');
            """)

    except errors.UniqueViolation:

        connection.rollback()

    else:

        connection.rollback()

        raise AssertionError(
            "Duplicate primary key was accepted"
        )

    require(
        count_records(
            connection,
            "transaction_test_customers"
        ) == 0,
        "Duplicate key transaction was not rolled back"
    )

    connection.commit()


# ==========================================
# TEST 4: FOREIGN KEY VIOLATION
# ==========================================

def test_foreign_key_violation(connection):

    reset_test_data(connection)

    try:

        with connection.cursor() as cursor:

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_orders
                VALUES (101, 999, 500.00);
            """)

    except errors.ForeignKeyViolation:

        connection.rollback()

    else:

        connection.rollback()

        raise AssertionError(
            "Invalid foreign key was accepted"
        )

    require(
        count_records(
            connection,
            "transaction_test_orders"
        ) == 0,
        "Invalid order was retained"
    )

    connection.commit()


# ==========================================
# TEST 5: CHECK CONSTRAINT VIOLATION
# ==========================================

def test_check_constraint(connection):

    reset_test_data(connection)

    try:

        with connection.cursor() as cursor:

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_customers
                VALUES (1, 'Customer A');
            """)

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_orders
                VALUES (101, 1, -500.00);
            """)

    except errors.CheckViolation:

        connection.rollback()

    else:

        connection.rollback()

        raise AssertionError(
            "Negative monetary value was accepted"
        )

    require(
        count_records(
            connection,
            "transaction_test_orders"
        ) == 0,
        "Invalid order was retained"
    )

    require(
        count_records(
            connection,
            "transaction_test_customers"
        ) == 0,
        "Parent record was not rolled back"
    )

    connection.commit()


# ==========================================
# TEST 6: MULTI-TABLE ATOMICITY
# ==========================================

def test_multi_table_atomicity(connection):

    reset_test_data(connection)

    try:

        with connection.cursor() as cursor:

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_customers
                VALUES (1, 'Customer A');
            """)

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_orders
                VALUES
                    (101, 1, 500.00),
                    (102, 1, 750.00);
            """)

            raise RuntimeError(
                "Failure after multiple successful inserts"
            )

    except RuntimeError:

        connection.rollback()

    require(
        count_records(
            connection,
            "transaction_test_customers"
        ) == 0,
        "Customer rollback failed"
    )

    require(
        count_records(
            connection,
            "transaction_test_orders"
        ) == 0,
        "Order rollback failed"
    )

    connection.commit()


# ==========================================
# TEST 7: SAVEPOINT RECOVERY
# ==========================================

def test_savepoint_recovery(connection):

    reset_test_data(connection)

    with connection.cursor() as cursor:

        cursor.execute("""
            INSERT INTO pg_temp.transaction_test_customers
            VALUES (1, 'Customer A');
        """)

        cursor.execute("SAVEPOINT before_order;")

        try:

            cursor.execute("""
                INSERT INTO pg_temp.transaction_test_orders
                VALUES (101, 1, -500.00);
            """)

        except errors.CheckViolation:

            cursor.execute("""
                ROLLBACK TO SAVEPOINT before_order;
            """)

        else:

            raise AssertionError(
                "Expected constraint violation did not occur"
            )

        cursor.execute("""
            INSERT INTO pg_temp.transaction_test_orders
            VALUES (102, 1, 500.00);
        """)

        cursor.execute("""
            RELEASE SAVEPOINT before_order;
        """)

    connection.commit()

    require(
        count_records(
            connection,
            "transaction_test_customers"
        ) == 1,
        "SAVEPOINT removed valid customer"
    )

    require(
        count_records(
            connection,
            "transaction_test_orders"
        ) == 1,
        "SAVEPOINT recovery failed"
    )

    with connection.cursor() as cursor:

        cursor.execute("""
            SELECT order_id, amount
            FROM pg_temp.transaction_test_orders;
        """)

        order_id, amount = cursor.fetchone()

        require(
            order_id == 102 and amount == 500,
            "Incorrect order after SAVEPOINT recovery"
        )

    connection.commit()


# ==========================================
# MAIN TEST RUNNER
# ==========================================

def main():

    setup_logging()

    start_time = time.perf_counter()

    engine = None
    connection = None

    tests = [
        ("Successful commit", test_successful_commit),

        (
            "Python exception rollback",
            test_python_exception_rollback
        ),

        (
            "Duplicate primary key rejection",
            test_duplicate_primary_key
        ),

        (
            "Foreign key violation",
            test_foreign_key_violation
        ),

        (
            "CHECK constraint violation",
            test_check_constraint
        ),

        (
            "Multi-table atomicity",
            test_multi_table_atomicity
        ),

        (
            "SAVEPOINT recovery",
            test_savepoint_recovery
        )
    ]

    passed = 0

    try:

        logger.info("=" * 60)
        logger.info("TRANSACTION FAILURE TESTING STARTED")
        logger.info("=" * 60)

        engine = get_engine()

        connection = engine.raw_connection()

        connection.autocommit = False

        before_snapshot = capture_database_snapshot(
            connection
        )

        logger.info(
            "INITIAL DATABASE SNAPSHOT CAPTURED"
        )

        create_test_tables(connection)

        for name, test_function in tests:

            test_function(connection)

            passed += 1

            logger.info(
                f"TEST PASSED | {name}"
            )

        after_snapshot = capture_database_snapshot(
            connection
        )

        require(
            before_snapshot == after_snapshot,
            "Permanent database snapshot changed"
        )

        passed += 1

        logger.info(
            "TEST PASSED | Permanent database verification"
        )

        logger.info("=" * 60)
        logger.info("TRANSACTION TEST SUMMARY")
        logger.info("=" * 60)

        logger.info(f"Total tests: {len(tests) + 1}")
        logger.info(f"Tests passed: {passed}")
        logger.info("Tests failed: 0")

        logger.info(
            "Permanent table record counts unchanged"
        )

        logger.info(
            "Permanent monetary totals unchanged"
        )

        logger.info(
            "TRANSACTION TEST STATUS: SUCCESS"
        )

    except Exception:

        logger.exception(
            "TRANSACTION TEST FAILED"
        )

        if connection is not None:
            connection.rollback()

        raise

    finally:

        if connection is not None:

            try:

                connection.rollback()

                with connection.cursor() as cursor:

                    cursor.execute("""
                        DROP TABLE IF EXISTS
                            pg_temp.transaction_test_orders;
                    """)

                    cursor.execute("""
                        DROP TABLE IF EXISTS
                            pg_temp.transaction_test_customers;
                    """)

                connection.commit()

            finally:

                connection.close()

        if engine is not None:
            engine.dispose()

        duration = time.perf_counter() - start_time

        logger.info(
            f"Total execution time: {duration:.2f}s"
        )

        logger.info("DATABASE CONNECTION CLOSED")


if __name__ == "__main__":
    main()
