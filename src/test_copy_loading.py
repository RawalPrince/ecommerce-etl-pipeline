from pathlib import Path
import csv
import time

from psycopg2 import sql

if __package__:
    from .database import get_engine
else:
    from database import get_engine


BASE_DIR = Path(__file__).resolve().parent.parent

CUSTOMER_FILE = (
    BASE_DIR
    / "data"
    / "raw"
    / "olist_customers_dataset.csv"
)

EXPECTED_RECORDS = 99441

EXPECTED_COLUMNS = [
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state"
]


def copy_csv(cursor, table_name, file_path, columns):

    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(file_path)

    if file_path.stat().st_size == 0:
        raise ValueError("Input CSV file is empty")

    # Validate CSV header before loading
    with file_path.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        actual_columns = next(csv.reader(file), [])

    if actual_columns != columns:
        raise ValueError(
            f"CSV header mismatch: {actual_columns}"
        )

    # Safely construct SQL identifiers
    copy_query = sql.SQL("""
        COPY {} ({})
        FROM STDIN
        WITH (
            FORMAT CSV,
            HEADER TRUE,
            ENCODING 'UTF8'
        )
    """).format(
        sql.Identifier(*table_name.split(".")),
        sql.SQL(", ").join(
            sql.Identifier(column)
            for column in columns
        )
    )

    start_time = time.perf_counter()

    with file_path.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        cursor.copy_expert(
            copy_query.as_string(cursor),
            file
        )

    duration = time.perf_counter() - start_time

    print(f"COPY execution time: {duration:.4f} seconds")

    return duration


def main():

    engine = get_engine()
    connection = None

    try:

        connection = engine.raw_connection()
        connection.autocommit = False

        with connection.cursor() as cursor:

            print("=" * 60)
            print("POSTGRESQL COPY BULK LOADING TEST")
            print("=" * 60)

            # Create temporary table
            cursor.execute("""
                CREATE TEMP TABLE copy_test_customers (
                    LIKE staging.customers
                    INCLUDING ALL
                ) ON COMMIT DROP;
            """)

            print("Temporary table created")

            # Load customer CSV
            duration = copy_csv(
                cursor=cursor,
                table_name="pg_temp.copy_test_customers",
                file_path=CUSTOMER_FILE,
                columns=EXPECTED_COLUMNS
            )

            # Validate loaded records
            cursor.execute("""
                SELECT
                    COUNT(*),
                    COUNT(DISTINCT customer_id),
                    COUNT(*) FILTER (
                        WHERE customer_zip_code_prefix
                        !~ '^[0-9]{5}$'
                    ),
                    COUNT(*) FILTER (
                        WHERE customer_zip_code_prefix
                        LIKE '0%'
                    )
                FROM pg_temp.copy_test_customers;
            """)

            (
                total_records,
                unique_customers,
                invalid_zip_codes,
                leading_zero_zip_codes
            ) = cursor.fetchone()

            print("-" * 60)
            print(f"Expected records: {EXPECTED_RECORDS:,}")
            print(f"Loaded records: {total_records:,}")
            print(f"Unique customer IDs: {unique_customers:,}")
            print(f"Invalid ZIP codes: {invalid_zip_codes:,}")
            print(f"Leading-zero ZIP codes: {leading_zero_zip_codes:,}")

            if total_records != EXPECTED_RECORDS:
                raise ValueError("Record count mismatch")

            if unique_customers != EXPECTED_RECORDS:
                raise ValueError("Customer uniqueness failed")

            if invalid_zip_codes != 0:
                raise ValueError("Invalid ZIP codes detected")

            if leading_zero_zip_codes == 0:
                raise ValueError("Leading-zero ZIP check failed")

            if duration > 0:

                throughput = total_records / duration

                print(
                    f"COPY throughput: "
                    f"{throughput:,.0f} records/second"
                )

            print("-" * 60)
            print("RECORD COUNT VALIDATION: PASSED")
            print("PRIMARY KEY VALIDATION: PASSED")
            print("ZIP CODE VALIDATION: PASSED")
            print("COPY BULK LOADING TEST: SUCCESS")

    except Exception as error:

        print(f"COPY TEST FAILED: {error}")

        raise

    finally:

        if connection is not None:

            try:
                connection.rollback()
                print("Transaction rolled back")
            finally:
                connection.close()

        engine.dispose()

        print("Database connection closed")
        print("No permanent table records modified")
        print("=" * 60)


if __name__ == "__main__":
    main()
