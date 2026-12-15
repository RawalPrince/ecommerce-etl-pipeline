from io import StringIO
import time

from psycopg2 import sql

if __package__:
    from .database import get_engine
    from .extract import extract_dataset_in_chunks
    from .load import (
        STAGING_TABLES,
        EXPECTED_STAGING_COUNTS,
        validate_all_input_files,
        validate_database_tables,
        setup_logging,
        logger
    )
else:
    from database import get_engine
    from extract import extract_dataset_in_chunks
    from load import (
        STAGING_TABLES,
        EXPECTED_STAGING_COUNTS,
        validate_all_input_files,
        validate_database_tables,
        setup_logging,
        logger
    )


# ==========================================
# CONFIGURATION
# ==========================================

CHUNK_SIZE = 100_000


# ==========================================
# DATABASE TABLE IDENTIFIER
# ==========================================

def table_identifier(table_name):

    if table_name not in STAGING_TABLES:
        raise ValueError(
            f"Invalid staging table: {table_name}"
        )

    return sql.Identifier("staging", table_name)


# ==========================================
# COUNT DATABASE RECORDS
# ==========================================

def get_record_count(cursor, table_name):

    query = sql.SQL(
        "SELECT COUNT(*) FROM {}"
    ).format(
        table_identifier(table_name)
    )

    cursor.execute(query)

    return cursor.fetchone()[0]


# ==========================================
# VERIFY EMPTY STAGING TABLES
# ==========================================

def validate_empty_staging(cursor):

    # Prevent concurrent writes during loading
    lock_query = sql.SQL(
        "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE"
    ).format(
        sql.SQL(", ").join(
            table_identifier(table)
            for table in STAGING_TABLES
        )
    )

    cursor.execute(lock_query)

    for table_name in STAGING_TABLES:

        record_count = get_record_count(
            cursor,
            table_name
        )

        if record_count != 0:
            raise RuntimeError(
                f"staging.{table_name} already contains "
                f"{record_count:,} records. "
                "Loading stopped to prevent duplicates."
            )

        logger.info(
            f"EMPTY TABLE CHECK PASSED | "
            f"staging.{table_name}"
        )


# ==========================================
# VALIDATE DATABASE COLUMNS
# ==========================================

def validate_table_columns(
    cursor,
    table_name,
    dataframe
):

    cursor.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'staging'
        AND table_name = %s
        ORDER BY ordinal_position
    """, (table_name,))

    database_columns = [
        row[0] for row in cursor.fetchall()
    ]

    dataframe_columns = list(dataframe.columns)

    if set(database_columns) != set(dataframe_columns):

        missing = (
            set(database_columns)
            - set(dataframe_columns)
        )

        unexpected = (
            set(dataframe_columns)
            - set(database_columns)
        )

        raise ValueError(
            f"Column mismatch in staging.{table_name} | "
            f"Missing: {missing} | "
            f"Unexpected: {unexpected}"
        )


# ==========================================
# COPY DATAFRAME INTO POSTGRESQL
# ==========================================

def copy_dataframe(cursor, table_name, dataframe):

    if dataframe.empty:
        raise ValueError(
            f"Empty DataFrame for {table_name}"
        )

    columns = list(dataframe.columns)

    copy_query = sql.SQL("""
        COPY {} ({})
        FROM STDIN
        WITH (
            FORMAT CSV,
            HEADER FALSE,
            ENCODING 'UTF8'
        )
    """).format(
        table_identifier(table_name),
        sql.SQL(", ").join(
            sql.Identifier(column)
            for column in columns
        )
    )

    with StringIO() as buffer:

        dataframe.to_csv(
            buffer,
            index=False,
            header=False,
            na_rep=""
        )

        buffer.seek(0)

        cursor.copy_expert(
            copy_query.as_string(cursor),
            buffer
        )

    return len(dataframe)


# ==========================================
# LOAD SINGLE STAGING TABLE
# ==========================================

def load_staging_table(cursor, table_name):

    start_time = time.perf_counter()

    total_loaded = 0
    total_chunks = 0

    expected_records = (
        EXPECTED_STAGING_COUNTS[table_name]
    )

    logger.info("=" * 60)

    logger.info(
        f"LOADING STARTED | staging.{table_name}"
    )

    for chunk_number, dataframe in enumerate(
        extract_dataset_in_chunks(
            table_name,
            chunk_size=CHUNK_SIZE
        ),
        start=1
    ):

        if chunk_number == 1:

            validate_table_columns(
                cursor,
                table_name,
                dataframe
            )

        loaded_records = copy_dataframe(
            cursor,
            table_name,
            dataframe
        )

        total_loaded += loaded_records
        total_chunks += 1

        logger.info(
            f"CHUNK LOADED | staging.{table_name} | "
            f"Chunk: {chunk_number} | "
            f"Records: {loaded_records:,}"
        )

    actual_records = get_record_count(
        cursor,
        table_name
    )

    if total_loaded != expected_records:

        raise ValueError(
            f"Extraction/loading mismatch | "
            f"{table_name} | "
            f"Expected: {expected_records:,} | "
            f"Processed: {total_loaded:,}"
        )

    if actual_records != expected_records:

        raise ValueError(
            f"Database record count mismatch | "
            f"{table_name} | "
            f"Expected: {expected_records:,} | "
            f"Actual: {actual_records:,}"
        )

    duration = time.perf_counter() - start_time

    throughput = (
        actual_records / duration
        if duration > 0 else 0
    )

    logger.info(
        f"RECONCILIATION PASSED | "
        f"staging.{table_name}"
    )

    logger.info(
        f"TABLE LOADED | staging.{table_name} | "
        f"Records: {actual_records:,} | "
        f"Chunks: {total_chunks} | "
        f"Duration: {duration:.2f}s | "
        f"Throughput: {throughput:,.0f} records/sec"
    )

    return {
        "expected_records": expected_records,
        "loaded_records": actual_records,
        "chunks": total_chunks,
        "duration_seconds": duration,
        "throughput": throughput
    }


# ==========================================
# LOAD ALL STAGING TABLES
# ==========================================

def load_all_staging_tables(cursor):

    summary = {}

    for table_name in STAGING_TABLES:

        summary[table_name] = load_staging_table(
            cursor,
            table_name
        )

    return summary


# ==========================================
# FINAL RECORD COUNT VALIDATION
# ==========================================

def validate_total_records(summary):

    expected_total = sum(
        EXPECTED_STAGING_COUNTS.values()
    )

    actual_total = sum(
        result["loaded_records"]
        for result in summary.values()
    )

    if set(summary) != set(STAGING_TABLES):

        raise ValueError(
            "Not all staging tables were loaded"
        )

    if actual_total != expected_total:

        raise ValueError(
            f"Total record count mismatch | "
            f"Expected: {expected_total:,} | "
            f"Actual: {actual_total:,}"
        )

    logger.info(
        "OVERALL RECORD COUNT VALIDATION: PASSED"
    )

    return actual_total


# ==========================================
# DISPLAY LOADING SUMMARY
# ==========================================

def display_summary(summary, total_records):

    logger.info("=" * 60)
    logger.info("STAGING LOADING SUMMARY")
    logger.info("=" * 60)

    for table_name, result in summary.items():

        logger.info(
            f"staging.{table_name} | "
            f"Expected: {result['expected_records']:,} | "
            f"Loaded: {result['loaded_records']:,} | "
            f"Status: PASSED"
        )

    total_chunks = sum(
        result["chunks"]
        for result in summary.values()
    )

    logger.info("-" * 60)

    logger.info(
        f"Tables loaded: {len(summary)}"
    )

    logger.info(
        f"Total chunks: {total_chunks}"
    )

    logger.info(
        f"Total records loaded: {total_records:,}"
    )

    logger.info(
        "Unaccounted records: 0"
    )


# ==========================================
# MAIN FUNCTION
# ==========================================

def main():

    setup_logging()

    start_time = time.perf_counter()

    engine = None
    connection = None
    committed = False

    try:

        logger.info("=" * 60)
        logger.info("STAGING LOADING PIPELINE STARTED")
        logger.info("=" * 60)

        # Preflight validation
        validate_all_input_files()

        engine = get_engine()

        validate_database_tables(engine)

        connection = engine.raw_connection()

        connection.autocommit = False

        logger.info("DATABASE TRANSACTION STARTED")

        with connection.cursor() as cursor:

            validate_empty_staging(cursor)

            summary = load_all_staging_tables(
                cursor
            )

            total_records = validate_total_records(
                summary
            )

        # Commit only after every table passes
        connection.commit()
        committed = True

        logger.info(
            "DATABASE TRANSACTION COMMITTED"
        )

        display_summary(
            summary,
            total_records
        )

        logger.info("=" * 60)
        logger.info("STAGING LOADING STATUS: SUCCESS")
        logger.info("=" * 60)

    except Exception:

        logger.exception(
            "STAGING LOADING PIPELINE FAILED"
        )

        if connection is not None and not committed:

            connection.rollback()

            logger.warning(
                "DATABASE TRANSACTION ROLLED BACK"
            )

        elif committed:

            logger.warning(
                "Data was already committed before "
                "the subsequent error"
            )

        raise

    finally:

        if connection is not None:
            connection.close()

        if engine is not None:
            engine.dispose()

        duration = time.perf_counter() - start_time

        logger.info(
            f"Total execution time: {duration:.2f} seconds"
        )

        logger.info(
            "DATABASE CONNECTION CLOSED"
        )


if __name__ == "__main__":
    main()
