from pathlib import Path
import logging
import time
import pandas as pd


# =============================================
# 1. PROJECT DIRECTORY CONFIGURATION
# =============================================

BASE_DIR = Path(__file__).resolve().parent.parent

RAW_DATA_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DATA_DIR = BASE_DIR / "data" / "processed"
LOG_DIR = BASE_DIR / "logs"

CHUNK_SIZE = 100_000

LOG_FILE = LOG_DIR / "extraction.log"


# =============================================
# 2. LOGGING CONFIGURATION
# =============================================

logger = logging.getLogger("ecommerce_etl.extract")


def setup_logging():

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    logger.setLevel(logging.INFO)
    logger.propagate = False

    if logger.handlers:
        return

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    file_handler = logging.FileHandler(
        LOG_FILE,
        mode="a",
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


# =============================================
# 3. SOURCE DATASET CONFIGURATION
# =============================================

DATASETS = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv"
}


# =============================================
# 4. EXPECTED RECORD COUNTS
# =============================================

EXPECTED_RECORD_COUNTS = {
    "customers": 99_441,
    "orders": 99_441,
    "products": 32_951,
    "sellers": 3_095,
    "order_items": 112_650,
    "payments": 103_886,
    "reviews": 99_224,
    "geolocation": 1_000_163,
    "category_translation": 71
}


# =============================================
# 5. EXPLICIT DATA TYPE CONFIGURATION
# =============================================

DATA_TYPES = {

    "customers": {
        "customer_id": "string",
        "customer_unique_id": "string",
        "customer_zip_code_prefix": "string",
        "customer_city": "string",
        "customer_state": "string"
    },

    "orders": {
        "order_id": "string",
        "customer_id": "string",
        "order_status": "string"
    },

    "products": {
        "product_id": "string",
        "product_category_name": "string",
        "product_name_lenght": "Int64",
        "product_description_lenght": "Int64",
        "product_photos_qty": "Int64",
        "product_weight_g": "Float64",
        "product_length_cm": "Float64",
        "product_height_cm": "Float64",
        "product_width_cm": "Float64"
    },

    "sellers": {
        "seller_id": "string",
        "seller_zip_code_prefix": "string",
        "seller_city": "string",
        "seller_state": "string"
    },

    "order_items": {
        "order_id": "string",
        "order_item_id": "Int64",
        "product_id": "string",
        "seller_id": "string",
        "price": "Float64",
        "freight_value": "Float64"
    },

    "payments": {
        "order_id": "string",
        "payment_sequential": "Int64",
        "payment_type": "string",
        "payment_installments": "Int64",
        "payment_value": "Float64"
    },

    "reviews": {
        "review_id": "string",
        "order_id": "string",
        "review_score": "Int64",
        "review_comment_title": "string",
        "review_comment_message": "string"
    },

    "geolocation": {
        "geolocation_zip_code_prefix": "string",
        "geolocation_lat": "Float64",
        "geolocation_lng": "Float64",
        "geolocation_city": "string",
        "geolocation_state": "string"
    },

    "category_translation": {
        "product_category_name": "string",
        "product_category_name_english": "string"
    }
}


# =============================================
# 6. DATE COLUMN CONFIGURATION
# =============================================

DATE_COLUMNS = {

    "orders": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ],

    "order_items": [
        "shipping_limit_date"
    ],

    "reviews": [
        "review_creation_date",
        "review_answer_timestamp"
    ]
}


# =============================================
# 7. SOURCE FILE VALIDATION
# =============================================

def validate_source_file(file_path):

    if not file_path.is_file():

        raise FileNotFoundError(
            f"Source file not found: {file_path}"
        )

    if file_path.stat().st_size == 0:

        raise ValueError(
            f"Source file is empty: {file_path.name}"
        )


# =============================================
# 8. DATASET SCHEMA VALIDATION
# =============================================

def validate_schema(dataset_name, df):

    expected_columns = set(
        DATA_TYPES[dataset_name].keys()
    )

    expected_columns.update(
        DATE_COLUMNS.get(dataset_name, [])
    )

    actual_columns = set(df.columns)

    missing_columns = expected_columns - actual_columns

    unexpected_columns = actual_columns - expected_columns

    if missing_columns:

        raise ValueError(
            f"{dataset_name}: Missing columns: "
            f"{sorted(missing_columns)}"
        )

    if unexpected_columns:

        raise ValueError(
            f"{dataset_name}: Unexpected columns: "
            f"{sorted(unexpected_columns)}"
        )

    for column, expected_type in DATA_TYPES[dataset_name].items():

        actual_type = str(df[column].dtype)

        if actual_type != expected_type:

            raise TypeError(
                f"{dataset_name}.{column}: "
                f"Expected {expected_type}, "
                f"received {actual_type}"
            )

    for column in DATE_COLUMNS.get(dataset_name, []):

        if not pd.api.types.is_datetime64_any_dtype(
            df[column]
        ):

            raise TypeError(
                f"{dataset_name}.{column}: "
                "Invalid datetime data type"
            )

    if df.empty:

        raise ValueError(
            f"{dataset_name}: Dataset contains no records"
        )


# =============================================
# 9. RECORD COUNT VALIDATION
# =============================================

def validate_record_count(dataset_name, actual_count):

    expected_count = EXPECTED_RECORD_COUNTS[dataset_name]

    difference = actual_count - expected_count

    completeness = (
        actual_count / expected_count
    ) * 100

    if difference != 0:

        raise ValueError(
            f"Record count mismatch: {dataset_name} | "
            f"Expected: {expected_count:,} | "
            f"Actual: {actual_count:,} | "
            f"Difference: {difference:,}"
        )

    logger.info(
        f"RECONCILIATION PASSED | "
        f"{dataset_name} | "
        f"Expected: {expected_count:,} | "
        f"Actual: {actual_count:,} | "
        f"Difference: {difference:,} | "
        f"Completeness: {completeness:.2f}%"
    )

    return {
        "expected_records": expected_count,
        "actual_records": actual_count,
        "difference": difference,
        "completeness": completeness,
        "status": "PASSED"
    }


# =============================================
# 10. GET SOURCE FILE PATH
# =============================================

def get_source_path(dataset_name):

    if dataset_name not in DATASETS:

        raise ValueError(
            f"Unknown dataset: {dataset_name}"
        )

    file_path = RAW_DATA_DIR / DATASETS[dataset_name]

    validate_source_file(file_path)

    return file_path


# =============================================
# 11. STANDARD DATASET EXTRACTION
# =============================================

def extract_dataset(dataset_name):

    start_time = time.perf_counter()

    logger.info(
        f"Extracting dataset: {dataset_name}"
    )

    file_path = get_source_path(dataset_name)

    df = pd.read_csv(
        file_path,
        dtype=DATA_TYPES.get(dataset_name),
        parse_dates=DATE_COLUMNS.get(dataset_name)
    )

    validate_schema(dataset_name, df)

    validate_record_count(
        dataset_name,
        len(df)
    )

    duration = time.perf_counter() - start_time

    logger.info(
        f"Extracted {dataset_name}: "
        f"{len(df):,} rows | "
        f"{len(df.columns)} columns | "
        f"{duration:.2f} seconds"
    )

    return df


# =============================================
# 12. CHUNK-BASED EXTRACTION
# =============================================

def extract_dataset_in_chunks(
    dataset_name,
    chunk_size=CHUNK_SIZE
):

    if chunk_size <= 0:

        raise ValueError(
            "Chunk size must be greater than zero"
        )

    file_path = get_source_path(dataset_name)

    total_records = 0

    with pd.read_csv(
        file_path,
        dtype=DATA_TYPES.get(dataset_name),
        parse_dates=DATE_COLUMNS.get(dataset_name),
        chunksize=chunk_size
    ) as reader:

        for chunk_number, chunk in enumerate(
            reader,
            start=1
        ):

            validate_schema(dataset_name, chunk)

            total_records += len(chunk)

            logger.info(
                f"{dataset_name} | "
                f"Chunk {chunk_number} | "
                f"Records: {len(chunk):,}"
            )

            yield chunk

    if total_records == 0:

        raise ValueError(
            f"{dataset_name}: Dataset contains no records"
        )

    validate_record_count(
        dataset_name,
        total_records
    )


# =============================================
# 13. MEMORY USAGE CALCULATION
# =============================================

def calculate_memory_usage(df):

    memory_bytes = df.memory_usage(
        deep=True
    ).sum()

    return memory_bytes / (1024 ** 2)


# =============================================
# 14. EXTRACT ALL DATASETS
# =============================================

def extract_all_datasets():

    extracted_data = {}

    for dataset_name in DATASETS:

        extracted_data[dataset_name] = extract_dataset(
            dataset_name
        )

    return extracted_data


# =============================================
# 15. CHUNK-BASED EXTRACTION SUMMARY
# =============================================

def extract_all_in_chunks():

    extraction_summary = {}

    for dataset_name in DATASETS:

        dataset_start_time = time.perf_counter()

        logger.info(
            f"Processing dataset: {dataset_name}"
        )

        total_records = 0
        total_chunks = 0
        max_chunk_memory = 0.0

        for chunk in extract_dataset_in_chunks(
            dataset_name
        ):

            total_records += len(chunk)

            total_chunks += 1

            chunk_memory = calculate_memory_usage(chunk)

            max_chunk_memory = max(
                max_chunk_memory,
                chunk_memory
            )

            del chunk

        duration = (
            time.perf_counter() - dataset_start_time
        )

        expected_records = EXPECTED_RECORD_COUNTS[
            dataset_name
        ]

        extraction_summary[dataset_name] = {
            "records": total_records,
            "expected_records": expected_records,
            "difference": total_records - expected_records,
            "reconciliation_status": "PASSED",
            "chunks": total_chunks,
            "max_chunk_memory_mb": max_chunk_memory,
            "duration_seconds": duration
        }

        logger.info(
            f"Completed {dataset_name} | "
            f"Records: {total_records:,} | "
            f"Chunks: {total_chunks} | "
            f"Memory: {max_chunk_memory:.2f} MiB | "
            f"Duration: {duration:.2f} seconds"
        )

    return extraction_summary


# =============================================
# 16. OVERALL DATA RECONCILIATION
# =============================================

def validate_total_records(summary):

    if set(summary) != set(EXPECTED_RECORD_COUNTS):

        raise ValueError(
            "Dataset reconciliation failed: "
            "Missing or unexpected datasets"
        )

    expected_total = sum(
        EXPECTED_RECORD_COUNTS.values()
    )

    actual_total = sum(
        result["records"]
        for result in summary.values()
    )

    difference = actual_total - expected_total

    if difference != 0:

        raise ValueError(
            f"Overall reconciliation failed | "
            f"Expected: {expected_total:,} | "
            f"Actual: {actual_total:,} | "
            f"Difference: {difference:,}"
        )

    logger.info("=" * 60)

    logger.info("OVERALL DATA RECONCILIATION")

    logger.info(
        f"Expected records: {expected_total:,}"
    )

    logger.info(
        f"Actual records: {actual_total:,}"
    )

    logger.info(
        f"Record count difference: {difference:,}"
    )

    logger.info("Reconciliation status: PASSED")

    return True


# =============================================
# 17. MAIN EXECUTION
# =============================================

def main():

    setup_logging()

    pipeline_start_time = time.perf_counter()

    try:

        logger.info("=" * 60)

        logger.info("EXTRACTION PIPELINE STARTED")

        logger.info(
            f"Chunk size: {CHUNK_SIZE:,} records"
        )

        summary = extract_all_in_chunks()

        validate_total_records(summary)

        total_records = sum(
            result["records"]
            for result in summary.values()
        )

        total_chunks = sum(
            result["chunks"]
            for result in summary.values()
        )

        logger.info("=" * 60)

        logger.info("EXTRACTION SUMMARY")

        logger.info(
            f"Total datasets: {len(summary)}"
        )

        logger.info(
            f"Total records: {total_records:,}"
        )

        logger.info(
            f"Total chunks: {total_chunks}"
        )

        logger.info("DATASET SUMMARY")

        for dataset_name, result in summary.items():

            logger.info(
                f"{dataset_name} | "
                f"{result['records']:,} records | "
                f"{result['chunks']} chunks | "
                f"{result['max_chunk_memory_mb']:.2f} MiB | "
                f"{result['duration_seconds']:.2f} seconds | "
                f"Reconciliation: "
                f"{result['reconciliation_status']}"
            )

        logger.info(
            "All source files validated successfully"
        )

        logger.info(
            "All record count checks passed"
        )

        logger.info("PIPELINE STATUS: SUCCESS")

    except Exception as error:

        logger.exception(
            f"Extraction pipeline failed: {error}"
        )

        logger.error("PIPELINE STATUS: FAILED")

        raise

    finally:

        total_duration = (
            time.perf_counter() - pipeline_start_time
        )

        logger.info(
            f"Total execution time: "
            f"{total_duration:.2f} seconds"
        )

        logger.info(f"Log file: {LOG_FILE}")

        logger.info("EXTRACTION PIPELINE FINISHED")

        logger.info("=" * 60)


if __name__ == "__main__":

    main()