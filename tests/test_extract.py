import pytest
import pandas as pd

from src.extract import (
    DATASETS,
    DATA_TYPES,
    DATE_COLUMNS,
    EXPECTED_RECORD_COUNTS,
    RAW_DATA_DIR,
    validate_source_file,
    validate_schema,
    validate_record_count,
    validate_total_records,
    get_source_path,
    extract_dataset,
    extract_dataset_in_chunks,
    calculate_memory_usage,
    extract_all_in_chunks
)


# =============================================
# 1. TEST FIXTURE
# =============================================

@pytest.fixture
def customers_df():

    return extract_dataset("customers")


# =============================================
# 2. CONFIGURATION TESTS
# =============================================

def test_dataset_configuration():

    assert len(DATASETS) == 9

    assert set(DATASETS) == set(DATA_TYPES)

    assert set(DATASETS) == set(
        EXPECTED_RECORD_COUNTS
    )

    assert set(DATE_COLUMNS).issubset(DATASETS)


def test_expected_record_configuration():

    assert sum(
        EXPECTED_RECORD_COUNTS.values()
    ) == 1_550_922


# =============================================
# 3. SOURCE FILE VALIDATION TESTS
# =============================================

def test_source_files_exist():

    for file_name in DATASETS.values():

        file_path = RAW_DATA_DIR / file_name

        assert file_path.is_file()

        assert file_path.stat().st_size > 0


def test_missing_source_file(tmp_path):

    missing_file = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):

        validate_source_file(missing_file)


def test_empty_source_file(tmp_path):

    empty_file = tmp_path / "empty.csv"

    empty_file.touch()

    with pytest.raises(ValueError):

        validate_source_file(empty_file)


def test_invalid_dataset_name():

    with pytest.raises(ValueError):

        get_source_path("invalid_dataset")


# =============================================
# 4. EXTRACTION TESTS
# =============================================

def test_customer_extraction(customers_df):

    assert isinstance(
        customers_df,
        pd.DataFrame
    )

    assert len(customers_df) == 99_441

    assert len(customers_df.columns) == 5


def test_zip_code_preservation(customers_df):

    zip_codes = customers_df[
        "customer_zip_code_prefix"
    ]

    assert str(zip_codes.dtype) == "string"

    assert zip_codes.str.fullmatch(
        r"\d{5}"
    ).fillna(False).all()

    assert zip_codes.str.startswith("0").any()


# =============================================
# 5. SCHEMA VALIDATION TESTS
# =============================================

def test_valid_schema(customers_df):

    validate_schema(
        "customers",
        customers_df
    )


def test_missing_column(customers_df):

    invalid_df = customers_df.drop(
        columns=["customer_id"]
    )

    with pytest.raises(
        ValueError,
        match="Missing columns"
    ):

        validate_schema(
            "customers",
            invalid_df
        )


def test_unexpected_column(customers_df):

    invalid_df = customers_df.copy()

    invalid_df["unexpected_column"] = "test"

    with pytest.raises(
        ValueError,
        match="Unexpected columns"
    ):

        validate_schema(
            "customers",
            invalid_df
        )


def test_invalid_data_type(customers_df):

    invalid_df = customers_df.copy()

    invalid_df["customer_zip_code_prefix"] = (
        invalid_df["customer_zip_code_prefix"]
        .astype("Int64")
    )

    with pytest.raises(TypeError):

        validate_schema(
            "customers",
            invalid_df
        )


def test_timestamp_validation():

    orders_df = extract_dataset("orders")

    for column in DATE_COLUMNS["orders"]:

        assert pd.api.types.is_datetime64_any_dtype(
            orders_df[column]
        )


# =============================================
# 6. RECORD COUNT VALIDATION TESTS
# =============================================

def test_valid_record_count():

    result = validate_record_count(
        "customers",
        99_441
    )

    assert result["status"] == "PASSED"

    assert result["difference"] == 0

    assert result["completeness"] == 100.0


def test_invalid_record_count():

    with pytest.raises(
        ValueError,
        match="Record count mismatch"
    ):

        validate_record_count(
            "customers",
            99_000
        )


# =============================================
# 7. CHUNK-BASED EXTRACTION TESTS
# =============================================

def test_chunk_based_extraction():

    chunk_sizes = []

    for chunk in extract_dataset_in_chunks(
        "order_items",
        chunk_size=50_000
    ):

        assert isinstance(chunk, pd.DataFrame)

        assert len(chunk) <= 50_000

        chunk_sizes.append(len(chunk))

    assert chunk_sizes == [
        50_000,
        50_000,
        12_650
    ]

    assert sum(chunk_sizes) == 112_650


def test_invalid_chunk_size():

    with pytest.raises(
        ValueError,
        match="Chunk size"
    ):

        list(
            extract_dataset_in_chunks(
                "customers",
                chunk_size=0
            )
        )


# =============================================
# 8. MEMORY USAGE TEST
# =============================================

def test_memory_usage(customers_df):

    memory_usage = calculate_memory_usage(
        customers_df
    )

    assert memory_usage > 0


# =============================================
# 9. OVERALL RECONCILIATION TESTS
# =============================================

def test_overall_reconciliation():

    summary = {
        dataset_name: {
            "records": record_count
        }
        for dataset_name, record_count
        in EXPECTED_RECORD_COUNTS.items()
    }

    assert validate_total_records(
        summary
    ) is True


def test_failed_reconciliation():

    summary = {
        dataset_name: {
            "records": record_count
        }
        for dataset_name, record_count
        in EXPECTED_RECORD_COUNTS.items()
    }

    summary["customers"]["records"] = 99_000

    with pytest.raises(ValueError):

        validate_total_records(summary)


# =============================================
# 10. COMPLETE PIPELINE INTEGRATION TEST
# =============================================

def test_complete_extraction_pipeline():

    summary = extract_all_in_chunks()

    assert len(summary) == 9

    total_records = sum(
        result["records"]
        for result in summary.values()
    )

    total_chunks = sum(
        result["chunks"]
        for result in summary.values()
    )

    assert total_records == 1_550_922

    assert total_chunks == 21

    for dataset_name, result in summary.items():

        assert result["records"] == (
            EXPECTED_RECORD_COUNTS[dataset_name]
        )

        assert result[
            "reconciliation_status"
        ] == "PASSED"

        assert result["difference"] == 0

    assert validate_total_records(
        summary
    ) is True