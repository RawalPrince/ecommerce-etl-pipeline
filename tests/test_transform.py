import pytest
import pandas as pd

from src.extract import extract_all_datasets

from src.transform import (
    normalize_text,
    normalize_state,
    normalize_zip_code,
    validate_primary_key,
    validate_foreign_key,
    validate_non_negative,
    create_date_key,
    transform_reviews,
    transform_all,
    reconcile_transformation
)


# =============================================
# 1. REUSABLE TEST FIXTURES
# =============================================

@pytest.fixture(scope="module")
def raw_data():

    return extract_all_datasets()


@pytest.fixture(scope="module")
def transformed(raw_data):

    return transform_all(raw_data)


@pytest.fixture(scope="module")
def tables(transformed):

    return transformed[0]


# =============================================
# 2. TEXT NORMALIZATION TESTS
# =============================================

def test_normalize_text():

    data = pd.Series([
        " Sao Paulo ",
        "RIO DE JANEIRO"
    ])

    result = normalize_text(data)

    assert result.tolist() == [
        "sao paulo",
        "rio de janeiro"
    ]


def test_normalize_state():

    data = pd.Series(["sp", " rj "])

    result = normalize_state(data)

    assert result.tolist() == ["SP", "RJ"]


def test_normalize_zip_code():

    data = pd.Series(["1151", "09790"])

    result = normalize_zip_code(data)

    assert result.tolist() == [
        "01151",
        "09790"
    ]


def test_invalid_zip_code():

    with pytest.raises(ValueError):

        normalize_zip_code(
            pd.Series(["abc"])
        )


# =============================================
# 3. PRIMARY KEY TESTS
# =============================================

def test_valid_primary_key():

    df = pd.DataFrame({
        "id": [1, 2, 3]
    })

    validate_primary_key(
        df,
        "id",
        "test_table"
    )


def test_duplicate_primary_key():

    df = pd.DataFrame({
        "id": [1, 1, 2]
    })

    with pytest.raises(ValueError):

        validate_primary_key(
            df,
            "id",
            "test_table"
        )


def test_null_primary_key():

    df = pd.DataFrame({
        "id": [1, None, 3]
    })

    with pytest.raises(ValueError):

        validate_primary_key(
            df,
            "id",
            "test_table"
        )


# =============================================
# 4. FOREIGN KEY TESTS
# =============================================

def test_valid_foreign_key():

    parent = pd.DataFrame({
        "id": [1, 2, 3]
    })

    child = pd.DataFrame({
        "parent_id": [1, 1, 2]
    })

    validate_foreign_key(
        child,
        "parent_id",
        parent,
        "id",
        "child_table"
    )


def test_invalid_foreign_key():

    parent = pd.DataFrame({
        "id": [1, 2, 3]
    })

    child = pd.DataFrame({
        "parent_id": [1, 5]
    })

    with pytest.raises(ValueError):

        validate_foreign_key(
            child,
            "parent_id",
            parent,
            "id",
            "child_table"
        )


def test_negative_value_validation():

    df = pd.DataFrame({
        "price": [100, -50]
    })

    with pytest.raises(ValueError):

        validate_non_negative(
            df,
            ["price"],
            "test_table"
        )


# =============================================
# 5. DATE KEY TEST
# =============================================

def test_create_date_key():

    dates = pd.Series(
        pd.to_datetime([
            "2018-01-15",
            "2018-12-31"
        ])
    )

    result = create_date_key(dates)

    assert result.tolist() == [
        20180115,
        20181231
    ]


# =============================================
# 6. CUSTOMER TRANSFORMATION TESTS
# =============================================

def test_customer_record_count(tables):

    assert len(
        tables["dim_customer"]
    ) == 99_441


def test_customer_primary_key(tables):

    assert tables[
        "dim_customer"
    ]["customer_id"].is_unique


def test_customer_zip_codes(tables):

    assert tables[
        "dim_customer"
    ]["zip_code_prefix"].str.fullmatch(
        r"\d{5}"
    ).all()


# =============================================
# 7. PRODUCT TRANSFORMATION TESTS
# =============================================

def test_product_record_count(tables):

    assert len(
        tables["dim_product"]
    ) == 32_951


def test_product_column_renaming(tables):

    products = tables["dim_product"]

    assert "product_name_length" in products

    assert (
        "product_description_length"
        in products
    )

    assert "product_name_lenght" not in products


def test_product_category_translation(tables):

    products = tables["dim_product"]

    assert products[
        "category_name_english"
    ].notna().all()

    assert (
        products["category_name_english"]
        == "unknown"
    ).sum() == 610


def test_manual_category_translation(tables):

    products = tables["dim_product"]

    gaming_products = products[
        products["category_name_portuguese"]
        == "pc_gamer"
    ]

    assert len(gaming_products) == 3

    assert (
        gaming_products["category_name_english"]
        == "gaming_pc"
    ).all()


# =============================================
# 8. SELLER TRANSFORMATION TEST
# =============================================

def test_seller_record_count(tables):

    assert len(
        tables["dim_seller"]
    ) == 3_095


# =============================================
# 9. ORDER TRANSFORMATION TESTS
# =============================================

def test_order_record_count(tables):

    assert len(
        tables["fact_orders"]
    ) == 99_441


def test_order_features(tables):

    orders = tables["fact_orders"]

    assert "delivery_days" in orders

    assert "delivery_delay_days" in orders

    assert "purchase_date_key" in orders

    assert (
        orders["delivery_days"]
        .dropna()
        .ge(0)
        .all()
    )


def test_missing_delivery_preserved(
    raw_data,
    tables
):

    source_missing = raw_data[
        "orders"
    ]["order_delivered_customer_date"].isna().sum()

    target_missing = tables[
        "fact_orders"
    ]["order_delivered_customer_date"].isna().sum()

    assert source_missing == target_missing

    assert target_missing == 2_965


# =============================================
# 10. SALES TRANSFORMATION TESTS
# =============================================

def test_sales_record_count(tables):

    assert len(
        tables["fact_sales"]
    ) == 112_650


def test_sales_composite_key(tables):

    sales = tables["fact_sales"]

    assert not sales.duplicated(
        subset=["order_id", "order_item_id"]
    ).any()


def test_sales_monetary_values(tables):

    sales = tables["fact_sales"]

    assert sales["price"].ge(0).all()

    assert sales["freight_value"].ge(0).all()


# =============================================
# 11. PAYMENT TRANSFORMATION TESTS
# =============================================

def test_payment_record_count(tables):

    assert len(
        tables["fact_payments"]
    ) == 103_886


def test_zero_payments_preserved(tables):

    payments = tables["fact_payments"]

    assert (
        payments["payment_value"] == 0
    ).sum() == 9


def test_payment_type_normalization(tables):

    payments = tables["fact_payments"]

    assert "not_defined" not in set(
        payments["payment_type"]
    )

    assert (
        payments["payment_type"] == "unknown"
    ).sum() == 3


def test_payment_total(tables):

    total = float(
        tables["fact_payments"][
            "payment_value"
        ].sum()
    )

    assert total == pytest.approx(
        16_008_872.12,
        abs=0.01,
        rel=0
    )


# =============================================
# 12. REVIEW TRANSFORMATION TESTS
# =============================================

def test_review_record_count(tables):

    assert len(
        tables["fact_reviews"]
    ) == 99_224


def test_review_score_range(tables):

    assert tables[
        "fact_reviews"
    ]["review_score"].between(1, 5).all()


def test_invalid_review_score(
    raw_data,
    tables
):

    invalid_reviews = raw_data[
        "reviews"
    ].head(1).copy()

    invalid_reviews["review_score"] = 6

    with pytest.raises(ValueError):

        transform_reviews(
            invalid_reviews,
            tables["fact_orders"]
        )


# =============================================
# 13. GEOLOCATION TRANSFORMATION TESTS
# =============================================

def test_geolocation_unique_zip(tables):

    geolocation = tables[
        "dim_geolocation"
    ]

    assert geolocation[
        "zip_code_prefix"
    ].is_unique


def test_geolocation_coordinate_range(tables):

    geolocation = tables[
        "dim_geolocation"
    ]

    assert geolocation[
        "latitude"
    ].between(-34, 6).all()

    assert geolocation[
        "longitude"
    ].between(-74, -28).all()


def test_geolocation_reconciliation(transformed):

    report = transformed[2]

    assert report[
        "original_records"
    ] == 1_000_163

    assert report[
        "duplicates_removed"
    ] == 261_831

    accounted = (
        report["duplicates_removed"]
        + report["outliers_rejected"]
        + report["records_aggregated"]
        + report["final_records"]
    )

    assert accounted == report[
        "original_records"
    ]


# =============================================
# 14. DATE DIMENSION TESTS
# =============================================

def test_date_dimension_unique_key(tables):

    assert tables[
        "dim_date"
    ]["date_key"].is_unique


def test_date_dimension_continuity(tables):

    dates = tables["dim_date"]

    differences = (
        dates["full_date"]
        .diff()
        .dropna()
    )

    assert (
        differences == pd.Timedelta(days=1)
    ).all()


def test_date_dimension_weekend(tables):

    dates = tables["dim_date"]

    expected = (
        dates["day_of_week"] >= 6
    )

    assert (
        dates["is_weekend"] == expected
    ).all()


# =============================================
# 15. BUSINESS RULE TESTS
# =============================================

def test_orders_without_items_preserved(tables):

    orders = tables["fact_orders"]

    sales = tables["fact_sales"]

    missing = (
        ~orders["order_id"].isin(
            sales["order_id"]
        )
    ).sum()

    assert missing == 775


def test_orders_without_payments_preserved(tables):

    orders = tables["fact_orders"]

    payments = tables["fact_payments"]

    missing = (
        ~orders["order_id"].isin(
            payments["order_id"]
        )
    ).sum()

    assert missing == 1


def test_orders_without_reviews_preserved(tables):

    orders = tables["fact_orders"]

    reviews = tables["fact_reviews"]

    missing = (
        ~orders["order_id"].isin(
            reviews["order_id"]
        )
    ).sum()

    assert missing == 768


# =============================================
# 16. COMPLETE TRANSFORMATION TESTS
# =============================================

def test_warehouse_table_count(tables):

    assert len(tables) == 9


def test_complete_reconciliation(
    raw_data,
    tables
):

    assert reconcile_transformation(
        raw_data,
        tables
    ) is True