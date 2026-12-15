from pathlib import Path
import logging
import time
import pandas as pd

if __package__:
    from .extract import extract_dataset, extract_all_datasets
else:
    from extract import extract_dataset, extract_all_datasets


# =============================================
# 1. PROJECT CONFIGURATION
# =============================================

BASE_DIR = Path(__file__).resolve().parent.parent

PROCESSED_DATA_DIR = BASE_DIR / "data" / "processed"
LOG_DIR = BASE_DIR / "logs"
LOG_FILE = LOG_DIR / "transformation.log"

logger = logging.getLogger("ecommerce_etl.transform")


# =============================================
# 2. LOGGING CONFIGURATION
# =============================================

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

    console_handler = logging.StreamHandler()

    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


# =============================================
# 3. BUSINESS RULE CONFIGURATION
# =============================================

VALID_ORDER_STATUSES = {
    "delivered",
    "shipped",
    "canceled",
    "unavailable",
    "invoiced",
    "processing",
    "created",
    "approved"
}

VALID_PAYMENT_TYPES = {
    "credit_card",
    "debit_card",
    "boleto",
    "voucher",
    "unknown"
}

MANUAL_CATEGORY_TRANSLATIONS = {
    "portateis_cozinha_e_preparadores_de_alimentos":
        "portable_kitchen_and_food_preparation",

    "pc_gamer": "gaming_pc"
}


# =============================================
# 4. REUSABLE DATA CLEANING FUNCTIONS
# =============================================

def normalize_text(series):

    return (
        series.astype("string")
        .str.strip()
        .str.lower()
        .replace("", pd.NA)
    )


def normalize_state(series):

    return (
        series.astype("string")
        .str.strip()
        .str.upper()
    )


def normalize_zip_code(series):

    result = (
        series.astype("string")
        .str.strip()
        .str.zfill(5)
    )

    valid = result.str.fullmatch(
        r"\d{5}"
    ).fillna(False)

    if not valid.all():
        raise ValueError("Invalid ZIP codes detected")

    return result


def validate_primary_key(df, columns, table_name):

    if isinstance(columns, str):
        columns = [columns]

    null_keys = df[columns].isna().any(axis=1)

    duplicate_keys = df.duplicated(
        subset=columns,
        keep=False
    )

    if null_keys.any():
        raise ValueError(
            f"{table_name}: NULL primary keys detected"
        )

    if duplicate_keys.any():
        raise ValueError(
            f"{table_name}: Duplicate primary keys detected"
        )

    logger.info(
        f"PRIMARY KEY PASSED | {table_name}"
    )


def validate_foreign_key(
    child_df,
    child_column,
    parent_df,
    parent_column,
    table_name
):

    invalid = (
        child_df[child_column].isna()
        |
        ~child_df[child_column].isin(
            parent_df[parent_column]
        )
    )

    invalid_count = int(invalid.sum())

    if invalid_count > 0:

        raise ValueError(
            f"{table_name}: "
            f"{invalid_count:,} invalid foreign keys "
            f"in {child_column}"
        )

    logger.info(
        f"FOREIGN KEY PASSED | "
        f"{table_name}.{child_column}"
    )


def validate_required_columns(df, columns, table_name):

    for column in columns:

        if df[column].isna().any():

            raise ValueError(
                f"{table_name}.{column}: "
                "Required values are missing"
            )


def validate_non_negative(df, columns, table_name):

    for column in columns:

        invalid = df[column].lt(0).fillna(False)

        if invalid.any():

            raise ValueError(
                f"{table_name}.{column}: "
                "Negative values detected"
            )


def create_date_key(series):

    return (
        series.dt.strftime("%Y%m%d")
        .astype("Int64")
    )


# =============================================
# 5. CUSTOMER TRANSFORMATION
# =============================================

def transform_customers(df):

    logger.info("Transforming customers")

    result = df.copy()

    result = result.rename(columns={
        "customer_zip_code_prefix": "zip_code_prefix",
        "customer_city": "city",
        "customer_state": "state"
    })

    result["zip_code_prefix"] = normalize_zip_code(
        result["zip_code_prefix"]
    )

    result["city"] = normalize_text(
        result["city"]
    )

    result["state"] = normalize_state(
        result["state"]
    )

    validate_primary_key(
        result,
        "customer_id",
        "dim_customer"
    )

    validate_required_columns(
        result,
        ["customer_unique_id", "city", "state"],
        "dim_customer"
    )

    logger.info(
        f"Customers transformed: {len(result):,}"
    )

    return result


# =============================================
# 6. ORDER TRANSFORMATION
# =============================================

def transform_orders(df):

    logger.info("Transforming orders")

    result = df.copy()

    result["order_status"] = normalize_text(
        result["order_status"]
    )

    invalid_status = ~result["order_status"].isin(
        VALID_ORDER_STATUSES
    )

    if invalid_status.any():

        raise ValueError(
            "Invalid order statuses detected"
        )

    validate_required_columns(
        result,
        [
            "customer_id",
            "order_purchase_timestamp",
            "order_estimated_delivery_date"
        ],
        "fact_orders"
    )

    result["purchase_date_key"] = create_date_key(
        result["order_purchase_timestamp"]
    )

    # Actual delivery duration in days
    result["delivery_days"] = (
        result["order_delivered_customer_date"]
        - result["order_purchase_timestamp"]
    ).dt.total_seconds().div(86400).round(2)

    # Positive = late delivery
    # Negative = early delivery
    result["delivery_delay_days"] = (
        result["order_delivered_customer_date"]
        - result["order_estimated_delivery_date"]
    ).dt.total_seconds().div(86400).round(2)

    negative_duration = (
        result["delivery_days"] < 0
    ).sum()

    if negative_duration > 0:

        logger.warning(
            f"Orders with negative delivery duration: "
            f"{negative_duration:,}"
        )

        result.loc[
            result["delivery_days"] < 0,
            "delivery_days"
        ] = pd.NA

    validate_primary_key(
        result,
        "order_id",
        "fact_orders"
    )

    logger.info(
        f"Orders transformed: {len(result):,}"
    )

    return result


# =============================================
# 7. CATEGORY TRANSLATION
# =============================================

def transform_category_translation(df):

    result = df.copy()

    result["product_category_name"] = normalize_text(
        result["product_category_name"]
    )

    result["product_category_name_english"] = (
        normalize_text(
            result["product_category_name_english"]
        )
    )

    validate_primary_key(
        result,
        "product_category_name",
        "category_translation"
    )

    validate_required_columns(
        result,
        ["product_category_name_english"],
        "category_translation"
    )

    translation_map = dict(zip(
        result["product_category_name"],
        result["product_category_name_english"]
    ))

    translation_map.update(
        MANUAL_CATEGORY_TRANSLATIONS
    )

    return translation_map


# =============================================
# 8. PRODUCT TRANSFORMATION
# =============================================

def transform_products(df, category_df):

    logger.info("Transforming products")

    result = df.copy()

    translation_map = (
        transform_category_translation(category_df)
    )

    result = result.rename(columns={
        "product_category_name":
            "category_name_portuguese",

        "product_name_lenght":
            "product_name_length",

        "product_description_lenght":
            "product_description_length"
    })

    result["category_name_portuguese"] = (
        normalize_text(
            result["category_name_portuguese"]
        )
    )

    result["category_name_english"] = (
        result["category_name_portuguese"]
        .map(translation_map)
        .astype("string")
        .fillna("unknown")
    )

    numeric_columns = [
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]

    validate_non_negative(
        result,
        numeric_columns,
        "dim_product"
    )

    validate_primary_key(
        result,
        "product_id",
        "dim_product"
    )

    unknown_categories = (
        result["category_name_english"] == "unknown"
    ).sum()

    logger.info(
        f"Products with unknown category: "
        f"{unknown_categories:,}"
    )

    logger.info(
        f"Products transformed: {len(result):,}"
    )

    return result


# =============================================
# 9. SELLER TRANSFORMATION
# =============================================

def transform_sellers(df):

    logger.info("Transforming sellers")

    result = df.copy()

    result = result.rename(columns={
        "seller_zip_code_prefix": "zip_code_prefix",
        "seller_city": "city",
        "seller_state": "state"
    })

    result["zip_code_prefix"] = normalize_zip_code(
        result["zip_code_prefix"]
    )

    result["city"] = normalize_text(
        result["city"]
    )

    result["state"] = normalize_state(
        result["state"]
    )

    validate_primary_key(
        result,
        "seller_id",
        "dim_seller"
    )

    validate_required_columns(
        result,
        ["city", "state"],
        "dim_seller"
    )

    logger.info(
        f"Sellers transformed: {len(result):,}"
    )

    return result


# =============================================
# 10. ORDER ITEM TRANSFORMATION
# =============================================

def transform_order_items(df, orders):

    logger.info("Transforming order items")

    result = df.copy()

    validate_primary_key(
        result,
        ["order_id", "order_item_id"],
        "fact_sales"
    )

    validate_required_columns(
        result,
        [
            "product_id",
            "seller_id",
            "price",
            "freight_value",
            "shipping_limit_date"
        ],
        "fact_sales"
    )

    validate_non_negative(
        result,
        ["price", "freight_value"],
        "fact_sales"
    )

    result["price"] = result["price"].round(2)

    result["freight_value"] = (
        result["freight_value"].round(2)
    )

    order_lookup = orders[
        [
            "order_id",
            "customer_id",
            "purchase_date_key"
        ]
    ].rename(columns={
        "purchase_date_key": "date_key"
    })

    result = result.merge(
        order_lookup,
        on="order_id",
        how="left",
        validate="many_to_one"
    )

    validate_required_columns(
        result,
        ["customer_id", "date_key"],
        "fact_sales"
    )

    logger.info(
        f"Order items transformed: {len(result):,}"
    )

    return result


# =============================================
# 11. PAYMENT TRANSFORMATION
# =============================================

def transform_payments(df, orders):

    logger.info("Transforming payments")

    result = df.copy()

    result["payment_type"] = (
        normalize_text(result["payment_type"])
        .replace("not_defined", "unknown")
    )

    invalid_types = ~result["payment_type"].isin(
        VALID_PAYMENT_TYPES
    )

    if invalid_types.any():

        raise ValueError(
            "Invalid payment types detected"
        )

    validate_primary_key(
        result,
        ["order_id", "payment_sequential"],
        "fact_payments"
    )

    validate_required_columns(
        result,
        ["payment_value", "payment_installments"],
        "fact_payments"
    )

    validate_non_negative(
        result,
        ["payment_value", "payment_installments"],
        "fact_payments"
    )

    result["payment_value"] = (
        result["payment_value"].round(2)
    )

    zero_payments = (
        result["payment_value"] == 0
    ).sum()

    logger.warning(
        f"Zero-value payments retained: "
        f"{zero_payments:,}"
    )

    order_lookup = orders[
        [
            "order_id",
            "customer_id",
            "purchase_date_key"
        ]
    ].rename(columns={
        "purchase_date_key": "date_key"
    })

    result = result.merge(
        order_lookup,
        on="order_id",
        how="left",
        validate="many_to_one"
    )

    validate_required_columns(
        result,
        ["customer_id", "date_key"],
        "fact_payments"
    )

    logger.info(
        f"Payments transformed: {len(result):,}"
    )

    return result


# =============================================
# 12. REVIEW TRANSFORMATION
# =============================================

def transform_reviews(df, orders):

    logger.info("Transforming reviews")

    result = df.copy()

    validate_primary_key(
        result,
        ["review_id", "order_id"],
        "fact_reviews"
    )

    valid_scores = (
        result["review_score"]
        .between(1, 5)
        .fillna(False)
    )

    if not valid_scores.all():

        raise ValueError(
            "Invalid review scores detected"
        )

    validate_required_columns(
        result,
        [
            "review_creation_date",
            "review_answer_timestamp"
        ],
        "fact_reviews"
    )

    # Preserve original capitalization in comments
    for column in [
        "review_comment_title",
        "review_comment_message"
    ]:

        result[column] = (
            result[column]
            .astype("string")
            .str.strip()
            .replace("", pd.NA)
        )

    result["date_key"] = create_date_key(
        result["review_creation_date"]
    )

    result = result.merge(
        orders[["order_id", "customer_id"]],
        on="order_id",
        how="left",
        validate="many_to_one"
    )

    validate_required_columns(
        result,
        ["customer_id", "date_key"],
        "fact_reviews"
    )

    logger.info(
        f"Reviews transformed: {len(result):,}"
    )

    return result


# =============================================
# 13. GEOLOCATION TRANSFORMATION
# =============================================

def transform_geolocation(df):

    logger.info("Transforming geolocation")

    original_count = len(df)

    result = df.drop_duplicates().copy()

    duplicate_count = original_count - len(result)

    logger.info(
        f"Exact duplicates removed: "
        f"{duplicate_count:,}"
    )

    result = result.rename(columns={
        "geolocation_zip_code_prefix":
            "zip_code_prefix",

        "geolocation_lat": "latitude",

        "geolocation_lng": "longitude",

        "geolocation_city": "city",

        "geolocation_state": "state"
    })

    result["zip_code_prefix"] = normalize_zip_code(
        result["zip_code_prefix"]
    )

    result["city"] = normalize_text(
        result["city"]
    )

    result["state"] = normalize_state(
        result["state"]
    )

    # Approximate Brazil bounding box
    valid_coordinates = (
        result["latitude"].between(-34, 6)
        &
        result["longitude"].between(-74, -28)
    ).fillna(False)

    rejected = result.loc[
        ~valid_coordinates
    ].copy()

    rejected["rejection_reason"] = (
        "outside_brazil_bounding_box"
    )

    valid = result.loc[
        valid_coordinates
    ].copy()

    logger.warning(
        f"Geolocation outliers excluded: "
        f"{len(rejected):,}"
    )

    # Median coordinates for each ZIP code
    coordinates = (
        valid.groupby(
            "zip_code_prefix",
            as_index=False
        )
        .agg(
            latitude=("latitude", "median"),
            longitude=("longitude", "median")
        )
    )

    # Select most frequent city/state pair
    # Alphabetical ordering resolves ties
    locations = (
        valid.groupby(
            ["zip_code_prefix", "city", "state"],
            dropna=False
        )
        .size()
        .reset_index(name="frequency")
        .sort_values(
            [
                "zip_code_prefix",
                "frequency",
                "city",
                "state"
            ],
            ascending=[True, False, True, True]
        )
        .drop_duplicates(
            subset=["zip_code_prefix"],
            keep="first"
        )
    )

    result = coordinates.merge(
        locations[
            ["zip_code_prefix", "city", "state"]
        ],
        on="zip_code_prefix",
        how="left",
        validate="one_to_one"
    )

    validate_primary_key(
        result,
        "zip_code_prefix",
        "dim_geolocation"
    )

    aggregated_count = len(valid) - len(result)

    reconciliation = {
        "original_records": original_count,
        "duplicates_removed": duplicate_count,
        "outliers_rejected": len(rejected),
        "records_aggregated": aggregated_count,
        "final_records": len(result)
    }

    accounted_records = (
        duplicate_count
        + len(rejected)
        + aggregated_count
        + len(result)
    )

    if accounted_records != original_count:

        raise ValueError(
            "Geolocation reconciliation failed"
        )

    logger.info(
        f"Geolocation transformed: {len(result):,}"
    )

    logger.info(
        f"Geolocation reconciliation: {reconciliation}"
    )

    return result, rejected, reconciliation


# =============================================
# 14. DATE DIMENSION GENERATION
# =============================================

def generate_date_dimension(orders, reviews):

    logger.info("Generating date dimension")

    dates = pd.concat([
        orders["order_purchase_timestamp"],
        orders["order_approved_at"],
        orders["order_delivered_carrier_date"],
        orders["order_delivered_customer_date"],
        orders["order_estimated_delivery_date"],
        reviews["review_creation_date"],
        reviews["review_answer_timestamp"]
    ]).dropna()

    if dates.empty:

        raise ValueError(
            "No dates available for date dimension"
        )

    start_date = pd.Timestamp(
        year=dates.min().year,
        month=1,
        day=1
    )

    end_date = pd.Timestamp(
        year=dates.max().year,
        month=12,
        day=31
    )

    result = pd.DataFrame({
        "full_date": pd.date_range(
            start=start_date,
            end=end_date,
            freq="D"
        )
    })

    result["date_key"] = create_date_key(
        result["full_date"]
    )

    result["day"] = result["full_date"].dt.day

    result["month"] = result["full_date"].dt.month

    result["month_name"] = (
        result["full_date"].dt.month_name()
    )

    result["quarter"] = (
        result["full_date"].dt.quarter
    )

    result["year"] = result["full_date"].dt.year

    # Monday = 1, Sunday = 7
    result["day_of_week"] = (
        result["full_date"].dt.day_of_week + 1
    )

    result["day_name"] = (
        result["full_date"].dt.day_name()
    )

    result["week_of_year"] = (
        result["full_date"]
        .dt.isocalendar()
        .week
        .astype("Int64")
    )

    result["is_weekend"] = (
        result["day_of_week"] >= 6
    )

    result = result[
        [
            "date_key",
            "full_date",
            "day",
            "month",
            "month_name",
            "quarter",
            "year",
            "day_of_week",
            "day_name",
            "week_of_year",
            "is_weekend"
        ]
    ]

    validate_primary_key(
        result,
        "date_key",
        "dim_date"
    )

    logger.info(
        f"Date dimension generated: "
        f"{len(result):,} records"
    )

    logger.info(
        f"Date range: "
        f"{start_date.date()} to {end_date.date()}"
    )

    return result


# =============================================
# 15. REFERENTIAL INTEGRITY VALIDATION
# =============================================

def validate_relationships(tables):

    logger.info("Validating table relationships")

    customers = tables["dim_customer"]
    products = tables["dim_product"]
    sellers = tables["dim_seller"]
    geolocation = tables["dim_geolocation"]
    dates = tables["dim_date"]

    orders = tables["fact_orders"]
    sales = tables["fact_sales"]
    payments = tables["fact_payments"]
    reviews = tables["fact_reviews"]

    validate_foreign_key(
        orders,
        "customer_id",
        customers,
        "customer_id",
        "fact_orders"
    )

    validate_foreign_key(
        orders,
        "purchase_date_key",
        dates,
        "date_key",
        "fact_orders"
    )

    for name, fact in [
        ("fact_sales", sales),
        ("fact_payments", payments),
        ("fact_reviews", reviews)
    ]:

        validate_foreign_key(
            fact,
            "order_id",
            orders,
            "order_id",
            name
        )

        validate_foreign_key(
            fact,
            "customer_id",
            customers,
            "customer_id",
            name
        )

        validate_foreign_key(
            fact,
            "date_key",
            dates,
            "date_key",
            name
        )

    validate_foreign_key(
        sales,
        "product_id",
        products,
        "product_id",
        "fact_sales"
    )

    validate_foreign_key(
        sales,
        "seller_id",
        sellers,
        "seller_id",
        "fact_sales"
    )

    # Geography relationships are optional
    for name, dimension in [
        ("dim_customer", customers),
        ("dim_seller", sellers)
    ]:

        unmatched = (
            ~dimension["zip_code_prefix"].isin(
                geolocation["zip_code_prefix"]
            )
        ).sum()

        logger.info(
            f"{name}: unmatched geography records "
            f"retained: {unmatched:,}"
        )

    # Missing child records are valid observations
    for name, fact in [
        ("items", sales),
        ("payments", payments),
        ("reviews", reviews)
    ]:

        missing = (
            ~orders["order_id"].isin(
                fact["order_id"]
            )
        ).sum()

        logger.info(
            f"Orders without {name}: {missing:,}"
        )

    logger.info(
        "All mandatory relationships passed"
    )


# =============================================
# 16. TRANSFORMATION RECONCILIATION
# =============================================

def reconcile_transformation(raw_data, tables):

    table_mapping = {
        "customers": "dim_customer",
        "products": "dim_product",
        "sellers": "dim_seller",
        "orders": "fact_orders",
        "order_items": "fact_sales",
        "payments": "fact_payments",
        "reviews": "fact_reviews"
    }

    for source_name, target_name in (
        table_mapping.items()
    ):

        source_count = len(
            raw_data[source_name]
        )

        target_count = len(
            tables[target_name]
        )

        difference = target_count - source_count

        if difference != 0:

            raise ValueError(
                f"Transformation count mismatch: "
                f"{source_name} -> {target_name}"
            )

        logger.info(
            f"RECONCILIATION PASSED | "
            f"{source_name} -> {target_name} | "
            f"Source: {source_count:,} | "
            f"Target: {target_count:,} | "
            f"Difference: {difference}"
        )

    # Monetary reconciliation
    for source, target, column in [
        ("order_items", "fact_sales", "price"),
        ("order_items", "fact_sales", "freight_value"),
        ("payments", "fact_payments", "payment_value")
    ]:

        source_total = round(
            float(raw_data[source][column].sum()),
            2
        )

        target_total = round(
            float(tables[target][column].sum()),
            2
        )

        if source_total != target_total:

            raise ValueError(
                f"Monetary reconciliation failed: "
                f"{column}"
            )

        logger.info(
            f"MONETARY RECONCILIATION PASSED | "
            f"{column} | "
            f"Total: {target_total:,.2f}"
        )

    return True


# =============================================
# 17. COMPLETE TRANSFORMATION PIPELINE
# =============================================

def transform_all(raw_data):

    tables = {}

    tables["dim_customer"] = transform_customers(
        raw_data["customers"]
    )

    tables["dim_product"] = transform_products(
        raw_data["products"],
        raw_data["category_translation"]
    )

    tables["dim_seller"] = transform_sellers(
        raw_data["sellers"]
    )

    (
        tables["dim_geolocation"],
        rejected_geolocation,
        geolocation_reconciliation
    ) = transform_geolocation(
        raw_data["geolocation"]
    )

    tables["fact_orders"] = transform_orders(
        raw_data["orders"]
    )

    tables["fact_sales"] = transform_order_items(
        raw_data["order_items"],
        tables["fact_orders"]
    )

    tables["fact_payments"] = transform_payments(
        raw_data["payments"],
        tables["fact_orders"]
    )

    tables["fact_reviews"] = transform_reviews(
        raw_data["reviews"],
        tables["fact_orders"]
    )

    tables["dim_date"] = generate_date_dimension(
        raw_data["orders"],
        raw_data["reviews"]
    )

    validate_relationships(tables)

    reconcile_transformation(
        raw_data,
        tables
    )

    return (
        tables,
        rejected_geolocation,
        geolocation_reconciliation
    )


# =============================================
# 18. SAVE PROCESSED DATA
# =============================================

def save_processed_data(
    tables,
    rejected_geolocation,
    geolocation_reconciliation
):

    PROCESSED_DATA_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    for table_name, df in tables.items():

        file_path = (
            PROCESSED_DATA_DIR
            / f"{table_name}.csv"
        )

        df.to_csv(
            file_path,
            index=False,
            encoding="utf-8"
        )

        logger.info(
            f"Saved {table_name} | "
            f"Records: {len(df):,} | "
            f"File: {file_path.name}"
        )

    rejected_geolocation.to_csv(
        PROCESSED_DATA_DIR
        / "rejected_geolocation.csv",
        index=False
    )

    pd.DataFrame([
        geolocation_reconciliation
    ]).to_csv(
        PROCESSED_DATA_DIR
        / "geolocation_reconciliation.csv",
        index=False
    )


# =============================================
# 19. MAIN EXECUTION
# =============================================

def main():

    setup_logging()

    start_time = time.perf_counter()

    try:

        logger.info("=" * 60)

        logger.info(
            "TRANSFORMATION PIPELINE STARTED"
        )

        logger.info("Extracting source datasets")

        raw_data = extract_all_datasets()

        source_count = sum(
            len(df)
            for df in raw_data.values()
        )

        logger.info(
            f"Source records: {source_count:,}"
        )

        (
            tables,
            rejected_geolocation,
            geolocation_reconciliation
        ) = transform_all(raw_data)

        save_processed_data(
            tables,
            rejected_geolocation,
            geolocation_reconciliation
        )

        logger.info("=" * 60)

        logger.info("TRANSFORMATION SUMMARY")

        for table_name, df in tables.items():

            logger.info(
                f"{table_name} | "
                f"Records: {len(df):,} | "
                f"Columns: {len(df.columns)}"
            )

        total_records = sum(
            len(df)
            for df in tables.values()
        )

        logger.info(
            f"Total warehouse datasets: {len(tables)}"
        )

        logger.info(
            f"Total transformed records: "
            f"{total_records:,}"
        )

        logger.info(
            f"Rejected geolocation records: "
            f"{len(rejected_geolocation):,}"
        )

        logger.info(
            "All reconciliation checks passed"
        )

        logger.info(
            "PIPELINE STATUS: SUCCESS"
        )

    except Exception as error:

        logger.exception(
            f"Transformation failed: {error}"
        )

        logger.error(
            "PIPELINE STATUS: FAILED"
        )

        raise

    finally:

        duration = time.perf_counter() - start_time

        logger.info(
            f"Total execution time: "
            f"{duration:.2f} seconds"
        )

        logger.info(
            f"Log file: {LOG_FILE}"
        )

        logger.info(
            "TRANSFORMATION PIPELINE FINISHED"
        )

        logger.info("=" * 60)


if __name__ == "__main__":

    main()