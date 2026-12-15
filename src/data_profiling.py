import pandas as pd

df = pd.read_csv("data/raw/olist_customers_dataset.csv")

print("First 5 records:")
print(df.head())

print("\nDataset shape:")
print(df.shape)

print("\nColumn names:")
print(df.columns.tolist())

print("\nData types:")
print(df.dtypes)

print("\nMissing values:")
print(df.isnull().sum())

print("\nDuplicate records:")
print(df.duplicated().sum())

print("\nTotal records:")
print(len(df))

print("\nUnique customer IDs:")
print(df["customer_id"].nunique())

print("\nUnique actual customers:")
print(df["customer_unique_id"].nunique())

print("\nDuplicate customer IDs:")
print(df["customer_id"].duplicated().sum())

print("\nIs customer_id unique?")
print(df["customer_id"].is_unique)


orders = pd.read_csv("data/raw/olist_orders_dataset.csv")

print("\n========== ORDERS DATASET ==========")

print("\nFirst 5 records:")
print(orders.head())

print("\nDataset shape:")
print(orders.shape)

print("\nColumn names:")
print(orders.columns.tolist())

print("\nData types:")
print(orders.dtypes)

print("\nMissing values:")
print(orders.isnull().sum())

print("\nDuplicate records:")
print(orders.duplicated().sum())

print("\nUnique order IDs:")
print(orders["order_id"].nunique())

print("\nIs order_id unique?")
print(orders["order_id"].is_unique)

print("\nOrder statuses:")
print(orders["order_status"].value_counts())


print("\n========== FOREIGN KEY VALIDATION ==========")

invalid_customers = orders[
    ~orders["customer_id"].isin(df["customer_id"])
]

print("\nOrders with invalid customer IDs:")
print(len(invalid_customers))

print("\nUnique customer IDs in orders:")
print(orders["customer_id"].nunique())

print("\nIs customer_id unique in orders?")
print(orders["customer_id"].is_unique)

print("\nCustomers without orders:")
print(
    (~df["customer_id"].isin(orders["customer_id"])).sum()
)


items = pd.read_csv(
    "data/raw/olist_order_items_dataset.csv"
)

print("\n========== ORDER ITEMS DATASET ==========")

print("\nFirst 5 records:")
print(items.head())

print("\nDataset shape:")
print(items.shape)

print("\nColumn names:")
print(items.columns.tolist())

print("\nData types:")
print(items.dtypes)

print("\nMissing values:")
print(items.isnull().sum())

print("\nDuplicate records:")
print(items.duplicated().sum())

print("\nUnique order IDs:")
print(items["order_id"].nunique())

print("\nIs order_id unique?")
print(items["order_id"].is_unique)

print("\nIs order_item_id unique?")
print(items["order_item_id"].is_unique)

print("\nDuplicate composite keys:")
print(
    items.duplicated(
        subset=["order_id", "order_item_id"]
    ).sum()
)


print("\n========== ORDER ITEMS VALIDATION ==========")

# Check invalid order IDs
invalid_orders = items[
    ~items["order_id"].isin(orders["order_id"])
]

print("\nOrder items with invalid order IDs:")
print(len(invalid_orders))

# Find orders without items
orders_without_items = orders[
    ~orders["order_id"].isin(items["order_id"])
]

print("\nOrders without items:")
print(len(orders_without_items))

print("\nStatus of orders without items:")
print(orders_without_items["order_status"].value_counts())

# Count items per order
items_per_order = items.groupby("order_id").size()

print("\nOrders containing multiple items:")
print((items_per_order > 1).sum())

print("\nMaximum items in a single order:")
print(items_per_order.max())

# Validate monetary values
print("\nNegative product prices:")
print((items["price"] < 0).sum())

print("\nNegative freight values:")
print((items["freight_value"] < 0).sum())


products = pd.read_csv(
    "data/raw/olist_products_dataset.csv"
)

print("\n========== PRODUCTS DATASET ==========")

print("\nFirst 5 records:")
print(products.head())

print("\nDataset shape:")
print(products.shape)

print("\nColumn names:")
print(products.columns.tolist())

print("\nData types:")
print(products.dtypes)

print("\nMissing values:")
print(products.isnull().sum())

print("\nDuplicate records:")
print(products.duplicated().sum())

print("\nUnique product IDs:")
print(products["product_id"].nunique())

print("\nIs product_id unique?")
print(products["product_id"].is_unique)

print("\nTotal unique product categories:")
print(products["product_category_name"].nunique())

print("\nTop 10 product categories:")
print(
    products["product_category_name"]
    .value_counts()
    .head(10)
)

print("\nOrder items with invalid product IDs:")
print(
    (~items["product_id"].isin(products["product_id"])).sum()
)

sellers = pd.read_csv(
    "data/raw/olist_sellers_dataset.csv"
)

print("\n========== SELLERS DATASET ==========")

print("\nFirst 5 records:")
print(sellers.head())

print("\nDataset shape:")
print(sellers.shape)

print("\nColumn names:")
print(sellers.columns.tolist())

print("\nData types:")
print(sellers.dtypes)

print("\nMissing values:")
print(sellers.isnull().sum())

print("\nDuplicate records:")
print(sellers.duplicated().sum())

print("\nUnique seller IDs:")
print(sellers["seller_id"].nunique())

print("\nIs seller_id unique?")
print(sellers["seller_id"].is_unique)

print("\nUnique seller cities:")
print(sellers["seller_city"].nunique())

print("\nSeller distribution by state:")
print(sellers["seller_state"].value_counts())

print("\nOrder items with invalid seller IDs:")
print(
    (~items["seller_id"].isin(sellers["seller_id"])).sum()
)

print("\nSellers without order items:")
print(
    (~sellers["seller_id"].isin(items["seller_id"])).sum()
)

payments = pd.read_csv(
    "data/raw/olist_order_payments_dataset.csv"
)

print("\n========== PAYMENTS DATASET ==========")

print("\nFirst 5 records:")
print(payments.head())

print("\nDataset shape:")
print(payments.shape)

print("\nColumn names:")
print(payments.columns.tolist())

print("\nData types:")
print(payments.dtypes)

print("\nMissing values:")
print(payments.isnull().sum())

print("\nDuplicate records:")
print(payments.duplicated().sum())

print("\nUnique order IDs:")
print(payments["order_id"].nunique())

print("\nDuplicate composite keys:")
print(
    payments.duplicated(
        subset=["order_id", "payment_sequential"]
    ).sum()
)

print("\nPayment methods:")
print(payments["payment_type"].value_counts())

print("\nPayments with invalid order IDs:")
print(
    (~payments["order_id"].isin(orders["order_id"])).sum()
)

print("\nOrders without payments:")
print(
    (~orders["order_id"].isin(payments["order_id"])).sum()
)

print("\nNegative payment values:")
print((payments["payment_value"] < 0).sum())

print("\nZero payment values:")
print((payments["payment_value"] == 0).sum())

print("\nTotal payment amount:")
print(round(payments["payment_value"].sum(), 2))

print("\nMaximum installments:")
print(payments["payment_installments"].max())


reviews = pd.read_csv(
    "data/raw/olist_order_reviews_dataset.csv"
)

print("\n========== REVIEWS DATASET ==========")

print("\nFirst 5 records:")
print(reviews.head())

print("\nDataset shape:")
print(reviews.shape)

print("\nColumn names:")
print(reviews.columns.tolist())

print("\nData types:")
print(reviews.dtypes)

print("\nMissing values:")
print(reviews.isnull().sum())

print("\nDuplicate records:")
print(reviews.duplicated().sum())

print("\nUnique review IDs:")
print(reviews["review_id"].nunique())

print("\nIs review_id unique?")
print(reviews["review_id"].is_unique)

print("\nUnique order IDs:")
print(reviews["order_id"].nunique())

print("\nDuplicate composite keys:")
print(
    reviews.duplicated(
        subset=["review_id", "order_id"]
    ).sum()
)

print("\nReview score distribution:")
print(reviews["review_score"].value_counts().sort_index())

print("\nAverage review score:")
print(round(reviews["review_score"].mean(), 2))

print("\nInvalid review scores:")
print(
    (~reviews["review_score"].between(1, 5)).sum()
)

print("\nReviews with invalid order IDs:")
print(
    (~reviews["order_id"].isin(orders["order_id"])).sum()
)

print("\nOrders without reviews:")
print(
    (~orders["order_id"].isin(reviews["order_id"])).sum()
)


geo = pd.read_csv(
    "data/raw/olist_geolocation_dataset.csv",
    dtype={"geolocation_zip_code_prefix": str}
)

print("\n========== GEOLOCATION DATASET ==========")

print("\nFirst 5 records:")
print(geo.head())

print("\nDataset shape:")
print(geo.shape)

print("\nColumn names:")
print(geo.columns.tolist())

print("\nData types:")
print(geo.dtypes)

print("\nMissing values:")
print(geo.isnull().sum())

print("\nDuplicate records:")
print(geo.duplicated().sum())

print("\nUnique ZIP code prefixes:")
print(geo["geolocation_zip_code_prefix"].nunique())

print("\nIs ZIP code prefix unique?")
print(geo["geolocation_zip_code_prefix"].is_unique)

print("\nUnique city names:")
print(geo["geolocation_city"].nunique())

print("\nUnique states:")
print(geo["geolocation_state"].nunique())

print("\nInvalid latitude values:")
print(
    (~geo["geolocation_lat"].between(-90, 90)).sum()
)

print("\nInvalid longitude values:")
print(
    (~geo["geolocation_lng"].between(-180, 180)).sum()
)

print("\nMinimum and maximum coordinates:")
print(
    geo[["geolocation_lat", "geolocation_lng"]]
    .agg(["min", "max"])
)

print("\nMaximum records for a single ZIP code:")
print(
    geo.groupby("geolocation_zip_code_prefix")
    .size()
    .max()
)


categories = pd.read_csv(
    "data/raw/product_category_name_translation.csv"
)

print("\n========== CATEGORY TRANSLATION DATASET ==========")

print("\nFirst 5 records:")
print(categories.head())

print("\nDataset shape:")
print(categories.shape)

print("\nColumn names:")
print(categories.columns.tolist())

print("\nData types:")
print(categories.dtypes)

print("\nMissing values:")
print(categories.isnull().sum())

print("\nDuplicate records:")
print(categories.duplicated().sum())

print("\nUnique Portuguese categories:")
print(categories["product_category_name"].nunique())

print("\nIs Portuguese category unique?")
print(categories["product_category_name"].is_unique)

print("\nUnique English categories:")
print(
    categories["product_category_name_english"].nunique()
)

# Find categories without translations
untranslated = products[
    products["product_category_name"].notna()
    & ~products["product_category_name"].isin(
        categories["product_category_name"]
    )
]

print("\nProducts without category translations:")
print(len(untranslated))

print("\nUntranslated category names:")
print(
    untranslated["product_category_name"].value_counts()
)