import dlt
from pyspark.sql.functions import (
    col, current_timestamp, lit, when,
    trim, to_timestamp, sha2, concat_ws
)

# ═══════════════════════════════════════════════════════════════
# MAVEN MARKET — SILVER LAYER DLT PIPELINE
# Naming convention:
#   stg_*       → staged tables (pre-SCD2 processing)
#   *_scd2      → SCD Type 2 history tables
#   *_cleansed  → cleaned static dimension/fact tables
# ═══════════════════════════════════════════════════════════════


# ─────────────────────────────────────────────────────────────
# SCD TYPE 2 — customers
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="stg_customers",
    comment="Staged customers from Bronze — prepared for SCD Type 2 processing",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_first_name",  "first_name IS NOT NULL")
def stg_customers():
    return (
        spark.readStream
        .format("delta")
        .option("skipChangeCommits", "true")
        .table("maven_market_catalog.bronze.customers_raw")
        .select(
            col("customer_id").cast("integer"),
            col("customer_acct_num").cast("long"),
            trim(col("first_name")).alias("first_name"),
            trim(col("last_name")).alias("last_name"),
            trim(col("customer_address")).alias("customer_address"),
            trim(col("customer_city")).alias("customer_city"),
            trim(col("customer_state_province")).alias("customer_state_province"),
            col("customer_postal_code").cast("string"),
            trim(col("customer_country")).alias("customer_country"),
            col("birthdate").cast("date"),
            col("marital_status"),
            col("yearly_income"),
            col("gender"),
            col("total_children").cast("integer"),
            col("num_children_at_home").cast("integer"),
            col("education"),
            col("acct_open_date").cast("date"),
            col("member_card"),
            col("occupation"),
            col("homeowner"),
            sha2(concat_ws("|",
                col("customer_city"),
                col("yearly_income"),
                col("occupation"),
                col("marital_status")
            ), 256).alias("row_hash"),
            col("_ingested_at").alias("bronze_ingested_at"),
            current_timestamp().alias("silver_processed_at"),
            lit("MongoDB Atlas").alias("source_system")
        )
    )


dlt.create_streaming_table(
    name="customers_scd2",
    comment="SCD Type 2 customer history — tracks changes in city, income, occupation etc.",
    table_properties={"quality": "silver"}
)

dlt.apply_changes(
    target              = "customers_scd2",
    source              = "stg_customers",
    keys                = ["customer_id"],
    sequence_by         = col("bronze_ingested_at"),
    stored_as_scd_type  = 2,
    track_history_column_list = [
        "customer_city",
        "customer_state_province",
        "yearly_income",
        "occupation",
        "marital_status",
        "member_card",
        "homeowner"
    ]
)


# ─────────────────────────────────────────────────────────────
# SCD TYPE 2 — products
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="stg_products",
    comment="Staged products from Bronze — prepared for SCD Type 2 processing",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_product_id",   "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_product_name", "product_name IS NOT NULL")
@dlt.expect("valid_retail_price",         "product_retail_price > 0")
def stg_products():
    return (
        spark.readStream
        .format("delta")
        .option("skipChangeCommits", "true")
        .table("maven_market_catalog.bronze.products_raw")
        .select(
            col("product_id").cast("integer"),
            trim(col("product_brand")).alias("product_brand"),
            trim(col("product_name")).alias("product_name"),
            col("product_sku").cast("long"),
            col("product_retail_price").cast("double"),
            col("product_cost").cast("double"),
            col("product_weight").cast("double"),
            col("recyclable").cast("integer"),
            col("low_fat").cast("integer"),
            col("_ingested_at").alias("bronze_ingested_at"),
            current_timestamp().alias("silver_processed_at"),
            lit("MongoDB Atlas").alias("source_system")
        )
    )


dlt.create_streaming_table(
    name="products_scd2",
    comment="SCD Type 2 product history — tracks changes in price and cost",
    table_properties={"quality": "silver"}
)

dlt.apply_changes(
    target              = "products_scd2",
    source              = "stg_products",
    keys                = ["product_id"],
    sequence_by         = col("bronze_ingested_at"),
    stored_as_scd_type  = 2,
    track_history_column_list = [
        "product_retail_price",
        "product_cost",
        "product_weight"
    ]
)


# ─────────────────────────────────────────────────────────────
# CLEANSED STATIC DIMENSIONS
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="regions_cleansed",
    comment="Cleansed region dimension from CSV Bronze",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_region_id", "region_id IS NOT NULL")
def regions_cleansed():
    return (
        spark.table("maven_market_catalog.bronze.regions")
        .select(
            col("region_id").cast("integer"),
            trim(col("sales_district")).alias("sales_district"),
            trim(col("sales_region")).alias("sales_region"),
            current_timestamp().alias("silver_processed_at")
        )
        .dropDuplicates(["region_id"])
    )


@dlt.table(
    name="stores_cleansed",
    comment="Cleansed store dimension from CSV Bronze",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_store_id",  "store_id IS NOT NULL")
@dlt.expect_or_drop("valid_region_id", "region_id IS NOT NULL")
def stores_cleansed():
    return (
        spark.table("maven_market_catalog.bronze.stores")
        .select(
            col("store_id").cast("integer"),
            col("region_id").cast("integer"),
            trim(col("store_type")).alias("store_type"),
            trim(col("store_name")).alias("store_name"),
            trim(col("store_street_address")).alias("store_street_address"),
            trim(col("store_city")).alias("store_city"),
            trim(col("store_state")).alias("store_state"),
            trim(col("store_country")).alias("store_country"),
            col("store_phone"),
            col("first_opened_date").cast("date"),
            col("last_remodel_date").cast("date"),
            col("total_sqft").cast("integer"),
            col("grocery_sqft").cast("integer"),
            current_timestamp().alias("silver_processed_at")
        )
        .dropDuplicates(["store_id"])
    )


@dlt.table(
    name="calendar_cleansed",
    comment="Cleansed calendar dimension from CSV Bronze",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_date", "date IS NOT NULL")
def calendar_cleansed():
    return (
        spark.table("maven_market_catalog.bronze.calendar")
        .select(
            col("date").cast("date"),
            current_timestamp().alias("silver_processed_at")
        )
        .dropDuplicates(["date"])
    )


# ─────────────────────────────────────────────────────────────
# CLEANSED FACT SOURCES
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="transactions_cleansed",
    comment="Cleansed transaction records from CSV Bronze — source for Gold fact_sales",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_transaction_date", "transaction_date IS NOT NULL")
@dlt.expect_or_drop("valid_product_id",        "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_customer_id",       "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_store_id",          "store_id IS NOT NULL")
@dlt.expect("positive_quantity",               "quantity > 0")
def transactions_cleansed():
    return (
        spark.table("maven_market_catalog.bronze.transactions")
        .select(
            col("transaction_date").cast("date"),
            col("stock_date").cast("date"),
            col("product_id").cast("integer"),
            col("customer_id").cast("integer"),
            col("store_id").cast("integer"),
            col("quantity").cast("integer"),
            current_timestamp().alias("silver_processed_at")
        )
    )


@dlt.table(
    name="returns_cleansed",
    comment="Cleansed returns records from CSV Bronze — source for Gold fact_returns",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_return_date", "return_date IS NOT NULL")
@dlt.expect_or_drop("valid_product_id",  "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_store_id",    "store_id IS NOT NULL")
@dlt.expect("positive_return_qty",       "return_quantity > 0")
def returns_cleansed():
    return (
        spark.table("maven_market_catalog.bronze.returns")
        .select(
            col("return_date").cast("date"),
            col("product_id").cast("integer"),
            col("store_id").cast("integer"),
            col("quantity").cast("integer").alias("return_quantity"),
            current_timestamp().alias("silver_processed_at")
        )
    )


# ─────────────────────────────────────────────────────────────
# CLEANSED KAFKA SOURCES
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="orders_cleansed",
    comment="Cleansed orders from Kafka Bronze — source for Gold real-time fact_sales",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_order_id",   "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
@dlt.expect("positive_quantity",        "quantity > 0")
def orders_cleansed():
    return (
        dlt.read_stream("maven_market_catalog.bronze.orders_kafka")
        .select(
            col("order_id").cast("integer"),
            col("product_id").cast("integer"),
            col("store_id").cast("integer"),
            col("customer_id").cast("integer"),
            col("quantity").cast("integer"),
            to_timestamp(col("event_time")).alias("order_timestamp"),
            current_timestamp().alias("silver_processed_at")
        )
        .dropDuplicates(["order_id"])
    )


@dlt.table(
    name="inventory_cleansed",
    comment="Cleansed inventory events from Kafka Bronze — source for Gold inventory alerts",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_event_id",   "event_id IS NOT NULL")
@dlt.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_store_id",   "store_id IS NOT NULL")
def inventory_cleansed():
    return (
        dlt.read_stream("maven_market_catalog.bronze.inventry_kafka")
        .select(
            col("event_id").cast("integer"),
            col("product_id").cast("integer"),
            col("store_id").cast("integer"),
            col("stock_level").cast("integer"),
            trim(col("event_type")).alias("event_type"),
            to_timestamp(col("event_time")).alias("event_timestamp"),
            when(col("stock_level") < 10, lit("LOW STOCK"))
            .when(col("stock_level") < 50, lit("MEDIUM"))
            .otherwise(lit("OK")).alias("stock_status"),
            current_timestamp().alias("silver_processed_at")
        )
    )
