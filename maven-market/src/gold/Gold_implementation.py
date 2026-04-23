import dlt
from pyspark.sql.functions import (
    col, current_timestamp, lit, when,
    year, month, quarter,
    dayofweek, dayofmonth, weekofyear,
    date_format, round, expr,
    sum, avg, count, countDistinct, max
)

# ═══════════════════════════════════════════════════════════════
# MAVEN MARKET — GOLD LAYER DLT PIPELINE
# Pipeline : maven-market-gold-dlt
# Target   : maven_market_catalog.gold
#
# Tables:
#   DIMENSIONS   : dim_date, dim_product, dim_customer, dim_store
#   FACTS        : fact_sales, fact_returns
#   AGGREGATIONS : agg_monthly_revenue, agg_store_performance,
#                  agg_product_performance
# ═══════════════════════════════════════════════════════════════


# ─────────────────────────────────────────────────────────────
# DIM DATE
# Source : silver.calendar_cleansed
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "dim_date",
    comment = "Full date dimension with calendar attributes for BI slicing",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
def dim_date():
    return (
        spark.table("maven_market_catalog.silver.calendar_cleansed")
        .select(
            # Integer surrogate key YYYYMMDD — fast joins
            expr("cast(date_format(date, 'yyyyMMdd') as integer)")
                .alias("date_key"),
            col("date"),
            year(col("date")).alias("year"),
            quarter(col("date")).alias("quarter"),
            month(col("date")).alias("month_number"),
            date_format(col("date"), "MMMM").alias("month_name"),
            date_format(col("date"), "MMM").alias("month_short"),
            weekofyear(col("date")).alias("week_of_year"),
            dayofmonth(col("date")).alias("day_of_month"),
            dayofweek(col("date")).alias("day_of_week"),
            date_format(col("date"), "EEEE").alias("day_name"),
            date_format(col("date"), "EEE").alias("day_short"),
            when(dayofweek(col("date")).isin(1, 7), lit(True))
                .otherwise(lit(False)).alias("is_weekend"),
            when(dayofweek(col("date")).isin(1, 7), lit(False))
                .otherwise(lit(True)).alias("is_weekday"),
            date_format(col("date"), "yyyy-MM").alias("year_month"),
            expr("concat('Q', quarter(date), '-', year(date))")
                .alias("quarter_label"),
            current_timestamp().alias("gold_processed_at")
        )
    )


# ─────────────────────────────────────────────────────────────
# DIM PRODUCT
# Source : silver.products_scd2 (current records only)
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "dim_product",
    comment = "Gold product dimension with pre-computed margin metrics — current SCD2 records",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
@dlt.expect_or_drop("valid_product_key",  "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_retail_price", "product_retail_price > 0")
def dim_product():
    return (
        spark.table("maven_market_catalog.silver.products_scd2")
        .filter(col("__END_AT").isNull())
        .select(
            col("product_id").alias("product_key"),
            col("product_id"),
            col("product_brand"),
            col("product_name"),
            col("product_sku"),
            col("product_retail_price"),
            col("product_cost"),
            round(
                col("product_retail_price") - col("product_cost"), 2
            ).alias("gross_margin"),
            round(
                (col("product_retail_price") - col("product_cost"))
                / col("product_retail_price") * 100, 2
            ).alias("margin_pct"),
            col("product_weight"),
            when(col("recyclable") == 1, lit("Yes"))
                .otherwise(lit("No")).alias("is_recyclable"),
            when(col("low_fat") == 1, lit("Yes"))
                .otherwise(lit("No")).alias("is_low_fat"),
            col("bronze_ingested_at"),
            col("silver_processed_at"),
            current_timestamp().alias("gold_processed_at")
        )
    )


# ─────────────────────────────────────────────────────────────
# DIM CUSTOMER
# Source : silver.customers_scd2 (current records only)
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "dim_customer",
    comment = "Gold customer dimension — current version from SCD Type 2",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
@dlt.expect_or_drop("valid_customer_key", "customer_id IS NOT NULL")
def dim_customer():
    return (
        spark.table("maven_market_catalog.silver.customers_scd2")
        .filter(col("__END_AT").isNull())
        .select(
            col("customer_id").alias("customer_key"),
            col("customer_id"),
            col("customer_acct_num"),
            col("first_name"),
            col("last_name"),
            expr("concat(first_name, ' ', last_name)")
                .alias("full_name"),
            col("customer_address"),
            col("customer_city"),
            col("customer_state_province"),
            col("customer_postal_code"),
            col("customer_country"),
            col("birthdate"),
            col("gender"),
            col("marital_status"),
            col("yearly_income"),
            col("education"),
            col("occupation"),
            col("homeowner"),
            col("member_card"),
            col("total_children"),
            col("num_children_at_home"),
            col("acct_open_date"),
            col("row_hash"),
            col("bronze_ingested_at"),
            col("silver_processed_at"),
            current_timestamp().alias("gold_processed_at")
        )
    )


# ─────────────────────────────────────────────────────────────
# DIM STORE
# Source : silver.stores_cleansed + silver.regions_cleansed
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "dim_store",
    comment = "Gold store dimension enriched with region for RLS filtering",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
@dlt.expect_or_drop("valid_store_key", "store_id IS NOT NULL")
def dim_store():
    stores  = spark.table("maven_market_catalog.silver.stores_cleansed")
    regions = spark.table("maven_market_catalog.silver.regions_cleansed")

    return (
        stores.join(regions, on="region_id", how="left")
        .select(
            col("store_id").alias("store_key"),
            col("store_id"),
            col("store_name"),
            col("store_type"),
            col("store_street_address"),
            col("store_city"),
            col("store_state"),
            col("store_country"),
            col("store_phone"),
            col("first_opened_date"),
            col("last_remodel_date"),
            col("total_sqft"),
            col("grocery_sqft"),
            col("region_id"),
            col("sales_district"),
            col("sales_region"),
            current_timestamp().alias("gold_processed_at")
        )
    )


# ─────────────────────────────────────────────────────────────
# FACT SALES
# Source : silver.transactions_cleansed + silver.products_scd2
# Grain  : One row per transaction line item
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "fact_sales",
    comment = "Gold fact — revenue at product-customer-store-date grain",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true",
        "delta.dataSkippingNumIndexedCols" : "4"
    }
)
@dlt.expect_or_drop("valid_date_key",     "date_key IS NOT NULL")
@dlt.expect_or_drop("valid_product_key",  "product_key IS NOT NULL")
@dlt.expect_or_drop("valid_customer_key", "customer_key IS NOT NULL")
@dlt.expect_or_drop("valid_store_key",    "store_key IS NOT NULL")
@dlt.expect("positive_revenue",           "revenue >= 0")
@dlt.expect("positive_quantity",          "quantity > 0")
def fact_sales():
    transactions = spark.table(
        "maven_market_catalog.silver.transactions_cleansed"
    )
    products = (
        spark.table("maven_market_catalog.silver.products_scd2")
        .filter(col("__END_AT").isNull())
        .select(
            "product_id",
            "product_retail_price",
            "product_cost"
        )
    )

    return (
        transactions
        .join(products, on="product_id", how="left")
        .select(
            # Surrogate foreign keys
            expr("cast(date_format(transaction_date, 'yyyyMMdd') as integer)")
                .alias("date_key"),
            col("product_id").alias("product_key"),
            col("customer_id").alias("customer_key"),
            col("store_id").alias("store_key"),

            # Degenerate dimensions
            col("transaction_date"),
            col("stock_date"),

            # Measures
            col("quantity"),
            col("product_retail_price").alias("unit_price"),
            col("product_cost").alias("unit_cost"),
            round(
                col("quantity") * col("product_retail_price"), 2
            ).alias("revenue"),
            round(
                col("quantity") * col("product_cost"), 2
            ).alias("total_cost"),
            round(
                col("quantity") * col("product_retail_price")
                - col("quantity") * col("product_cost"), 2
            ).alias("gross_profit"),
            round(
                (col("product_retail_price") - col("product_cost"))
                / col("product_retail_price") * 100, 2
            ).alias("margin_pct"),

            current_timestamp().alias("gold_processed_at")
        )
    )


# ─────────────────────────────────────────────────────────────
# FACT RETURNS
# Source : silver.returns_cleansed + silver.products_scd2
# Grain  : One row per return line item
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "fact_returns",
    comment = "Gold fact — returns at product-store-date grain with financials",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
@dlt.expect_or_drop("valid_date_key",    "date_key IS NOT NULL")
@dlt.expect_or_drop("valid_product_key", "product_key IS NOT NULL")
@dlt.expect_or_drop("valid_store_key",   "store_key IS NOT NULL")
@dlt.expect("positive_return_qty",       "return_quantity > 0")
def fact_returns():
    returns = spark.table(
        "maven_market_catalog.silver.returns_cleansed"
    )
    products = (
        spark.table("maven_market_catalog.silver.products_scd2")
        .filter(col("__END_AT").isNull())
        .select(
            "product_id",
            "product_retail_price",
            "product_cost"
        )
    )

    return (
        returns
        .join(products, on="product_id", how="left")
        .select(
            # Surrogate foreign keys
            expr("cast(date_format(return_date, 'yyyyMMdd') as integer)")
                .alias("date_key"),
            col("product_id").alias("product_key"),
            col("store_id").alias("store_key"),

            # Degenerate dimension
            col("return_date"),

            # Measures
            col("return_quantity"),
            col("product_retail_price").alias("unit_price"),
            round(
                col("return_quantity") * col("product_retail_price"), 2
            ).alias("return_revenue"),
            round(
                col("return_quantity") * col("product_cost"), 2
            ).alias("return_cost"),

            current_timestamp().alias("gold_processed_at")
        )
    )


# ─────────────────────────────────────────────────────────────
# AGG MONTHLY REVENUE
# Source : gold.fact_sales + gold.dim_date
# Grain  : One row per year-month
# Powers : Executive Overview dashboard
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "agg_monthly_revenue",
    comment = "Monthly revenue aggregation — powers Executive Overview dashboard",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
def agg_monthly_revenue():
    fact_sales = spark.table("maven_market_catalog.gold.fact_sales")
    dim_date   = spark.table("maven_market_catalog.gold.dim_date")

    return (
        fact_sales
        .join(dim_date, on="date_key", how="left")
        .groupBy(
            col("year"),
            col("quarter"),
            col("quarter_label"),
            col("month_number"),
            col("month_name"),
            col("month_short"),
            col("year_month")
        )
        .agg(
            round(sum("revenue"),      2).alias("total_revenue"),
            round(sum("total_cost"),   2).alias("total_cost"),
            round(sum("gross_profit"), 2).alias("total_gross_profit"),
            round(avg("margin_pct"),   2).alias("avg_margin_pct"),
            sum("quantity").alias("total_units_sold"),
            countDistinct("customer_key").alias("unique_customers"),
            countDistinct("product_key").alias("unique_products"),
            count(lit(1)).alias("total_transactions")
        )
        .withColumn("gold_processed_at", current_timestamp())
        .orderBy("year", "month_number")
    )


# ─────────────────────────────────────────────────────────────
# AGG STORE PERFORMANCE
# Source : gold.fact_sales + gold.dim_store + gold.dim_date
# Grain  : One row per store per month
# Powers : Regional Sales dashboard (RLS ready)
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "agg_store_performance",
    comment = "Store monthly performance — powers Regional Sales dashboard with RLS",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
def agg_store_performance():
    fact_sales = spark.table("maven_market_catalog.gold.fact_sales")
    dim_store  = spark.table("maven_market_catalog.gold.dim_store")
    dim_date   = spark.table("maven_market_catalog.gold.dim_date")

    return (
        fact_sales
        .join(
            dim_store,
            fact_sales["store_key"] == dim_store["store_key"],
            "left"
        )
        .join(
            dim_date,
            fact_sales["date_key"] == dim_date["date_key"],
            "left"
        )
        .groupBy(
            dim_store["store_key"],
            dim_store["store_id"],
            dim_store["store_name"],
            dim_store["store_city"],
            dim_store["store_state"],
            dim_store["store_country"],
            dim_store["region_id"],
            dim_store["sales_region"],
            dim_store["sales_district"],
            dim_date["year"],
            dim_date["quarter"],
            dim_date["quarter_label"],
            dim_date["month_number"],
            dim_date["month_name"],
            dim_date["year_month"]
        )
        .agg(
            round(sum(fact_sales["revenue"]),      2).alias("total_revenue"),
            round(sum(fact_sales["gross_profit"]), 2).alias("total_gross_profit"),
            round(avg(fact_sales["margin_pct"]),   2).alias("avg_margin_pct"),
            sum(fact_sales["quantity"]).alias("total_units_sold"),
            countDistinct(fact_sales["customer_key"]).alias("unique_customers"),
            count(lit(1)).alias("total_transactions")
        )
        .withColumn("gold_processed_at", current_timestamp())
    )


# ─────────────────────────────────────────────────────────────
# AGG PRODUCT PERFORMANCE
# Source : gold.fact_sales + gold.fact_returns + gold.dim_product
# Grain  : One row per product (all-time)
# Powers : Executive Overview + Product Analytics
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name    = "agg_product_performance",
    comment = "Product performance with return rate — powers product analytics",
    table_properties = {
        "quality"                          : "gold",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact"   : "true"
    }
)
def agg_product_performance():
    fact_sales   = spark.table("maven_market_catalog.gold.fact_sales")
    fact_returns = spark.table("maven_market_catalog.gold.fact_returns")
    dim_product  = spark.table("maven_market_catalog.gold.dim_product")

    sales_agg = (
        fact_sales
        .groupBy("product_key")
        .agg(
            round(sum("revenue"),      2).alias("total_revenue"),
            round(sum("gross_profit"), 2).alias("total_gross_profit"),
            round(avg("margin_pct"),   2).alias("avg_margin_pct"),
            sum("quantity").alias("total_units_sold"),
            count(lit(1)).alias("total_transactions")
        )
    )

    returns_agg = (
        fact_returns
        .groupBy("product_key")
        .agg(
            sum("return_quantity").alias("total_units_returned"),
            round(sum("return_revenue"), 2).alias("total_return_revenue")
        )
    )

    return (
        dim_product
        .join(sales_agg,   on="product_key", how="left")
        .join(returns_agg, on="product_key", how="left")
        .select(
            col("product_key"),
            col("product_id"),
            col("product_brand"),
            col("product_name"),
            col("product_retail_price"),
            col("product_cost"),
            col("gross_margin"),
            col("margin_pct"),
            col("is_recyclable"),
            col("is_low_fat"),
            col("total_revenue"),
            col("total_gross_profit"),
            col("avg_margin_pct"),
            col("total_units_sold"),
            col("total_transactions"),
            col("total_units_returned"),
            col("total_return_revenue"),
            round(
                col("total_units_returned") / col("total_units_sold") * 100,
                2
            ).alias("return_rate_pct"),
            current_timestamp().alias("gold_processed_at")
        )
    )
