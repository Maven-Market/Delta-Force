import dlt
from pyspark.sql.functions import (
    col, count, countDistinct, current_timestamp, lit,
    max as spark_max, min as spark_min, sum as spark_sum, when, round
)

# ── Dynamic schema resolution (works across dev/prod) ──
_catalog = spark.conf.get("catalog")
_gold    = spark.conf.get("gold_schema")

# ═══════════════════════════════════════════════════════════════
# MAVEN MARKET — DATA QUALITY VALIDATION PIPELINE
# Runs after Gold layer. Validates referential integrity,
# completeness, freshness, and business rules.
# Writes DQ metric tables for monitoring.
# ═══════════════════════════════════════════════════════════════


# ─────────────────────────────────────────────────────────────
# 1. REFERENTIAL INTEGRITY — fact_sales → dimensions
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="dq_fact_sales_integrity",
    comment="Validates fact_sales foreign keys match dimension keys",
    table_properties={"quality": "dq"}
)
@dlt.expect_or_fail("zero_orphan_products",   "orphan_product_keys = 0")
@dlt.expect_or_fail("zero_orphan_customers",  "orphan_customer_keys = 0")
@dlt.expect_or_fail("zero_orphan_stores",     "orphan_store_keys = 0")
@dlt.expect_or_fail("zero_orphan_dates",      "orphan_date_keys = 0")
def dq_fact_sales_integrity():
    fact   = spark.table(f"{_catalog}.{_gold}.fact_sales")
    d_prod = spark.table(f"{_catalog}.{_gold}.dim_product").select("product_key")
    d_cust = spark.table(f"{_catalog}.{_gold}.dim_customer").select("customer_key")
    d_stor = spark.table(f"{_catalog}.{_gold}.dim_store").select("store_key")
    d_date = spark.table(f"{_catalog}.{_gold}.dim_date").select("date_key")

    orphan_prod = fact.join(d_prod, "product_key", "left_anti").count()
    orphan_cust = fact.join(d_cust, "customer_key", "left_anti").count()
    orphan_stor = fact.join(d_stor, "store_key", "left_anti").count()
    orphan_date = fact.join(d_date, "date_key", "left_anti").count()

    return spark.createDataFrame([{
        "check_name":          "referential_integrity",
        "orphan_product_keys":  orphan_prod,
        "orphan_customer_keys": orphan_cust,
        "orphan_store_keys":    orphan_stor,
        "orphan_date_keys":     orphan_date,
        "checked_at":           str(current_timestamp()),
    }])


# ─────────────────────────────────────────────────────────────
# 2. ROW COUNT VALIDATION — all gold tables must have data
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="dq_row_counts",
    comment="Validates all gold tables are non-empty with expected minimums",
    table_properties={"quality": "dq"}
)
@dlt.expect_or_fail("dim_product_not_empty",  "dim_product_count > 0")
@dlt.expect_or_fail("dim_customer_not_empty", "dim_customer_count > 0")
@dlt.expect_or_fail("dim_store_not_empty",    "dim_store_count > 0")
@dlt.expect_or_fail("dim_date_not_empty",     "dim_date_count > 0")
@dlt.expect_or_fail("fact_sales_not_empty",   "fact_sales_count > 0")
@dlt.expect_or_fail("fact_returns_not_empty", "fact_returns_count > 0")
def dq_row_counts():
    counts = {
        "dim_product_count":  spark.table(f"{_catalog}.{_gold}.dim_product").count(),
        "dim_customer_count": spark.table(f"{_catalog}.{_gold}.dim_customer").count(),
        "dim_store_count":    spark.table(f"{_catalog}.{_gold}.dim_store").count(),
        "dim_date_count":     spark.table(f"{_catalog}.{_gold}.dim_date").count(),
        "fact_sales_count":   spark.table(f"{_catalog}.{_gold}.fact_sales").count(),
        "fact_returns_count": spark.table(f"{_catalog}.{_gold}.fact_returns").count(),
    }
    return spark.createDataFrame([counts])


# ─────────────────────────────────────────────────────────────
# 3. UNIQUENESS — dimension keys must be unique
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="dq_key_uniqueness",
    comment="Validates dimension surrogate keys have no duplicates",
    table_properties={"quality": "dq"}
)
@dlt.expect_or_fail("product_keys_unique",  "product_dup_count = 0")
@dlt.expect_or_fail("customer_keys_unique", "customer_dup_count = 0")
@dlt.expect_or_fail("store_keys_unique",    "store_dup_count = 0")
@dlt.expect_or_fail("date_keys_unique",     "date_dup_count = 0")
def dq_key_uniqueness():
    def dup_count(table, key):
        df = spark.table(table)
        return df.count() - df.select(key).distinct().count()

    return spark.createDataFrame([{
        "product_dup_count":  dup_count(f"{_catalog}.{_gold}.dim_product",  "product_key"),
        "customer_dup_count": dup_count(f"{_catalog}.{_gold}.dim_customer", "customer_key"),
        "store_dup_count":    dup_count(f"{_catalog}.{_gold}.dim_store",    "store_key"),
        "date_dup_count":     dup_count(f"{_catalog}.{_gold}.dim_date",     "date_key"),
    }])


# ─────────────────────────────────────────────────────────────
# 4. BUSINESS RULES — revenue, margins, quantities
# ─────────────────────────────────────────────────────────────

@dlt.table(
    name="dq_business_rules",
    comment="Validates business rule invariants on fact_sales",
    table_properties={"quality": "dq"}
)
@dlt.expect_or_fail("no_negative_revenue",   "negative_revenue_rows = 0")
@dlt.expect_or_fail("no_negative_quantity",  "negative_quantity_rows = 0")
@dlt.expect("margin_within_bounds",          "extreme_margin_rows < 10")
def dq_business_rules():
    fact = spark.table(f"{_catalog}.{_gold}.fact_sales")
    return spark.createDataFrame([{
        "negative_revenue_rows":  fact.filter(col("revenue") < 0).count(),
        "negative_quantity_rows": fact.filter(col("quantity") <= 0).count(),
        "extreme_margin_rows":    fact.filter((col("margin_pct") > 100) | (col("margin_pct") < -50)).count(),
        "total_revenue":          float(fact.agg(spark_sum("revenue")).collect()[0][0] or 0),
        "total_rows":             fact.count(),
    }])
