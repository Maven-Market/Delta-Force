# ============================================================
# test_integration_quality.py — Data Quality & Referential Integrity
# Null PKs, duplicates, FK integrity, calculation checks, SCD2
# ============================================================
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, abs as spark_abs, round as spark_round


CATALOG = "maven_market_catalog"


# ═══════════════════════════════════════════════════════════════
# 1. NULL PRIMARY KEY CHECKS
# ═══════════════════════════════════════════════════════════════
class TestNullPrimaryKeys:
    """No primary key column should contain NULLs."""

    @pytest.mark.parametrize("schema_table,pk_col", [
        ("bronze.regions",      "region_id"),
        ("bronze.stores",       "store_id"),
        ("bronze.orders_kafka", "order_id"),
        ("silver.regions_cleansed",    "region_id"),
        ("silver.stores_cleansed",     "store_id"),
        ("silver.orders_cleansed",     "order_id"),
        ("silver.inventory_cleansed",  "event_id"),
        ("gold.dim_date",       "date_key"),
        ("gold.dim_product",    "product_key"),
        ("gold.dim_customer",   "customer_key"),
        ("gold.dim_store",      "store_key"),
    ])
    def test_no_null_primary_keys(self, spark, schema_table, pk_col):
        fqn = f"{CATALOG}.{schema_table}"
        null_count = spark.table(fqn).filter(col(pk_col).isNull()).count()
        assert null_count == 0, \
            f"{fqn}.{pk_col} has {null_count} NULL values"


# ═══════════════════════════════════════════════════════════════
# 2. DUPLICATE KEY CHECKS
# ═══════════════════════════════════════════════════════════════
class TestDuplicateKeys:
    """Key columns in dimension tables should be unique."""

    @pytest.mark.parametrize("table,pk_col", [
        ("gold.dim_date",     "date_key"),
        ("gold.dim_product",  "product_key"),
        ("gold.dim_customer", "customer_key"),
        ("gold.dim_store",    "store_key"),
        ("silver.regions_cleansed", "region_id"),
        ("silver.stores_cleansed",  "store_id"),
    ])
    def test_no_duplicate_keys(self, spark, table, pk_col):
        fqn = f"{CATALOG}.{table}"
        df = spark.table(fqn)
        total = df.count()
        distinct = df.select(pk_col).distinct().count()
        assert total == distinct, \
            f"{fqn}: {total - distinct} duplicate {pk_col} values found"


# ═══════════════════════════════════════════════════════════════
# 3. SCD TYPE 2 CORRECTNESS
# ═══════════════════════════════════════════════════════════════
class TestSCD2Correctness:
    """SCD2 tables should have exactly one current record per key."""

    def test_customers_scd2_one_current_per_key(self, spark):
        df = spark.sql(f"""
            SELECT customer_id, COUNT(*) AS cnt
            FROM {CATALOG}.silver.customers_scd2
            WHERE __END_AT IS NULL
            GROUP BY customer_id
            HAVING cnt > 1
        """)
        dups = df.count()
        assert dups == 0, \
            f"customers_scd2: {dups} customer_ids have multiple current records"

    def test_products_scd2_one_current_per_key(self, spark):
        df = spark.sql(f"""
            SELECT product_id, COUNT(*) AS cnt
            FROM {CATALOG}.silver.products_scd2
            WHERE __END_AT IS NULL
            GROUP BY product_id
            HAVING cnt > 1
        """)
        dups = df.count()
        assert dups == 0, \
            f"products_scd2: {dups} product_ids have multiple current records"

    def test_customers_scd2_start_at_not_null(self, spark):
        null_starts = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.customers_scd2
            WHERE __START_AT IS NULL
        """).collect()[0]["cnt"]
        assert null_starts == 0, \
            f"customers_scd2 has {null_starts} rows with NULL __START_AT"

    def test_products_scd2_start_at_not_null(self, spark):
        null_starts = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.products_scd2
            WHERE __START_AT IS NULL
        """).collect()[0]["cnt"]
        assert null_starts == 0


# ═══════════════════════════════════════════════════════════════
# 4. REFERENTIAL INTEGRITY (FK → PK)
# ═══════════════════════════════════════════════════════════════
class TestReferentialIntegrity:
    """Foreign keys in facts must reference existing dimension keys."""

    def test_fact_sales_product_key_exists_in_dim(self, spark):
        orphans = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales f
            LEFT JOIN {CATALOG}.gold.dim_product d
                ON f.product_key = d.product_key
            WHERE d.product_key IS NULL
        """).collect()[0]["cnt"]
        assert orphans == 0, \
            f"fact_sales has {orphans} rows with invalid product_key"

    def test_fact_sales_customer_key_exists_in_dim(self, spark):
        orphans = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales f
            LEFT JOIN {CATALOG}.gold.dim_customer d
                ON f.customer_key = d.customer_key
            WHERE d.customer_key IS NULL
        """).collect()[0]["cnt"]
        assert orphans == 0, \
            f"fact_sales has {orphans} rows with invalid customer_key"

    def test_fact_sales_store_key_exists_in_dim(self, spark):
        orphans = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales f
            LEFT JOIN {CATALOG}.gold.dim_store d
                ON f.store_key = d.store_key
            WHERE d.store_key IS NULL
        """).collect()[0]["cnt"]
        assert orphans == 0, \
            f"fact_sales has {orphans} rows with invalid store_key"

    def test_fact_sales_date_key_exists_in_dim(self, spark):
        orphans = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales f
            LEFT JOIN {CATALOG}.gold.dim_date d
                ON f.date_key = d.date_key
            WHERE d.date_key IS NULL
        """).collect()[0]["cnt"]
        assert orphans == 0, \
            f"fact_sales has {orphans} rows with invalid date_key"

    def test_fact_returns_product_key_exists_in_dim(self, spark):
        orphans = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_returns f
            LEFT JOIN {CATALOG}.gold.dim_product d
                ON f.product_key = d.product_key
            WHERE d.product_key IS NULL
        """).collect()[0]["cnt"]
        assert orphans == 0

    def test_fact_returns_store_key_exists_in_dim(self, spark):
        orphans = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_returns f
            LEFT JOIN {CATALOG}.gold.dim_store d
                ON f.store_key = d.store_key
            WHERE d.store_key IS NULL
        """).collect()[0]["cnt"]
        assert orphans == 0

    def test_stores_region_id_exists_in_regions(self, spark):
        orphans = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.stores_cleansed s
            LEFT JOIN {CATALOG}.silver.regions_cleansed r
                ON s.region_id = r.region_id
            WHERE r.region_id IS NULL
        """).collect()[0]["cnt"]
        assert orphans == 0, \
            f"stores_cleansed has {orphans} rows with invalid region_id"


# ═══════════════════════════════════════════════════════════════
# 5. GOLD CALCULATION CORRECTNESS
# ═══════════════════════════════════════════════════════════════
class TestGoldCalculations:
    """Verify computed columns in Gold layer are mathematically correct."""

    def test_fact_sales_revenue_equals_qty_times_price(self, spark):
        """revenue should equal quantity * unit_price"""
        mismatches = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales
            WHERE ABS(revenue - (quantity * unit_price)) > 0.01
        """).collect()[0]["cnt"]
        assert mismatches == 0, \
            f"fact_sales: {mismatches} rows where revenue != qty * unit_price"

    def test_fact_sales_total_cost_equals_qty_times_cost(self, spark):
        mismatches = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales
            WHERE ABS(total_cost - (quantity * unit_cost)) > 0.01
        """).collect()[0]["cnt"]
        assert mismatches == 0

    def test_fact_sales_gross_profit_equals_revenue_minus_cost(self, spark):
        mismatches = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales
            WHERE ABS(gross_profit - (revenue - total_cost)) > 0.01
        """).collect()[0]["cnt"]
        assert mismatches == 0

    def test_dim_product_gross_margin_correct(self, spark):
        mismatches = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.dim_product
            WHERE ABS(gross_margin - (product_retail_price - product_cost)) > 0.01
        """).collect()[0]["cnt"]
        assert mismatches == 0

    def test_dim_product_margin_pct_correct(self, spark):
        mismatches = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.dim_product
            WHERE product_retail_price > 0
              AND ABS(margin_pct -
                      ((product_retail_price - product_cost)
                       / product_retail_price * 100)) > 0.01
        """).collect()[0]["cnt"]
        assert mismatches == 0

    def test_fact_returns_return_revenue_correct(self, spark):
        mismatches = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_returns
            WHERE ABS(return_revenue - (return_quantity * unit_price)) > 0.01
        """).collect()[0]["cnt"]
        assert mismatches == 0

    def test_fact_sales_positive_revenue(self, spark):
        negatives = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales
            WHERE revenue < 0
        """).collect()[0]["cnt"]
        assert negatives == 0, f"fact_sales has {negatives} rows with negative revenue"

    def test_fact_sales_positive_quantity(self, spark):
        negatives = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.fact_sales
            WHERE quantity <= 0
        """).collect()[0]["cnt"]
        assert negatives == 0


# ═══════════════════════════════════════════════════════════════
# 6. AGGREGATION CONSISTENCY
# ═══════════════════════════════════════════════════════════════
class TestAggregationConsistency:
    """Aggregate tables should be consistent with underlying fact tables."""

    def test_agg_monthly_revenue_total_matches_fact_sales(self, spark):
        agg_total = spark.sql(f"""
            SELECT ROUND(SUM(total_revenue), 2) AS total
            FROM {CATALOG}.gold.agg_monthly_revenue
        """).collect()[0]["total"]

        fact_total = spark.sql(f"""
            SELECT ROUND(SUM(revenue), 2) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]

        assert abs(agg_total - fact_total) < 1.0, \
            f"Revenue mismatch: agg={agg_total} vs fact={fact_total}"

    def test_agg_monthly_revenue_units_match_fact_sales(self, spark):
        agg_units = spark.sql(f"""
            SELECT SUM(total_units_sold) AS total
            FROM {CATALOG}.gold.agg_monthly_revenue
        """).collect()[0]["total"]

        fact_units = spark.sql(f"""
            SELECT SUM(quantity) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]

        assert agg_units == fact_units, \
            f"Unit mismatch: agg={agg_units} vs fact={fact_units}"

    def test_agg_store_performance_revenue_matches_fact(self, spark):
        agg_total = spark.sql(f"""
            SELECT ROUND(SUM(total_revenue), 2) AS total
            FROM {CATALOG}.gold.agg_store_performance
        """).collect()[0]["total"]

        fact_total = spark.sql(f"""
            SELECT ROUND(SUM(revenue), 2) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]

        assert abs(agg_total - fact_total) < 1.0, \
            f"Store perf revenue mismatch: agg={agg_total} vs fact={fact_total}"

    def test_agg_product_performance_covers_all_products(self, spark):
        agg_products = spark.sql(f"""
            SELECT COUNT(DISTINCT product_key) AS cnt
            FROM {CATALOG}.gold.agg_product_performance
        """).collect()[0]["cnt"]

        dim_products = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.dim_product
        """).collect()[0]["cnt"]

        assert agg_products == dim_products, \
            f"Product count mismatch: agg={agg_products} vs dim={dim_products}"


# ═══════════════════════════════════════════════════════════════
# 7. CROSS-LAYER DATA FLOW
# ═══════════════════════════════════════════════════════════════
class TestCrossLayerDataFlow:
    """Verify data flows correctly across medallion layers."""

    def test_silver_regions_count_lte_bronze(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.regions").count()
        silver = spark.table(f"{CATALOG}.silver.regions_cleansed").count()
        assert silver <= bronze, \
            f"Silver regions ({silver}) > Bronze ({bronze}) — unexpected growth"

    def test_silver_stores_count_lte_bronze(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.stores").count()
        silver = spark.table(f"{CATALOG}.silver.stores_cleansed").count()
        assert silver <= bronze

    def test_gold_dim_product_matches_silver_current(self, spark):
        gold_cnt = spark.table(f"{CATALOG}.gold.dim_product").count()
        silver_cnt = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.products_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        assert gold_cnt == silver_cnt, \
            f"dim_product ({gold_cnt}) != current products_scd2 ({silver_cnt})"

    def test_gold_dim_customer_matches_silver_current(self, spark):
        gold_cnt = spark.table(f"{CATALOG}.gold.dim_customer").count()
        silver_cnt = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.customers_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        assert gold_cnt == silver_cnt

    def test_inventory_stock_status_values(self, spark):
        """stock_status should only be LOW STOCK, MEDIUM, or OK"""
        invalid = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.inventory_cleansed
            WHERE stock_status NOT IN ('LOW STOCK', 'MEDIUM', 'OK')
        """).collect()[0]["cnt"]
        assert invalid == 0, \
            f"inventory_cleansed has {invalid} rows with invalid stock_status"

    def test_dim_date_key_format_yyyymmdd(self, spark):
        """date_key should be in YYYYMMDD integer format"""
        invalid = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.dim_date
            WHERE date_key < 19000101 OR date_key > 20991231
        """).collect()[0]["cnt"]
        assert invalid == 0, \
            f"dim_date has {invalid} rows with invalid date_key format"

    def test_dim_product_recyclable_values(self, spark):
        invalid = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.dim_product
            WHERE is_recyclable NOT IN ('Yes', 'No')
        """).collect()[0]["cnt"]
        assert invalid == 0

    def test_dim_product_low_fat_values(self, spark):
        invalid = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.gold.dim_product
            WHERE is_low_fat NOT IN ('Yes', 'No')
        """).collect()[0]["cnt"]
        assert invalid == 0
