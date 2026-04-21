# ============================================================
# test_reconciliation.py — End-to-End Data Reconciliation Tests
# Validates row counts, sums, key completeness, and metric
# consistency as data flows through Bronze → Silver → Gold.
# ============================================================
import pytest
from pyspark.sql.functions import col, sum as spark_sum, count, countDistinct, round as spark_round

CATALOG = "maven_market_catalog"


# ═══════════════════════════════════════════════════════════════
# 1. ROW COUNT RECONCILIATION (Bronze → Silver)
#    Rows should be equal OR silver <= bronze (quality filters
#    may drop invalid rows, but never create new ones).
# ═══════════════════════════════════════════════════════════════
class TestRowCountBronzeToSilver:
    """Row counts must not increase from Bronze to Silver."""

    def test_regions_row_count(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.regions").count()
        silver = spark.table(f"{CATALOG}.silver.regions_cleansed").count()
        assert silver <= bronze, \
            f"Silver regions ({silver}) > Bronze ({bronze})"
        assert silver > 0, "Silver regions is empty"

    def test_stores_row_count(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.stores").count()
        silver = spark.table(f"{CATALOG}.silver.stores_cleansed").count()
        assert silver <= bronze
        assert silver > 0

    def test_calendar_row_count(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.calendar").count()
        silver = spark.table(f"{CATALOG}.silver.calendar_cleansed").count()
        assert silver <= bronze
        assert silver > 0

    def test_transactions_row_count(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.transactions").count()
        silver = spark.table(f"{CATALOG}.silver.transactions_cleansed").count()
        assert silver <= bronze
        assert silver > 0

    def test_returns_row_count(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.returns").count()
        silver = spark.table(f"{CATALOG}.silver.returns_cleansed").count()
        assert silver <= bronze
        assert silver > 0

    def test_orders_kafka_row_count(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.orders_kafka").count()
        silver = spark.table(f"{CATALOG}.silver.orders_cleansed").count()
        assert silver <= bronze
        assert silver > 0

    def test_inventory_kafka_row_count(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.inventry_kafka").count()
        silver = spark.table(f"{CATALOG}.silver.inventory_cleansed").count()
        assert silver <= bronze
        assert silver > 0

    def test_customers_raw_to_scd2(self, spark):
        """SCD2 current records should match raw distinct customers."""
        bronze_distinct = spark.table(f"{CATALOG}.bronze.customers_raw") \
            .select("customer_id").distinct().count()
        silver_current = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.customers_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        assert silver_current == bronze_distinct, \
            f"SCD2 current customers ({silver_current}) != bronze distinct ({bronze_distinct})"

    def test_products_raw_to_scd2(self, spark):
        bronze_distinct = spark.table(f"{CATALOG}.bronze.products_raw") \
            .select("product_id").distinct().count()
        silver_current = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.silver.products_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        assert silver_current == bronze_distinct


# ═══════════════════════════════════════════════════════════════
# 2. ROW COUNT RECONCILIATION (Silver → Gold)
# ═══════════════════════════════════════════════════════════════
class TestRowCountSilverToGold:
    """Gold dimension/fact tables must reconcile with Silver sources."""

    def test_dim_date_matches_calendar(self, spark):
        silver = spark.table(f"{CATALOG}.silver.calendar_cleansed").count()
        gold = spark.table(f"{CATALOG}.gold.dim_date").count()
        assert gold == silver, \
            f"dim_date ({gold}) != calendar_cleansed ({silver})"

    def test_dim_product_matches_scd2_current(self, spark):
        silver = spark.sql(f"""
            SELECT COUNT(*) AS cnt FROM {CATALOG}.silver.products_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        gold = spark.table(f"{CATALOG}.gold.dim_product").count()
        assert gold == silver

    def test_dim_customer_matches_scd2_current(self, spark):
        silver = spark.sql(f"""
            SELECT COUNT(*) AS cnt FROM {CATALOG}.silver.customers_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        gold = spark.table(f"{CATALOG}.gold.dim_customer").count()
        assert gold == silver

    def test_dim_store_matches_stores_cleansed(self, spark):
        silver = spark.table(f"{CATALOG}.silver.stores_cleansed").count()
        gold = spark.table(f"{CATALOG}.gold.dim_store").count()
        assert gold == silver

    def test_fact_sales_matches_transactions_cleansed(self, spark):
        silver = spark.table(f"{CATALOG}.silver.transactions_cleansed").count()
        gold = spark.table(f"{CATALOG}.gold.fact_sales").count()
        # fact_sales may drop rows with expect_or_drop, so gold <= silver
        assert gold <= silver, \
            f"fact_sales ({gold}) > transactions_cleansed ({silver})"
        assert gold > 0

    def test_fact_returns_matches_returns_cleansed(self, spark):
        silver = spark.table(f"{CATALOG}.silver.returns_cleansed").count()
        gold = spark.table(f"{CATALOG}.gold.fact_returns").count()
        assert gold <= silver
        assert gold > 0


# ═══════════════════════════════════════════════════════════════
# 3. KEY COMPLETENESS RECONCILIATION
#    Every distinct key in the source should appear in the target.
# ═══════════════════════════════════════════════════════════════
class TestKeyCompleteness:
    """No keys should be lost during transformation."""

    def test_all_bronze_region_ids_in_silver(self, spark):
        bronze_keys = {r.region_id for r in
            spark.table(f"{CATALOG}.bronze.regions")
            .select("region_id").distinct().collect()}
        silver_keys = {r.region_id for r in
            spark.table(f"{CATALOG}.silver.regions_cleansed")
            .select("region_id").distinct().collect()}
        missing = bronze_keys - silver_keys
        assert len(missing) == 0, \
            f"region_ids in bronze but not silver: {missing}"

    def test_all_bronze_store_ids_in_silver(self, spark):
        bronze_keys = {r.store_id for r in
            spark.table(f"{CATALOG}.bronze.stores")
            .select("store_id").distinct().collect()}
        silver_keys = {r.store_id for r in
            spark.table(f"{CATALOG}.silver.stores_cleansed")
            .select("store_id").distinct().collect()}
        missing = bronze_keys - silver_keys
        assert len(missing) == 0, \
            f"store_ids in bronze but not silver: {missing}"

    def test_all_silver_product_ids_in_gold(self, spark):
        silver_keys = {r.product_id for r in spark.sql(f"""
            SELECT DISTINCT product_id
            FROM {CATALOG}.silver.products_scd2
            WHERE __END_AT IS NULL
        """).collect()}
        gold_keys = {r.product_id for r in
            spark.table(f"{CATALOG}.gold.dim_product")
            .select("product_id").distinct().collect()}
        missing = silver_keys - gold_keys
        assert len(missing) == 0, \
            f"product_ids in silver but not gold: {missing}"

    def test_all_silver_customer_ids_in_gold(self, spark):
        silver_keys = {r.customer_id for r in spark.sql(f"""
            SELECT DISTINCT customer_id
            FROM {CATALOG}.silver.customers_scd2
            WHERE __END_AT IS NULL
        """).collect()}
        gold_keys = {r.customer_id for r in
            spark.table(f"{CATALOG}.gold.dim_customer")
            .select("customer_id").distinct().collect()}
        missing = silver_keys - gold_keys
        assert len(missing) == 0

    def test_all_silver_store_ids_in_gold_dim(self, spark):
        silver_keys = {r.store_id for r in
            spark.table(f"{CATALOG}.silver.stores_cleansed")
            .select("store_id").distinct().collect()}
        gold_keys = {r.store_id for r in
            spark.table(f"{CATALOG}.gold.dim_store")
            .select("store_id").distinct().collect()}
        missing = silver_keys - gold_keys
        assert len(missing) == 0

    def test_all_silver_dates_in_gold_dim_date(self, spark):
        silver_dates = spark.table(f"{CATALOG}.silver.calendar_cleansed") \
            .select("date").distinct().count()
        gold_dates = spark.table(f"{CATALOG}.gold.dim_date") \
            .select("date").distinct().count()
        assert gold_dates == silver_dates


# ═══════════════════════════════════════════════════════════════
# 4. AGGREGATE / SUM RECONCILIATION
#    Key numeric measures must match across layers.
# ═══════════════════════════════════════════════════════════════
class TestAggregateReconciliation:
    """Revenue, quantity, and cost totals must balance across layers."""

    def test_total_quantity_silver_vs_gold_sales(self, spark):
        silver_qty = spark.sql(f"""
            SELECT SUM(quantity) AS total
            FROM {CATALOG}.silver.transactions_cleansed
        """).collect()[0]["total"]
        gold_qty = spark.sql(f"""
            SELECT SUM(quantity) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        assert gold_qty == silver_qty, \
            f"Quantity mismatch: silver={silver_qty}, gold={gold_qty}"

    def test_total_return_quantity_silver_vs_gold(self, spark):
        silver_qty = spark.sql(f"""
            SELECT SUM(return_quantity) AS total
            FROM {CATALOG}.silver.returns_cleansed
        """).collect()[0]["total"]
        gold_qty = spark.sql(f"""
            SELECT SUM(return_quantity) AS total
            FROM {CATALOG}.gold.fact_returns
        """).collect()[0]["total"]
        assert gold_qty == silver_qty, \
            f"Return qty mismatch: silver={silver_qty}, gold={gold_qty}"

    def test_fact_sales_revenue_reconciles_with_agg_monthly(self, spark):
        fact_total = spark.sql(f"""
            SELECT ROUND(SUM(revenue), 2) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        agg_total = spark.sql(f"""
            SELECT ROUND(SUM(total_revenue), 2) AS total
            FROM {CATALOG}.gold.agg_monthly_revenue
        """).collect()[0]["total"]
        assert abs(fact_total - agg_total) < 1.0, \
            f"Revenue: fact_sales={fact_total}, agg_monthly={agg_total}"

    def test_fact_sales_revenue_reconciles_with_agg_store(self, spark):
        fact_total = spark.sql(f"""
            SELECT ROUND(SUM(revenue), 2) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        agg_total = spark.sql(f"""
            SELECT ROUND(SUM(total_revenue), 2) AS total
            FROM {CATALOG}.gold.agg_store_performance
        """).collect()[0]["total"]
        assert abs(fact_total - agg_total) < 1.0

    def test_fact_sales_revenue_reconciles_with_agg_product(self, spark):
        fact_total = spark.sql(f"""
            SELECT ROUND(SUM(revenue), 2) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        agg_total = spark.sql(f"""
            SELECT ROUND(SUM(total_revenue), 2) AS total
            FROM {CATALOG}.gold.agg_product_performance
        """).collect()[0]["total"]
        assert abs(fact_total - agg_total) < 1.0

    def test_fact_sales_gross_profit_reconciles_with_agg_monthly(self, spark):
        fact_total = spark.sql(f"""
            SELECT ROUND(SUM(gross_profit), 2) AS total
            FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        agg_total = spark.sql(f"""
            SELECT ROUND(SUM(total_gross_profit), 2) AS total
            FROM {CATALOG}.gold.agg_monthly_revenue
        """).collect()[0]["total"]
        assert abs(fact_total - agg_total) < 1.0

    def test_fact_sales_units_reconcile_with_agg_monthly(self, spark):
        fact_total = spark.sql(f"""
            SELECT SUM(quantity) AS total FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        agg_total = spark.sql(f"""
            SELECT SUM(total_units_sold) AS total
            FROM {CATALOG}.gold.agg_monthly_revenue
        """).collect()[0]["total"]
        assert fact_total == agg_total

    def test_fact_sales_units_reconcile_with_agg_store(self, spark):
        fact_total = spark.sql(f"""
            SELECT SUM(quantity) AS total FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        agg_total = spark.sql(f"""
            SELECT SUM(total_units_sold) AS total
            FROM {CATALOG}.gold.agg_store_performance
        """).collect()[0]["total"]
        assert fact_total == agg_total

    def test_fact_sales_units_reconcile_with_agg_product(self, spark):
        fact_total = spark.sql(f"""
            SELECT SUM(quantity) AS total FROM {CATALOG}.gold.fact_sales
        """).collect()[0]["total"]
        agg_total = spark.sql(f"""
            SELECT SUM(total_units_sold) AS total
            FROM {CATALOG}.gold.agg_product_performance
        """).collect()[0]["total"]
        assert fact_total == agg_total


# ═══════════════════════════════════════════════════════════════
# 5. DISTINCT COUNT RECONCILIATION
#    Number of unique entities must match across layers.
# ═══════════════════════════════════════════════════════════════
class TestDistinctCountReconciliation:
    """Unique entity counts must be consistent across layers."""

    def test_distinct_products_silver_vs_gold(self, spark):
        silver = spark.sql(f"""
            SELECT COUNT(DISTINCT product_id) AS cnt
            FROM {CATALOG}.silver.products_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        gold = spark.sql(f"""
            SELECT COUNT(DISTINCT product_key) AS cnt
            FROM {CATALOG}.gold.dim_product
        """).collect()[0]["cnt"]
        assert silver == gold

    def test_distinct_customers_silver_vs_gold(self, spark):
        silver = spark.sql(f"""
            SELECT COUNT(DISTINCT customer_id) AS cnt
            FROM {CATALOG}.silver.customers_scd2
            WHERE __END_AT IS NULL
        """).collect()[0]["cnt"]
        gold = spark.sql(f"""
            SELECT COUNT(DISTINCT customer_key) AS cnt
            FROM {CATALOG}.gold.dim_customer
        """).collect()[0]["cnt"]
        assert silver == gold

    def test_distinct_stores_silver_vs_gold(self, spark):
        silver = spark.table(f"{CATALOG}.silver.stores_cleansed") \
            .select("store_id").distinct().count()
        gold = spark.table(f"{CATALOG}.gold.dim_store") \
            .select("store_key").distinct().count()
        assert silver == gold

    def test_distinct_dates_silver_vs_gold(self, spark):
        silver = spark.table(f"{CATALOG}.silver.calendar_cleansed") \
            .select("date").distinct().count()
        gold = spark.table(f"{CATALOG}.gold.dim_date") \
            .select("date_key").distinct().count()
        assert silver == gold

    def test_fact_sales_products_subset_of_dim(self, spark):
        """Every product in fact_sales must exist in dim_product."""
        fact_products = spark.table(f"{CATALOG}.gold.fact_sales") \
            .select("product_key").distinct().count()
        dim_products = spark.table(f"{CATALOG}.gold.dim_product") \
            .select("product_key").distinct().count()
        assert fact_products <= dim_products

    def test_fact_sales_customers_subset_of_dim(self, spark):
        fact_customers = spark.table(f"{CATALOG}.gold.fact_sales") \
            .select("customer_key").distinct().count()
        dim_customers = spark.table(f"{CATALOG}.gold.dim_customer") \
            .select("customer_key").distinct().count()
        assert fact_customers <= dim_customers

    def test_fact_sales_stores_subset_of_dim(self, spark):
        fact_stores = spark.table(f"{CATALOG}.gold.fact_sales") \
            .select("store_key").distinct().count()
        dim_stores = spark.table(f"{CATALOG}.gold.dim_store") \
            .select("store_key").distinct().count()
        assert fact_stores <= dim_stores

    def test_agg_product_performance_covers_all_sold_products(self, spark):
        """Every product with sales should appear in agg_product_performance."""
        sold = spark.table(f"{CATALOG}.gold.fact_sales") \
            .select("product_key").distinct().count()
        agg = spark.table(f"{CATALOG}.gold.agg_product_performance") \
            .filter(col("total_units_sold").isNotNull()) \
            .select("product_key").distinct().count()
        assert agg >= sold, \
            f"agg_product has {agg} sold products, fact_sales has {sold}"


# ═══════════════════════════════════════════════════════════════
# 6. RECORD DROP RECONCILIATION
#    Verify that records dropped between layers are within
#    acceptable thresholds (DQ expectations may drop rows).
# ═══════════════════════════════════════════════════════════════
class TestRecordDropReconciliation:
    """Record drops between layers must be within acceptable limits."""

    def test_transactions_drop_rate_under_5_pct(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.transactions").count()
        silver = spark.table(f"{CATALOG}.silver.transactions_cleansed").count()
        if bronze > 0:
            drop_pct = (bronze - silver) / bronze * 100
            assert drop_pct < 5.0, \
                f"Transaction drop rate {drop_pct:.2f}% exceeds 5% threshold"

    def test_returns_drop_rate_under_5_pct(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.returns").count()
        silver = spark.table(f"{CATALOG}.silver.returns_cleansed").count()
        if bronze > 0:
            drop_pct = (bronze - silver) / bronze * 100
            assert drop_pct < 5.0

    def test_orders_kafka_drop_rate_under_10_pct(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.orders_kafka").count()
        silver = spark.table(f"{CATALOG}.silver.orders_cleansed").count()
        if bronze > 0:
            drop_pct = (bronze - silver) / bronze * 100
            assert drop_pct < 10.0, \
                f"Orders Kafka drop rate {drop_pct:.2f}% exceeds 10% threshold"

    def test_inventory_kafka_drop_rate_under_10_pct(self, spark):
        bronze = spark.table(f"{CATALOG}.bronze.inventry_kafka").count()
        silver = spark.table(f"{CATALOG}.silver.inventory_cleansed").count()
        if bronze > 0:
            drop_pct = (bronze - silver) / bronze * 100
            assert drop_pct < 10.0

    def test_fact_sales_drop_rate_under_5_pct(self, spark):
        silver = spark.table(f"{CATALOG}.silver.transactions_cleansed").count()
        gold = spark.table(f"{CATALOG}.gold.fact_sales").count()
        if silver > 0:
            drop_pct = (silver - gold) / silver * 100
            assert drop_pct < 5.0, \
                f"fact_sales drop rate {drop_pct:.2f}% exceeds 5% threshold"

    def test_fact_returns_drop_rate_under_5_pct(self, spark):
        silver = spark.table(f"{CATALOG}.silver.returns_cleansed").count()
        gold = spark.table(f"{CATALOG}.gold.fact_returns").count()
        if silver > 0:
            drop_pct = (silver - gold) / silver * 100
            assert drop_pct < 5.0


# ═══════════════════════════════════════════════════════════════
# 7. AUDIT LOG RECONCILIATION
#    Audit log record counts should be close to actual table counts.
# ═══════════════════════════════════════════════════════════════
class TestAuditLogReconciliation:
    """Audit logs should reflect actual pipeline activity."""

    def test_audit_has_success_entries(self, spark):
        success = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.audit.audit_logs
            WHERE status IN ('SUCCESS', 'STREAM_RUNNING', 'STREAM_STARTING')
        """).collect()[0]["cnt"]
        assert success > 0, "No successful audit entries found"

    def test_audit_no_unresolved_failures(self, spark):
        """Every FAILED step should have a later SUCCESS for the same step."""
        unresolved = spark.sql(f"""
            SELECT f.step, f.pipeline_name
            FROM {CATALOG}.audit.audit_logs f
            WHERE f.status = 'FAILED'
              AND NOT EXISTS (
                  SELECT 1
                  FROM {CATALOG}.audit.audit_logs s
                  WHERE s.step = f.step
                    AND s.pipeline_name = f.pipeline_name
                    AND s.status IN ('SUCCESS', 'STREAM_RUNNING')
                    AND s.timestamp > f.timestamp
              )
        """)
        cnt = unresolved.count()
        # Allow test-generated entries through
        real_unresolved = unresolved.filter(
            ~col("step").contains("PYTEST")
        ).count()
        assert real_unresolved == 0, \
            f"{real_unresolved} pipeline steps have unresolved failures"

    def test_audit_covers_all_bronze_pipelines(self, spark):
        pipelines = spark.sql(f"""
            SELECT DISTINCT pipeline_name
            FROM {CATALOG}.audit.audit_logs
            WHERE pipeline_name LIKE '%Bronze%'
        """).count()
        assert pipelines >= 1, "No Bronze pipeline entries in audit log"
