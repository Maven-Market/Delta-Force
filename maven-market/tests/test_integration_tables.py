# ============================================================
# test_integration_tables.py — Integration Tests for All Layers
# Table existence, row counts, schema validation, SCD2 checks
# ============================================================
import pytest
from pyspark.sql import SparkSession


CATALOG = "maven_market_catalog"


# ═══════════════════════════════════════════════════════════════
# 1. BRONZE LAYER — TABLE EXISTENCE & ROW COUNTS
# ═══════════════════════════════════════════════════════════════
class TestBronzeLayerTables:
    """Verify all 9 Bronze tables exist and contain data."""

    @pytest.mark.parametrize("table", [
        "calendar", "customers_raw", "inventry_kafka", "orders_kafka",
        "products_raw", "regions", "returns", "stores", "transactions",
    ])
    def test_bronze_table_exists(self, spark, table):
        assert spark.catalog.tableExists(f"{CATALOG}.bronze.{table}"), \
            f"Bronze table '{table}' does not exist"

    @pytest.mark.parametrize("table", [
        "calendar", "customers_raw", "inventry_kafka", "orders_kafka",
        "products_raw", "regions", "returns", "stores", "transactions",
    ])
    def test_bronze_table_not_empty(self, spark, table):
        count = spark.table(f"{CATALOG}.bronze.{table}").count()
        assert count > 0, f"Bronze table '{table}' is empty (0 rows)"

    def test_bronze_regions_schema(self, spark):
        cols = [f.name for f in spark.table(f"{CATALOG}.bronze.regions").schema.fields]
        assert "region_id" in cols
        assert "sales_district" in cols
        assert "sales_region" in cols

    def test_bronze_stores_schema(self, spark):
        cols = [f.name for f in spark.table(f"{CATALOG}.bronze.stores").schema.fields]
        expected = ["store_id", "region_id", "store_type", "store_name",
                    "store_city", "store_state", "store_country"]
        for c in expected:
            assert c in cols, f"Missing column '{c}' in bronze.stores"

    def test_bronze_transactions_schema(self, spark):
        cols = spark.table(f"{CATALOG}.bronze.transactions").columns
        for c in ["transaction_date", "product_id", "customer_id", "store_id", "quantity"]:
            assert c in cols

    def test_bronze_orders_kafka_schema(self, spark):
        cols = spark.table(f"{CATALOG}.bronze.orders_kafka").columns
        for c in ["event_time", "order_id", "product_id", "store_id",
                   "customer_id", "quantity"]:
            assert c in cols

    def test_bronze_inventry_kafka_schema(self, spark):
        cols = spark.table(f"{CATALOG}.bronze.inventry_kafka").columns
        for c in ["event_id", "event_time", "product_id", "store_id",
                   "stock_level", "event_type"]:
            assert c in cols

    def test_bronze_customers_raw_has_metadata(self, spark):
        cols = spark.table(f"{CATALOG}.bronze.customers_raw").columns
        assert "_ingested_at" in cols, "customers_raw missing _ingested_at metadata"
        assert "_source_system" in cols, "customers_raw missing _source_system metadata"

    def test_bronze_products_raw_has_metadata(self, spark):
        cols = spark.table(f"{CATALOG}.bronze.products_raw").columns
        assert "_ingested_at" in cols
        assert "_source_system" in cols


# ═══════════════════════════════════════════════════════════════
# 2. SILVER LAYER — TABLE EXISTENCE & ROW COUNTS
# ═══════════════════════════════════════════════════════════════
class TestSilverLayerTables:
    """Verify all 11 Silver tables exist and contain data."""

    @pytest.mark.parametrize("table", [
        "calendar_cleansed", "customers_scd2", "inventory_cleansed",
        "orders_cleansed", "products_scd2", "regions_cleansed",
        "returns_cleansed", "stg_customers", "stg_products",
        "stores_cleansed", "transactions_cleansed",
    ])
    def test_silver_table_exists(self, spark, table):
        assert spark.catalog.tableExists(f"{CATALOG}.silver.{table}"), \
            f"Silver table '{table}' does not exist"

    @pytest.mark.parametrize("table", [
        "calendar_cleansed", "customers_scd2", "inventory_cleansed",
        "orders_cleansed", "products_scd2", "regions_cleansed",
        "returns_cleansed", "stores_cleansed", "transactions_cleansed",
    ])
    def test_silver_table_not_empty(self, spark, table):
        count = spark.table(f"{CATALOG}.silver.{table}").count()
        assert count > 0, f"Silver table '{table}' is empty"

    # ── SCD2 Column Checks ────────────────────────────────────

    def test_customers_scd2_has_scd_columns(self, spark):
        cols = spark.table(f"{CATALOG}.silver.customers_scd2").columns
        assert "__START_AT" in cols, "customers_scd2 missing __START_AT"
        assert "__END_AT" in cols, "customers_scd2 missing __END_AT"

    def test_products_scd2_has_scd_columns(self, spark):
        cols = spark.table(f"{CATALOG}.silver.products_scd2").columns
        assert "__START_AT" in cols, "products_scd2 missing __START_AT"
        assert "__END_AT" in cols, "products_scd2 missing __END_AT"

    # ── Schema Validation ─────────────────────────────────────

    def test_silver_regions_cleansed_schema(self, spark):
        cols = spark.table(f"{CATALOG}.silver.regions_cleansed").columns
        assert "region_id" in cols
        assert "sales_district" in cols
        assert "silver_processed_at" in cols

    def test_silver_stores_cleansed_schema(self, spark):
        cols = spark.table(f"{CATALOG}.silver.stores_cleansed").columns
        for c in ["store_id", "region_id", "store_type", "store_name",
                   "store_city", "store_state", "store_country",
                   "silver_processed_at"]:
            assert c in cols

    def test_silver_transactions_cleansed_schema(self, spark):
        cols = spark.table(f"{CATALOG}.silver.transactions_cleansed").columns
        for c in ["transaction_date", "product_id", "customer_id",
                   "store_id", "quantity", "silver_processed_at"]:
            assert c in cols

    def test_silver_orders_cleansed_schema(self, spark):
        cols = spark.table(f"{CATALOG}.silver.orders_cleansed").columns
        for c in ["order_id", "product_id", "store_id", "customer_id",
                   "quantity", "order_timestamp", "silver_processed_at"]:
            assert c in cols

    def test_silver_inventory_cleansed_has_stock_status(self, spark):
        cols = spark.table(f"{CATALOG}.silver.inventory_cleansed").columns
        assert "stock_status" in cols, "inventory_cleansed missing derived stock_status"
        assert "event_timestamp" in cols

    def test_silver_returns_cleansed_renames_quantity(self, spark):
        cols = spark.table(f"{CATALOG}.silver.returns_cleansed").columns
        assert "return_quantity" in cols, \
            "returns_cleansed should rename quantity → return_quantity"
        assert "quantity" not in cols, \
            "returns_cleansed should not have raw 'quantity' column"


# ═══════════════════════════════════════════════════════════════
# 3. GOLD LAYER — TABLE EXISTENCE & ROW COUNTS
# ═══════════════════════════════════════════════════════════════
class TestGoldLayerTables:
    """Verify all 9 Gold tables exist and contain data."""

    @pytest.mark.parametrize("table", [
        "agg_monthly_revenue", "agg_product_performance",
        "agg_store_performance", "dim_customer", "dim_date",
        "dim_product", "dim_store", "fact_returns", "fact_sales",
    ])
    def test_gold_table_exists(self, spark, table):
        assert spark.catalog.tableExists(f"{CATALOG}.gold.{table}"), \
            f"Gold table '{table}' does not exist"

    @pytest.mark.parametrize("table", [
        "agg_monthly_revenue", "agg_product_performance",
        "agg_store_performance", "dim_customer", "dim_date",
        "dim_product", "dim_store", "fact_returns", "fact_sales",
    ])
    def test_gold_table_not_empty(self, spark, table):
        count = spark.table(f"{CATALOG}.gold.{table}").count()
        assert count > 0, f"Gold table '{table}' is empty"

    # ── Dimension Schema Checks ───────────────────────────────

    def test_dim_date_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.dim_date").columns
        expected = ["date_key", "date", "year", "quarter", "month_number",
                    "month_name", "week_of_year", "day_of_month",
                    "day_of_week", "is_weekend", "is_weekday",
                    "year_month", "quarter_label"]
        for c in expected:
            assert c in cols, f"dim_date missing column '{c}'"

    def test_dim_product_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.dim_product").columns
        expected = ["product_key", "product_id", "product_brand",
                    "product_name", "product_retail_price", "product_cost",
                    "gross_margin", "margin_pct", "is_recyclable", "is_low_fat"]
        for c in expected:
            assert c in cols, f"dim_product missing column '{c}'"

    def test_dim_customer_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.dim_customer").columns
        expected = ["customer_key", "customer_id", "first_name", "last_name",
                    "full_name", "customer_city", "customer_country",
                    "gender", "yearly_income", "education", "occupation"]
        for c in expected:
            assert c in cols, f"dim_customer missing column '{c}'"

    def test_dim_store_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.dim_store").columns
        expected = ["store_key", "store_id", "store_name", "store_city",
                    "store_country", "region_id", "sales_district",
                    "sales_region"]
        for c in expected:
            assert c in cols, f"dim_store missing column '{c}'"

    # ── Fact Schema Checks ────────────────────────────────────

    def test_fact_sales_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.fact_sales").columns
        expected = ["date_key", "product_key", "customer_key", "store_key",
                    "quantity", "unit_price", "unit_cost",
                    "revenue", "total_cost", "gross_profit", "margin_pct"]
        for c in expected:
            assert c in cols, f"fact_sales missing column '{c}'"

    def test_fact_returns_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.fact_returns").columns
        expected = ["date_key", "product_key", "store_key",
                    "return_quantity", "unit_price",
                    "return_revenue", "return_cost"]
        for c in expected:
            assert c in cols, f"fact_returns missing column '{c}'"

    # ── Aggregation Schema Checks ─────────────────────────────

    def test_agg_monthly_revenue_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.agg_monthly_revenue").columns
        expected = ["year", "quarter", "month_number", "year_month",
                    "total_revenue", "total_cost", "total_gross_profit",
                    "avg_margin_pct", "total_units_sold", "unique_customers"]
        for c in expected:
            assert c in cols

    def test_agg_store_performance_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.agg_store_performance").columns
        expected = ["store_key", "store_name", "store_country",
                    "sales_region", "year", "total_revenue"]
        for c in expected:
            assert c in cols

    def test_agg_product_performance_schema(self, spark):
        cols = spark.table(f"{CATALOG}.gold.agg_product_performance").columns
        expected = ["product_key", "product_brand", "product_name",
                    "total_revenue", "total_units_sold",
                    "total_units_returned", "return_rate_pct"]
        for c in expected:
            assert c in cols


# ═══════════════════════════════════════════════════════════════
# 4. AUDIT LAYER
# ═══════════════════════════════════════════════════════════════
class TestAuditLayer:
    """Verify audit infrastructure."""

    def test_audit_table_exists(self, spark):
        assert spark.catalog.tableExists(f"{CATALOG}.audit.audit_logs")

    def test_audit_table_not_empty(self, spark):
        count = spark.table(f"{CATALOG}.audit.audit_logs").count()
        assert count > 0

    def test_audit_table_schema(self, spark):
        cols = spark.table(f"{CATALOG}.audit.audit_logs").columns
        for c in ["timestamp", "pipeline_name", "step", "status",
                   "record_count", "error_message"]:
            assert c in cols

    def test_audit_has_bronze_entries(self, spark):
        df = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {CATALOG}.audit.audit_logs
            WHERE pipeline_name LIKE '%Bronze%'
        """)
        assert df.collect()[0]["cnt"] > 0, "No Bronze pipeline audit entries found"
