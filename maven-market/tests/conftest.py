# ============================================================
# conftest.py — Shared Pytest Fixtures for Maven Market Tests
# ============================================================
import pytest, sys
from pyspark.sql import SparkSession

sys.path.insert(0, "/Workspace/Maven-market/maven-market/src")

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.getOrCreate()

@pytest.fixture(scope="session")
def catalog():
    return "maven_market_catalog"

@pytest.fixture(scope="session")
def bronze_tables():
    return ["calendar","customers_raw","inventry_kafka","orders_kafka",
            "products_raw","regions","returns","stores","transactions"]

@pytest.fixture(scope="session")
def silver_tables():
    return ["calendar_cleansed","customers_scd2","inventory_cleansed",
            "orders_cleansed","products_scd2","regions_cleansed",
            "returns_cleansed","stg_customers","stg_products",
            "stores_cleansed","transactions_cleansed"]

@pytest.fixture(scope="session")
def gold_tables():
    return ["agg_monthly_revenue","agg_product_performance","agg_store_performance",
            "dim_customer","dim_date","dim_product","dim_store",
            "fact_returns","fact_sales"]

@pytest.fixture(scope="session")
def yaml_config_path():
    return "/Workspace/Maven-market/maven-market/config/dev/dev_config.yaml"

@pytest.fixture(scope="session")
def json_config_path():
    return "/Workspace/Maven-market/maven-market/config/dev/config.json"

@pytest.fixture(scope="session")
def primary_keys():
    return {
        "bronze.regions":         ["region_id"],
        "bronze.stores":          ["store_id"],
        "bronze.orders_kafka":    ["order_id"],
        "silver.regions_cleansed":      ["region_id"],
        "silver.stores_cleansed":       ["store_id"],
        "silver.orders_cleansed":       ["order_id"],
        "silver.inventory_cleansed":    ["event_id"],
        "gold.dim_date":     ["date_key"],
        "gold.dim_product":  ["product_key"],
        "gold.dim_customer": ["customer_key"],
        "gold.dim_store":    ["store_key"],
    }
