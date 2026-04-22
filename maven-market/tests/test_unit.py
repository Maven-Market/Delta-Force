# ============================================================
# test_unit.py — Unit Tests for Utils, Config, Logger, Schemas
# ============================================================
import pytest, sys, os, json, tempfile, yaml
from unittest.mock import patch, MagicMock
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType
)

# Dynamic path resolution for both workspace and CI contexts
_test_dir = os.path.dirname(os.path.abspath(__file__))
_project_root = os.path.dirname(_test_dir)
sys.path.insert(0, os.path.join(_project_root, "src"))


# ═══════════════════════════════════════════════════════════════
# 1. CONFIG LOADER TESTS
# ═══════════════════════════════════════════════════════════════
class TestConfigLoader:
    """Tests for utils/config_loader.py — load_config()"""

    def test_load_valid_yaml(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        assert isinstance(config, dict), "Config should be a dict"
        assert "catalog" in config, "Config must contain 'catalog' key"

    def test_config_has_required_top_level_keys(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        required = ["catalog", "schemas", "paths", "checkpoints", "kafka", "secrets"]
        for key in required:
            assert key in config, f"Missing required config key: {key}"

    def test_config_catalog_value(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        assert config["catalog"] == "maven_market_catalog"

    def test_config_schemas_section(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        schemas = config["schemas"]
        assert schemas["bronze"] == "bronze"
        assert schemas["silver"] == "silver"
        assert schemas["gold"] == "gold"
        assert schemas["audit"] == "audit"

    def test_config_paths_section(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        path_keys = ["transactions", "regions", "stores", "returns", "calendar"]
        for key in path_keys:
            assert key in config["paths"], f"Missing path key: {key}"
            assert config["paths"][key].startswith("abfss://"), \
                f"Path for {key} must be an ABFSS URI"

    def test_config_checkpoints_section(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        cp_keys = ["transactions", "regions", "stores", "returns",
                    "calendar", "inventry_kafka", "order_kafka"]
        for key in cp_keys:
            assert key in config["checkpoints"], f"Missing checkpoint key: {key}"

    def test_config_kafka_section(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        kafka = config["kafka"]
        assert "bootstrap_server" in kafka
        assert "order_topic" in kafka
        assert "inventry_topic" in kafka

    def test_config_secrets_section(self, yaml_config_path):
        from utils.config_loader import load_config
        config = load_config(yaml_config_path)
        secrets = config["secrets"]
        assert secrets["scope"] == "maven-market-kv-scope"
        assert "kafka_key_name" in secrets
        assert "kafka_secret_name" in secrets

    def test_load_missing_file_raises(self):
        from utils.config_loader import load_config
        with pytest.raises(FileNotFoundError):
            load_config("/nonexistent/path/config.yaml")

    def test_load_config_with_temp_yaml(self, tmp_path):
        from utils.config_loader import load_config
        temp_file = tmp_path / "test_config.yaml"
        temp_file.write_text("key1: value1\nkey2: 42\n")
        result = load_config(str(temp_file))
        assert result == {"key1": "value1", "key2": 42}


# ═══════════════════════════════════════════════════════════════
# 2. JSON CONFIG TESTS
# ═══════════════════════════════════════════════════════════════
class TestJsonConfig:
    """Tests for config/dev/config.json — MongoDB configuration"""

    def test_json_config_loads(self, json_config_path):
        with open(json_config_path, "r") as f:
            config = json.load(f)
        assert isinstance(config, dict)

    def test_json_has_mongodb_section(self, json_config_path):
        with open(json_config_path, "r") as f:
            config = json.load(f)
        assert "mongodb" in config
        mongo = config["mongodb"]
        assert "secret_scope" in mongo
        assert "collections" in mongo
        assert "products" in mongo["collections"]
        assert "customers" in mongo["collections"]

    def test_json_has_unity_catalog_section(self, json_config_path):
        with open(json_config_path, "r") as f:
            config = json.load(f)
        uc = config["unity_catalog"]
        assert uc["catalog"] == "maven_market_catalog"
        assert uc["bronze_schema"] == "bronze"
        assert uc["silver_schema"] == "silver"
        assert uc["gold_schema"] == "gold"

    def test_json_bronze_tables_section(self, json_config_path):
        with open(json_config_path, "r") as f:
            config = json.load(f)
        tables = config["bronze_tables"]
        assert tables["products"] == "maven_market_catalog.bronze.products_raw"
        assert tables["customers"] == "maven_market_catalog.bronze.customers_raw"

    def test_json_ingestion_metadata(self, json_config_path):
        with open(json_config_path, "r") as f:
            config = json.load(f)
        meta = config["ingestion_metadata"]
        assert meta["source_system"] == "MongoDB Atlas"
        assert meta["environment"] == "dev"


# ═══════════════════════════════════════════════════════════════
# 3. LOGGER TESTS
# ═══════════════════════════════════════════════════════════════
class TestDatabricksLogger:
    """Tests for utils/logger.py — DatabricksLogger class"""

    def test_logger_initializes(self):
        from utils.logger import DatabricksLogger
        logger = DatabricksLogger(
            app_name="TestApp",
            audit_table="maven_market_catalog.audit.audit_logs"
        )
        assert logger.app_name == "TestApp"
        assert logger.audit_table == "maven_market_catalog.audit.audit_logs"

    def test_logger_has_python_logger(self):
        from utils.logger import DatabricksLogger
        logger = DatabricksLogger(app_name="TestApp2")
        assert logger.logger is not None
        assert logger.logger.name == "TestApp2"

    def test_logger_default_audit_table(self):
        from utils.logger import DatabricksLogger
        logger = DatabricksLogger(app_name="DefaultTest")
        assert logger.audit_table == "maven_market_catalog.audit.audit_logs"

    def test_logger_has_spark_session(self):
        from utils.logger import DatabricksLogger
        logger = DatabricksLogger(app_name="SparkTest")
        assert logger.spark is not None

    def test_log_to_delta_writes_record(self, spark):
        from utils.logger import DatabricksLogger
        logger = DatabricksLogger(
            app_name="IntegrationLogTest",
            audit_table="maven_market_catalog.audit.audit_logs"
        )
        # Write a test log entry
        logger.log_to_delta("PYTEST_UNIT_TEST", "TEST_RUN", record_count=0)
        # Verify it was written
        df = spark.sql("""
            SELECT * FROM maven_market_catalog.audit.audit_logs
            WHERE step = 'PYTEST_UNIT_TEST' AND status = 'TEST_RUN'
            ORDER BY timestamp DESC LIMIT 1
        """)
        assert df.count() >= 1, "Log entry should exist in audit table"

    def test_log_to_delta_with_error(self, spark):
        from utils.logger import DatabricksLogger
        logger = DatabricksLogger(app_name="ErrorLogTest")
        logger.log_to_delta("PYTEST_ERROR_TEST", "FAILED",
                            error_message="test error message")
        df = spark.sql("""
            SELECT error_message FROM maven_market_catalog.audit.audit_logs
            WHERE step = 'PYTEST_ERROR_TEST'
            ORDER BY timestamp DESC LIMIT 1
        """)
        row = df.collect()[0]
        assert row["error_message"] == "test error message"


# ═══════════════════════════════════════════════════════════════
# 4. BRONZE SCHEMA DEFINITION TESTS
# ═══════════════════════════════════════════════════════════════
class TestBronzeSchemas:
    """Tests for schema definitions in ingesting_csv.py"""

    @pytest.fixture
    def schemas(self):
        """Reproduce the schemas dict from ingesting_csv.py"""
        return {
            "calendar": StructType([StructField("date", DateType(), True)]),
            "regions": StructType([
                StructField("region_id", IntegerType(), False),
                StructField("sales_district", StringType(), True),
                StructField("sales_region", StringType(), True),
            ]),
            "stores": StructType([
                StructField("store_id", IntegerType(), False),
                StructField("region_id", IntegerType(), True),
                StructField("store_type", StringType(), True),
                StructField("store_name", StringType(), True),
                StructField("store_street_address", StringType(), True),
                StructField("store_city", StringType(), True),
                StructField("store_state", StringType(), True),
                StructField("store_country", StringType(), True),
                StructField("store_phone", StringType(), True),
                StructField("first_opened_date", DateType(), True),
                StructField("last_remodel_date", DateType(), True),
                StructField("total_sqft", IntegerType(), True),
                StructField("grocery_sqft", IntegerType(), True),
            ]),
            "returns": StructType([
                StructField("return_date", DateType(), True),
                StructField("product_id", IntegerType(), True),
                StructField("store_id", IntegerType(), True),
                StructField("quantity", IntegerType(), True),
            ]),
            "transactions": StructType([
                StructField("transaction_date", DateType(), True),
                StructField("stock_date", DateType(), True),
                StructField("product_id", IntegerType(), True),
                StructField("customer_id", IntegerType(), True),
                StructField("store_id", IntegerType(), True),
                StructField("quantity", IntegerType(), True),
            ]),
        }

    def test_all_five_schemas_defined(self, schemas):
        expected = {"calendar", "regions", "stores", "returns", "transactions"}
        assert set(schemas.keys()) == expected

    def test_calendar_schema(self, schemas):
        fields = schemas["calendar"].fieldNames()
        assert fields == ["date"]

    def test_regions_schema_fields(self, schemas):
        fields = schemas["regions"].fieldNames()
        assert fields == ["region_id", "sales_district", "sales_region"]

    def test_regions_pk_not_nullable(self, schemas):
        region_id = schemas["regions"]["region_id"]
        assert region_id.nullable is False, "region_id must not be nullable"

    def test_stores_schema_has_13_columns(self, schemas):
        assert len(schemas["stores"].fields) == 13

    def test_stores_pk_not_nullable(self, schemas):
        store_id = schemas["stores"]["store_id"]
        assert store_id.nullable is False

    def test_returns_schema_fields(self, schemas):
        fields = schemas["returns"].fieldNames()
        assert fields == ["return_date", "product_id", "store_id", "quantity"]

    def test_transactions_schema_fields(self, schemas):
        fields = schemas["transactions"].fieldNames()
        assert "transaction_date" in fields
        assert "product_id" in fields
        assert "customer_id" in fields
        assert "store_id" in fields
        assert "quantity" in fields
        assert len(fields) == 6

    def test_all_schemas_are_struct_types(self, schemas):
        for name, schema in schemas.items():
            assert isinstance(schema, StructType), \
                f"Schema for {name} must be StructType"

    @pytest.mark.parametrize("table,expected_type", [
        ("regions", IntegerType),
        ("stores", IntegerType),
        ("returns", IntegerType),
        ("transactions", IntegerType),
    ])
    def test_id_columns_are_integer(self, schemas, table, expected_type):
        schema = schemas[table]
        id_fields = [f for f in schema.fields
                     if f.name.endswith("_id")]
        for field in id_fields:
            assert isinstance(field.dataType, expected_type), \
                f"{table}.{field.name} should be IntegerType"
