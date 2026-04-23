# =====================================
# Imports
# =====================================
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType
import sys
import os

# Add src path - dynamically resolved from this file's location
# src/bronze/ingesting_csv.py -> go up 2 levels to reach src/
# __file__ is not defined when executed via spark_python_task (exec/compile),
# so fall back to sys.argv[0] which holds the script path in that context.
try:
    _this_file = os.path.abspath(__file__)
except NameError:
    _this_file = os.path.abspath(sys.argv[0])

_src_dir = os.path.dirname(os.path.dirname(_this_file))
sys.path.append(_src_dir)

# Bundle root is one level above src/
_bundle_root = os.path.dirname(_src_dir)

from utils.config_loader import load_config
from utils.logger import DatabricksLogger

# =====================================
# Initialize Spark & Logger
# =====================================
spark = SparkSession.builder \
    .appName("MavenMarket_Bronze_AutoLoader") \
    .getOrCreate()

# Initialize Logger with your specific catalog and schema
logger = DatabricksLogger(
    app_name="Bronze_AutoLoader_Service",
    audit_table="maven_market_catalog.audit.audit_logs"
)

# =====================================
# Load Config (env-aware)
# =====================================
_env = os.environ.get("BUNDLE_TARGET", "dev")
config_path = os.path.join(_bundle_root, "config", _env, f"{_env}_config.yaml")
if not os.path.exists(config_path):
    config_path = os.path.join(_bundle_root, "config", "dev", "dev_config.yaml")

config = load_config(config_path)

catalog = config["catalog"]
bronze_schema = config["schemas"]["bronze"]
paths = config["paths"]
checkpoints = config["checkpoints"]

# =====================================
# Create Schema if not exists
# =====================================
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{bronze_schema}")

# =====================================
# Define Schemas
# =====================================
schemas = {
    "calendar": StructType([StructField("date", DateType(), True)]),
    "regions": StructType([
        StructField("region_id", IntegerType(), False),
        StructField("sales_district", StringType(), True),
        StructField("sales_region", StringType(), True)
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
        StructField("grocery_sqft", IntegerType(), True)
    ]),
    "returns": StructType([
        StructField("return_date", DateType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("store_id", IntegerType(), True),
        StructField("quantity", IntegerType(), True)
    ]),
    "transactions": StructType([
        StructField("transaction_date", DateType(), True),
        StructField("stock_date", DateType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("store_id", IntegerType(), True),
        StructField("quantity", IntegerType(), True)
    ])
}


# ======================================
# Auto Loader Function (availableNow for batch)
# ======================================
def ingest_table_autoloader(table_name):
    step_name = f"Ingest_{table_name}"

    try:
        print(f"Starting ingestion for: {table_name}")
        logger.log_to_delta(step_name, "STREAM_STARTING")

        source_path = paths[table_name]
        checkpoint_path = checkpoints[table_name]
        schema = schemas.get(table_name)

        if schema is None:
            raise ValueError(f"No schema defined for table: {table_name}")

        # Read using Auto Loader
        df = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.includeExistingFiles", "true")
            .schema(schema)
            .load(source_path)
        )

        # Write to Delta table using availableNow trigger
        # This processes all available data then terminates — required for Job tasks
        query = (
            df.writeStream
            .format("delta")
            .option("checkpointLocation", checkpoint_path)
            .option("mergeSchema", "true")
            .trigger(availableNow=True)
            .toTable(f"{catalog}.{bronze_schema}.{table_name}")
        )

        query.awaitTermination()
        logger.log_to_delta(step_name, "SUCCESS")
        print(f"Ingestion complete for: {table_name}")
        return query

    except Exception as e:
        logger.log_to_delta(step_name, "FAILED", error_message=str(e))
        print(f"Failed ingestion for {table_name}: {str(e)}")
        raise


# ======================================
# Run All Tables
# ======================================
tables = ["transactions", "regions", "stores", "returns", "calendar"]

for table in tables:
    ingest_table_autoloader(table)

print("All Bronze CSV ingestion complete.")
