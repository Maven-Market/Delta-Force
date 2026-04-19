# ======================================
# Imports
# ======================================
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType
import sys

# Add src path
sys.path.append("/Workspace/Maven-market/maven-market/src")
from utils.config_loader import load_config

# ======================================
# Initialize Spark
# ======================================
spark = SparkSession.builder \
    .appName("MavenMarket_Bronze_AutoLoader") \
    .getOrCreate()

# ======================================
# Load Config
# ======================================
config_path = "/Workspace/Maven-market/maven-market/config/dev/dev_config.yaml"
config = load_config(config_path)

catalog = config["catalog"]
bronze_schema = config["schemas"]["bronze"]

paths = config["paths"]
checkpoints = config["checkpoints"]

# ======================================
# Create Schema if not exists
# ======================================
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{bronze_schema}")

# ======================================
# Define Schemas
# ======================================
schemas = {
    "calendar": StructType([
        StructField("date", DateType(), True)
    ]),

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
# Auto Loader Function
# ======================================
def ingest_table_autoloader(table_name):

    print(f":rocket: Starting ingestion for: {table_name}")

    # Get config values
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
        .option("cloudFiles.includeExistingFiles", "false")  # IMPORTANT
        .schema(schema)
        .load(source_path)
    )

    # Write to Delta table
    query = (
        df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(processingTime="30 seconds")
        .toTable(f"{catalog}.{bronze_schema}.{table_name}")
    )

    return query

# ======================================
# Run All Tables
# ======================================
tables = ["transactions", "regions", "stores", "returns", "calendar"]

queries = []

for table in tables:
    q = ingest_table_autoloader(table)
    queries.append(q)

print(":white_check_mark: All Bronze Auto Loader streams started")

# Keep streams running
for q in queries:
    q.awaitTermination()