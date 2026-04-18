# ======================================
# Imports
# ======================================
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, LongType
import sys

# Add src path
sys.path.append("/Workspace/Maven-market/maven-market/src")
from utils.config_loader import load_config

# ======================================
# Initialize Spark
# ======================================
spark = SparkSession.builder \
    .appName("MavenMarket_Bronze_Ingestion") \
    .getOrCreate()

# ======================================
# Load Config
# ======================================
config_path = "/Workspace/Maven-market/maven-market/config/dev/dev_config.yaml"
config = load_config(config_path)

catalog = config["catalog"]
bronze_schema = config["schemas"]["bronze"]
paths = config["paths"]

# ======================================
# Define Schemas (Industry Standard)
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
# Create Schema
# ======================================
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{bronze_schema}")

# ======================================
# Batch Ingestion Function
# ======================================
def ingest_table(table_name, source_path):
    print(f"Ingesting {table_name}")
    
    # Retrieve the predefined schema
    schema = schemas.get(table_name)
    
    if schema is None:
        raise ValueError(f"No schema defined for table: {table_name}")

    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .schema(schema)               # Explicit Schema
        .option("dateFormat", "M/d/yyyy") # Handle CSV date format
        .load(source_path)
    )

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"{catalog}.{bronze_schema}.{table_name}")

    print(f"Done: {table_name}")

# ======================================
# Run All Tables
# ======================================
# Note: Paths should point to the directories containing the CSV files
ingest_table("transactions", paths["transactions"])
ingest_table("regions", paths["regions"])
ingest_table("stores", paths["stores"])
ingest_table("returns", paths["returns"])
ingest_table("calendar", paths["calendar"])

print("ALL DATA INGESTED INTO BRONZE WITH EXPLICIT SCHEMAS")