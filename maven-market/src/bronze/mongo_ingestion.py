# ============================================================
# BRONZE LAYER INGESTION: Products & Customers from MongoDB
# ============================================================

import json
import sys
import os
from datetime import datetime
import pymongo
import pandas as pd
from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql import SparkSession

# ── Dynamic Path Resolution ───────────────────────────────────
try:
    _this_file = os.path.abspath(__file__)
except NameError:
    _this_file = os.path.abspath(sys.argv[0])

_src_dir = os.path.dirname(os.path.dirname(_this_file))
sys.path.append(_src_dir)
_bundle_root = os.path.dirname(_src_dir)

from utils.config_loader import load_config
from utils.logger import DatabricksLogger

# Initialize Spark and Logger
spark = SparkSession.builder.getOrCreate()
logger = DatabricksLogger(
    app_name="Bronze_MongoDB_Ingestion",
    audit_table="maven_market_catalog.audit.audit_logs"
)

# Load pipeline config (JSON) — env-aware
_env = os.environ.get("BUNDLE_TARGET", "dev")
config_path = os.path.join(_bundle_root, "config", _env, "config.json")
if not os.path.exists(config_path):
    config_path = os.path.join(_bundle_root, "config", "dev", "config.json")

with open(config_path, "r") as f:
    config = json.load(f)

# ── Secrets ──────────────────────────────────────────────────
SECRET_SCOPE = config["mongodb"]["secret_scope"]

MONGO_URI = dbutils.secrets.get(scope=SECRET_SCOPE, key=config["mongodb"]["secret_key_uri"]).strip()
MONGO_DB = dbutils.secrets.get(scope=SECRET_SCOPE, key=config["mongodb"]["secret_key_db"]).strip()

# ── Pipeline Variables ────────────────────────────────────────
PRODUCTS_COL    = config["mongodb"]["collections"]["products"]
CUSTOMERS_COL   = config["mongodb"]["collections"]["customers"]
CATALOG         = config["unity_catalog"]["catalog"]
PRODUCTS_TABLE  = config["bronze_tables"]["products"]
CUSTOMERS_TABLE = config["bronze_tables"]["customers"]
SOURCE          = config["ingestion_metadata"]["source_system"]


# ── Helper Function ───────────────────────────────────────────
def read_mongo_collection(uri, database, collection):
    client = pymongo.MongoClient(uri)
    db     = client[database]
    col    = db[collection]
    docs   = list(col.find())
    client.close()

    for doc in docs:
        doc["_mongo_id"] = str(doc.pop("_id"))

    pdf = pd.DataFrame(docs)
    return spark.createDataFrame(pdf)


# ── Products Ingestion ────────────────────────────────────────
step_products = "Ingest_Mongo_Products"
try:
    logger.log_to_delta(step_products, "STARTED")
    print("Ingesting Products from MongoDB Atlas...")

    products_df = read_mongo_collection(MONGO_URI, MONGO_DB, PRODUCTS_COL)

    products_df = (
        products_df
        .withColumn("_ingested_at",       current_timestamp())
        .withColumn("_source_system",     lit(SOURCE))
        .withColumn("_source_collection", lit(PRODUCTS_COL))
    )

    row_count = products_df.count()

    products_df.write.format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(PRODUCTS_TABLE)

    logger.log_to_delta(step_products, "SUCCESS", record_count=row_count)
    print(f"Products ingested: {row_count} rows -> {PRODUCTS_TABLE}")

except Exception as e:
    logger.log_to_delta(step_products, "FAILED", error_message=str(e))
    print(f"Products ingestion FAILED: {e}")
    raise

# ── Customers Ingestion ───────────────────────────────────────
step_customers = "Ingest_Mongo_Customers"
try:
    logger.log_to_delta(step_customers, "STARTED")
    print("Ingesting Customers from MongoDB Atlas...")

    customers_df = read_mongo_collection(MONGO_URI, MONGO_DB, CUSTOMERS_COL)

    customers_df = (
        customers_df
        .withColumn("_ingested_at",       current_timestamp())
        .withColumn("_source_system",     lit(SOURCE))
        .withColumn("_source_collection", lit(CUSTOMERS_COL))
    )

    row_count = customers_df.count()

    customers_df.write.format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(CUSTOMERS_TABLE)

    logger.log_to_delta(step_customers, "SUCCESS", record_count=row_count)
    print(f"Customers ingested: {row_count} rows -> {CUSTOMERS_TABLE}")

except Exception as e:
    logger.log_to_delta(step_customers, "FAILED", error_message=str(e))
    print(f"Customers ingestion FAILED: {e}")
    raise

# ── Bronze Layer Verification ─────────────────────────────────
print("=" * 55)
print("BRONZE LAYER VERIFICATION - MongoDB ingestion complete")
print("=" * 55)
