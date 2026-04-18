# ============================================================
# BRONZE LAYER INGESTION: Products & Customers from MongoDB
# Drops existing raw tables and re-ingests fresh data from
# MongoDB Atlas into Unity Catalog Delta tables (bronze layer).
# ============================================================

# Drop existing bronze tables to ensure a clean overwrite
spark.sql("DROP TABLE IF EXISTS maven_market_catalog.bronze.products_raw")
spark.sql("DROP TABLE IF EXISTS maven_market_catalog.bronze.customers_raw")

import json
from datetime import datetime

# ── Configuration ────────────────────────────────────────────
# Load pipeline config (paths, collection names, table names)
# from a JSON file stored in the Databricks workspace.
config_path = f"/Workspace/Maven-market/maven-market/config/dev/config.json"
with open(config_path, "r") as f:
    config = json.load(f)

# ── Secrets ──────────────────────────────────────────────────
# Retrieve the Databricks secret scope name from config,
# then pull sensitive MongoDB credentials from Azure Key Vault
# (never hardcoded — fetched securely at runtime).
SECRET_SCOPE = config["mongodb"]["secret_scope"]

MONGO_URI = dbutils.secrets.get(
                scope = SECRET_SCOPE,
                key   = config["mongodb"]["secret_key_uri"]
            ).strip()

MONGO_DB = dbutils.secrets.get(
                scope = SECRET_SCOPE,
                key   = config["mongodb"]["secret_key_db"]
            ).strip()

# ── Pipeline Variables ────────────────────────────────────────
# Collection names and target Delta table identifiers
# are all driven by config to keep the notebook environment-agnostic.
PRODUCTS_COL    = config["mongodb"]["collections"]["products"]
CUSTOMERS_COL   = config["mongodb"]["collections"]["customers"]
CATALOG         = config["unity_catalog"]["catalog"]
PRODUCTS_TABLE  = config["bronze_tables"]["products"]
CUSTOMERS_TABLE = config["bronze_tables"]["customers"]
SOURCE          = config["ingestion_metadata"]["source_system"]

# Confirm config loaded successfully (URI is intentionally hidden)
print(f"Config loaded securely from Key Vault")
print(f"   Database  : {MONGO_DB}")
print(f"   Products  → {PRODUCTS_TABLE}")
print(f"   Customers → {CUSTOMERS_TABLE}")
print(f"   URI       : [REDACTED]")

import pymongo
import pandas as pd
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime

# ── Helper Function ───────────────────────────────────────────
def read_mongo_collection(uri, database, collection):
    """
    Connect to MongoDB Atlas, read all documents from the given
    collection, and return a Spark DataFrame.

    Steps:
      1. Open a PyMongo client connection.
      2. Fetch all documents via find().
      3. Convert the BSON ObjectId (_id) to a plain string
         so Spark can serialize it.
      4. Convert the list of dicts → Pandas DataFrame → Spark DataFrame.

    Args:
        uri        (str): MongoDB connection string.
        database   (str): Target database name.
        collection (str): Target collection name.

    Returns:
        pyspark.sql.DataFrame: All documents as a Spark DataFrame.
    """
    client = pymongo.MongoClient(uri)
    db     = client[database]
    col    = db[collection]

    # Fetch all documents into memory as a list of dicts
    docs = list(col.find())
    client.close()  # Release the connection immediately after fetching

    # Rename _id → _mongo_id and cast to string;
    # Spark cannot natively serialize PyMongo's ObjectId type.
    for doc in docs:
        doc["_mongo_id"] = str(doc.pop("_id"))

    # Bridge via Pandas: list of dicts → Pandas DF → Spark DF
    pdf = pd.DataFrame(docs)
    return spark.createDataFrame(pdf)

print("Helper function ready")

# ── Products Ingestion ────────────────────────────────────────
# Read the products collection from MongoDB and write it to the
# bronze Delta table, appending lineage metadata columns.
try:
    print("⏳ Ingesting Products from MongoDB Atlas...")

    products_df = read_mongo_collection(MONGO_URI, MONGO_DB, PRODUCTS_COL)

    # Attach ingestion metadata for lineage tracking:
    #   _ingested_at       – timestamp when the record landed in bronze
    #   _source_system     – system of origin (e.g. "mongodb_atlas")
    #   _source_collection – specific collection this row came from
    products_df = (
        products_df
        .withColumn("_ingested_at",       current_timestamp())
        .withColumn("_source_system",     lit(SOURCE))
        .withColumn("_source_collection", lit(PRODUCTS_COL))
    )

    row_count = products_df.count()

    # Overwrite the bronze table; mergeSchema handles any new fields
    # added upstream without requiring a manual schema migration.
    products_df.write.format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(PRODUCTS_TABLE)

    print(f"Products ingested: {row_count} rows → {PRODUCTS_TABLE}")

except Exception as e:
    print(f"Products ingestion FAILED: {e}")
    raise  # Re-raise so the Databricks job marks the run as failed

# ── Customers Ingestion ───────────────────────────────────────
# Same pattern as products: read → enrich with metadata → write.
try:
    print("⏳ Ingesting Customers from MongoDB Atlas...")

    customers_df = read_mongo_collection(MONGO_URI, MONGO_DB, CUSTOMERS_COL)

    # Attach the same lineage metadata columns for consistency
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

    print(f"Customers ingested: {row_count} rows → {CUSTOMERS_TABLE}")

except Exception as e:
    print(f"Customers ingestion FAILED: {e}")
    raise

# ── Bronze Layer Verification ─────────────────────────────────
# Quick sanity check: preview the first 3 rows of each table
# and confirm total row counts match expectations.
print("=" * 55)
print("📊 BRONZE LAYER VERIFICATION")
print("=" * 55)

print(f"\n🔹 Products ({PRODUCTS_TABLE}):")
spark.table(PRODUCTS_TABLE).show(3, truncate=False)
print(f"   Total rows: {spark.table(PRODUCTS_TABLE).count()}")

print(f"\n🔹 Customers ({CUSTOMERS_TABLE}):")
spark.table(CUSTOMERS_TABLE).show(3, truncate=False)
print(f"   Total rows: {spark.table(CUSTOMERS_TABLE).count()}")

# ── Row Count Assertions ──────────────────────────────────────
# Final explicit count check — useful for alerting or automated
# data quality gates in the Databricks job run output.
products_count  = spark.table("maven_market_catalog.bronze.products_raw").count()
customers_count = spark.table("maven_market_catalog.bronze.customers_raw").count()

print(f"products_raw  : {products_count} rows  (expected: 1,560)")
print(f"customers_raw : {customers_count} rows")