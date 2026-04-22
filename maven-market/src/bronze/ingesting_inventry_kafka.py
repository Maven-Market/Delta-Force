# ================================
# KAFKA -> DATABRICKS BRONZE INGESTION (INVENTORY)
# ================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import sys
import os

# ── Dynamic Path Resolution ─────────────────────────────
try:
    _this_file = os.path.abspath(__file__)
except NameError:
    _this_file = os.path.abspath(sys.argv[0])

_src_dir = os.path.dirname(os.path.dirname(_this_file))
sys.path.append(_src_dir)
_bundle_root = os.path.dirname(_src_dir)

from utils.config_loader import load_config
from utils.logger import DatabricksLogger

# ── Initialize Spark & Logger ──────────────────────────
spark = SparkSession.builder.getOrCreate()
logger = DatabricksLogger(
    app_name="Bronze_Inventory_Kafka",
    audit_table="maven_market_catalog.audit.audit_logs"
)

# ── Load Config (env-aware) ────────────────────────────
_env = os.environ.get("BUNDLE_TARGET", "dev")
config_path = os.path.join(_bundle_root, "config", _env, f"{_env}_config.yaml")
if not os.path.exists(config_path):
    config_path = os.path.join(_bundle_root, "config", "dev", "dev_config.yaml")

config = load_config(config_path)

# ── Read Config Values ────────────────────────────────
BOOTSTRAP_SERVER = config["kafka"]["bootstrap_server"]
TOPIC            = config["kafka"]["inventry_topic"]
CHECKPOINT_PATH  = config["checkpoints"]["inventry_kafka"]
OUTPUT_PATH      = config["paths"]["inventry_output"]

CATALOG       = config["catalog"]
BRONZE_SCHEMA = config["schemas"]["bronze"]

# ── Read Secrets ──────────────────────────────────────
scope = config["secrets"]["scope"]
key_name = config["secrets"]["kafka_key_name"]
secret_name = config["secrets"]["kafka_secret_name"]

API_KEY = dbutils.secrets.get(scope=scope, key=key_name)
API_SECRET = dbutils.secrets.get(scope=scope, key=secret_name)


def start_ingestion():
    step_name = "Inventory_Kafka_Ingestion"

    try:
        logger.log_to_delta(step_name, "STREAM_STARTING")
        print(f"Starting Inventory Kafka ingestion for topic: {TOPIC}...")

        # ── Read Kafka ──
        df_kafka = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVER)
            .option("subscribe", TOPIC)
            .option("kafka.security.protocol", "SASL_SSL")
            .option("kafka.sasl.mechanism", "PLAIN")
            .option(
                "kafka.sasl.jaas.config",
                f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{API_KEY}" password="{API_SECRET}";'
            )
            .option("startingOffsets", "earliest")
            .load()
        )

        # ── Parse Data ──
        df_string = df_kafka.selectExpr("CAST(value AS STRING)")

        schema = StructType([
            StructField("event_id", IntegerType()),
            StructField("event_time", StringType()),
            StructField("product_id", IntegerType()),
            StructField("store_id", IntegerType()),
            StructField("stock_level", IntegerType()),
            StructField("event_type", StringType())
        ])

        df_parsed = (
            df_string
            .select(from_json(col("value"), schema).alias("data"))
            .select("data.*")
        )

        # ── Write to Delta (availableNow for batch) ──
        query = (
            df_parsed.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", CHECKPOINT_PATH)
            .trigger(availableNow=True)
            .toTable(f"{CATALOG}.{BRONZE_SCHEMA}.inventry_kafka")
        )

        query.awaitTermination()
        logger.log_to_delta(step_name, "SUCCESS")
        print(f"Inventory Kafka ingestion complete -> {CATALOG}.{BRONZE_SCHEMA}.inventry_kafka")

    except Exception as e:
        logger.log_to_delta(step_name, "FAILED", error_message=str(e))
        print(f"Error in Inventory Kafka Stream: {str(e)}")
        raise e


if __name__ == "__main__":
    start_ingestion()
