# ================================
# KAFKA → DATABRICKS BRONZE INGESTION (ORDERS)
# ================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import sys

# =====================
# LOAD CONFIG & LOGGER
# =====================

sys.path.append("/Workspace/Maven-market/maven-market/src")
from utils.config_loader import load_config
from utils.logger import DatabricksLogger

# Initialize Spark & Logger
spark = SparkSession.builder.getOrCreate()
logger = DatabricksLogger(
    app_name="Bronze_Orders_Kafka",
    audit_table="maven_market_catalog.audit.audit_logs"
)

config_path = "/Workspace/Maven-market/maven-market/config/dev/dev_config.yaml"
config = load_config(config_path)

# =====================
# READ CONFIG VALUES (Aligned with YAML)
# =====================

BOOTSTRAP_SERVER = config["kafka"]["bootstrap_server"]
TOPIC            = config["kafka"]["order_topic"]
# Updated to pull from 'order_kafka' key in checkpoints section of YAML
CHECKPOINT_PATH  = config["checkpoints"]["order_kafka"]
OUTPUT_PATH      = config["paths"]["order_output"]

CATALOG       = config["catalog"]
BRONZE_SCHEMA = config["schemas"]["bronze"]

# =====================
# READ SECRETS (Using YAML key names)
# =====================

scope = config["secrets"]["scope"]
key_name = config["secrets"]["kafka_key_name"]
secret_name = config["secrets"]["kafka_secret_name"]

API_KEY = dbutils.secrets.get(scope=scope, key=key_name)
API_SECRET = dbutils.secrets.get(scope=scope, key=secret_name)

def start_orders_ingestion():
    step_name = "Orders_Kafka_Ingestion"
    
    try:
        # 1. Log the attempt to start the stream
        logger.log_to_delta(step_name, "STREAM_STARTING")
        print(f"Starting Orders Kafka ingestion for topic: {TOPIC}...")

        # =====================
        # READ FROM KAFKA
        # =====================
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

        # =====================
        # PARSE DATA
        # =====================
        df_string = df_kafka.selectExpr("CAST(value AS STRING)")

        schema = StructType([
            StructField("event_time", StringType()),
            StructField("order_id", IntegerType()),
            StructField("product_id", IntegerType()),
            StructField("store_id", IntegerType()),
            StructField("customer_id", IntegerType()),
            StructField("quantity", IntegerType())
        ])

        df_parsed = (
            df_string
            .select(from_json(col("value"), schema).alias("data"))
            .select("data.*")
        )

        # ======================
        # WRITE TO TABLE (Unity Catalog)
        # ======================
        query = (
            df_parsed.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", CHECKPOINT_PATH)
            .trigger(processingTime="5 seconds")
            .toTable(f"{CATALOG}.{BRONZE_SCHEMA}.orders_kafka")
        )

        # 2. Log that the stream initialization was successful
        logger.log_to_delta(step_name, "STREAM_RUNNING")
        print(f"Stream is running. Writing to {CATALOG}.{BRONZE_SCHEMA}.orders_kafka")
        
        # Keep stream running
        query.awaitTermination()

    except Exception as e:
        # 3. Log any connection or runtime failures
        logger.log_to_delta(step_name, "STREAM_FAILED", error_message=str(e))
        print(f"Critical Error in Orders Kafka Stream: {str(e)}")
        raise e

if __name__ == "__main__":
    start_orders_ingestion()