from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import sys

# Load config
sys.path.append("/Workspace/Maven-market/maven-market/src")
from utils.config_loader import load_config

spark = SparkSession.builder.getOrCreate()

config_path = "/Workspace/Maven-market/maven-market/config/dev/dev_config.yaml"
config = load_config(config_path)

# ======================
# READ CONFIG
# ======================

BOOTSTRAP_SERVER = config["kafka"]["bootstrap_server"]
TOPIC = config["kafka"]["inventry_topic"]

CHECKPOINT_PATH = config["paths"]["inventry_checkpoint"]
OUTPUT_PATH = config["paths"]["inventry_output"]

# ======================
# READ SECRETS
# ======================

scope = config["secrets"]["scope"]

API_KEY = dbutils.secrets.get(scope=scope, key=config["secrets"]["api_key"])
API_SECRET = dbutils.secrets.get(scope=scope, key=config["secrets"]["api_secret"])

print("Starting Inventry Kafka ingestion...")

# ======================
# READ KAFKA
# ======================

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

# ======================
# PARSE DATA
# ======================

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

# ======================
# WRITE TO ADLS
# ======================

query = (
    df_parsed.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="5 seconds")
    .start(OUTPUT_PATH)
)

query.awaitTermination()