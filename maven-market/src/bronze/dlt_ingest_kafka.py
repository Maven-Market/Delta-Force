import dlt
from pyspark.sql.functions import col, current_timestamp

# Snapshot from existing bronze Kafka tables
# In production, replace with direct Kafka readStream

@dlt.table(name="orders_kafka", comment="Orders from Kafka topic (snapshot)",
           table_properties={"quality": "bronze"})
@dlt.expect_or_drop("valid_order",  "order_id IS NOT NULL OR product_id IS NOT NULL")
def orders_kafka():
    return (spark.table("maven_market_catalog.bronze.orders_kafka")
            .withColumn("_snapshot_at", current_timestamp()))

@dlt.table(name="inventry_kafka", comment="Inventory from Kafka topic (snapshot)",
           table_properties={"quality": "bronze"})
def inventry_kafka():
    return (spark.table("maven_market_catalog.bronze.inventry_kafka")
            .withColumn("_snapshot_at", current_timestamp()))
