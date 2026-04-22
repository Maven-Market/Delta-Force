import dlt
from pyspark.sql.functions import col, current_timestamp

STORAGE = "abfss://maven-data@sgmavenmarketteam1.dfs.core.windows.net/raw_data/batch_csv"

@dlt.table(name="transactions", comment="Raw transactions from CSV - 539K+ rows",
           table_properties={"quality": "bronze", "pipelines.autoOptimize.managed": "true"})
@dlt.expect_or_drop("valid_product_id",  "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect("positive_quantity",         "quantity > 0")
def transactions():
    return (spark.read.format("csv").option("header","true").option("inferSchema","true")
            .load(f"{STORAGE}/transactions/")
            .withColumn("_ingested_at", current_timestamp()))
