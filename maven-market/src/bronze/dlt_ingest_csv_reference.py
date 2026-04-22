import dlt
from pyspark.sql.functions import col, current_timestamp

STORAGE = "abfss://maven-data@sgmavenmarketteam1.dfs.core.windows.net/raw_data/batch_csv"

@dlt.table(name="stores", comment="Store dimension from CSV",
           table_properties={"quality": "bronze"})
@dlt.expect_or_drop("valid_store_id", "store_id IS NOT NULL")
def stores():
    return (spark.read.format("csv").option("header","true").option("inferSchema","true")
            .load(f"{STORAGE}/stores/")
            .withColumn("_ingested_at", current_timestamp()))

@dlt.table(name="regions", comment="Region dimension from CSV",
           table_properties={"quality": "bronze"})
@dlt.expect_or_fail("valid_region_id", "region_id IS NOT NULL")
def regions():
    return (spark.read.format("csv").option("header","true").option("inferSchema","true")
            .load(f"{STORAGE}/regions/")
            .withColumn("_ingested_at", current_timestamp()))

@dlt.table(name="calendar", comment="Calendar dimension from CSV",
           table_properties={"quality": "bronze"})
@dlt.expect_or_fail("valid_date", "date IS NOT NULL")
def calendar():
    return (spark.read.format("csv").option("header","true").option("inferSchema","true")
            .load(f"{STORAGE}/calendar/")
            .withColumn("_ingested_at", current_timestamp()))

@dlt.table(name="returns", comment="Product returns from CSV",
           table_properties={"quality": "bronze"})
@dlt.expect_or_drop("valid_return_date", "return_date IS NOT NULL")
def returns():
    return (spark.read.format("csv").option("header","true").option("inferSchema","true")
            .load(f"{STORAGE}/returns/")
            .withColumn("_ingested_at", current_timestamp()))
