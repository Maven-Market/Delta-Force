import dlt
from pyspark.sql.functions import col, current_timestamp

# Snapshot from existing bronze MongoDB tables
# In production, replace with direct MongoDB connector reads

@dlt.table(name="products_raw", comment="Products from MongoDB (snapshot)",
           table_properties={"quality": "bronze"})
@dlt.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
@dlt.expect("valid_name",              "product_name IS NOT NULL")
def products_raw():
    return (spark.table("maven_market_catalog.bronze.products_raw")
            .withColumn("_snapshot_at", current_timestamp()))

@dlt.table(name="customers_raw", comment="Customers from MongoDB (snapshot)",
           table_properties={"quality": "bronze"})
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect("valid_name",               "first_name IS NOT NULL")
def customers_raw():
    return (spark.table("maven_market_catalog.bronze.customers_raw")
            .withColumn("_snapshot_at", current_timestamp()))
