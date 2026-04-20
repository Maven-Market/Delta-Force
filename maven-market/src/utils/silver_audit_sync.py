import sys
from pyspark.sql import SparkSession

# Ensure we can find the logger
sys.path.append("/Workspace/Maven-market/maven-market/src")
from utils.logger import DatabricksLogger

spark = SparkSession.builder.getOrCreate()
logger = DatabricksLogger("Silver_Finalizer", "maven_market_catalog.audit.audit_logs")

def sync_silver_metrics():
    # You can pick a key table to represent the Silver health
    try:
        orders_count = spark.table("maven_market_catalog.silver.orders_cleansed").count()
        customers_count = spark.table("maven_market_catalog.silver.customers_scd2").count()
        
        # Log a summary record
        logger.log_to_delta(
            step="Silver_Layer_Sync", 
            status="SUCCESS", 
            record_count=orders_count + customers_count
        )
        print("Silver metrics synced to audit log.")
    except Exception as e:
        logger.log_to_delta("Silver_Layer_Sync", "FAILED", error_message=str(e))
        raise e

if __name__ == "__main__":
    sync_silver_metrics()