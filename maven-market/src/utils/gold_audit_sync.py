import sys
from pyspark.sql import SparkSession
sys.path.append("/Workspace/Maven-market/maven-market/src")
from utils.logger import DatabricksLogger

spark = SparkSession.builder.getOrCreate()
logger = DatabricksLogger("Gold_Finalizer", "maven_market_catalog.audit.audit_logs")

def sync_gold_metrics():
    try:
        # Check the primary business fact table
        sales_count = spark.table("maven_market_catalog.gold.fact_sales").count()
        
        # Log the final completion of the entire Medallion journey
        logger.log_to_delta(
            step="Gold_Layer_Sync", 
            status="SUCCESS", 
            record_count=sales_count
        )
        print(f"Gold metrics synced. Total Gold Sales Records: {sales_count}")
    except Exception as e:
        logger.log_to_delta("Gold_Layer_Sync", "FAILED", error_message=str(e))
        raise e

if __name__ == "__main__":
    sync_gold_metrics()