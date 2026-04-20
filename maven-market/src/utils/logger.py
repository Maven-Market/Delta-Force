import logging
import datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType

class DatabricksLogger:
    def __init__(self, app_name, audit_table="maven_market_catalog.audit.audit_logs"):
        self.spark = SparkSession.builder.getOrCreate()
        self.app_name = app_name
        self.audit_table = audit_table
        
        # Standard Python Logger Setup
        self.logger = logging.getLogger(app_name)
        self.logger.setLevel(logging.INFO)
        
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)

    def log_to_delta(self, step, status, record_count=0, error_message=None):
        """
        Saves pipeline metrics and state to a Delta table.
        """
        log_schema = StructType([
            StructField("timestamp", TimestampType(), True),
            StructField("pipeline_name", StringType(), True),
            StructField("step", StringType(), True),
            StructField("status", StringType(), True),
            StructField("record_count", LongType(), True),
            StructField("error_message", StringType(), True)
        ])

        log_data = [(
            datetime.datetime.now(),
            self.app_name,
            step,
            status,
            record_count,
            error_message
        )]

        log_df = self.spark.createDataFrame(log_data, schema=log_schema)
        
        # Append to the Delta table
        log_df.write.format("delta").mode("append").saveAsTable(self.audit_table)
        
        # Also print to console
        log_msg = f"Step: {step} | Status: {status} | Count: {record_count}"
        if error_message:
            self.logger.error(f"{log_msg} | Error: {error_message}")
        else:
            self.logger.info(log_msg)