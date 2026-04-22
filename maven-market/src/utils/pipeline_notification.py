import dlt
from pyspark.sql.functions import current_timestamp, lit

@dlt.table(name="pipeline_run_log", comment="Audit log of pipeline completions",
           table_properties={"quality": "audit"})
def pipeline_run_log():
    return spark.createDataFrame([{
        "pipeline_name": "Maven Market E2E",
        "run_timestamp": str(current_timestamp()),
        "status": "COMPLETED",
        "bronze_tables": 9,
        "silver_tables": 11,
        "gold_tables": 9,
    }])
