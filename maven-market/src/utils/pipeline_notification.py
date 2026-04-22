import dlt
from pyspark.sql.functions import current_timestamp


@dlt.table(name="pipeline_run_log", comment="Audit log")
def pipeline_run_log():
    return spark.createDataFrame([{"pipeline": "Maven Market E2E", "ts": str(current_timestamp()), "status": "DONE"}])  # noqa: F821
