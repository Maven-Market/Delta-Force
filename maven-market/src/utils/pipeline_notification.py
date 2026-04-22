import dlt
from pyspark.sql.functions import current_timestamp, lit


@dlt.table(
    name="pipeline_run_log",
    comment="Audit log — records each pipeline run completion",
    table_properties={
        "quality": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
    }
)
def pipeline_run_log():
    return (
        spark.createDataFrame(  # noqa: F821
            [("Maven Market E2E", "DONE")],
            schema=["pipeline", "status"]
        )
        .withColumn("ts", current_timestamp())
    )
