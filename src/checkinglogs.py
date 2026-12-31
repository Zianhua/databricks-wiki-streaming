from spark_session import get_spark

spark = get_spark("history")

h = spark.sql("DESCRIBE HISTORY delta.`/data/play2`")
h.select(
    "version",
    "timestamp",
    "operationMetrics.numAddedFiles",
    "operationMetrics.numOutputRows"
).show(10, truncate=False)