from spark_session import get_spark
from pyspark.sql import functions as F

spark = get_spark("check")
bronze = spark.read.format("delta").load("/data/play2")

# Check 1: duplicates
dupes = bronze.groupBy("partition", "offset").count()
dupes = dupes.filter("count > 1")
dupes.show()

# Check 2: missing
missing = bronze.groupBy("partition").agg(
    (F.max("offset") - F.min("offset") + 1
     - F.count_distinct("offset")).alias("missing")
)
missing.show()