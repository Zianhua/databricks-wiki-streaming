"""Sanity check: row count, Kafka duplicates, and spread across partitions."""
from pyspark.sql import functions as F

from spark_session import get_spark

spark = get_spark("wiki-check")
df = spark.read.format("delta").load("/data/bronze")

total = df.count()
distinct = df.select("topic", "partition", "offset").distinct().count()
print(f"rows={total} distinct_offsets={distinct} duplicates={total - distinct}")
df.groupBy("partition").agg(F.count("*").alias("rows"),
                            F.max("offset").alias("max_offset")).orderBy("partition").show()
