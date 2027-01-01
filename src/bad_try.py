from spark_session import get_spark

spark = get_spark("bad")
silver = spark.read.format("delta").load("/data/silver_dedupe")

bad = silver.filter("event_id IS NULL OR event_time IS NULL OR wiki IS NULL")
print("bad rows:", bad.count())
