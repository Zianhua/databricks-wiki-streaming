from spark_session import get_spark
from pyspark.sql.functions import window, count

spark = get_spark("gold")
silver = spark.readStream.format("delta").load("/data/silver_dedupe")

per_minute = silver.filter("type = 'edit'") \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(window("event_time", "1 minute"), "wiki") \
    .agg(count("*").alias("countPerMin"))

gold = per_minute.select("window.start", "wiki", "countPerMin")

query = gold.writeStream.format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "/data/checkpoints/gold_stream") \
    .trigger(availableNow=True) \
    .start("/data/gold_stream")
query.awaitTermination()

g = spark.read.format("delta").load("/data/gold_stream")
print("gold rows:", g.count())
g.selectExpr("max(start)").show(truncate=False)

s = spark.read.format("delta").load("/data/silver_dedupe")
s.filter("type = 'edit'").selectExpr("max(event_time)").show(truncate=False)
