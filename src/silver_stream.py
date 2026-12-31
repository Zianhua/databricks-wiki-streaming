import json
from spark_session import get_spark
from pyspark.sql.functions import get_json_object, try_to_timestamp

spark = get_spark("silver")
bronze = spark.readStream.format("delta").option("maxFilesPerTrigger",100).load("/data/play2")

one = bronze.select(
    "value",
    get_json_object("value", "$.wiki").alias("wiki"),
    get_json_object("value", "$.title").alias("title"),
    get_json_object("value", "$.meta.id").alias("event_id"),
    get_json_object("value", "$.meta.dt").alias("event_time"),
    get_json_object("value", "$.type").alias("type"),
    get_json_object("value", "$.bot").cast("boolean").alias("bot"),
    get_json_object("value", "$.id").alias("outer_key"))

typed = one.withColumn("event_time",try_to_timestamp("event_time"))

#NULL BLOCK
is_bad="event_id IS NULL or event_time IS NULL or wiki IS NULL"


good = typed.filter(f"NOT({is_bad})")
bad = typed.filter(f"({is_bad})")

cleaned = good.withWatermark("event_time","10 minutes") \
    .dropDuplicatesWithinWatermark(["event_id"])

query=cleaned.writeStream.format("delta") \
    .option("checkpointlocation", "/data/checkpoints/silver_deduped") \
    .trigger(availableNow=True) \
    .start("/data/silver_dedupe")
query.awaitTermination()

bad_query=bad.writeStream.format("delta") \
    .option("checkpointlocation", "/data/checkpoints/silver_bad") \
    .trigger(availableNow=True) \
    .start("/data/silver_bad")
bad_query.awaitTermination()

print("silver deduped:",spark.read.format("delta").load("/data/silver_dedupe").count())
print("silver bad_rows:",spark.read.format("delta").load("/data/silver_bad").count())