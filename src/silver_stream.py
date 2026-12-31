import json
from spark_session import get_spark
from pyspark.sql.functions import get_json_object, to_timestamp

spark = get_spark("silver")
bronze = spark.readStream.format("delta").option("maxFilesPerTrigger",100).load("/data/play2")

one = bronze.select(get_json_object("value", "$.wiki").alias("wiki"),
    get_json_object("value", "$.title").alias("title"),
    get_json_object("value", "$.meta.id").alias("event_id"),
    get_json_object("value", "$.meta.dt").alias("event_time"),
    get_json_object("value", "$.type").alias("type"),
    get_json_object("value", "$.bot").cast("boolean").alias("bot"),
    get_json_object("value", "$.id").alias("outer_key"))

typed = one.withColumn("event_time",to_timestamp("event_time"))

cleaned = typed.withWatermark("event_time","10 minutes") \
    .dropDuplicatesWithinWatermark(["event_id"])

query=cleaned.writeStream.format("delta") \
    .option("checkpointlocation", "/data/checkpoints/silver_deduped") \
    .trigger(availableNow=True) \
    .start("/data/silver_dedupe")
query.awaitTermination()

print("silver deduped:",spark.read.format("delta").load("/data/silver_dedupe").count())