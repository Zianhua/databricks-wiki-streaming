import json
from spark_session import get_spark
from pyspark.sql.functions import get_json_object, to_timestamp

spark = get_spark("silver")
bronze = spark.read.format("delta").load("/data/play2")

one = bronze.select(get_json_object("value", "$.wiki").alias("wiki"),
    get_json_object("value", "$.title").alias("title"),
    get_json_object("value", "$.meta.id").alias("event_id"),
    get_json_object("value", "$.meta.dt").alias("event_time"),
    get_json_object("value", "$.type").alias("type"),
    get_json_object("value", "$.bot").cast("boolean").alias("bot"),
    get_json_object("value", "$.id").alias("outer_key"))

typed = one.withColumn("event_time",to_timestamp("event_time"))
typed.show(5)
typed.printSchema()

print("rows:", typed.count())
print("unique meta.id:", typed.select("event_id").distinct().count())

clean = typed.dropDuplicates(["event_id"])
print("deduped count:",clean.count())

#write out and then check
clean.write.format("delta") \
    .mode("overwrite") \
    .save("/data/silver_try")

silver=spark.read.format("delta").load("/data/silver_try")
print("silver rows:",silver.count())



#raw = bronze.select("value").first()["value"]
#print(json.dumps(json.loads(raw), indent=2, ensure_ascii=False))