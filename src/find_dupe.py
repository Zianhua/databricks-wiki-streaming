from spark_session import get_spark
from pyspark.sql.functions import get_json_object

spark = get_spark("find")
# The first version read /data/silver_try_stream, a silver table without dedup.
# No script writes that table anymore, so this parses bronze instead.
bronze = spark.read.format("delta").load("/data/play2")

raw = bronze.select(
    get_json_object("value", "$.meta.id").alias("event_id"),
    get_json_object("value", "$.wiki").alias("wiki"),
    get_json_object("value", "$.title").alias("title"),
    get_json_object("value", "$.meta.dt").alias("event_time"),
    get_json_object("value", "$.type").alias("type"),
    get_json_object("value", "$.bot").cast("boolean").alias("bot"),
    get_json_object("value", "$.id").alias("outer_key"))

dupes = raw.groupBy("event_id").count().filter("count > 1")
dupes.show(truncate=False)

raw.join(dupes, "event_id").show(truncate=False)
