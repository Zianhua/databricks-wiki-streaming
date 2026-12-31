from spark_session import get_spark
from pyspark.sql.functions import get_json_object, try_to_timestamp

spark = get_spark("split")

rows = [
    ('{"wiki": "enwiki", "meta": {"id": "aaa", "dt": "2026-12-31T04:00:00Z"}}',),
    ('this is not json',),
    ('{"wiki": "enwiki"}',),
    ('{"wiki": "enwiki", "meta": {"id": "bbb", "dt": "yesterday"}}',),
]
bronze = spark.createDataFrame(rows, ["value"])

parsed = bronze.select(
    "value",
    get_json_object("value", "$.wiki").alias("wiki"),
    get_json_object("value", "$.meta.id").alias("event_id"),
    get_json_object("value", "$.meta.dt").alias("event_time"),
)
parsed = parsed.withColumn("event_time", try_to_timestamp("event_time"))

is_bad="event_id IS NULL or event_time IS NULL or wiki IS NULL"

print("GOOD")
parsed.filter(f"NOT({is_bad})").show(truncate=False)
print("BAD")
parsed.filter(f"({is_bad})").show(truncate=False)