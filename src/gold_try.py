import json
from spark_session import get_spark
from pyspark.sql.functions import get_json_object, to_timestamp, window

spark = get_spark("gold")
silver=spark.read.format("delta").load("/data/silver_try")

silver.show(5)

edits = silver.filter("type='edit'")
editspm = \
edits.groupBy(
        window("event_time","1 minute"),
        "wiki"
        ).count().withColumnRenamed("count","countPerMin")

print("how many edits ya got:",edits.count())
editspm.orderBy("countPerMin", ascending = False).show(5,truncate= False)

Gold = editspm.select("window.start","wiki","countPerMin")
Gold.write.format("delta")\
    .mode("overwrite") \
    .save("/data/gold_try")

print("gold rows",spark.read.format("delta").load("/data/gold_try").count())