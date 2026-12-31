import json
from spark_session import get_spark
from pyspark.sql.functions import get_json_object, to_timestamp, window

spark = get_spark("gold")
silver=spark.readStream.format("delta").load("/data/silver_try")

edits = silver.filter("type='edit'")
editspm = \
edits.groupBy(
        window("event_time","1 minute"),
        "wiki"
        ).count().withColumnRenamed("count","countPerMin")

print("how many edits ya got:",edits.count())
editspm.orderBy("countPerMin", ascending = False).show(5,truncate= False)

Gold = editspm.select("window.start","wiki","countPerMin")
Gold.writeStream.format("delta")\
    .option("checkpointlocation","/data/checkpoints/gold_stream")\
    .trigger(availableNow=True) \
    .start("/data/gold_try")
Gold.awaitTermination()

print("gold rows",spark.readStream.format("delta").load("/data/gold_try").count())