from spark_session import get_spark
from pyspark.sql.functions import window

spark = get_spark("late")

def send(*times):
    rows = [("2027-01-01 " + t,) for t in times]
    spark.createDataFrame(rows, ["t"]) \
        .selectExpr("CAST(t AS TIMESTAMP) AS event_time") \
        .write.format("delta").mode("append").save("/data/late_src")

def run_stream():
    query = spark.readStream.format("delta").load("/data/late_src") \
        .withWatermark("event_time", "10 minutes") \
        .groupBy(window("event_time", "1 minute")).count() \
        .select("window.start", "count") \
        .writeStream.format("delta").outputMode("append") \
        .option("checkpointLocation", "/data/checkpoints/late_out") \
        .trigger(availableNow=True).start("/data/late_out")
    query.awaitTermination()

send("10:00:00", "10:20:00")
run_stream()
send("10:05:00", "10:15:00")   # both show up late
run_stream()
send("10:40:00")
run_stream()

spark.read.format("delta").load("/data/late_out").orderBy("start").show()