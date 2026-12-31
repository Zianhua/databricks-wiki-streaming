from spark_session import get_spark
spark = get_spark("play")

df = spark \
  .readStream \
  .format("kafka") \
  .option("kafka.bootstrap.servers", "kafka:19092") \
  .option("subscribe", "wiki.recentchange") \
  .option("maxOffsetsPerTrigger", 200000) \
  .load()

msgs = df.selectExpr(
    "CAST(key AS STRING)", 
    "CAST(value AS STRING)",
    "topic",
    "partition",
    "offset",
    "timestamp",)

query=(msgs.writeStream.format("delta")
.option("checkpointlocation", "/data/checkpoints/play2")
.trigger(processingTime="30 seconds") 
.start("/data/play2"))
query.awaitTermination()