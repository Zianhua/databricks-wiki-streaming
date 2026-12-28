"""Phase 3: Kafka -> bronze Delta table. Raw and append-only."""
import os

from pyspark.sql import functions as F

from spark_session import get_spark

spark = get_spark("wiki-bronze")

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
    .option("subscribe", os.environ.get("TOPIC", "wiki.recentchange"))
    .option("startingOffsets", "earliest")  # only applies when there is no checkpoint
    .option("maxOffsetsPerTrigger", 20000)
    .load()
)

bronze = events.select(
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),
    "topic",
    "partition",
    "offset",
    F.col("timestamp").alias("kafka_ts"),
    F.current_timestamp().alias("ingested_at"),
    F.to_date("timestamp").alias("ingest_date"),
)

(
    bronze.writeStream.format("delta")
    .partitionBy("ingest_date")
    .option("checkpointLocation", "/data/checkpoints/bronze")
    .trigger(processingTime="30 seconds")  # longer trigger, fewer tiny files
    .start("/data/bronze")
    .awaitTermination()
)
