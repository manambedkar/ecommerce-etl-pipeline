import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from transforms import parse_and_validate

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092")
IN_TOPIC = os.getenv("TOPIC", "orders.raw")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "orders.dlq")
DATA = os.getenv("DATA_DIR", "/data")
WATERMARK = os.getenv("WATERMARK", "2 hours")
TRIGGER = os.getenv("TRIGGER", "10 seconds")
MAX_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000")

spark = (
    SparkSession.builder.appName("orders-streaming")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", IN_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", MAX_PER_TRIGGER)
    .option("failOnDataLoss", "false")
    .load()
)

msgs = raw.select(
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),
    "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
)

bronze_q = (
    msgs.withColumn("ingest_date", F.to_date("kafka_ts"))
    .writeStream.format("parquet")
    .option("path", f"{DATA}/bronze")
    .option("checkpointLocation", f"{DATA}/checkpoints/bronze")
    .partitionBy("ingest_date")
    .trigger(processingTime=TRIGGER)
    .outputMode("append")
    .start()
)

checked = parse_and_validate(msgs)

silver_q = (
    checked.filter(F.col("reason").isNull())
    .select("order_id", "user_id", "category", "amount", "event_time", "order_date")
    .withWatermark("event_time", WATERMARK)
    .dropDuplicatesWithinWatermark(["order_id"])
    .writeStream.format("parquet")
    .option("path", f"{DATA}/silver")
    .option("checkpointLocation", f"{DATA}/checkpoints/silver")
    .partitionBy("order_date", "category")
    .trigger(processingTime=TRIGGER)
    .outputMode("append")
    .start()
)

dlq_q = (
    checked.filter(F.col("reason").isNotNull())
    .select(
        F.col("key"),
        F.to_json(F.struct("reason", F.col("value").alias("raw"),
                           "partition", "offset")).alias("value"),
    )
    .writeStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("topic", DLQ_TOPIC)
    .option("checkpointLocation", f"{DATA}/checkpoints/dlq")
    .trigger(processingTime=TRIGGER)
    .start()
)

spark.streams.awaitAnyTermination()
