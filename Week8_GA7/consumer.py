"""
Spark Structured Streaming Consumer - GA7
- Reads from Kafka topic 'txn-topic' every 5 seconds (trigger)
- Prints count of rows seen in each 10-second window to console
- Breaks down count per producer (P1 / P2) so both ingestions are visible
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, sum as _sum, when
from pyspark.sql.types import StructType, StringType

KAFKA_BROKER = "10.128.0.4:9092"
TOPIC        = "txn-topic"
CHECKPOINT   = "gs://project-ec06bca7-66dc-48c8-8cb-ga7-stream/checkpoints/consumer-run1"

schema = (StructType()
          .add("txn_id", StringType())
          .add("user_id", StringType())
          .add("amount", StringType())
          .add("city", StringType())
          .add("category", StringType())
          .add("txn_time", StringType())
          .add("producer_id", StringType())
          .add("sent_at", StringType()))

spark = (SparkSession.builder
         .appName("GA7-KafkaSparkStreamingConsumer")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BROKER)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "latest")
       .load())

parsed = (raw
          .select(col("timestamp").alias("event_time"),
                  from_json(col("value").cast("string"), schema).alias("d"))
          .select("event_time", "d.*"))

# 10-second tumbling window; count rows + per-producer breakdown
agg = (parsed
       .withWatermark("event_time", "20 seconds")
       .groupBy(window(col("event_time"), "10 seconds").alias("w"))
       .agg(count("*").alias("rows_in_last_10s"),
            _sum(when(col("producer_id") == "P1", 1).otherwise(0)).alias("from_P1"),
            _sum(when(col("producer_id") == "P2", 1).otherwise(0)).alias("from_P2"))
       .select(col("w.start").alias("window_start"),
               col("w.end").alias("window_end"),
               "rows_in_last_10s", "from_P1", "from_P2")
       .orderBy("window_start"))

query = (agg.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", "false")
         .option("numRows", 50)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
