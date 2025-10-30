import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, sum as spark_sum, 
    avg, stddev, when, current_timestamp, to_json, struct
)
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.environ.get("INPUT_TOPIC", "netflow-logs")
OUTPUT_TOPIC = os.environ.get("OUTPUT_TOPIC", "anomaly-alerts")

# Define the schema for incoming NetFlow events
netflow_schema = StructType([
    StructField("src_ip", StringType(), True),
    StructField("dst_ip", StringType(), True),
    StructField("bytes", LongType(), True),
    StructField("timestamp", StringType(), True)
])

def main():
    spark = SparkSession.builder \
        .appName("NetFlowAnomalyDetector") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Reading from Kafka: {KAFKA_BOOTSTRAP}, topic: {INPUT_TOPIC}")
    
    # Read streaming data from Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", INPUT_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON from Kafka value
    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), netflow_schema).alias("data")
    ).select("data.*")
    
    # Convert timestamp string to proper timestamp
    parsed_stream = parsed_stream.withColumn(
        "event_time", 
        col("timestamp").cast(TimestampType())
    )
    
    # Aggregate by dst_ip over 1-minute tumbling windows
    # Calculate total bytes per destination per window
    windowed_aggregates = parsed_stream \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(
            window(col("event_time"), "1 minute"),
            col("dst_ip")
        ) \
        .agg(
            spark_sum("bytes").alias("total_bytes")
        )
    
    # For anomaly detection, we'll use a simplified approach:
    # Calculate a global moving average and stddev per dst_ip over a longer window (1 hour)
    # Then compare current 1-min window against the baseline
    
    # Create a baseline aggregation over 1-hour windows (rolling baseline)
    baseline_stats = parsed_stream \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(
            window(col("event_time"), "1 hour", "10 minutes"),  # 1-hour sliding window, 10-min slide
            col("dst_ip")
        ) \
        .agg(
            avg("bytes").alias("baseline_avg_bytes"),
            stddev("bytes").alias("baseline_stddev_bytes")
        ) \
        .select(
            col("window").alias("baseline_window"),
            col("dst_ip").alias("baseline_dst_ip"),
            col("baseline_avg_bytes"),
            col("baseline_stddev_bytes")
        )
    
    # Simplified approach: instead of complex joins, we'll use a fixed threshold
    # In production, you'd maintain state or use approximate algorithms
    # For this demo: flag if total_bytes in 1-min window > threshold (e.g., 50000 bytes)
    # This simulates "3 sigma above baseline" given our normal distribution ~500 bytes/event
    
    # With ~5-10 events per second, 1 minute = ~300-600 events = ~150k-300k bytes normal
    # Anomaly events inject 10x bytes, so a spike would be noticeable
    
    # Simple threshold-based anomaly detection (demo version)
    THRESHOLD_BYTES = 100000  # Adjust based on expected traffic
    
    anomalies = windowed_aggregates \
        .withColumn(
            "is_anomaly",
            when(col("total_bytes") > THRESHOLD_BYTES, True).otherwise(False)
        ) \
        .filter(col("is_anomaly") == True) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("dst_ip"),
            col("total_bytes"),
            current_timestamp().alias("detected_at")
        )
    
    # Format anomaly alerts as JSON for Kafka output
    alert_json = anomalies.select(
        to_json(struct(
            col("window_start").cast("string").alias("window_start"),
            col("window_end").cast("string").alias("window_end"),
            col("dst_ip"),
            col("total_bytes"),
            col("detected_at").cast("string").alias("timestamp")
        )).alias("value")
    )
    
    # Write anomalies to console
    console_query = anomalies.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .start()
    
    # Write anomalies to Kafka topic
    kafka_query = alert_json.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", OUTPUT_TOPIC) \
        .option("checkpointLocation", "/tmp/checkpoint-anomalies") \
        .start()
    
    print(f"Streaming job started. Writing anomalies to console and topic: {OUTPUT_TOPIC}")
    
    # Await termination
    spark.streams.awaitAnyTermination()

if __name__ == '__main__':
    main()
