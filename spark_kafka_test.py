#!/usr/bin/env python3
"""
Simple Spark Kafka Test

This script tests basic Kafka connectivity with Spark Structured Streaming
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# Create Spark session
spark = SparkSession.builder \
    .appName("KafkaTest") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

print("Spark session created")

# Read from Kafka
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "retail_transactions") \
    .option("startingOffsets", "earliest") \
    .load()

print("Kafka DataFrame created")

# Parse JSON
schema_df = df.select(from_json(col("value").cast("string"), """
    transaction_id STRING,
    user_id INTEGER,
    product_name STRING,
    total_amount DOUBLE,
    timestamp STRING
""").alias("data")).select("data.*")

print("Schema applied")

# Simple aggregation
agg_df = schema_df.groupBy("product_name").agg(
    sum("total_amount").alias("total_sales"),
    count("*").alias("transaction_count")
)

print("Aggregation defined")

# Output to console
query = agg_df \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

print("Query started, waiting for data...")
query.awaitTermination(30)  # Run for 30 seconds

print("Test completed")
spark.stop()
