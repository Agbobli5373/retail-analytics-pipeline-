#!/usr/bin/env python3
"""
Spark Structured Streaming Retail Analytics Processor

This script consumes retail transaction data from Kafka using Spark Structured Streaming,
performs real-time aggregations, and stores results in PostgreSQL.

Features:
- Real-time transaction processing from Kafka using Structured Streaming
- Windowed aggregations (sales per product, total revenue, user spending)
- Raw data storage in PostgreSQL
- Aggregated data storage in PostgreSQL
- Error handling and logging
"""

import json
import logging
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import psycopg2
from psycopg2.extras import execute_values

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class RetailAnalyticsProcessor:
    def __init__(self):
        """Initialize the Spark Structured Streaming processor"""
        self.spark = None
        self.db_params = {
            "host": "postgres",
            "port": 5432,
            "database": "retail_analytics",
            "user": "retail_user",
            "password": "retail_password"
        }

        # Initialize database tables
        self.init_database()

    def init_database(self):
        """Initialize PostgreSQL tables for raw and aggregated data"""
        try:
            conn = psycopg2.connect(**self.db_params)
            cursor = conn.cursor()

            # Create raw transactions table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS raw_transactions (
                    transaction_id VARCHAR(50) PRIMARY KEY,
                    user_id INTEGER,
                    user_name VARCHAR(100),
                    user_email VARCHAR(100),
                    user_location VARCHAR(100),
                    product_id INTEGER,
                    product_name VARCHAR(100),
                    product_category VARCHAR(50),
                    unit_price DECIMAL(10,2),
                    quantity INTEGER,
                    total_amount DECIMAL(10,2),
                    timestamp TIMESTAMP,
                    payment_method VARCHAR(20),
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # Create product sales aggregation table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS product_sales (
                    product_id INTEGER,
                    product_name VARCHAR(100),
                    product_category VARCHAR(50),
                    total_sales DECIMAL(10,2),
                    total_quantity INTEGER,
                    transaction_count INTEGER,
                    window_start TIMESTAMP,
                    window_end TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (product_id, window_start, window_end)
                )
            """)

            # Create user spending aggregation table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS user_spending (
                    user_id INTEGER,
                    user_name VARCHAR(100),
                    total_spent DECIMAL(10,2),
                    transaction_count INTEGER,
                    avg_transaction_value DECIMAL(10,2),
                    window_start TIMESTAMP,
                    window_end TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id, window_start, window_end)
                )
            """)

            # Create revenue summary table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS revenue_summary (
                    total_revenue DECIMAL(10,2),
                    total_transactions INTEGER,
                    avg_transaction_value DECIMAL(10,2),
                    window_start TIMESTAMP,
                    window_end TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (window_start, window_end)
                )
            """)

            conn.commit()
            cursor.close()
            conn.close()

            logger.info("Database tables initialized successfully")

        except Exception as e:
            logger.error(f"Failed to initialize database: {e}")
            raise

    def store_raw_transaction(self, transaction):
        """Store a raw transaction in PostgreSQL"""
        try:
            conn = psycopg2.connect(**self.db_params)
            cursor = conn.cursor()

            cursor.execute("""
                INSERT INTO raw_transactions (
                    transaction_id, user_id, user_name, user_email, user_location,
                    product_id, product_name, product_category, unit_price, quantity,
                    total_amount, timestamp, payment_method
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO NOTHING
            """, (
                transaction['transaction_id'],
                transaction['user_id'],
                transaction['user_name'],
                transaction['user_email'],
                transaction['user_location'],
                transaction['product_id'],
                transaction['product_name'],
                transaction['product_category'],
                transaction['unit_price'],
                transaction['quantity'],
                transaction['total_amount'],
                transaction['timestamp'],
                transaction['payment_method']
            ))

            conn.commit()
            cursor.close()
            conn.close()

        except Exception as e:
            logger.error(f"Failed to store raw transaction: {e}")

    def process_batch(self, batch_df, batch_id):
        """Process a batch of transactions from Spark Structured Streaming"""
        try:
            # Convert to Pandas for easier processing
            transactions = batch_df.toPandas()

            if transactions.empty:
                return

            logger.info(f"Processing batch {batch_id} with {len(transactions)} transactions")

            # Store raw transactions
            for _, transaction in transactions.iterrows():
                self.store_raw_transaction(transaction.to_dict())

            # Perform aggregations
            self.perform_aggregations(transactions, batch_id)

        except Exception as e:
            logger.error(f"Failed to process batch {batch_id}: {e}")

    def perform_aggregations(self, transactions_df, batch_id):
        """Perform real-time aggregations on transactions"""
        try:
            # Product aggregations
            product_agg = transactions_df.groupby(['product_id', 'product_name', 'product_category']).agg({
                'total_amount': 'sum',
                'quantity': 'sum',
                'transaction_id': 'count'
            }).reset_index()

            # User aggregations
            user_agg = transactions_df.groupby(['user_id', 'user_name']).agg({
                'total_amount': ['sum', 'count', 'mean']
            }).reset_index()
            user_agg.columns = ['user_id', 'user_name', 'total_spent', 'transaction_count', 'avg_transaction_value']

            # Overall revenue
            total_revenue = transactions_df['total_amount'].sum()
            total_transactions = len(transactions_df)
            avg_transaction_value = total_revenue / total_transactions if total_transactions > 0 else 0

            # Get current window
            window_start = datetime.now().replace(second=0, microsecond=0)
            window_end = window_start

            # Store aggregations
            self.store_product_aggregations(product_agg, window_start, window_end)
            self.store_user_aggregations(user_agg, window_start, window_end)
            self.store_revenue_summary(total_revenue, total_transactions, avg_transaction_value, window_start, window_end)

        except Exception as e:
            logger.error(f"Failed to perform aggregations for batch {batch_id}: {e}")

    def store_product_aggregations(self, product_agg_df, window_start, window_end):
        """Store product sales aggregations in PostgreSQL"""
        try:
            conn = psycopg2.connect(**self.db_params)
            cursor = conn.cursor()

            # Prepare data for bulk insert
            data = []
            for _, row in product_agg_df.iterrows():
                data.append((
                    int(row['product_id']),
                    str(row['product_name']),
                    str(row['product_category']),
                    float(row['total_amount']),
                    int(row['quantity']),
                    int(row['transaction_id']),
                    window_start,
                    window_end
                ))

            if data:
                execute_values(cursor, """
                    INSERT INTO product_sales (
                        product_id, product_name, product_category, total_sales,
                        total_quantity, transaction_count, window_start, window_end
                    ) VALUES %s
                    ON CONFLICT (product_id, window_start, window_end)
                    DO UPDATE SET
                        total_sales = EXCLUDED.total_sales,
                        total_quantity = EXCLUDED.total_quantity,
                        transaction_count = EXCLUDED.transaction_count,
                        updated_at = CURRENT_TIMESTAMP
                """, data)

            conn.commit()
            cursor.close()
            conn.close()

            logger.info(f"Stored {len(data)} product aggregations for window {window_start} to {window_end}")

        except Exception as e:
            logger.error(f"Failed to store product aggregations: {e}")

    def store_user_aggregations(self, user_agg_df, window_start, window_end):
        """Store user spending aggregations in PostgreSQL"""
        try:
            conn = psycopg2.connect(**self.db_params)
            cursor = conn.cursor()

            # Prepare data for bulk insert
            data = []
            for _, row in user_agg_df.iterrows():
                data.append((
                    int(row['user_id']),
                    str(row['user_name']),
                    float(row['total_spent']),
                    int(row['transaction_count']),
                    float(row['avg_transaction_value']),
                    window_start,
                    window_end
                ))

            if data:
                execute_values(cursor, """
                    INSERT INTO user_spending (
                        user_id, user_name, total_spent, transaction_count,
                        avg_transaction_value, window_start, window_end
                    ) VALUES %s
                    ON CONFLICT (user_id, window_start, window_end)
                    DO UPDATE SET
                        total_spent = EXCLUDED.total_spent,
                        transaction_count = EXCLUDED.transaction_count,
                        avg_transaction_value = EXCLUDED.avg_transaction_value,
                        updated_at = CURRENT_TIMESTAMP
                """, data)

            conn.commit()
            cursor.close()
            conn.close()

            logger.info(f"Stored {len(data)} user aggregations for window {window_start} to {window_end}")

        except Exception as e:
            logger.error(f"Failed to store user aggregations: {e}")

    def store_revenue_summary(self, total_revenue, total_transactions, avg_transaction_value, window_start, window_end):
        """Store revenue summary in PostgreSQL"""
        try:
            conn = psycopg2.connect(**self.db_params)
            cursor = conn.cursor()

            cursor.execute("""
                INSERT INTO revenue_summary (
                    total_revenue, total_transactions, avg_transaction_value,
                    window_start, window_end
                ) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (window_start, window_end)
                DO UPDATE SET
                    total_revenue = EXCLUDED.total_revenue,
                    total_transactions = EXCLUDED.total_transactions,
                    avg_transaction_value = EXCLUDED.avg_transaction_value,
                    updated_at = CURRENT_TIMESTAMP
            """, (total_revenue, total_transactions, avg_transaction_value, window_start, window_end))

            conn.commit()
            cursor.close()
            conn.close()

            logger.info(f"Stored revenue summary for window {window_start} to {window_end}")

        except Exception as e:
            logger.error(f"Failed to store revenue summary: {e}")

    def start_streaming(self):
        """Start the Spark Structured Streaming application"""
        try:
            # Initialize Spark
            self.spark = SparkSession.builder \
                .appName("RetailAnalyticsProcessor") \
                .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
                .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
                .getOrCreate()

            # Define schema for transaction data
            schema = StructType([
                StructField("transaction_id", StringType(), True),
                StructField("user_id", IntegerType(), True),
                StructField("user_name", StringType(), True),
                StructField("user_email", StringType(), True),
                StructField("user_location", StringType(), True),
                StructField("product_id", IntegerType(), True),
                StructField("product_name", StringType(), True),
                StructField("product_category", StringType(), True),
                StructField("unit_price", DoubleType(), True),
                StructField("quantity", IntegerType(), True),
                StructField("total_amount", DoubleType(), True),
                StructField("timestamp", StringType(), True),
                StructField("payment_method", StringType(), True)
            ])

            # Create streaming DataFrame from Kafka
            kafka_df = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", "kafka:29092") \
                .option("subscribe", "retail_transactions") \
                .option("startingOffsets", "latest") \
                .load()

            # Parse JSON data
            transactions_df = kafka_df \
                .select(from_json(col("value").cast("string"), schema).alias("data")) \
                .select("data.*")

            # Process batches
            query = transactions_df \
                .writeStream \
                .foreachBatch(self.process_batch) \
                .outputMode("append") \
                .start()

            logger.info("Starting Spark Structured Streaming...")
            query.awaitTermination()

        except Exception as e:
            logger.error(f"Failed to start streaming: {e}")
            raise

    def stop_streaming(self):
        """Stop the Spark Structured Streaming application"""
        if self.spark:
            self.spark.stop()
        logger.info("Streaming application stopped")

def main():
    """Main function to run the retail analytics processor"""
    processor = RetailAnalyticsProcessor()

    try:
        logger.info("Starting Retail Analytics Processor...")
        processor.start_streaming()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    except Exception as e:
        logger.error(f"Application error: {e}")
    finally:
        processor.stop_streaming()

if __name__ == "__main__":
    main()
