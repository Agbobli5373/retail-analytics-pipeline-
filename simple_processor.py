#!/usr/bin/env python3
"""
Simple Real-Time Processor

A basic real-time processor that consumes Kafka messages and stores them in PostgreSQL
"""

import json
import time
from datetime import datetime
from confluent_kafka import Consumer
import psycopg2
from psycopg2.extras import execute_values

class SimpleRealTimeProcessor:
    def __init__(self):
        # Database configuration - use localhost when running outside Docker
        self.db_params = {
            "host": "localhost",
            "port": 5432,
            "database": "retail_analytics",
            "user": "retail_user",
            "password": "retail_password"
        }

        # Kafka configuration - use localhost when running outside Docker
        self.kafka_conf = {
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'realtime-processor',
            'auto.offset.reset': 'earliest'
        }

        self.consumer = Consumer(self.kafka_conf)
        self.init_database()

    def init_database(self):
        """Initialize PostgreSQL tables"""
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

            # Create product analytics table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS product_analytics (
                    product_name VARCHAR(100) PRIMARY KEY,
                    total_sales DECIMAL(10,2) DEFAULT 0,
                    transaction_count INTEGER DEFAULT 0,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            conn.commit()
            cursor.close()
            conn.close()
            print("Database tables initialized successfully")

        except Exception as e:
            print(f"Failed to initialize database: {e}")

    def process_message(self, message_data):
        """Process a single transaction message"""
        print(f"Processing message: {message_data['transaction_id']}")
        try:
            conn = psycopg2.connect(**self.db_params)
            cursor = conn.cursor()
            print("Database connection established")

            # Insert raw transaction
            cursor.execute("""
                INSERT INTO raw_transactions
                (transaction_id, user_id, user_name, user_email, user_location,
                 product_id, product_name, product_category, unit_price, quantity,
                 total_amount, timestamp, payment_method)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO NOTHING
            """, (
                message_data['transaction_id'],
                message_data['user_id'],
                message_data['user_name'],
                message_data['user_email'],
                message_data['user_location'],
                message_data['product_id'],
                message_data['product_name'],
                message_data['product_category'],
                message_data['unit_price'],
                message_data['quantity'],
                message_data['total_amount'],
                message_data['timestamp'],
                message_data['payment_method']
            ))
            print("Raw transaction inserted")

            # Update product analytics
            cursor.execute("""
                INSERT INTO product_analytics (product_name, total_sales, transaction_count, last_updated)
                VALUES (%s, %s, 1, CURRENT_TIMESTAMP)
                ON CONFLICT (product_name) DO UPDATE SET
                    total_sales = product_analytics.total_sales + EXCLUDED.total_sales,
                    transaction_count = product_analytics.transaction_count + 1,
                    last_updated = CURRENT_TIMESTAMP
            """, (message_data['product_name'], message_data['total_amount']))
            print("Product analytics updated")

            conn.commit()
            cursor.close()
            conn.close()

            print(f"Successfully processed transaction: {message_data['transaction_id']} - ${message_data['total_amount']}")

        except Exception as e:
            print(f"Failed to process message: {e}")
            import traceback
            traceback.print_exc()

    def run(self, duration_seconds=30):
        """Main processing loop"""
        self.consumer.subscribe(['retail_transactions'])
        print("Real-time processor started. Waiting for messages...")
        print(f"Connected to Kafka: {self.kafka_conf['bootstrap.servers']}")
        print(f"Subscribed to topic: retail_transactions")
        print(f"Will run for {duration_seconds} seconds")

        message_count = 0
        start_time = time.time()

        try:
            while time.time() - start_time < duration_seconds:
                msg = self.consumer.poll(1.0)

                if msg is None:
                    # Print status every 5 seconds
                    if int(time.time() - start_time) % 5 == 0 and message_count == 0:
                        elapsed = int(time.time() - start_time)
                        print(f"Still waiting for messages... ({elapsed}s elapsed, {duration_seconds - elapsed}s remaining)")
                    continue
                if msg.error():
                    print(f"Consumer error: {msg.error()}")
                    continue

                message_count += 1
                try:
                    data = json.loads(msg.value().decode('utf-8'))
                    print(f"Received message {message_count}: {data['transaction_id']}")
                    self.process_message(data)
                except json.JSONDecodeError as e:
                    print(f"Failed to parse message: {e}")

            print(f"Processor completed after {duration_seconds} seconds. Processed {message_count} messages.")

        except KeyboardInterrupt:
            print("Processor stopped by user")
        finally:
            self.consumer.close()

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description='Simple Real-Time Processor')
    parser.add_argument('--duration', type=int, default=30,
                       help='Duration in seconds to run the processor (default: 30)')

    args = parser.parse_args()

    processor = SimpleRealTimeProcessor()
    processor.run(duration_seconds=args.duration)
