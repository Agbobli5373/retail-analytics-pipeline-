#!/usr/bin/env python3
"""
Retail Transaction Data Simulator

This script generates realistic retail transaction data and sends it to Kafka.
It simulates real-time transaction events for the retail analytics pipeline.

Usage:
    python data_simulator.py --rate 10 --duration 60

Arguments:
    --rate: Events per second (default: 5)
    --duration: Duration in seconds (default: 30)
    --topic: Kafka topic name (default: retail_transactions)
"""

import json
import time
import random
import argparse
import logging
from datetime import datetime
from confluent_kafka import Producer
from faker import Faker

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class RetailTransactionSimulator:
    def __init__(self, kafka_bootstrap_servers='localhost:9092', topic='retail_transactions'):
        """Initialize the transaction simulator"""
        self.kafka_config = {
            'bootstrap.servers': kafka_bootstrap_servers,
            'client.id': 'retail-simulator'
        }
        self.topic = topic
        self.producer = Producer(self.kafka_config)
        self.faker = Faker()

        # Product catalog with realistic retail items
        self.products = [
            {'id': 1, 'name': 'Wireless Headphones', 'category': 'Electronics', 'base_price': 199.99},
            {'id': 2, 'name': 'Bluetooth Speaker', 'category': 'Electronics', 'base_price': 79.99},
            {'id': 3, 'name': 'Smart Watch', 'category': 'Electronics', 'base_price': 299.99},
            {'id': 4, 'name': 'Laptop Computer', 'category': 'Electronics', 'base_price': 999.99},
            {'id': 5, 'name': 'Coffee Maker', 'category': 'Appliances', 'base_price': 89.99},
            {'id': 6, 'name': 'Blender', 'category': 'Appliances', 'base_price': 149.99},
            {'id': 7, 'name': 'T-Shirt', 'category': 'Clothing', 'base_price': 24.99},
            {'id': 8, 'name': 'Jeans', 'category': 'Clothing', 'base_price': 59.99},
            {'id': 9, 'name': 'Sneakers', 'category': 'Clothing', 'base_price': 89.99},
            {'id': 10, 'name': 'Winter Jacket', 'category': 'Clothing', 'base_price': 129.99},
            {'id': 11, 'name': 'Yoga Mat', 'category': 'Sports', 'base_price': 39.99},
            {'id': 12, 'name': 'Dumbbells Set', 'category': 'Sports', 'base_price': 79.99},
            {'id': 13, 'name': 'Basketball', 'category': 'Sports', 'base_price': 29.99},
            {'id': 14, 'name': 'Cooking Book', 'category': 'Books', 'base_price': 19.99},
            {'id': 15, 'name': 'Novel', 'category': 'Books', 'base_price': 14.99}
        ]

        # User pool for consistent user behavior
        self.users = []
        for i in range(1000):  # Generate 1000 users
            self.users.append({
                'id': i + 1,
                'name': self.faker.name(),
                'email': self.faker.email(),
                'location': self.faker.city()
            })

        logger.info(f"Initialized simulator with {len(self.products)} products and {len(self.users)} users")

    def generate_transaction(self):
        """Generate a single realistic retail transaction"""
        # Select random user and product
        user = random.choice(self.users)
        product = random.choice(self.products)

        # Add some price variation (±20%)
        price_variation = random.uniform(0.8, 1.2)
        final_price = round(product['base_price'] * price_variation, 2)

        # Generate quantity (1-5 items, with 1 being most common)
        quantity = random.choices([1, 2, 3, 4, 5], weights=[0.6, 0.2, 0.1, 0.05, 0.05])[0]

        # Calculate total amount
        total_amount = round(final_price * quantity, 2)

        # Generate timestamp
        timestamp = datetime.now().isoformat()

        transaction = {
            'transaction_id': f"TXN_{int(time.time() * 1000000)}_{random.randint(1000, 9999)}",
            'user_id': user['id'],
            'user_name': user['name'],
            'user_email': user['email'],
            'user_location': user['location'],
            'product_id': product['id'],
            'product_name': product['name'],
            'product_category': product['category'],
            'unit_price': final_price,
            'quantity': quantity,
            'total_amount': total_amount,
            'timestamp': timestamp,
            'payment_method': random.choice(['credit_card', 'debit_card', 'paypal', 'cash', 'apple_pay'])
        }

        return transaction

    def delivery_report(self, err, msg):
        """Callback for Kafka message delivery reports"""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')

    def send_transaction(self, transaction):
        """Send a transaction to Kafka"""
        try:
            # Convert transaction to JSON
            message = json.dumps(transaction)

            # Send to Kafka
            self.producer.produce(
                self.topic,
                value=message,
                callback=self.delivery_report
            )

            # Flush to ensure message is sent
            self.producer.poll(0)

            logger.info(f"Sent transaction: {transaction['transaction_id']} - ${transaction['total_amount']}")

        except Exception as e:
            logger.error(f"Failed to send transaction: {e}")

    def run_simulation(self, rate_per_second=5, duration_seconds=30):
        """Run the transaction simulation"""
        logger.info(f"Starting simulation: {rate_per_second} transactions/second for {duration_seconds} seconds")

        total_transactions = 0
        start_time = time.time()
        end_time = start_time + duration_seconds

        try:
            while time.time() < end_time:
                # Generate and send transaction
                transaction = self.generate_transaction()
                self.send_transaction(transaction)
                total_transactions += 1

                # Control the rate
                time.sleep(1.0 / rate_per_second)

        except KeyboardInterrupt:
            logger.info("Simulation interrupted by user")

        finally:
            # Flush any remaining messages
            self.producer.flush()
            logger.info(f"Simulation completed. Total transactions sent: {total_transactions}")

def main():
    parser = argparse.ArgumentParser(description='Retail Transaction Data Simulator')
    parser.add_argument('--rate', type=int, default=5,
                       help='Transactions per second (default: 5)')
    parser.add_argument('--duration', type=int, default=30,
                       help='Duration in seconds (default: 30)')
    parser.add_argument('--topic', type=str, default='retail_transactions',
                       help='Kafka topic name (default: retail_transactions)')
    parser.add_argument('--kafka-servers', type=str, default='localhost:9092',
                       help='Kafka bootstrap servers (default: localhost:9092)')

    args = parser.parse_args()

    # Create and run simulator
    simulator = RetailTransactionSimulator(
        kafka_bootstrap_servers=args.kafka_servers,
        topic=args.topic
    )

    simulator.run_simulation(
        rate_per_second=args.rate,
        duration_seconds=args.duration
    )

if __name__ == "__main__":
    main()
