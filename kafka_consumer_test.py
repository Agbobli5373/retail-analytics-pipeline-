#!/usr/bin/env python3
"""
Simple Kafka Consumer Test

Tests if we can consume messages from the retail_transactions topic
"""

from confluent_kafka import Consumer, KafkaError
import json
import time

def test_kafka_consumer():
    # Consumer configuration
    conf = {
        'bootstrap.servers': 'kafka:29092',  # Use internal Docker network
        'group.id': 'test-consumer-group',
        'auto.offset.reset': 'earliest'
    }

    consumer = Consumer(conf)
    consumer.subscribe(['retail_transactions'])

    print("Starting Kafka consumer test...")
    print("Waiting for messages...")

    messages_received = 0
    start_time = time.time()

    try:
        while time.time() - start_time < 30:  # Run for 30 seconds
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"Consumer error: {msg.error()}")
                    break

            # Parse and print message
            try:
                data = json.loads(msg.value().decode('utf-8'))
                messages_received += 1
                print(f"Received message {messages_received}: {data}")
            except json.JSONDecodeError as e:
                print(f"Failed to parse message: {e}")

        print(f"\nTest completed. Received {messages_received} messages in 30 seconds.")

    except KeyboardInterrupt:
        print("\nTest interrupted by user")

    finally:
        consumer.close()

if __name__ == "__main__":
    test_kafka_consumer()
