# Retail Transaction Data Simulator

This script generates realistic retail transaction data and streams it to Kafka for real-time processing.

## Features

- **Realistic Data**: Uses Faker library to generate authentic customer and product data
- **Configurable Rate**: Control transactions per second
- **Rich Transactions**: Includes user details, product info, pricing, and payment methods
- **Kafka Integration**: Seamlessly sends data to Kafka topics

## Usage

### Basic Usage

```bash
# Generate 5 transactions per second for 30 seconds
python data_simulator.py

# Custom rate and duration
python data_simulator.py --rate 10 --duration 60

# Custom Kafka topic
python data_simulator.py --topic my_transactions
```

### Command Line Options

- `--rate`: Transactions per second (default: 5)
- `--duration`: Duration in seconds (default: 30)
- `--topic`: Kafka topic name (default: retail_transactions)
- `--kafka-servers`: Kafka bootstrap servers (default: localhost:9092)

## Sample Transaction Structure

```json
{
  "transaction_id": "TXN_1757152881143335_5147",
  "user_id": 456,
  "user_name": "John Doe",
  "user_email": "john.doe@email.com",
  "user_location": "New York",
  "product_id": 5,
  "product_name": "Coffee Maker",
  "product_category": "Appliances",
  "unit_price": 89.99,
  "quantity": 2,
  "total_amount": 179.98,
  "timestamp": "2025-09-06T10:01:21.143000",
  "payment_method": "credit_card"
}
```

## Product Categories

- Electronics (Headphones, Speakers, Smart Watches, Laptops)
- Appliances (Coffee Makers, Blenders)
- Clothing (T-Shirts, Jeans, Sneakers, Jackets)
- Sports (Yoga Mats, Dumbbells, Basketballs)
- Books (Cookbooks, Novels)

## Testing

To verify data is being sent to Kafka:

```bash
# Run simulator
python data_simulator.py --rate 2 --duration 10

# In another terminal, consume messages
python -c "
from confluent_kafka import Consumer
# ... consumer code ...
"
```
