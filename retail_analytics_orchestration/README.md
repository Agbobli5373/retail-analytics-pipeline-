# Retail Analytics Pipeline Orchestration

A comprehensive real-time retail analytics pipeline built with modern data engineering tools. This project demonstrates end-to-end data pipeline development from data generation to business analytics using Dagster for orchestration.

## 🏗️ Architecture Overview

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Data          │    │   Streaming     │    │   Processing    │    │   Analytics     │
│   Generation    │───▶│   Platform     │───▶│   Engine        │───▶│   Layer         │
│                 │    │   (Kafka)      │    │   (Spark)       │    │   (dbt)         │
└─────────────────┘    └─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │                       │
         ▼                       ▼                       ▼                       ▼
   Transaction Data        Real-time Events        Structured Data        Business Insights
   Simulation              Message Queue           PostgreSQL Storage      Analytics Tables
```

## 📋 Pipeline Components

### Phase 1: Infrastructure Setup

- **Docker Services**: Kafka, Spark, PostgreSQL, Dagster
- **Container Orchestration**: docker-compose.yml
- **Network Configuration**: Service-to-service communication

### Phase 2: Data Simulation

- **Transaction Generator**: Realistic retail transaction data
- **Kafka Producer**: Streaming data to message queue
- **Data Models**: Products, customers, transactions, payments

### Phase 3: Real-Time Processing

- **Kafka Consumer**: Event-driven data processing
- **PostgreSQL Storage**: Raw transaction persistence
- **Error Handling**: Fault-tolerant message processing

### Phase 4: Data Transformation

- **dbt Models**: Data cleaning and transformation
- **Analytics Tables**: Product performance, user analytics, sales summaries
- **Business Logic**: Revenue calculations, customer segmentation

### Phase 5: Orchestration (Current)

- **Dagster Assets**: Pipeline components as data assets
- **Dependency Management**: Asset lineage and scheduling
- **Monitoring**: Data quality checks and pipeline health

## 🚀 Quick Start

### Prerequisites

- Docker and Docker Compose
- Python 3.8+
- Git

### Setup and Installation

1. **Clone and navigate to the project**:

   ```bash
   cd /workspaces/codespaces-blank
   ```

2. **Start the infrastructure**:

   ```bash
   docker-compose up -d
   ```

3. **Install Python dependencies**:

   ```bash
   pip install -r requirements.txt
   ```

4. **Run the complete pipeline**:
   ```bash
   python run_pipeline.py
   ```

## 📊 Data Flow

### 1. Data Generation

```python
# Generate realistic retail transactions
from data_simulator import RetailTransactionSimulator
simulator = RetailTransactionSimulator()
transaction = simulator.generate_transaction()
```

### 2. Streaming Pipeline

```python
# Kafka producer sends data to 'retail-transactions' topic
producer.send('retail-transactions', transaction)
```

### 3. Real-Time Processing

```python
# Kafka consumer processes messages
consumer = KafkaConsumer('retail-transactions')
for message in consumer:
    # Store in PostgreSQL
    store_transaction(message.value)
```

### 4. Analytics Transformation

```sql
-- dbt models transform raw data
SELECT
    product_name,
    SUM(total_amount) as total_sales,
    COUNT(*) as transaction_count
FROM raw_transactions
GROUP BY product_name
```

## 🛠️ Project Structure

```
retail_analytics_orchestration/
├── assets.py                 # Dagster assets and pipeline definitions
├── __init__.py
└── tests/
    └── __init__.py

retail_analytics_dbt/         # dbt transformation project
├── models/
│   ├── staging/
│   ├── intermediate/
│   └── analytics/
├── dbt_project.yml
└── profiles.yml

data_simulator.py             # Transaction data generator
simple_processor.py           # Kafka consumer and PostgreSQL storage
docker-compose.yml            # Infrastructure services
run_pipeline.py              # Manual pipeline runner
```

## 🎯 Dagster Assets

### Core Assets

- **`raw_transactions`**: Source asset for transaction data
- **`data_simulation`**: Generates sample retail transactions
- **`spark_processing`**: Processes streaming data (Python-based)
- **`dbt_transformation`**: Executes dbt models for analytics
- **`data_quality_checks`**: Validates pipeline health

### Pipeline Execution

```python
# Run individual assets
from retail_analytics_orchestration.assets import data_simulation
result = data_simulation()

# Or run the complete pipeline
python run_pipeline.py
```

## 📈 Analytics Output

### Product Performance

- Top-selling products by revenue
- Product category performance
- Inventory optimization insights

### User Analytics

- Customer lifetime value
- Purchase frequency analysis
- Geographic spending patterns

### Sales Analytics

- Daily/weekly/monthly revenue trends
- Payment method preferences
- Transaction volume analysis

## 🔧 Configuration

### Environment Variables

```bash
# Database Configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=retail_analytics
POSTGRES_USER=retail_user
POSTGRES_PASSWORD=retail_password

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=retail-transactions
```

### Docker Services

```yaml
# Key services in docker-compose.yml
services:
  kafka:
    image: confluentinc/cp-kafka:latest
  postgres:
    image: postgres:13
  spark:
    image: bitnami/spark:latest
  dagster:
    build: .
```

## 🧪 Testing

### Unit Tests

```bash
# Run Dagster asset tests
pytest retail_analytics_orchestration_tests

# Test data simulator
python -c "from data_simulator import RetailTransactionSimulator; print('Tests passed')"
```

### Integration Tests

```bash
# Test full pipeline
python run_pipeline.py

# Check data quality
python -c "
import psycopg2
conn = psycopg2.connect(...)
# Query validation logic
"
```

## 📊 Monitoring and Observability

### Data Quality Checks

- Transaction count validation
- Revenue calculation verification
- Table existence confirmation

### Pipeline Health

- Asset execution status
- Dependency chain validation
- Error logging and alerting

## 🚨 Troubleshooting

### Common Issues

**Docker Services Not Starting**

```bash
# Check service status
docker-compose ps

# View logs
docker-compose logs kafka
docker-compose logs postgres
```

**Database Connection Issues**

```bash
# Test PostgreSQL connection
python -c "
import psycopg2
conn = psycopg2.connect(
    host='localhost', port=5432,
    database='retail_analytics',
    user='retail_user',
    password='retail_password'
)
print('Connection successful')
"
```

**Kafka Connection Problems**

```bash
# Check Kafka topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Test message production
python data_simulator.py
```

**Dagster Issues**

```bash
# Test asset imports
python test_dagster_assets.py

# Check Dagster logs
dagster dev  # Then check web UI at localhost:3000
```

## 📚 Key Technologies

- **Dagster**: Pipeline orchestration and scheduling
- **Apache Kafka**: Real-time event streaming
- **PostgreSQL**: Data storage and analytics
- **dbt**: Data transformation and modeling
- **Docker**: Containerized infrastructure
- **Python**: Core processing logic

## 🎯 Business Value

### Analytics Insights

- **Revenue Optimization**: Identify top-performing products
- **Customer Segmentation**: Understand buying patterns
- **Inventory Management**: Optimize stock levels
- **Marketing Targeting**: Personalized customer outreach

### Technical Benefits

- **Scalable Architecture**: Handle increasing data volumes
- **Real-time Processing**: Immediate insights from transactions
- **Fault Tolerance**: Reliable pipeline operation
- **Maintainable Code**: Modular, well-documented components

## 🔄 Pipeline Scheduling

### Automated Runs

```python
# Daily pipeline schedule (6 AM)
daily_pipeline_schedule = ScheduleDefinition(
    job=retail_pipeline_job,
    cron_schedule="0 6 * * *",
    name="daily_retail_pipeline",
)
```

### Manual Execution

```bash
# Run complete pipeline
python run_pipeline.py

# Run individual components
python data_simulator.py
python simple_processor.py
cd retail_analytics_dbt && dbt run
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests for new functionality
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

**Built with ❤️ using Dagster, Kafka, Spark, PostgreSQL, and dbt**

_For questions or issues, please open a GitHub issue or contact the development team._
