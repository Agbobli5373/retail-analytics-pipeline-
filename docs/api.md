# API Documentation

## 📋 Pipeline Components API

This document provides detailed API documentation for all components in the retail analytics pipeline.

## 🔧 Data Simulator API

### Class: `RetailDataSimulator`

Generates realistic retail transaction data for testing and development.

#### Constructor

```python
simulator = RetailDataSimulator(
    rate=5,           # Transactions per second
    duration=30,      # Duration in seconds
    kafka_servers=['localhost:9092'],
    topic='retail_transactions'
)
```

#### Methods

##### `generate_transaction() -> dict`

Generates a single transaction record.

**Returns:**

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

##### `start_streaming() -> None`

Starts the data streaming process to Kafka.

##### `stop_streaming() -> None`

Stops the data streaming process.

## ⚡ Spark Processor API

### Class: `RetailSparkProcessor`

Processes real-time transaction data from Kafka using Apache Spark.

#### Constructor

```python
processor = RetailSparkProcessor(
    kafka_bootstrap_servers='localhost:9092',
    kafka_topic='retail_transactions',
    postgres_url='jdbc:postgresql://localhost:5432/retail_analytics',
    postgres_user='retail_user',
    postgres_password='retail_password',
    checkpoint_location='/tmp/spark-checkpoints'
)
```

#### Methods

##### `process_stream() -> None`

Starts the Spark streaming job to process Kafka messages.

**Processing Logic:**

1. Reads JSON messages from Kafka
2. Parses transaction data
3. Performs real-time aggregations
4. Writes to PostgreSQL

##### `create_aggregations(df: DataFrame) -> DataFrame`

Creates real-time aggregations from transaction stream.

**Parameters:**

- `df`: Spark DataFrame with transaction data

**Returns:** DataFrame with aggregated metrics

##### `write_to_postgres(df: DataFrame, table: str) -> None`

Writes DataFrame to PostgreSQL table.

**Parameters:**

- `df`: Spark DataFrame to write
- `table`: Target table name

## 🗄️ Database Models API

### Raw Transactions Table

```sql
CREATE TABLE raw_transactions (
    transaction_id VARCHAR PRIMARY KEY,
    user_id INTEGER,
    user_name VARCHAR(255),
    user_email VARCHAR(255),
    user_location VARCHAR(255),
    product_id INTEGER,
    product_name VARCHAR(255),
    product_category VARCHAR(100),
    unit_price DECIMAL(10,2),
    quantity INTEGER,
    total_amount DECIMAL(10,2),
    timestamp TIMESTAMP,
    payment_method VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### Analytics Tables

#### Product Performance

```sql
CREATE TABLE analytics.product_performance (
    product_id INTEGER PRIMARY KEY,
    product_name VARCHAR(255),
    product_category VARCHAR(100),
    total_transactions BIGINT,
    total_units_sold BIGINT,
    total_revenue DECIMAL(15,2),
    avg_transaction_value DECIMAL(10,2),
    avg_unit_price DECIMAL(10,2),
    first_sale_date DATE,
    last_sale_date DATE,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

#### User Analytics

```sql
CREATE TABLE analytics.user_analytics (
    user_id INTEGER PRIMARY KEY,
    user_name VARCHAR(255),
    user_email VARCHAR(255),
    user_location VARCHAR(255),
    total_transactions BIGINT,
    total_spent DECIMAL(15,2),
    avg_transaction_value DECIMAL(10,2),
    first_purchase_date DATE,
    last_purchase_date DATE,
    customer_lifespan INTEGER,  -- days
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

#### Daily Sales Summary

```sql
CREATE TABLE analytics.daily_sales_summary (
    transaction_date DATE PRIMARY KEY,
    year INTEGER,
    month INTEGER,
    day INTEGER,
    daily_transactions BIGINT,
    unique_customers BIGINT,
    daily_revenue DECIMAL(15,2),
    avg_transaction_value DECIMAL(10,2),
    daily_units_sold BIGINT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## 🔄 dbt Models API

### Product Performance Model

**File:** `retail_analytics_dbt/models/product_performance.sql`

```sql
WITH product_metrics AS (
    SELECT
        product_id,
        product_name,
        product_category,
        COUNT(*) as total_transactions,
        SUM(quantity) as total_units_sold,
        SUM(total_amount) as total_revenue,
        AVG(total_amount) as avg_transaction_value,
        AVG(unit_price) as avg_unit_price,
        MIN(DATE(timestamp)) as first_sale_date,
        MAX(DATE(timestamp)) as last_sale_date
    FROM {{ ref('raw_transactions') }}
    GROUP BY product_id, product_name, product_category
)

SELECT * FROM product_metrics
ORDER BY total_revenue DESC
```

### User Analytics Model

**File:** `retail_analytics_dbt/models/user_analytics.sql`

```sql
WITH user_metrics AS (
    SELECT
        user_id,
        user_name,
        user_email,
        user_location,
        COUNT(*) as total_transactions,
        SUM(total_amount) as total_spent,
        AVG(total_amount) as avg_transaction_value,
        MIN(DATE(timestamp)) as first_purchase_date,
        MAX(DATE(timestamp)) as last_purchase_date,
        DATEDIFF(day, MIN(timestamp), MAX(timestamp)) as customer_lifespan
    FROM {{ ref('raw_transactions') }}
    GROUP BY user_id, user_name, user_email, user_location
)

SELECT * FROM user_metrics
ORDER BY total_spent DESC
```

### Daily Sales Summary Model

**File:** `retail_analytics_dbt/models/daily_sales_summary.sql`

```sql
WITH daily_metrics AS (
    SELECT
        DATE(timestamp) as transaction_date,
        EXTRACT(year FROM timestamp) as year,
        EXTRACT(month FROM timestamp) as month,
        EXTRACT(day FROM timestamp) as day,
        COUNT(*) as daily_transactions,
        COUNT(DISTINCT user_id) as unique_customers,
        SUM(total_amount) as daily_revenue,
        AVG(total_amount) as avg_transaction_value,
        SUM(quantity) as daily_units_sold
    FROM {{ ref('raw_transactions') }}
    GROUP BY DATE(timestamp)
)

SELECT * FROM daily_metrics
ORDER BY transaction_date DESC
```

## 🎯 Dagster Pipeline API

### Assets

#### `raw_transactions` Asset

```python
@asset
def raw_transactions() -> pd.DataFrame:
    """Load raw transaction data from PostgreSQL"""
    # Implementation
    pass
```

#### `product_performance` Asset

```python
@asset
def product_performance(raw_transactions: pd.DataFrame) -> pd.DataFrame:
    """Calculate product performance metrics"""
    # Implementation
    pass
```

#### `user_analytics` Asset

```python
@asset
def user_analytics(raw_transactions: pd.DataFrame) -> pd.DataFrame:
    """Calculate user analytics metrics"""
    # Implementation
    pass
```

#### `daily_sales_summary` Asset

```python
@asset
def daily_sales_summary(raw_transactions: pd.DataFrame) -> pd.DataFrame:
    """Calculate daily sales summary"""
    # Implementation
    pass
```

### Schedules

#### Daily Analytics Update

```python
@schedule(
    cron_schedule="0 2 * * *",  # Daily at 2 AM
    job_name="analytics_job"
)
def daily_analytics_update():
    """Run daily analytics pipeline"""
    pass
```

## 📊 Dashboard API

### Data Loading Functions

#### `load_analytics_data() -> dict`

Loads all analytics data from database.

**Returns:**

```python
{
    'products': pd.DataFrame,
    'users': pd.DataFrame,
    'daily_sales': pd.DataFrame,
    'raw_transactions': pd.DataFrame
}
```

#### `get_db_connection() -> psycopg2.connection`

Establishes database connection.

**Returns:** PostgreSQL connection object

### Visualization Functions

#### `create_sales_trend_plot(daily_sales: pd.DataFrame) -> matplotlib.figure.Figure`

Creates sales trend visualization.

#### `create_product_performance_plot(products: pd.DataFrame) -> matplotlib.figure.Figure`

Creates product performance visualization.

#### `create_customer_analysis_plot(users: pd.DataFrame) -> matplotlib.figure.Figure`

Creates customer analysis visualization.

## 🔧 Configuration API

### Environment Variables

| Variable                  | Description       | Default               |
| ------------------------- | ----------------- | --------------------- |
| `POSTGRES_HOST`           | PostgreSQL host   | `localhost`           |
| `POSTGRES_PORT`           | PostgreSQL port   | `5432`                |
| `POSTGRES_DB`             | Database name     | `retail_analytics`    |
| `POSTGRES_USER`           | Database user     | `retail_user`         |
| `POSTGRES_PASSWORD`       | Database password | `retail_password`     |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka servers     | `localhost:9092`      |
| `KAFKA_TOPIC`             | Kafka topic       | `retail_transactions` |
| `SPARK_MASTER`            | Spark master URL  | `local[*]`            |

### Docker Compose Configuration

```yaml
version: "3.8"
services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_DB: ${POSTGRES_DB}
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    ports:
      - "${POSTGRES_PORT}:5432"

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    environment:
      KAFKA_BOOTSTRAP_SERVERS: ${KAFKA_BOOTSTRAP_SERVERS}
    ports:
      - "9092:9092"

  spark:
    image: bitnami/spark:3.4
    environment:
      SPARK_MASTER: ${SPARK_MASTER}
    ports:
      - "4040:4040"
```

## 📈 Monitoring API

### Health Check Endpoints

#### `/health/postgres`

Checks PostgreSQL connectivity.

**Response:**

```json
{
  "status": "healthy",
  "timestamp": "2025-09-06T10:00:00Z"
}
```

#### `/health/kafka`

Checks Kafka connectivity.

**Response:**

```json
{
  "status": "healthy",
  "topics": ["retail_transactions"],
  "timestamp": "2025-09-06T10:00:00Z"
}
```

#### `/health/spark`

Checks Spark cluster status.

**Response:**

```json
{
  "status": "healthy",
  "master_url": "spark://spark-master:7077",
  "workers": 2,
  "timestamp": "2025-09-06T10:00:00Z"
}
```

### Metrics Endpoints

#### `/metrics/pipeline`

Pipeline performance metrics.

**Response:**

```json
{
  "transactions_processed": 15420,
  "processing_rate": 5.2,
  "error_rate": 0.01,
  "last_updated": "2025-09-06T10:00:00Z"
}
```

#### `/metrics/database`

Database performance metrics.

**Response:**

```json
{
  "connections_active": 5,
  "connections_idle": 10,
  "table_sizes": {
    "raw_transactions": "1.2GB",
    "product_performance": "45MB"
  }
}
```

## 🔒 Security API

### Authentication

#### JWT Token Generation

```python
def generate_token(user_id: str, role: str) -> str:
    """Generate JWT token for API access"""
    pass
```

#### Token Validation

```python
def validate_token(token: str) -> dict:
    """Validate JWT token and return claims"""
    pass
```

### Authorization

#### Role-Based Access Control

```python
@require_role('admin')
def admin_endpoint():
    """Admin-only endpoint"""
    pass

@require_role('analyst')
def analyst_endpoint():
    """Analyst-only endpoint"""
    pass
```

## 📋 Error Handling API

### Custom Exceptions

#### `PipelineError`

Base exception for pipeline errors.

```python
class PipelineError(Exception):
    """Base pipeline exception"""
    pass
```

#### `DatabaseError`

Database-related errors.

```python
class DatabaseError(PipelineError):
    """Database connection or query errors"""
    pass
```

#### `KafkaError`

Kafka-related errors.

```python
class KafkaError(PipelineError):
    """Kafka producer/consumer errors"""
    pass
```

### Error Response Format

```json
{
  "error": {
    "type": "DatabaseError",
    "message": "Connection timeout",
    "code": "DB_001",
    "timestamp": "2025-09-06T10:00:00Z",
    "trace_id": "abc-123-def"
  }
}
```

## 🔄 Data Validation API

### Schema Validation

```python
def validate_transaction_schema(data: dict) -> bool:
    """Validate transaction data against schema"""
    schema = {
        "type": "object",
        "required": ["transaction_id", "user_id", "total_amount"],
        "properties": {
            "transaction_id": {"type": "string"},
            "user_id": {"type": "integer"},
            "total_amount": {"type": "number", "minimum": 0}
        }
    }
    return validate_json(data, schema)
```

### Data Quality Checks

```python
def run_data_quality_checks(df: pd.DataFrame) -> dict:
    """Run comprehensive data quality checks"""
    return {
        "null_check": check_null_values(df),
        "duplicate_check": check_duplicates(df),
        "range_check": check_value_ranges(df),
        "consistency_check": check_data_consistency(df)
    }
```

## 📚 Usage Examples

### Complete Pipeline Execution

```python
from retail_analytics.pipeline import RetailAnalyticsPipeline

# Initialize pipeline
pipeline = RetailAnalyticsPipeline()

# Run complete pipeline
results = pipeline.run(
    data_source="simulator",
    rate=10,
    duration=300
)

print(f"Processed {results['transactions']} transactions")
print(f"Generated {results['insights']} business insights")
```

### Custom Analytics Query

```python
from retail_analytics.analytics import AnalyticsEngine

engine = AnalyticsEngine()

# Custom product analysis
top_products = engine.query("""
    SELECT product_name, total_revenue, total_transactions
    FROM product_performance
    WHERE total_revenue > 1000
    ORDER BY total_revenue DESC
    LIMIT 10
""")

# Generate visualization
chart = engine.create_chart(top_products, chart_type="bar")
chart.save("top_products.png")
```

### Real-time Monitoring

```python
from retail_analytics.monitoring import PipelineMonitor

monitor = PipelineMonitor()

# Start monitoring
monitor.start()

# Get current status
status = monitor.get_status()
print(f"Pipeline health: {status['overall_health']}")
print(f"Active connections: {status['connections']}")

# Stop monitoring
monitor.stop()
```
