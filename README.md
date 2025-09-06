# 🛍️ Retail Analytics Pipeline

A comprehensive real-time retail analytics pipeline built with modern data engineering tools. This project demonstrates end-to-end data processing from ingestion to visualization, featuring Docker containerization, Apache Kafka streaming, Apache Spark processing, PostgreSQL storage, dbt transformation, Dagster orchestration, and interactive analytics dashboards.

## 📋 Table of Contents

- [Features](#features)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Configuration](#configuration)
- [Usage](#usage)
- [API Documentation](#api-documentation)
- [Monitoring](#monitoring)
- [Troubleshooting](#troubleshooting)
- [Deployment](#deployment)
- [Contributing](#contributing)
- [License](#license)

## ✨ Features

### 🔧 Core Infrastructure

- **Docker Containerization**: Complete environment isolation with Docker Compose
- **Apache Kafka**: Real-time event streaming platform
- **Apache Spark**: Distributed data processing framework
- **PostgreSQL**: Robust data storage with analytics schema
- **Zookeeper**: Distributed coordination service

### 📊 Data Processing Pipeline

- **Real-time Data Ingestion**: Simulated retail transaction streaming
- **Stream Processing**: Apache Spark Structured Streaming
- **Data Transformation**: dbt for analytics-ready transformations
- **Pipeline Orchestration**: Dagster for workflow management
- **Interactive Analytics**: Jupyter notebooks with comprehensive visualizations

### 📈 Analytics & Visualization

- **Product Performance Analytics**: Revenue, sales volume, and trends
- **Customer Analytics**: Purchase behavior and customer lifetime value
- **Sales Analytics**: Daily/weekly/monthly performance metrics
- **Geographic Insights**: Location-based sales analysis
- **Interactive Dashboards**: Matplotlib and Seaborn visualizations

### 🛠️ Development & Operations

- **Health Monitoring**: Comprehensive system health checks
- **Error Handling**: Robust error recovery and logging
- **Configuration Management**: Environment-based configuration
- **API Documentation**: Complete API reference
- **Production Deployment**: Docker-based production setup

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Data Simulator│───▶│     Kafka       │───▶│     Spark       │
│                 │    │   Streaming     │    │   Processor     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                        │
                                                        ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   PostgreSQL    │◀───│      dbt        │    │    Dagster      │
│   Raw Data      │    │ Transformations │    │ Orchestration   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                        │
                                                        ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  Analytics DB   │───▶│   Jupyter       │───▶│   Dashboard     │
│                 │    │   Notebook      │    │   Visualizations │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

### Data Flow

1. **Data Generation**: Retail transaction simulator creates realistic data
2. **Streaming**: Data streams to Kafka topics in real-time
3. **Processing**: Spark consumes and processes streaming data
4. **Storage**: Processed data stored in PostgreSQL with proper schema
5. **Transformation**: dbt creates analytics-ready tables and views
6. **Orchestration**: Dagster manages pipeline scheduling and dependencies
7. **Visualization**: Jupyter notebooks create interactive analytics dashboards

## 📋 Prerequisites

### System Requirements

- **Docker**: Version 20.10 or later
- **Docker Compose**: Version 2.0 or later
- **Python**: Version 3.8 or later (for local development)
- **Git**: Version control system
- **4GB RAM**: Minimum recommended for all services
- **10GB Disk Space**: For Docker images and data

### Optional Tools

- **VS Code**: Recommended IDE with Docker and Python extensions
- **Postman**: For API testing
- **pgAdmin**: PostgreSQL database management
- **Kafka Tools**: For stream monitoring

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/your-org/retail-analytics-pipeline.git
cd retail-analytics-pipeline
```

### 2. Environment Setup

```bash
# Copy environment template
cp .env.example .env

# Edit configuration (optional - defaults should work)
nano .env
```

### 3. Launch the Pipeline

```bash
# Start all services
docker-compose up -d

# Wait for services to be healthy (2-3 minutes)
docker-compose ps
```

### 4. Run Data Pipeline

```bash
# Generate sample data
docker-compose exec simulator python data_simulator.py --rate 5 --duration 60

# Process data with Spark
docker-compose exec spark spark-submit spark_processor.py

# Run dbt transformations
docker-compose exec dbt dbt run

# Start Dagster orchestration
docker-compose exec dagster dagster dev
```

### 5. View Analytics Dashboard

```bash
# Open Jupyter notebook
docker-compose exec notebook jupyter notebook --ip=0.0.0.0 --port=8888 --allow-root

# Access dashboard at: http://localhost:8888/notebooks/retail_analytics_visualization.ipynb
```

## 📁 Project Structure

```
retail-analytics-pipeline/
├── docker-compose.yml          # Service orchestration
├── .env.example               # Environment template
├── docs/                      # Documentation
│   ├── architecture.md        # System architecture
│   ├── api.md                 # API documentation
│   ├── troubleshooting.md     # Troubleshooting guide
│   └── deployment.md          # Production deployment
├── src/                       # Source code
│   ├── data_simulator/        # Transaction generator
│   ├── spark_processor/       # Stream processing
│   ├── dbt_models/           # Data transformations
│   ├── dagster_pipeline/     # Orchestration
│   └── notebooks/            # Analytics dashboards
├── docker/                    # Docker configurations
│   ├── postgres/
│   ├── kafka/
│   ├── spark/
│   └── dbt/
├── scripts/                   # Utility scripts
│   ├── health_check.sh       # System monitoring
│   ├── backup.sh             # Data backup
│   └── setup.sh              # Initial setup
└── tests/                    # Test suites
    ├── unit/                 # Unit tests
    ├── integration/          # Integration tests
    └── performance/          # Performance tests
```

## ⚙️ Configuration

### Environment Variables

Create a `.env` file with the following variables:

```bash
# PostgreSQL Configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=retail_analytics
POSTGRES_USER=retail_user
POSTGRES_PASSWORD=retail_password

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=retail_transactions
KAFKA_GROUP_ID=retail_analytics_group

# Spark Configuration
SPARK_MASTER=local[*]
SPARK_CHECKPOINT_DIR=/tmp/spark-checkpoints

# Jupyter Configuration
JUPYTER_PORT=8888
JUPYTER_TOKEN=your_secure_token

# Monitoring
MONITORING_PORT=9090
METRICS_RETENTION_DAYS=30
```

### Service-Specific Configuration

#### PostgreSQL

- **Database**: `retail_analytics`
- **User**: `retail_user`
- **Extensions**: `uuid-ossp`, `pg_stat_statements`

#### Kafka

- **Topic**: `retail_transactions`
- **Partitions**: 3
- **Replication Factor**: 1

#### Spark

- **Master**: Local mode for development
- **Executor Memory**: 2GB
- **Driver Memory**: 1GB

## 📖 Usage

### Data Generation

```bash
# Generate 5 transactions per second for 5 minutes
python src/data_simulator/simulator.py --rate 5 --duration 300

# Generate data with custom parameters
python src/data_simulator/simulator.py \
  --rate 10 \
  --duration 600 \
  --users 1000 \
  --products 500
```

### Stream Processing

```bash
# Start Spark streaming job
spark-submit src/spark_processor/processor.py \
  --kafka-servers localhost:9092 \
  --topic retail_transactions \
  --checkpoint /tmp/checkpoints
```

### Data Transformation

```bash
# Run all dbt models
cd src/dbt_models
dbt run

# Run specific model
dbt run --models product_performance

# Test data quality
dbt test
```

### Pipeline Orchestration

```bash
# Start Dagster development server
cd src/dagster_pipeline
dagster dev

# Run specific job
dagster job execute -f pipeline.py -j analytics_pipeline
```

### Analytics Dashboard

```bash
# Start Jupyter server
jupyter notebook --config jupyter_config.py

# Run specific notebook
jupyter nbconvert --execute retail_analytics_visualization.ipynb
```

## 📚 API Documentation

See [docs/api.md](docs/api.md) for comprehensive API documentation including:

- Data Simulator API
- Spark Processor API
- Database Models API
- dbt Models API
- Dagster Pipeline API
- Dashboard API
- Monitoring API

## 📊 Monitoring

### Health Checks

```bash
# Check all services
./scripts/health_check.sh

# Individual service checks
curl http://localhost:9090/health/postgres
curl http://localhost:9090/health/kafka
curl http://localhost:9090/health/spark
```

### Metrics Dashboard

```bash
# View real-time metrics
curl http://localhost:9090/metrics/pipeline

# Database performance
curl http://localhost:9090/metrics/database
```

### Logging

```bash
# View service logs
docker-compose logs -f postgres
docker-compose logs -f kafka
docker-compose logs -f spark

# Application logs
tail -f logs/application.log
tail -f logs/error.log
```

## 🔧 Troubleshooting

See [docs/troubleshooting.md](docs/troubleshooting.md) for detailed troubleshooting guides including:

- Common Issues and Solutions
- Diagnostic Commands
- Recovery Procedures
- Performance Optimization
- Log Analysis

## 🚀 Deployment

See [docs/deployment.md](docs/deployment.md) for production deployment guides including:

- Production Configuration
- Docker Compose for Production
- Monitoring Setup
- Backup and Recovery
- Scaling Strategies

### Quick Production Deployment

```bash
# Use production compose file
docker-compose -f docker-compose.prod.yml up -d

# Run database migrations
docker-compose -f docker-compose.prod.yml exec dbt dbt run

# Start monitoring
docker-compose -f docker-compose.prod.yml exec monitoring prometheus
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

### Development Guidelines

- Follow PEP 8 style guidelines
- Add tests for new features
- Update documentation
- Ensure all tests pass
- Use meaningful commit messages

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **Apache Kafka**: For real-time streaming capabilities
- **Apache Spark**: For distributed data processing
- **PostgreSQL**: For robust data storage
- **dbt**: For data transformation best practices
- **Dagster**: For pipeline orchestration
- **Docker**: For containerization

**Happy Analyzing! 🎉**

Built with ❤️ using modern data engineering tools.

#### 1. Clone and Setup

```bash
git clone https://github.com/Agbobli5373/retail-analytics-pipeline-.git
cd retail-analytics-pipeline
```

#### 2. Start Infrastructure

```bash
# Start all services (Kafka, Spark, PostgreSQL)
docker-compose up -d

# Wait for services to be healthy
docker-compose ps
```

#### 3. Run Data Pipeline

```bash
# Run the complete pipeline
python run_pipeline.py

# Or run individual components:
python scripts/data_generator.py
python scripts/spark_processor.py
python scripts/dbt_runner.py
```

#### 4. View Analytics Dashboard

```bash
# Open the Jupyter notebook
jupyter notebook retail_analytics_dashboard_fixed.ipynb
```

### 📁 Project Structure

```
retail-analytics-pipeline/
├── docker-compose.yml              # Infrastructure definition
├── requirements.txt                # Python dependencies
├── run_pipeline.py                 # Main pipeline orchestrator
├── retail_analytics_dashboard_fixed.ipynb  # Analytics dashboard
├── scripts/
│   ├── data_generator.py          # Simulated data producer
│   ├── spark_processor.py         # Spark streaming jobs
│   ├── dbt_runner.py             # dbt transformation runner
│   └── dagster_pipeline.py       # Dagster orchestration
├── dbt/
│   ├── models/                   # dbt transformation models
│   └── profiles.yml              # dbt database configuration
├── spark/
│   ├── jobs/                     # Spark processing jobs
│   └── checkpoints/              # Spark streaming checkpoints
└── docs/
    ├── README.md                 # This documentation
    ├── architecture.md           # Detailed architecture docs
    └── troubleshooting.md        # Common issues & solutions
```

### 🔧 Configuration

#### Environment Variables

```bash
# Database Configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=retail_analytics
POSTGRES_USER=retail_user
POSTGRES_PASSWORD=retail_password

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=retail_transactions

# Spark Configuration
SPARK_MASTER=local[*]
SPARK_CHECKPOINT_DIR=/tmp/spark-checkpoints
```

#### Database Schema

**Raw Transactions Table:**

```sql
CREATE TABLE raw_transactions (
    transaction_id VARCHAR PRIMARY KEY,
    user_name VARCHAR,
    user_location VARCHAR,
    product_name VARCHAR,
    product_category VARCHAR,
    quantity INTEGER,
    unit_price DECIMAL,
    total_amount DECIMAL,
    payment_method VARCHAR,
    timestamp TIMESTAMP
);
```

**Analytics Tables (via dbt):**

- `product_performance`: Product-level analytics
- `user_analytics`: Customer-level analytics
- `daily_sales_summary`: Daily aggregated metrics

### 📈 Pipeline Phases

#### Phase 1: Infrastructure Setup ✅

- Docker containerization
- Kafka + Zookeeper cluster
- PostgreSQL database
- Spark environment

#### Phase 2: Data Simulation ✅

- Realistic retail transaction generation
- Multiple product categories
- Customer behavior patterns
- Geographic distribution

#### Phase 3: Real-time Processing ✅

- Kafka streaming ingestion
- Spark Structured Streaming
- Real-time data processing
- Error handling & recovery

#### Phase 4: Analytics Transformation ✅

- dbt model development
- Data quality checks
- Performance metrics calculation
- Automated testing

#### Phase 5: Pipeline Orchestration ✅

- Dagster workflow definition
- Scheduled execution
- Monitoring & alerting
- Error recovery

#### Phase 6: Data Visualization ✅

- Interactive Jupyter dashboards
- Sales trend analysis
- Customer segmentation
- Geographic insights

#### Phase 7: Documentation & Production ✅

- Complete project documentation
- Production deployment guide
- Monitoring & maintenance
- Performance optimization

### 🎯 Key Features

#### Real-time Analytics

- Live transaction processing
- Real-time dashboard updates
- Streaming data pipelines
- Low-latency insights

#### Scalable Architecture

- Containerized deployment
- Horizontal scaling capabilities
- Fault-tolerant design
- Cloud-ready infrastructure

#### Data Quality

- Automated data validation
- Schema enforcement
- Error handling & recovery
- Data lineage tracking

#### Business Intelligence

- Customer lifetime value analysis
- Product performance metrics
- Geographic market analysis
- Payment method optimization

### 📊 Sample Analytics Output

#### Key Metrics Generated:

- **Revenue Analytics**: Total sales, growth trends, seasonal patterns
- **Product Performance**: Top products, category analysis, pricing insights
- **Customer Insights**: Spending patterns, transaction frequency, segmentation
- **Geographic Analysis**: Location-based performance, market opportunities
- **Operational Metrics**: Payment methods, transaction volumes, peak hours

#### Sample Dashboard Output:

```
🏪 RETAIL ANALYTICS DASHBOARD
==================================================

📈 OVERALL METRICS:
  💰 Total Revenue: $125,430.67
  🛒 Total Transactions: 8,542
  📦 Unique Products: 45
  👥 Unique Customers: 726
  💵 Average Order Value: $14.68

📊 TOP PRODUCTS:
  1. Wireless Headphones - $12,450.30 (234 sales)
  2. Smart Watch - $9,876.50 (187 sales)
  3. Laptop Computer - $8,932.75 (89 sales)
```

### 🔍 Monitoring & Troubleshooting

#### Health Checks

```bash
# Check service status
docker-compose ps

# View logs
docker-compose logs kafka
docker-compose logs spark
docker-compose logs postgres

# Database connectivity test
python -c "import psycopg2; psycopg2.connect('host=localhost dbname=retail_analytics user=retail_user password=retail_password')"
```

#### Common Issues

**Kafka Connection Issues:**

```bash
# Restart Kafka services
docker-compose restart kafka zookeeper

# Check Kafka topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Database Connection Issues:**

```bash
# Check PostgreSQL logs
docker-compose logs postgres

# Reset database (WARNING: Deletes all data)
docker-compose down -v
docker-compose up -d postgres
```

**Spark Job Failures:**

```bash
# Check Spark UI (if enabled)
open http://localhost:4040

# View Spark application logs
docker-compose logs spark
```

### 🚀 Production Deployment

#### Docker Production Setup

```yaml
# docker-compose.prod.yml
version: "3.8"
services:
  postgres:
    image: postgres:13
    environment:
      POSTGRES_DB: retail_analytics
      POSTGRES_USER: ${DB_USER}
      POSTGRES_PASSWORD: ${DB_PASSWORD}
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./init.sql:/docker-entrypoint-initdb.d/init.sql
    networks:
      - retail_network

  kafka:
    image: confluentinc/cp-kafka:7.0.0
    environment:
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
    depends_on:
      - zookeeper
    networks:
      - retail_network

  spark:
    image: bitnami/spark:3.2
    environment:
      SPARK_MODE: master
    ports:
      - "8080:8080"
    networks:
      - retail_network
```

#### Environment Configuration

```bash
# .env.prod
DB_USER=retail_prod_user
DB_PASSWORD=secure_password_here
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
SPARK_MASTER=spark://spark:7077
```

#### Deployment Commands

```bash
# Build and deploy
docker-compose -f docker-compose.prod.yml build
docker-compose -f docker-compose.prod.yml up -d

# Run database migrations
docker-compose -f docker-compose.prod.yml exec postgres psql -U retail_prod_user -d retail_analytics -f /docker-entrypoint-initdb.d/init.sql

# Start pipeline
docker-compose -f docker-compose.prod.yml exec spark spark-submit --master spark://spark:7077 /app/scripts/spark_processor.py
```

### 📈 Performance Optimization

#### Database Optimization

```sql
-- Create indexes for better query performance
CREATE INDEX idx_transactions_timestamp ON raw_transactions (timestamp);
CREATE INDEX idx_transactions_user ON raw_transactions (user_name);
CREATE INDEX idx_transactions_product ON raw_transactions (product_name);

-- Partition large tables by date
CREATE TABLE raw_transactions_y2024 PARTITION OF raw_transactions
    FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
```

#### Spark Optimization

```python
# Configure Spark for better performance
spark = SparkSession.builder \\
    .appName("RetailAnalytics") \\
    .config("spark.sql.adaptive.enabled", "true") \\
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \\
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \\
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \\
    .getOrCreate()
```

#### Kafka Optimization

```properties
# server.properties
num.partitions=6
default.replication.factor=3
log.retention.hours=168
log.segment.bytes=1073741824
```

### 🔐 Security Considerations

#### Database Security

- Use strong passwords
- Implement connection pooling
- Enable SSL/TLS encryption
- Regular security updates

#### Network Security

- Use internal networks for service communication
- Implement firewall rules
- Enable authentication for all services
- Regular security audits

#### Data Security

- Encrypt sensitive data at rest
- Implement access controls
- Regular backup procedures
- Data anonymization for analytics

### 📚 Learning Outcomes

This project demonstrates:

- **Modern Data Engineering**: Containerization, streaming, and orchestration
- **Real-time Processing**: Kafka and Spark streaming architectures
- **Data Modeling**: dbt for analytics engineering
- **Pipeline Orchestration**: Dagster for workflow management
- **Business Intelligence**: Creating actionable insights from data
- **Production Deployment**: Docker and infrastructure as code
- **Monitoring & Maintenance**: System observability and troubleshooting

### 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

### 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

### 📞 Support

For questions or issues:

1. Check the troubleshooting guide in `docs/troubleshooting.md`
2. Review the architecture documentation in `docs/architecture.md`
3. Open an issue on GitHub
4. Contact the development team

---

**🎉 Project Complete!**

This retail analytics pipeline demonstrates a production-ready data engineering solution with modern tools and best practices. The system is designed to scale, monitor, and maintain real-time retail analytics for business intelligence and decision-making.

_Built with ❤️ for learning and production use cases._
