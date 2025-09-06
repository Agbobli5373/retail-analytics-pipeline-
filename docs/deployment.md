# Production Deployment Guide

## 🚀 Production Deployment

This guide covers deploying the retail analytics pipeline to production environments.

## 📋 Prerequisites

### System Requirements

- **OS**: Linux (Ubuntu 20.04+ recommended)
- **CPU**: 4+ cores
- **RAM**: 16GB+ recommended
- **Storage**: 100GB+ for data and logs
- **Network**: Stable internet connection

### Software Requirements

- **Docker**: 24.0+
- **Docker Compose**: 2.20+
- **Git**: 2.30+
- **Python**: 3.9+

## 🔧 Production Configuration

### Environment Variables

Create a `.env.prod` file:

```bash
# Database Configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=retail_analytics
POSTGRES_USER=retail_prod_user
POSTGRES_PASSWORD=secure_strong_password_here

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=retail_transactions
KAFKA_GROUP_ID=retail_analytics_group

# Spark Configuration
SPARK_MASTER=spark://localhost:7077
SPARK_DRIVER_MEMORY=4g
SPARK_EXECUTOR_MEMORY=4g

# Application Configuration
LOG_LEVEL=INFO
DATA_RETENTION_DAYS=90
BACKUP_FREQUENCY=daily
```

### Production Docker Compose

Create `docker-compose.prod.yml`:

```yaml
version: "3.8"

services:
  # PostgreSQL Database
  postgres:
    image: postgres:15
    container_name: retail_analytics_postgres
    environment:
      POSTGRES_DB: ${POSTGRES_DB}
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./init.sql:/docker-entrypoint-initdb.d/init.sql
      - ./backup:/backup
    ports:
      - "5432:5432"
    networks:
      - retail_network
    restart: unless-stopped
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER} -d ${POSTGRES_DB}"]
      interval: 30s
      timeout: 10s
      retries: 3

  # Zookeeper
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    container_name: retail_analytics_zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    networks:
      - retail_network
    restart: unless-stopped

  # Kafka Broker
  kafka:
    image: confluentinc/cp-kafka:7.4.0
    container_name: retail_analytics_kafka
    depends_on:
      zookeeper:
        condition: service_healthy
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    volumes:
      - kafka_data:/var/lib/kafka/data
    ports:
      - "9092:9092"
    networks:
      - retail_network
    restart: unless-stopped
    healthcheck:
      test:
        [
          "CMD-SHELL",
          "kafka-broker-api-versions --bootstrap-server localhost:9092",
        ]
      interval: 30s
      timeout: 10s
      retries: 3

  # Spark Master
  spark-master:
    image: bitnami/spark:3.4
    container_name: retail_analytics_spark_master
    environment:
      SPARK_MODE: master
      SPARK_MASTER_HOST: spark-master
      SPARK_MASTER_PORT: 7077
      SPARK_MASTER_WEBUI_PORT: 8080
    ports:
      - "8080:8080"
      - "7077:7077"
    volumes:
      - ./spark-apps:/opt/spark-apps
      - spark_logs:/opt/spark/logs
    networks:
      - retail_network
    restart: unless-stopped

  # Spark Worker
  spark-worker:
    image: bitnami/spark:3.4
    container_name: retail_analytics_spark_worker
    depends_on:
      - spark-master
    environment:
      SPARK_MODE: worker
      SPARK_MASTER_URL: spark://spark-master:7077
      SPARK_WORKER_CORES: 2
      SPARK_WORKER_MEMORY: 4g
      SPARK_WORKER_WEBUI_PORT: 8081
    ports:
      - "8081:8081"
    volumes:
      - ./spark-apps:/opt/spark-apps
      - spark_logs:/opt/spark/logs
    networks:
      - retail_network
    restart: unless-stopped

volumes:
  postgres_data:
    driver: local
  kafka_data:
    driver: local
  spark_logs:
    driver: local

networks:
  retail_network:
    driver: bridge
```

## 🚀 Deployment Steps

### 1. Prepare Production Environment

```bash
# Clone repository
git clone <repository-url>
cd retail-analytics-pipeline

# Create production environment file
cp .env.example .env.prod
# Edit .env.prod with production values

# Create production docker-compose file
cp docker-compose.yml docker-compose.prod.yml
# Edit docker-compose.prod.yml for production
```

### 2. Database Initialization

Create `init.sql` for database setup:

```sql
-- init.sql
CREATE DATABASE IF NOT EXISTS retail_analytics;
\c retail_analytics;

-- Create application user
CREATE USER IF NOT EXISTS retail_prod_user WITH PASSWORD 'secure_password';
GRANT ALL PRIVILEGES ON DATABASE retail_analytics TO retail_prod_user;

-- Create schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Grant permissions
GRANT ALL ON SCHEMA raw TO retail_prod_user;
GRANT ALL ON SCHEMA analytics TO retail_prod_user;
```

### 3. Deploy Services

```bash
# Start all services
docker-compose -f docker-compose.prod.yml up -d

# Wait for services to be healthy
docker-compose -f docker-compose.prod.yml ps

# Check service health
docker-compose -f docker-compose.prod.yml logs --tail=50
```

### 4. Initialize Database Schema

```bash
# Run database migrations
docker-compose -f docker-compose.prod.yml exec postgres psql -U retail_prod_user -d retail_analytics -f /docker-entrypoint-initdb.d/init.sql

# Create tables
docker-compose -f docker-compose.prod.yml exec postgres psql -U retail_prod_user -d retail_analytics -f /app/sql/create_tables.sql
```

### 5. Configure dbt

```bash
# Update dbt profiles
cp retail_analytics_dbt/profiles.yml retail_analytics_dbt/profiles.prod.yml

# Edit profiles.prod.yml with production database credentials
```

### 6. Deploy Spark Applications

```bash
# Copy Spark applications
cp spark_processor.py spark-apps/
cp data_simulator.py spark-apps/

# Submit Spark job
docker-compose -f docker-compose.prod.yml exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode cluster \
  --conf spark.driver.memory=2g \
  --conf spark.executor.memory=2g \
  /opt/spark-apps/spark_processor.py
```

## 📊 Monitoring & Observability

### Health Checks

Create health check script `health_check.py`:

```python
#!/usr/bin/env python3
import psycopg2
import requests
import sys
from kafka import KafkaProducer

def check_postgres():
    try:
        conn = psycopg2.connect(
            host="localhost",
            port=5432,
            database="retail_analytics",
            user="retail_prod_user",
            password="secure_password"
        )
        conn.close()
        return True
    except:
        return False

def check_kafka():
    try:
        producer = KafkaProducer(bootstrap_servers=['localhost:9092'])
        producer.close()
        return True
    except:
        return False

def check_spark():
    try:
        response = requests.get("http://localhost:8080", timeout=5)
        return response.status_code == 200
    except:
        return False

def main():
    checks = {
        "PostgreSQL": check_postgres(),
        "Kafka": check_kafka(),
        "Spark": check_spark()
    }

    all_healthy = all(checks.values())

    for service, healthy in checks.items():
        status = "✅" if healthy else "❌"
        print(f"{status} {service}: {'Healthy' if healthy else 'Unhealthy'}")

    sys.exit(0 if all_healthy else 1)

if __name__ == "__main__":
    main()
```

### Monitoring Setup

```bash
# Install monitoring stack
docker-compose -f docker-compose.monitoring.yml up -d

# Configure alerts
# Set up log aggregation
# Configure metrics collection
```

## 🔄 Backup & Recovery

### Automated Backups

Create backup script `backup.sh`:

```bash
#!/bin/bash

# Database backup
docker-compose -f docker-compose.prod.yml exec postgres pg_dump \
  -U retail_prod_user \
  -d retail_analytics \
  > backup_$(date +%Y%m%d_%H%M%S).sql

# Kafka data backup
docker run --rm -v retail_analytics_kafka_data:/data \
  -v $(pwd)/backup:/backup \
  alpine tar czf /backup/kafka_backup_$(date +%Y%m%d_%H%M%S).tar.gz -C / data

# Spark logs backup
docker run --rm -v retail_analytics_spark_logs:/logs \
  -v $(pwd)/backup:/backup \
  alpine tar czf /backup/spark_logs_$(date +%Y%m%d_%H%M%S).tar.gz -C / logs

# Clean old backups (keep last 7 days)
find backup -name "*.sql" -mtime +7 -delete
find backup -name "*.tar.gz" -mtime +7 -delete
```

### Recovery Procedures

```bash
# Database recovery
docker-compose -f docker-compose.prod.yml exec -T postgres psql \
  -U retail_prod_user \
  -d retail_analytics \
  < backup_file.sql

# Service recovery
docker-compose -f docker-compose.prod.yml restart

# Full system recovery
docker-compose -f docker-compose.prod.yml down
docker-compose -f docker-compose.prod.yml up -d
```

## 🔧 Maintenance Tasks

### Regular Maintenance

```bash
# Update Docker images
docker-compose -f docker-compose.prod.yml pull

# Restart services weekly
docker-compose -f docker-compose.prod.yml restart

# Clean up old logs
docker-compose -f docker-compose.prod.yml exec postgres \
  psql -U retail_prod_user -d retail_analytics \
  -c "SELECT pg_rotate_logfile();"
```

### Performance Optimization

```sql
-- Database optimization
CREATE INDEX CONCURRENTLY idx_transactions_timestamp ON raw_transactions (timestamp);
CREATE INDEX CONCURRENTLY idx_transactions_user ON raw_transactions (user_name);
ANALYZE raw_transactions;

-- Kafka optimization
kafka-configs --bootstrap-server localhost:9092 \
  --alter --entity-type topics --entity-name retail_transactions \
  --add-config retention.ms=604800000
```

## 🚨 Scaling & High Availability

### Horizontal Scaling

```yaml
# Scale Spark workers
docker-compose -f docker-compose.prod.yml up -d --scale spark-worker=3

# Scale Kafka brokers
docker-compose -f docker-compose.prod.yml up -d --scale kafka=3
```

### Load Balancing

```yaml
# Add load balancer
services:
  nginx:
    image: nginx:alpine
    ports:
      - "80:80"
    volumes:
      - ./nginx.conf:/etc/nginx/nginx.conf
    depends_on:
      - spark-master
```

## 🔒 Security Hardening

### Network Security

```bash
# Configure firewall
ufw enable
ufw allow 22/tcp
ufw allow 80/tcp
ufw allow 443/tcp
ufw allow 5432/tcp  # PostgreSQL
ufw allow 9092/tcp  # Kafka
ufw allow 8080/tcp  # Spark UI

# Use internal networks only
docker network create --internal retail_internal
```

### SSL/TLS Configuration

```yaml
# PostgreSQL SSL
postgres:
  environment:
    POSTGRES_SSL_MODE: require
  volumes:
    - ./ssl/server.crt:/var/lib/postgresql/server.crt
    - ./ssl/server.key:/var/lib/postgresql/server.key
```

### Secrets Management

```bash
# Use Docker secrets
echo "secure_password" | docker secret create postgres_password -

# Or use external secret management
# AWS Secrets Manager, HashiCorp Vault, etc.
```

## 📈 Performance Monitoring

### Metrics Collection

```python
# Prometheus metrics
from prometheus_client import start_http_server, Gauge
import time

# Define metrics
db_connections = Gauge('db_connections_active', 'Active database connections')
kafka_messages = Gauge('kafka_messages_total', 'Total Kafka messages')

def collect_metrics():
    # Collect and update metrics
    pass

if __name__ == '__main__':
    start_http_server(8000)
    while True:
        collect_metrics()
        time.sleep(15)
```

### Alerting

```yaml
# Alert manager configuration
global:
  smtp_smtp: "smtp.gmail.com:587"
  smtp_from: "alerts@company.com"

route:
  group_by: ["alertname"]
  group_wait: 10s
  group_interval: 10s
  repeat_interval: 1h
  receiver: "email"

receivers:
  - name: "email"
    email_configs:
      - to: "team@company.com"
```

## 🔄 CI/CD Pipeline

### GitHub Actions Example

```yaml
# .github/workflows/deploy.yml
name: Deploy to Production

on:
  push:
    branches: [main]

jobs:
  deploy:
    runs-on: ubuntu-latest

    steps:
      - uses: actions/checkout@v3

      - name: Deploy to production
        run: |
          echo "Deploying to production..."
          # Add deployment commands here
```

### Blue-Green Deployment

```bash
# Create blue environment
docker-compose -f docker-compose.blue.yml up -d

# Test blue environment
curl http://blue-environment/health

# Switch traffic to blue
# Update load balancer configuration

# Keep green as rollback option
docker-compose -f docker-compose.green.yml stop
```

## 📋 Post-Deployment Checklist

- [ ] All services are healthy
- [ ] Database connections working
- [ ] Kafka topics created
- [ ] Spark jobs running
- [ ] Data flowing through pipeline
- [ ] Monitoring alerts configured
- [ ] Backups scheduled
- [ ] SSL certificates installed
- [ ] Firewall rules configured
- [ ] Documentation updated

## 📞 Support & Maintenance

### Regular Tasks

- Daily: Check service health
- Weekly: Review logs and metrics
- Monthly: Update Docker images
- Quarterly: Security updates and patches

### Emergency Contacts

- DevOps Team: devops@company.com
- Database Admin: dba@company.com
- Infrastructure: infra@company.com

### Documentation Updates

- Keep runbooks current
- Update incident response procedures
- Maintain knowledge base
- Review and update monitoring thresholds
