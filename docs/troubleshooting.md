# Troubleshooting Guide

## 🔍 Common Issues & Solutions

This guide covers the most common issues encountered during development and deployment of the retail analytics pipeline.

## 🚀 Quick Health Check

### Check Service Status

```bash
# View all services
docker-compose ps

# Check specific service logs
docker-compose logs kafka
docker-compose logs postgres
docker-compose logs spark
```

### Test Database Connection

```bash
# Python connection test
python -c "
import psycopg2
try:
    conn = psycopg2.connect(
        host='localhost',
        port=5432,
        database='retail_analytics',
        user='retail_user',
        password='retail_password'
    )
    print('✅ Database connection successful')
    conn.close()
except Exception as e:
    print(f'❌ Database connection failed: {e}')
"
```

### Test Kafka Connection

```bash
# List topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Create test topic
docker exec kafka kafka-topics --create --topic test --bootstrap-server localhost:9092

# Send test message
docker exec kafka kafka-console-producer --topic test --bootstrap-server localhost:9092
```

## 🔧 Component-Specific Issues

### Apache Kafka Issues

#### Connection Refused

**Symptoms**: `ConnectionError: [Errno 111] Connection refused`

**Solutions**:

```bash
# Check if Kafka is running
docker-compose ps kafka

# Restart Kafka services
docker-compose restart kafka zookeeper

# Check Kafka logs
docker-compose logs kafka
```

#### Topic Creation Issues

**Symptoms**: Unable to create or list topics

**Solutions**:

```bash
# Wait for Kafka to be fully ready
sleep 30

# Check broker configuration
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

### PostgreSQL Issues

#### Connection Issues

**Symptoms**: `psycopg2.OperationalError: could not connect to server`

**Solutions**:

```bash
# Check PostgreSQL status
docker-compose ps postgres

# Restart PostgreSQL
docker-compose restart postgres

# Check database logs
docker-compose logs postgres
```

#### Permission Issues

**Symptoms**: `psycopg2.ProgrammingError: permission denied for table`

**Solutions**:

```sql
-- Grant necessary permissions
GRANT ALL PRIVILEGES ON DATABASE retail_analytics TO retail_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO retail_user;
```

### Apache Spark Issues

#### Java Gateway Errors

**Symptoms**: `PySparkRuntimeError: Java gateway process exited`

**Solutions**:

```bash
# Check Java installation
java -version

# Ensure proper Java version (8 or 11)
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# Restart Spark services
docker-compose restart spark
```

#### Memory Issues

**Symptoms**: `java.lang.OutOfMemoryError`

**Solutions**:

```python
# Configure Spark memory
spark = SparkSession.builder \
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.memory", "2g") \
    .getOrCreate()
```

### Python/Docker Issues

#### Module Import Errors

**Symptoms**: `ModuleNotFoundError: No module named 'psycopg2'`

**Solutions**:

```bash
# Install missing packages
pip install psycopg2-binary kafka-python

# Or rebuild containers
docker-compose build --no-cache
```

#### Port Conflicts

**Symptoms**: `Port already in use`

**Solutions**:

```bash
# Find process using port
lsof -i :5432

# Kill conflicting process
kill -9 <PID>

# Or change port in docker-compose.yml
ports:
  - "5433:5432"  # Changed host port
```

## 📊 Data Pipeline Issues

### Data Not Appearing in Database

**Symptoms**: Pipeline runs but no data in PostgreSQL

**Solutions**:

```bash
# Check Kafka topic has messages
docker exec kafka kafka-console-consumer --topic retail_transactions --bootstrap-server localhost:9092 --from-beginning

# Verify Spark job is running
docker-compose logs spark

# Check database tables
docker exec postgres psql -U retail_user -d retail_analytics -c "SELECT COUNT(*) FROM raw_transactions;"
```

### dbt Transformation Failures

**Symptoms**: dbt models fail to run

**Solutions**:

```bash
# Check dbt connection
dbt debug

# Run dbt tests
dbt test

# Check model dependencies
dbt ls --resource-type model
```

### Dagster Pipeline Issues

**Symptoms**: Orchestration jobs fail

**Solutions**:

```bash
# Check Dagster daemon
docker-compose logs dagster_daemon

# Restart Dagster services
docker-compose restart dagster_webserver dagster_daemon

# Check pipeline logs
docker-compose logs dagster
```

## 🔄 Recovery Procedures

### Complete System Reset

```bash
# Stop all services
docker-compose down

# Remove volumes (WARNING: Deletes all data)
docker-compose down -v

# Rebuild and restart
docker-compose up --build -d

# Wait for services to be ready
sleep 60

# Test connections
docker-compose ps
```

### Database Reset

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U retail_user -d retail_analytics

# Drop and recreate tables
DROP TABLE IF EXISTS raw_transactions;
-- Recreate tables...

# Or reset entire database
docker-compose down -v
docker-compose up -d postgres
```

### Kafka Reset

```bash
# Delete Kafka data
docker-compose down
docker volume rm retail_analytics_kafka_data

# Restart Kafka
docker-compose up -d kafka zookeeper
```

## 📈 Performance Issues

### Slow Data Processing

**Symptoms**: High latency in data pipeline

**Solutions**:

```python
# Optimize Spark configuration
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

# Increase parallelism
spark.conf.set("spark.sql.shuffle.partitions", "200")
```

### Database Performance

**Symptoms**: Slow queries

**Solutions**:

```sql
-- Create indexes
CREATE INDEX idx_transactions_timestamp ON raw_transactions (timestamp);
CREATE INDEX idx_transactions_user ON raw_transactions (user_name);

-- Analyze tables
ANALYZE raw_transactions;
```

### Memory Usage

**Symptoms**: Containers running out of memory

**Solutions**:

```yaml
# docker-compose.yml
services:
  spark:
    deploy:
      resources:
        limits:
          memory: 4G
        reservations:
          memory: 2G
```

## 🔐 Security Issues

### Authentication Failures

**Symptoms**: Access denied errors

**Solutions**:

```bash
# Check environment variables
echo $POSTGRES_PASSWORD

# Verify credentials in docker-compose.yml
grep -A 5 postgres docker-compose.yml
```

### Network Access Issues

**Symptoms**: Services can't communicate

**Solutions**:

```bash
# Check Docker networks
docker network ls

# Inspect network
docker network inspect retail_analytics_default
```

## 📋 Diagnostic Commands

### System Diagnostics

```bash
# Check disk space
df -h

# Check memory usage
free -h

# Check CPU usage
top -n 1

# Check Docker resources
docker system df
```

### Application Diagnostics

```bash
# View all logs
docker-compose logs

# Follow logs in real-time
docker-compose logs -f

# Check container resource usage
docker stats
```

### Network Diagnostics

```bash
# Test connectivity
telnet localhost 5432
telnet localhost 9092

# Check open ports
netstat -tlnp | grep :5432
```

## 🚨 Emergency Procedures

### Service Down

1. Check service status: `docker-compose ps`
2. View logs: `docker-compose logs <service>`
3. Restart service: `docker-compose restart <service>`
4. If restart fails, rebuild: `docker-compose up --build -d <service>`

### Data Loss

1. Check backups
2. Restore from backup if available
3. Recreate data pipeline
4. Verify data integrity

### Complete System Failure

1. Stop all services: `docker-compose down`
2. Backup important data
3. Reset system: `docker-compose down -v`
4. Rebuild: `docker-compose up --build -d`
5. Restore configurations

## 📞 Getting Help

### Debug Information

When reporting issues, include:

```bash
# System information
uname -a
docker --version
docker-compose --version

# Service status
docker-compose ps

# Recent logs
docker-compose logs --tail=100
```

### Support Resources

1. Check this troubleshooting guide
2. Review the main README.md
3. Check GitHub issues
4. Contact the development team

## 🔄 Maintenance Tasks

### Regular Maintenance

```bash
# Update Docker images
docker-compose pull

# Clean up unused resources
docker system prune -a

# Backup database
docker exec postgres pg_dump -U retail_user retail_analytics > backup.sql
```

### Monitoring Setup

```bash
# Enable Docker metrics
echo '{
  "metrics-addr": "0.0.0.0:9323",
  "experimental": true
}' | sudo tee /etc/docker/daemon.json

# Restart Docker
sudo systemctl restart docker
```
