# Retail Analytics dbt Project

A comprehensive data transformation pipeline for retail analytics using dbt (Data Build Tool) that transforms raw transaction data into business-ready analytics tables.

## 🏗️ **Architecture Overview**

```
Raw Transactions → Staging → Intermediate → Analytics
     ↓              ↓           ↓           ↓
 PostgreSQL → dbt Views → dbt Views → dbt Tables
```

## 📊 **Data Flow**

1. **Raw Data**: Transaction data from real-time Kafka pipeline
2. **Staging**: Direct source data ingestion with proper typing
3. **Intermediate**: Data cleaning, validation, and enrichment
4. **Analytics**: Business-ready tables with KPIs and aggregations

## 📁 **Project Structure**

```
retail_analytics_dbt/
├── models/
│   ├── staging/
│   │   ├── sources.yml          # Source table definitions
│   │   └── stg_raw_transactions.sql  # Raw transaction staging
│   ├── intermediate/
│   │   └── int_cleaned_transactions.sql  # Cleaned & enriched data
│   └── analytics/
│       ├── product_performance.sql     # Product analytics & rankings
│       ├── user_analytics.sql          # Customer segmentation & metrics
│       └── daily_sales_summary.sql     # Time-series sales data
├── dbt_project.yml              # Project configuration
├── profiles.yml                 # Database connection settings
└── README.md                    # This file
```

## 🎯 **Models Overview**

### **Staging Models**

- **`stg_raw_transactions`**: Direct ingestion from PostgreSQL source tables
  - All raw transaction fields properly typed
  - Source data validation

### **Intermediate Models**

- **`int_cleaned_transactions`**: Data quality and enrichment layer
  - NULL value handling and data validation
  - Derived time fields (year, month, day, date)
  - Business rule enforcement

### **Analytics Models**

- **`product_performance`**: Product-level analytics

  - Total revenue and transaction counts
  - Price analysis (min, max, average)
  - Product rankings and performance metrics
  - Sales trends and velocity

- **`user_analytics`**: Customer analytics and segmentation

  - Customer lifetime value and spending patterns
  - Purchase frequency and recency analysis
  - Customer segmentation (High/Medium/Low Value)
  - Customer status (Active/Recent/Inactive)

- **`daily_sales_summary`**: Time-series sales analytics
  - Daily revenue and transaction metrics
  - Category-wise sales breakdown
  - Growth rate calculations
  - Rolling averages (7-day)

## 🚀 **Quick Start**

### **Prerequisites**

- Docker and Docker Compose
- Python 3.9+
- dbt-core and dbt-postgres

### **Setup**

1. **Start the data pipeline:**

   ```bash
   docker-compose up -d
   ```

2. **Run data simulator:**

   ```bash
   python data_simulator.py
   ```

3. **Run dbt transformations:**

   ```bash
   # Navigate to dbt project
   cd retail_analytics_dbt

   # Run all models
   dbt run

   # Run tests
   dbt test
   ```

### **Database Connection**

The project connects to PostgreSQL running in Docker:

- **Host**: localhost
- **Port**: 5432
- **Database**: retail_analytics
- **User**: retail_user
- **Password**: retail_password

## 📈 **Business Value**

### **Product Insights**

- Top-performing products by revenue
- Price optimization opportunities
- Product category performance
- Sales velocity and trends

### **Customer Analytics**

- Customer segmentation and targeting
- Lifetime value analysis
- Churn risk identification
- Purchase behavior patterns

### **Sales Performance**

- Daily/weekly sales trends
- Revenue growth analysis
- Category-wise performance
- Rolling average calculations

## 🔧 **Key Features**

### **Data Quality**

- Comprehensive NULL handling
- Data type validation
- Business rule enforcement
- Duplicate prevention

### **Scalability**

- Incremental model updates
- Efficient query optimization
- Modular architecture
- Easy to extend

### **Analytics Ready**

- Pre-aggregated metrics
- Time-series analysis
- Customer segmentation
- Performance rankings

## 📋 **Available Commands**

```bash
# Run specific model layers
dbt run --models staging          # Run staging models only
dbt run --models intermediate     # Run intermediate models only
dbt run --models analytics        # Run analytics models only

# Run with selectors
dbt run --select product_performance  # Run specific model
dbt run --select tag:staging         # Run models with specific tag

# Testing
dbt test                           # Run all tests
dbt test --models staging          # Test specific layer

# Documentation
dbt docs generate                  # Generate documentation
dbt docs serve                     # Serve documentation locally

# Debugging
dbt debug                          # Test connection and configuration
dbt compile                        # Compile models without running
```

## 🎯 **Sample Queries**

### **Top Products by Revenue**

```sql
SELECT
    product_name,
    product_category,
    total_revenue,
    revenue_rank
FROM analytics.product_performance
ORDER BY total_revenue DESC
LIMIT 10;
```

### **Customer Segmentation**

```sql
SELECT
    customer_segment,
    COUNT(*) as customer_count,
    AVG(total_spent) as avg_lifetime_value,
    AVG(transaction_count) as avg_purchase_frequency
FROM analytics.user_analytics
GROUP BY customer_segment
ORDER BY avg_lifetime_value DESC;
```

### **Daily Sales Trends**

```sql
SELECT
    transaction_date,
    daily_revenue,
    revenue_change_percent,
    rolling_7day_avg_revenue
FROM analytics.daily_sales_summary
ORDER BY transaction_date DESC
LIMIT 30;
```

## 🔄 **Integration with Pipeline**

This dbt project is part of a complete real-time retail analytics pipeline:

1. **Data Simulation** → Kafka → **Real-Time Processing** → PostgreSQL → **dbt Transformations** → Analytics
2. **Dagster Orchestration** → Scheduled execution and monitoring
3. **Visualization** → Dashboards and reporting

## 📚 **Resources**

- [dbt Documentation](https://docs.getdbt.com/docs/introduction)
- [dbt Best Practices](https://docs.getdbt.com/guides/best-practices)
- [Analytics Engineering Guide](https://www.getdbt.com/analytics-engineering)

## 🤝 **Contributing**

1. Follow dbt best practices for model development
2. Add appropriate tests for new models
3. Update documentation for new features
4. Ensure data quality checks are in place

## 📄 **License**

This project is part of the retail analytics pipeline learning series.
