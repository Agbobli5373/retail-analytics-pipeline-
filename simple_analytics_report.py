#!/usr/bin/env python3
"""
Simple Retail Analytics Report Script
Tests data loading and generates basic analytics report
"""

import pandas as pd
import psycopg2
from datetime import datetime
import sys

# Database connection parameters
DB_CONFIG = {
    'host': 'localhost',
    'port': 5432,
    'database': 'retail_analytics',
    'user': 'retail_user',
    'password': 'retail_password'
}

def get_db_connection():
    """Establish database connection"""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        print("✅ Database connection established!")
        return conn
    except Exception as e:
        print(f"❌ Database connection failed: {e}")
        return None

def load_analytics_data():
    """Load all analytics data from database with correct column names"""
    conn = get_db_connection()
    if not conn:
        return None

    data = {}

    try:
        # Load product performance data
        product_query = """
        SELECT * FROM public_analytics.product_performance
        ORDER BY total_revenue DESC
        """
        data['products'] = pd.read_sql(product_query, conn)
        print(f"📦 Loaded {len(data['products'])} product records")

        # Load user analytics data
        user_query = """
        SELECT * FROM public_analytics.user_analytics
        ORDER BY total_spent DESC
        """
        data['users'] = pd.read_sql(user_query, conn)
        print(f"👥 Loaded {len(data['users'])} user records")

        # Load daily sales summary
        sales_query = """
        SELECT * FROM public_analytics.daily_sales_summary
        ORDER BY transaction_date
        """
        data['daily_sales'] = pd.read_sql(sales_query, conn)
        print(f"📈 Loaded {len(data['daily_sales'])} daily sales records")

        # Load raw transactions for additional analysis
        raw_query = """
        SELECT
            transaction_id,
            user_name,
            user_location,
            product_name,
            product_category,
            quantity,
            unit_price,
            total_amount,
            payment_method,
            timestamp::date as date,
            timestamp
        FROM raw_transactions
        ORDER BY timestamp DESC
        LIMIT 10000
        """
        data['raw_transactions'] = pd.read_sql(raw_query, conn)
        print(f"🔄 Loaded {len(data['raw_transactions'])} recent transactions")

    except Exception as e:
        print(f"❌ Error loading data: {e}")
        return None
    finally:
        conn.close()

    return data

def generate_report(analytics_data):
    """Generate a simple analytics report"""
    if not analytics_data:
        print("❌ No data available for report generation")
        return

    print("\n" + "="*60)
    print("🏪 RETAIL ANALYTICS REPORT")
    print("="*60)

    # Overall metrics
    products = analytics_data['products']
    users = analytics_data['users']
    daily_sales = analytics_data['daily_sales']

    total_revenue = products['total_revenue'].sum()
    total_transactions = products['total_transactions'].sum()
    unique_products = len(products)
    unique_users = len(users)

    print("\n📈 OVERALL METRICS:")
    print(f"  💰 Total Revenue: ${total_revenue:,.2f}")
    print(f"  🛒 Total Transactions: {total_transactions:,}")
    print(f"  📦 Unique Products: {unique_products}")
    print(f"  👥 Unique Customers: {unique_users}")
    print(f"  💵 Average Order Value: ${total_revenue/total_transactions:.2f}")

    print("\n📊 TOP PRODUCTS:")
    top_products = products.head(5)
    for idx, row in top_products.iterrows():
        print(f"  {idx+1}. {row['product_name']} - ${row['total_revenue']:,.2f} ({row['total_transactions']} sales)")

    print("\n👥 TOP CUSTOMERS:")
    top_customers = users.head(5)
    for idx, row in top_customers.iterrows():
        print(f"  {idx+1}. {row['user_name']} - ${row['total_spent']:,.2f} ({row['total_transactions']} purchases)")

    print("\n📅 SALES TREND:")
    if len(daily_sales) > 0:
        print(f"  📊 Days with data: {len(daily_sales)}")
        print(f"  📈 Best day: {daily_sales.loc[daily_sales['daily_revenue'].idxmax(), 'transaction_date']} (${daily_sales['daily_revenue'].max():,.2f})")
        print(f"  📉 Slowest day: {daily_sales.loc[daily_sales['daily_revenue'].idxmin(), 'transaction_date']} (${daily_sales['daily_revenue'].min():,.2f})")

    print("\n🏆 PRODUCT PERFORMANCE INSIGHTS:")
    print(f"  🥇 Best Seller: {top_products.iloc[0]['product_name']} (${top_products.iloc[0]['total_revenue']:,.2f})")
    print(f"  💰 Average Product Price: ${products['avg_transaction_value'].mean():.2f}")

    print("\n👥 CUSTOMER ANALYSIS INSIGHTS:")
    print(f"  🏆 Top Spender: {top_customers.iloc[0]['user_name']} (${top_customers.iloc[0]['total_spent']:,.2f})")
    print(f"  📊 Average Customer Spend: ${users['total_spent'].mean():.2f}")
    print(f"  🔄 Average Transactions per Customer: {users['total_transactions'].mean():.1f}")

    print("\n✅ REPORT GENERATED SUCCESSFULLY!")
    print(f"Generated at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

def main():
    """Main function to run the analytics report"""
    print("🔍 Loading analytics data from database...")

    analytics_data = load_analytics_data()

    if analytics_data:
        print("\n✅ All data loaded successfully!")
        print(f"📊 Available datasets: {list(analytics_data.keys())}")

        # Generate the report
        generate_report(analytics_data)
    else:
        print("\n❌ Failed to load data. Please ensure the pipeline has been run.")
        sys.exit(1)

if __name__ == "__main__":
    main()
