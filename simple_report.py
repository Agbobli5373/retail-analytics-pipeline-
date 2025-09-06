#!/usr/bin/env python3
"""
Simple Retail Analytics Report Generator
This script loads data from the analytics database and generates a basic report
"""

import pandas as pd
import psycopg2
from datetime import datetime
import matplotlib.pyplot as plt
import seaborn as sns

# Database configuration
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
    """Load all analytics data from database"""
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

    except Exception as e:
        print(f"❌ Error loading data: {e}")
        return None
    finally:
        conn.close()

    return data

def generate_report(data):
    """Generate a comprehensive analytics report"""
    print("\n" + "="*60)
    print("🏪 RETAIL ANALYTICS REPORT")
    print("="*60)

    # Overall metrics
    total_revenue = data['products']['total_revenue'].sum()
    total_transactions = data['products']['total_transactions'].sum()
    unique_products = len(data['products'])
    unique_users = len(data['users'])

    print("\n📈 OVERALL METRICS:")
    print(f"  💰 Total Revenue: ${total_revenue:,.2f}")
    print(f"  🛒 Total Transactions: {total_transactions:,}")
    print(f"  📦 Unique Products: {unique_products}")
    print(f"  👥 Unique Customers: {unique_users}")
    print(f"  💵 Average Order Value: ${total_revenue/total_transactions:.2f}")

    # Top Products
    print("\n📊 TOP PRODUCTS:")
    top_products = data['products'].head(5)
    for idx, row in top_products.iterrows():
        print(f"  {idx+1}. {row['product_name']} - ${row['total_revenue']:,.2f} ({row['total_transactions']} sales)")

    # Top Customers
    print("\n👥 TOP CUSTOMERS:")
    top_customers = data['users'].head(5)
    for idx, row in top_customers.iterrows():
        print(f"  {idx+1}. {row['user_name']} - ${row['total_spent']:,.2f} ({row['total_transactions']} purchases)")

    # Sales Trend
    if len(data['daily_sales']) > 0:
        print("\n📅 SALES TREND:")
        daily_sales = data['daily_sales']
        print(f"  📊 Days with data: {len(daily_sales)}")
        print(f"  📈 Best day: {daily_sales.loc[daily_sales['daily_revenue'].idxmax(), 'transaction_date']} (${daily_sales['daily_revenue'].max():,.2f})")
        print(f"  📉 Slowest day: {daily_sales.loc[daily_sales['daily_revenue'].idxmin(), 'transaction_date']} (${daily_sales['daily_revenue'].min():,.2f})")

    # Product Categories
    print("\n📂 PRODUCT CATEGORIES:")
    category_performance = data['products'].groupby('product_category')['total_revenue'].sum().sort_values(ascending=False)
    for idx, (category, revenue) in enumerate(category_performance.head(5).items()):
        print(f"  {idx+1}. {category} - ${revenue:,.2f}")

    # Customer Segments
    print("\n🎯 CUSTOMER SEGMENTS:")
    if 'customer_segment' in data['users'].columns:
        segment_dist = data['users']['customer_segment'].value_counts()
        for segment, count in segment_dist.items():
            print(f"  {segment}: {count} customers")

    print("\n✅ REPORT GENERATED SUCCESSFULLY!")
    return True

def create_simple_visualizations(data):
    """Create basic visualizations"""
    plt.style.use('seaborn-v0_8')
    sns.set_palette("husl")

    # Sales trend
    if len(data['daily_sales']) > 0:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15, 6))

        daily_sales = data['daily_sales']

        # Daily revenue
        ax1.plot(daily_sales['transaction_date'], daily_sales['daily_revenue'], marker='o', linewidth=2)
        ax1.set_title('Daily Sales Trend', fontsize=14, fontweight='bold')
        ax1.set_xlabel('Date')
        ax1.set_ylabel('Revenue ($)')
        ax1.tick_params(axis='x', rotation=45)
        ax1.grid(True, alpha=0.3)

        # Top products
        top_products = data['products'].head(10)
        ax2.barh(range(len(top_products)), top_products['total_revenue'])
        ax2.set_yticks(range(len(top_products)))
        ax2.set_yticklabels([p[:25] + '...' if len(p) > 25 else p for p in top_products['product_name']])
        ax2.set_title('Top 10 Products by Revenue', fontsize=14, fontweight='bold')
        ax2.set_xlabel('Revenue ($)')

        plt.tight_layout()
        plt.savefig('retail_analytics_report.png', dpi=300, bbox_inches='tight')
        print("📊 Visualizations saved as 'retail_analytics_report.png'")
        plt.show()

def main():
    """Main function"""
    print("🔍 Loading analytics data from database...")

    # Load data
    analytics_data = load_analytics_data()

    if analytics_data:
        print("\n✅ All data loaded successfully!")
        print(f"📊 Available datasets: {list(analytics_data.keys())}")

        # Generate report
        generate_report(analytics_data)

        # Create visualizations
        try:
            create_simple_visualizations(analytics_data)
        except Exception as e:
            print(f"⚠️  Visualization error: {e}")

    else:
        print("\n❌ Failed to load data. Please ensure the pipeline has been run.")
        print("   Run: python run_pipeline.py")

if __name__ == "__main__":
    main()
