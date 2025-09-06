#!/usr/bin/env python3

"""
Manual pipeline runner for testing our retail analytics orchestration
"""

import sys
import os
import subprocess
import time
from pathlib import Path

# Add the orchestration module to path
sys.path.append('/workspaces/codespaces-blank/retail_analytics_orchestration')

def run_data_simulation():
    """Run the data simulation"""
    print("🚀 Starting data simulation...")
    try:
        # Run data simulator with specific duration
        result = subprocess.run(
            ["python", "/workspaces/codespaces-blank/data_simulator.py", "--duration", "25"],
            capture_output=True,
            text=True,
            timeout=30  # 30 second timeout
        )
        if result.returncode == 0:
            print("✅ Data simulation completed")
            return True
        else:
            print(f"❌ Data simulation failed: {result.stderr}")
            return False
    except Exception as e:
        print(f"❌ Error in data simulation: {str(e)}")
        return False

def run_spark_processing():
    """Run the Spark processing"""
    print("⚡ Starting Spark processing...")
    try:
        result = subprocess.run(
            ["python", "/workspaces/codespaces-blank/simple_processor.py", "--duration", "60"],
            capture_output=True,
            text=True,
            timeout=90  # 90 second timeout to allow more time for processing
        )
        if result.returncode == 0:
            print("✅ Spark processing completed")
            return True
        else:
            print(f"❌ Spark processing failed: {result.stderr}")
            return False
    except Exception as e:
        print(f"❌ Error in Spark processing: {str(e)}")
        return False

def run_dbt_transformation():
    """Run the dbt transformation"""
    print("🔄 Starting dbt transformation...")
    try:
        os.chdir("/workspaces/codespaces-blank/retail_analytics_dbt")
        result = subprocess.run(
            ["dbt", "run"],
            capture_output=True,
            text=True,
            timeout=300
        )
        if result.returncode == 0:
            print("✅ dbt transformation completed")
            return True
        else:
            print(f"❌ dbt transformation failed: {result.stderr}")
            return False
    except Exception as e:
        print(f"❌ Error in dbt transformation: {str(e)}")
        return False

def run_data_quality_checks():
    """Run data quality checks"""
    print("🔍 Running data quality checks...")
    try:
        import psycopg2

        conn = psycopg2.connect(
            host='localhost',
            port=5432,
            database='retail_analytics',
            user='retail_user',
            password='retail_password'
        )

        cursor = conn.cursor()

        # Check raw transactions
        cursor.execute("SELECT COUNT(*) FROM raw_transactions")
        result = cursor.fetchone()
        raw_count = result[0] if result else 0

        # Check analytics tables
        cursor.execute("SELECT COUNT(*) FROM public_analytics.product_performance")
        result = cursor.fetchone()
        product_count = result[0] if result else 0

        cursor.execute("SELECT COUNT(*) FROM public_analytics.user_analytics")
        result = cursor.fetchone()
        user_count = result[0] if result else 0

        cursor.close()
        conn.close()

        print("📊 Data quality check results:")
        print(f"  Raw transactions: {raw_count}")
        print(f"  Product analytics: {product_count}")
        print(f"  User analytics: {user_count}")

        return True

    except Exception as e:
        print(f"❌ Data quality check failed: {str(e)}")
        return False

def main():
    """Run the complete pipeline"""
    print("🎯 Starting Retail Analytics Pipeline Orchestration")
    print("=" * 50)

    # Step 1: Data Simulation
    if not run_data_simulation():
        print("❌ Pipeline failed at data simulation")
        return False

    time.sleep(2)  # Brief pause

    # Step 2: Spark Processing
    if not run_spark_processing():
        print("❌ Pipeline failed at Spark processing")
        return False

    time.sleep(2)  # Brief pause

    # Step 3: dbt Transformation
    if not run_dbt_transformation():
        print("❌ Pipeline failed at dbt transformation")
        return False

    time.sleep(2)  # Brief pause

    # Step 4: Data Quality Checks
    if not run_data_quality_checks():
        print("❌ Pipeline failed at data quality checks")
        return False

    print("=" * 50)
    print("🎉 Pipeline completed successfully!")
    return True

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
