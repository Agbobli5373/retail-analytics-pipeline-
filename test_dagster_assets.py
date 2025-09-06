#!/usr/bin/env python3

"""
Simple test script for our Dagster assets
"""

import sys
import os
sys.path.append('/workspaces/codespaces-blank/retail_analytics_orchestration')

try:
    from retail_analytics_orchestration.assets import (
        raw_transactions,
        data_simulation,
        spark_processing,
        dbt_transformation,
        data_quality_checks
    )
    print("✓ All assets imported successfully")

    # Test basic asset definitions
    print("✓ Assets defined:")
    print(f"  - raw_transactions: {raw_transactions}")
    print(f"  - data_simulation: {data_simulation}")
    print(f"  - spark_processing: {spark_processing}")
    print(f"  - dbt_transformation: {dbt_transformation}")
    print(f"  - data_quality_checks: {data_quality_checks}")

    print("\n✓ Dagster orchestration setup is working!")

except ImportError as e:
    print(f"✗ Import error: {e}")
    sys.exit(1)
except Exception as e:
    print(f"✗ Error: {e}")
    sys.exit(1)
