import os
import subprocess
import time
from datetime import datetime
from pathlib import Path

from dagster import (
    asset,
    AssetExecutionContext,
    AssetIn,
    define_asset_job,
    load_assets_from_package_module,
    repository,
    ScheduleDefinition,
    Definitions,
    op,
    job,
    graph,
    DailyPartitionsDefinition,
)
from dagster_dbt import dbt_assets, DbtCliResource


# Define dbt project path
DBT_PROJECT_DIR = Path("/workspaces/codespaces-blank/retail_analytics_dbt")


# dbt assets - commented out due to file system issues
# dbt_assets = load_assets_from_dbt_project(
#     project_dir=DBT_PROJECT_DIR,
#     profiles_dir=DBT_PROJECT_DIR,
#     key_prefix="retail_analytics",
# )


@asset(
    description="Raw transaction data from the real-time pipeline",
    group_name="data_sources",
)
def raw_transactions(context: AssetExecutionContext):
    """Represents the raw transactions table as a data source"""
    context.log.info("Raw transactions data source asset")
    # This is a source asset - no computation needed
    return "raw_transactions_table"


@asset(
    description="Simulate retail transaction data generation",
    group_name="data_simulation",
)
def data_simulation(context: AssetExecutionContext):
    """Run the data simulator to generate sample transactions"""
    context.log.info("Starting data simulation...")

    try:
        # Run data simulator
        result = subprocess.run(
            ["python", "/workspaces/codespaces-blank/data_simulator.py"],
            capture_output=True,
            text=True,
            timeout=30  # 30 second timeout
        )

        if result.returncode == 0:
            context.log.info("Data simulation completed successfully")
            context.log.info(f"Output: {result.stdout}")
        else:
            context.log.error(f"Data simulation failed: {result.stderr}")
            raise Exception(f"Data simulation failed: {result.stderr}")

    except subprocess.TimeoutExpired:
        context.log.warning("Data simulation timed out - this is normal for continuous processes")
    except Exception as e:
        context.log.error(f"Error in data simulation: {str(e)}")
        raise

    return "simulation_complete"


@asset(
    description="Process streaming data with Spark",
    group_name="data_processing",
)
def spark_processing(context: AssetExecutionContext, data_simulation):
    """Run Spark streaming processing"""
    context.log.info("Starting Spark processing...")

    try:
        # Run simple processor
        result = subprocess.run(
            ["python", "/workspaces/codespaces-blank/simple_processor.py"],
            capture_output=True,
            text=True,
            timeout=60  # 60 second timeout
        )

        if result.returncode == 0:
            context.log.info("Spark processing completed successfully")
        else:
            context.log.error(f"Spark processing failed: {result.stderr}")
            raise Exception(f"Spark processing failed: {result.stderr}")

    except subprocess.TimeoutExpired:
        context.log.warning("Spark processing timed out")
    except Exception as e:
        context.log.error(f"Error in Spark processing: {str(e)}")
        raise

    return "processing_complete"


@asset(
    description="Run dbt transformations on processed data",
    group_name="data_transformation",
)
def dbt_transformation(context: AssetExecutionContext, spark_processing):
    """Execute dbt models to transform data"""
    context.log.info("Starting dbt transformation...")

    try:
        # Change to dbt project directory
        os.chdir(DBT_PROJECT_DIR)

        # Run dbt models
        result = subprocess.run(
            ["dbt", "run"],
            capture_output=True,
            text=True,
            timeout=300  # 5 minute timeout
        )

        if result.returncode == 0:
            context.log.info("dbt transformation completed successfully")
            context.log.info(f"dbt output: {result.stdout}")
        else:
            context.log.error(f"dbt transformation failed: {result.stderr}")
            raise Exception(f"dbt transformation failed: {result.stderr}")

    except subprocess.TimeoutExpired:
        context.log.error("dbt transformation timed out")
        raise
    except Exception as e:
        context.log.error(f"Error in dbt transformation: {str(e)}")
        raise

    return "transformation_complete"


@asset(
    description="Validate data quality and pipeline health",
    group_name="monitoring",
)
def data_quality_checks(context: AssetExecutionContext, dbt_transformation):
    """Run data quality checks and validations"""
    context.log.info("Running data quality checks...")

    try:
        # Check if tables have data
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

        context.log.info(f"Data quality check results:")
        context.log.info(f"  Raw transactions: {raw_count}")
        context.log.info(f"  Product analytics: {product_count}")
        context.log.info(f"  User analytics: {user_count}")

        if raw_count == 0:
            context.log.warning("No raw transactions found - pipeline may not be running")
        if product_count == 0 or user_count == 0:
            context.log.warning("Analytics tables are empty - check dbt transformations")

        return {
            "raw_transactions": raw_count,
            "product_analytics": product_count,
            "user_analytics": user_count,
            "timestamp": datetime.now().isoformat()
        }

    except Exception as e:
        context.log.error(f"Data quality check failed: {str(e)}")
        raise


# Define jobs
retail_pipeline_job = define_asset_job(
    name="retail_pipeline_job",
    selection=[
        "raw_transactions",
        "data_simulation",
        "spark_processing",
        "dbt_transformation",
        "data_quality_checks"
    ],
)

# Define schedules
daily_pipeline_schedule = ScheduleDefinition(
    job=retail_pipeline_job,
    cron_schedule="0 6 * * *",  # Run daily at 6 AM
    name="daily_retail_pipeline",
)

# Define resources
dbt_resource = DbtCliResource(
    project_dir=str(DBT_PROJECT_DIR),
    profiles_dir=str(DBT_PROJECT_DIR),
)

# Define repository
@repository
def retail_analytics_repository():
    return [
        # Assets
        raw_transactions,
        data_simulation,
        spark_processing,
        dbt_transformation,
        data_quality_checks,
        # *dbt_assets,

        # Jobs
        retail_pipeline_job,

        # Schedules
        daily_pipeline_schedule,

        # Resources should not be in repository list
        # dbt_resource,
    ]


# For local development
defs = Definitions(
    assets=[
        raw_transactions,
        data_simulation,
        spark_processing,
        dbt_transformation,
        data_quality_checks,
        # *dbt_assets,
    ],
    jobs=[retail_pipeline_job],
    schedules=[daily_pipeline_schedule],
    resources={"dbt": dbt_resource},
)