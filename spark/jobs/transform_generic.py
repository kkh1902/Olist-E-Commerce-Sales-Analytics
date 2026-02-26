"""
Generic CSV to Parquet Transform (No Partition)
================================================

This script transforms any CSV file to Parquet format without partitioning.
Used for dimension tables and small fact tables where partitioning is unnecessary.

Usage:
    spark-submit transform_generic.py <dataset_name> <csv_filename>

Example:
    spark-submit transform_generic.py customers olist_customers_dataset.csv
"""

import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# GCS paths
GCS_BUCKET = "olist-ecommerce-pipeline-ecommerce-data"
RAW_PATH = f"gs://{GCS_BUCKET}/raw/"
TEMP_PATH = f"gs://{GCS_BUCKET}/temp/"


def initialize_spark(app_name: str):
    """Initialize Spark session with GCS support"""
    logger.info(f"Initializing Spark session: {app_name}")

    cred_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS', '/cred/ecommerse-sa.json')
    logger.info(f"Using credentials from: {cred_path}")

    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars", "/opt/spark/jars/gcs-connector-hadoop3-latest.jar") \
        .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem") \
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS") \
        .config("spark.hadoop.google.cloud.auth.service.account.enable", "true") \
        .config("spark.hadoop.google.cloud.auth.service.account.json.keyfile", cred_path) \
        .getOrCreate()

    logger.info("✅ Spark session initialized")
    return spark


def transform_to_parquet(spark, dataset_name: str, csv_filename: str):
    """
    Transform CSV to Parquet without partitioning

    Args:
        spark: SparkSession
        dataset_name: Name of the dataset (e.g., 'customers', 'products')
        csv_filename: CSV filename in GCS raw/ (e.g., 'olist_customers_dataset.csv')
    """
    csv_path = f"{RAW_PATH}{csv_filename}"
    output_path = f"{TEMP_PATH}{dataset_name}/"

    logger.info("=" * 60)
    logger.info(f"Starting CSV to Parquet transformation: {dataset_name}")
    logger.info("=" * 60)
    logger.info(f"Input:  {csv_path}")
    logger.info(f"Output: {output_path}")

    # Read CSV
    logger.info("Reading CSV file...")
    df = spark.read.csv(
        csv_path,
        header=True,
        inferSchema=True
    )

    row_count = df.count()
    logger.info(f"✅ Loaded {row_count:,} rows")
    logger.info(f"Schema: {df.columns}")

    # Show sample
    logger.info("Sample data:")
    df.show(5, truncate=False)

    # Write to Parquet (no partition)
    logger.info(f"Writing to Parquet: {output_path}")
    df.write.mode("overwrite").parquet(output_path)

    logger.info("=" * 60)
    logger.info(f"✅ Successfully transformed {dataset_name}")
    logger.info(f"   Rows: {row_count:,}")
    logger.info(f"   Output: {output_path}")
    logger.info("=" * 60)


def main():
    """Main execution"""
    if len(sys.argv) != 3:
        logger.error("Usage: transform_generic.py <dataset_name> <csv_filename>")
        logger.error("Example: transform_generic.py customers olist_customers_dataset.csv")
        sys.exit(1)

    dataset_name = sys.argv[1]
    csv_filename = sys.argv[2]

    logger.info(f"Dataset: {dataset_name}")
    logger.info(f"CSV File: {csv_filename}")

    try:
        # Initialize Spark
        spark = initialize_spark(f"CSV_to_Parquet_{dataset_name}")

        # Transform
        transform_to_parquet(spark, dataset_name, csv_filename)

        # Stop Spark
        spark.stop()
        logger.info("✅ Job completed successfully")
        sys.exit(0)

    except Exception as e:
        logger.error(f"❌ Job failed: {str(e)}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
