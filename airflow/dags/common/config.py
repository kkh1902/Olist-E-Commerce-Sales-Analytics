"""
Centralized configuration management for Airflow DAGs.

This module provides a Config class that loads and validates
environment variables used across multiple DAGs.
"""

import os
from dataclasses import dataclass, field
from typing import Optional, List, Dict


@dataclass
class DatasetConfig:
    """
    Configuration for a single dataset.

    Attributes:
        name: Dataset name (e.g., 'orders', 'customers')
        needs_partition: Whether to partition by year/month
        csv_filename: CSV filename in GCS raw/ directory
    """
    name: str
    needs_partition: bool
    csv_filename: str


@dataclass
class Config:
    """
    Configuration for GCS and Spark DAGs.

    Attributes:
        gcs_bucket: GCS bucket name for data storage
        gcp_conn_id: Airflow connection ID for GCP
        spark_jobs_path: Path to Spark job scripts on host
        cred_path: Path to credentials directory on host
        tmp_cred_path: Path for temporary credential files
        slack_webhook_url: Slack webhook URL for notifications (optional)
        datasets: List of datasets to process
    """
    gcs_bucket: str
    gcp_conn_id: str
    spark_jobs_path: str
    cred_path: str
    tmp_cred_path: str
    slack_webhook_url: Optional[str] = None
    datasets: List[DatasetConfig] = field(default_factory=list)

    @classmethod
    def from_env(cls) -> 'Config':
        """
        Load configuration from environment variables.

        Returns:
            Config: Configuration instance with values from environment

        Environment Variables:
            GCS_BUCKET: GCS bucket name (default: olist-ecommerce-pipeline-ecommerce-data)
            GCP_CONN_ID: Airflow connection ID (default: google_cloud_default)
            SPARK_JOBS_PATH: Path to Spark jobs (default: /home/pc/dev/fin/ecommerce-pipeline/spark/jobs)
            CRED_PATH: Path to credentials directory (default: /home/pc/dev/fin/ecommerce-pipeline/cred)
            TMP_CRED_PATH: Temp credentials path (default: /tmp/gcp_credentials.json)
            SLACK_WEBHOOK_URL: Slack webhook URL (optional)
        """
        # Define datasets to process
        datasets = [
            # Fact table with partition (time-based queries)
            DatasetConfig(
                name='orders',
                needs_partition=True,
                csv_filename='olist_orders_dataset.csv'
            ),
            # Dimension & small fact tables (parquet only, no partition)
            DatasetConfig(
                name='order_items',
                needs_partition=False,
                csv_filename='olist_order_items_dataset.csv'
            ),
            DatasetConfig(
                name='customers',
                needs_partition=False,
                csv_filename='olist_customers_dataset.csv'
            ),
            DatasetConfig(
                name='products',
                needs_partition=False,
                csv_filename='olist_products_dataset.csv'
            ),
            DatasetConfig(
                name='sellers',
                needs_partition=False,
                csv_filename='olist_sellers_dataset.csv'
            ),
            DatasetConfig(
                name='geolocation',
                needs_partition=False,
                csv_filename='olist_geolocation_dataset.csv'
            ),
            DatasetConfig(
                name='order_payments',
                needs_partition=False,
                csv_filename='olist_order_payments_dataset.csv'
            ),
            DatasetConfig(
                name='order_reviews',
                needs_partition=False,
                csv_filename='olist_order_reviews_dataset.csv'
            ),
            # Note: category_translation is handled as dbt seed (CSV)
        ]

        return cls(
            gcs_bucket=os.getenv("GCS_BUCKET", "olist-ecommerce-pipeline-ecommerce-data"),
            gcp_conn_id=os.getenv("GCP_CONN_ID", "google_cloud_default"),
            spark_jobs_path=os.getenv("SPARK_JOBS_PATH", "/home/pc/dev/fin/ecommerce-pipeline/spark/jobs"),
            cred_path=os.getenv("CRED_PATH", "/home/pc/dev/fin/ecommerce-pipeline/cred"),
            tmp_cred_path=os.getenv("TMP_CRED_PATH", "/tmp/gcp_credentials.json"),
            slack_webhook_url=os.getenv("SLACK_WEBHOOK_URL", ""),
            datasets=datasets,
        )

    def validate(self) -> None:
        """
        Validate that required configuration values are set.

        Raises:
            ValueError: If required configuration is missing or invalid
        """
        if not self.gcs_bucket:
            raise ValueError("GCS_BUCKET is required")
        if not self.gcp_conn_id:
            raise ValueError("GCP_CONN_ID is required")
        if not self.spark_jobs_path:
            raise ValueError("SPARK_JOBS_PATH is required")
