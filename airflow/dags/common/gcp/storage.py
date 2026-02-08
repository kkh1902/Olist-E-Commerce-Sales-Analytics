"""
GCS storage operations for Airflow DAGs.

This module provides utilities for managing files in Google Cloud Storage,
including moving files between directories and cleanup operations.
"""

import logging
from typing import List

from airflow.providers.google.cloud.hooks.gcs import GCSHook

logger = logging.getLogger(__name__)


class GCSManager:
    """
    Manager for GCS storage operations.

    This class provides high-level operations for managing files in GCS buckets.
    """

    def __init__(self, gcp_conn_id: str, bucket_name: str):
        """
        Initialize GCS manager.

        Args:
            gcp_conn_id: Airflow connection ID for GCP
            bucket_name: GCS bucket name
        """
        self.gcp_conn_id = gcp_conn_id
        self.bucket_name = bucket_name
        self._hook = None
        self._client = None
        self._bucket = None

    @property
    def hook(self) -> GCSHook:
        """Lazy-load GCS hook."""
        if self._hook is None:
            self._hook = GCSHook(gcp_conn_id=self.gcp_conn_id)
        return self._hook

    @property
    def client(self):
        """Lazy-load GCS client."""
        if self._client is None:
            self._client = self.hook.get_conn()
        return self._client

    @property
    def bucket(self):
        """Lazy-load GCS bucket."""
        if self._bucket is None:
            self._bucket = self.client.bucket(self.bucket_name)
        return self._bucket

    def list_files(self, prefix: str) -> List[str]:
        """
        List files in GCS with given prefix.

        Args:
            prefix: GCS prefix (e.g., 'temp/orders/')

        Returns:
            List of file names (excludes directories)
        """
        blobs = list(self.bucket.list_blobs(prefix=prefix))
        files = [blob.name for blob in blobs if not blob.name.endswith('/')]
        logger.info(f"Found {len(files)} files with prefix: {prefix}")
        return files

    def move_directory(self, source_prefix: str, dest_prefix: str) -> int:
        """
        Move all files from source directory to destination directory.

        Args:
            source_prefix: Source prefix (e.g., 'temp/orders/')
            dest_prefix: Destination prefix (e.g., 'processed/orders/')

        Returns:
            Number of files moved

        Note:
            This operation copies then deletes (GCS doesn't have native move)
        """
        logger.info(f"Moving files: {source_prefix} → {dest_prefix}")

        blobs = list(self.bucket.list_blobs(prefix=source_prefix))

        if not blobs:
            logger.warning(f"No files found with prefix: {source_prefix}")
            return 0

        moved_count = 0

        for blob in blobs:
            # Skip directories
            if blob.name.endswith('/'):
                continue

            source_name = blob.name
            dest_name = source_name.replace(source_prefix, dest_prefix, 1)

            logger.info(f"Moving: {source_name} → {dest_name}")

            # Copy to destination
            self.bucket.copy_blob(blob, self.bucket, dest_name)

            # Delete source
            blob.delete()

            moved_count += 1

        logger.info(f"✅ Moved {moved_count} files")
        return moved_count

    def cleanup_directory(self, prefix: str) -> int:
        """
        Delete all files with given prefix.

        Args:
            prefix: GCS prefix (e.g., 'temp/orders/')

        Returns:
            Number of files deleted
        """
        logger.info(f"Cleaning up directory: {prefix}")

        blobs = list(self.bucket.list_blobs(prefix=prefix))

        if not blobs:
            logger.info(f"Directory already clean: {prefix}")
            return 0

        deleted_count = 0

        for blob in blobs:
            # Skip directories
            if not blob.name.endswith('/'):
                blob.delete()
                logger.info(f"Deleted: {blob.name}")
                deleted_count += 1

        logger.info(f"✅ Deleted {deleted_count} files")
        return deleted_count


def move_temp_to_processed(gcp_conn_id: str, bucket_name: str, dataset: str, **context) -> None:
    """
    Move files from temp/ to processed/ directory for a dataset.

    This is a convenience function for use in PythonOperator.

    Args:
        gcp_conn_id: Airflow connection ID for GCP
        bucket_name: GCS bucket name
        dataset: Dataset name (e.g., 'orders', 'customers')
        **context: Airflow context
    """
    manager = GCSManager(gcp_conn_id, bucket_name)
    source_prefix = f"temp/{dataset}/"
    dest_prefix = f"processed/{dataset}/"
    manager.move_directory(source_prefix, dest_prefix)


def cleanup_temp_directory(gcp_conn_id: str, bucket_name: str, dataset: str, **context) -> None:
    """
    Clean up temp/ directory for a dataset.

    This is a convenience function for use in PythonOperator.

    Args:
        gcp_conn_id: Airflow connection ID for GCP
        bucket_name: GCS bucket name
        dataset: Dataset name (e.g., 'orders', 'customers')
        **context: Airflow context
    """
    manager = GCSManager(gcp_conn_id, bucket_name)
    prefix = f"temp/{dataset}/"
    manager.cleanup_directory(prefix)
