"""
GCP task builders for Airflow DAGs.

This module provides functions to create pre-configured GCP tasks
for credentials management and storage operations.
"""

from functools import partial

from airflow.providers.standard.operators.python import PythonOperator
from airflow.task.trigger_rule import TriggerRule

from common.gcp.credentials import prepare_gcp_credentials, cleanup_credentials
from common.gcp.storage import move_temp_to_processed, cleanup_temp_directory


def create_prepare_credentials_task(
    task_id: str = 'prepare_credentials',
    gcp_conn_id: str = 'google_cloud_default',
    tmp_cred_path: str = '/tmp/gcp_credentials.json',
    **kwargs
) -> PythonOperator:
    """
    Create a task to prepare GCP credentials from Airflow Connection.

    Args:
        task_id: Task ID (default: 'prepare_credentials')
        gcp_conn_id: Airflow connection ID for GCP
        tmp_cred_path: Path for temporary credential file
        **kwargs: Additional arguments passed to PythonOperator

    Returns:
        PythonOperator that prepares credentials and stores path in XCom

    XCom Push:
        cred_path: Path to the credentials file
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=partial(
            prepare_gcp_credentials,
            gcp_conn_id=gcp_conn_id,
            tmp_cred_path=tmp_cred_path
        ),
        **kwargs
    )


def create_cleanup_credentials_task(
    task_id: str = 'cleanup_credentials',
    **kwargs
) -> PythonOperator:
    """
    Create a task to cleanup temporary GCP credentials.

    Args:
        task_id: Task ID (default: 'cleanup_credentials')
        **kwargs: Additional arguments passed to PythonOperator

    Returns:
        PythonOperator that cleans up temporary credentials

    Note:
        Should be run with trigger_rule=TriggerRule.ALL_DONE to ensure
        cleanup happens regardless of success or failure.
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=cleanup_credentials,
        trigger_rule=TriggerRule.ALL_DONE,
        **kwargs
    )


def create_move_to_processed_task(
    task_id: str,
    dataset: str,
    gcp_conn_id: str,
    bucket_name: str,
    **kwargs
) -> PythonOperator:
    """
    Create a task to move files from temp/ to processed/ directory.

    Args:
        task_id: Task ID
        dataset: Dataset name (e.g., 'orders', 'customers')
        gcp_conn_id: Airflow connection ID for GCP
        bucket_name: GCS bucket name
        **kwargs: Additional arguments passed to PythonOperator

    Returns:
        PythonOperator that moves files from temp/ to processed/
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=partial(
            move_temp_to_processed,
            gcp_conn_id=gcp_conn_id,
            bucket_name=bucket_name,
            dataset=dataset
        ),
        **kwargs
    )


def create_cleanup_temp_task(
    task_id: str,
    dataset: str,
    gcp_conn_id: str,
    bucket_name: str,
    **kwargs
) -> PythonOperator:
    """
    Create a task to cleanup temp/ directory.

    Args:
        task_id: Task ID
        dataset: Dataset name (e.g., 'orders', 'customers')
        gcp_conn_id: Airflow connection ID for GCP
        bucket_name: GCS bucket name
        **kwargs: Additional arguments passed to PythonOperator

    Returns:
        PythonOperator that cleans up temp/ directory

    Note:
        Should be run with trigger_rule=TriggerRule.ALL_SUCCESS to only
        cleanup after successful processing.
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=partial(
            cleanup_temp_directory,
            gcp_conn_id=gcp_conn_id,
            bucket_name=bucket_name,
            dataset=dataset
        ),
        trigger_rule=TriggerRule.ALL_SUCCESS,
        **kwargs
    )
