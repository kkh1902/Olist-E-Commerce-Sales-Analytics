"""
GCP credentials management for Airflow DAGs.

This module handles fetching credentials from Airflow Connections
and managing temporary credential files.
"""

import json
import logging
import os
from typing import Optional

from airflow.sdk.bases.hook import BaseHook

logger = logging.getLogger(__name__)


def prepare_gcp_credentials(gcp_conn_id: str, tmp_cred_path: str, **context) -> str:
    """
    Fetch GCP credentials from Airflow Connection and save to temporary file.

    Args:
        gcp_conn_id: Airflow connection ID for GCP
        tmp_cred_path: Path where temporary credentials file should be created
        **context: Airflow context (includes ti for XCom)

    Returns:
        str: Path to the credentials file

    Raises:
        ValueError: If credentials are not found in connection

    XCom Push:
        cred_path: Path to the created credentials file
    """
    logger.info(f"Fetching GCP credentials from connection: {gcp_conn_id}")

    try:
        conn = BaseHook.get_connection(gcp_conn_id)
        extra = conn.extra_dejson

        keyfile_dict = None

        # Try various possible key names in connection extra
        for key in ['keyfile_dict', 'extra__google_cloud_platform__keyfile_dict', 'key_path']:
            if key in extra and extra[key]:
                if key == 'key_path':
                    # If key_path exists, use it directly
                    logger.info(f"Using key_path from connection: {extra[key]}")
                    context['ti'].xcom_push(key='cred_path', value=extra[key])
                    return extra[key]
                else:
                    # If keyfile_dict, parse it
                    keyfile_dict = extra[key]
                    if isinstance(keyfile_dict, str):
                        keyfile_dict = json.loads(keyfile_dict)
                    break

        if not keyfile_dict:
            raise ValueError(
                f"No credentials found in connection {gcp_conn_id}. "
                "Please set 'keyfile_dict' or 'key_path' in connection extra."
            )

        # Save to temporary file
        logger.info(f"Writing credentials to: {tmp_cred_path}")
        os.makedirs(os.path.dirname(tmp_cred_path), exist_ok=True)

        with open(tmp_cred_path, 'w') as f:
            json.dump(keyfile_dict, f)

        # Set secure file permissions (owner read/write only)
        os.chmod(tmp_cred_path, 0o600)

        logger.info("✅ Credentials prepared successfully")

        # Store path in XCom for downstream tasks
        context['ti'].xcom_push(key='cred_path', value=tmp_cred_path)

        return tmp_cred_path

    except Exception as e:
        logger.error(f"❌ Failed to prepare credentials: {str(e)}")
        raise


def cleanup_credentials(**context) -> None:
    """
    Delete temporary credentials file (only if it's in /tmp/).

    This task should be run at the end of the DAG with trigger_rule=TriggerRule.ALL_DONE
    to ensure cleanup happens regardless of success or failure.

    Args:
        **context: Airflow context (includes ti for XCom)

    Note:
        Only deletes files in /tmp/ directory. Connection key_path files are preserved.
    """
    try:
        # Fetch credential path from XCom
        cred_path = context['ti'].xcom_pull(task_ids='prepare_credentials', key='cred_path')

        # Only delete temporary files (in /tmp/)
        if cred_path and cred_path.startswith('/tmp/') and os.path.exists(cred_path):
            os.remove(cred_path)
            logger.info(f"✅ Cleaned up temporary credentials: {cred_path}")
        elif cred_path:
            logger.info(f"Skipping cleanup for non-temporary credentials: {cred_path}")

    except Exception as e:
        logger.warning(f"Failed to cleanup credentials: {str(e)}")
