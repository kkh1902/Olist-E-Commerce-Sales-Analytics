"""
Spark task builders for Airflow DAGs.

This module provides functions to create pre-configured Spark tasks
using DockerOperator.
"""

from typing import Optional, Dict, Any

from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


def create_spark_transform_task(
    task_id: str,
    dataset: str,
    spark_jobs_path: str,
    cred_path: str,
    needs_partition: bool = False,
    csv_filename: str = None,
    spark_image: str = 'apache/spark:3.5.1',
    driver_memory: str = '4g',
    executor_memory: str = '4g',
    **kwargs
) -> DockerOperator:
    """
    Create a Spark transformation task using DockerOperator.

    Args:
        task_id: Task ID for the operator
        dataset: Dataset name (e.g., 'orders', 'customers')
        spark_jobs_path: Host path to Spark job scripts
        cred_path: Host path to credentials directory
        needs_partition: Whether to use partitioned transform (default: False)
        csv_filename: CSV filename in GCS (required if not using specific transform script)
        spark_image: Docker image for Spark (default: apache/spark:3.5.1)
        driver_memory: Spark driver memory (default: 4g)
        executor_memory: Spark executor memory (default: 4g)
        **kwargs: Additional arguments passed to DockerOperator

    Returns:
        DockerOperator configured for Spark transformation

    Note:
        - If needs_partition=True, uses transform_{dataset}.py (specific script)
        - If needs_partition=False, uses transform_generic.py with dataset name and CSV filename
        - Mounts spark_jobs_path and credentials file
    """
    # Determine script and arguments
    if needs_partition:
        # Use dataset-specific transform script (e.g., transform_orders.py)
        script_name = f"transform_{dataset}.py"
        script_args = ""
    else:
        # Use generic transform script with arguments
        script_name = "transform_generic.py"
        if not csv_filename:
            raise ValueError(f"csv_filename is required for non-partitioned dataset: {dataset}")
        script_args = f"{dataset} {csv_filename}"

    spark_submit_command = f"/opt/spark/bin/spark-submit \
                --master local[*] \
                --conf spark.driver.memory={driver_memory} \
                --conf spark.executor.memory={executor_memory} \
                --conf spark.sql.adaptive.enabled=true \
                /opt/spark-jobs/{script_name} {script_args}"

    return DockerOperator(
        task_id=task_id,
        image=spark_image,
        api_version='auto',
        auto_remove='force',
        command=[
            'bash', '-c',
            f'''
            curl -fsSL -o /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
                https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar && \
            {spark_submit_command}
            '''
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[
            Mount(
                source=spark_jobs_path,
                target='/opt/spark-jobs',
                type='bind',
                read_only=True
            ),
            Mount(
                source=cred_path,
                target='/cred',
                type='bind',
                read_only=True
            ),
        ],
        environment={
            'GOOGLE_APPLICATION_CREDENTIALS': '/cred/ecommerse-sa.json',
        },
        mount_tmp_dir=False,
        **kwargs
    )


def create_validation_task(
    task_id: str,
    dataset: str,
    spark_jobs_path: str,
    cred_path: str,
    python_image: str = 'python:3.10-slim',
    memory_limit: str = '4g',
    **kwargs
) -> DockerOperator:
    """
    Create a Spark-based validation task using DockerOperator.

    Args:
        task_id: Task ID for the operator
        dataset: Dataset name (e.g., 'orders', 'customers')
        spark_jobs_path: Host path to Spark job scripts
        cred_path: Host path to credentials directory
        python_image: Docker image for Python (default: python:3.10-slim)
        memory_limit: Memory limit for container (default: 4g)
        **kwargs: Additional arguments passed to DockerOperator

    Returns:
        DockerOperator configured for validation

    Note:
        - Installs required packages at runtime (pyspark, google-cloud-storage)
        - Downloads GCS connector JAR
        - Runs validate_parquet.py script using PySpark
    """
    return DockerOperator(
        task_id=task_id,
        image=python_image,
        api_version='auto',
        auto_remove='force',
        command=[
            'bash', '-c',
            '''
            apt-get update -qq && apt-get install -y -qq default-jre wget curl > /dev/null &&
            pip install -q pyspark google-cloud-storage &&
            mkdir -p /opt/spark/jars &&
            wget -q -O /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
                https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar &&
            python /opt/spark-jobs/validate_parquet.py
            '''
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[
            Mount(
                source=spark_jobs_path,
                target='/opt/spark-jobs',
                type='bind',
                read_only=True
            ),
            Mount(
                source=cred_path,
                target='/cred',
                type='bind',
                read_only=True
            ),
        ],
        environment={
            'GOOGLE_APPLICATION_CREDENTIALS': '/cred/ecommerse-sa.json',
            'JAVA_HOME': '/usr/lib/jvm/default-java',
        },
        mount_tmp_dir=False,
        mem_limit=memory_limit,
        **kwargs
    )
