"""
Unit Tests for Spark Tasks
============================

Docker 없이 task 설정만 빠르게 테스트합니다.

실행:
    cd /home/pc/dev/fin/ecommerce-pipeline
    poetry run pytest airflow/dags/tests/test_spark_tasks.py -v
"""

import pytest
from unittest.mock import Mock, patch


class TestSparkTaskCreation:
    """Spark task 생성 테스트"""

    def test_create_spark_transform_task(self):
        """Spark transform task 생성 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_spark_task',
            dataset='orders',
            spark_jobs_path='/test/path/jobs',
            cred_path='/test/path/cred'
        )

        # Verify task properties
        assert task.task_id == 'test_spark_task'
        assert task.image == 'apache/spark:3.5.1'

        print("✅ Create spark transform task test passed")

    def test_create_validation_task(self):
        """Validation task 생성 테스트"""
        from tasks.spark_tasks import create_validation_task

        task = create_validation_task(
            task_id='test_validation',
            dataset='orders',
            spark_jobs_path='/test/path/jobs',
            cred_path='/test/path/cred'
        )

        # Verify task properties
        assert task.task_id == 'test_validation'
        assert task.image == 'python:3.10-slim'

        print("✅ Create validation task test passed")


class TestDockerOperatorConfig:
    """DockerOperator 설정 테스트"""

    def test_spark_task_has_correct_mounts(self):
        """Spark task가 올바른 mount를 가지는지 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='orders',
            spark_jobs_path='/host/spark/jobs',
            cred_path='/host/cred'
        )

        # Verify mounts
        mounts = task.mounts
        assert len(mounts) == 2

        # Check spark jobs mount
        jobs_mount = next((m for m in mounts if m['Target'] == '/opt/spark-jobs'), None)
        assert jobs_mount is not None
        assert jobs_mount['Source'] == '/host/spark/jobs'
        assert jobs_mount['ReadOnly'] is True

        # Check credentials mount
        cred_mount = next((m for m in mounts if m['Target'] == '/cred'), None)
        assert cred_mount is not None
        assert cred_mount['Source'] == '/host/cred'
        assert cred_mount['ReadOnly'] is True

        print("✅ Correct mounts test passed")

    def test_spark_task_environment_variables(self):
        """Spark task 환경 변수 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='orders',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred'
        )

        # Verify environment variables
        assert 'GOOGLE_APPLICATION_CREDENTIALS' in task.environment
        assert task.environment['GOOGLE_APPLICATION_CREDENTIALS'] == '/cred/ecommerse-sa.json'

        print("✅ Environment variables test passed")

    def test_spark_task_command_includes_download(self):
        """Spark task 명령어에 GCS connector 다운로드 포함 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='orders',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred'
        )

        # Verify command includes GCS connector download
        command = task.command
        assert 'bash' in command[0]
        assert 'gcs-connector-hadoop3-latest.jar' in command[2]
        assert '/opt/spark/bin/spark-submit' in command[2]

        print("✅ Command includes download test passed")

    def test_spark_task_memory_config(self):
        """Spark task 메모리 설정 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='orders',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred',
            driver_memory='8g',
            executor_memory='8g'
        )

        # Verify command includes memory config
        command_str = task.command[2]
        assert 'spark.driver.memory=8g' in command_str
        assert 'spark.executor.memory=8g' in command_str

        print("✅ Memory config test passed")

    def test_validation_task_has_ge_dependencies(self):
        """Validation task가 Great Expectations 의존성을 포함하는지 테스트"""
        from tasks.spark_tasks import create_validation_task

        task = create_validation_task(
            task_id='test_validation',
            dataset='orders',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred'
        )

        # Verify command includes GE installation
        command_str = task.command[2]
        assert 'great_expectations' in command_str
        assert 'pyspark' in command_str
        assert 'google-cloud-storage' in command_str

        print("✅ GE dependencies test passed")


class TestTaskDependencies:
    """Task 의존성 테스트"""

    def test_spark_task_requires_credentials(self):
        """Spark task가 credentials를 필요로 하는지 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        # Create task without credentials path
        with pytest.raises(TypeError):
            create_spark_transform_task(
                task_id='test_task',
                dataset='orders',
                spark_jobs_path='/test/jobs'
                # cred_path 누락
            )

        print("✅ Requires credentials test passed")


class TestScriptNameGeneration:
    """스크립트 이름 생성 테스트"""

    def test_transform_script_name(self):
        """Transform 스크립트 이름 생성 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='customers',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred'
        )

        # Verify script name in command
        command_str = task.command[2]
        assert 'transform_customers.py' in command_str

        print("✅ Transform script name test passed")


class TestDockerConfiguration:
    """Docker 설정 테스트"""

    def test_docker_socket_mount(self):
        """Docker socket mount 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='orders',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred'
        )

        # Verify docker socket URL
        assert task.docker_url == 'unix://var/run/docker.sock'

        print("✅ Docker socket mount test passed")

    def test_network_mode(self):
        """Network mode 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='orders',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred'
        )

        # Verify network mode
        assert task.network_mode == 'bridge'

        print("✅ Network mode test passed")

    def test_auto_remove(self):
        """Container auto remove 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='test_task',
            dataset='orders',
            spark_jobs_path='/test/jobs',
            cred_path='/test/cred'
        )

        # Verify auto remove
        assert task.auto_remove == 'force'

        print("✅ Auto remove test passed")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
