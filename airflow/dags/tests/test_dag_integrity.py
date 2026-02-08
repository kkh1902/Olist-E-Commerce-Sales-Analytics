"""
DAG 구조 및 무결성 테스트
"""
import pytest
from airflow.models import DagBag
from datetime import datetime


class TestDagIntegrity:
    """DAG 파일의 기본적인 무결성 검증"""

    DAGBAG = DagBag(dag_folder='airflow/dags', include_examples=False)
    DAG_ID = 'csv_to_parquet_multi_dataset'

    def test_no_import_errors(self):
        """Import 에러가 없는지 확인"""
        assert len(self.DAGBAG.import_errors) == 0, \
            f"DAG import errors: {self.DAGBAG.import_errors}"

    def test_dag_loaded(self):
        """DAG가 정상적으로 로드되었는지 확인"""
        assert self.DAG_ID in self.DAGBAG.dags, \
            f"DAG {self.DAG_ID} not found in {list(self.DAGBAG.dags.keys())}"
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        assert dag is not None

    def test_dag_has_tags(self):
        """DAG에 태그가 있는지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        assert len(dag.tags) > 0, "DAG should have tags"
        expected_tags = ['spark', 'parquet', 'gcs', 'multi-dataset']
        for tag in expected_tags:
            assert tag in dag.tags, f"Tag '{tag}' not found in DAG tags"

    def test_dag_retries(self):
        """Retry 설정 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        assert dag.default_args.get('retries', 0) >= 1, \
            "DAG should have at least 1 retry"

    def test_dag_schedule(self):
        """스케줄 설정 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        # Manual trigger이므로 schedule이 None이어야 함
        assert dag.schedule_interval is None, \
            "DAG should be manually triggered (schedule=None)"

    def test_dag_catchup(self):
        """Catchup 설정 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        assert dag.catchup is False, \
            "DAG should have catchup=False"

    def test_task_count(self):
        """예상되는 태스크 수 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        # 공통: prepare_credentials, start, end, cleanup_credentials (4개)
        # 각 데이터셋당: transform, move, cleanup (3개)
        # 데이터셋 수에 따라 달라짐
        num_tasks = len(dag.tasks)
        assert num_tasks >= 7, \
            f"Expected at least 7 tasks, got {num_tasks}"

    def test_required_tasks_exist(self):
        """필수 태스크가 존재하는지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        task_ids = [task.task_id for task in dag.tasks]

        required_tasks = [
            'prepare_credentials',
            'start',
            'end',
            'cleanup_credentials',
        ]

        for task_id in required_tasks:
            assert task_id in task_ids, \
                f"Required task '{task_id}' not found in DAG"

    def test_prepare_credentials_first(self):
        """prepare_credentials가 첫 번째 태스크인지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        prepare_creds = dag.get_task('prepare_credentials')

        # upstream이 없어야 함 (첫 번째 태스크)
        assert len(prepare_creds.upstream_task_ids) == 0, \
            "prepare_credentials should have no upstream tasks"

    def test_start_after_credentials(self):
        """start가 prepare_credentials 이후에 실행되는지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        start = dag.get_task('start')

        assert 'prepare_credentials' in start.upstream_task_ids, \
            "start should depend on prepare_credentials"

    def test_cleanup_credentials_last(self):
        """cleanup_credentials가 마지막 태스크인지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        cleanup_creds = dag.get_task('cleanup_credentials')

        # downstream이 없어야 함 (마지막 태스크)
        assert len(cleanup_creds.downstream_task_ids) == 0, \
            "cleanup_credentials should have no downstream tasks"

        # end를 upstream으로 가져야 함
        assert 'end' in cleanup_creds.upstream_task_ids, \
            "cleanup_credentials should depend on end"

    def test_transform_tasks_parallel(self):
        """transform 태스크들이 병렬로 실행되는지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        start = dag.get_task('start')

        # start의 downstream에 여러 transform 태스크가 있어야 함
        transform_tasks = [
            task for task in start.downstream_list
            if task.task_id.startswith('transform_')
        ]

        assert len(transform_tasks) > 0, \
            "start should have transform tasks as downstream"

    def test_dataset_task_flow(self):
        """각 데이터셋의 태스크 플로우 확인: transform → move → cleanup"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        task_ids = [task.task_id for task in dag.tasks]

        # transform으로 시작하는 모든 태스크 찾기
        transform_tasks = [tid for tid in task_ids if tid.startswith('transform_')]

        for transform_id in transform_tasks:
            # 데이터셋 이름 추출
            dataset_name = transform_id.replace('transform_', '')

            # 예상되는 태스크 ID들
            move_id = f'move_{dataset_name}_to_processed'
            cleanup_id = f'cleanup_{dataset_name}_temp'

            # 태스크가 존재하는지 확인
            assert move_id in task_ids, \
                f"Task '{move_id}' not found for dataset '{dataset_name}'"
            assert cleanup_id in task_ids, \
                f"Task '{cleanup_id}' not found for dataset '{dataset_name}'"

            # 의존성 확인
            transform_task = dag.get_task(transform_id)
            move_task = dag.get_task(move_id)
            cleanup_task = dag.get_task(cleanup_id)

            # transform → move
            assert move_id in transform_task.downstream_task_ids, \
                f"{transform_id} should have {move_id} as downstream"

            # move → cleanup
            assert cleanup_id in move_task.downstream_task_ids, \
                f"{move_id} should have {cleanup_id} as downstream"

    def test_no_cycles(self):
        """순환 의존성이 없는지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)

        # Airflow가 자동으로 검증하지만, 명시적으로 확인
        # DAG가 로드되었다면 이미 cycle이 없다는 뜻
        # 추가 검증을 위해 각 태스크의 upstream을 확인
        for task in dag.tasks:
            visited = set()
            stack = [task]

            while stack:
                current = stack.pop()
                if current.task_id in visited:
                    continue
                visited.add(current.task_id)

                for upstream in current.upstream_list:
                    if upstream.task_id == task.task_id:
                        pytest.fail(f"Cycle detected: task '{task.task_id}' depends on itself")
                    stack.append(upstream)

    def test_trigger_rules(self):
        """Trigger rule 설정 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)

        # end 태스크는 none_failed여야 함
        end = dag.get_task('end')
        assert end.trigger_rule.value == 'none_failed', \
            "end task should have trigger_rule='none_failed'"

        # cleanup_credentials는 all_done이어야 함 (항상 실행)
        cleanup_creds = dag.get_task('cleanup_credentials')
        assert cleanup_creds.trigger_rule.value == 'all_done', \
            "cleanup_credentials should have trigger_rule='all_done'"

    def test_task_owner(self):
        """모든 태스크가 owner를 가지는지 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)

        for task in dag.tasks:
            assert task.owner is not None, \
                f"Task '{task.task_id}' should have an owner"
            assert task.owner == 'airflow', \
                f"Task '{task.task_id}' should have owner='airflow'"
