import pytest
from airflow.models import DagBag


class TestDagWithHello:
    """Hello 태스크가 추가된 DAG 테스트"""
    # Airflow 가 DAG를 로드했는지 체크
    DAGBAG = DagBag(dag_folder='airflow/dags', include_examples=False)
    DAG_ID = 'hello_test_dag'

    def test_hello_task_exists(self):
        """Hello 태스크가 DAG에 존재하는지"""
        # Airflow 가 DAG를 로드했는지 체크
        dag = self.DAGBAG.dags.get(self.DAG_ID)
        assert dag is not None
        task_ids = [task.task_id for task in dag.tasks]

        assert 'hello' in task_ids

    # def test_hello_task_dependencies(self):
    #     """Hello 태스크의 의존성 확인"""
    #     dag = self.DAGBAG.dags.get(self.DAG_ID)
    #     assert dag is not None

    #     hello_task = dag.get_task('hello')
    #     prepare_creds = dag.get_task('prepare_credentials')

    #     # hello는 prepare_credentials 이후에 실행되어야 함
    #     assert hello_task in prepare_creds.downstream_list

    def test_hello_task_has_success_callback(self):
        """Hello 태스크에 성공 콜백이 있는지"""
        dag = self.DAGBAG.dags.get(self.DAG_ID)
        assert dag is not None
        hello_task = dag.get_task('hello')

        assert hello_task.on_success_callback is not None

    # def test_task_order(self):
    #     """태스크 순서 확인: prepare_credentials → hello → start"""
    #     dag = self.DAGBAG.dags.get(self.DAG_ID)
    #     assert dag is not None

    #     prepare_creds = dag.get_task('prepare_credentials')
    #     hello_task = dag.get_task('hello')
    #     start = dag.get_task('start')

    #     # prepare_credentials → hello
    #     assert hello_task in prepare_creds.downstream_list

    #     # hello → start
    #     assert start in hello_task.downstream_list
