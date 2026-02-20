import sys
from pathlib import Path

from airflow.models import DagBag


PROJECT_ROOT = Path(__file__).resolve().parents[1]  # airflow/
DAGS_DIR = PROJECT_ROOT / "dags"


def _add_local_src_to_path() -> None:
    """DAG에서 로컬 src 모듈 import가 필요한 경우를 대비."""
    src_dir = PROJECT_ROOT / "src"
    if src_dir.exists():
        sys.path.insert(0, str(src_dir))


def test_dagbag_imports_without_errors() -> None:
    """모든 DAG 파일이 에러 없이 파싱/임포트되는지 확인."""
    _add_local_src_to_path()

    dag_bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)

    assert not dag_bag.import_errors, (
        "DAG import errors found:\n"
        + "\n".join([f"{k}: {v}" for k, v in dag_bag.import_errors.items()])
    )
    assert dag_bag.dags, "No DAGs found. Check DAGS_DIR path."
