from __future__ import annotations

import sys
from pathlib import Path


def _add_local_src_to_path() -> None:
    # 테스트 실행 시 `airflow/src/...` 모듈을 로컬에서 바로 import할 수 있도록
    # 프로젝트 루트(airflow/)를 sys.path 앞쪽에 우선 등록한다.
    project_root = Path(__file__).resolve().parents[1]  # airflow/
    if project_root.exists():
        sys.path.insert(0, str(project_root))


# pytest가 conftest를 로드할 때 import 경로 설정을 즉시 적용
_add_local_src_to_path()
