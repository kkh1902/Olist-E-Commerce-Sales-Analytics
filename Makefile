# Ecommerce Pipeline Makefile
# 빠른 개발을 위한 명령어 모음

.PHONY: help test test-fast test-coverage dag-validate dag-test task-test clean

help:  ## 도움말 표시
	@echo "사용 가능한 명령어:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# 테스트 관련
test:  ## 전체 테스트 실행
	pytest airflow/dags/tests/ -v

test-fast:  ## 빠른 테스트 (구조 검증만)
	@echo "DAG 구조 검증..."
	@python airflow/dags/csv_to_parquet.py
	@echo "✓ DAG 구조 검증 완료"
	@echo "\nUnit Test 실행..."
	@pytest airflow/dags/tests/test_dag_integrity.py -v --tb=short
	@echo "✓ 모든 테스트 통과"

test-coverage:  ## 커버리지 포함 테스트
	pytest airflow/dags/tests/ --cov=airflow/dags --cov-report=html --cov-report=term
	@echo "커버리지 리포트: htmlcov/index.html"

test-parallel:  ## 병렬 테스트 실행 (빠름)
	pytest airflow/dags/tests/ -n auto -v

# DAG 관련
dag-validate:  ## DAG 구조 검증만
	@python airflow/dags/csv_to_parquet.py
	@echo "✓ DAG 구조 검증 완료"

dag-list:  ## DAG 목록 출력
	airflow dags list

dag-show:  ## DAG 구조 시각화
	airflow dags show csv_to_parquet_multi_dataset

dag-test:  ## DAG 전체 테스트 실행 (로컬)
	airflow dags test csv_to_parquet_multi_dataset 2024-01-01

dag-trigger:  ## DAG 실행
	airflow dags trigger csv_to_parquet_multi_dataset

# 태스크 관련
task-test-prepare:  ## prepare_credentials 태스크 테스트
	airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01

task-test-transform-orders:  ## transform_orders 태스크 테스트
	airflow tasks test csv_to_parquet_multi_dataset transform_orders 2024-01-01

task-list:  ## 태스크 목록 출력
	airflow tasks list csv_to_parquet_multi_dataset

# Lint 관련
lint:  ## 코드 lint 체크
	ruff check airflow/dags/

lint-fix:  ## 코드 lint 자동 수정
	ruff check --fix airflow/dags/

format:  ## 코드 포맷팅
	ruff format airflow/dags/

# 개발 관련
dev-setup:  ## 개발 환경 설정
	pip install pytest pytest-cov pytest-xdist pytest-mock
	pip install ruff mypy

clean:  ## 캐시 및 임시 파일 정리
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "htmlcov" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name ".coverage" -delete
	@echo "✓ 캐시 정리 완료"

# Docker 관련
docker-up:  ## Docker 컨테이너 시작
	cd airflow && docker compose up -d

docker-down:  ## Docker 컨테이너 중지
	cd airflow && docker compose down

docker-logs:  ## Docker 로그 확인
	cd airflow && docker compose logs -f

# 빠른 개발 워크플로우
quick-test:  ## 빠른 개발 워크플로우 (검증 → 테스트)
	@echo "=== 빠른 개발 워크플로우 시작 ==="
	@echo "\n[1/3] DAG 구조 검증..."
	@python airflow/dags/csv_to_parquet.py && echo "✓ 통과" || echo "✗ 실패"
	@echo "\n[2/3] Unit Test..."
	@pytest airflow/dags/tests/test_dag_integrity.py -q && echo "✓ 통과" || echo "✗ 실패"
	@echo "\n[3/3] 태스크 생성 테스트..."
	@pytest airflow/dags/tests/test_tasks/test_task_creation.py -q && echo "✓ 통과" || echo "✗ 실패"
	@echo "\n=== 모든 검증 완료 ==="

# CI 시뮬레이션
ci:  ## CI 파이프라인 시뮬레이션
	@echo "CI 파이프라인 시작..."
	@make lint
	@make test
	@echo "✓ CI 파이프라인 통과"
