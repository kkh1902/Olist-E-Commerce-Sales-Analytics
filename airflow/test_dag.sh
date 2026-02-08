#!/bin/bash

# DAG 테스트 스크립트
# 빠른 개발 워크플로우를 위한 자동화 스크립트

set -e  # 에러 발생 시 중단

echo "=================================================="
echo "Airflow DAG 테스트 시작"
echo "=================================================="

# 색상 정의
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# 1단계: DAG 구조 검증 (1-2초)
echo -e "\n${YELLOW}[1/4] DAG 구조 검증...${NC}"
python dags/csv_to_parquet.py
echo -e "${GREEN}✓ DAG 구조 검증 완료${NC}"

# 2단계: Import 에러 체크
echo -e "\n${YELLOW}[2/4] Import 에러 체크...${NC}"
python -m py_compile dags/csv_to_parquet.py
echo -e "${GREEN}✓ Import 에러 없음${NC}"

# 3단계: Unit Test (5-10초)
echo -e "\n${YELLOW}[3/4] Unit Test 실행...${NC}"
pytest dags/tests/test_dag_integrity.py -v --tb=short
echo -e "${GREEN}✓ Unit Test 통과${NC}"

# 4단계: 태스크 생성 테스트
echo -e "\n${YELLOW}[4/4] 태스크 생성 테스트...${NC}"
pytest dags/tests/test_tasks/test_task_creation.py -v --tb=short
echo -e "${GREEN}✓ 태스크 생성 테스트 통과${NC}"

echo -e "\n${GREEN}=================================================="
echo "모든 테스트 통과! ✓"
echo "==================================================${NC}"

echo -e "\n다음 단계:"
echo "1. 개별 태스크 테스트: airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01"
echo "2. 전체 DAG 테스트: airflow dags test csv_to_parquet_multi_dataset 2024-01-01"
echo "3. DAG 실행: airflow dags trigger csv_to_parquet_multi_dataset"
