# dbt Workspace

`dbt/` 디렉터리는 dbt 실행 환경과 프로젝트를 포함합니다.

## Structure

```text
dbt/
├── ecommerce_pipeline/   # 실제 dbt 프로젝트
├── logs/                 # dbt 실행 로그
└── .venv/                # dbt 전용 가상환경
```

## Main Project

상세 문서는 아래 파일을 참고하세요.

- `dbt/ecommerce_pipeline/README.md`

핵심 레이어:

- `staging`: source 정규화/타입 정리
- `intermediate`: 집계/조인 등 중간 비즈니스 로직
- `marts`: 최종 분석용 fact/dim
