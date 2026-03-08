# Terraform Module

GCP 리소스 프로비저닝을 위한 Terraform 코드입니다.

## Files

- `main.tf`: 리소스 정의
- `variables.tf`: 입력 변수 정의

## Usage

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

실행 전 GCP 인증(`gcloud auth application-default login`)과 프로젝트/변수값 확인이 필요합니다.
