# Terraform Module

Terraform code for provisioning all GCP resources used by this pipeline.

## Files

- `main.tf` — resource definitions (GCS buckets, BigQuery datasets, IAM, service accounts)
- `variables.tf` — input variable definitions

## Usage

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

## Prerequisites

- `gcloud auth application-default login` (or a service-account key with sufficient permissions)
- Valid values set for the variables in `variables.tf` (project ID, region, bucket names, dataset, etc.)
