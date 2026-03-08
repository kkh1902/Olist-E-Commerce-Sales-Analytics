variable "project_id" {
  description = "GCP Project ID"
  type        = string
  default     = "olist-ecommerce-pipeline"
}

variable "region" {
  description = "GCP Region"
  type        = string
  default     = "asia-northeast3"
}

variable "location" {
  description = "GCS/BigQuery location"
  type        = string
  default     = "asia-northeast3"
}

variable "dataset_id" {
  description = "BigQuery dataset id"
  type        = string
  default     = "ecommerce"
}

variable "dataproc_cluster_name" {
  description = "Dataproc cluster name"
  type        = string
  default     = "ecommerce-dataproc-cluster"
}

variable "dataproc_zone" {
  description = "Compute zone for Dataproc cluster"
  type        = string
  default     = "asia-northeast3-a"
}

variable "dataproc_image_version" {
  description = "Dataproc image version"
  type        = string
  default     = "2.2-debian12"
}

variable "dataproc_master_machine_type" {
  description = "Machine type for Dataproc master node"
  type        = string
  default     = "n2-standard-2"
}

variable "dataproc_worker_machine_type" {
  description = "Machine type for Dataproc worker nodes"
  type        = string
  default     = "n2-standard-2"
}

variable "dataproc_num_workers" {
  description = "Number of Dataproc worker instances"
  type        = number
  default     = 2
}

variable "dataproc_master_boot_disk_gb" {
  description = "Master boot disk size (GB)"
  type        = number
  default     = 50
}

variable "dataproc_worker_boot_disk_gb" {
  description = "Worker boot disk size (GB)"
  type        = number
  default     = 50
}
