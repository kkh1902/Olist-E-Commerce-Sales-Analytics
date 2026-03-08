terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "4.51.0"
    }
  }
}

provider "google" {
  credentials = file("../cred/ecommerce-sa.json")
  project     = var.project_id
  region      = var.region
}

resource "google_storage_bucket" "data-lake-bucket" {
  name                        = "${var.project_id}-ecommerce-data"
  location                    = var.location
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true

  versioning {
    enabled = true
  }

  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      age = 30
    }
  }

  force_destroy = true
}

resource "google_bigquery_dataset" "dataset" {
  dataset_id = var.dataset_id
  project    = var.project_id
  location   = var.location
}

resource "google_dataproc_cluster" "cluster" {
  name    = var.dataproc_cluster_name
  region  = var.region
  project = var.project_id

  cluster_config {
    staging_bucket = google_storage_bucket.data-lake-bucket.name

    master_config {
      num_instances = 1
      machine_type  = var.dataproc_master_machine_type
      disk_config {
        boot_disk_type    = "pd-standard"
        boot_disk_size_gb = var.dataproc_master_boot_disk_gb
      }
    }

    worker_config {
      num_instances = var.dataproc_num_workers
      machine_type  = var.dataproc_worker_machine_type
      disk_config {
        boot_disk_type    = "pd-standard"
        boot_disk_size_gb = var.dataproc_worker_boot_disk_gb
      }
    }

    software_config {
      image_version       = var.dataproc_image_version
      optional_components = ["JUPYTER"]
    }

    gce_cluster_config {
      zone = var.dataproc_zone
      tags = ["dataproc", "ecommerce-pipeline"]
      service_account_scopes = [
        "https://www.googleapis.com/auth/cloud-platform"
      ]
    }
  }
}
