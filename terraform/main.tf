# Cloud infrastructure for GPU Affordability: the raw-file bucket that replaces
# the local MinIO bucket "raw", and the BigQuery dataset for the warehouse layer.
# Terraform only creates these empty containers; the Kestra flows fill them.
# Based on DataEngineering_HSLU week 11 (Parts 3 and 4).

terraform {
  required_version = ">= 1.11.4, < 2.0.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "6.44.0"
    }
  }
}

# Authentication comes from GOOGLE_APPLICATION_CREDENTIALS (path to the
# service-account JSON key). Never put the key or its path in this file.
provider "google" {
  project = var.project_id
}

resource "google_storage_bucket" "raw_gpu" {
  name                        = var.bucket_name
  location                    = var.location
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  # Refuses to delete a bucket that still holds snapshots.
  force_destroy = false

  labels = var.labels
}

resource "google_bigquery_dataset" "gpu_analytics" {
  dataset_id  = var.dataset_id
  description = "GPU Affordability warehouse: GPU deals, AI model releases and the Buy/Wait ranking."
  location    = var.location

  labels = var.labels
}
