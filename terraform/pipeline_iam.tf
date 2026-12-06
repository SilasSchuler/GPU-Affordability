# Identity for the pipelines (Kestra tasks). It gets data roles only: it can
# read and write objects and tables, but cannot create or delete the bucket or
# the dataset. Those admin rights stay with the Terraform service account.
# Create its JSON key by hand (see README); a key made here would land in the
# state file.

resource "google_service_account" "pipeline" {
  account_id   = var.pipeline_account_id
  display_name = "GPU Affordability pipeline (Kestra)"
}

# Read, create, replace and delete objects in the raw bucket only.
resource "google_storage_bucket_iam_member" "pipeline_objects" {
  bucket = google_storage_bucket.raw_gpu.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

# Create, load and replace tables in the warehouse dataset only.
resource "google_bigquery_dataset_iam_member" "pipeline_tables" {
  dataset_id = google_bigquery_dataset.gpu_analytics.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

# BigQuery runs every load and query as a job, and jobs belong to the project,
# so this role cannot be narrowed to the dataset.
resource "google_project_iam_member" "pipeline_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}
