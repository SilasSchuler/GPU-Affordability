output "bucket_name" {
  description = "Raw-file bucket for the pipeline configuration."
  value       = google_storage_bucket.raw_gpu.name
}

output "dataset_id" {
  description = "BigQuery dataset for the warehouse tables."
  value       = google_bigquery_dataset.gpu_analytics.dataset_id
}

output "pipeline_service_account" {
  description = "Email of the pipeline service account; create its JSON key for Kestra."
  value       = google_service_account.pipeline.email
}
