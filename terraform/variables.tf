# Supply the values in terraform.tfvars (copy terraform.tfvars.example).
# A value in terraform.tfvars overrides any default below.

variable "project_id" {
  description = "Google Cloud project in which to create the resources (the project ID, not the display name)."
  type        = string
}

variable "bucket_name" {
  description = "Globally unique name of the Cloud Storage bucket for raw source files, e.g. <project_id>-gpu-raw."
  type        = string
}

variable "dataset_id" {
  description = "BigQuery dataset ID for the warehouse tables (letters, digits and underscores)."
  type        = string
  default     = "gpu_analytics"
}

variable "location" {
  description = "Storage location shared by the bucket and the dataset."
  type        = string
  default     = "EU"
}

variable "labels" {
  description = "Labels attached to the bucket and the dataset (lowercase keys and values)."
  type        = map(string)
  default = {
    course  = "deng"
    project = "gpu-affordability"
  }
}

variable "pipeline_account_id" {
  description = "Account ID of the pipeline service account (6 to 30 lowercase letters, digits and hyphens)."
  type        = string
  default     = "gpu-pipeline"
}
