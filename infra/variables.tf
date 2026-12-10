variable "project_id" {
  description = "Existing Google Cloud project with billing enabled."
  type        = string
}

variable "location" {
  description = "Shared location for the raw bucket and BigQuery dataset."
  type        = string
  default     = "EU"
}

variable "raw_bucket_name" {
  description = "Globally unique Cloud Storage bucket name."
  type        = string
}

variable "dataset_id" {
  description = "BigQuery curated dataset ID."
  type        = string
  default     = "saftimize_curated"
}