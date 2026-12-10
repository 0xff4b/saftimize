output "raw_bucket_name" {
  value = google_storage_bucket.raw.name
}

output "dataset_id" {
  value = google_bigquery_dataset.curated.dataset_id
}

output "location" {
  value = google_bigquery_dataset.curated.location
}