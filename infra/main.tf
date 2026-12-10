terraform {
  required_version = ">= 1.5.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

provider "google" {
  project = var.project_id
}

resource "google_project_service" "data" {
  for_each           = toset(["storage.googleapis.com", "bigquery.googleapis.com"])
  service            = each.key
  disable_on_destroy = false
}

resource "google_storage_bucket" "raw" {
  name                        = var.raw_bucket_name
  location                    = var.location
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  depends_on                  = [google_project_service.data]
}

resource "google_bigquery_dataset" "curated" {
  dataset_id                 = var.dataset_id
  location                   = var.location
  delete_contents_on_destroy = false
  depends_on                 = [google_project_service.data]
}

locals {
  tables = {
    hourly_energy = {
      cluster = "area"
      fields = [
        { name = "hour_utc", type = "TIMESTAMP", mode = "REQUIRED" },
        { name = "area", type = "STRING", mode = "REQUIRED" },
        { name = "load_mw", type = "FLOAT", mode = "NULLABLE" },
        { name = "price_eur_mwh", type = "FLOAT", mode = "NULLABLE" },
        { name = "load_coverage_seconds", type = "INTEGER", mode = "REQUIRED" },
        { name = "price_coverage_seconds", type = "INTEGER", mode = "REQUIRED" },
      ]
    }
    hourly_weather = {
      cluster = "location"
      fields = [
        { name = "hour_utc", type = "TIMESTAMP", mode = "REQUIRED" },
        { name = "location", type = "STRING", mode = "REQUIRED" },
        { name = "temperature_c", type = "FLOAT", mode = "NULLABLE" },
        { name = "relative_humidity_pct", type = "FLOAT", mode = "NULLABLE" },
        { name = "precipitation_mm", type = "FLOAT", mode = "NULLABLE" },
        { name = "wind_speed_kmh", type = "FLOAT", mode = "NULLABLE" },
        { name = "shortwave_radiation_w_m2", type = "FLOAT", mode = "NULLABLE" },
      ]
    }
  }
}

resource "google_bigquery_table" "hourly" {
  for_each                 = local.tables
  dataset_id               = google_bigquery_dataset.curated.dataset_id
  table_id                 = each.key
  schema                   = jsonencode(each.value.fields)
  clustering               = [each.value.cluster]
  require_partition_filter = true
  deletion_protection      = true

  time_partitioning {
    type  = "DAY"
    field = "hour_utc"
  }
}