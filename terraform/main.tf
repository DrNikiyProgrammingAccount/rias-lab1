terraform {
  required_version = ">= 1.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

resource "google_bigquery_dataset" "raw" {
  dataset_id  = "raw"
  location    = var.bq_location
  description = "Raw data: clicks, orders"
  labels = {
    environment = "dev"
    domain      = "clickstream"
  }
}

resource "google_bigquery_dataset" "dwh" {
  dataset_id  = "dwh"
  location    = var.bq_location
  description = "Data marts: aggregates, recommendations"
  labels = {
    environment = "dev"
    domain      = "recommendations"
  }
}

resource "google_bigquery_table" "clicks" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "clicks"
  deletion_protection = false
  schema = jsonencode([
    {name = "product_id", type = "INTEGER", mode = "REQUIRED"},
    {name = "category",   type = "STRING"},
    {name = "user_id",    type = "INTEGER"},
    {name = "timestamp",  type = "INTEGER"},
    {name = "event_type", type = "STRING"}
  ])
}

resource "google_bigquery_table" "orders" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "orders"
  deletion_protection = false
  schema = jsonencode([
    {name = "order_id",   type = "INTEGER", mode = "REQUIRED"},
    {name = "product_id", type = "INTEGER", mode = "REQUIRED"},
    {name = "quantity",   type = "INTEGER"},
    {name = "price",      type = "FLOAT"},
    {name = "order_date", type = "TIMESTAMP"}
  ])
}

resource "google_bigquery_table" "top_products" {
  dataset_id          = google_bigquery_dataset.dwh.dataset_id
  table_id            = "top_products"
  deletion_protection = false
  schema = jsonencode([
    {name = "product_id",   type = "INTEGER"},
    {name = "click_count",  type = "INTEGER"},
    {name = "total_orders", type = "INTEGER"},
    {name = "avg_price",    type = "FLOAT"},
    {name = "score",        type = "FLOAT"},
    {name = "updated_at",   type = "TIMESTAMP"}
  ])
}

resource "google_storage_bucket" "logs" {
  name                        = "${var.project_id}-data-platform-logs"
  location                    = var.bq_location
  uniform_bucket_level_access = true
  lifecycle_rule {
    condition { age = 30 }
    action    { type = "Delete" }
  }
}

output "raw_dataset_id" { value = google_bigquery_dataset.raw.dataset_id }
output "dwh_dataset_id" { value = google_bigquery_dataset.dwh.dataset_id }
output "logs_bucket"    { value = google_storage_bucket.logs.name }
