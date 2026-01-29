variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "region" {
  description = "The GCP region"
  type        = string
  default     = "us-central1"
}

resource "google_pubsub_topic" "events" {
  name = "ecommerce-events"
}

resource "google_pubsub_topic" "dlq" {
  name = "dead-letter-queue"
}

resource "google_storage_bucket" "dataflow_bucket" {
  name          = "${var.project_id}-dataflow"
  location      = var.region
  force_destroy = true
}

resource "google_bigquery_dataset" "analytics" {
  dataset_id = "ecommerce_analytics"
  location   = var.region
}

# Resource creation for BigQuery tables would follow here
