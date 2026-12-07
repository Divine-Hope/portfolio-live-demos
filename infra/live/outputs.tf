output "archive_bucket" {
  description = "Hourly Parquet files from the live demos, kept after they were retired."
  value       = module.archive.id
}

output "snapshots_bucket" {
  description = "The last fallback snapshot the api wrote."
  value       = module.snapshots.id
}
