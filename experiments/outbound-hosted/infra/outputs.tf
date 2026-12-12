output "origin_service_id" {
  description = "Private TCP VPC service ID for both role-specific Hyperdrive configurations."
  value       = cloudflare_connectivity_directory_service.origin.service_id
}

output "queue_id" {
  description = "ID from the disposable hints Queue."
  value       = cloudflare_queue.hint.queue_id
}

output "queue_name" {
  description = "Queue name used by the background Worker bindings."
  value       = cloudflare_queue.hint.queue_name
}

output "receiver_service_id" {
  description = "Fixed IPv4, TLS-verified receiver VPC service ID."
  value       = cloudflare_connectivity_directory_service.https["receiver"].service_id
}

output "signer_service_id" {
  description = "Fixed IPv4, TLS-verified signer VPC service ID."
  value       = cloudflare_connectivity_directory_service.https["signer"].service_id
}
