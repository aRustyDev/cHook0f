resource "cloudflare_connectivity_directory_service" "origin" {
  account_id   = var.account_id
  name         = "${var.trial_name}-origin"
  type         = "tcp"
  tcp_port     = 5432
  app_protocol = "postgresql"

  host = {
    hostname         = var.origin.hostname
    resolver_network = { tunnel_id = var.tunnel_id }
  }

  tls_settings = {
    cert_verification_mode = "verify_full"
    certificate_authority  = var.origin.certificate_authority_id
  }
}

resource "cloudflare_connectivity_directory_service" "https" {
  for_each = { receiver = var.receiver, signer = var.signer }

  account_id = var.account_id
  name       = "${var.trial_name}-${each.key}"
  type       = "http"
  https_port = 443

  host = {
    ipv4    = each.value.ipv4
    network = { tunnel_id = var.tunnel_id }
  }

  tls_settings = {
    cert_verification_mode = "verify_full"
    certificate_authority  = each.value.certificate_authority_id
  }
}

resource "cloudflare_queue" "hint" {
  account_id = var.account_id
  queue_name = "${var.trial_name}-hints"

  settings = {
    delivery_delay           = 0
    message_retention_period = 3600
  }
}
