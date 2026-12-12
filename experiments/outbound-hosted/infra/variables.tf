variable "account_id" {
  description = "Approved, isolated Cloudflare trial account ID."
  type        = string

  validation {
    condition     = can(regex("^[a-f0-9]{32}$", var.account_id))
    error_message = "Provide the isolated trial account ID."
  }
}

variable "origin" {
  description = "PostgreSQL DNS name and optional uploaded certificate authority ID."
  type = object({
    hostname                 = string
    certificate_authority_id = optional(string)
  })
}

variable "receiver" {
  description = "Approved private receiver IPv4 and optional uploaded certificate authority ID."
  type = object({
    ipv4                     = string
    certificate_authority_id = optional(string)
  })

  validation {
    condition     = can(cidrnetmask("${var.receiver.ipv4}/32"))
    error_message = "The receiver service requires exactly one IPv4 address."
  }
}

variable "signer" {
  description = "Approved private signer IPv4 and optional uploaded certificate authority ID."
  type = object({
    ipv4                     = string
    certificate_authority_id = optional(string)
  })

  validation {
    condition     = can(cidrnetmask("${var.signer.ipv4}/32"))
    error_message = "The signer service requires exactly one IPv4 address."
  }
}

variable "trial_name" {
  description = "Unique name reserved for this disposable Aethersprite trial."
  type        = string

  validation {
    condition     = can(regex("^aethersprite-trial-[a-z0-9-]{1,24}$", var.trial_name))
    error_message = "Use a unique aethersprite-trial- name."
  }
}

variable "tunnel_id" {
  description = "Existing dedicated Tunnel that reaches the disposable private trial network."
  type        = string

  validation {
    condition     = can(regex("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$", var.tunnel_id))
    error_message = "Provide the dedicated trial Tunnel UUID."
  }
}
