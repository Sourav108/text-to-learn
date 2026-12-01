variable "tenancy_ocid" {
  description = "Tenancy OCID (also the root compartment, where the budget lives)."
  type        = string
}

variable "compartment_ocid" {
  description = "Compartment for every resource. The tenancy OCID works for a single-project account."
  type        = string
}

variable "region" {
  description = "Home region: Always Free A1 capacity exists only there."
  type        = string
}

variable "availability_domain_index" {
  description = "Which availability domain (0-based) to place the VM in; A1 capacity varies by AD."
  type        = number
  default     = 0
}

variable "ocpus" {
  description = "A1 OCPUs. PLAN.md budgets 2; verify the current Always Free allowance in the console first."
  type        = number
  default     = 2

  validation {
    condition     = var.ocpus >= 1 && var.ocpus <= 4
    error_message = "Always Free A1 allows at most 4 OCPUs in total; more would be billed."
  }
}

variable "memory_in_gbs" {
  description = "A1 memory. PLAN.md budgets 12 GB; verify the current allowance in the console first."
  type        = number
  default     = 12

  validation {
    condition     = var.memory_in_gbs >= 6 && var.memory_in_gbs <= 24
    error_message = "Always Free A1 allows at most 24 GB in total; more would be billed."
  }
}

variable "boot_volume_gbs" {
  description = "Boot volume size. Boot plus block volumes must stay within the 200 GB Always Free storage."
  type        = number
  default     = 50

  validation {
    condition     = var.boot_volume_gbs >= 50 && var.boot_volume_gbs <= 150
    error_message = "The boot volume must be 50-150 GB."
  }
}

variable "data_volume_gbs" {
  description = "Block volume for every PersistentVolume (k3s local-path)."
  type        = number
  default     = 150

  validation {
    condition     = var.data_volume_gbs >= 50
    error_message = "The block volume minimum is 50 GB."
  }

  validation {
    condition     = var.boot_volume_gbs + var.data_volume_gbs <= 200
    error_message = "Boot plus block volume must stay within the 200 GB Always Free storage."
  }
}

variable "ssh_public_key" {
  description = "Public key for the ubuntu user."
  type        = string
}

variable "ssh_allowed_cidrs" {
  description = "CIDRs allowed to reach SSH directly. Empty (the default) opens no inbound port at all: access is through the Cloudflare Tunnel only."
  type        = list(string)
  default     = []
}

variable "cloudflare_tunnel_token" {
  description = "Token of a remotely managed Cloudflare Tunnel; cloudflared runs as a service with it. Empty skips cloudflared. It ends up in instance metadata, readable from the VM."
  type        = string
  default     = ""
  sensitive   = true
}

variable "k3s_version" {
  description = "k3s release to install (pinned, so a rebuild gets the same cluster)."
  type        = string
  default     = "v1.36.4+k3s1"
}

variable "budget_alert_email" {
  description = "Where the budget alert goes."
  type        = string
}

variable "budget_amount" {
  description = "Monthly budget in the tenancy's currency. The alert fires on any actual spend above it; Always Free should cost 0."
  type        = number
  default     = 1
}
