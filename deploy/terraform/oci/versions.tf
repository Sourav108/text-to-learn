terraform {
  required_version = ">= 1.9"

  required_providers {
    oci = {
      source  = "oracle/oci"
      version = "~> 7.0"
    }
  }
}

# Credentials come from ~/.oci/config (or OCI_CLI_* variables), never from this repo.
provider "oci" {
  region = var.region
}
