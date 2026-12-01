data "oci_identity_availability_domains" "all" {
  compartment_id = var.tenancy_ocid
}

# Latest Canonical Ubuntu 24.04 build for A1 (aarch64).
data "oci_core_images" "ubuntu_arm" {
  compartment_id           = var.compartment_ocid
  operating_system         = "Canonical Ubuntu"
  operating_system_version = "24.04"
  shape                    = "VM.Standard.A1.Flex"
  sort_by                  = "TIMECREATED"
  sort_order               = "DESC"
}

locals {
  availability_domain = data.oci_identity_availability_domains.all.availability_domains[var.availability_domain_index].name
}

# The only VM. The shape is a literal on purpose, never a variable: any other shape is billed, and
# deploy/terraform/check-guardrails.sh (CI) fails if any shape in this module is not
# VM.Standard.A1.Flex.
resource "oci_core_instance" "k3s" {
  compartment_id      = var.compartment_ocid
  availability_domain = local.availability_domain
  display_name        = "text-to-learn-k3s"
  shape               = "VM.Standard.A1.Flex"

  shape_config {
    ocpus         = var.ocpus
    memory_in_gbs = var.memory_in_gbs
  }

  source_details {
    source_type             = "image"
    source_id               = data.oci_core_images.ubuntu_arm.images[0].id
    boot_volume_size_in_gbs = var.boot_volume_gbs
  }

  create_vnic_details {
    subnet_id        = oci_core_subnet.public.id
    assign_public_ip = true
    hostname_label   = "k3s"
  }

  metadata = {
    ssh_authorized_keys = var.ssh_public_key
    user_data = base64encode(templatefile("${path.module}/cloud-init.yaml.tftpl", {
      k3s_version             = var.k3s_version
      cloudflare_tunnel_token = var.cloudflare_tunnel_token
    }))
  }

  # A changed image or cloud-init would replace the VM; rebuilds are deliberate (taint), not drift.
  lifecycle {
    ignore_changes = [source_details[0].source_id, metadata["user_data"]]
  }
}

# Every PersistentVolume lives here (k3s local-path), so the VM can be rebuilt without losing data.
resource "oci_core_volume" "data" {
  compartment_id      = var.compartment_ocid
  availability_domain = local.availability_domain
  display_name        = "text-to-learn-data"
  size_in_gbs         = var.data_volume_gbs
}

resource "oci_core_volume_attachment" "data" {
  attachment_type = "paravirtualized"
  instance_id     = oci_core_instance.k3s.id
  volume_id       = oci_core_volume.data.id
  # Stable device path, which cloud-init mounts.
  device = "/dev/oracleoci/oraclevdb"
}
