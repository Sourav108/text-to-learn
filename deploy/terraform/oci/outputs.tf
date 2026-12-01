output "public_ip" {
  description = "The VM's public IP (outbound; inbound is closed unless ssh_allowed_cidrs is set)."
  value       = oci_core_instance.k3s.public_ip
}

output "instance_id" {
  value = oci_core_instance.k3s.id
}

output "backup_bucket" {
  value = oci_objectstorage_bucket.backups.name
}
