# Budget alert: Always Free should cost nothing, so any actual spend of budget_amount (default 1 in
# the tenancy's currency, ₹1 for an INR account) emails budget_alert_email.
resource "oci_budget_budget" "monthly" {
  compartment_id = var.tenancy_ocid
  target_type    = "COMPARTMENT"
  targets        = [var.compartment_ocid]
  amount         = var.budget_amount
  reset_period   = "MONTHLY"
  display_name   = "text-to-learn-free-tier"
  description    = "Any spend means something left Always Free."
}

resource "oci_budget_alert_rule" "any_spend" {
  budget_id      = oci_budget_budget.monthly.id
  type           = "ACTUAL"
  threshold      = var.budget_amount
  threshold_type = "ABSOLUTE"
  recipients     = var.budget_alert_email
  display_name   = "any-actual-spend"
  message        = "text-to-learn: actual spend reached the budget. Check for a non-A1 shape, a load balancer or extra storage."
}

# Nightly pg_dump target (Always Free Object Storage). The dump job itself is deployed with the app.
data "oci_objectstorage_namespace" "ns" {
  compartment_id = var.tenancy_ocid
}

resource "oci_objectstorage_bucket" "backups" {
  compartment_id = var.compartment_ocid
  namespace      = data.oci_objectstorage_namespace.ns.namespace
  name           = "text-to-learn-backups"
  access_type    = "NoPublicAccess"
  storage_tier   = "Standard"
  versioning     = "Disabled"
}

resource "oci_objectstorage_object_lifecycle_policy" "backups" {
  namespace = data.oci_objectstorage_namespace.ns.namespace
  bucket    = oci_objectstorage_bucket.backups.name

  rules {
    name        = "expire-old-dumps"
    action      = "DELETE"
    is_enabled  = true
    time_amount = 14
    time_unit   = "DAYS"
  }
}
