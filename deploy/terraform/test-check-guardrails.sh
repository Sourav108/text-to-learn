#!/usr/bin/env bash
# Proves check-guardrails.sh rejects what it must: runs it on the real module (passes) and on copies
# changed to a paid shape, a variable shape, a second instance with another shape, and a load
# balancer (each must fail).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
CHECK="$HERE/check-guardrails.sh"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

pass() { echo "ok: $1"; }
copy() { rm -rf "$TMP/m"; cp -R "$HERE/oci" "$TMP/m"; rm -rf "$TMP/m/.terraform"; }
expect_fail() {
  local name=$1
  if "$CHECK" "$TMP/m" >/dev/null 2>&1; then echo "FAIL: guardrail accepted: $name" >&2; exit 1; fi
  pass "rejects $name"
}

"$CHECK" "$HERE/oci" || { echo "FAIL: guardrail rejected the real module" >&2; exit 1; }
pass "accepts the module"

copy; sed -i.bak 's/shape               = "VM.Standard.A1.Flex"/shape               = "VM.Standard.E5.Flex"/' "$TMP/m/compute.tf"
grep -q E5.Flex "$TMP/m/compute.tf"; expect_fail "a paid shape"

copy; sed -i.bak 's/shape               = "VM.Standard.A1.Flex"/shape               = var.shape/' "$TMP/m/compute.tf"
grep -q 'var.shape' "$TMP/m/compute.tf"; expect_fail "a shape from a variable"

copy; cat >> "$TMP/m/compute.tf" <<'TF'
resource "oci_core_instance" "extra" {
  shape = "VM.Standard3.Flex"
}
TF
expect_fail "a second instance with another shape"

copy; cat >> "$TMP/m/network.tf" <<'TF'
resource "oci_load_balancer_load_balancer" "lb" {
  shape = "flexible"
}
TF
expect_fail "a load balancer"

copy; cat > "$TMP/m/extra.tf.json" <<'TF'
{"resource": {"oci_core_instance": {"x": {"shape": "VM.Standard.E4.Flex"}}}}
TF
expect_fail "a paid shape in .tf.json"

copy; sed -i.bak 's/var.ocpus <= 4/var.ocpus <= 64/' "$TMP/m/variables.tf"
expect_fail "a lifted OCPU ceiling"

copy; sed -i.bak 's/  display_name        = "text-to-learn-k3s"/  count               = 2\n  display_name        = "text-to-learn-k3s"/' "$TMP/m/compute.tf"
grep -q 'count               = 2' "$TMP/m/compute.tf"; expect_fail "count = 2 on the A1 instance"

copy; cat >> "$TMP/m/compute.tf" <<'TF'
resource "oci_core_instance" "second" {
  shape = "VM.Standard.A1.Flex"
}
TF
expect_fail "a second A1 instance"

copy; mkdir -p "$TMP/m/modules/vm"; printf 'resource "x" "y" {\n  shape = var.shape\n}\n' > "$TMP/m/modules/vm/main.tf"
expect_fail "a variable shape in a subdirectory"

copy; printf 'module "vm" {\n  source = "./modules/vm"\n}\n' >> "$TMP/m/compute.tf"
expect_fail "a module block"

copy; printf 'resource "oci_containerengine_node_pool" "np" {\n  node_shape = "VM.Standard.E5.Flex"\n}\n' >> "$TMP/m/compute.tf"
expect_fail "a paid node_shape"

copy; sed -i.bak 's/condition     = var.ocpus >= 1 \&\& var.ocpus <= 4/condition     = true # var.ocpus <= 4/' "$TMP/m/variables.tf"
grep -q 'true # var.ocpus' "$TMP/m/variables.tf"; expect_fail "an OCPU ceiling left only in a comment"

copy; sed -i.bak 's/var.boot_volume_gbs + var.data_volume_gbs <= 200/var.boot_volume_gbs + var.data_volume_gbs <= 2000/' "$TMP/m/variables.tf"
expect_fail "a lifted storage ceiling"

echo "check-guardrails: all cases behave"
