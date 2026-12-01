#!/usr/bin/env bash
# Static guardrails on the OCI Terraform (CI job `terraform`), so a change that would leave Always
# Free fails before anyone runs `terraform apply`:
#
#   - every `*shape` attribute (shape, node_shape, ...) in the module is the literal
#     "VM.Standard.A1.Flex": never a variable or local, which a tfvars file could override;
#   - exactly one `oci_core_instance`, with no `count` or `for_each` (two A1 VMs at the ceiling
#     would exceed the free OCPUs);
#   - no `module` blocks (their contents would escape this check) and no load balancer resource;
#   - the OCPU, memory and total-storage validations are still in place.
#
#   check-guardrails.sh [module dir]     (default: deploy/terraform/oci)
#
# Every .tf and .tf.json under the directory is checked, subdirectories included. Run after
# `terraform fmt -check`, so every attribute is on its own line in canonical form.
set -euo pipefail

DIR="${1:-$(dirname "$0")/oci}"
ALLOWED='VM.Standard.A1.Flex'
fail=0
err() { echo "guardrail: $*" >&2; fail=1; }

hcl=() json=()
while IFS= read -r f; do hcl+=("$f"); done < <(find "$DIR" -name .terraform -prune -o -type f -name '*.tf' -print | sort)
while IFS= read -r f; do json+=("$f"); done < <(find "$DIR" -name .terraform -prune -o -type f -name '*.tf.json' -print | sort)
(( ${#hcl[@]} + ${#json[@]} > 0 )) || { echo "guardrail: no Terraform files in $DIR" >&2; exit 1; }

# Comments removed, so a commented-out line can neither trip nor satisfy a check.
code() { sed -E 's/[[:space:]]*(#|\/\/).*$//' ${hcl[@]+"${hcl[@]}"} /dev/null; }

count=0
for f in ${hcl[@]+"${hcl[@]}"}; do
  while IFS= read -r hit; do
    value=$(sed -E 's/^[0-9]+:[[:space:]]*[a-z_]*shape[[:space:]]*=[[:space:]]*//; s/[[:space:]]*(#.*)?$//' <<<"$hit")
    count=$((count + 1))
    [[ "$value" == "\"$ALLOWED\"" ]] || err "non-A1 or non-literal shape in $f: $hit"
  done < <(grep -nE '^[[:space:]]*[a-z_]*shape[[:space:]]*=' "$f" || true)
done
for f in ${json[@]+"${json[@]}"}; do
  while IFS= read -r value; do
    count=$((count + 1))
    [[ "$value" == "\"$ALLOWED\"" ]] || err "non-A1 or non-literal shape in $f: $value"
  done < <(jq -c '.. | objects | to_entries[] | select(.key | test("shape$")) | .value' "$f")
  jq -e '.resource // {} | keys[] | select(test("^oci_(network_)?load_balancer"))' "$f" >/dev/null \
    && err "load balancer resource in $f"
  jq -e '(.module // {} | length > 0) or (.resource.oci_core_instance // {} | length > 0)' "$f" >/dev/null \
    && err "modules and instances must be in HCL, where this check can see them: $f"
done
(( count > 0 )) || err "no shape found: the instance must pin \"$ALLOWED\""

instances=$(code | grep -cE '^resource[[:space:]]+"oci_core_instance"' || true)
[[ "$instances" == 1 ]] || err "want exactly one oci_core_instance, found $instances"
# count / for_each directly inside the instance block (nested blocks start deeper).
code | awk '
  /^resource[[:space:]]+"oci_core_instance"/ { inside = 1; depth = 0 }
  inside { line = $0; o = gsub(/\{/, "{", line); c = gsub(/\}/, "}", line)
           if (depth == 1 && $0 ~ /^[[:space:]]*(count|for_each)[[:space:]]*=/) { print; bad = 1 }
           depth += o - c; if (depth == 0 && o + c > 0) inside = 0 }
  END { exit bad }' >/dev/null || err "the instance must not use count or for_each"

code | grep -qE '^module[[:space:]]+"' && err "no module blocks: their resources would escape this check"
code | grep -qE '^resource[[:space:]]+"oci_(network_)?load_balancer' \
  && err "load balancers are never free here; public traffic arrives through the Cloudflare Tunnel"

code | grep -qE '^[[:space:]]*condition[[:space:]]*=.*var\.ocpus[[:space:]]*<=[[:space:]]*4([^0-9]|$)' \
  || err "the ocpus <= 4 validation is gone"
code | grep -qE '^[[:space:]]*condition[[:space:]]*=.*var\.memory_in_gbs[[:space:]]*<=[[:space:]]*24([^0-9]|$)' \
  || err "the memory_in_gbs <= 24 validation is gone"
code | grep -qE '^[[:space:]]*condition[[:space:]]*=.*var\.boot_volume_gbs[[:space:]]*\+[[:space:]]*var\.data_volume_gbs[[:space:]]*<=[[:space:]]*200([^0-9]|$)' \
  || err "the 200 GB total storage validation is gone"

(( fail == 0 )) && echo "guardrails: OK ($count shape(s), all $ALLOWED; one instance; no load balancer, no modules)"
exit "$fail"
