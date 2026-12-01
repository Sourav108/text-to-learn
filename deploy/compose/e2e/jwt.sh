#!/usr/bin/env bash
# Local JWT issuer for the compose end-to-end test. Needs only openssl, perl and jq.
#
#   jwt.sh keys            generate an RSA key and publish its JWKS under .keys/www
#   jwt.sh token <sub> [permission...]
#                          print an RS256 access token for <sub>, valid 10 minutes (or
#                          E2E_TOKEN_TTL seconds), with
#                          the given Auth0 RBAC permissions (e.g. admin:reports) if any
#
# The compose e2e override serves .keys/www at http://jwks/ and points the API's
# AUTH0_ISSUER_URI there, so the API validates these tokens through its normal
# Auth0 path: JWKS fetch, RS256 signature, exp, iss and aud. The key is created
# per run and never committed.
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)/.keys"
ISSUER="${E2E_ISSUER:-http://jwks/}"
AUDIENCE="${E2E_AUDIENCE:-https://api.text-to-learn.e2e}"
KID="e2e"

b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }

case "${1:-}" in
  keys)
    mkdir -p "$DIR/www/.well-known"
    (umask 077 && openssl genrsa -out "$DIR/key.pem" 2048 2>/dev/null)
    n=$(openssl rsa -in "$DIR/key.pem" -noout -modulus | cut -d= -f2 | perl -ne 'chomp; print pack("H*", $_)' | b64url)
    jq -n --arg n "$n" --arg kid "$KID" \
      '{keys: [{kty: "RSA", use: "sig", alg: "RS256", kid: $kid, n: $n, e: "AQAB"}]}' \
      > "$DIR/www/.well-known/jwks.json"
    chmod 755 "$DIR" "$DIR/www" "$DIR/www/.well-known"
    chmod 644 "$DIR/www/.well-known/jwks.json"
    ;;
  token)
    sub="${2:?usage: jwt.sh token <sub> [permission...]}"
    perms=$(jq -cn '$ARGS.positional' --args "${@:3}")
    now=$(date +%s)
    header=$(jq -cn --arg kid "$KID" '{alg: "RS256", typ: "JWT", kid: $kid}' | b64url)
    payload=$(jq -cn --arg sub "$sub" --arg iss "$ISSUER" --arg aud "$AUDIENCE" --argjson now "$now" --argjson ttl "${E2E_TOKEN_TTL:-600}" \
      --argjson perms "$perms" \
      '{sub: $sub, iss: $iss, aud: $aud, iat: $now, exp: ($now + $ttl)}
       + (if ($perms | length) > 0 then {permissions: $perms} else {} end)' | b64url)
    sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha256 -sign "$DIR/key.pem" -binary | b64url)
    printf '%s.%s.%s\n' "$header" "$payload" "$sig"
    ;;
  *)
    echo "usage: $0 keys | token <sub> [permission...]" >&2
    exit 2
    ;;
esac
