#!/usr/bin/env bash
# check-hw-boundaries.sh: enforce zero-async / zero-HTTP dependency boundaries
# on Highway's hot-path library crates (analogous to quant-rs's boundary guard).
#
# Usage:
#   scripts/check-hw-boundaries.sh
#   scripts/check-hw-boundaries.sh --offline

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

HOT_PATH_CRATES=(
  hw-types
  hw-access
  hw-ring
  hw-lvc
  hw-proto
  hw-gateway
  hw-client
  hw-fast
)

BANNED_PATTERN='^(tokio|reqwest|ureq|redis|serde_json|tokio-tungstenite|tungstenite|axum|tonic|sqlx|hyper)[[:space:]]'

failures=0

for crate in "${HOT_PATH_CRATES[@]}"; do
  tree_out=$(cargo tree "$@" -e normal --prefix none -p "$crate")
  hits=$(printf '%s\n' "$tree_out" | grep -E "$BANNED_PATTERN" || true)
  if [[ -n "$hits" ]]; then
    echo "FAIL: hot-path crate '$crate' depends on banned async/HTTP/store crate(s):" >&2
    printf '  %s\n' "$hits" >&2
    failures=$((failures + 1))
  else
    echo "OK: $crate"
  fi
done

if [[ "$failures" -gt 0 ]]; then
  echo "FAILED: ${failures} hot-path crate(s) violated dependency boundaries." >&2
  exit 1
fi

echo "All ${#HOT_PATH_CRATES[@]} hot-path crates satisfy zero-async dependency boundaries."
