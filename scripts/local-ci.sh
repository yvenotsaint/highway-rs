#!/usr/bin/env bash
# local-ci.sh: the gate to run before opening or merging a PR.
#
# Usage:
#   MAVR_DOCS=<docs clone> scripts/local-ci.sh              # full gate
#   MAVR_DOCS=<docs clone> scripts/local-ci.sh --offline    # use the local cargo cache only
#
# The CR-RUST-STD ratchet scripts come from the docs clone named by MAVR_DOCS, or
# from ../docs. Counts may only fall; lower a baseline with `--ratchet-down`.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1

# The baselines are counts from this exact clippy; another version counts differently.
export RUSTUP_TOOLCHAIN=1.91.1

CARGO_EXTRA=()
while [ $# -gt 0 ]; do
    case "$1" in
        --offline) CARGO_EXTRA+=("--offline") ;;
        -h|--help) sed -n '2,9p' "$0"; exit 0 ;;
        *) echo "unknown flag: $1" >&2; exit 2 ;;
    esac
    shift
done

fail=0
run_gate() {
    local name=$1
    shift
    printf '\n==> [local-ci] %s\n' "$name"
    if "$@"; then
        echo "PASS: $name"
    else
        echo "FAIL: $name" >&2
        fail=1
    fi
}

run_gate "hot-path dependency boundaries" \
    bash scripts/check-hw-boundaries.sh ${CARGO_EXTRA[@]+"${CARGO_EXTRA[@]}"}

# A gate that skips itself reads as a pass, so missing scripts are a failure.
CR_SCRIPTS=""
for docs in "${MAVR_DOCS:-}" "$ROOT/../docs"; do
    if [ -n "$docs" ] && [ -f "$docs/scripts/check-cr-ratchet.py" ] \
        && [ -f "$docs/scripts/check-conventions.sh" ]; then
        CR_SCRIPTS="$docs/scripts"
        break
    fi
done
if [ -z "$CR_SCRIPTS" ]; then
    echo "FAIL: check-cr-ratchet.py and check-conventions.sh not found; set MAVR_DOCS" >&2
    fail=1
else
    run_gate "CR-RUST-STD clippy ratchet" python3 "$CR_SCRIPTS/check-cr-ratchet.py" \
        --repo "$ROOT" --lib-only ${CARGO_EXTRA[@]+"${CARGO_EXTRA[@]}"}
    run_gate "CR-RUST-STD conventions ratchet" bash "$CR_SCRIPTS/check-conventions.sh" \
        --repo "$ROOT" --baseline cr-conventions-baseline.json
fi

run_gate "clippy" cargo clippy ${CARGO_EXTRA[@]+"${CARGO_EXTRA[@]}"} --locked --workspace --all-targets
run_gate "tests" cargo test ${CARGO_EXTRA[@]+"${CARGO_EXTRA[@]}"} --locked --workspace
run_gate "hw-ring Miri and loom" bash scripts/verify-hw-ring.sh

echo
if [ "$fail" -eq 0 ]; then
    echo "local-ci: PASS"
else
    echo "local-ci: FAIL (do not merge)" >&2
fi
exit "$fail"
