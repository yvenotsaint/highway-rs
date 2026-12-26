#!/usr/bin/env bash
# verify-hw-ring.sh: prove hw-ring's `unsafe` code (Miri) and its orderings (loom), and
# check the `unsafe` code of the crates that talk to C (Miri).
#
# Usage:
#   scripts/verify-hw-ring.sh          # everything
#   scripts/verify-hw-ring.sh miri     # undefined behaviour, over 16 thread schedules
#   scripts/verify-hw-ring.sh loom     # every interleaving of the ring protocols
#   scripts/verify-hw-ring.sh ffi      # undefined behaviour in the library bindings
#
# Needs: rustup toolchain install nightly-2025-12-01 --component miri,rust-src
#
# Not covered by Miri: ShmSpscConsumer::create and ShmSpscProducer::open, because Miri
# cannot map files. They only pass the mapping's pointer to RingView, which the
# heap_ring_* tests run in full. Nor can it call C: of the bindings it runs the unit tests,
# with stand-ins written in Rust. The integration tests of hw-cgate and hw-mtesrl call C.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

NIGHTLY=nightly-2025-12-01

miri_test() {
    cargo "+$NIGHTLY" miri test --locked --target-dir target/miri -p hw-ring --lib -- "$@"
}

run_miri() {
    MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-many-seeds=0..16" miri_test
}

run_ffi() {
    for crate in hw-cgate hw-mtesrl hw-client-c; do
        MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-disable-isolation" \
            cargo "+$NIGHTLY" miri test --locked --target-dir target/miri -p "$crate" --lib
    done
}

run_loom() {
    # Full LTO only slows the build down.
    CARGO_PROFILE_RELEASE_LTO=off RUSTFLAGS="--cfg loom" cargo +1.91.1 test --locked --release \
        --target-dir target/loom -p hw-ring --test loom_protocol
}

case "${1:-all}" in
    miri) run_miri ;;
    loom) run_loom ;;
    ffi) run_ffi ;;
    all) run_miri; run_loom; run_ffi ;;
    *) sed -n '2,10p' "$0" >&2; exit 2 ;;
esac
echo "verify-hw-ring ${1:-all}: PASS"
