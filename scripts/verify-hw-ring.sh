#!/usr/bin/env bash
# verify-hw-ring.sh: prove hw-ring's `unsafe` code (Miri) and its orderings (loom).
#
# Usage:
#   scripts/verify-hw-ring.sh          # everything
#   scripts/verify-hw-ring.sh miri     # undefined behaviour, over 16 thread schedules
#   scripts/verify-hw-ring.sh races    # the two known data races are still the only ones
#   scripts/verify-hw-ring.sh loom     # every interleaving of the ring protocols
#
# Needs: rustup toolchain install nightly-2025-12-01 --component miri,rust-src
#
# Not covered by Miri, by name:
#   - ShmSpscConsumer::create and ShmSpscProducer::open: Miri cannot map files. They only
#     pass the mapping's pointer to RingView, which the heap_ring_* tests run in full.
#   - A read that overlaps a write in SeqLock and BroadcastRing: a known data race. `races`
#     fails once Miri stops reporting it, so the exemption cannot outlive the problem.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

NIGHTLY=nightly-2025-12-01
KNOWN_RACES=(
    seqlock::tests::concurrent_readers_never_observe_torn_pair
    broadcast::tests::lapped_reader_never_observes_a_torn_slot
)

miri_test() {
    cargo "+$NIGHTLY" miri test --locked --target-dir target/miri -p hw-ring --lib -- "$@"
}

run_miri() {
    MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-many-seeds=0..16" miri_test
}

run_races() {
    local test output
    for test in "${KNOWN_RACES[@]}"; do
        if output=$(MIRIFLAGS="-Zmiri-strict-provenance" miri_test --ignored --exact "$test" 2>&1); then
            echo "FAIL: $test is clean under Miri now; remove its #[cfg_attr(miri, ignore)]" >&2
            return 1
        fi
        if ! grep -q "Data race detected" <<<"$output"; then
            printf '%s\n' "$output" | tail -30 >&2
            echo "FAIL: $test failed for another reason than its known data race" >&2
            return 1
        fi
        echo "known data race confirmed: $test"
    done
}

run_loom() {
    # Full LTO only slows the build down.
    CARGO_PROFILE_RELEASE_LTO=off RUSTFLAGS="--cfg loom" cargo +1.91.1 test --locked --release \
        --target-dir target/loom -p hw-ring --test loom_protocol
}

case "${1:-all}" in
    miri) run_miri ;;
    races) run_races ;;
    loom) run_loom ;;
    all) run_miri; run_races; run_loom ;;
    *) sed -n '2,9p' "$0" >&2; exit 2 ;;
esac
echo "verify-hw-ring ${1:-all}: PASS"
