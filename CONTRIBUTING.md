# Contributing to highway-rs

1. **Minimal `unsafe` Surface:** All library and binary crates enforce `#![forbid(unsafe_code)]` except `hw-ring` (mmap/seqlock/broadcast ring primitives), `hw-client-c` (C FFI boundary) and `hw-cgate` (calls into the MOEX CGate library). Every `unsafe` block must carry an explicit `// SAFETY:` invariant comment.
2. **Zero-Async Hot-Path Boundary:** Run `./scripts/check-hw-boundaries.sh` before opening a PR — core crates (`hw-types`, `hw-ring`, `hw-lvc`, `hw-proto`, `hw-gateway`, `hw-client`, `hw-fast`) must have zero dependencies on async runtimes, HTTP clients, or external stores.
3. **Wire & Layout Compatibility:** `BusSlot` (128 B, 64 B aligned) and `hw-proto` frame layouts are compile-time asserted. Preserve backwards compatibility for `SourceId` custom ranges (`100..=65535`) so downstream private adapters remain drop-in compatible.
4. **Formatting & Lints:** `cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace`.
5. **Licence of Contributions:** Unless you say otherwise, what you submit is licensed under MIT or Apache-2.0, at the user's option, without further terms. Submit only what you have the right to submit. Do not add software, headers, schemas, documentation, keys or recorded market data of an exchange or vendor.
