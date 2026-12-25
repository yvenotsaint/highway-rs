#!/usr/bin/env bash
# get-moex-fast-templates.sh: get the FAST templates that hw-adapter-moex-fast needs.
#
# They belong to MOEX, so they are not in this repository. This script takes them from the
# public server of MOEX and keeps a file only if its SHA-256 is the one that the adapter was
# written for. If MOEX has published a new version, compare it with the old one first.
#
# Usage:
#   scripts/get-moex-fast-templates.sh DIRECTORY
#
# To run the tests of the adapter with these templates:
#   HW_MOEX_FAST_TEMPLATES=DIRECTORY cargo test -p hw-adapter-moex-fast
#
# MOEX_FAST_SERVER replaces the address of the server, for example by that of a mirror.

set -euo pipefail

if [[ $# -ne 1 || $1 == -* ]]; then
  echo "usage: $0 DIRECTORY" >&2
  exit 2
fi
target=$1
server=${MOEX_FAST_SERVER:-https://ftp.moex.com/pub/FAST}

sha256() {
  if command -v sha256sum >/dev/null; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

mkdir -p "$target"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# get PATH_ON_SERVER LOCAL_NAME SHA256
get() {
  if [[ -f "$target/$2" && $(sha256 "$target/$2") == "$3" ]]; then
    echo "$target/$2 is already there"
    return
  fi
  curl --fail --location --silent --show-error --output "$tmp/$2" "$server/$1"
  local found
  found=$(sha256 "$tmp/$2")
  if [[ $found != "$3" ]]; then
    echo "FAIL: $server/$1 has another SHA-256" >&2
    echo "  expected $3" >&2
    echo "  found    $found" >&2
    exit 1
  fi
  mv "$tmp/$2" "$target/$2"
  echo "$target/$2"
}

get ASTS/template/FIX50SP2-2025-Oct.xml FIX50SP2-2025-Oct.xml \
  ff691f11f688cd604a2a861f0ecfe4080a4a6c313de7287048c276d745ccf603
get Spectra/prod/templates/MOEX/templates.xml spectra-templates.xml \
  84facbf784676fd1a0442297f45db4d3bba11ae938618f082beabef62a782a3f
