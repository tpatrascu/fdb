#!/usr/bin/env bash
# Build and run the tests with real file systems, see docs/CONTRIBUTING.md.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
export TMPDIR=${TMPDIR:-/var/tmp}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$here/target}
cargo build --quiet --locked --manifest-path "$here/Cargo.toml"
cargo build --quiet --locked --manifest-path "$here/../Cargo.toml" --bin pax-inspect
export FDB_PAX_INSPECT=$CARGO_TARGET_DIR/debug/pax-inspect
exec "$CARGO_TARGET_DIR/debug/device-tests" "$@"
