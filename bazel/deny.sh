#!/bin/bash
# cargo deny check advisories bans licenses over the workspace's manifests in
# the test's runfiles: deny.sh <cargo-deny> <cargo> <rustc>. cargo metadata
# asks rustc for its version.
set -euo pipefail
deny=$PWD/$1
export CARGO=$PWD/$2
# cargo-deny fetches the advisory database into CARGO_HOME: one folder of
# the machine's temporary space keeps it between runs.
export CARGO_HOME="${TMPDIR:-/tmp}/coven-cargo-deny-home"
export RUSTC=$PWD/$3
export PATH="$(dirname "$CARGO"):$(dirname "$RUSTC"):$PATH"
exec "$deny" --manifest-path Cargo.toml check advisories bans licenses
