#!/usr/bin/env bash
# coven_gen.sh [<generator argument>...]
#
# Runs the generator of the BUILD files (gen.py) over coven with what it needs:
# the Mac's pinned cargo and rustc, and the manifests that Bazel fetches from
# the sources Cargo.lock names (@coven_cargo_sources), so that it reads no cargo
# home.
set -euo pipefail

# --- begin runfiles.bash initialization v3 ---
set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null ||
    source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null ||
    source "$0.runfiles/$f" 2>/dev/null ||
    { echo >&2 "coven_gen: cannot find $f"; exit 1; }
f=; set -e
# --- end runfiles.bash initialization v3 ---
export RUNFILES_DIR="${RUNFILES_DIR:-$0.runfiles}"

# rlocation, not an env attribute: the formatter starts this script, where no
# env attribute of this target applies.
tools=rust_macos_aarch64__aarch64-apple-darwin__stable_tools
CARGO="$(rlocation "$tools/bin/cargo")"
RUSTC="$(rlocation "$tools/bin/rustc")"
export CARGO RUSTC
generator="$(rlocation coven/tools/bazel-build-gen/gen)"
# Not resolved: the configuration names its folders of manifests relative to its
# own folder, and they are beside it in the runfiles.
sources="$(rlocation coven_cargo_sources/config.toml)"
exec "$generator" --cargo-sources "$sources" "$@"
