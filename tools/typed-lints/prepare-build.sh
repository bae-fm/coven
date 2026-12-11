#!/bin/sh
# Puts in place what building the typed lints needs beside their own source:
# the toolchain's compiler crates (rustup's rustc-dev component), and clippy's
# source at the commit the toolchain's rustc was built from, which clippy/
# leads to. Only that source compiles against the toolchain's compiler crates,
# and only it holds the lints the toolchain's own clippy runs. rust-lang/rust
# keeps it in src/tools/clippy; this fetches that folder alone, once per
# commit on this machine, into a folder every checkout shares
# (toolchain.sh's clippy_home), and points clippy/ at it. It does nothing
# when both are in place.
#
# It installs and downloads, so clippy.sh runs it before it builds the driver,
# and CI before the lints' own clippy and tests; a cargo build without what it
# puts in place fails and names it (cargo.sh). Bazel fetches both on its own
# (typed_lints.MODULE.bazel).
set -eu
cd "$(dirname "$0")"
. ./toolchain.sh

has_rustc_dev || rustup component add --toolchain "$toolchain" rustc-dev
[ "$clippy_commit" = "$commit" ] && exit 0

shared="$clippy_home/$commit"
if [ ! -e "$shared" ]; then
    mkdir -p "$clippy_home"
    fetched=$(mktemp -d "$clippy_home/fetch.XXXXXX")
    trap 'rm -rf "$fetched"' EXIT
    git -C "$fetched" init --quiet rust
    # A pattern with a slash before its end is anchored at the top already.
    # A leading slash would be one too many on Windows, where Git Bash turns
    # an argument starting with / into a path under Git's own install folder.
    git -C "$fetched/rust" sparse-checkout set --no-cone src/tools/clippy/
    git -C "$fetched/rust" fetch --quiet --depth 1 --filter=blob:none \
        https://github.com/rust-lang/rust "$commit"
    git -C "$fetched/rust" checkout --quiet FETCH_HEAD
    printf '%s\n' "$commit" > "$fetched/rust/src/tools/clippy/.rust-commit"
    # A link appears whole or not at all, and fails when another checkout's
    # fetch made it first; that fetch's source is the same.
    ln -s "$fetched/rust/src/tools/clippy" "$shared" 2>/dev/null && fetched=
fi
rm -rf clippy
ln -s "$shared" clippy
