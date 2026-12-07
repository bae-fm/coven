#!/bin/bash
# Runs clippy, with the typed lints beside clippy's own, over coven's
# workspace: `tools/typed-lints/clippy.sh <cargo args> [-- <clippy args>]`,
# as `cargo clippy` takes them. It does what cargo-clippy does with
# clippy-driver: runs `cargo check` with the typed lints' driver as the
# workspace's rustc wrapper and the clippy arguments in CLIPPY_ARGS, which the
# driver reads. The wrapper is typed-lints-rustc, which runs the driver with
# rustc writing every function's MIR into each workspace crate's metadata
# (driver/src/rustc.rs). cargo may run on another build machine: driver.sh
# runs first on whichever machine runs it and points tools/typed-lints/built
# at the driver there.
#
# With --unused-pub, which needs --workspace and --all-targets, the unused-pub
# check's report runs after the compile: it reads the record each workspace
# crate's compile wrote beside its metadata and names each `pub` item no crate
# of the workspace uses (driver/src/unused_pub.rs). It reads cargo's messages
# of the build, which name each crate's metadata file whether cargo compiled
# the crate or found it fresh, so cargo runs on this machine, where the
# records are: `builds cargo` runs a command that sets --message-format here.
set -euo pipefail
cd "$(dirname "$0")/../.."
case "$(rustc -vV | sed -n 's/^host: //p')" in
*windows*) exe=.exe ;;
*) exe= ;;
esac

cargo_args=()
clippy_args=""
unused_pub=0
workspace=0
all_targets=0
while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do
    case "$1" in
    --unused-pub) unused_pub=1 ;;
    --workspace) workspace=1 && cargo_args+=("$1") ;;
    --all-targets) all_targets=1 && cargo_args+=("$1") ;;
    *) cargo_args+=("$1") ;;
    esac
    shift
done
[ "$#" -gt 0 ] && shift
for arg in "$@"; do
    clippy_args+="${arg}__CLIPPY_HACKERY__"
done

wrapper="$PWD/tools/typed-lints/built/typed-lints-rustc$exe"
if [ "$unused_pub" = 0 ]; then
    BUILDS_CARGO_BEFORE=tools/typed-lints/driver.sh \
        RUSTC_WORKSPACE_WRAPPER="$wrapper" CLIPPY_ARGS="$clippy_args" \
        exec scripts/cargo.sh check "${cargo_args[@]}"
fi
if [ "$workspace" = 0 ] || [ "$all_targets" = 0 ]; then
    echo "tools/typed-lints/clippy.sh: --unused-pub reads the uses of every crate and test: give --workspace and --all-targets" >&2
    exit 2
fi
# The report starts with cargo, so the driver is in place before either.
tools/typed-lints/driver.sh
RUSTC_WORKSPACE_WRAPPER="$wrapper" CLIPPY_ARGS="$clippy_args" \
    scripts/cargo.sh check "${cargo_args[@]}" --message-format=json-diagnostic-rendered-ansi |
    "$PWD/tools/typed-lints/built/typed-lints-unused-pub$exe" "$PWD"
