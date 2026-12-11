#!/bin/bash
# Runs clippy, with the typed lints beside clippy's own, over coven's
# workspace: `tools/typed-lints/clippy.sh <cargo args> [-- <clippy args>]`,
# as `cargo clippy` takes them. CI runs it (scripts/check.sh); elsewhere Bazel
# runs the typed lints (`--config=check`, aspect.bzl), and a run by hand, such
# as the unused-pub check's, takes `CI=1`, without which scripts/cargo.sh
# refuses to build. It does what cargo-clippy does with
# clippy-driver: runs `cargo check` with the typed lints' driver as the
# workspace's rustc wrapper and the clippy arguments in CLIPPY_ARGS, which the
# driver reads. The wrapper is typed-lints-rustc, which runs the driver with
# rustc writing every function's MIR into each workspace crate's metadata
# (driver/src/rustc.rs). It builds the driver first, in target/typed-lints.
#
# With --unused-pub, which needs --workspace and --all-targets, the unused-pub
# check's report runs after the compile: it reads the record each workspace
# crate's compile wrote beside its metadata and names each `pub` item no crate
# of the workspace uses (driver/src/unused_pub.rs). It reads cargo's messages
# of the build, which name each crate's metadata file whether cargo compiled
# the crate or found it fresh.
#
# With --with <app root> too, the check takes coven's workspace and the app's
# as one: an app that uses coven's crates and has its own scripts/cargo.sh,
# built with the same toolchain. After coven's own build, the app's
# workspace builds with this run's cargo arguments, so `--all-features`
# compiles the code behind the app's features too, and with each of coven's
# crates taken from this checkout. Both builds name both
# roots in TYPED_LINTS_UNUSED_PUB_ROOTS, so each compile counts the uses of
# both workspaces' items, and the report reads both builds' messages: the
# app's build compiles only the coven libraries the app uses, and coven's
# own build records the uses of its tests and tools.
set -euo pipefail
cd "$(dirname "$0")/../.."
case "$(rustc -vV | sed -n 's/^host: //p')" in
*windows*) exe=.exe ;;
*) exe= ;;
esac

cargo_args=()
clippy_args=""
unused_pub=0
app=
workspace=0
all_targets=0
while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do
    case "$1" in
    --unused-pub) unused_pub=1 ;;
    --with)
        [ "$#" -gt 1 ] || { echo "tools/typed-lints/clippy.sh: --with names the app's root" >&2 && exit 2; }
        app=$(cd "$2" && pwd)
        shift
        ;;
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

built="$PWD/target/typed-lints/release"
wrapper="$built/typed-lints-rustc$exe"
# The driver builds as a plain compile, never under itself, into
# target/typed-lints whatever target folder the caller's cargo takes.
build_driver() {
    tools/typed-lints/prepare-build.sh
    env -u RUSTC_WORKSPACE_WRAPPER -u CLIPPY_ARGS -u CARGO_TARGET_DIR \
        tools/typed-lints/cargo.sh build --quiet --release -p typed-lints-driver
}
if [ -n "$app" ] && [ "$unused_pub" = 0 ]; then
    echo "tools/typed-lints/clippy.sh: --with takes an app into the unused-pub check: give --unused-pub" >&2
    exit 2
fi
if [ "$unused_pub" = 0 ]; then
    build_driver
    RUSTC_WORKSPACE_WRAPPER="$wrapper" CLIPPY_ARGS="$clippy_args" \
        exec scripts/cargo.sh check "${cargo_args[@]}"
fi
if [ "$workspace" = 0 ] || [ "$all_targets" = 0 ]; then
    echo "tools/typed-lints/clippy.sh: --unused-pub reads the uses of every crate and test: give --workspace and --all-targets" >&2
    exit 2
fi
# The report starts with cargo, so the driver is in place before either.
build_driver
report="$built/typed-lints-unused-pub$exe"
messages=--message-format=json-diagnostic-rendered-ansi
if [ -z "$app" ]; then
    RUSTC_WORKSPACE_WRAPPER="$wrapper" CLIPPY_ARGS="$clippy_args" \
        scripts/cargo.sh check "${cargo_args[@]}" "$messages" | "$report" "$PWD"
    exit
fi

if [ ! -x "$app/scripts/cargo.sh" ]; then
    echo "tools/typed-lints/clippy.sh: the app $app has no scripts/cargo.sh to build it with" >&2
    exit 2
fi
# The driver compiles the app's crates with the compiler it links, which is
# this checkout's toolchain's.
if [ "$(rustc -vV)" != "$(cd "$app" && rustc -vV)" ]; then
    echo "tools/typed-lints/clippy.sh: the app $app builds with another toolchain than this checkout" >&2
    exit 2
fi
# Each of coven's crates, from this checkout, in place of the one the app
# takes from coven's repository.
source="https://github.com/bae-fm/coven"
patches=()
for manifest in crates/*/Cargo.toml; do
    name=$(sed -n 's/^name = "\(.*\)"$/\1/p' "$manifest" | head -n 1)
    patches+=(--config "patch.\"$source\".$name.path=\"$PWD/${manifest%/Cargo.toml}\"")
done
case "$exe" in
.exe) separator=";" ;;
*) separator=":" ;;
esac
# The app's Cargo.lock names the patched sources first, so that a build with
# --locked takes them, and the app's own lock goes back once the build ends.
lock=$(mktemp)
cp "$app/Cargo.lock" "$lock"
trap 'cp "$lock" "$app/Cargo.lock" && rm -f "$lock"' EXIT
(cd "$app" && scripts/cargo.sh update --workspace "${patches[@]}")
export TYPED_LINTS_UNUSED_PUB_ROOTS="$PWD$separator$app"
export RUSTC_WORKSPACE_WRAPPER="$wrapper" CLIPPY_ARGS="$clippy_args"
{
    scripts/cargo.sh check "${cargo_args[@]}" "$messages"
    (cd "$app" && scripts/cargo.sh check "${cargo_args[@]}" "${patches[@]}" "$messages")
    # The roots go in the order of the builds: the report reads each build's
    # records of the crates under its own root.
} | "$report" "$PWD" "$app"
