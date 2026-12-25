"""Formats named files of the workspace (the check convention's //:format).

Usage: bazel run //:format -- [--check] <file>...

Each path is relative to the workspace's top. A Rust file goes through
rustfmt, with the nearest rustfmt.toml above it. A file that can change the Bazel build files
also runs the BUILD generator (tools/bazel-build-gen), so they stay current.
A Cargo.toml, Cargo.lock, BUILD.bazel or .bazelignore (they make the crates'
targets and the package list), or the generator or its settings, rewrites
every file it writes. A Rust file that is new, gone, or holds an
include_str!, a #[path] module, a `not(feature …)` cfg or an inner `#![cfg(…)]`,
which the generator reads, rewrites only its own crate's BUILD file
(--crates-of). A
file no step takes is left alone.

Without --check, it changes the files in place and prints each file it
changed, generated ones included, one path per line. With --check, it changes nothing, prints each file it would
change and exits 1 when there is one.

RUSTFMT names the toolchain's rustfmt and BUILD_GEN the generator
(bazel/format.bzl).
"""

import os
import re
import subprocess
import sys
from pathlib import Path

GENERATOR = Path(os.environ["BUILD_GEN"]).absolute()


# What in a Rust file the generator reads: the files it includes, the modules
# it names by path, the code a crate compiles only without a feature, and an
# inner cfg, which can leave a file out of that build.
GENERATOR_READS = re.compile(r"include_(?:str|bytes)!|#\[path\b|not\(feature|#!\[\s*cfg\b")


def workspace_input(path):
    """Whether the file can change every crate's Bazel files: a manifest, the
    lock, a BUILD file or .bazelignore (they make the package list), or the
    generator and its settings."""
    return (
        Path(path).name in ("Cargo.toml", "Cargo.lock", "BUILD.bazel", ".bazelignore")
        or path.startswith("tools/bazel-build-gen/")
        or path == "bazel/build_gen_config.py"
    )


def crate_input(root, path):
    """Whether a Rust file can change its own crate's BUILD file: it is new or
    gone, or it holds what the generator reads."""
    if not path.endswith(".rs"):
        return False
    full = root / path
    if not full.is_file():
        return True
    in_head = subprocess.run(
        ["git", "cat-file", "-e", f"HEAD:{path}"], cwd=root, stderr=subprocess.DEVNULL
    ).returncode == 0
    return not in_head or GENERATOR_READS.search(full.read_text(encoding="utf-8")) is not None


def changed_files(root):
    """The files git sees as changed or new, with their contents' hashes."""
    out = subprocess.run(
        ["git", "status", "--porcelain", "-z", "--untracked-files=all"],
        cwd=root,
        stdout=subprocess.PIPE,
        check=True,
        text=True,
    ).stdout
    paths = [entry[3:] for entry in out.split("\0") if entry]
    hashes = {}
    for path in paths:
        full = root / path
        if full.is_file():
            hashes[path] = full.read_bytes()
    return hashes


def main():
    args = sys.argv[1:]
    check = "--check" in args
    files = [a for a in args if a != "--check"]
    root = Path(os.environ["BUILD_WORKSPACE_DIRECTORY"])
    changes = []

    rust = [f for f in files if f.endswith(".rs") and (root / f).is_file()]
    if rust:
        command = [os.environ["RUSTFMT"]]
        listed = subprocess.run(
            command + ["--check", "-l"] + rust, cwd=root, stdout=subprocess.PIPE, text=True
        )
        if listed.returncode not in (0, 1):
            sys.exit(listed.returncode)
        would = [line for line in listed.stdout.splitlines() if line]
        if would and not check:
            subprocess.run(command + rust, cwd=root, check=True)
        changes += [os.path.relpath(path, root) for path in would]

    whole = any(workspace_input(f) for f in files)
    crates = [f for f in files if crate_input(root, f)]
    if whole or crates:
        before = changed_files(root)
        generate = [str(GENERATOR), "--root", str(root)]
        if not whole:
            generate += ["--crates-of"] + crates
        if check:
            result = subprocess.run(generate + ["--check"], cwd=root, stderr=subprocess.PIPE, text=True)
            lines = result.stderr.splitlines()
            if result.returncode != 0 and not (lines and lines[0].startswith("These Bazel files differ")):
                sys.exit(result.stderr)
            if result.returncode != 0:
                changes += [line.strip() for line in lines[1:] if line.strip()]
        else:
            subprocess.run(generate, cwd=root, check=True)
            after = changed_files(root)
            # A file the generator put back as git has it leaves the list.
            changes += [path for path in before.keys() | after.keys() if before.get(path) != after.get(path)]

    for path in sorted(set(changes)):
        print(path)
    if check and changes:
        sys.exit(1)


main()
