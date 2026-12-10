"""Formats named files of the workspace (the check convention's //:format).

Usage: bazel run //:format -- [--check] <file>...

Each path is relative to the workspace's top. A Rust file goes through
rustfmt, with rustfmt.toml. A file the Bazel build files come from also
runs the BUILD generator (tools/bazel-build-gen), so the generated files stay
current, whether the file changed, was added or is gone: a Cargo.toml,
Cargo.lock, a Rust file (its `not(feature …)` cfgs, #[path] modules and
include_str! paths change what it writes), a BUILD.bazel or .bazelignore
(they make the package list), and the generator or its settings. A file no
step takes is left alone.

Without --check, it changes the files in place and prints each file it
changed, generated ones included, one path per line, for the commit hook to
stage again. With --check, it changes nothing, prints each file it would
change and exits 1 when there is one.

RUSTFMT, CARGO and RUSTC name the toolchain's programs (bazel/format.bzl).
"""

import os
import subprocess
import sys
from pathlib import Path

GENERATOR = Path(os.environ["BUILD_GEN"]).resolve()


def generator_input(path):
    return (
        path.endswith(".rs")
        or Path(path).name in ("Cargo.toml", "Cargo.lock", "BUILD.bazel", ".bazelignore")
        or path.startswith("tools/bazel-build-gen/")
        or path == "bazel/build_gen_config.py"
    )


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
        command = [os.environ["RUSTFMT"], "--config-path", str(root / "rustfmt.toml")]
        listed = subprocess.run(
            command + ["--check", "-l"] + rust, cwd=root, stdout=subprocess.PIPE, text=True
        )
        if listed.returncode not in (0, 1):
            sys.exit(listed.returncode)
        would = [line for line in listed.stdout.splitlines() if line]
        if would and not check:
            subprocess.run(command + rust, cwd=root, check=True)
        changes += [os.path.relpath(path, root) for path in would]

    if any(generator_input(f) for f in files):
        before = changed_files(root)
        generate = [sys.executable, str(GENERATOR), "--root", str(root)]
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
