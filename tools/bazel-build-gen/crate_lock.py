"""Fails when a Bazel crate lock differs from its Cargo.lock.

Usage: crate_lock.py --repin COMMAND... --lock CARGO_LOCK CRATE_LOCK...

Bazel builds the crates that a crate lock (cargo-bazel-lock.json) names, and a
repin writes that file. rules_rust's own check that a crate lock is current
reads the manifests that the universe lists and never a Cargo.lock, so it
misses what `cargo update` changes. A universe whose manifest gen.py writes
takes its versions from the workspace's Cargo.lock, so that is the file to
compare its crate lock with. Each --repin is one command of those that repin,
in the order to run them.

coven's and bae's workspaces both run it: bae runs this file at the coven
revision it pins.
"""

import argparse
import json
import sys
import tomllib
from pathlib import Path


def cargo_source(package):
    """What pins a Cargo.lock package's source: the checksum of a registry
    crate, the commit of a git crate, and None for a path crate."""
    source = package.get("source", "")
    return source.rpartition("#")[2] if source.startswith("git+") else package.get("checksum")


def crate_source(crate):
    """What pins a crate lock crate's source, as cargo_source gives it."""
    match crate["repository"]:
        case None:
            return None
        case {"Http": {"sha256": checksum}}:
            return checksum
        case {"Git": {"commitish": {"Rev": commit}}}:
            return commit
        case other:
            sys.exit(f"cannot read the source of {crate['name']} {crate['version']}: {other}")


def dependency_ids(value):
    """The "name version" of each crate that a crate lock crate depends on. The
    lock lists them by kind, and by platform below that."""
    if isinstance(value, dict):
        if "id" in value and "target" in value:
            yield value["id"]
        else:
            for inner in value.values():
                yield from dependency_ids(inner)
    elif isinstance(value, list):
        for inner in value:
            yield from dependency_ids(inner)


def differences(cargo_lock, crate_lock):
    """A line for each crate of the crate lock that Cargo.lock pins otherwise.
    Cargo.lock may pin more: a crate that only an unused feature asks for."""
    packages = cargo_lock["package"]
    versions = {}
    for package in packages:
        versions.setdefault(package["name"], []).append(package["version"])
    pinned = {}
    for package in packages:
        dependencies = set()
        for dependency in package.get("dependencies", []):
            # Cargo.lock leaves out the version of a crate that it pins once.
            name, *version = dependency.split(" ")
            dependencies.add(f"{name} {version[0] if version else versions[name][0]}")
        pinned[f"{package['name']} {package['version']}"] = (cargo_source(package), dependencies)

    lines = []
    for crate_id, crate in sorted(crate_lock["crates"].items()):
        # The root package of a generated universe is no crate of Cargo.lock.
        if crate_id in crate_lock["workspace_members"] and crate["name"] not in versions:
            continue
        if crate_id not in pinned:
            lines.append(f"Cargo.lock does not pin {crate_id}")
            continue
        source, dependencies = pinned[crate_id]
        if crate_source(crate) != source:
            lines.append(f"Cargo.lock pins {crate_id} at {source}, not {crate_source(crate)}")
        for dependency in sorted(set(dependency_ids(crate)) - dependencies):
            lines.append(f"In Cargo.lock, {crate_id} does not depend on {dependency}")
    return lines


def main(args=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--repin", action="append", required=True)
    parser.add_argument("--lock", nargs=2, action="append", required=True, metavar=("CARGO_LOCK", "CRATE_LOCK"))
    options = parser.parse_args(args)

    stale = []
    for cargo_lock, crate_lock in options.lock:
        lines = differences(
            tomllib.loads(Path(cargo_lock).read_text(encoding="utf-8")),
            json.loads(Path(crate_lock).read_text(encoding="utf-8")),
        )
        if lines:
            stale.append(
                f"{crate_lock} is out of date, so Bazel builds crates that {cargo_lock} does not pin:\n  "
                + "\n  ".join(lines)
            )
    if stale:
        sys.exit("\n".join(stale) + "\nTo repin the crates, run:\n  " + "\n  ".join(options.repin))


if __name__ == "__main__":
    main()
