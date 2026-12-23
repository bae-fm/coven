#!/usr/bin/env python3
"""Publish the workspace's crates to crates.io (.github/workflows/publish-crates.yml).

    scripts/publish_crates.py report   names each crate that cannot be published
                                       as it is, with the reasons
    scripts/publish_crates.py upload   uploads each crate whose version crates.io
                                       lacks, a crate's dependencies before it

The crates are the workspace's members, less those with `publish = false`.

An upload cannot be undone, so `upload` refuses before its first one when
CARGO_REGISTRY_TOKEN is unset or `report` names a crate. crates.io takes five
new crates at once and then one each ten minutes: `upload` waits until the time
that crates.io's refusal gives. A run that stops is started again, and goes on
with the crates that crates.io lacks.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import tomllib
import urllib.error
import urllib.request

TOKEN = "CARGO_REGISTRY_TOKEN"
API = "https://crates.io/api/v1/crates/"
RETRY_AFTER = re.compile(r"Please try again after (\w{3}, \d{2} \w{3} \d{4} \d{2}:\d{2}:\d{2}) GMT")


def upload_order(packages):
    """The packages to publish, each after the ones it depends on."""
    published = {package["name"]: package for package in packages if package["publish"] != []}
    ordered = {}

    def add(name, dependents):
        if name in ordered:
            return
        if name in dependents:
            sys.exit(f"{' -> '.join([*dependents, name])}: these crates depend on each other, and one must go first")
        for dependency in published[name]["dependencies"]:
            if dependency["name"] in published:
                add(dependency["name"], [*dependents, name])
        ordered[name] = published[name]

    for name in sorted(published):
        add(name, [])
    return list(ordered.values())


def blocked(packages, patches, registered):
    """Why each package cannot be published as it is: {name: [reasons]}.

    packages is in upload order, patches is the workspace's [patch.crates-io],
    and registered is what crates.io answers for each name it has.
    """
    reasons = {}
    for package in packages:
        name = package["name"]
        found = []
        crate = registered.get(name)
        if crate is not None and crate["repository"] != package["repository"]:
            found.append(f"crates.io has a crate {name} of another project ({crate['repository']})")
        found += [f"its manifest has no {field}" for field in ("description", "license", "repository") if not package[field]]
        dependencies = sorted({dependency["name"] for dependency in package["dependencies"]})
        found += [
            f"the workspace takes {dependency} from {patches[dependency].get('git', 'a patch')}, "
            f"and a published crate takes it from crates.io"
            for dependency in dependencies
            if dependency in patches
        ]
        if upstream := [dependency for dependency in dependencies if dependency in reasons]:
            found.append(f"it depends on {', '.join(upstream)}")
        if found:
            reasons[name] = found
    return reasons


def retry_time(message):
    """When crates.io takes another upload, from its refusal; None for another failure."""
    match = RETRY_AFTER.search(message)
    if match is None:
        return None
    return datetime.strptime(match[1], "%a, %d %b %Y %H:%M:%S").replace(tzinfo=timezone.utc)


def registered_crate(name):
    """What crates.io has of a crate: its repository and versions; None when it has none."""
    request = urllib.request.Request(API + name, headers={"User-Agent": "publish-crates"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            answer = json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    return {
        "repository": answer["crate"]["repository"],
        "versions": {version["num"] for version in answer["versions"]},
    }


def upload(package):
    """Upload one crate. The workflow verified the package before this step."""
    while True:
        result = subprocess.run(
            ["cargo", "publish", "--locked", "--no-verify", "-p", package["name"]],
            stderr=subprocess.PIPE,
            text=True,
        )
        sys.stderr.write(result.stderr)
        if result.returncode == 0:
            return
        retry = retry_time(result.stderr)
        if retry is None:
            sys.exit(f"cargo could not publish {package['name']}")
        wait = max(0, (retry - datetime.now(timezone.utc)).total_seconds()) + 5
        print(f"crates.io takes {package['name']} after {retry:%H:%M:%S} UTC", flush=True)
        time.sleep(wait)


def report(reasons, total):
    lines = [f"{total - len(reasons)} of {total} crates can be published as they are."]
    lines += [f"- `{name}`: {'; '.join(found)}" for name, found in reasons.items()]
    print("\n".join(lines))
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as file:
            file.write("\n".join(["## Crates that cannot be published as they are", "", *lines, ""]))


def main():
    if sys.argv[1:] not in (["report"], ["upload"]):
        sys.exit(__doc__)
    uploads = sys.argv[1] == "upload"
    if uploads and not os.environ.get(TOKEN):
        sys.exit(f"The repository has no secret {TOKEN}, the crates.io token that uploads need. Nothing was uploaded.")
    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"], stdout=subprocess.PIPE, check=True
        ).stdout
    )
    root = tomllib.loads((Path(metadata["workspace_root"]) / "Cargo.toml").read_text(encoding="utf-8"))
    packages = upload_order(metadata["packages"])
    registered = {}
    for package in packages:
        if (crate := registered_crate(package["name"])) is not None:
            registered[package["name"]] = crate
    reasons = blocked(packages, root.get("patch", {}).get("crates-io", {}), registered)
    report(reasons, len(packages))
    if not uploads:
        return
    if reasons:
        sys.exit("Nothing was uploaded: an upload cannot be undone, and the crates above cannot all follow.")
    for package in packages:
        if package["version"] in registered.get(package["name"], {"versions": set()})["versions"]:
            print(f"crates.io has {package['name']} {package['version']}", flush=True)
            continue
        upload(package)


if __name__ == "__main__":
    main()
