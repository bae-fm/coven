"""The crate manifests that cargo resolves a workspace from, as cargo's
directory sources, written from the archives of the packages that a Cargo.lock
names.

Usage: python3 cargo_sources.py crates LIST OUT
       python3 cargo_sources.py git ARCHIVE OUT NAME@VERSION...
       python3 cargo_sources.py config OUT CRATES_FOLDER [SOURCE FOLDER]...

cargo resolves a workspace from each third-party package's manifest and from
which targets the package has, and reads none of its Rust code. So a package's
folder, OUT/packages/NAME-VERSION, holds its Cargo.toml, cargo's checksum file,
and an empty file at the path of each .rs file by which cargo finds a target.

`crates` writes packages of crates.io. Each line of LIST is "NAME VERSION
SHA256 ARCHIVE".

`git` writes the named packages of one commit of a git repository, from an
archive of the commit. A package there may inherit fields from its workspace,
so its folder's manifest names the folder OUT/workspaces/N, which holds the
workspace's manifest.

`config` writes to OUT the cargo configuration that replaces each source of a
Cargo.lock by a packages folder: crates.io by CRATES_FOLDER, and each git
SOURCE, as the lock writes it, by the FOLDER after it. The folders are relative
to OUT's folder.

gen.py's --cargo-sources reads that configuration.
"""

import json
import posixpath
import re
import sys
import tarfile
import tomllib
import urllib.parse
from pathlib import Path

# Stands in the configuration for the folder that holds it, which only its
# reader knows.
FOLDER = "@FOLDER@"

# The .rs files by which cargo finds a package's targets.
TARGET_FILE = re.compile(r"build\.rs|src/(lib|main)\.rs|(src/bin|tests|examples|benches)/[^/]+(\.rs|/main\.rs)")


def read_archive(archive):
    """The path of each file of an archive below the archive's one top folder,
    and the text of each Cargo.toml by its folder there."""
    paths, manifests = [], {}
    with tarfile.open(archive, "r|gz") as tar:
        for member in tar:
            if member.isdir():
                continue
            path = member.name.partition("/")[2]
            if ".." in path.split("/"):
                sys.exit(f"{archive}: {member.name} is no path below its top folder")
            paths.append(path)
            if posixpath.basename(path) == "Cargo.toml" and member.isfile():
                manifests[posixpath.dirname(path)] = tar.extractfile(member).read().decode()
    return paths, manifests


def write_package(out, name, version, checksum, manifest, paths, folder):
    """A package's folder of a directory source. paths are the archive's, and
    folder is the package's there, "" for its top."""
    package = out / "packages" / f"{name}-{version}"
    package.mkdir(parents=True)
    (package / "Cargo.toml").write_text(manifest)
    (package / ".cargo-checksum.json").write_text(json.dumps({"package": checksum, "files": {}}))
    prefix = f"{folder}/" if folder else ""
    for path in paths:
        if path.startswith(prefix) and TARGET_FILE.fullmatch(path.removeprefix(prefix)):
            target = package / path.removeprefix(prefix)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.touch()


def write_crates(listing, out):
    for line in listing.read_text().splitlines():
        name, version, checksum, archive = line.split(" ", 3)
        paths, manifests = read_archive(archive)
        write_package(out, name, version, checksum, manifests[""], paths, "")


def workspace_folder(folder, tables):
    """The folder of the workspace of the package in folder: the one it names,
    else the nearest at or above it whose manifest has a [workspace] table, or
    None."""
    named = tables[folder].get("package", {}).get("workspace")
    if named is not None:
        return posixpath.normpath(posixpath.join(folder, named)).removeprefix(".")
    while True:
        if "workspace" in tables.get(folder, {}):
            return folder
        if not folder:
            return None
        folder = posixpath.dirname(folder)


def package_version(folder, tables):
    version = tables[folder]["package"].get("version", "0.0.0")
    if isinstance(version, dict):
        return tables[workspace_folder(folder, tables)]["workspace"]["package"]["version"]
    return version


def naming_workspace(manifest, workspace):
    """The manifest with package.workspace set to the folder workspace."""
    text, count = re.subn(
        r"^\[package\][^\S\n]*(#.*)?$",
        lambda header: f"{header[0]}\nworkspace = {json.dumps(workspace)}",
        manifest,
        count=1,
        flags=re.MULTILINE,
    )
    if count != 1:
        sys.exit(f"a manifest has no [package] line:\n{manifest}")
    return text


def write_git(archive, out, wanted):
    paths, manifests = read_archive(archive)
    tables, unreadable = {}, []
    for folder, manifest in manifests.items():
        # A repository may hold manifests that are templates or broken on
        # purpose, which are no package of the lock.
        try:
            tables[folder] = tomllib.loads(manifest)
        except tomllib.TOMLDecodeError as error:
            unreadable.append(f"{folder}/Cargo.toml: {error}")
    workspaces = {}
    for name, version in (spec.split("@", 1) for spec in wanted):
        folders = [
            folder
            for folder, table in tables.items()
            if table.get("package", {}).get("name") == name and package_version(folder, tables) == version
        ]
        if len(folders) != 1:
            sys.exit(
                f"{archive} has {len(folders)} packages {name} {version}, where Cargo.lock names one"
                + "".join(f"\n  {line}" for line in unreadable)
            )
        folder = folders[0]
        manifest = manifests[folder]
        table = tables[folder]
        if "workspace" not in table and "workspace" not in table["package"]:
            root = workspace_folder(folder, tables)
            if root is not None:
                if root not in workspaces:
                    workspaces[root] = str(len(workspaces))
                    kept = out / "workspaces" / workspaces[root]
                    kept.mkdir(parents=True)
                    (kept / "Cargo.toml").write_text(manifests[root])
                manifest = naming_workspace(manifest, f"../../workspaces/{workspaces[root]}")
        write_package(out, name, version, None, manifest, paths, folder)


def directory_source(name, folder):
    return [f"[source.{name}]", f"directory = {json.dumps(f'{FOLDER}/{folder}')}", ""]


def write_config(out, crates_folder, sources):
    """sources: (a git source as Cargo.lock writes it, its packages folder)."""
    lines = ["[source.crates-io]", 'replace-with = "crates-io-packages"', ""]
    lines += directory_source("crates-io-packages", crates_folder)
    directories = {}
    for source, folder in sources:
        if folder not in directories:
            directories[folder] = f"git-packages-{len(directories)}"
            lines += directory_source(directories[folder], folder)
        replaced = source.partition("#")[0]
        url, _, query = replaced.removeprefix("git+").partition("?")
        lines += [f"[source.{json.dumps(replaced)}]", f"git = {json.dumps(url)}"]
        lines += [f"{key} = {json.dumps(value)}" for key, value in urllib.parse.parse_qsl(query)]
        lines += [f"replace-with = {json.dumps(directories[folder])}", ""]
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines))


def write_cargo_home(config, home):
    """Writes into the cargo home the configuration that `config` wrote, with
    the folders it names as absolute paths."""
    # As a TOML basic string holds it.
    folder = json.dumps(str(config.absolute().parent))[1:-1]
    (home / "config.toml").write_text(config.read_text().replace(FOLDER, folder))


def main():
    command, *arguments = sys.argv[1:]
    if command == "crates":
        listing, out = arguments
        write_crates(Path(listing), Path(out))
    elif command == "git":
        archive, out, *wanted = arguments
        write_git(archive, Path(out), wanted)
    elif command == "config":
        out, crates_folder, *sources = arguments
        write_config(Path(out), crates_folder, list(zip(sources[::2], sources[1::2], strict=True)))
    else:
        sys.exit(f"unknown command {command}")


if __name__ == "__main__":
    main()
