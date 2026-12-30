"""Writes the Bazel files of a Rust workspace from its Cargo manifests.

Usage: python3 gen.py [--check] [--no-git] [--rust-facts FOLDER] [--cargo-sources CONFIG] [--root DIR]
                      [--crates-of FILE...]

coven's and bae's workspaces both build with it: bae runs this file at the
coven revision it pins. DIR is the workspace's top (default: the folder that
`bazel run` started in, else the current one). The workspace describes itself
in bazel/build_gen_config.py, which this script runs with the names below
defined (Config, Variant); every name it may define is in `Settings`.

Every member crate's BUILD.bazel, the crate universes' manifests and the
crate_universe calls (bazel/crates.MODULE.bazel) come from cargo's own
resolution, so the Bazel build compiles what cargo compiles:

- `cargo metadata` gives each crate's targets and its declared dependencies.
- `cargo tree` gives, for each build configuration, the features cargo turns
  on in every crate and the dependencies it activates, on each target triple
  of the configuration.

A configuration (`Config`) is one cargo command whose resolution a Bazel
configuration builds: the first is the workspace's tests, and bae's bridge
scripts are others. A member crate's attribute selects on the configuration
(<config package>:<name>) only where the configurations that build the target
want different values; a crate the configuration does not build is
incompatible with it. A configuration's third-party crates come from its
universe, a crate_universe repository whose manifest this script writes with
the features cargo turned on.

The first configuration's universe also holds every build tool: the proc
macros, the build scripts' dependencies and the crates below them, each with
the features that any configuration turns on, so that each compiles once.
Those compile in the exec configuration, which has the first configuration's
selects (a workspace sets
--incompatible_exclude_starlark_flags_from_exec_config). So every
configuration labels a member's proc macros, and its build script's
dependencies, from the first universe, and each other universe aliases its
proc macros and its third-party build dependencies to the first universe's
crates (crate_universe's override annotations).

A variant (`Variant`) is one more cargo command whose libraries and binaries
build beside the first configuration's, as targets named <target>_<variant>,
from the same crate universe: coven's build without test code. A crate whose
features and member dependencies are the first configuration's builds no
variant target of its own.

A target's inputs are what it reads: the files its sources include_str! or
include_bytes!, a uniffi crate's Cargo.toml, and what the settings add. A
build script's data is only what the settings name.

A library built as a staticlib or a cdylib too gets those as targets that
link its rlib, so the crate compiles once.

A library or a binary whose Cargo.toml says `test = false` gets no unit test
target, as `cargo test` builds none. The generator fails when the sources of
such a target hold a test, which nothing would run. A test in the body of a
`#[macro_export]` macro_rules! that its file does not call counts as none, also
where another file of the target calls the macro (rust_facts.py).

With FEATURE_OFF_TESTS, a crate with features runs tests again without them
(`cargo test -p <crate> --no-default-features`) where that build compiles
other code that the build with them all lacks. Its integration tests and doc
tests run again when a file of the crate has a `not(…)` cfg or a `cfg!` that
names a feature, or a feature turns on a dependency outside the workspace.
Each integration test of such a crate states its features, with
`required-features` in Cargo.toml or with an inner `#![cfg(…)]` of its file
that leaves the file empty without the features. A test that states a feature
in either way does not run again, `required-features = []` means that the test
runs again without them, and the generator fails on a test file that states
neither. The crate's doc tests alone run again when the only such code is a
`cfg_attr(not(feature …), doc = …)` example. Its unit tests compile with
`test` set and with the dev-dependencies, so they run again only when a cfg in
their sources holds without the features and not with them there, or a `cfg!`
changes its value, or a feature turns on a dependency outside the workspace
that is not a dev-dependency. A cfg that only drops code without the features
leaves tests that the run with them all has run already. The tests without
features build for one configuration (FEATURE_OFF_CONFIG): with the
dependencies cargo gives the crate on that configuration's triple, and its
member dependencies as the configuration builds them.

Every package's BUILD.bazel calls check_srcs() (CHECK_SRCS_LOAD), and
bazel/packages.bzl lists every package, so the top package can gather each
kind of source file from all of them.

With --crates-of, it writes only the BUILD.bazel of each member crate that
holds one of the named files, reading no other crate's sources: a change to a
crate's Rust files changes no other file this script writes. It still asks
cargo to resolve the whole workspace.

With --check, writes nothing and fails when a file differs from what it would
write.

bazel/packages.bzl lists the BUILD.bazel files that git tracks or would add.
With --no-git, for a DIR that is no checkout, such as the runfiles of a test,
it lists each BUILD.bazel file below DIR.

With --rust-facts, it takes what it reads of the Rust files from the files
that rust_facts.py wrote in FOLDER, and reads none of the Rust files: DIR then
holds a file of any content at each one's path, by which cargo finds the
crates' targets.

With --cargo-sources, cargo reads the third-party crates' manifests from the
folders that CONFIG, a configuration that cargo_sources.py wrote, puts in place
of Cargo.lock's sources, and reads nothing from the machine's cargo home.
"""

import json
import os
import re
import runpy
import shutil
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

import cargo_sources
import rust_facts

HOST = "aarch64-apple-darwin"
HEADER = "# Written by coven's tools/bazel-build-gen/gen.py from the Cargo manifests; do not edit.\n"
CARGO = os.environ.get("CARGO", "cargo")
RUSTC = os.environ.get("RUSTC", "rustc")


@dataclass
class Config:
    """One cargo command whose resolution a Bazel configuration builds."""

    name: str
    triples: list
    # cargo tree's package selection and features.
    selection: list
    edges: str = "normal,build"
    cfgs: list = field(default_factory=list)
    what: str = ""
    # The crate_universe repository of its third-party crates.
    universe: str = "crates"
    # The first configuration of each universe names its manifest folder.
    # "." uses the workspace manifest and lock.
    universe_folder: str = ""
    # Whether the configuration builds the workspace's tests too, as the first
    # one does: each test target's attributes then come from the builds of the
    # configurations that test.
    tests: bool = False


@dataclass
class Variant:
    """One more cargo command whose libraries and binaries build as targets
    of their own, named <target>_<name>."""

    name: str
    selection: list
    edges: str = "normal,build"
    what: str = ""
    triples: list = field(default_factory=lambda: [HOST])
    cfgs: list = field(default_factory=list)


@dataclass
class Settings:
    """What a workspace's bazel/build_gen_config.py may define."""

    # The configurations; the first is the workspace's tests on this Mac.
    CONFIGS: list
    VARIANTS: list = field(default_factory=list)
    # A module such as shots exposes its crate universe to dependent modules.
    CRATE_UNIVERSE_DEV_DEPENDENCY: bool = True
    # Whether each library gets a target of its doctests, and each binary a
    # target of its own tests, as cargo test runs both.
    DOC_TESTS: bool = True
    BINARY_TESTS: bool = True
    # Whether to write bazel/packages.bzl, the list of every package. A
    # workspace that writes a list of its own has no use for it.
    PACKAGE_LIST: bool = True
    # The package of the configurations' config_settings, when there are
    # several.
    CONFIG_PACKAGE: str = "//bazel/config"
    # Optional (.bzl file, macro) for workspace settings alongside bridge.
    CONFIG_SETTINGS_MACRO: object = None
    # Whether crates with features run tests again without them.
    FEATURE_OFF_TESTS: bool = False
    # The name of the configuration that builds those tests, one that builds
    # tests; the first configuration when empty.
    FEATURE_OFF_CONFIG: str = ""
    # Crate name -> Starlark expressions for its build script.
    BUILD_SCRIPT_ENV: dict = field(default_factory=dict)
    # Its data: files the script reads or its link directives name, which the
    # crate's compiles and the links that use it get too.
    BUILD_SCRIPT_DATA: dict = field(default_factory=dict)
    # Names of the crates, members or third-party, whose build scripts run C
    # tools or Apple's with none of the build dependencies that show it
    # (build_script_uses_c_tools), and so keep their C toolchain.
    BUILD_SCRIPTS_WITH_C_TOOLS: list = field(default_factory=list)
    # Build dependency name -> Starlark expressions of what it reads, added to
    # the script_only_data of every build script that uses it, which no compile
    # or link gets. BUILD_DEPENDENCY_COMPILE_DATA names what its generated code
    # includes.
    BUILD_DEPENDENCY_DATA: dict = field(default_factory=dict)
    # Build dependency name -> labels of what the code it generates includes,
    # added to the compile data of every crate whose build script uses it.
    BUILD_DEPENDENCY_COMPILE_DATA: dict = field(default_factory=dict)
    # Crate name -> compile data labels for its library and binaries, such as
    # inputs with paths that Rust expands through macros.
    MEMBER_COMPILE_DATA: dict = field(default_factory=dict)
    # Crate name -> labels of generated sources its library compiles besides
    # its own.
    MEMBER_LIB_GENERATED_SRCS: dict = field(default_factory=dict)
    # Crate name -> Starlark text appended to its BUILD file.
    EXTRA: dict = field(default_factory=dict)
    # Crate name -> labels its tests read besides its own and its member
    # dependencies' files.
    TEST_DATA: dict = field(default_factory=dict)
    # Labels every test reads.
    TEST_DATA_ALL: list = field(default_factory=list)
    # Crate name -> {variable: Starlark value} of its tests' environment.
    TEST_ENV: dict = field(default_factory=dict)
    # Crate name -> {"lib", "link", "bin" or "unit_tests": cores}. "link"
    # covers the static and shared library wrappers, and "bin" a binary's
    # compile, whose link keeps one core. A core count can be an integer or a
    # dict from Bazel config_setting labels to integers. An unmatched
    # configuration uses the worker's default.
    CPU_COUNT: dict = field(default_factory=dict)
    # Bazel's size of a crate's unit and integration test targets, which
    # sets their timeout; TEST_SIZE when the crate has none here.
    TEST_SIZES: dict = field(default_factory=dict)
    TEST_SIZE: str = "medium"
    # rustc flags of every test, with {test} for the test target's name.
    TEST_RUSTC_FLAGS: list = field(default_factory=list)
    # (.bzl file, rustc flags, rustc environment): a list, which may be a
    # select, and a dict that the file defines, which every compile of a member
    # crate's library, binaries, tests and build script adds to its own; None
    # when the workspace adds none. The dict is no select: cargo_build_script
    # copies a script's environment with dict().
    MEMBER_RUSTC: object = None
    # Crate name -> (.bzl file, symbol) for the extra rustc flags that crate's
    # library, binaries and tests add, a list that may be a select.
    MEMBER_RUSTC_FLAGS: dict = field(default_factory=dict)
    # Starlark text of filegroups every crate package declares, with {name}
    # for the crate's name.
    CRATE_FILEGROUPS: str = ""
    # rustdoc's flags for a check of each library's documentation, or None
    # for no such check.
    RUSTDOC_CHECK_FLAGS: object = None
    # The .bzl file whose rust_test every test target calls.
    RUST_TEST_LOAD: str = "@rules_rust//rust:defs.bzl"
    # The .bzl file whose mac_build_test the variants' build checks call, so
    # that they build for the first configuration whatever platform a command
    # names; None for build_test.
    BUILD_CHECK_LOAD: object = None
    # The .bzl file and macro that declare each package's check sources.
    CHECK_SRCS_LOAD: tuple = ("//bazel:check_srcs.bzl", "check_srcs")
    # The triples of the platforms that compile a universe's crates besides
    # the host, such as a Linux worker's: a build script's and a proc macro's
    # crates build for each, since they run where the compile does.
    EXEC_TRIPLES: list = field(default_factory=list)
    # A function (gen globals, with MEMBER_BUILDS: configuration name -> member
    # crate name -> its build in that configuration) -> {path: text} of more
    # generated files.
    EXTRA_FILES: object = None


# --- the workspace -----------------------------------------------------------------
def workspace_root():
    args = sys.argv[1:]
    if "--root" in args:
        return Path(args[args.index("--root") + 1]).resolve()
    return Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY") or os.getcwd()).resolve()


ROOT = workspace_root()
CONFIG_FILE = ROOT / "bazel" / "build_gen_config.py"
_settings = runpy.run_path(str(CONFIG_FILE), init_globals={"Config": Config, "Variant": Variant, "HOST": HOST, "ROOT": ROOT})
S = Settings(**{k: v for k, v in _settings.items() if k in Settings.__dataclass_fields__})
CONFIGS = S.CONFIGS
DEV = CONFIGS[0]
TEST_CONFIGS = [c for c in CONFIGS if c is DEV or c.tests]
FEATURE_OFF = next((c for c in TEST_CONFIGS if c.name == (S.FEATURE_OFF_CONFIG or DEV.name)), None)
if FEATURE_OFF is None:
    sys.exit(f"{CONFIG_FILE}: FEATURE_OFF_CONFIG {S.FEATURE_OFF_CONFIG} names no configuration that builds tests")


# cargo keeps what rustc tells it (its version, each triple's cfg) in the target
# folder, where the run's next command finds it. With an empty RUSTC_WRAPPER
# cargo keeps nothing, so the wrapper is `env`, which runs rustc as it is: the
# generator compiles nothing, so it needs no workspace's compile cache.
CARGO_TARGET = tempfile.TemporaryDirectory()
CARGO_ENV = os.environ | {"CARGO_TARGET_DIR": CARGO_TARGET.name, "RUSTC_WRAPPER": "/usr/bin/env"}
if "--cargo-sources" in sys.argv:
    CARGO_HOME = tempfile.TemporaryDirectory()
    CONFIG = Path(sys.argv[sys.argv.index("--cargo-sources") + 1])
    cargo_sources.write_cargo_home(CONFIG, Path(CARGO_HOME.name))
    CARGO_ENV["CARGO_HOME"] = CARGO_HOME.name


def run(args, env=CARGO_ENV):
    result = subprocess.run(
        args, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    if result.returncode != 0:
        sys.exit(f"{' '.join(args)} failed:\n{result.stderr}")
    return result.stdout


# --- cfg expressions -----------------------------------------------------------
@cache
def rustc_cfg(triple):
    """The cfg names and key/value pairs rustc sets for a triple."""
    names, pairs = set(), set()
    for line in run([RUSTC, "--print", "cfg", "--target", triple]).splitlines():
        if "=" in line:
            k, value = line.split("=", 1)
            pairs.add((k, value.strip('"')))
        else:
            names.add(line)
    return names, pairs


def triple_cfg(triple, extra):
    """The cfg names, with `extra`, and key/value pairs of a triple."""
    names, pairs = rustc_cfg(triple)
    return names | set(extra), pairs


def eval_cfg(expr, triple, cfg):
    if expr is None:
        return True
    if not expr.startswith("cfg("):
        return expr == triple
    names, pairs = cfg
    tokens = re.findall(r'[A-Za-z_][A-Za-z0-9_]*|"[^"]*"|[(),=]', expr[4:-1])
    pos = 0

    def parse():
        nonlocal pos
        name = tokens[pos]
        pos += 1
        if name in ("all", "any", "not") and pos < len(tokens) and tokens[pos] == "(":
            pos += 1
            values = []
            while tokens[pos] != ")":
                values.append(parse())
                if tokens[pos] == ",":
                    pos += 1
            pos += 1
            if name == "all":
                return all(values)
            if name == "any":
                return any(values)
            return not values[0]
        if pos < len(tokens) and tokens[pos] == "=":
            value = tokens[pos + 1].strip('"')
            pos += 2
            return (name, value) in pairs
        return name in names

    return parse()


# --- cargo's resolution ----------------------------------------------------------
META = json.loads(
    run([CARGO, "metadata", "--format-version", "1", "--offline", "--locked", "--all-features"])
)
PACKAGES = {p["id"]: p for p in META["packages"]}
MEMBERS = {PACKAGES[i]["name"]: PACKAGES[i] for i in META["workspace_members"]}
MEMBER_IDS = {p["id"] for p in MEMBERS.values()}
NODES = {n["id"]: n for n in META["resolve"]["nodes"]}
BY_NAME_VERSION = {}
for _package in META["packages"]:
    _key = (_package["name"], _package["version"])
    if _key in BY_NAME_VERSION:
        sys.exit(f"two packages are {_key}: cargo tree cannot tell them apart")
    BY_NAME_VERSION[_key] = _package["id"]


def package_dir(name):
    """A member's folder from the workspace's top: its Bazel package."""
    return Path(MEMBERS[name]["manifest_path"]).parent.relative_to(ROOT).as_posix()


def member_label(name, target=None):
    return f"//{package_dir(name)}:{target or name}"


def lib_target(package):
    for target in package["targets"]:
        if {"lib", "proc-macro", "rlib", "staticlib", "cdylib"} & set(target["kind"]):
            return target
    return None


def is_proc_macro(package_id):
    lib = lib_target(PACKAGES[package_id])
    return lib is not None and "proc-macro" in lib["kind"]


TREE_LINE = re.compile(r"^(\d+)\|(\S+) v(\S+)(?: \(.*?\))*\|([^|]*)\|")


@dataclass
class Resolution:
    """What cargo builds for one configuration on one triple."""

    # (package id, built for the host) -> features.
    units: dict
    # package id -> the package ids of its activated dependencies.
    edges: dict


def resolve(config, triple):
    """What cargo builds for a configuration on a triple."""
    return resolve_command(triple, config.edges, tuple(config.selection), tuple(config.cfgs))


@cache
def resolve_command(triple, dependency_kinds, selection, cfgs):
    """What one cargo command builds. Several configurations may be the same
    command on a triple. Each command names one triple: given several, cargo
    turns on in a crate the features that any of them does."""
    env = dict(CARGO_ENV)
    if cfgs:
        env["RUSTFLAGS"] = " ".join(f"--cfg {c}" for c in cfgs)
    out = run(
        [CARGO, "tree", "--offline", "--locked", "--target", triple, "-e", dependency_kinds, *selection]
        + ["--prefix", "depth", "--format", "|{p}|{f}|", "--charset", "ascii"],
        env=env,
    )
    host_cfg = triple_cfg(HOST, [])
    target_cfg = triple_cfg(triple, cfgs)
    units, edges = {}, {}
    # (package id, built for the host) of the line at each depth.
    stack = []
    for line in out.splitlines():
        if not line.strip():
            continue
        match = TREE_LINE.match(line)
        if not match:
            sys.exit(f"cannot read cargo tree line: {line}")
        depth, name, version, features = match.groups()
        depth = int(depth)
        package_id = BY_NAME_VERSION[(name, version)]
        del stack[depth:]
        if depth == 0:
            host = is_proc_macro(package_id)
        else:
            parent, parent_host = stack[depth - 1]
            edges.setdefault(parent, set()).add(package_id)
            kinds = edge_kinds(parent, package_id, triple, host_cfg if parent_host else target_cfg, host_cfg)
            host = parent_host or is_proc_macro(package_id) or kinds == {"build"}
        stack.append((package_id, host))
        unit = units.setdefault((package_id, host), set())
        unit.update(f for f in features.split(",") if f)
    return Resolution(units, edges)


def edge_kinds(parent, child, triple, parent_cfg, host_cfg):
    """The kinds (normal, build, dev) of the active dependency of parent on child."""
    kinds = set()
    for dep in NODES[parent]["deps"]:
        if dep["pkg"] != child:
            continue
        for kind in dep["dep_kinds"]:
            name = kind["kind"] or "normal"
            cfg = host_cfg if name == "build" else parent_cfg
            if eval_cfg(kind["target"], triple, cfg):
                kinds.add(name)
    return kinds


def active_optional(package, features):
    """The keys of the optional dependencies that the features turn on."""
    on = set()
    for feature in features:
        items = package["features"].get(feature)
        if items is None:
            on.add(feature)
            continue
        for item in items:
            if item.startswith("dep:"):
                on.add(item[4:])
            elif "/" in item and not item.split("/", 1)[0].endswith("?"):
                on.add(item.split("/", 1)[0])
    return on


def declaration(package, dep_id, kind, target):
    """The manifest entry of package's dependency on dep_id of a kind and
    target."""
    name = PACKAGES[dep_id]["name"]
    for declared in package["dependencies"]:
        if declared["name"] == name and declared["kind"] == kind and declared.get("target") == target:
            return declared
    sys.exit(f"{package['name']} declares no {kind or 'normal'} dependency on {name} for {target}")


# --- one configuration's view of the members ---------------------------------------
@dataclass
class MemberBuild:
    features: list
    # kind -> list of (package id, extern name)
    deps: dict


def member_build(package, features, active, triple, cfgs, for_host, host=HOST):
    """The dependencies of one member crate built with these features, where
    the triple `host` compiles and runs the build tools."""
    host_cfg = triple_cfg(host, [])
    target_cfg = triple_cfg(triple, cfgs)
    deps = {"normal": [], "build": [], "dev": []}
    optional_on = active_optional(package, features)
    for dep in NODES[package["id"]]["deps"]:
        if dep["pkg"] not in active:
            continue
        for kind in dep["dep_kinds"]:
            kind_name = kind["kind"] or "normal"
            cfg = host_cfg if (kind_name == "build" or for_host) else target_cfg
            declared = declaration(package, dep["pkg"], kind["kind"], kind["target"])
            if declared["optional"] and (declared.get("rename") or declared["name"]) not in optional_on:
                continue
            if eval_cfg(kind["target"], triple, cfg):
                entry = (dep["pkg"], dep["name"])
                if entry not in deps[kind_name]:
                    deps[kind_name].append(entry)
    return MemberBuild(sorted(features), deps)


def triple_builds(config, triple, host=HOST):
    """Each member crate the configuration builds on a triple, by name, and
    the resolution it comes from."""
    resolution = resolve(config, triple)
    builds = {}
    for name, package in MEMBERS.items():
        units = [u for u in resolution.units if u[0] == package["id"]]
        if not units:
            continue
        features = set()
        for unit in units:
            features |= resolution.units[unit]
        for_host = all(u[1] for u in units)
        active = resolution.edges.get(package["id"], set())
        builds[name] = member_build(package, features, active, triple, config.cfgs, for_host, host)
    return builds, resolution


def member_builds(config):
    """Each member crate the configuration builds, by name."""
    per_triple = []
    for triple in config.triples:
        builds, resolution = triple_builds(config, triple)
        per_triple.append((triple, builds, resolution))
    first_triple, first, _ = per_triple[0]
    for triple, builds, _ in per_triple[1:]:
        if builds != first:
            sys.exit(
                f"configuration {config.name}: cargo builds the members differently on "
                f"{first_triple} and {triple}; give each triple its own configuration"
            )
    return first, per_triple


def exec_member_dependencies(per_config, dev_builds):
    """The third-party dependencies of workspace build tools on each exec triple.

    Bazel selects the first configuration's member targets in the exec
    configuration, so follow those targets' dependencies. Cargo may expand a
    tool under a workspace root and abbreviate its subtree at the build edge.
    The units marked as host units therefore miss dependencies of these tools.
    """
    if not S.EXEC_TRIPLES:
        return {}
    tools = {
        PACKAGES[package_id]["name"]
        for resolutions in per_config.values()
        for _, _, resolution in resolutions
        for package_id, host in resolution.units
        if host and package_id in MEMBER_IDS
    }
    member_tools = tools & dev_builds.keys()
    pending = list(member_tools)
    dependencies = set()
    while pending:
        build = dev_builds[pending.pop()]
        for package_id, _ in build.deps["normal"] + build.deps["build"]:
            if package_id not in MEMBER_IDS:
                dependencies.add(package_id)
                continue
            name = PACKAGES[package_id]["name"]
            if name not in member_tools:
                member_tools.add(name)
                pending.append(name)

    def compiled(build):
        return build and (build.features, sorted(build.deps["normal"]), sorted(build.deps["build"]))

    tables = {}
    for triple in S.EXEC_TRIPLES:
        builds, resolution = triple_builds(DEV, triple, host=triple)
        for name in sorted(tools | member_tools):
            if compiled(builds.get(name)) != compiled(dev_builds.get(name)):
                sys.exit(
                    f"{name}, which builds for the host, builds differently on {triple} than "
                    f"in configuration {DEV.name}, as which the exec configuration there builds it"
                )
        table = tables[triple] = {}
        for (package_id, _), features in resolution.units.items():
            if package_id in dependencies:
                table.setdefault(package_id, set()).update(features)
    return tables


# --- the universes -----------------------------------------------------------------
ROOT_MANIFEST = tomllib.loads((ROOT / "Cargo.toml").read_text())
PATCHED = set(ROOT_MANIFEST.get("patch", {}).get("crates-io", {}))


def toml_string(value):
    return json.dumps(value)


def dependency_line(package_id, features):
    package = PACKAGES[package_id]
    name, version = package["name"], package["version"]
    key = re.sub(r"[^A-Za-z0-9_-]", "_", f"{name}-{version}")
    fields = [f"package = {toml_string(name)}"]
    source = package.get("source") or ""
    if source.startswith("git+") and name not in PATCHED:
        url, _, rest = source[4:].partition("?")
        query = rest.split("#", 1)[0]
        fields.append(f"git = {toml_string(url)}")
        for part in query.split("&"):
            if part:
                k, v = part.split("=", 1)
                fields.append(f"{k} = {toml_string(v)}")
    else:
        fields.append(f'version = "={version}"')
    fields.append("default-features = false")
    named = sorted(f for f in features if f != "default")
    if "default" in features:
        fields[-1] = "default-features = true"
    if named:
        fields.append("features = [" + ", ".join(toml_string(f) for f in named) + "]")
    return f"{key} = {{ {', '.join(fields)} }}"


def patch_table():
    lines = []
    for name, spec in ROOT_MANIFEST.get("patch", {}).get("crates-io", {}).items():
        parts = ", ".join(f"{k} = {toml_string(v)}" for k, v in spec.items())
        lines.append(f"{name} = {{ {parts} }}")
    return lines


def has_build_script(package_id):
    return any("custom-build" in t["kind"] for t in PACKAGES[package_id]["targets"])


def dependency_ids(package_id, kind):
    return (
        dep["pkg"] for dep in NODES[package_id]["deps"]
        if any(edge["kind"] == kind for edge in dep["dep_kinds"])
    )


def build_script_uses_c_tools(package_id):
    """Whether the workspace names the crate (BUILD_SCRIPTS_WITH_C_TOOLS) or
    its script's build dependencies, in Cargo's workspace resolution, have C
    tools.

    Follow normal dependencies from there: a dependency's own build script
    runs separately with its own toolchain.
    """
    if PACKAGES[package_id]["name"] in S.BUILD_SCRIPTS_WITH_C_TOOLS:
        return True
    c_tools = {"cc", "cmake", "bindgen", "pkg-config"}
    pending = list(dependency_ids(package_id, "build"))
    visited = set()
    while pending:
        dep = pending.pop()
        if dep in visited:
            continue
        if PACKAGES[dep]["name"] in c_tools:
            return True
        visited.add(dep)
        pending.extend(dependency_ids(dep, None))
    return False


def universe_readers(universe):
    """The configurations and variants whose third-party crates a universe
    holds: a variant reads the first configuration's."""
    readers = [c for c in CONFIGS if c.universe == universe]
    return readers + (S.VARIANTS if universe == DEV.universe else [])


def universe_tables(per_config, universe, exec_dependencies):
    """Each triple's third-party crates, with the features cargo turns on in
    each, over the configurations and variants that read the universe. In the
    first universe, the tables of the host and of each exec triple also list
    the host units of every other configuration and the third-party crates
    the first configuration's workspace build tools use. per_config maps
    each configuration's and variant's name to its resolutions.

    Every other universe takes its build tools from the first, so it keeps the
    table of a target triple of its own to what it builds there: its host units
    are listed under the host and the exec triples that are none of its targets.

    crate_universe gives a build script the features and build dependencies of
    its crate on the triple that compiles the script, which is the platform the
    compile runs on. A crate with a build script is listed too, with the
    features it has on the targets, under the host's and each exec triple that
    no target of the universe builds it for: there the script would otherwise
    have none."""
    readers = universe_readers(universe)
    targets = {t for c in readers for t in c.triples}
    built_for = {}
    for config in readers:
        for triple, _, resolution in per_config[config.name]:
            built_for.setdefault(triple, set()).update(p for p, host in resolution.units if not host)
    host_triples = [HOST, *(t for t in S.EXEC_TRIPLES if universe == DEV.universe or t not in targets)]
    tables = {}
    for config in [*CONFIGS, *S.VARIANTS]:
        reads = config in readers
        if not reads and universe != DEV.universe:
            continue
        for triple, _, resolution in per_config[config.name]:
            for (package_id, host), features in resolution.units.items():
                if package_id in MEMBER_IDS or not (reads or host):
                    continue
                if host:
                    table_triples = host_triples
                elif has_build_script(package_id):
                    compiles = [t for t in [HOST, *S.EXEC_TRIPLES] if package_id not in built_for.get(t, ())]
                    table_triples = [triple, *compiles]
                else:
                    table_triples = [triple]
                for table_triple in table_triples:
                    table = tables.setdefault(table_triple, {})
                    table.setdefault(package_id, set()).update(features)
    if universe == DEV.universe:
        for triple, dependencies in exec_dependencies.items():
            table = tables.setdefault(triple, {})
            for package_id, features in dependencies.items():
                table.setdefault(package_id, set()).update(features)
    return tables


def tool_overrides(per_config, universe, tables):
    """(package id, override attribute) of each crate of a universe other than
    the first that it takes from the first: each proc macro, and each crate
    that a third-party crate of the universe takes as a build dependency and
    that no configuration of the universe builds for a target. A crate that one
    does keeps its own copy, since an override would replace the target's build
    too."""
    host_cfg = triple_cfg(HOST, [])
    build_dependencies, built_for_target = set(), set()
    for config in universe_readers(universe):
        for triple, _, resolution in per_config[config.name]:
            built_for_target |= {package_id for package_id, host in resolution.units if not host}
            target_cfg = triple_cfg(triple, config.cfgs)
            for parent, children in resolution.edges.items():
                if parent in MEMBER_IDS:
                    continue
                cfg = target_cfg if (parent, False) in resolution.units else host_cfg
                build_dependencies |= {
                    child
                    for child in children - MEMBER_IDS
                    if "build" in edge_kinds(parent, child, triple, cfg, host_cfg)
                }
    listed = {package_id for table in tables.values() for package_id in table}
    overrides = [(p, "override_target_proc_macro") for p in listed if is_proc_macro(p)]
    overrides += [
        (p, "override_target_lib")
        for p in (listed & build_dependencies) - built_for_target
        if not is_proc_macro(p)
    ]
    return sorted(overrides, key=lambda o: (PACKAGES[o[0]]["name"], PACKAGES[o[0]]["version"]))


def universe_manifest(tables, universe):
    """The manifest that names each third-party crate of a universe's
    configurations, with its features, under the triple it is built for."""
    out = [
        HEADER,
        f"# The third-party crates of the {universe} configurations, each with the",
        "# features cargo turns on, under the triple cargo builds it for: a build",
        "# script's and a proc macro's crates under the host's and each other",
        "# platform's that compiles them.",
        *(["# They include every configuration's build tools."] if universe == DEV.universe else []),
        "",
        "[package]",
        f'name = "{universe.replace("_", "-")}-universe"',
        'version = "0.0.0"',
        'edition = "2021"',
        "publish = false",
        "",
        "[lib]",
        'path = "lib.rs"',
        "",
        "[workspace]",
        "",
    ]
    for triple in sorted(tables):
        out.append(f"[target.{triple}.dependencies]")
        for package_id in sorted(tables[triple], key=lambda i: (PACKAGES[i]["name"], PACKAGES[i]["version"])):
            out.append(dependency_line(package_id, tables[triple][package_id]))
        out.append("")
    out.append("[patch.crates-io]")
    out.extend(patch_table())
    out.append("")
    return "\n".join(out)


def universe_lock(manifest_text):
    """The Cargo.lock cargo writes for a universe manifest, from the
    workspace's own lock, so every version stays the workspace's."""
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        (folder / "Cargo.toml").write_text(manifest_text)
        (folder / "lib.rs").write_text("")
        # The contents alone: cargo rewrites the copy, and the workspace's lock
        # may be read-only, as a build service's inputs are.
        shutil.copyfile(ROOT / "Cargo.lock", folder / "Cargo.lock")
        run([CARGO, "metadata", "--format-version", "1", "--offline", "--manifest-path", str(folder / "Cargo.toml")])
        lock = (folder / "Cargo.lock").read_text()
    # Each crate of the universe is one of the workspace's, at the same
    # version, from the same source, with the same checksum, so the universe
    # builds what cargo would.
    own = tomllib.loads(manifest_text)["package"]["name"]

    def entries(text):
        return {
            (p["name"], p["version"], p.get("source"), p.get("checksum"))
            for p in tomllib.loads(text)["package"]
            if p["name"] != own
        }

    strays = entries(lock) - entries((ROOT / "Cargo.lock").read_text())
    if strays:
        sys.exit(
            f"{own} resolved crates the workspace's Cargo.lock lacks:\n"
            + "\n".join(f"  {n} {v} {s}" for n, v, s, _ in sorted(strays, key=str))
        )
    return lock


# --- Starlark ----------------------------------------------------------------------
def starlark_list(items, indent):
    if not items:
        return "[]"
    pad = " " * (indent + 4)
    return "[\n" + "".join(f"{pad}{item},\n" for item in items) + " " * indent + "]"


def by_config(values, indent, default):
    """The value itself when the configurations that have one agree, else a
    select over them with `default` for the others. values maps the name of
    each configuration that builds the target to its rendered value: the
    target is incompatible with each other configuration (compatibility), so
    none of those reads a value."""
    distinct = set(values.values())
    if len(distinct) == 1:
        return next(iter(distinct)).replace("\n    ", "\n")
    pad = " " * (indent + 4)
    lines = ["select({"]
    for config in CONFIGS:
        if config.name in values:
            lines.append(f'{pad}"{S.CONFIG_PACKAGE}:{config.name}": {values[config.name]},')
    lines.append(f'{pad}"//conditions:default": {default},')
    lines.append(" " * indent + "})")
    return "\n".join(lines)


def compatibility(configs_building):
    if len(configs_building) == len(CONFIGS):
        return None
    pad = " " * 8
    lines = ["select({"]
    for config in CONFIGS:
        if config.name in configs_building:
            lines.append(f'{pad}"{S.CONFIG_PACKAGE}:{config.name}": [],')
    lines.append(f'{pad}"//conditions:default": ["@platforms//:incompatible"],')
    lines.append("    })")
    return "\n".join(lines)


def third_party_label(universe, package_id):
    package = PACKAGES[package_id]
    return f'"@{universe}//:{package["name"]}-{package["version"]}"'


def dep_label(config, package_id):
    """A dependency of a member's target in a configuration."""
    if package_id in MEMBER_IDS:
        return json.dumps(member_label(PACKAGES[package_id]["name"]))
    # A proc macro compiles in the exec configuration, from the first universe.
    universe = DEV.universe if is_proc_macro(package_id) else config.universe
    return third_party_label(universe, package_id)


def build_dep_label(package_id):
    """A dependency of a member's build script, in every configuration: it
    compiles in the exec configuration, from the first universe."""
    return dep_label(DEV, package_id)


def extern_name(package_id):
    lib = lib_target(PACKAGES[package_id])
    return lib["name"].replace("-", "_")


def split_deps(entries, label):
    """deps, proc_macro_deps and aliases of a list of (package id, extern name),
    with label(package id) naming each dependency."""
    deps, macros, aliases = [], [], {}
    for package_id, name in entries:
        dep = label(package_id)
        (macros if is_proc_macro(package_id) else deps).append(dep)
        if name != extern_name(package_id):
            aliases[dep] = name
    return sorted(set(deps)), sorted(set(macros)), aliases


def render_aliases(aliases):
    if not aliases:
        return "{}"
    return "{" + ", ".join(f"{k}: {json.dumps(v)}" for k, v in sorted(aliases.items())) + "}"


def rel(package, path):
    return Path(path).relative_to(Path(package["manifest_path"]).parent).as_posix()


def rule(kind, attrs):
    lines = [f"{kind}("]
    for key, value in attrs:
        if value is None:
            continue
        lines.append(f"    {key} = {value},")
    lines.append(")\n")
    return "\n".join(lines)


def features_list(features, indent):
    return starlark_list([json.dumps(f) for f in features], indent)


# --- the configurations' attributes of a member ------------------------------------
def config_attrs(name, builds, kinds, self_dep=None):
    """The configuration-selected crate_features, deps, proc_macro_deps,
    aliases and link_deps of a crate target whose deps are the member's deps
    of `kinds`: ["build"] for a build script."""
    features, deps, macros, aliases, links = {}, {}, {}, {}, {}
    for config in CONFIGS:
        build = builds[config.name].get(name)
        if build is None:
            continue
        # The normal dependencies whose build scripts hand this crate's build
        # script their `links` metadata (DEP_<links>_<key>).
        linked = sorted({dep_label(config, p) for p, _ in build.deps["normal"] if PACKAGES[p].get("links")})
        links[config.name] = starlark_list(linked, 8)
        entries = [e for kind in kinds for e in build.deps[kind]]
        if self_dep is not None:
            entries = [e for e in entries if e[0] != MEMBERS[name]["id"]]
        label = build_dep_label if kinds == ["build"] else lambda p, c=config: dep_label(c, p)
        d, m, a = split_deps(entries, label)
        if self_dep is not None:
            d = sorted(set(d + [self_dep]))
        features[config.name] = features_list(build.features, 8)
        deps[config.name] = starlark_list(d, 8)
        macros[config.name] = starlark_list(m, 8)
        aliases[config.name] = render_aliases(a)
    return {
        "crate_features": by_config(features, 4, "[]"),
        "deps": by_config(deps, 4, "[]"),
        "proc_macro_deps": by_config(macros, 4, "[]"),
        "aliases": by_config(aliases, 4, "{}"),
        "link_deps": by_config(links, 4, "[]"),
    }


def cfg_flags(builds, name):
    values = {}
    for config in CONFIGS:
        if name in builds[config.name]:
            flags = [json.dumps(f) for c in config.cfgs for f in ("--cfg", c)]
            values[config.name] = starlark_list(flags, 8)
    return by_config(values, 4, "[]")


def cfg_env(builds, name):
    values = {}
    for config in CONFIGS:
        if name in builds[config.name]:
            env = {f"CARGO_CFG_{c.upper()}": "" for c in config.cfgs}
            values[config.name] = json.dumps(env)
    return by_config(values, 4, "{}")


# --- variants --------------------------------------------------------------------
class VariantBuilds:
    """One variant's build of each member, and the label of each member's
    library in it: the first configuration's own when the variant builds the
    crate the same way."""

    def __init__(self, variant, builds, dev_builds):
        self.variant = variant
        self.builds = builds
        self.dev = dev_builds
        self.labels = {}

    def own(self, name):
        """Whether the variant builds the member differently from the first
        configuration, itself or through a member dependency."""
        return self.label(name) != member_label(name)

    def label(self, name):
        if name in self.labels:
            return self.labels[name]
        self.labels[name] = member_label(name)
        build, dev = self.builds.get(name), self.dev.get(name)
        if build is None:
            return self.labels[name]
        same = dev is not None and build.features == dev.features and {
            k: sorted(build.deps[k]) for k in ("normal", "build")
        } == {k: sorted(dev.deps[k]) for k in ("normal", "build")}
        member_deps = [PACKAGES[p]["name"] for k in ("normal", "build") for p, _ in build.deps[k] if p in MEMBER_IDS]
        if not same or any(self.label(d) != member_label(d) for d in member_deps):
            self.labels[name] = member_label(name, f"{name}_{self.variant.name}")
        return self.labels[name]

    def dep_label(self, package_id):
        if package_id in MEMBER_IDS:
            return json.dumps(self.label(PACKAGES[package_id]["name"]))
        return third_party_label(DEV.universe, package_id)


# --- BUILD files -------------------------------------------------------------------
def check_srcs_load():
    path, macro = S.CHECK_SRCS_LOAD
    return f"load({json.dumps(path)}, {json.dumps(macro)})"


def check_srcs_call():
    return f"{S.CHECK_SRCS_LOAD[1]}()\n"


def test_data(name, builds):
    labels = {'":files"'} | {json.dumps(label) for label in S.TEST_DATA_ALL}
    for build in builds:
        for kind in ("normal", "dev"):
            for package_id, _ in build.deps[kind]:
                if package_id in MEMBER_IDS:
                    labels.add(json.dumps(member_label(PACKAGES[package_id]["name"], "files")))
    labels |= {json.dumps(label) for label in S.TEST_DATA.get(name, [])}
    return starlark_list(sorted(labels), 4)


def test_rustc_flags(test):
    if not S.TEST_RUSTC_FLAGS:
        return None
    return "[" + ", ".join(json.dumps(f.format(test=test)) for f in S.TEST_RUSTC_FLAGS) + "]"


def test_env(name):
    env = S.TEST_ENV.get(name)
    if not env:
        return None
    return "{" + ", ".join(f"{json.dumps(k)}: {v}" for k, v in sorted(env.items())) + "}"


def integration_srcs(package, target, tests):
    """A tests/ target's root and the files of the folders under tests/ that
    no other target's root is in, which the targets share; an integration
    test in a folder of its own takes the folder."""
    root = rel(package, target["src_path"])
    folder = str(Path(root).parent)
    if folder != "tests":
        return f'glob(["{folder}/**/*.rs"])'
    others = sorted({str(Path(rel(package, t["src_path"])).parent) for t in tests} - {"tests"})
    exclude = f", exclude = {json.dumps([f'{o}/**' for o in others])}" if others else ""
    return f'{json.dumps([root])} + glob(["tests/*/**/*.rs"]{exclude}, allow_empty = True)'


def read_rust_facts():
    """The facts of the workspace's Rust files, by their paths in it, that
    --rust-facts names; None without it."""
    args = sys.argv[1:]
    if "--rust-facts" not in args:
        return None
    return rust_facts.load(Path(args[args.index("--rust-facts") + 1]))


RUST_FACTS = read_rust_facts()


@cache
def facts_of(source):
    """What the generator reads of the Rust file `source`."""
    if RUST_FACTS is None:
        return rust_facts.read_rust_file(source)
    return RUST_FACTS[source.relative_to(ROOT).as_posix()]


def bazel_package_of(path):
    """The nearest folder at or above a workspace path holding a BUILD.bazel."""
    folder = path.parent
    while folder != Path("."):
        if (ROOT / folder / "BUILD.bazel").exists() or any(package_dir(n) == folder.as_posix() for n in MEMBERS):
            return folder.as_posix()
        folder = folder.parent
    return ""


def included_labels(name, sources):
    """The labels of the files that the sources include_str! or include_bytes!:
    a file of the crate's own package by its path in it, another by its
    package's label."""
    crate = Path(package_dir(name))
    labels = set()
    for source in sources:
        for included in facts_of(source).includes:
            path = Path(os.path.normpath(source.parent / included)).relative_to(ROOT)
            package = bazel_package_of(path)
            inside = path.relative_to(package).as_posix() if package else path.as_posix()
            labels.add(inside if package == crate.as_posix() else f"//{package}:{inside}")
    return labels


@dataclass
class Included:
    """The labels of the files a crate's sources include, by the targets that
    compile those sources."""

    # The library and the binaries.
    lib: list
    # The unit tests, besides the library's.
    unit_tests: list
    integration_tests: list
    build_script: list


def included_files(name, build_script):
    """A crate's included files. build_script is its build script's files. A
    *tests.rs file is a unit test's module, and the files under tests/ are the
    integration tests'. cargo's benches and examples build no target."""
    crate = ROOT / package_dir(name)
    lib, unit, integration = [], [], []
    for source in sorted(crate.rglob("*.rs")):
        top = source.relative_to(crate).parts[0]
        if source in build_script or top in ("benches", "examples"):
            continue
        if top == "tests":
            integration.append(source)
        elif source.name.endswith("tests.rs"):
            unit.append(source)
        else:
            lib.append(source)
    lib_labels = included_labels(name, lib)
    return Included(
        sorted(lib_labels),
        sorted(included_labels(name, unit) - lib_labels),
        sorted(included_labels(name, integration)),
        sorted(included_labels(name, build_script)),
    )


def compile_data(labels):
    """The compile_data attribute that names the labels, or none."""
    return starlark_list([json.dumps(label) for label in labels], 4) if labels else None


def exec_properties(name, kind):
    def properties(count):
        values = {"cpu_count": str(count)}
        # A binary's target properties also reach the group that runs its link
        # (cpp_link), which runs on one core.
        if kind == "bin":
            values["cpp_link.cpu_count"] = "1"
        return json.dumps(values)

    cores = S.CPU_COUNT.get(name, {}).get(kind)
    if isinstance(cores, dict):
        lines = ["select({"]
        for label, count in sorted(cores.items()):
            lines.append(f"        {json.dumps(label)}: {properties(count)},")
        lines += ['        "//conditions:default": {},', "    })"]
        return "\n".join(lines)
    return properties(cores) if cores else None


# clippy lints the build with every feature (cargo clippy --all-features): the
# builds without them and the variants are compiled, and not linted again.
MANUAL_UNLINTED = '["manual", "noclippy"]'
# The runs without a crate's features are whole suites that only CI makes:
# `ci`, which CI on main names, and `manual`, which keeps them out of `//...`
# and `--affected`.
CI_ONLY_UNLINTED = '["ci", "manual", "noclippy"]'


def modules_outside_src(name):
    """The crate's files outside src/ that a module of src/ names with
    #[path], as paths in the crate."""
    crate = ROOT / package_dir(name)
    found = set()
    for source in sorted((crate / "src").rglob("*.rs")):
        for named in facts_of(source).module_paths:
            path = Path(os.path.normpath(source.parent / named))
            if path.is_relative_to(crate / "src"):
                continue
            if not path.is_relative_to(crate):
                sys.exit(f"{source}: #[path] names {named}, outside the crate")
            found.add(path.relative_to(crate).as_posix())
    return sorted(found)


def module_files(root, folder):
    """The files of the modules that the file `root` declares, and of theirs:
    its submodules without a #[path] are in `folder`."""
    found = []
    for named, module in facts_of(root).modules:
        if named:
            path = Path(os.path.normpath(root.parent / named))
        else:
            path = folder / f"{module}.rs"
            if not path.is_file():
                path = folder / module / "mod.rs"
        if not path.is_file():
            sys.exit(f"{root}: no file for the module {module}")
        inner = path.parent if path.name == "mod.rs" or named else path.with_suffix("")
        found += [path] + module_files(path, inner)
    return found


def refuse_tests(name, target, sources):
    """Fails when one of `sources`, the files of the target `target` of the
    crate `name`, which says `test = false`, holds a test."""
    for source in sorted(sources):
        if facts_of(source).holds_test:
            sys.exit(
                f"{source} contains a test, and {name}'s Cargo.toml says `test = false` for the target "
                f"`{target['name']}`, so no build runs the test: remove `test = false`, or remove the test"
            )


def link_alias(lib):
    """The name a crate's link-only libraries know its rlib by: they ship under
    the rlib's own crate name."""
    return lib["name"].replace("-", "_") + "_rlib"


def library_sources(name):
    """The files a member's library and unit tests compile from."""
    crate = ROOT / package_dir(name)
    return set((crate / "src").rglob("*.rs")) | {crate / path for path in modules_outside_src(name)}


@dataclass(frozen=True)
class FeatureOff:
    """The tests of one crate that run again without its features."""

    unit_tests: bool
    integration_tests: bool
    doc_tests: bool


def feature_off(name):
    """The tests of the member `name` that run again without its features, or
    None when none does."""
    package = MEMBERS[name]
    features = package["features"]
    if not features:
        return None
    outside = set()
    for enabled in (entry for entries in features.values() for entry in entries):
        dependency = enabled.removeprefix("dep:").split("/")[0].rstrip("?")
        if dependency not in MEMBERS and dependency not in features:
            outside.add(dependency)
    # A unit test program links these whatever the features are.
    dev = {d["rename"] or d["name"] for d in package["dependencies"] if d["kind"] == "dev" and d["target"] is None}
    unit_tests = bool(outside - dev) or any(facts_of(s).tests_without_feature for s in library_sources(name))
    # The integration tests and the doc tests compile the library without
    # `test`, from any file of the crate.
    found = {facts_of(s).without_feature for s in Path(package["manifest_path"]).parent.rglob("*.rs")}
    code = bool(outside) or "all" in found
    off = FeatureOff(unit_tests=unit_tests, integration_tests=code, doc_tests=code or "doc" in found)
    # The doc tests run again wherever any other tests do.
    return off if off.doc_tests else None


class Package:
    """One member crate's BUILD file as it is written."""

    def __init__(self, name, builds, variants):
        self.name = name
        self.package = MEMBERS[name]
        self.builds = builds
        self.variants = variants
        self.feature_off = feature_off(name) if S.FEATURE_OFF_TESTS else None
        self.loads = set()
        self.body = []
        self.lib = lib_target(self.package)
        self.build_script = next((t for t in self.package["targets"] if "custom-build" in t["kind"]), None)
        self.bins = [t for t in self.package["targets"] if t["kind"] == ["bin"]]
        self.tests = [t for t in self.package["targets"] if t["kind"] == ["test"]]
        self.dev = builds[DEV.name].get(name)
        self.tested = {c.name: builds[c.name][name] for c in TEST_CONFIGS if name in builds[c.name]}
        self.tests_compatible = compatibility(set(self.tested))
        configs_building = {c.name for c in CONFIGS if name in builds[c.name]}
        self.compatible = compatibility(configs_building)
        self.dev_only = compatibility({DEV.name})
        self.srcs = 'glob(["src/**/*.rs"])'
        outside = modules_outside_src(name)
        if outside:
            self.srcs += " + " + json.dumps(outside)
        self.script_files = []
        if self.build_script:
            script = Path(self.build_script["src_path"])
            self.script_files = [script] + sorted(module_files(script, script.parent))
        self.included = included_files(name, self.script_files)
        # What the build dependencies' generated code includes, and uniffi's
        # macros, which read the crate's Cargo.toml.
        build_deps = self.build_dependencies()
        added = [
            label
            for dependency in sorted(build_deps & set(S.BUILD_DEPENDENCY_COMPILE_DATA))
            for label in S.BUILD_DEPENDENCY_COMPILE_DATA[dependency]
        ]
        if any(dependency["name"] == "uniffi" for dependency in self.package["dependencies"]):
            added = ["Cargo.toml"] + added
        added.extend(S.MEMBER_COMPILE_DATA.get(name, []))
        self.lib_inputs = list(dict.fromkeys(added + self.included.lib))
        self.refuse_untested_tests(outside)

    def refuse_untested_tests(self, outside):
        """refuse_tests for the library and each binary that says
        `test = false`. The library's files are the crate's sources but the
        binaries' roots."""
        crate = ROOT / package_dir(self.name)
        roots = {Path(target["src_path"]) for target in self.bins}
        if self.lib and not self.lib["test"]:
            refuse_tests(self.name, self.lib, (library_sources(self.name) | {Path(self.lib["src_path"])}) - roots)
        for target in self.bins:
            if not target["test"]:
                root = Path(target["src_path"])
                refuse_tests(self.name, target, [root] + module_files(root, root.parent))

    def build_dependencies(self):
        """The names of the crate's build dependencies in any configuration."""
        names = set()
        for config in CONFIGS:
            build = self.builds[config.name].get(self.name)
            if build:
                names |= {PACKAGES[p]["name"] for p, _ in build.deps["build"]}
        return names

    def load(self, path, symbol):
        self.loads.add((path, symbol))

    def workspace_rustc_flags(self, own):
        """`own`, a member compile's rustc flags or None, with the workspace's
        (MEMBER_RUSTC)."""
        flags = [] if own is None else [own]
        if S.MEMBER_RUSTC is not None:
            path, symbol, _ = S.MEMBER_RUSTC
            self.load(path, symbol)
            flags.append(symbol)
        return " + ".join(flags) if flags else None

    def member_rustc_flags(self, own):
        """The same, with the crate's (MEMBER_RUSTC_FLAGS), for its library,
        binaries and tests."""
        flags = self.workspace_rustc_flags(own)
        flags = [] if flags is None else [flags]
        if self.name in S.MEMBER_RUSTC_FLAGS:
            path, symbol = S.MEMBER_RUSTC_FLAGS[self.name]
            self.load(path, symbol)
            flags.append(symbol)
        return " + ".join(flags) if flags else None

    def member_rustc_env(self):
        """A member compile's rustc environment, with the workspace's
        (MEMBER_RUSTC)."""
        own = json.dumps({"CARGO_PKG_NAME": self.name})
        if S.MEMBER_RUSTC is None:
            return own
        path, _, env = S.MEMBER_RUSTC
        self.load(path, env)
        return f"{own} | {env}"

    def common(self, rustc_flags):
        return [
            ("edition", json.dumps(self.package["edition"])),
            ("version", json.dumps(self.package["version"])),
            ("compile_data", compile_data(self.lib_inputs)),
            ("rustc_env", self.member_rustc_env()),
            ("rustc_flags", self.member_rustc_flags(rustc_flags)),
        ]

    def build_script_rule(self, target, attrs, compatible, tags=None):
        reads = [
            expression
            for dependency in sorted(self.build_dependencies() & set(S.BUILD_DEPENDENCY_DATA))
            for expression in S.BUILD_DEPENDENCY_DATA[dependency]
        ]
        script_only_data = " + ".join(dict.fromkeys(reads)) or None
        env = cfg_env(self.builds, self.name)
        if self.name in S.BUILD_SCRIPT_ENV:
            env = S.BUILD_SCRIPT_ENV[self.name] + " | " + env
        src = rel(self.package, self.build_script["src_path"])
        srcs = [rel(self.package, path) for path in self.script_files]
        self.load("@rules_rust//cargo:defs.bzl", "cargo_build_script")
        return rule(
            "cargo_build_script",
            [
                ("name", json.dumps(target)),
                ("srcs", json.dumps(srcs)),
                ("crate_root", json.dumps(src)),
                ("compile_data", compile_data(self.included.build_script)),
                ("edition", json.dumps(self.package["edition"])),
                ("pkg_name", json.dumps(self.name)),
                ("version", json.dumps(self.package["version"])),
                ("crate_features", attrs["crate_features"]),
                ("deps", attrs["deps"]),
                ("proc_macro_deps", attrs["proc_macro_deps"]),
                ("aliases", attrs["aliases"]),
                ("link_deps", attrs["link_deps"]),
                ("data", S.BUILD_SCRIPT_DATA.get(self.name)),
                ("script_only_data", script_only_data),
                ("links", json.dumps(self.package["links"]) if self.package.get("links") else None),
                ("build_script_env", env),
                ("use_cc_toolchain", None if build_script_uses_c_tools(self.package["id"]) else "False"),
                ("rustc_env", self.member_rustc_env() if S.MEMBER_RUSTC is not None else None),
                ("rustc_flags", self.workspace_rustc_flags(cfg_flags(self.builds, self.name))),
                ("tags", tags),
                ("target_compatible_with", compatible),
            ],
        )

    def lib_kind(self):
        return "rust_proc_macro" if "proc-macro" in self.lib["kind"] else "rust_library"

    def link_rules(self, compatible):
        """The crate's static and shared libraries, which a packaging rule
        names. Each compiles one line that takes the rlib in, so the crate
        compiles once, and the linker keeps the rlib's exported symbols."""
        links = [
            (suffix, kind)
            for crate_type, suffix, kind in (
                ("staticlib", "_static", "rust_static_library"),
                ("cdylib", "_shared", "rust_shared_library"),
            )
            if crate_type in self.lib["kind"]
        ]
        if not links:
            return []
        alias = link_alias(self.lib)
        # write_file starts no command, so a build has no step to repeat for
        # each platform that links the crate. `newline` gives each platform
        # the same file: the default ends a line for Windows with CR LF.
        self.load("@bazel_skylib//rules:write_file.bzl", "write_file")
        rules = [
            rule(
                "write_file",
                [
                    ("name", '"link_root"'),
                    ("out", '"link.rs"'),
                    ("content", json.dumps([f"pub use {alias}::*;", ""])),
                    ("newline", '"unix"'),
                ],
            )
        ]
        label = f'":{self.name}"'
        for suffix, kind in links:
            self.load("@rules_rust//rust:defs.bzl", kind)
            rules.append(
                rule(
                    kind,
                    [
                        ("name", json.dumps(self.lib["name"] + suffix)),
                        ("crate_name", json.dumps(self.lib["name"].replace("-", "_"))),
                        ("srcs", '["link.rs"]'),
                        ("crate_root", '"link.rs"'),
                        ("edition", json.dumps(self.package["edition"])),
                        ("version", json.dumps(self.package["version"])),
                        ("deps", starlark_list([label], 4)),
                        ("aliases", render_aliases({label: alias})),
                        ("lint_config", '":lints"'),
                        ("exec_properties", exec_properties(self.name, "link")),
                        ("target_compatible_with", compatible),
                        ("tags", '["manual"]'),
                    ],
                )
            )
        return rules

    def lib_rule(self, target, attrs, extra_deps, compatible, tags=None):
        kind = self.lib_kind()
        self.load("@rules_rust//rust:defs.bzl", kind)
        deps = attrs["deps"]
        if extra_deps:
            deps = f"{deps} + {starlark_list(extra_deps, 4)}"
        srcs = self.srcs
        generated = S.MEMBER_LIB_GENERATED_SRCS.get(self.name)
        if generated:
            srcs += " + " + json.dumps(generated)
        return rule(
            kind,
            [
                ("name", json.dumps(target)),
                ("crate_name", json.dumps(self.lib["name"].replace("-", "_"))),
                ("srcs", srcs),
                ("crate_root", json.dumps(rel(self.package, self.lib["src_path"]))),
            ]
            + self.common(cfg_flags(self.builds, self.name))
            + [
                ("crate_features", attrs["crate_features"]),
                ("deps", deps),
                ("proc_macro_deps", attrs["proc_macro_deps"]),
                ("aliases", attrs["aliases"]),
                ("lint_config", '":lints"'),
                ("exec_properties", exec_properties(self.name, "lib")),
                ("tags", tags),
                ("target_compatible_with", compatible),
            ],
        )

    def bin_rule(self, target, bin_name, attrs, extra_deps, compatible, tags=None):
        self.load("@rules_rust//rust:defs.bzl", "rust_binary")
        deps = attrs["deps"]
        if extra_deps:
            deps = f"{deps} + {starlark_list(extra_deps, 4)}"
        return rule(
            "rust_binary",
            [
                ("name", json.dumps(target)),
                ("crate_name", json.dumps(bin_name.replace("-", "_"))),
                ("srcs", self.srcs),
                ("crate_root", json.dumps(rel(self.package, next(t for t in self.bins if t["name"] == bin_name)["src_path"]))),
            ]
            + self.common(cfg_flags(self.builds, self.name))
            + [
                ("crate_features", attrs["crate_features"]),
                ("deps", deps),
                ("proc_macro_deps", attrs["proc_macro_deps"]),
                ("aliases", attrs["aliases"]),
                ("lint_config", '":lints"'),
                ("exec_properties", exec_properties(self.name, "bin")),
                ("tags", tags),
                ("target_compatible_with", compatible),
            ],
        )

    def test_rule(self, target, attrs, tags=None, off=None):
        """A rust_test of `attrs`. `off` is (configuration, the crate's build
        there without its features) of a test of that build."""
        self.load(S.RUST_TEST_LOAD, "rust_test")
        tested = [off[1]] if off else list(self.tested.values())
        return rule(
            "rust_test",
            attrs
            + [
                ("data", test_data(self.name, tested)),
                ("env", test_env(self.name)),
                ("rustc_flags", self.member_rustc_flags(test_rustc_flags(target))),
                ("lint_config", '":lints"'),
                ("size", json.dumps(S.TEST_SIZES.get(self.name, S.TEST_SIZE))),
                ("tags", tags),
                ("target_compatible_with", compatibility({off[0].name}) if off else self.tests_compatible),
            ],
        )

    def test_attrs(self, kinds, features, extra_deps=(), off=None):
        """The crate_features, deps, proc_macro_deps and aliases of a test
        target whose dependencies are the member's of `kinds`, from the builds
        of the configurations that test the crate, or from the one build of
        `off`. `features` is None for the features each build turns on."""
        builds = {off[0].name: off[1]} if off else self.tested
        values = {"crate_features": {}, "deps": {}, "proc_macro_deps": {}, "aliases": {}}
        for config in TEST_CONFIGS:
            build = builds.get(config.name)
            if build is None:
                continue
            entries = [e for kind in kinds for e in build.deps[kind] if e[0] != self.package["id"]]
            d, m, a = split_deps(entries, lambda p, c=config: dep_label(c, p))
            values["crate_features"][config.name] = features_list(build.features if features is None else features, 8)
            values["deps"][config.name] = starlark_list(sorted(set(d + list(extra_deps))), 8)
            values["proc_macro_deps"][config.name] = starlark_list(m, 8)
            values["aliases"][config.name] = render_aliases(a)
        defaults = {"crate_features": "[]", "deps": "[]", "proc_macro_deps": "[]", "aliases": "{}"}
        return {key: by_config(values[key], 4, defaults[key]) for key in values}

    def unit_tests(self, target, crate, features, tags=None, off=None):
        attrs = self.test_attrs(["dev"], features, off=off)
        return self.test_rule(
            target,
            [
                ("name", json.dumps(target)),
                ("crate", json.dumps(":" + crate)),
                # Besides the library's, which the test takes with `crate`.
                ("compile_data", compile_data(self.included.unit_tests)),
                ("exec_properties", exec_properties(self.name, "unit_tests")),
                # rust_test takes its crate's sources and dependencies, not
                # its features.
                ("crate_features", attrs["crate_features"]),
                ("deps", attrs["deps"]),
                ("proc_macro_deps", attrs["proc_macro_deps"]),
                ("aliases", attrs["aliases"]),
            ],
            tags,
            off,
        )

    def integration_test(self, target, test, features, lib_label, extra_deps, tags=None, off=None):
        attrs = self.test_attrs(["normal", "dev"], features, ([lib_label] if lib_label else []) + list(extra_deps), off)
        return self.test_rule(
            target,
            [
                ("name", json.dumps(target)),
                ("crate_name", json.dumps(test["name"].replace("-", "_"))),
                ("srcs", integration_srcs(self.package, test, self.tests)),
                ("crate_root", json.dumps(rel(self.package, test["src_path"]))),
                ("edition", json.dumps(self.package["edition"])),
                ("version", json.dumps(self.package["version"])),
                ("compile_data", compile_data(self.included.integration_tests)),
                ("rustc_env", self.member_rustc_env()),
                ("crate_features", attrs["crate_features"]),
                ("deps", attrs["deps"]),
                ("proc_macro_deps", attrs["proc_macro_deps"]),
                ("aliases", attrs["aliases"]),
            ],
            tags,
            off,
        )

    def doc_tests(self, target, crate, features, tags=None, off=None):
        attrs = self.test_attrs(["dev"], features, off=off)
        self.load("@rules_rust//rust:defs.bzl", "rust_doc_test")
        return rule(
            "rust_doc_test",
            [
                ("name", json.dumps(target)),
                ("crate", json.dumps(":" + crate)),
                # rust_doc_test collects the doctests from the crate's source
                # with the features it is given, not its crate's.
                ("crate_features", attrs["crate_features"]),
                ("deps", attrs["deps"]),
                ("proc_macro_deps", attrs["proc_macro_deps"]),
                ("size", '"medium"'),
                ("tags", tags),
                ("target_compatible_with", compatibility({off[0].name}) if off else self.tests_compatible),
            ],
        )

    def render(self):
        name = self.name
        load_path, macro = S.CHECK_SRCS_LOAD
        self.load(load_path, macro)
        self.body.append(f"{macro}()\n")
        if S.CRATE_FILEGROUPS:
            self.body.append(S.CRATE_FILEGROUPS.format(name=name).lstrip("\n"))
        self.load("@rules_rust//cargo:defs.bzl", "extract_cargo_lints")
        # The workspace's lints, which rustc applies to every target of the
        # crate and clippy adds its own to.
        self.body.append(
            rule("extract_cargo_lints", [("name", '"lints"'), ("manifest", '"Cargo.toml"'), ("workspace", '"//:Cargo.toml"')])
        )
        self.body.append(rule("filegroup", [("name", '"files"'), ("srcs", 'glob(["**"], exclude = ["BUILD.bazel"])')]))

        script = []
        if self.build_script:
            self.body.append(self.build_script_rule("build_script", config_attrs(name, self.builds, ["build"]), self.compatible))
            script = ['":build_script"']
        lib_attrs = config_attrs(name, self.builds, ["normal"])
        self_label = f'":{name}"' if self.lib else None
        if self.lib:
            self.body.append(self.lib_rule(name, lib_attrs, script, self.compatible))
            self.body += self.link_rules(self.compatible)
        for target in self.bins:
            attrs = config_attrs(name, self.builds, ["normal"], self_dep=self_label) if self.lib else lib_attrs
            self.body.append(self.bin_rule(target["name"], target["name"], attrs, script, self.compatible))

        if self.dev is not None:
            self.render_tests()
        for variant in self.variants:
            self.render_variant(variant)
        if self.lib and S.RUSTDOC_CHECK_FLAGS is not None and self.dev is not None and "proc-macro" not in self.lib["kind"]:
            self.render_rustdoc()
        if name in S.EXTRA:
            self.body.append(S.EXTRA[name].lstrip("\n"))
        header = HEADER + "\n"
        by_file = {}
        for path, symbol in sorted(self.loads):
            by_file.setdefault(path, []).append(symbol)
        for path, symbols in sorted(by_file.items()):
            header += f"load({json.dumps(path)}, " + ", ".join(json.dumps(s) for s in sorted(symbols)) + ")\n"
        header += '\npackage(default_visibility = ["//visibility:public"])\n\n'
        return header + "\n".join(self.body)

    def render_tests(self):
        name, dev = self.name, self.dev
        script = ['":build_script"'] if self.build_script else []
        self_label = f'":{name}"' if self.lib else None
        if self.lib and self.lib["test"]:
            self.body.append(self.unit_tests("unit_tests", name, None))
        if self.lib:
            if S.DOC_TESTS and "proc-macro" not in self.lib["kind"]:
                self.body.append(self.doc_tests("doc_tests", name, None))
        # A binary's own tests, which cargo test runs as it runs a library's.
        for target in [t for t in self.bins if t["test"]] if S.BINARY_TESTS else []:
            test = "unit_tests" if not self.lib and len(self.bins) == 1 else f"{target['name']}_unit_tests"
            self.body.append(self.unit_tests(test, target["name"], None))
        for test in self.tests:
            if set(test.get("required-features", [])) <= set(dev.features):
                self.body.append(self.integration_test("test_" + test["name"], test, None, self_label, script))
        if self.feature_off is not None and self.lib:
            self.render_feature_off()

    def render_feature_off(self):
        """The crate again without its features, with its build script and the
        tests that self.feature_off names, as FEATURE_OFF builds them."""
        name, config = self.name, FEATURE_OFF
        if config.name not in self.tested:
            sys.exit(f"{CONFIG_FILE}: {name} runs tests without its features, and configuration {config.name} does not build it")
        build = member_build(self.package, [], self.active_without_features(), config.triples[0], config.cfgs, False)
        off = (config, build)
        compatible = compatibility({config.name})

        def label(package_id):
            return dep_label(config, package_id)

        script = []
        if self.build_script:
            d, m, a = split_deps(build.deps["build"], build_dep_label)
            linked = sorted({label(p) for p, _ in build.deps["normal"] if PACKAGES[p].get("links")})
            attrs = {
                "crate_features": "[]",
                "deps": starlark_list(d, 4),
                "proc_macro_deps": starlark_list(m, 4),
                "aliases": render_aliases(a),
                "link_deps": starlark_list(linked, 4),
            }
            self.body.append(self.build_script_rule("build_script_no_features", attrs, compatible, tags=MANUAL_UNLINTED))
            script = ['":build_script_no_features"']
        lib = f"{name}_no_features"
        d, m, a = split_deps(build.deps["normal"], label)
        attrs = {
            "crate_features": "[]",
            "deps": starlark_list(d, 4),
            "proc_macro_deps": starlark_list(m, 4),
            "aliases": render_aliases(a),
        }
        self.body.append(self.lib_rule(lib, attrs, script, compatible, tags=MANUAL_UNLINTED))
        if self.feature_off.unit_tests and self.lib["test"]:
            self.body.append(self.unit_tests("unit_tests_no_features", lib, [], CI_ONLY_UNLINTED, off))
        if self.feature_off.integration_tests:
            for test in self.tests:
                source = Path(test["src_path"])
                # cargo metadata leaves the key out where Cargo.toml has none.
                required = test.get("required-features")
                if required or facts_of(source).needs_feature:
                    continue
                if required is None:
                    sys.exit(
                        f"{source.relative_to(ROOT).as_posix()} doesn't state which features it needs, and "
                        f"{name}'s integration tests also run without features. In {package_dir(name)}/Cargo.toml, "
                        f'under `[[test]]` with `name = "{test["name"]}"`, set `required-features = ["<feature>"]` '
                        "if the test needs a feature, or `required-features = []` if it also runs without features. "
                        f"{name}'s features: {', '.join(sorted(self.package['features']))}"
                    )
                self.body.append(
                    self.integration_test(
                        f"test_{test['name']}_no_features", test, [], f'":{lib}"', script, CI_ONLY_UNLINTED, off
                    )
                )
        if self.feature_off.doc_tests and S.DOC_TESTS:
            self.body.append(self.doc_tests("doc_tests_no_features", lib, [], CI_ONLY_UNLINTED, off))

    def active_without_features(self):
        """The member's dependencies cargo activates for it with no features of
        its own: the non-optional ones."""
        return {
            dep["pkg"]
            for dep in NODES[self.package["id"]]["deps"]
            for kind in dep["dep_kinds"]
            if not declaration(self.package, dep["pkg"], kind["kind"], kind["target"])["optional"]
        }

    def render_variant(self, variant):
        name = self.name
        if not variant.own(name):
            return
        build = variant.builds[name]
        suffix = "_" + variant.variant.name
        features = features_list(build.features, 4)
        script = []
        if self.build_script:
            d, m, a = split_deps(build.deps["build"], variant.dep_label)
            b = {
                "crate_features": features,
                "deps": starlark_list(d, 4),
                "proc_macro_deps": starlark_list(m, 4),
                "aliases": render_aliases(a),
                "link_deps": starlark_list(
                    sorted({variant.dep_label(p) for p, _ in build.deps["normal"] if PACKAGES[p].get("links")}), 4
                ),
            }
            self.body.append(self.build_script_rule("build_script" + suffix, b, self.dev_only, tags=MANUAL_UNLINTED))
            script = [f'":build_script{suffix}"']
        d, m, a = split_deps(build.deps["normal"], variant.dep_label)
        attrs = {"crate_features": features, "deps": starlark_list(d, 4), "proc_macro_deps": starlark_list(m, 4), "aliases": render_aliases(a)}
        if self.lib:
            self.body.append(self.lib_rule(name + suffix, attrs, script, self.dev_only, tags=MANUAL_UNLINTED))
        for target in self.bins:
            bin_attrs = dict(attrs)
            if self.lib:
                entries = [e for e in build.deps["normal"] if e[0] != self.package["id"]]
                d, m, a = split_deps(entries, variant.dep_label)
                bin_attrs.update(deps=starlark_list(sorted(set(d + [f'":{name}{suffix}"'])), 4))
            self.body.append(self.bin_rule(target["name"] + suffix, target["name"], bin_attrs, script, self.dev_only, tags=MANUAL_UNLINTED))

    def render_rustdoc(self):
        self.load("@rules_rust//rust:defs.bzl", "rust_doc")
        self.load("@bazel_skylib//rules:build_test.bzl", "build_test")
        self.body.append(
            rule(
                "rust_doc",
                [
                    ("name", '"doc"'),
                    ("crate", json.dumps(":" + self.name)),
                    ("rustdoc_flags", json.dumps(S.RUSTDOC_CHECK_FLAGS)),
                    ("tags", '["manual"]'),
                ],
            )
        )
        self.body.append(
            rule(
                "build_test",
                [("name", '"doc_check"'), ("targets", '[":doc"]'), ("size", '"small"'), ("tags", '["check"]')],
            )
        )


def production_checks(variants):
    """Each member's build_test of its targets in every variant."""
    out = {}
    for name in MEMBERS:
        targets = []
        for variant in variants:
            if name not in variant.builds:
                continue
            package = MEMBERS[name]
            if lib_target(package):
                targets.append(variant.label(name))
            for target in package["targets"]:
                if target["kind"] == ["bin"]:
                    suffix = f"_{variant.variant.name}" if variant.own(name) else ""
                    targets.append(member_label(name, target["name"] + suffix))
        if targets:
            out[name] = targets
    return out


def universes():
    """The first configuration of each universe, which names its folder."""
    first = {}
    for config in CONFIGS:
        first.setdefault(config.universe, config)
    return list(first.values())


def crates_module(per_config, tables):
    """bazel/crates.MODULE.bazel: one crate_universe repository per universe,
    with annotations for scripts that need no C toolchain and build tools
    shared with the first universe."""
    dev_dependency = ", dev_dependency = True" if S.CRATE_UNIVERSE_DEV_DEPENDENCY else ""
    out = [HEADER, f'crate = use_extension("@rules_rust//crate_universe:extensions.bzl", "crate"{dev_dependency})', ""]
    for config in universes():
        triples = sorted(set(t for c in CONFIGS if c.universe == config.universe for t in c.triples) | {HOST, *S.EXEC_TRIPLES})
        read_by = [c.what for c in CONFIGS if c.universe == config.universe]
        if config.universe == DEV.universe:
            read_by.append("every configuration's build tools")
        out.append("# The third-party crates of " + ";\n# and of ".join(read_by) + ".")
        folder = Path(config.universe_folder)
        package = "//" if folder == Path(".") else f"//{folder}"
        out.append("crate.from_cargo(")
        out.append(f'    name = "{config.universe}",')
        out.append(f'    cargo_lockfile = "{package}:Cargo.lock",')
        out.append(f'    lockfile = "{package}:cargo-bazel-lock.json",')
        manifests = [f"{package}:Cargo.toml"]
        if folder == Path("."):
            # crate_universe fails a build when a manifest listed here changed
            # and the crates were not repinned, and the workspace's own names
            # no member's dependencies. A member at the top is listed already.
            manifests += sorted(f"//{package_dir(m)}:Cargo.toml" for m in MEMBERS if package_dir(m) != ".")
        out.append("    manifests = " + starlark_list([json.dumps(m) for m in manifests], 4) + ",")
        out.append("    supported_platform_triples = " + starlark_list([json.dumps(t) for t in triples], 4) + ",")
        out.append(")")
        out.append(f'use_repo(crate, "{config.universe}")')
        out.append("")
    for config in universes():
        universe = config.universe
        table = tables[universe]
        overrides = dict(tool_overrides(per_config, universe, table)) if universe != DEV.universe else {}
        plain_scripts = {
            package_id for packages in table.values() for package_id in packages
            if has_build_script(package_id) and not build_script_uses_c_tools(package_id)
        }
        annotated = plain_scripts | overrides.keys()
        if annotated:
            out.append(f"# Build script toolchains and shared build tools for {universe}.")
        for package_id in sorted(annotated, key=lambda p: (PACKAGES[p]["name"], PACKAGES[p]["version"])):
            package = PACKAGES[package_id]
            attrs = [("crate", json.dumps(package["name"]))]
            if package_id in plain_scripts:
                attrs.append(("build_script_use_cc_toolchain", '"off"'))
            if package_id in overrides:
                attrs.append((overrides[package_id], third_party_label(DEV.universe, package_id)))
            attrs += [
                ("repositories", json.dumps([universe])),
                ("version", json.dumps(package["version"])),
            ]
            out.append(rule("crate.annotation", attrs))
    return "\n".join(out)


def config_build():
    """The flag that names the configuration a crate builds in, and a setting
    for each value."""
    out = [
        HEADER,
        'load("@bazel_skylib//rules:common_settings.bzl", "string_flag")',
        check_srcs_load(),
    ]
    if S.CONFIG_SETTINGS_MACRO:
        path, macro = S.CONFIG_SETTINGS_MACRO
        out.append(f'load({json.dumps(path)}, {json.dumps(macro)})')
    out += [
        "",
        'package(default_visibility = ["//visibility:public"])',
        "",
        "# The cargo command whose resolution the Rust crates build with: the",
        f"# first, {DEV.name}, is the workspace's tests.",
        "string_flag(",
        '    name = "bridge",',
        f'    build_setting_default = "{DEV.name}",',
        "    values = " + starlark_list([json.dumps(c.name) for c in CONFIGS], 4) + ",",
        ")",
        "",
    ]
    for config in CONFIGS:
        out += [
            f"# {config.what}",
            "config_setting(",
            f"    name = {json.dumps(config.name)},",
            f'    flag_values = {{":bridge": {json.dumps(config.name)}}},',
            ")",
            "",
        ]
    if S.CONFIG_SETTINGS_MACRO:
        out += [f"{macro}()", ""]
    out.append(check_srcs_call())
    return "\n".join(out)


def bazel_packages(written):
    """Every Bazel package of the workspace, written here or by hand, outside
    the folders .bazelignore names."""
    ignored = []
    ignore_file = ROOT / ".bazelignore"
    if ignore_file.exists():
        ignored = [line.strip().rstrip("/") for line in ignore_file.read_text().splitlines() if line.strip() and not line.startswith("#")]
    if "--no-git" in sys.argv[1:]:
        listed = [path.relative_to(ROOT).as_posix() for path in ROOT.rglob("BUILD.bazel")]
    else:
        listed = run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "*BUILD.bazel"]).split()
    packages = set()
    for path in listed + written:
        package = Path(path).parent.as_posix()
        package = "" if package == "." else package
        if any(package == i or package.startswith(i + "/") for i in ignored):
            continue
        if path in written or (ROOT / path).exists():
            packages.add(package)
    return sorted(packages)


def crates_of(paths):
    """The member crates whose folders hold the named workspace paths."""
    names = set()
    for path in paths:
        folder = Path(path)
        for name in MEMBERS:
            if folder.is_relative_to(package_dir(name)):
                names.add(name)
    return names


def main():
    args = sys.argv[1:]
    check = "--check" in args
    partial = "--crates-of" in args
    # The crates whose files this run writes, and whose sources alone it reads.
    selected = MEMBERS
    if partial:
        named = [a for a in args[args.index("--crates-of") + 1 :] if not a.startswith("--")]
        selected = crates_of(named)
    for config in universes():
        if not config.universe_folder:
            sys.exit(f"{CONFIG_FILE}: configuration {config.name} names no universe_folder")
    builds, per_config = {}, {}
    for config in [*CONFIGS, *S.VARIANTS]:
        builds[config.name], per_config[config.name] = member_builds(config)
    exec_dependencies = exec_member_dependencies(per_config, builds[DEV.name])
    variants = [VariantBuilds(v, builds[v.name], builds[DEV.name]) for v in S.VARIANTS]
    files = {}
    checks = production_checks(variants) if variants else {}
    for name in sorted(selected):
        text = Package(name, builds, variants).render()
        if name in checks:
            kind, load = "build_test", "@bazel_skylib//rules:build_test.bzl"
            if S.BUILD_CHECK_LOAD is not None:
                kind, load = "mac_build_test", S.BUILD_CHECK_LOAD
            text += "\n" + rule(
                kind,
                [
                    ("name", json.dumps("_".join(v.name for v in S.VARIANTS) + "_build")),
                    ("targets", starlark_list([json.dumps(t) for t in checks[name]], 4)),
                    ("size", '"small"'),
                    ("tags", '["check"]'),
                ],
            )
            if f"load({json.dumps(load)}" not in text or f'"{kind}"' not in text:
                text = _add_load(text, load, kind)
        files[Path(package_dir(name)) / "BUILD.bazel"] = text
    tables = {}
    for config in [] if partial else universes():
        universe, folder = config.universe, Path(config.universe_folder)
        tables[universe] = universe_tables(per_config, universe, exec_dependencies)
        if folder == Path("."):
            continue
        manifest = universe_manifest(tables[universe], universe)
        files[folder / "Cargo.toml"] = manifest
        files[folder / "Cargo.lock"] = universe_lock(manifest)
        files[folder / "lib.rs"] = "// The manifest needs a target; nothing builds it.\n"
        files[folder / "BUILD.bazel"] = (
            f"{HEADER}\n{check_srcs_load()}\n\n"
            'exports_files(["Cargo.toml", "Cargo.lock", "cargo-bazel-lock.json"])\n\n'
            f"{check_srcs_call()}"
        )
    if not partial:
        workspace_files(files, builds, per_config, tables)
    stale = []
    for path, text in files.items():
        target = ROOT / path
        current = target.read_text() if target.exists() else None
        if current == text:
            continue
        stale.append(str(path))
        if not check:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text)
    if check and stale:
        sys.exit(
            "These Bazel files differ from the Cargo manifests; run "
            "bazel run //:format on a Cargo.toml:\n  " + "\n  ".join(stale)
        )


def workspace_files(files, builds, per_config, tables):
    """Adds the files that come from every crate: the crate_universe calls,
    the configuration package, the settings' extra files and the package
    list. EXTRA_FILES reads `builds`, each configuration's builds of the
    member crates, as the global MEMBER_BUILDS."""
    files[Path("bazel/crates.MODULE.bazel")] = crates_module(per_config, tables)
    if len(CONFIGS) > 1:
        files[Path(S.CONFIG_PACKAGE.lstrip("/")) / "BUILD.bazel"] = config_build()
    if S.EXTRA_FILES:
        files.update({Path(p): t for p, t in S.EXTRA_FILES(globals() | {"MEMBER_BUILDS": builds}).items()})
    if S.PACKAGE_LIST:
        packages = bazel_packages([p.as_posix() for p in files if p.name == "BUILD.bazel"])
        files[Path("bazel/packages.bzl")] = (
            HEADER
            + '"""Every Bazel package of the workspace, for the top package\'s source aggregates."""\n\n'
            + "PACKAGES = "
            + starlark_list([json.dumps(p) for p in packages], 0)
            + "\n"
        )


def _add_load(text, path, symbol):
    """text with `symbol` loaded from `path`: in its load of that file, or in
    one more load statement before its package() call."""
    loaded = f'load("{path}", '
    if loaded in text:
        return text.replace(loaded, f'{loaded}"{symbol}", ', 1)
    return text.replace("\npackage(", f'load("{path}", "{symbol}")\n\npackage(', 1)


if __name__ == "__main__":
    main()
