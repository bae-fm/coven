"""coven's workspace as tools/bazel-build-gen/gen.py builds it (the names
gen.py's Settings lists). gen.py defines Config, Variant, HOST and ROOT."""

from pathlib import Path

# Every crate's tests with every feature, on this Mac, on x86-64 Linux, where
# `--config=box` (.bazelrc) builds and runs them, and on Windows, where GitHub's
# check does (.github/workflows/ci.yml); and for Android, where that check lints
# them and nothing runs them. cargo resolves a crate's target-specific
# dependencies differently for each triple, so each has a configuration. They
# take their third-party crates from one universe, which lists each triple's
# crates and features apart, so a crate's build script compiles once for them.
CONFIGS = [
    Config(  # noqa: F821
        "dev",
        [HOST],  # noqa: F821
        ["--workspace", "--all-features"],
        edges="normal,build,dev",
        what="cargo test --workspace --all-features on this Mac",
        universe_folder="bazel/crates",
    ),
    Config(  # noqa: F821
        "linux_x86_64",
        ["x86_64-unknown-linux-gnu"],
        ["--workspace", "--all-features"],
        edges="normal,build,dev",
        what="cargo test --workspace --all-features on Linux for x86_64",
        tests=True,
    ),
    Config(  # noqa: F821
        "windows_x86_64",
        ["x86_64-pc-windows-msvc"],
        ["--workspace", "--all-features"],
        edges="normal,build,dev",
        what="cargo test --workspace --all-features on Windows for x86_64",
        tests=True,
    ),
    Config(  # noqa: F821
        "android_arm64",
        ["aarch64-linux-android"],
        ["--workspace", "--all-features"],
        edges="normal,build,dev",
        what="cargo clippy --workspace --all-targets --all-features for Android on arm64",
        tests=True,
    ),
    # An app with nothing of Google's builds coven without its features: the
    # keychain without Block Store.
    Config(  # noqa: F821
        "android_arm64_no_features",
        ["aarch64-linux-android"],
        ["--workspace"],
        what="cargo clippy --workspace for Android on arm64",
    ),
]

# The build without test code: every library and binary with
# the features the workspace's own crates turn on, so an item only test code
# or a test-only feature uses is dead.
VARIANTS = [
    Variant("production", ["--workspace"], what="cargo check --workspace"),  # noqa: F821
]

# The triples of the platforms besides the Mac that compile build tools: the
# boxes', and the Windows runner's.
EXEC_TRIPLES = ["x86_64-unknown-linux-gnu", "x86_64-pc-windows-msvc"]

# The runs without features build and run where the tests with them do, on the
# boxes.
FEATURE_OFF_CONFIG = "linux_x86_64"

# The production build checks, which build for the Mac (bazel/mac.bzl).
BUILD_CHECK_LOAD = "//bazel:mac.bzl"

# The compiler platform is independent of the generated Cargo resolutions.
CONFIG_SETTINGS_MACRO = ("//bazel/config:rust_exec.bzl", "rust_exec_settings")

# Each rust_test keeps its temporary files in memory on Linux, and runs in the
# shards its file names.
RUST_TEST_LOAD = "//bazel:rust_test.bzl"

# The docs' check: -Dwarnings also denies a public doc's link to a
# private item (rustdoc::private_intra_doc_links).
RUSTDOC_CHECK_FLAGS = ["-Drustdoc::broken_intra_doc_links", "-Dwarnings"]


def FEATURE_OFF_TESTS(gen):
    """The crates whose build without their features compiles something the
    build with them all does not, each with the tests that build changes:
    `all`, or `doc` when the only such code is a `cfg_attr(not(feature …),
    doc = …)` example. That code is a
    `not(…)` cfg naming a feature, a `cfg!` naming one, or a feature that
    turns on a feature of a dependency outside the workspace."""
    members = gen["MEMBERS"]
    off = {}
    # Only the crates the run writes: a run for one crate's files reads no
    # other crate's sources.
    for name, package in sorted(gen["SELECTED"].items()):
        features = package["features"]
        if not features:
            continue
        code = examples = False
        for enabled in (entry for entries in features.values() for entry in entries):
            dependency = enabled.removeprefix("dep:").split("/")[0].rstrip("?")
            if dependency not in members and dependency not in features:
                code = True
        for source in Path(package["manifest_path"]).parent.rglob("*.rs"):
            without_feature = gen["facts_of"](source).without_feature
            code |= without_feature == "all"
            examples |= without_feature == "doc"
        if code or examples:
            off[name] = "all" if code else "doc"
    return off


# Bazel's size of each crate's test targets: large (15 minutes) for the
# crates whose whole suites CI measured in many minutes (.github/workflows/
# ci.yml: coven-database's run without features alone took 18 minutes on a
# macOS runner), medium (5 minutes) for the rest.
TEST_SIZES = {
    name: "large"
    for name in (
        "coven",
        "coven-base",
        "coven-builder",
        "coven-handle",
        "coven-database",
        "coven-database-base",
        "coven-database-domains",
        "coven-database-transactions",
        "coven-database-owners",
        "coven-format",
        "coven-storage",
        "coven-sync",
        "coven-sync-base",
        "coven-sync-files",
        "coven-sync-objects",
        "coven-sync-history",
        "coven-sync-sequence",
        "coven-sync-operations",
        "coven-sync-keys",
        "coven-sync-invites",
        "coven-sync-retention",
        "coven-sync-loop",
        "sqlive",
    )
}

# The cores NativeLink holds each compile to, from the action log's peaks
# (exec property cpu_count, `builds help NATIVELINK`).
CPU_COUNT = {
    "coven-builder": {"lib": 2},
    "coven-database-owners": {"unit_tests": 2},
    "coven-sync-invites": {"lib": 2},
    "sqlive-compose": {"lib": 4},
    "sqlive-reads": {"lib": 4},
}

# coven-format's fixture test runs its Python generator, which seals with
# libsodium: the build's copy, not the machine's.
TEST_DATA = {"coven-format": ["//bazel:libsodium"]}
TEST_ENV = {"coven-format": {"COVEN_LIBSODIUM": '"$(rootpath //bazel:libsodium)"'}}

# sqlive-compose's build step reads the crate's Rust sources.
BUILD_DEPENDENCY_DATA = {"sqlive-compose": ['glob(["**/*.rs"])']}
