"""The source files a check reads, by kind (the check convention).

Every package calls check_srcs(), and the top package gathers each kind from
every package as //:srcs_<kind>: a glob stops at a package's edge, so a check
that reads every file of a kind depends on the aggregate, and `rdeps` of a
file reaches every check that reads it.
"""

load("@aspect_rules_lint//format:defs.bzl", "format_test")
load("//bazel:packages.bzl", "PACKAGES")

KINDS = {
    "rs": ["**/*.rs"],
    "sql": ["**/*.sql"],
    "toml": ["**/*.toml"],
    "md": ["**/*.md"],
    "py": ["**/*.py"],
    "lean": ["**/*.lean"],
    # The files cargo finds a package's targets by, which `cargo metadata`
    # reads besides the manifests.
    "cargo_roots": ["src/lib.rs", "src/main.rs", "src/bin/*.rs", "build.rs", "tests/*.rs", "examples/*.rs", "benches/*.rs"],
}

def check_srcs():
    """Declares check_srcs_<kind>: the package's files of each kind; and,
    for a package with Rust files, format_test: rustfmt --check over them,
    with the nearest rustfmt.toml above each, the package's own or the
    workspace's."""
    for kind, patterns in KINDS.items():
        native.filegroup(
            name = "check_srcs_" + kind,
            srcs = native.glob(patterns, allow_empty = True),
            visibility = ["//visibility:public"],
        )
    if native.glob(KINDS["rs"], allow_empty = True):
        format_test(
            name = "format_test",
            srcs = [":check_srcs_rs", "//:rustfmt.toml"] + native.glob(["rustfmt.toml"], allow_empty = True),
            disable_git_attribute_checks = True,
            rust = "@rules_rust//tools/upstream_wrapper:rustfmt",
            size = "small",
            tags = ["check"],
        )

def source_aggregates():
    """Declares srcs_<kind>: every package's files of each kind."""
    for kind in KINDS:
        native.filegroup(
            name = "srcs_" + kind,
            srcs = ["//%s:check_srcs_%s" % (package, kind) for package in PACKAGES],
            visibility = ["//visibility:public"],
        )
