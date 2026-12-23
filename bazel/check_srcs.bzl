"""The source files a check reads, by kind (the check convention).

Every package calls check_srcs(), and the top package gathers each kind from
every package as //:srcs_<kind>: a glob stops at a package's edge, so a check
that reads every file of a kind depends on the aggregate, and `rdeps` of a
file reaches every check that reads it.
"""

load("//bazel:packages.bzl", "PACKAGES")

KINDS = {
    "rs": ["**/*.rs"],
    "sql": ["**/*.sql"],
    "toml": ["**/*.toml"],
    "md": ["**/*.md"],
    "py": ["**/*.py"],
    "lean": ["**/*.lean"],
    "bazel": ["BUILD.bazel"],
    # The files cargo finds a package's targets by, which `cargo metadata`
    # reads besides the manifests.
    "cargo_roots": ["src/lib.rs", "src/main.rs", "src/bin/*.rs", "build.rs", "tests/*.rs", "examples/*.rs", "benches/*.rs"],
}

def check_srcs():
    """Declares check_srcs_<kind>: the package's files of each kind.

    Fails in a package that PACKAGES lacks: no aggregate would hold its files,
    so no check would read them.
    """
    if native.package_name() not in PACKAGES:
        fail("bazel/packages.bzl lacks the package \"%s\"; run bazel run //:format -- %s/BUILD.bazel" %
             (native.package_name(), native.package_name()))
    for kind, patterns in KINDS.items():
        native.filegroup(
            name = "check_srcs_" + kind,
            srcs = native.glob(patterns, allow_empty = True),
            visibility = ["//visibility:public"],
        )

def source_aggregates():
    """Declares srcs_<kind>: every package's files of each kind."""
    for kind in KINDS:
        native.filegroup(
            name = "srcs_" + kind,
            srcs = ["//%s:check_srcs_%s" % (package, kind) for package in PACKAGES],
            visibility = ["//visibility:public"],
        )
