"""The tests that build and run for the Mac alone: the production build
checks and the runs without a crate's features, which only the workspace's
Mac configuration builds, and the Lean differentials, whose runner is a macOS
program.

A test build may name Linux as its target platform and put it first among the
execution platforms (.bazelrc, `box`). Each of these rules builds its test as a
build without that config does, for the Mac with the Mac's crates
(`//bazel/config:bridge`), and each test that runs a macOS program constrains
its test step to macOS. The box's platform stays first among the execution
platforms. Rust compiles on the box and links on the Mac. Doctests compile on
the Mac as well, because rustdoc loads their proc macros there.
"""

load("@bazel_skylib//rules:build_test.bzl", "build_test")
load("@rules_rust//rust:defs.bzl", "rust_doc_test", "rust_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load("@with_cfg.bzl", "with_cfg")

def _for_the_mac(rule):
    return with_cfg(rule).set(
        "platforms",
        [Label("@bazel_tools//tools:host_platform")],
    ).set(Label("//bazel/config:bridge"), "dev")

# A build_test's own step only exits 0, whatever it built, so it runs on any
# platform. with_cfg wraps it, as a macro, in a test of the caller's
# configuration, where a macOS constraint would contradict a Linux target.
mac_build_test, _mac_build_test_internal = _for_the_mac(build_test).build()

_mac_rust_doc_test, _mac_rust_doc_test_internal = _for_the_mac(rust_doc_test).set(
    Label("//bazel/config:rust_exec"),
    "macos",
).build()

_mac_rust_test, _mac_rust_test_internal = _for_the_mac(rust_test).build()

_mac_sh_test, _mac_sh_test_internal = _for_the_mac(sh_test).build()

def _tested_on_a_mac(test):
    # The test step alone: a constraint on the whole target would also choose
    # where its other steps run.
    def macro(name, **kwargs):
        test(name = name, exec_group_compatible_with = {"test": [Label("@platforms//os:macos")]}, **kwargs)

    return macro

mac_rust_doc_test = _tested_on_a_mac(_mac_rust_doc_test)

mac_rust_test = _tested_on_a_mac(_mac_rust_test)

mac_sh_test = _tested_on_a_mac(_mac_sh_test)
