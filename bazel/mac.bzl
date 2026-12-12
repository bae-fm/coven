"""The tests that build and run for the Mac alone: the production build
checks and the runs without a crate's features, which only the workspace's
Mac configuration builds, and the Lean differentials, whose runner is a macOS
program.

A test build may name Linux as its target platform and put it first among the
execution platforms (.bazelrc, `box`). Each of these rules builds its test as a
build without that config does: for the Mac, with the Mac's crates
(`//bazel/config:bridge`), and with the Mac first among the execution
platforms.
"""

load("@bazel_skylib//rules:build_test.bzl", "build_test")
load("@rules_rust//rust:defs.bzl", "rust_doc_test", "rust_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load("@with_cfg.bzl", "with_cfg")

def _for_the_mac(rule):
    builder = with_cfg(rule)
    builder.set("platforms", [Label("@bazel_tools//tools:host_platform")])
    builder.set("extra_execution_platforms", [])
    builder.set(Label("//bazel/config:bridge"), "dev")
    return builder.build()

mac_build_test, _mac_build_test_internal = _for_the_mac(build_test)

mac_rust_doc_test, _mac_rust_doc_test_internal = _for_the_mac(rust_doc_test)

mac_rust_test, _mac_rust_test_internal = _for_the_mac(rust_test)

mac_sh_test, _mac_sh_test_internal = _for_the_mac(sh_test)
