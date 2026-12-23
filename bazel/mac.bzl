"""The check that builds for the Mac alone: each crate's production build
check, which finds a crate that no longer compiles for the Mac as cargo builds
it without test code.

A build may name Linux as its target platform and put it first among the
execution platforms (.bazelrc, `box`). mac_build_test builds its targets as a
build without that config does, for the Mac with the features cargo turns on
there (`//bazel/config:bridge`). Rust compiles on the box and links on the Mac.
"""

load("@bazel_skylib//rules:build_test.bzl", "build_test")
load("@with_cfg.bzl", "with_cfg")

# A build_test's own step only exits 0, whatever it built, so it runs on any
# platform. with_cfg wraps it, as a macro, in a test of the caller's
# configuration, where a macOS constraint would contradict a Linux target.
mac_build_test, _mac_build_test_internal = with_cfg(build_test).set(
    "platforms",
    [Label("@bazel_tools//tools:host_platform")],
).set(Label("//bazel/config:bridge"), "dev").build()
