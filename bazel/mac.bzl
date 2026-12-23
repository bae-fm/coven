"""The checks that build for the Mac alone: each crate's production build
check, which finds a crate that no longer compiles for the Mac as cargo builds
it without test code, and the check of the generated Bazel files, which runs
the Mac's cargo.

A build may name Linux as its target platform and put it first among the
execution platforms (.bazelrc, `box`). mac_build_test builds its targets as a
build without that config does, for the Mac with the features cargo turns on
there (`//bazel/config:bridge`). Rust compiles on the box and links on the Mac.
mac_sh_test builds its test for the Mac and runs it on a Mac.
"""

load("@bazel_skylib//rules:build_test.bzl", "build_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load("@with_cfg.bzl", "with_cfg")

# A build_test's own step only exits 0, whatever it built, so it runs on any
# platform. with_cfg wraps it, as a macro, in a test of the caller's
# configuration, where a macOS constraint would contradict a Linux target.
_mac_build_test, _mac_build_test_internal = with_cfg(build_test).set(
    "platforms",
    [Label("@bazel_tools//tools:host_platform")],
).set(Label("//bazel/config:bridge"), "dev").build()

_mac_sh_test, _mac_sh_test_internal = with_cfg(sh_test).set(
    "platforms",
    [Label("@bazel_tools//tools:host_platform")],
).build()

# The test step alone: a constraint on the whole target would also choose where
# its other steps run.
_ON_A_MAC = {"test": [Label("@platforms//os:macos")]}

# The tag of the targets that need a Mac, by which a build on another machine
# leaves them out.
_MAC_BUILD = "mac-build"

def mac_build_test(name, tags = [], **kwargs):
    """build_test over targets built for the Mac, tagged `mac-build`.

    Args:
        name: the test's name.
        tags: the test's other tags.
        **kwargs: build_test's other attributes.
    """
    _mac_build_test(name = name, tags = tags + [_MAC_BUILD], **kwargs)

def mac_sh_test(name, tags = [], **kwargs):
    """sh_test built for the Mac and run on a Mac, tagged `mac-build`.

    Args:
        name: the test's name.
        tags: the test's other tags.
        **kwargs: sh_test's other attributes.
    """
    _mac_sh_test(
        name = name,
        tags = tags + [_MAC_BUILD],
        exec_group_compatible_with = _ON_A_MAC,
        **kwargs
    )
