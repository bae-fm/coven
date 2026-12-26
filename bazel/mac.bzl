"""The checks that build for the Mac alone: each crate's production build
check, which finds a crate that no longer compiles for the Mac as cargo builds
it without test code, and the check of the generated Bazel files, which runs
the Mac's cargo.

A build may name Linux as its target platform and put it first among the
execution platforms (.bazelrc, `box`). mac_build_test and mac_sh_test build
their targets as a build without that config does, for the Mac with the features
cargo turns on there (`//bazel/config:bridge`), so a step that both reach runs
once. Rust compiles on the box and links on the Mac. mac_sh_test runs its test
on a Mac, and mac_only_test runs on a Mac the Rust tests that a build for Linux
does not compile.
"""

load("@bazel_skylib//rules:build_test.bzl", "build_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load("@with_cfg.bzl", "with_cfg")

_MAC_PLATFORM = Label("@bazel_tools//tools:host_platform")
_MAC_BRIDGE = "dev"

# The settings of a build for the Mac, on a wrapper of `rule`.
def _for_the_mac(rule):
    return with_cfg(rule).set(
        "platforms",
        [_MAC_PLATFORM],
    ).set(Label("//bazel/config:bridge"), _MAC_BRIDGE)

# A build_test's own step only exits 0, whatever it built, so it runs on any
# platform. with_cfg wraps it, as a macro, in a test of the caller's
# configuration, where a macOS constraint would contradict a Linux target.
_mac_build_test, _mac_build_test_internal = _for_the_mac(build_test).build()

_mac_sh_test, _mac_sh_test_internal = _for_the_mac(sh_test).build()

# The test step alone: a constraint on the whole target would also choose where
# its other steps run.
_ON_A_MAC = {"test": [Label("@platforms//os:macos")]}

def _mac_transition_impl(_settings, _attr):
    return {
        "//command_line_option:platforms": [str(_MAC_PLATFORM)],
        "//bazel/config:bridge": _MAC_BRIDGE,
    }

# The settings of `_for_the_mac`, on one attribute of a rule.
_mac_transition = transition(
    implementation = _mac_transition_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms", "//bazel/config:bridge"],
)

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

# The test program of a rust_test.
def _program(target):
    [program] = [file for file in target[DefaultInfo].files.to_list() if file.basename == target.label.name]
    return program

def _mac_only_test_impl(ctx):
    linux = ctx.attr.linux_tests
    mac = ctx.attr.mac_tests[0]
    linux_list = ctx.actions.declare_file(ctx.label.name + ".linux-tests")
    ctx.actions.run_shell(
        outputs = [linux_list],
        inputs = [_program(linux)],
        tools = [linux[DefaultInfo].files_to_run],
        command = "\"$1\" --list --format terse > \"$2\"",
        arguments = [_program(linux).path, linux_list.path],
        exec_group = "list",
        mnemonic = "RustTestList",
    )
    program = _program(mac)
    launcher = ctx.actions.declare_file(ctx.label.name + ".sh")
    ctx.actions.write(
        output = launcher,
        content = "#!/bin/sh\nexec /bin/sh %s %s %s\n" % (ctx.file._runner.short_path, program.short_path, linux_list.short_path),
        is_executable = True,
    )
    return [
        DefaultInfo(
            executable = launcher,
            runfiles = ctx.runfiles(files = [program, linux_list, ctx.file._runner]).merge(mac[DefaultInfo].default_runfiles),
        ),
        # What rust_test sets for a test it runs itself: the crate's folder,
        # which tests read their fixtures from.
        RunEnvironmentInfo(environment = dict(mac[RunEnvironmentInfo].environment, CARGO_MANIFEST_DIR = ctx.label.package)),
    ]

_mac_only_test = rule(
    implementation = _mac_only_test_impl,
    test = True,
    attrs = {
        "linux_tests": attr.label(mandatory = True),
        "mac_tests": attr.label(mandatory = True, cfg = _mac_transition),
        "_runner": attr.label(default = "//bazel:run_mac_only_tests.sh", allow_single_file = True),
    },
    # The Linux program lists its tests where it runs.
    exec_groups = {"list": exec_group(exec_compatible_with = ["@platforms//os:linux"])},
)

def mac_only_test(name, tests, tags = [], **kwargs):
    """Runs on a Mac the tests of a rust_test that compile for a Mac alone,
    tagged `mac-build`: those that the program built for the Mac has and the one
    built for Linux lacks. A build for another platform than Linux leaves the
    target out: its own `tests` has every test of its platform.

    Args:
        name: the test's name.
        tests: the rust_test.
        tags: the test's other tags.
        **kwargs: the test's other attributes.
    """
    _mac_only_test(
        name = name,
        linux_tests = tests,
        mac_tests = tests,
        size = "small",
        tags = tags + [_MAC_BUILD],
        target_compatible_with = ["@platforms//os:linux"],
        exec_group_compatible_with = _ON_A_MAC,
        **kwargs
    )
