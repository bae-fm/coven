"""One configuration for the steps that no platform changes.

A step whose command and inputs are the same for each platform, such as one that
reads a crate's Cargo.toml, would run and be cached once for each platform that
a build reaches it from. A rule with this transition makes its steps in one
configuration, whichever platform the target that uses them builds for.
"""

# What a build for the Mac under `--config=box` sets apart from the rest of that
# build (bazel/mac.bzl), with the config's own values (.bazelrc), so that these
# steps' files have the paths that its compiles already name.
_VALUES = {
    "//bazel/config:bridge": "linux_x86_64",
    "//command_line_option:platforms": ["//bazel/platforms:linux_x86_64"],
}

def _platform_independent_impl(_settings, _attr):
    return _VALUES

platform_independent = transition(
    implementation = _platform_independent_impl,
    inputs = [],
    outputs = _VALUES.keys(),
)
