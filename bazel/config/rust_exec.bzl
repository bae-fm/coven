"""Selects where Rust compiles independently of the target platform."""

load("@bazel_skylib//rules:common_settings.bzl", "string_flag")

def rust_exec_settings():
    """Declares the compiler selection and the Cargo build scripts' tools."""
    # Keep the flag in the execution configuration so the compiler can load
    # proc macros built for its own platform.
    string_flag(
        name = "rust_exec",
        build_setting_default = "macos",
        scope = "universal",
        values = ["linux", "macos"],
    )

    for platform in ["linux", "macos"]:
        native.config_setting(
            name = "rust_exec_" + platform,
            flag_values = {":rust_exec": platform},
        )

    # The build script reads this alias in the execution configuration of
    # the run group, where the target platform is the platform running it.
    native.alias(
        name = "run_rust_toolchain",
        actual = select({
            "//bazel/platforms:is_linux_x86_64": "@rust_linux_x86_64__x86_64-unknown-linux-gnu__stable_tools//:rust_toolchain",
            "@platforms//os:linux": "@rust_linux_aarch64__aarch64-unknown-linux-gnu__stable_tools//:rust_toolchain",
            "@platforms//os:macos": "@rust_macos_aarch64__aarch64-apple-darwin__stable_tools//:rust_toolchain",
        }),
    )
