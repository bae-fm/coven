"""The targets of the typed lints' driver and of the clippy crates it builds
from."""

load("@rules_rust//rust:defs.bzl", "rust_binary", "rust_library")

# The folder of the compiler's crates, where rustc finds them by name, for the
# platform the crate is built to run on.
_RUSTC_DEV = Label("@rustc_dev//:BUILD.bazel").workspace_root
_RUSTC_DEV_LINUX = {
    arch: Label("@rustc_dev_linux_%s//:BUILD.bazel" % arch).workspace_root
    for arch in ("aarch64", "x86_64")
}

def rustc_private(**kwargs):
    """The attributes of a crate that links the compiler's crates: the unstable
    crates open to this stable toolchain, and the folder they are found in.

    Args:
        **kwargs: the crate's own attributes.

    Returns:
        All of them.
    """
    return dict(
        kwargs,
        compile_data = select({
            Label("//bazel/platforms:is_linux_aarch64"): ["@rustc_dev_linux_aarch64//:libs"],
            Label("//bazel/platforms:is_linux_x86_64"): ["@rustc_dev_linux_x86_64//:libs"],
            "//conditions:default": ["@rustc_dev//:libs"],
        }),
        rustc_env = {"CARGO_PKG_NAME": kwargs["name"], "RUSTC_BOOTSTRAP": "1"},
        rustc_flags = select({
            Label("//bazel/platforms:is_linux_aarch64"): ["-L" + _RUSTC_DEV_LINUX["aarch64"]],
            Label("//bazel/platforms:is_linux_x86_64"): ["-L" + _RUSTC_DEV_LINUX["x86_64"]],
            "//conditions:default": ["-L" + _RUSTC_DEV],
        }),
    )

def rustc_private_library(**kwargs):
    """A rust_library that links the compiler's crates.

    Args:
        **kwargs: rust_library's attributes.
    """
    rust_library(**rustc_private(**kwargs))

# Each clippy crate's name and version, and what it depends on.
_CLIPPY_CRATES = {
    "rustc_tools_util": ("0.4.2", "2021", []),
    "declare_clippy_lint": ("0.1.100", "2024", []),
    "clippy_utils": ("0.1.100", "2024", [
        "@typed_lints_crates//:arrayvec",
        "@typed_lints_crates//:itertools",
        "@typed_lints_crates//:rustc_apfloat",
    ]),
    "clippy_config": ("0.1.100", "2024", [
        ":clippy_utils",
        "@typed_lints_crates//:arrayvec",
        "@typed_lints_crates//:itertools",
        "@typed_lints_crates//:toml",
    ]),
    "clippy_lints": ("0.1.100", "2024", [
        ":clippy_config",
        ":clippy_utils",
        ":declare_clippy_lint",
        "@typed_lints_crates//:arrayvec",
        "@typed_lints_crates//:cargo_metadata",
        "@typed_lints_crates//:itertools",
        "@typed_lints_crates//:memchr",
        "@typed_lints_crates//:quine-mc_cluskey",
        "@typed_lints_crates//:regex-syntax",
        "@typed_lints_crates//:semver",
        "@typed_lints_crates//:serde",
        "@typed_lints_crates//:toml",
        "@typed_lints_crates//:unicode-normalization",
        "@typed_lints_crates//:unicode-script",
        "@typed_lints_crates//:url",
    ]),
}

def clippy_targets():
    """clippy's crates, and the driver: clippy's own driver.rs with the typed
    lints in place of `clippy_lints`. Called from clippy's source's BUILD file."""
    for name, (version, edition, deps) in _CLIPPY_CRATES.items():
        rustc_private_library(
            name = name,
            srcs = native.glob([name + "/src/**/*.rs"]),
            crate_root = name + "/src/lib.rs",
            edition = edition,
            version = version,
            deps = deps,
        )

    rust_binary(**rustc_private(
        name = "typed-lints-driver",
        srcs = ["src/driver.rs"],
        crate_name = "typed_lints_driver",
        crate_root = "src/driver.rs",
        edition = "2024",
        version = "0.1.0",
        deps = [
            ":clippy_config",
            ":clippy_utils",
            ":declare_clippy_lint",
            ":rustc_tools_util",
            "@coven//tools/typed-lints:lints",
            "@typed_lints_crates//:anstream",
            "@typed_lints_crates//:color-print",
        ],
        aliases = {"@coven//tools/typed-lints:lints": "clippy_lints"},
        visibility = ["//visibility:public"],
    ))
