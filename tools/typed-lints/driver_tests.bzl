"""The Bazel targets of the driver's tests (driver/tests)."""

load("@rules_rust//rust:defs.bzl", "rust_binary", "rust_proc_macro", "rust_test")

_TOOLCHAIN = "@rules_rust//rust/toolchain:current_rust_toolchain"

# The tests run their programs from one folder, since the wrapper runs the
# driver beside itself.
_PROGRAMS = "driver-test-programs/"

def driver_tests():
    """A target `test_<file>` for each file of driver/tests, and the programs
    the tests run. The tests run on Linux, where `builds bazel test` sends
    them: macOS drops the variable that names the folder of the compiler's
    libraries from a test's environment."""
    rust_binary(
        name = "typed-lints-rustc",
        srcs = ["driver/src/rustc.rs"],
        crate_root = "driver/src/rustc.rs",
        edition = "2024",
        tags = ["noclippy"],
        version = "0.1.0",
    )

    rust_binary(
        name = "typed-lints-unused-pub",
        srcs = ["driver/src/unused_pub.rs"],
        crate_root = "driver/src/unused_pub.rs",
        edition = "2024",
        tags = ["noclippy"],
        version = "0.1.0",
        deps = [
            ":unused-pub",
            "@typed_lints_crates//:serde_json",
        ],
    )

    programs = {
        "typed-lints-driver": "@clippy_src//:typed-lints-driver",
        "typed-lints-rustc": ":typed-lints-rustc",
        "typed-lints-unused-pub": ":typed-lints-unused-pub",
    }
    for name, program in programs.items():
        native.genrule(
            name = "driver-test-" + name,
            testonly = True,
            srcs = [program],
            outs = [_PROGRAMS + name],
            cmd = "cp $< $@",
        )

    # The fixture's attribute macro, linked here for the test that uses it.
    rust_proc_macro(
        name = "driver-test-owners-export",
        testonly = True,
        srcs = ["driver/tests/fixtures/owners/export.rs"],
        crate_name = "owners_export",
        edition = "2021",
        tags = ["noclippy"],
    )

    # What one file's tests take besides what every file's do: the variable
    # that names each built library, and its target.
    libraries = {
        "built_outside_composition_root": {"TYPED_LINTS_OWNERS_EXPORT": ":driver-test-owners-export"},
    }

    for source in native.glob(["driver/tests/*.rs"]):
        file = source.removeprefix("driver/tests/").removesuffix(".rs")
        rust_test(
            name = "test_" + file,
            srcs = [source] + native.glob(["driver/tests/*/mod.rs"]),
            crate_name = file,
            crate_root = source,
            edition = "2024",
            data = [_TOOLCHAIN] + [":driver-test-" + name for name in programs] +
                   native.glob(["driver/tests/fixtures/**"]) +
                   libraries.get(file, {}).values(),
            # What the tests take from cargo when they compile, as paths from
            # the folder the test runs in.
            rustc_env = {
                "CARGO_BIN_EXE_typed-lints-rustc": "$(rootpath :driver-test-typed-lints-rustc)",
                "CARGO_BIN_EXE_typed-lints-unused-pub": "$(rootpath :driver-test-typed-lints-unused-pub)",
                "CARGO_MANIFEST_DIR": native.package_name() + "/driver",
                "CARGO_TARGET_TMPDIR": "driver-test-outputs",
            } | {
                variable: "$(rootpath %s)" % library
                for variable, library in libraries.get(file, {}).items()
            },
            # The toolchain the driver runs from.
            env = {
                "LD_LIBRARY_PATH": "$(RUST_SYSROOT_SHORT)/lib",
                "SYSROOT": "$(RUST_SYSROOT_SHORT)",
            },
            size = "small",
            tags = ["noclippy"],
            target_compatible_with = ["@platforms//os:linux"],
            toolchains = [_TOOLCHAIN],
            deps = [
                ":unused-pub",
                "@typed_lints_crates//:serde_json",
            ],
        )
