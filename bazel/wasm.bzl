"""The check that the storage service's rules compile for WebAssembly, as the
server that runs them compiles them: without test code, and without what a
device alone has."""

load("@bazel_skylib//rules:build_test.bzl", "build_test")
load("@with_cfg.bzl", "with_cfg")

_wasm_build_test, _wasm_build_test_internal = with_cfg(build_test).set(
    "platforms",
    [Label("//bazel/platforms:wasm32")],
).set(Label("//bazel/config:bridge"), "storage_service").build()

def wasm_build_test(name, **kwargs):
    """build_test over targets built for WebAssembly.

    Args:
        name: the test's name.
        **kwargs: build_test's other attributes.
    """
    _wasm_build_test(name = name, **kwargs)
