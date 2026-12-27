"""rust_test as the crates' BUILD files call it (build_gen_config.py's
RUST_TEST_LOAD): rust_test_rule.bzl's, in the shards that SHARDS names. A
crate's `test_measure` target, Cargo's `measure` test with `harness = false`,
is a program and no test: it runs the crate's measurements (scripts/perf.sh),
with the dependencies a test has."""

load("@rules_rust//rust:defs.bzl", _rust_binary = "rust_binary")
load("//bazel:rust_test_rule.bzl", _rust_test = "rust_test")

# The test targets that run in shards: each shard is an action of the target's
# cores that runs its part of the tests.
SHARDS = {
    # Its tests make and reopen whole stores, one after another on one core.
    "crates/coven/builder:unit_tests": 4,
}

def rust_test(name, **kwargs):
    if name == "test_measure":
        # `bazel build` compiles the program and `bazel test` never starts it.
        kwargs.pop("size")
        _rust_binary(name = name, testonly = True, **kwargs)
        return
    _rust_test(
        name = name,
        shard_count = SHARDS.get("%s:%s" % (native.package_name(), name)),
        **kwargs
    )
