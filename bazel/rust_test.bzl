"""rust_test as the crates' BUILD files call it (build_gen_config.py's
RUST_TEST_LOAD): rust_test_rule.bzl's, in the shards that SHARDS names."""

load("//bazel:rust_test_rule.bzl", _rust_test = "rust_test")

# The test targets that run in shards: each shard is an action of the target's
# cores that runs its part of the tests.
SHARDS = {
    # Its tests make and reopen whole stores, one after another on one core.
    "crates/coven/builder:unit_tests": 4,
}

def rust_test(name, **kwargs):
    _rust_test(
        name = name,
        shard_count = SHARDS.get("%s:%s" % (native.package_name(), name)),
        **kwargs
    )
