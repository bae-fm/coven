#!/bin/bash
# Runs exactly the named ignored tests of a Rust test binary:
#   run_ignored_tests.sh <test binary> <test path>...
# A name the binary lacks would run nothing, so each must be listed.
# --test_filter keeps the names that contain it, and a shard of the test runs
# every TEST_TOTAL_SHARDS-th kept name, from its index on.
set -euo pipefail
binary=$1
shift
# The binary is a rust_test's launcher (bazel/rust_test_rule.bzl), which splits
# tests between shards when it sees a shard count. This script splits the names
# between this test's shards, so the launcher gets no count.
total_shards=${TEST_TOTAL_SHARDS:-}
unset TEST_TOTAL_SHARDS
listed=$("$binary" --list --ignored --format terse)
kept=()
for test in "$@"; do
    if ! grep -qxF "$test: test" <<< "$listed"; then
        echo "$binary has no ignored test $test" >&2
        exit 1
    fi
    if [[ $test == *"${TESTBRIDGE_TEST_ONLY:-}"* ]]; then
        kept+=("$test")
    fi
done
if [ ${#kept[@]} -eq 0 ]; then
    echo "no test's name contains ${TESTBRIDGE_TEST_ONLY:-}" >&2
    exit 1
fi
if [ -n "$total_shards" ]; then
    # Tells Bazel that this script splits the tests between the shards.
    touch "$TEST_SHARD_STATUS_FILE"
    shard=()
    for ((i = TEST_SHARD_INDEX; i < ${#kept[@]}; i += total_shards)); do
        shard+=("${kept[i]}")
    done
    # A filter can leave a shard without a name, and no name would run every
    # ignored test.
    if [ ${#shard[@]} -eq 0 ]; then
        exit 0
    fi
    kept=("${shard[@]}")
fi
exec "$binary" --ignored --exact "${kept[@]}"
