#!/bin/sh
# Runs the tests of a Rust test program built for a Mac that the same test
# target built for Linux lacks: the tests that compile for a Mac alone
# (bazel/mac.bzl, mac_only_test). The Linux program's tests run where it does,
# so none runs twice. --test_filter keeps the names that contain it.
#
# Usage: run_mac_only_tests.sh PROGRAM LINUX_LIST
set -euf

program=$1
linux_list=$2

# A test's name has no space, so the filter and each name are one word.
# shellcheck disable=SC2086
listed=$("$program" --list --format terse ${TESTBRIDGE_TEST_ONLY:-})
tests=$(printf '%s\n' "$listed" | grep ': test$' | grep -vxF -f "$linux_list" | sed 's/: test$//')
if [ -z "$tests" ]; then
    echo "$program has no test that its Linux build lacks, of those the filter keeps" >&2
    exit 1
fi

# shellcheck disable=SC2086
exec "$program" --exact $tests
