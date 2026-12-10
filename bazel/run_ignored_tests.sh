#!/bin/bash
# Runs exactly the named ignored tests of a Rust test binary:
#   run_ignored_tests.sh <test binary> <test path>...
# A name the binary lacks would run nothing, so each must be listed.
set -euo pipefail
binary=$1
shift
listed=$("$binary" --list --ignored --format terse)
for test in "$@"; do
    if ! grep -qxF "$test: test" <<< "$listed"; then
        echo "$binary has no ignored test $test" >&2
        exit 1
    fi
done
exec "$binary" --ignored --exact "$@"
