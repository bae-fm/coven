#!/bin/sh
# Runs a Rust test program (bazel/rust_test_rule.bzl). On Linux the program's
# temporary files are in memory. A sharded target runs every nth of the tests
# that the arguments select, n being Bazel's shard count, since libtest has no
# sharding of its own.
#
# Usage: rust_test_launcher.sh PROGRAM [LIBTEST_ARGUMENT...]
set -euf

program=$1
shift

if [ -n "${TEST_TOTAL_SHARDS:-}" ]; then
    # Without this file Bazel fails a sharded test, as one whose runner would
    # run every test in every shard.
    : >"$TEST_SHARD_STATUS_FILE"

    listed=$("$program" --list "$@")
    tests=$(printf '%s\n' "$listed" | sed -n 's/: test$//p' |
        awk -v shards="$TEST_TOTAL_SHARDS" -v shard="$TEST_SHARD_INDEX" \
            '(NR - 1) % shards == shard')
    # The program would run every test if it were given no name. The line is
    # libtest's, which builds counts: a filtered run whose logs count no tests
    # passes there, as one that may have run a test.
    if [ -z "$tests" ]; then
        echo "running 0 tests"
        exit 0
    fi

    # The run takes the flags and not the filters, which the listing has
    # applied. value_of says what to do with the value after its flag.
    value_of=
    for argument in "$@"; do
        shift
        case $value_of in
        kept)
            set -- "$@" "$argument"
            value_of=
            continue
            ;;
        dropped)
            value_of=
            continue
            ;;
        esac
        case $argument in
        --skip) value_of=dropped ;;
        --skip=* | --exact) ;;
        --color | --format | --logfile | --shuffle-seed | --test-threads | -Z)
            value_of=kept
            set -- "$@" "$argument"
            ;;
        -*) set -- "$@" "$argument" ;;
        esac
    done
    # A test's name has no space, so each word of the list is one name.
    # shellcheck disable=SC2086
    set -- --exact "$@" $tests
fi

# Each test makes its stores in TMPDIR, and SQLite and coven sync what they
# write there, so on a disk each commit waits for the disk. No test cuts the
# power, so on Linux the folders are in memory. A test that needs a disk reads
# TEST_TMPDIR. The memory outlasts the run, so the script removes the folder
# when the run ends or is stopped.
if [ "$(uname)" = Linux ]; then
    TMPDIR=$(mktemp -d /dev/shm/rust-test.XXXXXX)
    export TMPDIR
    trap 'rm -rf "$TMPDIR"' EXIT
fi

"$program" "$@" &
run=$!
trap 'kill "$run"; wait "$run"' TERM
wait "$run"
