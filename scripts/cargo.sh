#!/bin/sh
# Runs cargo with these arguments, for its updates and reads (update, tree,
# metadata). Bazel builds, tests and checks coven (`builds bazel`), so this
# refuses cargo's build commands, except in CI (CI set), which still builds
# with cargo (scripts/check.sh).

case "${1-}" in
    build | test | check | clippy | doc | run | bench | nextest)
        if [ -z "${CI-}" ]; then
            echo "scripts/cargo.sh: Bazel builds coven: run \`builds bazel build|test|run\` (CLAUDE.md), not cargo $1" >&2
            exit 2
        fi
        ;;
esac
exec cargo "$@"
