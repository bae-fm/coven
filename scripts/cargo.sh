#!/bin/sh
# Runs cargo with these arguments, for its updates and reads (update, tree,
# metadata). Bazel builds, tests and checks coven (`builds-next bazel`), so this
# refuses cargo's build commands, except where CI is set: a run by hand of the
# unused-pub report (tools/typed-lints/clippy.sh) sets it.

case "${1-}" in
    build | test | check | clippy | doc | run | bench | nextest)
        if [ -z "${CI-}" ]; then
            echo "scripts/cargo.sh: Bazel builds coven: run \`builds-next bazel build|test|run\` (CLAUDE.md), not cargo $1" >&2
            exit 2
        fi
        ;;
esac
exec cargo "$@"
