#!/bin/bash
# Every check of Appendix F.6, in order. CI runs the code checks on every platform
# and the proofs once, on Linux: a proof checks the same everywhere. It builds
# with cargo, which scripts/cargo.sh runs only where CI is set: elsewhere Bazel
# builds and checks coven (CLAUDE.md).
#
#   scripts/check.sh                  everything
#   scripts/check.sh code             the code checks only
#   scripts/check.sh android          clippy for Android, which CI runs on Linux:
#                                     it needs an Android NDK (ANDROID_NDK_HOME,
#                                     ANDROID_NDK_LATEST_HOME, or the newest under
#                                     ANDROID_HOME's or ~/Library/Android/sdk's ndk)
#   scripts/check.sh proofs           the Lean proofs and their differential tests
#   scripts/check.sh changed [base]   the same checks, limited to what differs from
#                                     base (default origin/main): changed crates and
#                                     the crates that depend on them, changed proof
#                                     packages and the packages that require them,
#                                     and every differential whose Lean package or
#                                     Rust crate is in either set. CI runs
#                                     everything on every push.
set -euo pipefail

base=
case "${1-all}:$#" in
    all:0 | code:1 | android:1 | proofs:1) part=${1-all} ;;
    changed:1 | changed:2)
        part=changed
        base=${2-origin/main}
        ;;
    *)
        echo "usage: scripts/check.sh [code | android | proofs | changed [base]]" >&2
        exit 2
        ;;
esac

cd "$(dirname "$0")/.."

# nextest gives each test a fresh process, whose glibc malloc starts with its
# smallest trim threshold: a test allocating and freeing large buffers then
# returns pages to the kernel on nearly every free and faults them back in.
# coven-format's mutation tests spent most of their time there (45 of 107
# seconds in a Linux container, over 400 on a CI runner). Never trimming keeps
# that memory in the process; no test measures the process's resident size.
# Other platforms' allocators ignore this.
export GLIBC_TUNABLES=glibc.malloc.trim_threshold=1073741824:glibc.malloc.mmap_threshold=33554432

step() { echo ""; echo "── $1"; }

# The workspace crates and proof packages this run checks. A full run checks
# all of them; `changed` selects from the files that differ from its base.
crates=()
proof_packages=()
# Every proof package: those under spec/proofs/, and a crate's own under
# crates/<crate>/proofs/, which takes the crate's name.
all_proof_packages=(storage merge queue io sequence sqlive)
# A proof package's directory.
proof_dir() {
    if [ -d "spec/proofs/$1" ]; then
        echo "spec/proofs/$1"
    else
        echo "crates/$1/proofs"
    fi
}
select_all() {
    crates=(all)
    proof_packages=("${all_proof_packages[@]}")
}
select_changed() {
    local files
    files=$({ git diff --name-only "$base"; git ls-files --others --exclude-standard; } | sort -u)
    step "changed since $base: $(printf '%s\n' "$files" | grep -c . || true) files"
    # Crates: those owning a changed file, then every member that depends on one.
    # A change to the workspace manifest, lockfile or toolchain selects them all.
    local selected
    selected=$(cargo metadata --format-version 1 --no-deps | FILES="$files" python3 -c '
import json, os, sys
meta = json.load(sys.stdin)
root = meta["workspace_root"] + "/"
files = [f for f in os.environ["FILES"].splitlines() if f]
members = {}
for package in meta["packages"]:
    directory = os.path.dirname(package["manifest_path"])[len(root):] + "/"
    members[package["name"]] = (directory, {d["name"] for d in package["dependencies"] if d.get("path")})
if any(f in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml") or f.startswith(".cargo/") for f in files):
    print("\n".join(sorted(members)))
    sys.exit()
chosen = {name for name, (directory, _) in members.items() if any(f.startswith(directory) for f in files)}
while True:
    more = {name for name, (_, deps) in members.items() if deps & chosen} - chosen
    if not more:
        break
    chosen |= more
print("\n".join(sorted(chosen)))
')
    crates=()
    local crate
    for crate in $selected; do
        crates+=("$crate")
    done
    # Proof packages: those holding a changed file, then every package that
    # requires one through a lakefile path dependency.
    local package required changed=1
    proof_packages=()
    for package in "${all_proof_packages[@]}"; do
        if printf '%s\n' "$files" | grep -q "^$(proof_dir "$package")/"; then
            proof_packages+=("$package")
        fi
    done
    while [ "$changed" = 1 ]; do
        changed=0
        for package in "${all_proof_packages[@]}"; do
            proof_selected "$package" && continue
            for required in $(grep -A2 '\[\[require\]\]' "$(proof_dir "$package")/lakefile.toml" | sed -n 's/.*path = "\.\.\/\(.*\)"/\1/p'); do
                if proof_selected "$required"; then
                    proof_packages+=("$package")
                    changed=1
                    break
                fi
            done
        done
    done
    echo "crates: ${crates[*]:-none}"
    echo "proof packages: ${proof_packages[*]:-none}"
}
crate_selected() {
    local crate
    for crate in ${crates[@]+"${crates[@]}"}; do
        [ "$crate" = all ] || [ "$crate" = "$1" ] && return 0
    done
    return 1
}
proof_selected() {
    local package
    for package in ${proof_packages[@]+"${proof_packages[@]}"}; do
        [ "$package" = "$1" ] && return 0
    done
    return 1
}
# Cargo's package arguments for the selected crates.
cargo_packages() {
    if [ "${crates[0]-}" = all ]; then
        echo --workspace
    else
        printf -- '-p %s ' "${crates[@]}"
    fi
}

code_checks() {
    step "the spec and the crates' SPEC.md files against spec/WRITING.md"
    "$(command -v python3 || command -v python)" scripts/check-spec.py

    step "the check scripts' own tests"
    "$(command -v python3 || command -v python)" scripts/check_spec_tests.py
    "$(command -v python3 || command -v python)" scripts/perf_tests.py

    # Build the structural checker before the crates whose graph it validates (Appendix F.6).
    # It reads the whole workspace and runs in seconds, so every run includes it.
    step "owner-construction-check: Appendix F.1 dependencies, F.2 and F.3 capabilities and owners, F.5 conventions"
    scripts/cargo.sh run --quiet -p owner-construction-check -- .

    step "cargo deny check advisories bans licenses: the crates Appendix F.1 refuses and the licenses coven accepts"
    cargo deny check advisories bans licenses

    step "cargo fmt --check"
    cargo fmt --all --check

    # A workspace of its own, which builds against the toolchain's compiler
    # crates and clippy's source; prepare-build.sh fetches both. Its tests
    # build in release, as tools/typed-lints/clippy.sh builds the driver.
    step "the typed lints (tools/typed-lints): clippy and their tests"
    tools/typed-lints/prepare-build.sh
    tools/typed-lints/cargo.sh clippy --all-targets -- -D warnings
    tools/typed-lints/cargo.sh test --release -p typed-lints-driver

    if [ ${#crates[@]} = 0 ]; then
        return
    fi
    local packages
    packages=$(cargo_packages)

    # A run over every crate also lists the `pub` items no crate of the
    # workspace uses (clippy.sh --unused-pub): only a compile of every crate
    # sees every use. The list fails nothing.
    local unused_pub=
    if [ "$packages" = --workspace ]; then
        unused_pub=--unused-pub
    fi
    step "cargo clippy, with the typed lints, --all-targets --all-features ($packages) $unused_pub"
    # shellcheck disable=SC2086
    tools/typed-lints/clippy.sh $packages --all-targets --all-features $unused_pub -- -D warnings

    step "cargo doc (broken links denied)"
    # shellcheck disable=SC2086
    RUSTDOCFLAGS="-D rustdoc::broken_intra_doc_links -D warnings" \
        scripts/cargo.sh doc $packages --no-deps --all-features

    # Default targets — every library and binary, no tests — with production
    # features only, so an item only test code or a test-only feature uses shows
    # up as dead. (`--lib` alone would skip the binaries, and fails outright while
    # the workspace holds no library.)
    step "every crate built without test code"
    # shellcheck disable=SC2086
    scripts/cargo.sh check $packages

    # nextest runs every test binary's tests side by side, each in its own
    # process; its set is cargo test's, less the doctests run after it.
    step "cargo nextest run --all-features"
    # shellcheck disable=SC2086
    scripts/cargo.sh nextest run $packages --all-features --no-fail-fast

    step "cargo test --doc --all-features"
    # shellcheck disable=SC2086
    scripts/cargo.sh test $packages --all-features --doc

    # A crate's features only ever add code, so the pass above already runs
    # everything its build without them would, except what that build alone
    # compiles. Those crates are tested again without their features: beside
    # the others when no member turns those features on, so only they rebuild;
    # otherwise on their own, since a dependent's feature list would turn them
    # back on.
    local passes crate tests built together=() filters=()
    passes=$(feature_off_tests)
    while read -r crate tests built; do
        [ -n "$crate" ] && crate_selected "$crate" || continue
        if [ "$built" = together ]; then
            together+=("$crate")
            if [ "$tests" = all ]; then
                filters+=("package($crate)")
            fi
            continue
        fi
        if [ "$tests" = all ]; then
            step "cargo nextest run -p $crate --no-default-features"
            scripts/cargo.sh nextest run -p "$crate" --no-default-features --no-fail-fast
        fi
        step "cargo test -p $crate --no-default-features --doc"
        scripts/cargo.sh test -p "$crate" --no-default-features --doc
    done <<< "$passes"
    if [ ${#together[@]} != 0 ]; then
        if [ ${#filters[@]} != 0 ]; then
            local filter
            filter=$(printf ' | %s' "${filters[@]}")
            step "cargo nextest run --no-default-features (${filter:3})"
            # shellcheck disable=SC2086
            scripts/cargo.sh nextest run $packages --no-default-features --no-fail-fast -E "${filter:3}"
        fi
        step "cargo test --doc --no-default-features (for ${together[*]})"
        # shellcheck disable=SC2086
        scripts/cargo.sh test $packages --no-default-features --doc
    fi
}

# Clippy for Android, on every crate and test, with warnings denied: Android
# compiles code no host does (its keychain, its network watch), and its tests
# must build though they run nowhere. The C the crates build is compiled with
# the NDK's clang for API 26, the oldest Android coven supports.
android_checks() {
    local ndk=${ANDROID_NDK_HOME:-${ANDROID_NDK_LATEST_HOME:-}}
    if [ -z "$ndk" ]; then
        local sdk=${ANDROID_HOME:-$HOME/Library/Android/sdk}
        ndk=$(find "$sdk/ndk" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | sort -V | tail -1)
    fi
    local bin
    bin=$(find "$ndk/toolchains/llvm/prebuilt" -mindepth 2 -maxdepth 2 -name bin -type d 2>/dev/null | head -1)
    if [ -z "$bin" ]; then
        echo "no Android NDK found: set ANDROID_NDK_HOME" >&2
        exit 1
    fi
    step "cargo clippy, with the typed lints, --target aarch64-linux-android --all-targets --all-features (NDK $(basename "$ndk"))"
    tools/typed-lints/prepare-build.sh
    CC_aarch64_linux_android="$bin/aarch64-linux-android26-clang" \
        AR_aarch64_linux_android="$bin/llvm-ar" \
        tools/typed-lints/clippy.sh --workspace --target aarch64-linux-android --all-targets \
        --all-features -- -D warnings
    # The build without features, as an app with nothing of Google's builds
    # coven: the keychain without Block Store.
    step "cargo clippy, with the typed lints, --target aarch64-linux-android, without features"
    CC_aarch64_linux_android="$bin/aarch64-linux-android26-clang" \
        AR_aarch64_linux_android="$bin/llvm-ar" \
        tools/typed-lints/clippy.sh --workspace --target aarch64-linux-android -- -D warnings
}

# The crates whose build without their features compiles something the build
# with them all does not, each followed by the tests that build changes, `all`,
# or `doc` when the only such code is a `cfg_attr(not(feature …), doc = …)`
# example; and then by `together` when no workspace member turns on any of its
# features, so a build of the whole workspace leaves them off, or `alone`. That
# code is a `not(…)` cfg naming a feature, a `cfg!` naming one, or a feature
# that turns on a feature of a dependency outside the workspace.
feature_off_tests() {
    cargo metadata --format-version 1 --no-deps | "$(command -v python3 || command -v python)" -c '
import json, os, re, sys
meta = json.load(sys.stdin)
members = {package["name"] for package in meta["packages"]}
for package in sorted(meta["packages"], key=lambda package: package["name"]):
    features = package["features"]
    if not features:
        continue
    code = examples = False
    for enabled in (entry for entries in features.values() for entry in entries):
        dependency = enabled.removeprefix("dep:").split("/")[0].rstrip("?")
        if dependency not in members and dependency not in features:
            code = True
    for directory, _, files in os.walk(os.path.dirname(package["manifest_path"])):
        for name in (name for name in files if name.endswith(".rs")):
            with open(os.path.join(directory, name), encoding="utf-8") as file:
                text = file.read()
            for negation in re.finditer(r"\bnot\(", text):
                depth, end = 1, negation.end()
                while depth and end < len(text):
                    depth += {"(": 1, ")": -1}.get(text[end], 0)
                    end += 1
                if "feature" not in text[negation.start():end]:
                    continue
                if re.search(r"cfg_attr\(\s*\Z", text[:negation.start()]) and re.match(r"\s*,\s*doc\s*=", text[end:]):
                    examples = True
                else:
                    code = True
            if re.search(r"cfg!\([^;]*feature", text):
                code = True
    if not (code or examples):
        continue
    forced = any(
        dependency["name"] == package["name"]
        and (dependency["features"] or (dependency["uses_default_features"] and features.get("default")))
        for dependent in meta["packages"]
        for dependency in dependent["dependencies"]
    )
    print(package["name"], "all" if code else "doc", "alone" if forced else "together")
' | tr -d '\r'
}

# A Lean proof package, by name, built from scratch in a full run and
# incrementally in a changed one: every module is imported by its root, so
# none can drop out of the build; no `sorry`, and no axiom beyond Lean's own.
lean_proof() {
    local what=$1 name=$2 lib=$3 package=$4 proof
    proof=$(proof_dir "$name")
    shift 4
    proof_selected "$name" || return 0
    step "Lean proof of $what"
    # Path dependencies are checked separately; preserve their runner binaries.
    # The build's report is shown as it runs and kept for the check below.
    local built
    if [ "$part" = changed ]; then
        built=$(cd "$proof" && lake build "$@" 2>&1 | tee /dev/stderr)
    else
        built=$(cd "$proof" && lake clean "$package" && lake build "$@" 2>&1 | tee /dev/stderr)
    fi
    local module
    for module in "$proof/$lib"/*.lean; do
        module=$(basename "$module" .lean)
        if [ "$module" != Axioms ] && ! tr -d '\r' < "$proof/$lib.lean" | grep -qxF "import $lib.$module"; then
            echo "$proof/$lib.lean does not import $lib.$module" >&2
            exit 1
        fi
    done
    # Lean warns of each declaration a `sorry` or `admit` leaves unfinished,
    # and Lake repeats the warning for a module it didn't rebuild. A search of
    # the source for the words would also find `admit` naming a constructor.
    if grep -E 'declaration uses .sorry.' <<< "$built" >&2; then
        echo "the $what proof has an unfinished step" >&2
        exit 1
    fi
    if grep -rnE '^[[:space:]]*axiom[[:space:]]' "$proof/$lib" "$proof/$lib.lean"; then
        echo "the $what proof declares an axiom of its own" >&2
        exit 1
    fi
    # `#print axioms` for each main result, as printed by $lib/Axioms.lean:
    # every axiom named must be one of Lean's own.
    local axioms foreign
    if ! axioms=$(cd "$proof" && lake env lean "$lib/Axioms.lean" 2>&1); then
        printf '%s\n' "$axioms" >&2
        echo "$proof/$lib/Axioms.lean failed" >&2
        exit 1
    fi
    axioms=$(printf '%s' "$axioms" | tr -d '\r' | tr '\n' ' ')
    foreign=$(printf '%s' "$axioms" |
        grep -oE '\[[^]]*\]' |
        tr -d '[]' |
        tr ',' '\n' |
        sed 's/^[[:space:]]*//; s/[[:space:]]*$//' |
        grep -v '^$' |
        grep -vxE 'propext|Classical\.choice|Quot\.sound' || true)
    if [ -n "$foreign" ]; then
        printf '%s\n' "$axioms" >&2
        echo "the $what proof depends on axioms beyond Lean's own: $foreign" >&2
        exit 1
    fi
}

# Builds a proof package's executable with lake and runs the rest of the
# arguments with <variable> set to its path, for the differential that reads
# it: with_runner <variable> <package> <exe> <command>...
with_runner() {
    local variable=$1 package=$2 exe=$3 path
    shift 3
    # lake query builds the executable and prints its path.
    path=$(cd "$(proof_dir "$package")" && lake query "$exe")
    (
        export "$variable=$path"
        "$@"
    )
}

# Run exactly the named ignored tests of one package: cargo flags, `--`, then
# full test paths, and `--nocapture` to show each one's output. They are built
# with the whole workspace, as the code checks build it, so a run that checks
# both, or restores CI's saved build, compiles them once. A test the package
# lacks would run nothing, so each one must be listed.
exact_ignored() {
    local package=$1 flags=() tests=() output=() filter listed test
    shift
    while [ "$1" != -- ]; do
        flags+=("$1")
        shift
    done
    shift
    for test in "$@"; do
        case $test in
            --nocapture) output=(--success-output immediate --failure-output immediate) ;;
            --*)
                echo "exact_ignored: unknown flag $test" >&2
                exit 2
                ;;
            *) tests+=("$test") ;;
        esac
    done
    filter="package($package) & ($(printf 'test(=%s) | ' "${tests[@]}"))"
    filter="${filter% | )})"
    listed=$(scripts/cargo.sh nextest list --workspace ${flags[@]+"${flags[@]}"} --run-ignored only \
        -E "$filter" --message-format oneline | tr -d '\r')
    for test in "${tests[@]}"; do
        if ! printf '%s\n' "$listed" | grep -qE " ${test//./\\.}\$"; then
            echo "the $package tests are missing $test" >&2
            exit 1
        fi
    done
    scripts/cargo.sh nextest run --workspace ${flags[@]+"${flags[@]}"} --run-ignored only -E "$filter" \
        --no-fail-fast ${output[@]+"${output[@]}"}
}

# Each differential runs when its model or the Rust crate it compares is selected.
proofs() {
    lean_proof "storage publication, files and clocks" storage CovenStorage covenStorage
    lean_proof "the merge" merge CovenMerge covenMerge
    lean_proof "queued originals and conversion" queue CovenQueue covenQueue
    # The sequence comes first: the IO package requires it, and cleaning it
    # after that package's build would build it twice.
    lean_proof "the store sequence and its JSON runner" sequence CovenSequence covenSequence \
        CovenSequence sequenceRunner SequenceTests
    lean_proof "file IO, retries and wakes" io CovenIO covenIO
    lean_proof "sqlive's narrowing and its JSON runner" sqlive SqliveNarrowing sqliveNarrowing

    if proof_selected sequence || crate_selected coven-merge; then
        step "Rust / Lean sequence causality"
        with_runner COVEN_SEQUENCE_LEAN sequence sequenceRunner exact_ignored coven-merge --all-features -- --nocapture \
            sequence::tests::differential::sequence_past_exhaustive_0_matches_lean \
            sequence::tests::differential::sequence_past_exhaustive_1_matches_lean \
            sequence::tests::differential::sequence_past_exhaustive_2_matches_lean \
            sequence::tests::differential::sequence_past_exhaustive_3_matches_lean \
            sequence::tests::differential::sequence_past_seeded_0_matches_lean \
            sequence::tests::differential::sequence_past_seeded_1_matches_lean \
            sequence::tests::differential::sequence_past_seeded_2_matches_lean \
            sequence::tests::differential::sequence_past_seeded_3_matches_lean
    fi
    if proof_selected sequence || crate_selected coven-database-owners; then
        step "Rust / Lean sequence settlement, first-slot claims and cut-off"
        with_runner COVEN_SEQUENCE_LEAN sequence sequenceRunner exact_ignored coven-database-owners --all-features -- --nocapture \
            database::claims::tests::sequence_settlement_slot_1_matches_lean \
            database::claims::tests::sequence_settlement_slot_2_matches_lean \
            database::claims::tests::sequence_settlement_slot_3_matches_lean \
            database::claims::tests::sequence_settlement_seeded_matches_lean
    fi
    if proof_selected sequence || crate_selected coven-database; then
        step "Rust / Lean sequence application of received slots"
        with_runner COVEN_SEQUENCE_LEAN sequence sequenceRunner exact_ignored coven-database --all-features -- --nocapture \
            sequence_rows_exhaustive_0_match_lean \
            sequence_rows_exhaustive_1_match_lean \
            sequence_rows_exhaustive_2_match_lean \
            sequence_rows_exhaustive_3_match_lean \
            sequence_rows_seeded_0_match_lean \
            sequence_rows_seeded_1_match_lean \
            sequence_rows_seeded_2_match_lean \
            sequence_rows_seeded_3_match_lean \
            sequence_rows_directed_match_lean
    fi
    if proof_selected sequence || crate_selected coven-sync-objects; then
        step "Rust / Lean sequence circle lifecycles and key selection"
        with_runner COVEN_SEQUENCE_LEAN sequence sequenceRunner exact_ignored coven-sync-objects --all-features -- --nocapture \
            own_removal::tests::circle_lifecycle_pairs_0_match_lean \
            own_removal::tests::circle_lifecycle_pairs_1_match_lean \
            own_removal::tests::circle_lifecycle_pairs_2_match_lean \
            own_removal::tests::circle_lifecycle_pairs_3_match_lean \
            own_removal::tests::circle_lifecycle_seeded_0_matches_lean \
            own_removal::tests::circle_lifecycle_seeded_1_matches_lean \
            own_removal::tests::circle_lifecycle_seeded_2_matches_lean \
            own_removal::tests::circle_lifecycle_seeded_3_matches_lean \
            history::tests::sequence_key_selection_0_matches_lean \
            history::tests::sequence_key_selection_1_matches_lean \
            history::tests::sequence_key_selection_2_matches_lean \
            history::tests::sequence_key_selection_3_matches_lean \
            history::tests::sequence_key_selection_4_matches_lean \
            history::tests::sequence_key_selection_5_matches_lean \
            history::tests::sequence_key_selection_6_matches_lean \
            history::tests::sequence_key_selection_7_matches_lean \
            history::tests::sequence_key_selection_8_matches_lean
    fi

    if proof_selected sequence || crate_selected coven-sync-sequence; then
        step "Rust / Lean sequence floor checks, authenticated settlement, administration, circle permissions, keys and invites"
        with_runner COVEN_SEQUENCE_LEAN sequence sequenceRunner exact_ignored coven-sync-sequence --all-features -- --nocapture \
            sequence_sync::tests::differential::sequence_floor_exhaustive_matches_lean \
            sequence_sync::tests::differential::sequence_floor_seeded_matches_lean \
            sequence_sync::sequence_read::tests::sequence_read_pass_1_write_matches_lean \
            sequence_sync::sequence_read::tests::sequence_read_pass_2_writes_matches_lean \
            sequence_sync::sequence_read::tests::sequence_read_pass_3_writes_matches_lean \
            sequence_sync::sequence_read::tests::sequence_read_pass_4_writes_matches_lean \
            sequence_sync::sequence_read::tests::sequence_end_search_matches_lean \
            sequence_sync::sequence_reload::tests::sequence_blocked_floor_matches_lean \
            sequence_sync::sequence_retention::tests::sequence_audience_coverage_matches_lean \
            sequence_sync::sequence_retention::tests::sequence_daily_retention_matches_lean \
            sequence_sync::sequence_reload::operation::tests::sequence_reload_selection_matches_lean \
            sequence_sync::sequence_reload::operation::tests::sequence_queue_reset_matches_lean \
            sequence_sync::sequence_reload::operation::tests::sequence_queue_breaking_raise_matches_lean \
            sequence_sync::sequence_reload::operation::tests::sequence_queue_newly_readable_matches_lean \
            sequence_sync::sequence_reload::operation::tests::sequence_queue_self_replacement_matches_lean \
            sequence_sync::sequence_claim::tests::differential::sequence_kept_settlement_exhaustive_matches_lean \
            sequence_sync::sequence_claim::tests::differential::sequence_kept_settlement_seeded_matches_lean \
            sequence_sync::sequence_read::tests::sequence_settle_floor_matches_lean \
            operation_steps::admin::tests::sequence_admin_pairs_0_match_lean \
            operation_steps::admin::tests::sequence_admin_pairs_1_match_lean \
            operation_steps::admin::tests::sequence_admin_pairs_2_match_lean \
            operation_steps::admin::tests::sequence_admin_pairs_3_match_lean \
            operation_steps::admin::tests::sequence_admin_pairs_4_match_lean \
            operation_steps::admin::tests::sequence_admin_pairs_5_match_lean \
            operation_steps::admin::tests::sequence_admin_pairs_6_match_lean \
            operation_steps::admin::tests::sequence_admin_pairs_7_match_lean \
            operation_steps::admin::tests::sequence_admin_directed_matches_lean \
            operation_steps::admin::tests::sequence_admin_seeded_0_matches_lean \
            operation_steps::admin::tests::sequence_admin_seeded_1_matches_lean \
            operation_steps::admin::tests::sequence_admin_seeded_2_matches_lean \
            operation_steps::admin::tests::sequence_admin_seeded_3_matches_lean \
            sequence_sync::sequence_operations::tests::sequence_authored_circle_permission_matches_lean \
            sequence_sync::sequence_keys::tests::key_custody_preparation_matches_lean \
            sequence_sync::sequence_member_keys::tests::member_replacement_binding_matches_lean \
            sequence_sync::sequence_keys::tests::sequence_rotation_matches_lean \
            sequence_sync::sequence_join::tests::join_scan_retention_matches_lean \
            sequence_sync::sequence_invites::steps::tests::invite_lifecycle_0_matches_lean \
            sequence_sync::sequence_invites::steps::tests::invite_lifecycle_1_matches_lean \
            sequence_sync::sequence_invites::steps::tests::invite_lifecycle_2_matches_lean \
            sequence_sync::sequence_invites::steps::tests::invite_lifecycle_3_matches_lean
    fi

    if proof_selected merge || crate_selected coven-merge; then
        step "Rust / Lean merge and circle-entry differentials"
        with_runner COVEN_MERGE_LEAN merge mergeRunner exact_ignored coven-merge --all-features -- \
            tests::differential::lean_differential \
            tests::differential::entry_differential_histories \
            tests::differential::entry_differential_agreement
        step "Rust / Lean data dependency"
        with_runner COVEN_RECEIVE_LEAN merge receiveRunner exact_ignored coven-merge --all-features -- \
            dependency::tests::mg_differential_data_dependency
    fi

    if proof_selected merge || crate_selected coven-database-domains || crate_selected coven-database-owners; then
        step "Rust / Lean composite references, frozen losses and owner permissions"
        with_runner COVEN_MERGE_LEAN merge mergeRunner exact_ignored coven-database-domains --all-features -- \
            judging::judge::place::tests::model::places_match_the_model
        with_runner COVEN_MERGE_LEAN merge mergeRunner exact_ignored coven-database-owners --all-features -- \
            database::builder::tests::migration_hidden::freeze_differential_histories \
            database::builder::tests::migration_hidden::freeze_differential_agreement \
            write::tests::execution_capture::lean::captured_actions_are_the_models_consequences \
            write::tests::author_judgement::local_admission_matches_the_model \
            database::sync::tests::judge_view::receipt_matches_the_model \
            database::sync::tests::judge_view::cascade_delete_old_matches_the_model \
            database::sync::tests::judge_view::classification_matches_the_model
    fi

    if proof_selected merge || crate_selected coven-database; then
        step "Rust / Lean composite references"
        with_runner COVEN_MERGE_LEAN merge mergeRunner exact_ignored coven-database --all-features -- \
            composite_reference_differential
    fi

    if proof_selected storage || crate_selected coven-database-domains || crate_selected coven-database-owners; then
        step "Rust / Lean authorship multiproofs"
        with_runner COVEN_AUTHORSHIP_LEAN storage authorshipRunner exact_ignored coven-database-domains --all-features -- \
            history::authorship::tests::multiproofs_match_the_storage_model
        with_runner COVEN_AUTHORSHIP_LEAN storage authorshipRunner exact_ignored coven-database-owners --all-features -- \
            database::snapshots::tests::authorship::retained_openings_match_the_cell_proof_model
        step "Rust / Lean hybrid timestamps"
        with_runner COVEN_CLOCK_LEAN storage clockRunner exact_ignored coven-database-owners --all-features -- \
            write::tests::write_encoding::lean_differential_clocks
    fi

    if proof_selected queue || crate_selected coven-database-owners; then
        step "Rust / Lean authored source evidence and data validity"
        with_runner COVEN_AUTHORED_LEAN queue authoredRunner exact_ignored coven-database-owners --all-features -- \
            write::tests::write_sources::authored_sources_differential
        step "Rust / Lean conversion across breaking changes and additions"
        with_runner COVEN_CONVERSION_LEAN queue conversionRunner exact_ignored coven-database-owners --all-features -- \
            database::sync::tests::migration_receive::conversion_chain_matches_lean
    fi

    if proof_selected io || crate_selected coven-sync-base; then
        step "Rust / Lean retained ranges, retry evidence, network reports, the answer to a retry, the sync state and each upload's phase"
        with_runner COVEN_IO_LEAN io ioRunner exact_ignored coven-sync-base --all-features -- \
            object_input::tests::io_differential_retained_ranges_and_refusal_eviction \
            retry_waits::tests::io_differential_waiting \
            connection_retry::tests::io_differential_network_reports \
            retry_waits::retry_answer::tests::io_differential_retry_answer \
            sync_status::tests::io_differential_sync_state \
            sync_status::tests::io_differential_upload_phase
    fi

    if proof_selected io || crate_selected coven-sync-files; then
        step "Rust / Lean downloads, what a read settles and kept pins"
        with_runner COVEN_IO_LEAN io ioRunner exact_ignored coven-sync-files --all-features -- \
            files::tests::cache::retries::io_differential_download \
            files::tests::cache::retries::io_differential_read_settles \
            files::tests::keep::io_differential_keep
    fi

    if proof_selected io || crate_selected coven-sync-sequence; then
        step "Rust / Lean waiting evidence and removed-device file listings"
        with_runner COVEN_IO_LEAN io ioRunner exact_ignored coven-sync-sequence --all-features -- \
            sequence_sync::sequence_retry::tests::io_differential_waiting_evidence \
            sequence_sync::sequence_files::tests::io_differential_file_scan
    fi

    if proof_selected io || crate_selected coven-database-owners; then
        step "Rust / Lean write-queue wakes"
        with_runner COVEN_IO_LEAN io ioRunner exact_ignored coven-database-owners --all-features -- \
            database::changes::tests::io_differential_wakes
    fi

    if proof_selected storage || crate_selected coven-sync-files; then
        step "Rust / Lean file attachment, upload completion and status"
        with_runner COVEN_FILES_LEAN storage filesRunner exact_ignored coven-sync-files --all-features -- \
            files::tests::uploads::differential::st_differential_files \
            files::tests::status::st_differential_file_status
        step "Rust / Lean upload sessions"
        with_runner COVEN_UPLOAD_SESSION_LEAN storage uploadSessionRunner exact_ignored coven-sync-files --all-features -- \
            files::tests::abandoned_tests::sessions::upload_sessions_match_the_storage_model
    fi

    if proof_selected storage || crate_selected coven-storage; then
        step "Rust / Lean conditional floor pointer replacement"
        with_runner COVEN_FLOOR_UPLOAD_LEAN storage floorUploadRunner exact_ignored coven-storage --all-features -- \
            connection::test_utils::memory_upload::tests::conditional_floor_upload_matches_lean
        step "Rust / Lean floor pointer and bodies"
        with_runner COVEN_FLOOR_POINTER_LEAN storage floorPointerRunner exact_ignored coven-storage --all-features -- \
            connection::test_utils::memory_upload::tests::floor_pointer_matches_lean
        step "Rust / Lean provider create-once tests"
        with_runner COVEN_CREATE_LEAN storage createRunner exact_ignored coven-storage --all-features -- \
            providers::s3::tests::location_marker_tests::location_claims_match_lean \
            providers::dropbox::tests::location_tests::location_claims_match_lean \
            providers::onedrive::tests::location_tests::location_claims_match_lean \
            providers::s3::tests::gcs::lean_differential_s3_create \
            providers::onedrive::tests::upload_tests::lean_differential_onedrive_create \
            providers::onedrive::tests::upload_tests::lean_differential_onedrive_records_before_initiation
    fi
    if proof_selected sqlive || crate_selected sqlive; then
        step "Rust / Lean / SQLite live query narrowing"
        with_runner SQLIVE_NARROWING_LEAN sqlive narrowingRunner exact_ignored sqlive --all-features -- --nocapture \
            connection::live_judging::tests::narrowing_model::term_matches_lean \
            connection::live_judging::tests::narrowing_model::unique_order_matches_lean \
            connection::live_judging::tests::narrowing_model::edge_matches_lean \
            connection::live_judging::tests::narrowing_model::row_edge_matches_lean \
            connection::live_judging::tests::narrowing_model::row_member_matches_lean \
            connection::live_judging::tests::narrowing_model::nonstrict_edge_matches_lean \
            connection::live_judging::tests::narrowing_model::is_edge_matches_lean \
            connection::live_judging::tests::narrowing_model::or_matches_lean \
            connection::live_judging::tests::narrowing_model::one_of_matches_lean \
            connection::live_judging::tests::narrowing_model::subquery_edge_matches_lean \
            connection::live_judging::tests::narrowing_model::subquery_window_matches_lean \
            connection::live_judging::tests::narrowing_model::row_subquery_edge_matches_lean \
            connection::live_judging::tests::narrowing_model::push_down_matches_lean \
            connection::live_judging::tests::narrowing_model::group_key_matches_lean \
            connection::live_judging::tests::narrowing_model::view_matches_lean \
            connection::live_judging::tests::narrowing_model::nested_derived_matches_lean \
            connection::live_judging::tests::narrowing_model::cte_names_match_lean \
            connection::live_judging::tests::narrowing_model::limit_matches_lean \
            connection::live_judging::tests::narrowing_model::using_matches_lean \
            connection::live_judging::tests::narrowing_model::parenthesized_matches_lean \
            connection::live_judging::tests::narrowing_model::whole_matches_lean \
            connection::live_judging::tests::narrowing_model::aggregate_matches_lean \
            connection::live_judging::tests::narrowing_model::window_matches_lean \
            connection::live_judging::tests::narrowing_model::distinct_matches_lean \
            connection::live_judging::tests::narrowing_model::carry_matches_lean \
            connection::live_judging::tests::narrowing_model::mixed_shapes_match_lean \
            connection::live_judging::tests::narrowing_model::net_change_matches_lean
    fi
}

if [ "$part" = changed ]; then
    select_changed
else
    select_all
fi
if [ "$part" != proofs ] && [ "$part" != android ]; then
    code_checks
fi
if [ "$part" = all ] || [ "$part" = android ]; then
    android_checks
fi
if [ "$part" != code ] && [ "$part" != android ]; then
    proofs
fi

echo ""
echo "all checks passed"
