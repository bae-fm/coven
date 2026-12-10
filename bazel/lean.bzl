"""The Lean proofs as Bazel actions.

The toolchain is the Lean release that every package's lean-toolchain file
names, pinned by checksum (lean_toolchain). Each Lake package builds in one
action (lake_package): its files and its required packages' files and build
folders are the inputs, its build folder and executables the outputs. A
Lean differential runs a crate's ignored Rust tests against one of those
executables (lean_differential_test).
"""

load("@rules_shell//shell:sh_test.bzl", "sh_test")

# --- the toolchain -----------------------------------------------------------------

_TOOLCHAIN_BUILD = """
package(default_visibility = ["//visibility:public"])

# Everything lake and lean read: the binaries, the core library's .olean
# files and the static libraries and linker an executable links with. src/ is
# the core library's Lean source, which no build reads.
filegroup(
    name = "toolchain",
    srcs = glob(["**"], exclude = ["src/**", "BUILD.bazel", "WORKSPACE"]),
)

exports_files(["bin/lake", "bin/lean"])
"""

def _lean_release_impl(rctx):
    rctx.download_and_extract(
        url = "https://github.com/leanprover/lean4/releases/download/v{v}/lean-{v}-darwin_aarch64.tar.zst".format(v = rctx.attr.version),
        sha256 = rctx.attr.sha256,
        stripPrefix = "lean-{}-darwin_aarch64".format(rctx.attr.version),
    )
    rctx.file("BUILD.bazel", _TOOLCHAIN_BUILD)

_lean_release = repository_rule(
    implementation = _lean_release_impl,
    attrs = {
        "sha256": attr.string(mandatory = True),
        "version": attr.string(mandatory = True),
    },
)

_PREFIX = "leanprover/lean4:v"

def _lean_impl(module_ctx):
    versions = {}
    sha256s = {}
    for module in module_ctx.modules:
        for tag in module.tags.toolchain:
            sha256s.update(tag.sha256s)
            for file in tag.lean_toolchain_files:
                line = module_ctx.read(file).strip()
                if not line.startswith(_PREFIX):
                    fail("%s names %s, not a release of %s" % (file, line, _PREFIX))
                versions.setdefault(line[len(_PREFIX):], []).append(str(file))
    if len(versions) != 1:
        fail("the lean-toolchain files name different Lean releases: %s" % versions)
    version = versions.keys()[0]
    if version not in sha256s:
        fail("MODULE.bazel pins no checksum of Lean %s, which the lean-toolchain files name" % version)
    _lean_release(name = "lean_toolchain", version = version, sha256 = sha256s[version])
    return module_ctx.extension_metadata(reproducible = True)

lean = module_extension(
    implementation = _lean_impl,
    tag_classes = {
        "toolchain": tag_class(attrs = {
            # Every package's lean-toolchain file.
            "lean_toolchain_files": attr.label_list(allow_files = True),
            # The release's darwin_aarch64 tarball's checksum, by version.
            "sha256s": attr.string_dict(),
        }),
    },
)

# --- a package's build ---------------------------------------------------------------

LakePackageInfo = provider(
    doc = "A Lake package's files and build folder, with those of the packages it requires.",
    fields = {
        # depset of structs (path, srcs, build): each package of the closure.
        "packages": "depset",
    },
)

_SCRIPT = """#!/bin/bash
# Builds one Lake package in a folder of its own, from copies of its files and
# of its required packages' files and build folders, so Lake finds them where
# their lakefiles' relative paths put them.
set -euo pipefail
exec_root=$PWD
work=$(mktemp -d "${{TMPDIR:-/tmp}}/lake.XXXXXX")
trap 'rm -rf "$work"' EXIT
export HOME="$work/home"
mkdir -p "$HOME"
export PATH="$exec_root/{bin}:/usr/bin:/bin"
# Each required package's files and build folder: <path> <build folder> <files...> --
while [ $# -gt 0 ] && [ "$1" != "--self" ]; do
    path=$1 build=$2
    shift 2
    mkdir -p "$work/$path/.lake"
    while [ "$1" != -- ]; do
        mkdir -p "$work/$(dirname "$1")"
        cp -p "$exec_root/$1" "$work/$1"
        shift
    done
    shift
    cp -Rp "$exec_root/$build" "$work/$path/.lake/build"
    chmod -R u+w "$work/$path/.lake"
done
shift
path=$1 out=$2 log=$3 lib=$4
shift 4
while [ "$1" != -- ]; do
    mkdir -p "$work/$(dirname "$1")"
    cp -p "$exec_root/$1" "$work/$1"
    shift
done
shift
cd "$work/$path"
lake build 2>&1 | tee "$exec_root/$log"
# Every module is imported by the package's root, so none can drop out of the
# build; no `sorry`, and no axiom beyond Lean's own (scripts/check.sh's
# lean_proof).
for module in "$lib"/*.lean; do
    module=$(basename "$module" .lean)
    if [ "$module" != Axioms ] && ! grep -qxF "import $lib.$module" "$lib.lean"; then
        echo "$path/$lib.lean does not import $lib.$module" >&2
        exit 1
    fi
done
if grep -E 'declaration uses .sorry.' "$exec_root/$log" >&2; then
    echo "$path has an unfinished step" >&2
    exit 1
fi
if grep -rnE '^[[:space:]]*axiom[[:space:]]' "$lib" "$lib.lean"; then
    echo "$path declares an axiom of its own" >&2
    exit 1
fi
axioms=$(lake env lean "$lib/Axioms.lean" 2>&1) || {{
    printf '%s\\n' "$axioms" >&2
    echo "$path/$lib/Axioms.lean failed" >&2
    exit 1
}}
foreign=$(printf '%s' "$axioms" | tr '\\n' ' ' | grep -oE '\\[[^]]*\\]' | tr -d '[]' | tr ',' '\\n' |
    sed 's/^[[:space:]]*//; s/[[:space:]]*$//' | grep -v '^$' | grep -vxE 'propext|Classical\\.choice|Quot\\.sound' || true)
if [ -n "$foreign" ]; then
    printf '%s\\n' "$axioms" >&2
    echo "$path depends on axioms beyond Lean's own: $foreign" >&2
    exit 1
fi
cp -Rp .lake/build/. "$exec_root/$out"
for exe in "$@"; do
    cp -p ".lake/build/bin/$exe" "$exec_root/$(dirname "$out")/$exe"
done
"""

def _lake_package_impl(ctx):
    path = ctx.label.package
    build = ctx.actions.declare_directory(ctx.label.name + ".lake")
    log = ctx.actions.declare_file(ctx.label.name + ".log")
    exes = [ctx.actions.declare_file(exe) for exe in ctx.attr.exes]
    required = depset(transitive = [dep[LakePackageInfo].packages for dep in ctx.attr.deps])
    script = ctx.actions.declare_file(ctx.label.name + ".sh")
    lake = ctx.file._lake
    ctx.actions.write(script, _SCRIPT.format(bin = lake.dirname), is_executable = True)
    args = ctx.actions.args()
    inputs = []
    for package in required.to_list():
        args.add(package.path)
        args.add(package.build.path)
        args.add_all(package.srcs)
        args.add("--")
        inputs.append(package.build)
        inputs.extend(package.srcs)
    args.add("--self")
    args.add(path)
    args.add(build.path)
    args.add(log.path)
    args.add(ctx.attr.lib)
    args.add_all(ctx.files.srcs)
    args.add("--")
    args.add_all(ctx.attr.exes)
    ctx.actions.run(
        executable = script,
        arguments = [args],
        inputs = depset(inputs + ctx.files.srcs, transitive = [ctx.attr._toolchain[DefaultInfo].files]),
        outputs = [build, log] + exes,
        mnemonic = "LakeBuild",
        progress_message = "lake build %s" % path,
    )
    this = struct(path = path, srcs = ctx.files.srcs, build = build)
    return [
        DefaultInfo(files = depset([build, log] + exes)),
        OutputGroupInfo(**{exe: depset([f]) for exe, f in zip(ctx.attr.exes, exes)}),
        LakePackageInfo(packages = depset([this], transitive = [required])),
    ]

_lake_package = rule(
    implementation = _lake_package_impl,
    doc = "One Lake package's `lake build`, and scripts/check.sh's checks of its proofs.",
    attrs = {
        "deps": attr.label_list(providers = [LakePackageInfo], doc = "The packages its lakefile requires."),
        "exes": attr.string_list(doc = "The lean_exe targets whose executables are outputs."),
        "lib": attr.string(mandatory = True, doc = "The proof library, whose root imports every module."),
        "srcs": attr.label_list(allow_files = True, mandatory = True),
        "_lake": attr.label(default = "@lean_toolchain//:bin/lake", allow_single_file = True),
        "_toolchain": attr.label(default = "@lean_toolchain//:toolchain"),
    },
)

def lake_package(name, exes = [], visibility = None, **kwargs):
    """A Lake package's build, and a target named after each executable it
    builds. Lake builds modules side by side: NativeLink holds the action to
    3 cores (/Volumes/Builds/nativelink/CLIENT.md, "Ask cpu_count")."""
    _lake_package(name = name, exes = exes, visibility = visibility, exec_properties = {"cpu_count": "3"}, **kwargs)
    for exe in exes:
        native.filegroup(name = exe, srcs = [":" + name], output_group = exe, visibility = visibility)

def lean_differential_test(name, tests, runner, variable, cases, package, size = "large", **kwargs):
    """Runs the named ignored tests of a crate's Rust test binary `tests`
    against a Lean executable `runner`, whose path the tests read from
    `variable`. package is the crate's folder, the tests' CARGO_MANIFEST_DIR.
    The exhaustive differentials run for minutes, so the default size is
    large, and they ask NativeLink for 4 cores: the worker runs that many
    test threads (RUST_TEST_THREADS)."""
    sh_test(
        name = name,
        srcs = ["//bazel:run_ignored_tests.sh"],
        args = ["$(rootpath %s)" % tests] + cases,
        data = [tests, runner],
        env = {
            variable: "$(rootpath %s)" % runner,
            "CARGO_MANIFEST_DIR": package,
        },
        exec_properties = {"cpu_count": "4"},
        size = size,
        **kwargs
    )
