"""The Lean proofs as Bazel actions.

Each module compiles in one action, whose inputs are its source file and the
.olean files of the modules it imports, directly or through others, so an edit
compiles again only the modules whose inputs it changes. The imports come from
@lean_graph (bazel/lean_extension.bzl). An executable compiles the C of the
modules it imports and links them. A package's checks of its proofs, for
`sorry` and for axioms, are actions of their own over the compiles' output. A
Lean differential runs a crate's ignored Rust tests against one of the
executables (lean_differential_test).
"""

load("@lean_graph//:graph.bzl", "GRAPH", "LAYERS")
load("@rules_shell//shell:sh_test.bzl", "sh_test")

# The Lean release is for Linux on x86-64 (bazel/lean_extension.bzl), so its
# steps run on such a worker whichever platform the build is for.
_LINUX = ["@platforms//os:linux", "@platforms//cpu:x86_64"]

# --- a module --------------------------------------------------------------------------

LeanModuleInfo = provider(
    doc = "A module's compiled files, with those of every module it imports.",
    fields = {
        "oleans": "depset of .olean files",
        "roots": "depset of the folders LEAN_PATH names to find them",
        "toolchain": "depset of the toolchain's files this module's compile reads",
        "objects": "depset of object files",
        "log": "what lean printed while compiling this module alone",
        "src": "this module's source file",
    },
)

def _lean_module_impl(ctx):
    path = ctx.label.name.replace(".", "/")
    olean = ctx.actions.declare_file("lean/" + path + ".olean")
    log = ctx.actions.declare_file("lean/" + path + ".log")
    c = ctx.actions.declare_file("lean/" + path + ".c")
    object = ctx.actions.declare_file("lean/" + path + ".o")
    root = olean.path[:-len("/" + path + ".olean")]
    oleans = depset(transitive = [dep[LeanModuleInfo].oleans for dep in ctx.attr.deps])
    roots = depset([root], transitive = [dep[LeanModuleInfo].roots for dep in ctx.attr.deps])
    toolchain = depset(transitive = [ctx.attr._compile[DefaultInfo].files] +
                                    [layer[DefaultInfo].files for layer in ctx.attr._layers[:ctx.attr.layer + 1]] +
                                    [dep[LeanModuleInfo].toolchain for dep in ctx.attr.deps])

    # One thread: the action asks for one core.
    args = ctx.actions.args()
    args.add(log)
    args.add(ctx.file._lean)
    args.add("-j1")
    args.add_all(ctx.attr.lean_options)
    args.add("-R", ctx.label.package)
    args.add("-o", olean)
    args.add("-c", c)
    args.add(ctx.file.src)
    ctx.actions.run_shell(
        command = """log=$1; shift; "$@" > "$log" 2>&1 || { cat "$log" >&2; exit 1; }""",
        arguments = [args],
        env = {"LEAN_PATH": ":".join(roots.to_list())},
        inputs = depset([ctx.file.src], transitive = [oleans, toolchain]),
        outputs = [olean, c, log],
        mnemonic = "LeanCompile",
        progress_message = "lean %s" % ctx.file.src.short_path,
    )

    # Only an executable's link asks for the object file, so a module no
    # executable imports never compiles its C.
    compile = ctx.actions.args()
    compile.add("-c")
    compile.add("-o", object)
    compile.add(c)
    compile.add_all(["-O3", "-DNDEBUG"])
    ctx.actions.run(
        executable = ctx.file._leanc,
        arguments = [compile],
        inputs = depset([c], transitive = [ctx.attr._compile_c[DefaultInfo].files]),
        outputs = [object],
        mnemonic = "LeanCCompile",
        progress_message = "leanc %s" % ctx.file.src.short_path,
    )
    return [
        DefaultInfo(files = depset([olean, log])),
        LeanModuleInfo(
            oleans = depset([olean], transitive = [oleans]),
            roots = roots,
            toolchain = toolchain,
            objects = depset([object], transitive = [dep[LeanModuleInfo].objects for dep in ctx.attr.deps]),
            log = log,
            src = ctx.file.src,
        ),
    ]

_lean_module = rule(
    implementation = _lean_module_impl,
    exec_compatible_with = _LINUX,
    doc = "One Lean module's compile; the target's name is the module's.",
    attrs = {
        "deps": attr.label_list(providers = [LeanModuleInfo], doc = "The modules it imports."),
        "layer": attr.int(doc = "The highest layer of the core library it imports, as @lean_graph counts them."),
        "lean_options": attr.string_list(),
        "src": attr.label(allow_single_file = True, mandatory = True),
        "_lean": attr.label(default = "@lean_toolchain//:bin/lean", allow_single_file = True),
        "_leanc": attr.label(default = "@lean_toolchain//:bin/leanc", allow_single_file = True),
        "_compile": attr.label(default = "@lean_toolchain//:compile"),
        "_compile_c": attr.label(default = "@lean_toolchain//:compile_c"),
        "_layers": attr.label_list(default = [
            "@lean_toolchain//:modules_Init",
            "@lean_toolchain//:modules_Std",
            "@lean_toolchain//:modules_Lean",
            "@lean_toolchain//:modules_rest",
        ]),
    },
)

# --- an executable ---------------------------------------------------------------------

def _lean_exe_impl(ctx):
    exe = ctx.actions.declare_file(ctx.label.name)
    objects = ctx.attr.root[LeanModuleInfo].objects
    output = ctx.actions.args()
    output.add("-o", exe)
    args = ctx.actions.args()
    args.add_all(objects)
    args.use_param_file("@%s", use_always = True)
    args.set_param_file_format("multiline")
    ctx.actions.run(
        executable = ctx.file._leanc,
        arguments = [output, args],
        inputs = depset(transitive = [objects, ctx.attr._link[DefaultInfo].files]),
        outputs = [exe],
        mnemonic = "LeanLink",
        progress_message = "leanc -o %s" % exe.short_path,
    )
    return [DefaultInfo(files = depset([exe]), executable = exe)]

_lean_exe = rule(
    implementation = _lean_exe_impl,
    exec_compatible_with = _LINUX,
    executable = True,
    attrs = {
        "root": attr.label(providers = [LeanModuleInfo], mandatory = True, doc = "The module with its main."),
        "_leanc": attr.label(default = "@lean_toolchain//:bin/leanc", allow_single_file = True),
        "_link": attr.label(default = "@lean_toolchain//:link"),
    },
)

# --- the checks of a package's proofs ----------------------------------------------------

_SORRY_CHECK = """
out=$1
shift
# Lean warns of each declaration a `sorry` or `admit` leaves unfinished.
if grep -HE 'declaration uses .sorry.' "$@" >&2; then
    echo "the proof has an unfinished step" >&2
    exit 1
fi
touch "$out"
"""

_AXIOM_CHECK = """
out=$1 printed=$2 missing=$3
shift 3
# $lib.lean imports every module in $lib/, so Axioms.lean can name any result.
if [ -n "$missing" ]; then
    echo "the proof's root does not import: $missing" >&2
    exit 1
fi
if grep -nHE '^[[:space:]]*axiom[[:space:]]' "$@" >&2; then
    echo "the proof declares an axiom of its own" >&2
    exit 1
fi
# `#print axioms` for each main result, as compiling Axioms.lean printed them:
# every axiom named must be one of Lean's own.
foreign=$(tr '\\n' ' ' < "$printed" | grep -oE '\\[[^]]*\\]' | tr -d '[]' | tr ',' '\\n' |
    sed 's/^[[:space:]]*//; s/[[:space:]]*$//' | grep -v '^$' | grep -vxE 'propext|Classical\\.choice|Quot\\.sound' || true)
if [ -n "$foreign" ]; then
    cat "$printed" >&2
    echo "the proof depends on axioms beyond Lean's own: $foreign" >&2
    exit 1
fi
touch "$out"
"""

def _lean_checks_impl(ctx):
    modules = [module[LeanModuleInfo] for module in ctx.attr.modules]
    logs = [module.log for module in modules]
    sources = [module.src for module in modules]
    sorry = ctx.actions.declare_file(ctx.label.name + ".sorry")
    args = ctx.actions.args()
    args.add(sorry)
    args.add_all(logs)
    ctx.actions.run_shell(
        command = _SORRY_CHECK,
        arguments = [args],
        inputs = logs,
        outputs = [sorry],
        mnemonic = "LeanSorryCheck",
        progress_message = "checking %s for sorry" % ctx.label.package,
    )
    axioms = ctx.actions.declare_file(ctx.label.name + ".axioms")
    printed = ctx.attr.axioms[LeanModuleInfo].log
    args = ctx.actions.args()
    args.add(axioms)
    args.add(printed)
    args.add(" ".join(ctx.attr.missing))
    args.add_all(sources)
    ctx.actions.run_shell(
        command = _AXIOM_CHECK,
        arguments = [args],
        inputs = sources + [printed],
        outputs = [axioms],
        mnemonic = "LeanAxiomCheck",
        progress_message = "checking the axioms of %s" % ctx.label.package,
    )
    return [DefaultInfo(files = depset([sorry, axioms]))]

_lean_checks = rule(
    implementation = _lean_checks_impl,
    exec_compatible_with = _LINUX,
    doc = "The checks of a package's proofs: no `sorry`, no axiom beyond Lean's own, and no module its root leaves out.",
    attrs = {
        "axioms": attr.label(providers = [LeanModuleInfo], mandatory = True, doc = "The library's Axioms module."),
        "missing": attr.string_list(doc = "The library's modules that its root does not import."),
        "modules": attr.label_list(providers = [LeanModuleInfo], mandatory = True),
    },
)

# --- a package -------------------------------------------------------------------------

def lake_package(name, lib, exes = {}, lean_options = [], visibility = None):
    """A Lake package: a target for each of its modules, named as the module;
    one for each executable; and `name`, which builds them all and checks the
    proofs. exes maps each executable to its root module, and lean_options is
    lakefile.toml's leanOptions as `-D` flags."""
    package = native.package_name()
    modules = GRAPH[package]
    for module, imports in modules.items():
        _lean_module(
            name = module,
            src = module.replace(".", "/") + ".lean",
            deps = [":" + other if of == package else "//%s:%s" % (of, other) for of, other in imports],
            lean_options = lean_options,
            layer = LAYERS[package][module],
            visibility = ["//visibility:public"],
        )
    for exe, root in exes.items():
        _lean_exe(name = exe, root = ":" + root, visibility = visibility)
    imported = {other: True for _, other in modules[lib]}
    _lean_checks(
        name = name + "_checks",
        axioms = ":%s.Axioms" % lib,
        missing = [
            module
            for module in modules
            if module.startswith(lib + ".") and module.count(".") == 1 and module != lib + ".Axioms" and module not in imported
        ],
        modules = [":" + module for module in modules],
    )
    native.filegroup(name = name, srcs = [":" + name + "_checks"] + [":" + exe for exe in exes], visibility = visibility)

# --- a differential ----------------------------------------------------------------------

def lean_differential_test(name, tests, runner, variable, cases, package, size = "large", **kwargs):
    """Runs the named ignored tests of a crate's Rust test binary `tests`
    against a Lean executable `runner`, whose path the tests read from
    `variable`. package is the crate's folder, the tests' CARGO_MANIFEST_DIR.
    Each case is a shard of its own, up to Bazel's 50 shards, so the cases run
    side by side across the workers. The exhaustive differentials run for
    minutes, so the default size is large."""
    sh_test(
        name = name,
        srcs = ["//bazel:run_ignored_tests.sh"],
        args = ["$(rootpath %s)" % tests] + cases,
        data = [tests, runner],
        env = {
            variable: "$(rootpath %s)" % runner,
            "CARGO_MANIFEST_DIR": package,
        },
        shard_count = min(len(cases), 50),
        size = size,
        # The runner is a Linux program, so the Rust tests are Linux ones too.
        target_compatible_with = _LINUX,
        **kwargs
    )
