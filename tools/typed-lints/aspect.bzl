"""The lint aspect of `--config=check`: clippy through the typed lints' driver
on each crate of the workspace, as rules_rust's clippy aspect runs the
toolchain's own, plus what the driver's lints read of earlier crates:

- the read rule's record that each library's lint writes beside its metadata,
  which the lints of the crates that depend on it read;
- those crates' sources and every manifest and policy file of the workspace.

The workspace compiles its crates so that their metadata holds every
function's MIR, which the lints read."""

load("@rules_cc//cc:find_cc_toolchain.bzl", "use_cc_toolchain")
load("@rules_rust//rust:defs.bzl", "rust_common")
load(
    "@rules_rust//rust/private:clippy.bzl",
    "ClippyFlagsInfo",
    "get_clippy_ready_crate_info",
)
load(
    "@rules_rust//rust/private:providers.bzl",
    "BuildInfo",
    "LintsInfo",
)
load(
    "@rules_rust//rust/private:rustc.bzl",
    "collect_deps",
    "collect_inputs",
    "construct_arguments",
    "get_error_format",
)
load(
    "@rules_rust//rust/private:utils.bzl",
    "determine_output_hash",
    "find_cc_toolchain",
    "find_toolchain",
    "is_exec_configuration",
)

_TypedLintsInfo = provider(
    doc = "What the typed lints of a dependent crate read of this one.",
    fields = {
        "records": "depset[File]: the read rule's record of each library of the workspace this target reaches, itself included.",
        "sources": "depset[File]: those crates' sources.",
    },
)

def _dependencies(ctx):
    """The targets whose crates this one's compile loads."""
    found = []
    for attribute in ["deps", "proc_macro_deps"]:
        found += getattr(ctx.rule.attr, attribute, [])
    if getattr(ctx.rule.attr, "crate", None):
        found.append(ctx.rule.attr.crate)
    return [dependency for dependency in found if _TypedLintsInfo in dependency]

def _sources(target, ctx):
    """The files a dependent's lints find this crate's code in."""
    if target.label.workspace_root.startswith("external") or rust_common.crate_info not in target:
        return []
    crate_info = target[rust_common.crate_info]
    generated = [
        dependency[BuildInfo].out_dir
        for dependency in getattr(ctx.rule.attr, "deps", [])
        if BuildInfo in dependency and dependency[BuildInfo].out_dir
    ]
    return [crate_info.srcs, crate_info.compile_data, depset(generated)]

def _lint(ctx, crate_info, dependency_records, dependency_sources):
    """Runs the driver on the crate, and gives its success marker and, for a
    library, its record."""
    toolchain = find_toolchain(ctx)
    cc_toolchain, feature_configuration = find_cc_toolchain(ctx)
    dep_info, build_info, _ = collect_deps(
        deps = crate_info.deps.to_list(),
        proc_macro_deps = crate_info.proc_macro_deps.to_list(),
        aliases = crate_info.aliases,
        extra_named_deps = crate_info.extra_named_deps,
    )

    lint_flags = []
    lint_files = []
    if getattr(ctx.rule.attr, "lint_config", None):
        lints = ctx.rule.attr.lint_config[LintsInfo]
        lint_flags = lints.rustc_lint_flags + lints.clippy_lint_flags
        lint_files = lints.rustc_lint_files + lints.clippy_lint_files

    compile_inputs, out_dir, build_env_files, build_flags_files, linkstamp_outs, ambiguous_libs = collect_inputs(
        ctx,
        ctx.rule.file,
        ctx.rule.files,
        depset([]),
        toolchain,
        cc_toolchain,
        feature_configuration,
        crate_info,
        dep_info,
        build_info,
        lint_files,
        # The driver emits metadata and links nothing, as clippy does.
        links = False,
    )
    args, env = construct_arguments(
        ctx = ctx,
        attr = ctx.rule.attr,
        file = ctx.file,
        toolchain = toolchain,
        tool_file = ctx.executable._driver,
        cc_toolchain = cc_toolchain,
        feature_configuration = feature_configuration,
        crate_info = crate_info,
        dep_info = dep_info,
        linkstamp_outs = linkstamp_outs,
        ambiguous_libs = ambiguous_libs,
        output_hash = determine_output_hash(crate_info.root, ctx.label),
        rust_flags = [],
        out_dir = out_dir,
        build_env_files = build_env_files,
        build_flags_files = build_flags_files,
        emit = ["dep-info", "metadata"],
        skip_expanding_rustc_env = True,
        error_format = get_error_format(ctx.attr, "_error_format"),
    )
    if crate_info.is_test:
        args.rustc_flags.add("--test")
    # As rules_rust's clippy aspect: the flags of both settings after the
    # target's own, and warnings denied when nothing names a flag.
    flags = (lint_flags +
             ctx.attr._clippy_flags[ClippyFlagsInfo].clippy_flags +
             ctx.attr._clippy_flag[ClippyFlagsInfo].clippy_flags)
    if flags or lint_files:
        args.rustc_flags.add_all(flags)
    else:
        args.rustc_flags.add("-Dwarnings")

    marker = ctx.actions.declare_file(ctx.label.name + ".clippy.ok", sibling = crate_info.output)
    args.process_wrapper_flags.add("--touch-file", marker)
    outputs = [marker]

    # Only a library's functions are another crate's to call.
    record = None
    if crate_info.type in ["lib", "rlib"] and not crate_info.is_test:
        name = crate_info.output.basename[:-len(crate_info.output.extension) - 1]
        record = ctx.actions.declare_file(name + ".read-rule.toml", sibling = crate_info.output)
        outputs.append(record)

    config = ctx.file._config
    env["CLIPPY_CONF_DIR"] = "${{pwd}}/{}".format(config.dirname)

    # The driver loads the compiler's libraries from the toolchain's. The
    # process wrapper sets the variable from a file: macOS drops it from the
    # environment of the system's shell, which runs an action on NativeLink.
    libraries = ctx.actions.declare_file(ctx.label.name + ".typed-lints.env", sibling = crate_info.output)
    if toolchain.exec_triple.system == "windows":
        # Windows finds a program's libraries through PATH, and Rust keeps
        # the compiler's beside rustc.
        variable, folder = "PATH", "bin"
    elif toolchain.exec_triple.system == "linux":
        variable, folder = "LD_LIBRARY_PATH", "lib"
    else:
        variable, folder = "DYLD_FALLBACK_LIBRARY_PATH", "lib"
    ctx.actions.write(libraries, "{}=${{pwd}}/{}/{}\n".format(variable, toolchain.sysroot, folder))
    args.process_wrapper_flags.add("--env-file", libraries)

    ctx.actions.run(
        executable = ctx.executable._process_wrapper,
        inputs = depset(
            [config, libraries] + ctx.files._manifests,
            transitive = [compile_inputs, dependency_records, dependency_sources],
        ),
        outputs = outputs,
        env = env,
        tools = [ctx.attr._driver[DefaultInfo].files_to_run],
        arguments = args.all,
        mnemonic = "TypedLints",
        progress_message = "Clippy with the typed lints %{label}",
        toolchain = "@rules_rust//rust:toolchain_type",
    )
    return marker, record

def _typed_lints_impl(target, ctx):
    # A crate built to run in the build, as a procedural macro is for the
    # crates that use it: those load no body of it, and the lints check it in
    # the target's own configuration.
    if is_exec_configuration(ctx):
        return [_TypedLintsInfo(records = depset([]), sources = depset([]))]

    dependencies = _dependencies(ctx)
    dependency_records = depset(transitive = [d[_TypedLintsInfo].records for d in dependencies])
    dependency_sources = depset(transitive = [d[_TypedLintsInfo].sources for d in dependencies])
    sources = depset(transitive = [dependency_sources] + _sources(target, ctx))

    crate_info = get_clippy_ready_crate_info(target, ctx)
    if not crate_info:
        return [_TypedLintsInfo(records = dependency_records, sources = sources)]

    marker, record = _lint(ctx, crate_info, dependency_records, dependency_sources)
    return [
        _TypedLintsInfo(
            records = depset([record] if record else [], transitive = [dependency_records]),
            sources = sources,
        ),
        OutputGroupInfo(clippy_checks = depset([marker])),
    ]

typed_lints_aspect = aspect(
    implementation = _typed_lints_impl,
    attr_aspects = ["deps", "proc_macro_deps", "crate"],
    fragments = ["cpp"],
    attrs = {
        "_clippy_flag": attr.label(default = Label("@rules_rust//rust/settings:clippy_flag")),
        "_clippy_flags": attr.label(default = Label("@rules_rust//rust/settings:clippy_flags")),
        "_config": attr.label(
            allow_single_file = True,
            default = Label("@rules_rust//rust/settings:clippy.toml"),
        ),
        "_driver": attr.label(
            cfg = "exec",
            default = Label("@clippy_src//:typed-lints-driver"),
            executable = True,
        ),
        "_error_format": attr.label(default = Label("@rules_rust//rust/settings:error_format")),
        "_extra_rustc_env": attr.label(default = Label("@rules_rust//rust/settings:extra_rustc_env")),
        "_extra_rustc_flag": attr.label(default = Label("@rules_rust//rust/settings:extra_rustc_flag")),
        "_manifests": attr.label(default = Label("//tools/typed-lints:manifests")),
        "_per_crate_rustc_flag": attr.label(default = Label("@rules_rust//rust/settings:per_crate_rustc_flag")),
        "_process_wrapper": attr.label(
            cfg = "exec",
            default = Label("@rules_rust//util/process_wrapper"),
            executable = True,
        ),
    },
    toolchains = [str(Label("@rules_rust//rust:toolchain_type"))] + use_cc_toolchain(mandatory = False),
)
