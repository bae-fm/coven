"""//:format's program: bazel/format.py with the Mac's Rust toolchain's
rustfmt and the BUILD generator. The program runs on the Mac in a
`--config=box` build too, which compiles for Linux, so it names that toolchain
rather than resolving one."""

def _format_impl(ctx):
    toolchain = ctx.attr.toolchain[platform_common.ToolchainInfo]
    tool = ctx.attr.tool[DefaultInfo]
    script = ctx.actions.declare_file(ctx.label.name + ".sh")

    def runfile(file):
        # bazel run starts the program in its runfiles' main folder; another
        # repository's files are beside it.
        return '"$PWD/%s"' % file.short_path

    ctx.actions.write(
        script,
        "\n".join([
            "#!/bin/bash",
            "set -euo pipefail",
            # The generator's program (tools/bazel-build-gen/coven_gen.sh) reads
            # this to find its files in these runfiles.
            'export RUNFILES_DIR="${PWD%/*}"',
            "export RUSTFMT=" + runfile(toolchain.rustfmt),
            "export BUILD_GEN=" + runfile(ctx.executable.generator),
            'exec %s "$@"' % runfile(ctx.executable.tool),
            "",
        ]),
        is_executable = True,
    )
    runfiles = ctx.runfiles(
        files = [toolchain.rustfmt],
        transitive_files = toolchain.rustc_lib,
    ).merge_all([
        tool.default_runfiles,
        ctx.attr.generator[DefaultInfo].default_runfiles,
        ctx.runfiles([ctx.executable.tool, ctx.executable.generator]),
    ])
    return [DefaultInfo(executable = script, runfiles = runfiles)]

format_binary = rule(
    implementation = _format_impl,
    executable = True,
    exec_compatible_with = ["@platforms//os:macos"],
    attrs = {
        "generator": attr.label(executable = True, cfg = "exec", mandatory = True),
        "tool": attr.label(executable = True, cfg = "exec", mandatory = True),
        "toolchain": attr.label(
            default = "@rust_macos_aarch64__aarch64-apple-darwin__stable_tools//:rust_toolchain",
            providers = [platform_common.ToolchainInfo],
        ),
    },
)
