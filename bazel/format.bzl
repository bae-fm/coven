"""//:format's program: bazel/format.py with the Mac's Rust toolchain's
rustfmt, cargo and rustc, and the BUILD generator. The program runs on the Mac
in a `--config=box` build too, which compiles for Linux, so it names that
toolchain rather than resolving one."""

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
            "export RUSTFMT=" + runfile(toolchain.rustfmt),
            "export CARGO=" + runfile(toolchain.cargo),
            "export RUSTC=" + runfile(toolchain.rustc),
            "export BUILD_GEN=" + runfile(ctx.executable.generator),
            'exec %s "$@"' % runfile(ctx.executable.tool),
            "",
        ]),
        is_executable = True,
    )
    files = [toolchain.rustfmt, toolchain.cargo, toolchain.rustc]
    runfiles = ctx.runfiles(
        files = files,
        transitive_files = depset(transitive = [toolchain.rustc_lib, toolchain.rust_std]),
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
