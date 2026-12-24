"""coven's rust_test rule: rules_rust's, whose program runs through
rust_test_launcher.sh. The target stays a Rust test of rules_rust, so clippy,
the typed lints and rustfmt read its sources, and baezel gives libtest the
names of --test_filter. On Windows, which runs no sh script, the target is
rules_rust's own."""

load("@rules_rust//rust:defs.bzl", _rules_rust_test = "rust_test")

def _launched_impl(ctx):
    providers = ctx.super()
    if ctx.target_platform_has_constraint(ctx.attr._windows[platform_common.ConstraintValueInfo]):
        return providers
    [default] = [provider for provider in providers if type(provider) == "DefaultInfo"]
    [program] = [file for file in default.files.to_list() if file.basename == ctx.label.name]
    launcher = ctx.actions.declare_file(ctx.label.name + ".sh")
    ctx.actions.write(
        output = launcher,
        content = "#!/bin/sh\nexec /bin/sh %s ./%s \"$@\"\n" % (ctx.file._launcher.short_path, program.short_path),
        is_executable = True,
    )
    return [provider for provider in providers if type(provider) != "DefaultInfo"] + [DefaultInfo(
        files = default.files,
        executable = launcher,
        runfiles = default.default_runfiles.merge(ctx.runfiles(files = [program, ctx.file._launcher])),
    )]

# The name is the rule's kind, which queries and baezel read.
rust_test = rule(
    implementation = _launched_impl,
    parent = _rules_rust_test,
    attrs = {
        "_launcher": attr.label(default = "//bazel:rust_test_launcher.sh", allow_single_file = True),
        "_windows": attr.label(default = "@platforms//os:windows"),
    },
)
