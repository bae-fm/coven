"""The files that the check of the generated Bazel files reads by name or in
part, as the runfiles of one target: gen.py finds a crate's targets by which
Rust files exist, and reads a few facts of what they hold (rust_facts.py)."""

load("//bazel:platform_independent.bzl", "platform_independent")

def _generator_sources_impl(ctx):
    # One step for each package, so an edit reads its own package's files again.
    packages = {}
    for file in ctx.files.rust:
        packages.setdefault(file.owner.package, []).append(file)
    facts = []
    for package, files in packages.items():
        out = ctx.actions.declare_file("/".join([ctx.label.name] + ([package] if package else []) + ["rust_facts.json"]))
        args = ctx.actions.args()
        args.add(out)
        args.add_all(files)
        ctx.actions.run(
            executable = ctx.executable._rust_facts,
            arguments = [args],
            inputs = files,
            outputs = [out],
            mnemonic = "RustFacts",
            progress_message = "Reading what the Bazel file generator takes from the Rust files of //" + package,
        )
        facts.append(out)

    # Each file by its name alone: an empty file at its path, so that an edit
    # of a file changes no input of the check, and a new or a removed file does.
    empty = ctx.actions.declare_file(ctx.label.name + ".empty")
    ctx.actions.write(empty, "")
    written = {file: None for file in ctx.files.written}
    return [DefaultInfo(
        files = depset(facts),
        runfiles = ctx.runfiles(
            files = facts + ctx.files.written,
            symlinks = {
                file.short_path: empty
                for file in ctx.files.rust + ctx.files.named
                if file not in written
            },
        ),
    )]

generator_sources = rule(
    doc = "What gen.py's --check reads of the workspace's files besides the Cargo manifests and " +
          "the settings: the folder of this target's name, which --rust-facts takes, the files " +
          "in `written`, and an empty file at the path of each other file.",
    implementation = _generator_sources_impl,
    # The check targets the Mac, and a build with --config=box targets Linux.
    cfg = platform_independent,
    attrs = {
        "named": attr.label_list(
            doc = "Files besides the Rust files that gen.py reads nothing of but their names.",
            allow_files = True,
        ),
        "rust": attr.label_list(
            doc = "The workspace's Rust files.",
            allow_files = [".rs"],
            mandatory = True,
        ),
        "written": attr.label_list(
            doc = "The files that gen.py writes, which it compares with what it would write. " +
                  "`rust` and `named` may name them too.",
            allow_files = True,
            mandatory = True,
        ),
        "_rust_facts": attr.label(
            default = "//tools/bazel-build-gen:rust_facts",
            cfg = "exec",
            executable = True,
        ),
    },
)
