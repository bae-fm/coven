"""The Lean toolchain and the Lean packages' import graph, as repositories.

@lean_toolchain is the Lean release that every package's lean-toolchain file
names, pinned by checksum. @lean_graph//:graph.bzl states which modules of the
packages each module imports, read from the .lean files, so bazel/lean.bzl
gives each module an action of its own.
"""

# --- the toolchain -----------------------------------------------------------------

_TOOLCHAIN_BUILD = """
package(default_visibility = ["//visibility:public"])

# Everything lean and leanc read: the binaries, the core library's .olean
# files and the static libraries and linker an executable links with. src/ is
# the core library's Lean source, which no build reads.
filegroup(
    name = "toolchain",
    srcs = glob(["**"], exclude = ["src/**", "BUILD.bazel", "WORKSPACE"]),
)

exports_files(["bin/lean", "bin/leanc"])
"""

def _lean_release_impl(rctx):
    rctx.download_and_extract(
        url = "https://github.com/leanprover/lean4/releases/download/v{v}/lean-{v}-darwin_aarch64.tar.zst".format(v = rctx.attr.version),
        sha256 = rctx.attr.sha256,
        stripPrefix = "lean-{}-darwin_aarch64".format(rctx.attr.version),
    )
    rctx.file("BUILD.bazel", _TOOLCHAIN_BUILD)

    # The release is a download pinned by its checksum, so Bazel's shared
    # contents cache keeps one copy for every checkout's output base.
    return rctx.repo_metadata(reproducible = True)

_lean_release = repository_rule(
    implementation = _lean_release_impl,
    attrs = {
        "sha256": attr.string(mandatory = True),
        "version": attr.string(mandatory = True),
    },
)

# --- the import graph ----------------------------------------------------------------

def _imports(text):
    """The modules a Lean file's header imports: the `import` lines before its
    first command, comments skipped."""
    imports = []
    depth = 0  # of nested block comments
    for line in text.split("\n"):
        rest = line
        code = ""
        for _ in range(len(line) + 1):
            start = rest.find("/-")
            if depth:
                end = rest.find("-/")
                if start >= 0 and (end < 0 or start < end):
                    depth += 1
                    rest = rest[start + 2:]
                elif end >= 0:
                    depth -= 1
                    rest = rest[end + 2:]
                else:
                    break
            else:
                line_comment = rest.find("--")
                if line_comment >= 0 and (start < 0 or line_comment < start):
                    code += rest[:line_comment]
                    break
                elif start >= 0:
                    code += rest[:start]
                    depth = 1
                    rest = rest[start + 2:]
                else:
                    code += rest
                    break
        code = code.strip()
        if code.startswith("import "):
            imports.append(code[len("import "):].strip())
        elif code:
            break
    return imports

def _modules(rctx, folder):
    """Every .lean file under a package's folder: {module name: its imports}."""
    modules = {}
    pending = [(folder, "")]
    for _ in range(100000):
        if not pending:
            return modules
        directory, prefix = pending.pop()
        for entry in directory.readdir():
            if entry.basename == ".lake":
                continue
            if entry.is_dir:
                pending.append((entry, prefix + entry.basename + "."))
            elif entry.basename.endswith(".lean"):
                modules[prefix + entry.basename[:-len(".lean")]] = _imports(rctx.read(entry))
    fail("%s has too many folders" % folder)

def _lean_graph_impl(rctx):
    packages = {}
    package_of = {}
    for file in rctx.attr.lean_toolchain_files:
        modules = _modules(rctx, rctx.path(file).dirname)
        for module in modules:
            if module in package_of:
                fail("%s and %s both have a module %s" % (package_of[module], file.package, module))
            package_of[module] = file.package
        packages[file.package] = modules

    # An import of no package's module is one of the toolchain's.
    graph = {
        package: {
            module: [(package_of[name], name) for name in imports if name in package_of]
            for module, imports in modules.items()
        }
        for package, modules in packages.items()
    }
    rctx.file("BUILD.bazel", "")
    rctx.file("graph.bzl", "GRAPH = %r\n" % graph)

_lean_graph = repository_rule(
    implementation = _lean_graph_impl,
    attrs = {"lean_toolchain_files": attr.label_list(allow_files = True)},
)

# --- the extension -------------------------------------------------------------------

_PREFIX = "leanprover/lean4:v"

def _lean_impl(module_ctx):
    versions = {}
    sha256s = {}
    files = []
    for module in module_ctx.modules:
        for tag in module.tags.toolchain:
            sha256s.update(tag.sha256s)
            files.extend(tag.lean_toolchain_files)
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
    _lean_graph(name = "lean_graph", lean_toolchain_files = files)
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
