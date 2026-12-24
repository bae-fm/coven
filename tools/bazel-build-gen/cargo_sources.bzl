"""The third-party crates' manifests that a Cargo.lock names, as the directory
sources that gen.py's --cargo-sources reads (cargo_sources.py).

    cargo_sources = use_extension("@coven//tools/bazel-build-gen:cargo_sources.bzl", "cargo_sources")
    cargo_sources.lock(name = "cargo_sources", lockfile = "//:Cargo.lock")
    use_repo(cargo_sources, "cargo_sources")

The repository that `name` names holds config.toml, the cargo configuration
that replaces each source of the lock by a folder of its packages, and
//:files, that configuration and the folders' files. The folders are in other
repositories: one for the crates.io packages, which fetches again only when the
list of them changes, and one for each commit of a git repository.
"""

_CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"

_GITHUB = "git+https://github.com/"

_SCRIPT_ATTRS = {
    "_python": attr.label(default = "@python_3_13_host//:python"),
    "_script": attr.label(default = ":cargo_sources.py"),
}

_PACKAGES_BUILD = """filegroup(
    name = "files",
    srcs = glob(
        [
            "packages/**",
            "workspaces/**",
        ],
        allow_empty = True,
    ),
    visibility = ["//visibility:public"],
)
"""

def _run(rctx, arguments):
    script = rctx.path(rctx.attr._script)
    rctx.watch(script)
    result = rctx.execute([rctx.path(rctx.attr._python), "-I", "-B", script] + arguments)
    if result.return_code:
        fail("cargo_sources.py %s failed:\n%s%s" % (arguments[0], result.stdout, result.stderr))

def _crates_io_impl(rctx):
    downloads = []
    listing = []
    for crate in rctx.attr.crates:
        name, version, sha256 = crate.split(" ")
        archive = "archives/%s-%s.crate" % (name, version)
        downloads.append(rctx.download(
            url = "https://static.crates.io/crates/%s/%s/download" % (name, version),
            output = archive,
            sha256 = sha256,
            block = False,
        ))
        listing.append("%s %s %s %s\n" % (name, version, sha256, archive))
    for download in downloads:
        download.wait()
    rctx.file("crates.txt", "".join(listing))
    _run(rctx, ["crates", "crates.txt", "."])
    rctx.delete("crates.txt")
    rctx.delete("archives")
    rctx.file("BUILD.bazel", _PACKAGES_BUILD)
    return rctx.repo_metadata(reproducible = True)

_crates_io = repository_rule(
    implementation = _crates_io_impl,
    attrs = _SCRIPT_ATTRS | {
        # "NAME VERSION SHA256" of each.
        "crates": attr.string_list(),
    },
)

def _git_impl(rctx):
    # The lock has no checksum of an archive: the commit in the URL says what it
    # holds.
    rctx.download(
        url = "%s/archive/%s.tar.gz" % (rctx.attr.repository, rctx.attr.commit),
        output = "archive.tar.gz",
    )
    _run(rctx, ["git", "archive.tar.gz", "."] + rctx.attr.packages)
    rctx.delete("archive.tar.gz")
    rctx.file("BUILD.bazel", _PACKAGES_BUILD)
    return rctx.repo_metadata(reproducible = True)

_git = repository_rule(
    implementation = _git_impl,
    attrs = _SCRIPT_ATTRS | {
        "repository": attr.string(),
        "commit": attr.string(),
        # "NAME@VERSION" of each package the lock takes from the commit.
        "packages": attr.string_list(),
    },
)

def _sources_impl(rctx):
    # Both layouts that hold this repository, the external folder and a test's
    # runfiles, have the other repositories beside it.
    def folder(packages):
        return "../%s/packages" % packages.repo_name

    arguments = ["config", "config.toml", folder(rctx.attr.crates_io)]
    for source, repository in zip(rctx.attr.git_sources, rctx.attr.git_repositories):
        arguments += [source, folder(rctx.attr.git[repository])]
    _run(rctx, arguments)
    files = ["config.toml"] + [
        str(packages.same_package_label("files"))
        for packages in [rctx.attr.crates_io] + rctx.attr.git
    ]
    rctx.file("BUILD.bazel", """exports_files(["config.toml"])

filegroup(
    name = "files",
    srcs = %s,
    visibility = ["//visibility:public"],
)
""" % repr(files))
    return rctx.repo_metadata(reproducible = True)

_sources = repository_rule(
    implementation = _sources_impl,
    attrs = _SCRIPT_ATTRS | {
        # The BUILD.bazel of the crates.io packages' repository, and of each git
        # commit's.
        "crates_io": attr.label(),
        "git": attr.label_list(),
        # Each git source as the lock writes it, and the index in `git` of its
        # commit's repository.
        "git_sources": attr.string_list(),
        "git_repositories": attr.int_list(),
    },
)

def _lock_packages(lock):
    """The string values of each [[package]] table of a Cargo.lock."""
    packages = []
    package = None
    for line in lock.splitlines():
        if line == "[[package]]":
            package = {}
            packages.append(package)
        elif line.startswith("["):
            package = None
        elif package != None and " = \"" in line:
            key, _, value = line.partition(" = ")
            package[key] = value.strip("\"")
    return packages

def _declare(name, packages):
    crates = []
    commits = {}  # repository name -> (repository URL, commit, packages)
    sources = {}  # git source as the lock writes it -> repository name
    for package in packages:
        source = package.get("source")
        if source == None:
            # A path package, whose files are the workspace's.
            continue
        if source == _CRATES_IO:
            crates.append("%s %s %s" % (package["name"], package["version"], package["checksum"]))
        elif source.startswith(_GITHUB):
            url, _, commit = source.removeprefix("git+").partition("#")
            repository = url.partition("?")[0].removesuffix(".git")
            repo = "%s_git_%s_%s" % (name, repository.rpartition("/")[2], commit[:12])
            commits.setdefault(repo, (repository, commit, []))[2].append(
                "%s@%s" % (package["name"], package["version"]),
            )
            sources[source] = repo
        else:
            fail("Cargo.lock takes %s %s from %s: cargo_sources reads crates.io and GitHub" %
                 (package["name"], package["version"], source))

    _crates_io(name = name + "_crates_io", crates = sorted(crates))
    for repo, (repository, commit, wanted) in commits.items():
        _git(name = repo, repository = repository, commit = commit, packages = sorted(wanted))
    repos = sorted(commits)
    _sources(
        name = name,
        crates_io = "@%s_crates_io//:BUILD.bazel" % name,
        git = ["@%s//:BUILD.bazel" % repo for repo in repos],
        git_sources = sorted(sources),
        git_repositories = [repos.index(sources[source]) for source in sorted(sources)],
    )

def _cargo_sources_impl(module_ctx):
    for module in module_ctx.modules:
        for tag in module.tags.lock:
            _declare(tag.name, _lock_packages(module_ctx.read(tag.lockfile)))
    return module_ctx.extension_metadata(reproducible = True)

cargo_sources = module_extension(
    implementation = _cargo_sources_impl,
    tag_classes = {
        "lock": tag_class(attrs = {
            "name": attr.string(mandatory = True),
            "lockfile": attr.label(mandatory = True),
        }),
    },
)
