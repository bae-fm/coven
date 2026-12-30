import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import unittest


GENERATOR = Path(__file__).with_name("gen.py")
RUST_FACTS = Path(__file__).with_name("rust_facts.py")
CARGO_SOURCES = Path(__file__).with_name("cargo_sources.py")
LINUX = "x86_64-unknown-linux-gnu"


def write_crate(directory, name, manifest):
    (directory / "src").mkdir(parents=True)
    (directory / "src/lib.rs").write_text("")
    (directory / "Cargo.toml").write_text(
        f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n' + manifest
    )


def write_archive(path, top, files):
    """A gzipped tar of files under one folder, as a .crate and a git host's
    archive of a commit are."""
    with tarfile.open(path, "w:gz") as tar:
        for name, text in files.items():
            member = tarfile.TarInfo(f"{top}/{name}")
            member.size = len(text.encode())
            tar.addfile(member, io.BytesIO(text.encode()))


class CargoSourcesTest(unittest.TestCase):
    """--cargo-sources over the folders that cargo_sources.py writes, with an
    empty cargo home: a crates.io dependency, a git dependency that inherits
    its version and a dependency from its workspace, and a git crate patched
    in for a crates.io one."""

    COMMIT = "0123456789abcdef0123456789abcdef01234567"
    GIT = "https://github.com/example/shared"
    SOURCE = f"git+{GIT}?rev={COMMIT}#{COMMIT}"
    REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = Path(temporary.name)

        plain = directory / "plain.crate"
        write_archive(plain, "plain-1.0.0", {
            "Cargo.toml": '[package]\nname = "plain"\nversion = "1.0.0"\nedition = "2021"\n'
            "\n[features]\nextra = []\n",
            "src/lib.rs": "pub fn plain() {}\n",
        })
        checksum = hashlib.sha256(plain.read_bytes()).hexdigest()
        inherits = 'version.workspace = true\nedition = "2021"\n\n[dependencies]\nplain.workspace = true\n'
        shared = directory / "shared.tar.gz"
        write_archive(shared, f"shared-{self.COMMIT}", {
            "Cargo.toml": '[workspace]\nmembers = ["patched", "shared"]\n'
            '\n[workspace.package]\nversion = "0.2.0"\n'
            '\n[workspace.dependencies]\nplain = "1.0.0"\n',
            "patched/Cargo.toml": '[package]\nname = "patched"\n' + inherits,
            "patched/src/lib.rs": "pub fn patched() {}\n",
            "shared/Cargo.toml": '[package]\nname = "shared"\n' + inherits,
            "shared/src/lib.rs": "pub fn shared() {}\n",
            "shared/build.rs": "fn main() {}\n",
        })
        (directory / "crates.txt").write_text(f"plain 1.0.0 {checksum} {plain}\n")
        for arguments in (
            ["crates", directory / "crates.txt", directory / "crates-io"],
            ["git", shared, directory / "git", "patched@0.2.0", "shared@0.2.0"],
            ["config", directory / "group/config.toml", "../crates-io/packages", self.SOURCE, "../git/packages"],
        ):
            subprocess.run([sys.executable, str(CARGO_SOURCES), *map(str, arguments)], check=True)

        self.workspace = directory / "workspace"
        write_crate(
            self.workspace / "member",
            "member",
            '\n[dependencies]\npatched = "0.2.0"\nplain = "1.0.0"\n'
            f'shared = {{ git = "{self.GIT}", rev = "{self.COMMIT}" }}\n',
        )
        (self.workspace / "Cargo.toml").write_text(
            '[workspace]\nmembers = ["member"]\nresolver = "2"\n'
            f'\n[patch.crates-io]\npatched = {{ git = "{self.GIT}", rev = "{self.COMMIT}" }}\n'
        )
        (self.workspace / "Cargo.lock").write_text(
            "version = 4\n"
            '\n[[package]]\nname = "member"\nversion = "0.1.0"\n'
            'dependencies = [\n "patched",\n "plain",\n "shared",\n]\n'
            f'\n[[package]]\nname = "patched"\nversion = "0.2.0"\nsource = "{self.SOURCE}"\n'
            'dependencies = [\n "plain",\n]\n'
            f'\n[[package]]\nname = "plain"\nversion = "1.0.0"\nsource = "{self.REGISTRY}"\n'
            f'checksum = "{checksum}"\n'
            f'\n[[package]]\nname = "shared"\nversion = "0.2.0"\nsource = "{self.SOURCE}"\n'
            'dependencies = [\n "plain",\n]\n'
        )
        # A build service gives a test its inputs read-only.
        (self.workspace / "Cargo.lock").chmod(0o444)
        (self.workspace / "bazel").mkdir()
        (self.workspace / "bazel/build_gen_config.py").write_text(
            'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
            "PACKAGE_LIST = False\n"
        )
        self.arguments = [
            sys.executable, str(GENERATOR), "--root", str(self.workspace),
            "--cargo-sources", str(directory / "group/config.toml"),
        ]
        self.env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(directory / "cargo-home"))

    def generate(self, *arguments):
        return subprocess.run(self.arguments + list(arguments), env=self.env, capture_output=True, text=True)

    def test_the_sources_stand_in_for_a_cargo_home(self):
        written = self.generate()
        self.assertEqual(written.returncode, 0, written.stderr)
        manifest = tomllib.loads((self.workspace / "bazel/dev-crates/Cargo.toml").read_text())
        dependencies = manifest["target"]["aarch64-apple-darwin"]["dependencies"]
        self.assertEqual(sorted(dependencies), ["patched-0_2_0", "plain-1_0_0", "shared-0_2_0"])
        self.assertEqual(dependencies["shared-0_2_0"]["rev"], self.COMMIT)
        checked = self.generate("--check")
        self.assertEqual(checked.returncode, 0, checked.stderr)

    def test_a_changed_manifest_makes_the_files_stale(self):
        written = self.generate()
        self.assertEqual(written.returncode, 0, written.stderr)
        member = self.workspace / "member/Cargo.toml"
        member.write_text(member.read_text().replace(
            'plain = "1.0.0"', 'plain = { version = "1.0.0", features = ["extra"] }'
        ))
        checked = self.generate("--check")
        self.assertEqual(checked.returncode, 1)
        self.assertIn("\n  bazel/dev-crates/Cargo.toml", checked.stderr)


class LinkTargetsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary)
            write_crate(workspace / "bridge", "bridge", '\n[lib]\ncrate-type = ["rlib", "staticlib", "cdylib"]\n')
            (workspace / "bridge/src/main.rs").write_text("fn main() {}\n")
            (workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["bridge"]\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
                'CPU_COUNT = {"bridge": {"link": {"//release:optimized_thin_lto": 4},'
                ' "bin": {"//release:optimized": 8}}}\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(workspace / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run(
                [sys.executable, str(GENERATOR), "--root", str(workspace), "--crates-of", "bridge"],
                env=env,
                check=True,
            )
            cls.build = (workspace / "bridge/BUILD.bazel").read_text()

    def test_link_targets_select_cpu_count(self):
        properties = (
            'exec_properties = select({\n'
            '        "//release:optimized_thin_lto": {"cpu_count": "4"},\n'
            '        "//conditions:default": {},\n'
            '    }),'
        )
        for kind in ("rust_static_library", "rust_shared_library"):
            target = self.build.split(f"\n{kind}(\n", 1)[1].split("\n)\n", 1)[0]
            self.assertIn(properties, target)
        # A binary's cores are for its compile: its link keeps one.
        binary = self.build.split("\nrust_binary(\n", 1)[1].split("\n)\n", 1)[0]
        self.assertIn(
            'exec_properties = select({\n'
            '        "//release:optimized": {"cpu_count": "8", "cpp_link.cpu_count": "1"},\n'
            '        "//conditions:default": {},\n'
            '    }),',
            binary,
        )
        self.assertEqual(self.build.count("exec_properties"), 3)

    def test_link_source_is_written_with_no_command(self):
        # A command would run once for each platform that links the crate,
        # the same each time.
        self.assertNotIn("genrule(", self.build)
        self.assertIn('load("@bazel_skylib//rules:write_file.bzl", "write_file")', self.build)
        self.assertIn(
            '''
write_file(
    name = "link_root",
    out = "link.rs",
    content = ["pub use bridge_rlib::*;", ""],
    newline = "unix",
)
''',
            self.build,
        )


class BuildToolDependenciesTest(unittest.TestCase):
    def test_importable_universe_uses_workspace_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            workspace = directory / "workspace"
            dependency = directory / "plain"
            write_crate(dependency, "plain", "")
            (dependency / "build.rs").write_text("fn main() {}\n")
            write_crate(workspace / "member", "member", '\n[dependencies]\nplain = "0.1.0"\n')
            (workspace / "member/extra.txt").write_text("extra")
            (workspace / "member/literal.txt").write_text("literal")
            (workspace / "member/src/lib.rs").write_text(
                'pub const LITERAL: &str = include_str!("../literal.txt");\n'
                'pub const EXTRA: &str = include_str!(concat!("../", "extra.txt"));\n'
            )
            manifest = (
                '[workspace]\nmembers = ["member"]\nresolver = "2"\n'
                f'\n[patch.crates-io]\nplain = {{ path = {json.dumps(str(dependency))} }}\n'
            )
            (workspace / "Cargo.toml").write_text(manifest)
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], what="workspace tests", universe_folder=".")]\n'
                'CRATE_UNIVERSE_DEV_DEPENDENCY = False\n'
                'MEMBER_COMPILE_DATA = {"member": ["extra.txt"]}\n'
                'PACKAGE_LIST = False\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(directory / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            lock = (workspace / "Cargo.lock").read_text()
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)

            module = (workspace / "bazel/crates.MODULE.bazel").read_text()
            self.assertIn('use_extension("@rules_rust//crate_universe:extensions.bzl", "crate")', module)
            self.assertIn('    cargo_lockfile = "//:Cargo.lock",\n', module)
            self.assertIn('    lockfile = "//:cargo-bazel-lock.json",\n', module)
            # A member's manifest too, so that a change to its dependencies
            # changes the crate lock's checksum.
            self.assertIn('    manifests = [\n        "//:Cargo.toml",\n        "//member:Cargo.toml",\n    ],\n', module)
            self.assertIn('    crate = "plain",\n    build_script_use_cc_toolchain = "off",\n', module)
            self.assertEqual((workspace / "Cargo.toml").read_text(), manifest)
            self.assertEqual((workspace / "Cargo.lock").read_text(), lock)
            self.assertFalse((workspace / "BUILD.bazel").exists())
            self.assertFalse((workspace / "lib.rs").exists())
            build = (workspace / "member/BUILD.bazel").read_text()
            self.assertIn('    compile_data = [\n        "extra.txt",\n        "literal.txt",\n    ],\n', build)

    def test_build_scripts_disable_cc_toolchain_when_no_c_tools_are_reachable(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            workspace = directory / "workspace"
            crates = directory / "third-party"
            cases = {"direct": "cc", "transitive": "helper", "plain": "direct", "named": "direct"}
            write_crate(crates / "cc", "cc", "")
            write_crate(crates / "helper", "helper", '\n[dependencies]\ncc = "0.1.0"\n')
            for name, dependency in cases.items():
                build_deps = f'\n[build-dependencies]\n{dependency} = "0.1.0"\n'
                write_crate(crates / name, name, build_deps)
                (crates / name / "build.rs").write_text("fn main() {}\n")
                member = workspace / f"member-{name}"
                write_crate(member, member.name, f'\n[dependencies]\n{name} = "0.1.0"\n' + build_deps)
                (member / "build.rs").write_text("fn main() {}\n")

            members = [f"member-{name}" for name in cases]
            patches = "".join(
                f'{name} = {{ path = {json.dumps(str(crates / name))} }}\n'
                for name in ("cc", "helper", *cases)
            )
            (workspace / "Cargo.toml").write_text(
                f'[workspace]\nmembers = {json.dumps(members)}\nresolver = "2"\n'
                f'\n[patch.crates-io]\n{patches}'
            )
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
                'PACKAGE_LIST = False\n'
                'BUILD_SCRIPTS_WITH_C_TOOLS = ["named", "member-named"]\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(directory / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)

            for name in ("direct", "transitive", "named"):
                build = (workspace / f"member-{name}/BUILD.bazel").read_text()
                self.assertIn("cargo_build_script(\n", build)
                self.assertNotIn("use_cc_toolchain", build)
            build = (workspace / "member-plain/BUILD.bazel").read_text()
            self.assertIn("    use_cc_toolchain = False,\n", build)

            module = (workspace / "bazel/crates.MODULE.bazel").read_text()
            self.assertEqual(
                module.split("\ncrate.annotation(\n")[1:],
                ['    crate = "plain",\n'
                 '    build_script_use_cc_toolchain = "off",\n'
                 '    repositories = ["crates"],\n'
                 '    version = "0.1.0",\n)\n'],
            )

    def test_shared_universe_resolves_workspace_tools_for_linux(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            workspace = directory / "workspace"
            leaf = directory / "fingerprint"
            write_crate(leaf, "fingerprint", '\n[features]\nidentifiers = []\n')
            write_crate(
                workspace / "compiler",
                "compiler",
                '\n[dependencies]\nreader = { path = "../reader" }\n',
            )
            write_crate(
                workspace / "reader",
                "reader",
                '\n[dependencies]\nfingerprint = { version = "0.1.0", features = ["identifiers"] }\n',
            )
            write_crate(
                workspace / "notes",
                "notes",
                '\n[build-dependencies]\ncompiler = { path = "../compiler" }\n',
            )
            (workspace / "notes/build.rs").write_text("fn main() {}\n")
            (workspace / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["compiler", "notes", "reader"]\nresolver = "2"\n'
                f'\n[patch.crates-io]\nfingerprint = {{ path = {json.dumps(str(leaf))} }}\n'
            )
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace", "--all-features"], '
                'universe_folder="bazel/dev-crates")]\n'
                f'EXEC_TRIPLES = ["{LINUX}"]\n'
                'PACKAGE_LIST = False\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(directory / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)

            manifest = tomllib.loads((workspace / "bazel/dev-crates/Cargo.toml").read_text())
            dependencies = manifest.get("target", {}).get(LINUX, {}).get("dependencies", {})
            self.assertIn("fingerprint-0_1_0", dependencies)
            self.assertEqual(dependencies["fingerprint-0_1_0"]["features"], ["identifiers"])

    def test_shared_universe_lists_a_build_script_under_each_triple_that_compiles_it(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            workspace = directory / "workspace"
            systems = {"macos": "aarch64-apple-darwin", "linux": LINUX}
            for system in systems:
                write_crate(directory / f"on-{system}", f"on-{system}", "\n[features]\nwindows = []\n")
                (directory / f"on-{system}/build.rs").write_text("fn main() {}\n")
            write_crate(
                workspace / "member",
                "member",
                "".join(
                    f"\n[target.'cfg(target_os = \"{system}\")'.dependencies]\n"
                    f'on-{system} = {{ version = "0.1.0", features = ["windows"] }}\n'
                    for system in systems
                ),
            )
            (workspace / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["member"]\nresolver = "2"\n\n[patch.crates-io]\n'
                + "".join(
                    f'on-{system} = {{ path = {json.dumps(str(directory / f"on-{system}"))} }}\n'
                    for system in systems
                )
            )
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [\n'
                '    Config("dev", [HOST], ["--workspace"], universe_folder="bazel/crates"),\n'
                f'    Config("linux", ["{LINUX}"], ["--workspace"], tests=True),\n'
                ']\n'
                f'EXEC_TRIPLES = ["{LINUX}"]\n'
                'PACKAGE_LIST = False\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(directory / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)

            manifest = tomllib.loads((workspace / "bazel/crates/Cargo.toml").read_text())
            for triple in systems.values():
                dependencies = manifest["target"][triple]["dependencies"]
                for system in systems:
                    self.assertEqual(dependencies[f"on-{system}-0_1_0"]["features"], ["windows"])


class MemberCompileTest(unittest.TestCase):
    def generate(self, config, build_script=False):
        """The BUILD file that the generator writes for a workspace of one crate,
        `member`, with a build script where `build_script` says so, under
        `config`, the text of its build_gen_config.py."""
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "workspace"
            write_crate(workspace / "member", "member", "")
            if build_script:
                (workspace / "member/build.rs").write_text("fn main() {}\n")
            (workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["member"]\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
                "PACKAGE_LIST = False\n" + config
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)
            return (workspace / "member/BUILD.bazel").read_text()

    def test_crate_rustc_flags_follow_the_workspace_flags(self):
        build = self.generate(
            'MEMBER_RUSTC = ("//bazel:rustc.bzl", "WORKSPACE_FLAGS", "WORKSPACE_ENV")\n'
            'MEMBER_RUSTC_FLAGS = {"member": ("//bazel:crate_rustc.bzl", "CRATE_FLAGS")}\n'
        )
        self.assertIn("    rustc_flags = WORKSPACE_FLAGS + CRATE_FLAGS,\n", build)
        self.assertIn('load("//bazel:crate_rustc.bzl", "CRATE_FLAGS")\n', build)

    def test_build_script_compiles_as_a_member(self):
        build = self.generate(
            'MEMBER_RUSTC = ("//bazel:rustc.bzl", "WORKSPACE_FLAGS", "WORKSPACE_ENV")\n'
            'MEMBER_RUSTC_FLAGS = {"member": ("//bazel:crate_rustc.bzl", "CRATE_FLAGS")}\n',
            build_script=True,
        )
        script = build.split("\ncargo_build_script(\n", 1)[1].split("\n)\n", 1)[0]
        self.assertIn('    rustc_env = {"CARGO_PKG_NAME": "member"} | WORKSPACE_ENV,\n', script)
        # A crate's own flags are for its library, binaries and tests.
        self.assertIn("    rustc_flags = [] + WORKSPACE_FLAGS,", script)

    def test_crate_rustc_flags_without_workspace_flags(self):
        build = self.generate('MEMBER_RUSTC_FLAGS = {"member": ("//bazel:crate_rustc.bzl", "CRATE_FLAGS")}\n')
        self.assertIn("    rustc_flags = CRATE_FLAGS,\n", build)

    def test_library_compiles_generated_sources(self):
        build = self.generate('MEMBER_LIB_GENERATED_SRCS = {"member": [":generated"]}\n')
        self.assertIn('    srcs = glob(["src/**/*.rs"]) + [":generated"],\n', build)

    def test_extra_files_read_each_configurations_member_builds(self):
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "workspace"
            write_crate(workspace / "member", "member", "")
            (workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["member"]\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
                "PACKAGE_LIST = False\n"
                "def EXTRA_FILES(gen):\n"
                '    return {"builds.txt": ",".join(sorted(gen["MEMBER_BUILDS"]["dev"]))}\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)
            self.assertEqual((workspace / "builds.txt").read_text(), "member")


class BuildScriptDataTest(unittest.TestCase):
    def test_what_a_build_dependency_reads_reaches_the_script_alone(self):
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "workspace"
            write_crate(workspace / "step", "step", "")
            write_crate(workspace / "member", "member", '\n[build-dependencies]\nstep = { path = "../step" }\n')
            (workspace / "member/build.rs").write_text("fn main() {}\n")
            (workspace / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["member", "step"]\nresolver = "2"\n'
            )
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
                'BUILD_DEPENDENCY_DATA = {"step": [\'["//:read"]\']}\n'
                'BUILD_SCRIPT_DATA = {"member": \'["//:linked"]\'}\n'
                "PACKAGE_LIST = False\n"
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)

            build = (workspace / "member/BUILD.bazel").read_text()
            self.assertIn('    data = ["//:linked"],\n', build)
            self.assertIn('    script_only_data = ["//:read"],\n', build)


class FeatureOffTest(unittest.TestCase):
    def test_runs_without_features_build_for_the_named_configuration(self):
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "workspace"
            members = ["everywhere", "member", "on-linux", "on-mac", "optional"]
            for name in members:
                if name != "member":
                    write_crate(workspace / name, name, "")
            write_crate(
                workspace / "member",
                "member",
                '\n[features]\nextra = ["dep:optional"]\n'
                '\n[dependencies]\neverywhere = { path = "../everywhere" }\n'
                'optional = { path = "../optional", optional = true }\n'
                '\n[target.\'cfg(target_os = "linux")\'.dependencies]\non-linux = { path = "../on-linux" }\n'
                '\n[target.\'cfg(target_os = "macos")\'.dependencies]\non-mac = { path = "../on-mac" }\n',
            )
            (workspace / "member/src/lib.rs").write_text('#[cfg(not(feature = "extra"))]\nfn without_it() {}\n')
            (workspace / "Cargo.toml").write_text(f'[workspace]\nmembers = {json.dumps(members)}\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [\n'
                '    Config("dev", [HOST], ["--workspace", "--all-features"], universe_folder="bazel/dev-crates"),\n'
                f'    Config("linux", ["{LINUX}"], ["--workspace", "--all-features"], tests=True,\n'
                '           universe="crates_linux", universe_folder="bazel/linux-crates"),\n'
                ']\n'
                'FEATURE_OFF_TESTS = True\n'
                'FEATURE_OFF_CONFIG = "linux"\n'
                'PACKAGE_LIST = False\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run(
                [sys.executable, str(GENERATOR), "--root", str(workspace), "--crates-of", "member"],
                env=env,
                check=True,
            )

            build = (workspace / "member/BUILD.bazel").read_text()
            def target(kind, name):
                """The text of the `kind` rule named `name`."""
                for part in build.split(f"\n{kind}(\n")[1:]:
                    text = part.split("\n)\n", 1)[0]
                    if text.startswith(f'    name = "{name}",\n'):
                        return text
                self.fail(f"no {kind} named {name}")

            for kind, name in (
                ("rust_library", "member_no_features"),
                ("rust_test", "unit_tests_no_features"),
                ("rust_doc_test", "doc_tests_no_features"),
            ):
                self.assertIn('"//bazel/config:linux": [],', target(kind, name))
                self.assertNotIn('"//bazel/config:dev"', target(kind, name))
            library = target("rust_library", "member_no_features")
            self.assertIn('"//everywhere:everywhere"', library)
            self.assertIn('"//on-linux:on-linux"', library)
            self.assertNotIn("on-mac", library)
            self.assertNotIn("optional", library)


class FeatureOffTargetsTest(unittest.TestCase):
    """Which tests run again without a crate's features. Each member has the
    feature `extra` and differs in what reads it."""

    # Member -> (what `extra` turns on, more of the manifest, files).
    MEMBERS = {
        "tests_or_feature": ([], "", {"src/lib.rs": '#[cfg(any(test, feature = "extra"))]\nfn helper() {}\n'}),
        "feature": ([], "", {"src/lib.rs": '#[cfg(feature = "extra")]\nfn helper() {}\n'}),
        "tests_and_feature": ([], "", {"src/lib.rs": '#[cfg(all(test, feature = "extra"))]\nfn helper() {}\n'}),
        "neither": ([], "", {"src/lib.rs": '#[cfg(not(any(test, feature = "extra")))]\nfn stub() {}\n'}),
        "no_feature": ([], "", {"src/lib.rs": '#[cfg(not(feature = "extra"))]\nfn stub() {}\n'}),
        "platform_without_feature": (
            [],
            "",
            {
                "src/lib.rs": "#[cfg_attr(\n    any(\n        unix,\n"
                '        not(all(target_os = "android", feature = "extra"))\n    ),\n'
                "    allow(dead_code)\n)]\nfn helper() {}\n"
            },
        ),
        "documented_without_feature": (
            [],
            "",
            {"src/lib.rs": '#[cfg_attr(not(feature = "extra"), doc = "An example, (without).")]\npub struct Made;\n'},
        ),
        "in_a_macro": ([], "", {"src/lib.rs": 'pub fn on() -> bool {\n    cfg!(feature = "extra")\n}\n'}),
        "in_an_integration_test": ([], "", {"tests/it.rs": '#![cfg(feature = "extra")]\n'}),
        "integration_test_needs_feature": (
            [],
            '[[test]]\nname = "open"\nrequired-features = []\n',
            {
                "src/lib.rs": '#[cfg(not(feature = "extra"))]\npub fn stub() {}\n',
                "tests/it.rs": '//! What it checks.\n#![cfg(feature = "extra")]\n',
                "tests/open.rs": "mod inside {\n    #![cfg(feature = \"extra\")]\n}\n",
            },
        ),
        "outside_dependency": (["dep:outside"], '[dependencies]\noutside = { version = "0.1.0", optional = true }\n', {}),
        "dev_dependency": (
            ["dep:outside"],
            '[dependencies]\noutside = { version = "0.1.0", optional = true }\n'
            '[dev-dependencies]\noutside = "0.1.0"\n',
            {},
        ),
    }

    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as temporary:
            workspace, outside = Path(temporary) / "workspace", Path(temporary) / "outside"
            write_crate(outside, "outside", "")
            for name, (enabled, manifest, files) in cls.MEMBERS.items():
                write_crate(
                    workspace / name,
                    name,
                    f"\n[features]\nextra = {json.dumps(enabled)}\n" + manifest,
                )
                for path, text in files.items():
                    (workspace / name / path).parent.mkdir(exist_ok=True)
                    (workspace / name / path).write_text(text)
            members = json.dumps(list(cls.MEMBERS))
            (workspace / "Cargo.toml").write_text(
                f'[workspace]\nmembers = {members}\nresolver = "2"\n'
                f'[patch.crates-io]\noutside = {{ path = {json.dumps(str(outside))} }}\n'
            )
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace", "--all-features"], universe_folder="bazel/dev-crates")]\n'
                "FEATURE_OFF_TESTS = True\n"
                "PACKAGE_LIST = False\n"
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)
            cls.build_files = {name: (workspace / name / "BUILD.bazel").read_text() for name in cls.MEMBERS}

    def assert_without_features(self, member, *targets):
        """The member's tests without features are `targets`."""
        build = self.build_files[member]
        found = tuple(
            kind
            for kind in ("unit_tests", "test_it", "test_open", "doc_tests")
            if f'name = "{kind}_no_features"' in build
        )
        self.assertEqual(found, targets, member)

    def test_a_cfg_that_a_unit_test_program_answers_gives_no_unit_tests(self):
        self.assert_without_features("tests_or_feature")
        self.assert_without_features("neither", "doc_tests")

    def test_a_cfg_that_only_drops_code_gives_no_unit_tests(self):
        self.assert_without_features("feature")
        self.assert_without_features("tests_and_feature")
        self.assert_without_features("documented_without_feature", "doc_tests")

    def test_code_that_only_the_build_without_features_compiles_gives_unit_tests(self):
        self.assert_without_features("no_feature", "unit_tests", "doc_tests")
        self.assert_without_features("in_a_macro", "unit_tests", "doc_tests")

    def test_a_predicate_over_several_lines_is_read_whole(self):
        self.assert_without_features("platform_without_feature", "unit_tests", "doc_tests")

    def test_integration_tests_leave_the_unit_test_program_alone(self):
        self.assert_without_features("in_an_integration_test")

    def test_an_integration_test_that_needs_a_feature_does_not_run_again(self):
        self.assert_without_features("integration_test_needs_feature", "unit_tests", "test_open", "doc_tests")

    def test_an_outside_dependency_gives_unit_tests_unless_it_is_a_dev_dependency(self):
        self.assert_without_features("outside_dependency", "unit_tests", "doc_tests")
        self.assert_without_features("dev_dependency", "doc_tests")


class StatedFeaturesTest(unittest.TestCase):
    def generate(self, manifest):
        """Runs the generator on a workspace of one crate, `member`, whose
        integration tests run again without features, with a file
        tests/open.rs and `manifest` after its features `extra` and `more`.
        Returns the run and the BUILD file."""
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "workspace"
            write_crate(workspace / "member", "member", "\n[features]\nextra = []\nmore = []\n" + manifest)
            (workspace / "member/src/lib.rs").write_text('#[cfg(not(feature = "extra"))]\nfn stub() {}\n')
            (workspace / "member/tests").mkdir()
            (workspace / "member/tests/open.rs").write_text("#[test]\nfn opens() {}\n")
            (workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["member"]\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace", "--all-features"], universe_folder="bazel/dev-crates")]\n'
                "FEATURE_OFF_TESTS = True\n"
                "PACKAGE_LIST = False\n"
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            run = subprocess.run(
                [sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, capture_output=True, text=True
            )
            build = workspace / "member/BUILD.bazel"
            return run, build.read_text() if build.exists() else ""

    def test_a_test_that_states_no_features_fails_the_generator(self):
        run, _ = self.generate("")
        self.assertNotEqual(run.returncode, 0)
        for part in (
            "member/tests/open.rs",
            'required-features = ["<feature>"]',
            "required-features = []",
            "extra, more",
        ):
            self.assertIn(part, run.stderr)

    def test_a_test_that_requires_a_feature_does_not_run_again(self):
        run, build = self.generate('\n[[test]]\nname = "open"\nrequired-features = ["extra"]\n')
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn('name = "test_open",', build)
        self.assertNotIn('name = "test_open_no_features",', build)


class UntestedTargetTest(unittest.TestCase):
    def generate(self, library):
        """Runs the generator on a workspace of one crate, `member`, whose
        library says `test = false` and holds the source `library`, and whose
        binary `tool` says so too. Returns the run and the BUILD file."""
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "workspace"
            write_crate(
                workspace / "member",
                "member",
                '\n[lib]\ntest = false\n\n[[bin]]\nname = "tool"\npath = "src/main.rs"\ntest = false\n',
            )
            (workspace / "member/src/lib.rs").write_text(library)
            (workspace / "member/src/main.rs").write_text("fn main() {}\n")
            (workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["member"]\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
                "PACKAGE_LIST = False\n"
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            run = subprocess.run(
                [sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, capture_output=True, text=True
            )
            build = workspace / "member/BUILD.bazel"
            return run, build.read_text() if build.exists() else ""

    def test_a_target_that_says_test_false_gets_no_test_target(self):
        run, build = self.generate("// #[test] in a comment is no test.\n#[cfg(test)]\nmod support {}\n")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn("\nrust_library(\n", build)
        self.assertNotIn("rust_test", build)

    def test_a_test_in_such_a_target_fails_the_generator(self):
        for attribute in ("#[test]", "#[tokio::test(start_paused = true)]", "#[cfg_attr(unix, test)]"):
            with self.subTest(attribute):
                run, _ = self.generate(f"{attribute}\nfn adds() {{}}\n")
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("`test = false` for the target `member`", run.stderr)

    # A macro for other crates whose body makes a test, among braces that close
    # nothing.
    MACRO = r"""#[macro_export]
#[doc(hidden)]
macro_rules! cases {
    ($name:ident) => {
        // A closing brace in a comment: }
        /* and in /* a nested */ one: } */
        const TEXT: &[&str] = &["}", "\"}", r#"a " and a }"#];
        const CHARACTERS: [char; 3] = ['}', '\'', '\u{7d}'];
        fn borrow<'a>(text: &'a str) -> &'a str { text }

        #[test]
        fn $name() {}
    };
}
"""
    # Macros for other crates, where the one that makes the test is called by
    # the other's body.
    NESTED_MACROS = """#[macro_export]
macro_rules! one_case {
    ($name:ident) => { #[test] fn $name() {} };
}
#[macro_export]
macro_rules! every_case {
    ($($name:ident)*) => { $($crate::one_case!($name);)* };
}
"""

    def test_a_test_that_a_macro_makes_for_its_callers_is_not_the_files(self):
        for library in (
            self.MACRO,
            "#[macro_export(local_inner_macros)]\nmacro_rules! cases (($name:ident) => { #[test] fn $name() {} };);\n",
            '// Call it as cases!(adds).\nconst CALL: &str = "cases!(adds)";\n' + self.MACRO,
            self.NESTED_MACROS,
            "/* #[test] */\nconst ATTRIBUTE: &str = \"#[test]\";\n",
        ):
            with self.subTest(library):
                run, build = self.generate(library)
                self.assertEqual(run.returncode, 0, run.stderr)
                self.assertNotIn("rust_test", build)

    def test_a_files_own_test_beside_a_macro_fails_the_generator(self):
        for library in (
            self.MACRO + "#[test]\nfn adds() {}\n",
            "#[test]\nfn adds() {}\n" + self.MACRO,
            self.MACRO + "cases!(adds);\n",
            self.NESTED_MACROS + "every_case!(adds);\n",
            # Only the crate can call a macro that it does not export.
            "macro_rules! cases {\n    ($name:ident) => { #[test] fn $name() {} };\n}\n",
        ):
            with self.subTest(library):
                run, _ = self.generate(library)
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("`test = false` for the target `member`", run.stderr)


class ConfigurationSelectTest(unittest.TestCase):
    """Where an attribute selects on the configuration: `member` is built by
    `dev` and `linux`, which test it, and by `untested`, which does not, and
    `worker` builds `worker` alone."""

    def generate(self, *configurations):
        """The targets of the BUILD file that the generator writes for
        `member`, by name, with `configurations` beside the ones above."""
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "workspace"
            write_crate(workspace / "helper", "helper", "")
            write_crate(workspace / "worker", "worker", "")
            write_crate(
                workspace / "member",
                "member",
                '\n[features]\nextra = []\n\n[dependencies]\nhelper = { path = "../helper" }\n',
            )
            (workspace / "member/build.rs").write_text("fn main() {}\n")
            (workspace / "member/tests").mkdir()
            (workspace / "member/tests/it.rs").write_text("")
            (workspace / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["helper", "member", "worker"]\nresolver = "2"\n'
            )
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                "CONFIGS = [\n"
                '    Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates"),\n'
                f'    Config("linux", ["{LINUX}"], ["--workspace"], tests=True),\n'
                f'    Config("untested", ["{LINUX}"], ["--workspace"]),\n'
                f'    Config("worker", ["{LINUX}"], ["-p", "worker"]),\n'
                + "".join(f"    {configuration},\n" for configuration in configurations)
                + "]\n"
                "PACKAGE_LIST = False\n"
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(Path(temporary) / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)
            build = (workspace / "member/BUILD.bazel").read_text()
        targets = {}
        for text in build.split("\n)\n"):
            name = text.partition('\n    name = "')[2].partition('"')[0]
            targets[name] = text + "\n"
        return targets

    def test_configurations_that_agree_give_no_select(self):
        targets = self.generate()
        for name in ("build_script", "member", "unit_tests", "doc_tests", "test_it"):
            attributes = targets[name].partition("    target_compatible_with = ")[0]
            self.assertIn("    deps = [", attributes, name)
            self.assertNotIn("select(", attributes, name)
        # The target is incompatible with `worker`, which builds no `member`.
        self.assertIn('"//conditions:default": ["@platforms//:incompatible"],', targets["member"])

    def test_configurations_that_differ_give_a_select_with_its_default(self):
        targets = self.generate(
            f'Config("extra", ["{LINUX}"], ["--workspace", "--features", "member/extra"], tests=True)'
        )

        def selected(*configurations):
            """crate_features where `extra` alone turns on the feature."""
            return (
                "    crate_features = select({\n"
                + "".join(f'        "//bazel/config:{name}": [],\n' for name in configurations)
                + '        "//bazel/config:extra": [\n'
                '            "extra",\n'
                "        ],\n"
                '        "//conditions:default": [],\n'
                "    }),\n"
            )

        for name in ("build_script", "member"):
            self.assertIn(selected("dev", "linux", "untested"), targets[name], name)
        for name in ("unit_tests", "doc_tests", "test_it"):
            self.assertIn(selected("dev", "linux"), targets[name], name)
        # The dependencies agree.
        self.assertIn('    deps = [\n        "//helper:helper",\n    ] + [\n', targets["member"])


class CargoCallsTest(unittest.TestCase):
    """What one run starts, for a workspace whose configurations `dev` and
    `again` are the same cargo command."""

    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            workspace = directory / "workspace"
            write_crate(workspace / "member", "member", "")
            (workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["member"]\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [\n'
                '    Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates"),\n'
                '    Config("again", [HOST], ["--workspace"]),\n'
                f'    Config("linux", ["{LINUX}"], ["--workspace"]),\n'
                f'    Config("phone", ["{LINUX}"], ["--workspace"], cfgs=["phone"]),\n'
                ']\n'
                'PACKAGE_LIST = False\n'
            )
            env = dict(os.environ, CARGO_HOME=str(directory / "cargo-home"), RUSTC_WRAPPER="")
            subprocess.run(
                [CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=dict(env, RUSTC=RUSTC), check=True
            )
            for name, program in (("CARGO", CARGO), ("RUSTC", RUSTC)):
                logged = directory / name
                logged.write_text(f'#!/bin/sh\necho "$RUSTFLAGS $*" >> "{logged}.log"\nexec "{program}" "$@"\n')
                logged.chmod(0o755)
                env[name] = str(logged)
            subprocess.run([sys.executable, str(GENERATOR), "--root", str(workspace)], env=env, check=True)
            cls.cargo = (directory / "CARGO.log").read_text().splitlines()
            cls.rustc = (directory / "RUSTC.log").read_text().splitlines()

    def test_configurations_with_one_cargo_command_ask_cargo_once(self):
        trees = [call for call in self.cargo if " tree " in call]
        self.assertEqual(len(trees), 3, trees)

    def test_cargo_asks_rustc_nothing_twice(self):
        self.assertEqual(sorted(self.rustc), sorted(set(self.rustc)))


class RustFactsTest(unittest.TestCase):
    """--check over a workspace whose Rust files are empty, with what the
    generator reads of them in a folder of facts."""

    LIBRARY = 'const TEXT: &str = include_str!("../text.txt");\n#[path = "../shared.rs"]\nmod shared;\n'

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = Path(temporary.name)
        self.workspace = directory / "workspace"
        self.facts = directory / "facts/member/rust_facts.json"
        self.facts.parent.mkdir(parents=True)
        write_crate(self.workspace / "member", "member", "\n[lib]\ntest = false\n")
        self.sources = {
            "member/src/lib.rs": self.LIBRARY,
            "member/shared.rs": "",
            "member/build.rs": "mod steps;\nfn main() {}\n",
            "member/steps.rs": 'const STEP: &str = include_str!("step.txt");\n',
        }
        self.write_sources()
        (self.workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["member"]\nresolver = "2"\n')
        (self.workspace / "bazel").mkdir()
        (self.workspace / "bazel/build_gen_config.py").write_text(
            'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
            "PACKAGE_LIST = False\n"
        )
        self.env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(directory / "cargo"))
        subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=self.workspace, env=self.env, check=True)
        self.generate().check_returncode()

    def write_sources(self):
        for path, text in self.sources.items():
            (self.workspace / path).write_text(text)

    def generate(self, *arguments):
        return subprocess.run(
            [sys.executable, str(GENERATOR), "--root", str(self.workspace), *arguments],
            env=self.env,
            capture_output=True,
            text=True,
        )

    def write_facts(self):
        self.write_sources()
        subprocess.run(
            [sys.executable, str(RUST_FACTS), str(self.facts), *self.sources], cwd=self.workspace, check=True
        )
        return self.facts.read_text()

    def check(self):
        """--check over the sources' facts and names alone."""
        self.write_facts()
        for path in self.sources:
            (self.workspace / path).write_text("")
        return self.generate("--check", "--rust-facts", str(self.facts.parent.parent))

    def test_current_files_pass(self):
        run = self.check()
        self.assertEqual(run.returncode, 0, run.stderr)

    def test_code_the_generator_does_not_read_leaves_the_facts_alone(self):
        before = self.write_facts()
        self.sources["member/src/lib.rs"] += "pub fn added() {}\n"
        self.assertEqual(self.write_facts(), before)

    def test_a_new_included_file_makes_the_build_file_stale(self):
        self.sources["member/src/lib.rs"] += 'const MORE: &str = include_str!("../more.txt");\n'
        run = self.check()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("member/BUILD.bazel", run.stderr)

    def test_a_file_that_a_build_scripts_module_includes_makes_the_build_file_stale(self):
        self.sources["member/steps.rs"] = 'const STEP: &str = include_str!("other.txt");\n'
        run = self.check()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("member/BUILD.bazel", run.stderr)

    def test_a_module_named_by_path_makes_the_build_file_stale(self):
        self.sources["member/more.rs"] = ""
        self.sources["member/src/lib.rs"] += '#[path = "../more.rs"]\nmod more;\n'
        run = self.check()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("member/BUILD.bazel", run.stderr)

    def test_a_new_target_makes_the_build_file_stale(self):
        self.sources["member/src/main.rs"] = "fn main() {}\n"
        run = self.check()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("member/BUILD.bazel", run.stderr)

    def test_a_test_in_a_target_without_tests_fails(self):
        self.sources["member/shared.rs"] = "#[test]\nfn adds() {}\n"
        run = self.check()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("`test = false` for the target `member`", run.stderr)


if __name__ == "__main__":
    CARGO, RUSTC = (str(Path(path).absolute()) for path in sys.argv[1:3])
    # Each test runs gen.py as a program of its own, which imports rust_facts.
    os.environ["PYTHONPATH"] = str(GENERATOR.absolute().parent)
    unittest.main(argv=sys.argv[:1] + sys.argv[3:])
