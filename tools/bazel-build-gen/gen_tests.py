import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest


GENERATOR = Path(__file__).with_name("gen.py")
LINUX = "x86_64-unknown-linux-gnu"


def write_crate(directory, name, manifest):
    (directory / "src").mkdir(parents=True)
    (directory / "src/lib.rs").write_text("")
    (directory / "Cargo.toml").write_text(
        f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n' + manifest
    )


class LinkCpuCountTest(unittest.TestCase):
    def test_link_targets_select_cpu_count(self):
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary)
            write_crate(workspace / "bridge", "bridge", '\n[lib]\ncrate-type = ["rlib", "staticlib", "cdylib"]\n')
            (workspace / "Cargo.toml").write_text('[workspace]\nmembers = ["bridge"]\nresolver = "2"\n')
            (workspace / "bazel").mkdir()
            (workspace / "bazel/build_gen_config.py").write_text(
                'CONFIGS = [Config("dev", [HOST], ["--workspace"], universe_folder="bazel/dev-crates")]\n'
                'CPU_COUNT = {"bridge": {"link": {"//release:optimized_thin_lto": 4}}}\n'
            )
            env = dict(os.environ, CARGO=CARGO, RUSTC=RUSTC, CARGO_HOME=str(workspace / "cargo"))
            subprocess.run([CARGO, "generate-lockfile", "--offline"], cwd=workspace, env=env, check=True)
            subprocess.run(
                [sys.executable, str(GENERATOR), "--root", str(workspace), "--crates-of", "bridge"],
                env=env,
                check=True,
            )

            build = (workspace / "bridge/BUILD.bazel").read_text()
            properties = (
                'exec_properties = select({\n'
                '        "//release:optimized_thin_lto": {"cpu_count": "4"},\n'
                '        "//conditions:default": {},\n'
                '    }),'
            )
            for kind in ("rust_static_library", "rust_shared_library"):
                target = build.split(f"\n{kind}(\n", 1)[1].split("\n)\n", 1)[0]
                self.assertIn(properties, target)
            self.assertEqual(build.count("exec_properties"), 2)


class BuildToolDependenciesTest(unittest.TestCase):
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


if __name__ == "__main__":
    CARGO, RUSTC = (str(Path(path).absolute()) for path in sys.argv[1:3])
    unittest.main(argv=sys.argv[:1] + sys.argv[3:])
