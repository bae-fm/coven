"""Tests of the crate lock check (crate_lock.py) on locks of a few crates."""

import copy
import json
import tempfile
import unittest
from pathlib import Path

import crate_lock

REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
GIT = "git+https://example.com/parser.git?rev=c1#c1"


def package(name, version, source=None, checksum=None, dependencies=()):
    entry = {"name": name, "version": version, "dependencies": list(dependencies)}
    if source:
        entry["source"] = source
    if checksum:
        entry["checksum"] = checksum
    return entry


def crate(name, version, repository, **attrs):
    return {"name": name, "version": version, "repository": repository, **attrs}


CARGO_LOCK = {
    "package": [
        package("app", "0.1.0", dependencies=["parser", "syn 2.0.0"]),
        package("parser", "0.1.0", GIT, dependencies=["syn 3.0.0"]),
        package("syn", "2.0.0", REGISTRY, "s2"),
        package("syn", "3.0.0", REGISTRY, "s3"),
        package("unused", "1.0.0", REGISTRY, "u1"),
    ]
}

# A generated universe: its root package is in no Cargo.lock of the workspace.
CRATE_LOCK = {
    "workspace_members": {"crates-universe 0.0.0": "bazel/crates"},
    "crates": {
        "crates-universe 0.0.0": crate(
            "crates-universe",
            "0.0.0",
            None,
            common_attrs={
                "deps": [{"id": "parser 0.1.0", "target": "parser"}],
                "proc_macro_deps": {
                    "common": [],
                    "selects": {"cfg(unix)": [{"id": "syn 2.0.0", "target": "syn"}]},
                },
            },
        ),
        "parser 0.1.0": crate(
            "parser",
            "0.1.0",
            {"Git": {"commitish": {"Rev": "c1"}, "remote": "https://example.com/parser.git"}},
            build_script_attrs={"deps": {"common": [{"id": "syn 3.0.0", "target": "syn"}]}},
        ),
        "syn 2.0.0": crate("syn", "2.0.0", {"Http": {"sha256": "s2", "url": "u"}}),
        "syn 3.0.0": crate("syn", "3.0.0", {"Http": {"sha256": "s3", "url": "u"}}),
    },
}


class CrateLockTest(unittest.TestCase):
    def setUp(self):
        self.cargo_lock = copy.deepcopy(CARGO_LOCK)
        self.app, self.parser, self.syn_2, self.syn_3, _ = self.cargo_lock["package"]

    def differences(self):
        return crate_lock.differences(self.cargo_lock, CRATE_LOCK)

    def test_a_current_lock_has_no_difference(self):
        self.assertEqual(self.differences(), [])

    def test_a_crate_that_cargo_updated_differs(self):
        self.syn_3.update(version="3.0.1", checksum="s31")
        self.parser["dependencies"] = ["syn 3.0.1"]
        self.assertEqual(
            self.differences(),
            [
                "In Cargo.lock, parser 0.1.0 does not depend on syn 3.0.0",
                "Cargo.lock does not pin syn 3.0.0",
            ],
        )

    def test_a_git_crate_at_another_commit_differs(self):
        self.parser["source"] = GIT.replace("c1", "c2")
        self.assertEqual(self.differences(), ["Cargo.lock pins parser 0.1.0 at c2, not c1"])

    def test_a_dependency_on_another_pinned_version_differs(self):
        self.parser["dependencies"] = ["syn 2.0.0"]
        self.assertEqual(self.differences(), ["In Cargo.lock, parser 0.1.0 does not depend on syn 3.0.0"])

    def test_a_member_at_another_version_differs(self):
        # A universe of the workspace's own manifest has members for roots.
        current = {
            "workspace_members": {"app 0.1.0": "app"},
            "crates": {"app 0.1.0": crate("app", "0.1.0", None)},
        }
        self.app["version"] = "0.2.0"
        self.assertEqual(crate_lock.differences(self.cargo_lock, current), ["Cargo.lock does not pin app 0.1.0"])

    def test_a_stale_lock_fails_and_names_each_repin_command(self):
        with tempfile.TemporaryDirectory() as folder:
            cargo_lock = Path(folder) / "Cargo.lock"
            crates = Path(folder) / "cargo-bazel-lock.json"
            cargo_lock.write_text('[[package]]\nname = "syn"\nversion = "3.0.1"\n')
            crates.write_text(
                json.dumps({"workspace_members": {}, "crates": {"syn 3.0.0": crate("syn", "3.0.0", None)}})
            )
            with self.assertRaises(SystemExit) as failure:
                crate_lock.main(["--repin", "format", "--repin", "repin", "--lock", str(cargo_lock), str(crates)])
        self.assertEqual(
            failure.exception.code,
            f"{crates} is out of date, so Bazel builds crates that {cargo_lock} does not pin:\n"
            "  Cargo.lock does not pin syn 3.0.0\n"
            "To repin the crates, run:\n  format\n  repin",
        )


if __name__ == "__main__":
    unittest.main()
