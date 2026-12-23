"""Exercise scripts/publish_crates.py on small workspaces."""

from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
import unittest

import publish_crates

OURS = "https://example.com/ours"


def package(name, *dependencies, **fields):
    return {
        "name": name,
        "version": "0.1.0",
        "publish": None,
        "description": "A crate.",
        "license": "Apache-2.0",
        "repository": OURS,
        "dependencies": [{"name": dependency} for dependency in dependencies],
        **fields,
    }


class UploadOrder(unittest.TestCase):
    def test_a_crate_follows_its_dependencies_and_an_unpublished_one_is_left_out(self):
        packages = [package("app", "middle", "serde"), package("example", "app", publish=[]), package("middle", "zero"), package("zero")]
        self.assertEqual([p["name"] for p in publish_crates.upload_order(packages)], ["zero", "middle", "app"])

    def test_crates_that_depend_on_each_other_are_refused(self):
        with self.assertRaisesRegex(SystemExit, "one -> two -> one"):
            publish_crates.upload_order([package("one", "two"), package("two", "one")])


class Blocked(unittest.TestCase):
    def test_a_name_of_another_project_blocks_the_crate_and_its_dependents(self):
        packages = [package("taken"), package("ours"), package("app", "taken", "ours")]
        registered = {
            "taken": {"repository": "https://example.com/theirs", "versions": {"0.1.14"}},
            "ours": {"repository": OURS, "versions": {"0.0.0"}},
        }
        self.assertEqual(
            publish_crates.blocked(packages, {}, registered),
            {
                "taken": ["crates.io has a crate taken of another project (https://example.com/theirs)"],
                "app": ["it depends on taken"],
            },
        )

    def test_a_patched_dependency_and_missing_metadata_block_a_crate(self):
        reasons = publish_crates.blocked(
            [package("reads", "parser", description=None)], {"parser": {"git": "https://example.com/fork"}}, {}
        )
        self.assertEqual(
            reasons["reads"],
            [
                "its manifest has no description",
                "the workspace takes parser from https://example.com/fork, and a published crate takes it from crates.io",
            ],
        )


class RetryTime(unittest.TestCase):
    def test_the_refusal_of_crates_io_names_the_time(self):
        message = (
            "error: failed to publish: You have published too many new crates in a short period of time. "
            "Please try again after Wed, 23 Dec 2026 04:10:00 GMT and see https://crates.io/docs/rate-limits for more details."
        )
        self.assertEqual(publish_crates.retry_time(message), datetime(2026, 12, 23, 4, 10, tzinfo=timezone.utc))

    def test_another_failure_names_none(self):
        self.assertIsNone(publish_crates.retry_time("error: failed to verify package tarball"))


class Upload(unittest.TestCase):
    def test_an_upload_with_no_token_names_the_missing_secret(self):
        environment = {name: value for name, value in os.environ.items() if name != "CARGO_REGISTRY_TOKEN"}
        script = Path(publish_crates.__file__)
        result = subprocess.run([sys.executable, script, "upload"], env=environment, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("no secret CARGO_REGISTRY_TOKEN", result.stderr)


if __name__ == "__main__":
    unittest.main()
