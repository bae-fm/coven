"""What gen.py reads of a workspace's Rust files, as one JSON object of each
file's facts by its path.

Usage: python3 rust_facts.py OUT PATH...

gen.py reads nothing else of a Rust file but its name. The check of the
generated Bazel files (rust_facts.bzl) takes these facts in place of the files,
so an edit that changes no fact runs no check.
"""

import json
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class RustFacts:
    """What gen.py reads of one Rust file. Each list is sorted and names a
    thing once, so code that moves within the file changes no fact."""

    # The paths that include_str! and include_bytes! name.
    includes: list
    # The paths that #[path] attributes name.
    module_paths: list
    # [the path that its #[path] names or "", its name] of each module that
    # the file declares and that is in another file.
    modules: list
    # Whether the file holds a test.
    holds_test: bool
    # The code that only a build without a feature compiles: "all" when there
    # is some, "doc" when the only such code is a `cfg_attr(not(feature …),
    # doc = …)` example, and "" when there is none.
    without_feature: str


INCLUDE = re.compile(r'include_(?:str|bytes)!\(\s*"([^"]+)"')
MODULE_PATH = re.compile(r'#\[path\s*=\s*"([^"]+)"\]')
MODULE_DECLARATION = re.compile(
    r'^[ \t]*(?:#\[path\s*=\s*"([^"]+)"\]\s*)?(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', re.MULTILINE
)
# An attribute or a macro that makes a test: #[test], a framework's own
# (#[tokio::test], #[gpui::test], #[test_case]), #[cfg_attr(…, test)] and
# proptest! or quickcheck!.
TEST_MAKER = re.compile(
    r"#!?\[\s*(?:\w+\s*::\s*)*(?:test|test_case|rstest|property_test)\b"
    r"|#!?\[\s*cfg_attr\([^\]]*?,\s*(?:\w+\s*::\s*)*test\s*[(,)\]]"
    r"|\b(?:proptest|quickcheck)!"
)
LINE_COMMENT = re.compile(r"^\s*//.*$", re.MULTILINE)


def without_feature(text):
    """RustFacts.without_feature of a file: such code is under a `not(…)` cfg
    or a `cfg!` that names a feature."""
    if re.search(r"cfg!\([^;]*feature", text):
        return "all"
    found = ""
    for negation in re.finditer(r"\bnot\(", text):
        depth, end = 1, negation.end()
        while depth and end < len(text):
            depth += {"(": 1, ")": -1}.get(text[end], 0)
            end += 1
        if "feature" not in text[negation.start():end]:
            continue
        if not (
            re.search(r"cfg_attr\(\s*\Z", text[:negation.start()]) and re.match(r"\s*,\s*doc\s*=", text[end:])
        ):
            return "all"
        found = "doc"
    return found


def read_rust_file(path):
    """The facts of the Rust file at `path`."""
    text = path.read_text(encoding="utf-8")
    return RustFacts(
        includes=sorted(set(INCLUDE.findall(text))),
        module_paths=sorted(set(MODULE_PATH.findall(text))),
        modules=[list(module) for module in sorted(set(MODULE_DECLARATION.findall(text)))],
        holds_test=TEST_MAKER.search(LINE_COMMENT.sub("", text)) is not None,
        without_feature=without_feature(text),
    )


def load(folder):
    """The facts of each file by its path, from the files that this script
    wrote in `folder` and the folders below it."""
    return {
        name: RustFacts(**facts)
        for written in folder.rglob("*.json")
        for name, facts in json.loads(written.read_text(encoding="utf-8")).items()
    }


def main():
    out, *paths = sys.argv[1:]
    facts = {path: asdict(read_rust_file(Path(path))) for path in sorted(paths)}
    Path(out).write_text(json.dumps(facts, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
