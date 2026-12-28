"""What gen.py reads of a workspace's Rust files, as one JSON object of each
file's facts by its path.

Usage: python3 rust_facts.py OUT PATH...

gen.py reads nothing else of a Rust file but its name. The check of the
generated Bazel files (rust_facts.bzl) takes these facts in place of the files,
so an edit that changes no fact runs no check.
"""

import itertools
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
    # Whether the file holds a test of its own (holds_test).
    holds_test: bool
    # The code that only a build without a feature compiles: "all" when there
    # is some, "doc" when the only such code is a `cfg_attr(not(feature …),
    # doc = …)` example, and "" when there is none.
    without_feature: str
    # Whether a unit test program, where `test` is set, compiles code without
    # the features that one with them all lacks.
    tests_without_feature: bool
    # Whether an inner `#![cfg(…)]` at the top of the file leaves the file
    # empty in a build without features.
    needs_feature: bool


# The start of a cfg! or of a cfg or cfg_attr attribute, up to its predicate.
CFG = re.compile(r"\bcfg(?:_attr)?!?\s*\(")
# The start of an inner cfg attribute, up to its predicate.
INNER_CFG = re.compile(r"#!\[\s*cfg\s*\(")
# Inner attributes alone, which is what comes before an inner attribute of the
# file itself: one after an item belongs to a module inside the file.
INNER_ATTRIBUTES = re.compile(r"(?:\s*#!\[[^\]]*\])*\s*")
OPERATOR = re.compile(r"(all|any|not)\s*\((.*)\)", re.DOTALL)
FEATURE = re.compile(r"feature\s*=")
DOC_ATTRIBUTE = re.compile(r"doc\s*=")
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
# Where a comment, a string or a character literal starts, and all of it but a
# block comment, which can hold others. A lifetime has no closing quote.
NOT_CODE = re.compile(
    r'//[^\n]*'
    r'|/\*'
    r'|\b[bc]?r(?P<hashes>#*)"[\s\S]*?"(?P=hashes)'
    r'|"(?:\\[\s\S]|[^"\\])*"'
    r"|'(?:\\.[^'\n]*|[^'\\\n])'"
)
BLOCK_COMMENT_MARK = re.compile(r"/\*|\*/")
# A macro_rules! that other crates can call, up to the delimiter that opens its
# body.
EXPORTED_MACRO = re.compile(
    r"#\[\s*macro_export\b[^\]]*\]\s*(?:#\[[^\]]*\]\s*)*"
    r"macro_rules\s*!\s*(?:r#)?(\w+)\s*(?=[{(\[])"
)
DELIMITER = re.compile(r"[{}()\[\]]")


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


def code_of(text):
    """`text` with a space in place of each comment, string and character
    literal."""
    parts, end = [], 0
    while found := NOT_CODE.search(text, end):
        parts.append(text[end:found.start()])
        end = found.end()
        depth = int(found[0] == "/*")
        while depth:
            mark = BLOCK_COMMENT_MARK.search(text, end)
            depth += 1 if mark[0] == "/*" else -1
            end = mark.end()
    parts.append(text[end:])
    return " ".join(parts)


def after_group(code, start):
    """The position after the delimiter that closes the one at `start`."""
    depth = 0
    for delimiter in DELIMITER.finditer(code, start):
        depth += 1 if delimiter[0] in "{([" else -1
        if not depth:
            return delimiter.end()
    return len(code)


def holds_test(text):
    """RustFacts.holds_test of a file. A test in the body of an exported
    macro_rules! is for the crates that call the macro, so it is not the file's
    own, unless the file calls the macro, directly or through another of its
    macros. The generator reads one file at a time, so it does not see that
    another file of the same target calls an exported macro."""
    code = code_of(text)
    outside, bodies, end = [], [], 0
    for macro in EXPORTED_MACRO.finditer(code):
        # A macro that a body defines is a part of that body.
        if macro.start() < end:
            continue
        body_end = after_group(code, macro.end())
        outside.append(code[end : macro.end()])
        bodies.append((macro[1], code[macro.end() : body_end]))
        end = body_end
    outside.append(code[end:])
    own = " ".join(outside)
    while called := [macro for macro in bodies if re.search(rf"\b{macro[0]}\s*!\s*[{{(\[]", own)]:
        for macro in called:
            bodies.remove(macro)
            own += " " + macro[1]
    return TEST_MAKER.search(own) is not None


def arguments(text, start):
    """The comma-separated arguments inside the parenthesis that opens just
    before `start` in `text`."""
    found, depth, begin = [], 0, start
    for end in range(start, len(text)):
        if text[end] == "(":
            depth += 1
        elif text[end] == ")" and depth:
            depth -= 1
        elif text[end] in ",)" and not depth:
            found.append(text[begin:end].strip())
            if text[end] == ")":
                break
            begin = end + 1
    return [argument for argument in found if argument]


def operands(predicate):
    """The operator of a cfg predicate and its operands, or None and the
    predicate where it is a name."""
    operator = OPERATOR.fullmatch(predicate)
    if not operator:
        return None, [predicate]
    return operator[1], arguments(operator[2] + ")", 0)


def other_names(predicate):
    """The names in a cfg predicate other than `test` and the features, such as
    `unix`."""
    operator, inner = operands(predicate)
    if operator:
        return set().union(*map(other_names, inner))
    return set() if predicate == "test" or FEATURE.match(predicate) else {predicate}


def holds(predicate, features, names):
    """Whether a cfg predicate holds in a unit test program: `test` is set,
    every feature is set where `features` is true and none where it is false,
    and of the other names those in `names` are set."""
    operator, inner = operands(predicate)
    if not operator:
        if FEATURE.match(predicate):
            return features
        return predicate == "test" or predicate in names
    values = [holds(argument, features, names) for argument in inner]
    if operator == "not":
        return not values[0]
    return any(values) if operator == "any" else all(values)


def tests_without_feature(text):
    """RustFacts.tests_without_feature of a file: a cfg that holds only without
    the features, or a `cfg!` whose value they change. A `cfg_attr` that adds
    documentation changes no code."""
    code = LINE_COMMENT.sub("", text)
    for start in CFG.finditer(code):
        # The first argument of a cfg!, a cfg or a cfg_attr is its predicate.
        parts = arguments(code, start.end())
        if not parts or (len(parts) > 1 and DOC_ATTRIBUTE.match(parts[1])):
            continue
        others = sorted(other_names(parts[0]))
        for count in range(len(others) + 1):
            for names in itertools.combinations(others, count):
                without, full = (holds(parts[0], features, names) for features in (False, True))
                if without != full and (without or "!" in start[0]):
                    return True
    return False


def needs_feature(text):
    """RustFacts.needs_feature of a file: an inner `#![cfg(…)]` of the file
    itself that holds in no test program without features, whichever of its
    other names are set."""
    code = LINE_COMMENT.sub("", text)
    for start in INNER_CFG.finditer(code):
        parts = arguments(code, start.end())
        if not parts or not INNER_ATTRIBUTES.fullmatch(code[: start.start()]):
            continue
        others = sorted(other_names(parts[0]))
        if not any(
            holds(parts[0], False, names)
            for count in range(len(others) + 1)
            for names in itertools.combinations(others, count)
        ):
            return True
    return False


def read_rust_file(path):
    """The facts of the Rust file at `path`."""
    text = path.read_text(encoding="utf-8")
    return RustFacts(
        includes=sorted(set(INCLUDE.findall(text))),
        module_paths=sorted(set(MODULE_PATH.findall(text))),
        modules=[list(module) for module in sorted(set(MODULE_DECLARATION.findall(text)))],
        holds_test=holds_test(text),
        without_feature=without_feature(text),
        tests_without_feature=tests_without_feature(text),
        needs_feature=needs_feature(text),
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
