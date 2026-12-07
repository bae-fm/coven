//! What the tests of a lint's findings share: comparing a lint's findings
//! with the lines of the fixture that end in `// finding` or hold
//! `/* finding */`, the form a line that ends in an opening brace takes. A
//! fixture that several lints check names the lints instead, without
//! `clippy::`, in the comment that ends the line: `// read_filter
//! read_aggregate`.

use std::path::Path;

use crate::support::{FIXTURES, Fixture};

/// A fixture's findings, checked against its own marks.
pub trait MarkedFindings {
    /// Checks that `lint` finds what each line of the fixture that ends in
    /// `// finding` or holds `/* finding */` holds, and nothing else, and that
    /// no mark of the fixture went unfulfilled.
    fn assert_findings(&self, lint: &str, diagnostics: &str);
}

impl MarkedFindings for Fixture<'_> {
    fn assert_findings(&self, lint: &str, diagnostics: &str) {
        assert_findings_marked(lint, diagnostics, &[self.source]);
    }
}

/// Checks that `lint` finds, in the compile that wrote `diagnostics`, what
/// each line of the fixture sources `marked` that ends in `// finding` or
/// holds `/* finding */` holds, once for each `/* finding */` it holds, and
/// what each line whose last comment names the lint (`// read_sort`) holds;
/// and nothing else; and that no mark went unfulfilled.
pub fn assert_findings_marked(lint: &str, diagnostics: &str, marked: &[&str]) {
    let mut found: Vec<(String, u64)> = Vec::new();
    for line in diagnostics.lines() {
        let diagnostic: serde_json::Value = serde_json::from_str(line).expect("a JSON diagnostic");
        let code = diagnostic["code"]["code"].as_str();
        assert_ne!(
            code,
            Some("unfulfilled_lint_expectations"),
            "the fixture's mark found nothing:\n{line}"
        );
        if code == Some(lint) {
            let primary = diagnostic["spans"]
                .as_array()
                .and_then(|spans| spans.iter().find(|span| span["is_primary"] == true))
                .expect("a finding has a primary span");
            let file = primary["file_name"].as_str().expect("a file name");
            found.push((
                marked_source(file, marked),
                primary["line_start"].as_u64().expect("a line number"),
            ));
        }
    }
    found.sort_unstable();

    let name = lint.trim_start_matches("clippy::");
    let mut expected: Vec<(String, u64)> = Vec::new();
    for source in marked {
        let fixture =
            std::fs::read_to_string(Path::new(FIXTURES).join(source)).expect("the fixture reads");
        for (number, text) in (1..).zip(fixture.lines()) {
            let count = text.matches("/* finding */").count()
                + text.rsplit_once("// ").map_or(0, |(_, comment)| {
                    comment.split_whitespace().filter(|word| *word == name).count()
                })
                + usize::from(text.trim_end().ends_with("// finding"));
            expected.extend(std::iter::repeat_n((source.to_string(), number), count));
        }
    }
    expected.sort_unstable();
    assert_eq!(found, expected, "the lines that hold findings, then the fixture's:\n{diagnostics}");
}

/// <path> with `/` as its only separator and no `\\?\` prefix. On Windows,
/// rustc and cargo write one path with both separators (a module's file
/// after the folder it was given with `/`, as `dependencies/src\database.rs`;
/// the dep-info's `D:\a\coven/tests\reads`) and some with the `\\?\`
/// prefix, so a comparison of paths reads each through this.
pub fn slash_path(path: &str) -> String {
    let path = path.replace('\\', "/");
    path.strip_prefix("//?/").map_or(path.clone(), str::to_string)
}

/// The fixture source of <marked> that the file <file> of a diagnostic is, or
/// <file> itself when it is none, read through `slash_path`.
pub fn marked_source(file: &str, marked: &[&str]) -> String {
    let file = slash_path(file);
    marked
        .iter()
        .find(|source| file.ends_with(*source))
        .map_or(file.clone(), |source| source.to_string())
}
