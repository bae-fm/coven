use super::*;
use crate::crate_code::CrateCode;
use owner_construction_policy::CompositionRoot;

/// A policy running every rule, with the given rows.
fn policy(rows: &str) -> Policy {
    Policy::fixture(&format!(
        r#"rules = ["crate-dependencies", "capability-boundaries", "database-boundary",
            "owner-dependencies", "retained-capability-parameters", "component-bundles",
            "capability-construction", "typed-errors", "conventions"]
        {rows}"#
    ))
}

fn root(path: &str, owner: &str, method: &str) -> CompositionRoot {
    CompositionRoot { path: path.into(), owner: owner.into(), method: method.into() }
}

fn check(workspace: &Workspace, policy: &Policy) -> Report {
    check_selected(workspace, policy, &[]).unwrap()
}

/// The report on `packages`, read as the checker reads the workspace.
fn check_selected(
    workspace: &Workspace,
    policy: &Policy,
    packages: &[String],
) -> Result<Report, UnknownPackage> {
    let code = CrateCode::read(workspace, policy);
    check_packages(workspace, &code, &TypeGraph::collect(&code.expanded, policy), policy, packages)
}

fn workspace(files: Vec<RustFile>) -> Workspace {
    Workspace {
        files,
        sql_files: Vec::new(),
        manifests: Vec::new(),
        workspace_dependencies: toml::Table::new(),
    }
}

#[test]
fn an_empty_workspace_passes() {
    assert!(check(&workspace(Vec::new()), &crate::gated_policy()).is_empty());
}

#[test]
fn test_only_duplicate_capability_names_pass() {
    let policy = policy(r#"capability_types = ["Clock"]"#);
    let report = check(
        &workspace(vec![
            RustFile::fixture("crates/first/src/lib.rs", "trait Clock {}"),
            RustFile::fixture("crates/second/src/lib.rs", "#[cfg(test)] struct Clock;"),
            RustFile::fixture("crates/second/src/lib_tests.rs", "struct Clock;"),
        ]),
        &policy,
    );
    assert!(report.is_empty(), "{:?}", report.lines());
}

/// Every rule but the conventions reads the same production code: a test
/// source and a test-only item may hold raw material and hand out what an
/// owner holds.
#[test]
fn test_code_answers_only_to_the_conventions() {
    let mut policy = crate::gated_policy();
    policy.capability_types.insert("DatabaseConnection".into());
    policy.internal_dependency_types.insert("DatabaseConnection".into());
    let report = check(
        &workspace(vec![
            RustFile::fixture(
                "crates/app-sync/src/lib.rs",
                r#"
                struct DatabaseConnection;
                struct Store { connection: DatabaseConnection }
                impl Store {
                    #[cfg(test)]
                    pub(crate) fn connection(&self) -> &DatabaseConnection { &self.connection }
                }
                #[cfg(test)] #[path = "lib_tests.rs"] mod tests;
                "#,
            ),
            RustFile::fixture(
                "crates/app-sync/src/lib_tests.rs",
                "use rusqlite::Connection; pub(crate) struct Probe { pub(crate) store: Store }",
            ),
        ]),
        &policy,
    );
    assert!(report.is_empty(), "{:?}", report.lines());
}

#[test]
fn tools_answer_to_the_conventions_but_not_to_the_capability_table() {
    let mut policy = crate::gated_policy();
    policy.tools.insert("report".into());
    let report = check(
        &workspace(vec![RustFile::fixture(
            "tools/report/src/main.rs",
            r#"
            use std::fs;
            pub(in crate::sources) fn read() {}
            "#,
        )]),
        &policy,
    );
    assert_eq!(
        report.lines(),
        vec![
            "tools/report/src/main.rs:3: pub(in path) visibility is forbidden".to_string(),
            "move an item needed elsewhere to where both callers can see it".to_string(),
        ],
    );
}

#[test]
fn crates_answer_to_every_rule() {
    let report = check(
        &workspace(vec![RustFile::fixture(
            "crates/app-merge/src/merge.rs",
            "fn now() { let _ = std::time::SystemTime::now(); }",
        )]),
        &crate::gated_policy(),
    );
    assert_eq!(
        report.lines(),
        vec![
            "crates/app-merge/src/merge.rs:1: system clock (current time) is used directly only in crates/app-foundation/src/clock.rs".to_string(),
            "reach a capability through the owner that holds it, given to you when you are built".to_string(),
        ],
    );
}

#[test]
fn one_exact_list_entry_allows_background_starts() {
    const PATH: &str = "crates/app-sync/src/fixture.rs";
    let mut rooted = policy(r#"capability_types = ["Clock"]"#);
    rooted.composition_roots.push(root(PATH, "Worker", "open"));
    rooted.background_starts = crate::gated_policy().background_starts;
    for (path, owner, method, allowed) in [
        (PATH, "Worker", "open", true),
        (PATH, "Worker", "other", false),
        (PATH, "Other", "open", false),
        ("crates/app-sync/src/elsewhere.rs", "Worker", "open", false),
    ] {
        let source = format!(
            "extern crate tokio; struct Other; struct Worker {{ clock: Clock }} impl {owner} {{ fn {method}(clock: Clock) {{ let _ = Worker {{ clock }}; tokio::spawn(async {{}}); }} }}"
        );
        let report = check(&workspace(vec![RustFile::fixture(path, &source)]), &rooted);
        let expected = if allowed { Vec::new() } else { unrooted_spawn(path) };
        assert_eq!(report.0, expected);
    }
    let source = "extern crate tokio; struct Worker { clock: Clock } impl Worker { fn open() { fn hidden(clock: Clock) { Worker { clock }; tokio::spawn(async {}); } } }";
    assert_eq!(
        check(&workspace(vec![RustFile::fixture(PATH, source)]), &rooted).0,
        unrooted_spawn(PATH)
    );
}

fn unrooted_spawn(path: &str) -> Vec<Finding> {
    vec![Finding::new(
        path,
        1,
        "thread or future spawn outside a composition root",
        "start background work only at a listed root, which must keep and stop it",
    )]
}

fn member(directory: &str, name: &str) -> crate::sources::Manifest {
    crate::sources::Manifest {
        relative_path: format!("{directory}/Cargo.toml"),
        table: format!("[package]\nname = {name:?}").parse().unwrap(),
    }
}

#[test]
fn package_selection_uses_manifest_names_and_directory_boundaries() {
    let mut workspace = workspace(vec![
        RustFile::fixture("tools/selected/src/main.rs", "pub(in crate::sources) fn read() {}"),
        RustFile::fixture(
            "tools/selected-other/src/main.rs",
            "pub(in crate::sources) fn read() {}",
        ),
    ]);
    workspace.manifests = vec![
        member("tools/selected", "selected-package"),
        member("tools/selected-other", "other-package"),
    ];
    let policy = policy(r#"tools = ["selected-package", "other-package"]"#);
    let all = check(&workspace, &policy);
    assert_eq!(all.0.len(), 2);
    let selected = check_selected(&workspace, &policy, &["selected-package".into()]).unwrap();
    assert_eq!(selected.0.len(), 1);
    assert_eq!(selected.0[0].path, "tools/selected/src/main.rs");
    let both =
        check_selected(&workspace, &policy, &["selected-package".into(), "other-package".into()])
            .unwrap();
    assert_eq!(both.0, all.0);
}

/// The files with findings when only `package` is selected, of a workspace
/// whose member `inner` lies inside its member `outer`, each with one finding.
fn selected_from_nested_members(package: &str) -> Vec<String> {
    let mut workspace = workspace(vec![
        RustFile::fixture("tools/outer/src/main.rs", "pub(in crate::sources) fn read() {}"),
        RustFile::fixture("tools/outer/inner/src/main.rs", "pub(in crate::sources) fn read() {}"),
    ]);
    workspace.manifests =
        vec![member("tools/outer", "outer"), member("tools/outer/inner", "inner")];
    let policy = policy(r#"tools = ["outer", "inner"]"#);
    let selected = check_selected(&workspace, &policy, &[package.into()]).unwrap();
    selected.0.into_iter().map(|finding| finding.path).collect()
}

#[test]
fn selecting_an_outer_member_leaves_out_the_member_inside_it() {
    assert_eq!(selected_from_nested_members("outer"), ["tools/outer/src/main.rs"]);
}

#[test]
fn selecting_an_inner_member_leaves_out_the_member_around_it() {
    assert_eq!(selected_from_nested_members("inner"), ["tools/outer/inner/src/main.rs"]);
}

#[test]
fn an_unknown_package_is_an_error() {
    let (workspace, policy) = (workspace(Vec::new()), policy(""));
    let result = check_selected(&workspace, &policy, &["missing".into()]);
    assert!(matches!(result, Err(UnknownPackage(package)) if package == "missing"));
}

#[test]
fn only_the_selected_rules_run() {
    let files = || {
        workspace(vec![
            RustFile::fixture("crates/first/src/lib.rs", "trait Clock {}"),
            RustFile::fixture(
                "crates/second/src/lib.rs",
                "struct Clock; pub(in crate::x) fn now() { let _ = std::time::SystemTime::now(); }",
            ),
        ])
    };
    let mut selected = crate::gated_policy();
    selected.capability_types.insert("Clock".into());
    let messages = |policy: &Policy| {
        check(&files(), policy).0.into_iter().map(|finding| finding.message).collect::<Vec<_>>()
    };
    selected.rules = [Rule::Conventions].into();
    assert_eq!(messages(&selected), ["pub(in path) visibility is forbidden"]);
    selected.rules = [Rule::CapabilityBoundaries].into();
    assert_eq!(
        messages(&selected),
        ["system clock (current time) is used directly only in crates/app-foundation/src/clock.rs"]
    );
}

#[test]
fn string_errors_are_refused_in_production_code_and_not_in_tests() {
    let report = check(
        &workspace(vec![
            RustFile::fixture(
                "crates/first/src/lib.rs",
                "fn g() -> Result<(), u8> { Ok(()) } fn run() -> Result<(), String> { g().map_err(|e| e.to_string()) }",
            ),
            RustFile::fixture(
                "crates/first/src/lib_tests.rs",
                "fn g() -> Result<(), u8> { Ok(()) } fn run() -> Result<(), String> { g().map_err(|e| e.to_string()) }",
            ),
        ]),
        &policy(""),
    );
    let lines = report.lines();
    assert!(lines[0].starts_with("crates/first/src/lib.rs:1: map_err"), "{lines:?}");
    assert!(lines[1].starts_with("crates/first/src/lib.rs:1: run returns"), "{lines:?}");
    assert_eq!(lines.len(), 3, "{lines:?}");
}

#[test]
fn database_boundary_reports_a_column_only_counted_up_unless_the_policy_lists_it() {
    let bump = || {
        vec![RustFile::fixture(
            "crates/app/src/bump.rs",
            "fn bump() {\n    let _ = \"UPDATE v SET version = version + 1\";\n}",
        )]
    };
    let policy = Policy::fixture(r#"rules = ["database-boundary"]"#);
    let lines = check(&workspace(bump()), &policy).lines();
    assert_eq!(
        lines[0],
        "crates/app/src/bump.rs:2: v.version is only ever counted up and never set to another value"
    );
    let listed = Policy::fixture(
        r#"rules = ["database-boundary"]
        [database]
        capability = "SQLite"
        counters = [{ column = "v.version", reason = "numbers the scans" }]
        [[capabilities]]
        name = "SQLite"
        homes = ["crates/app/src/"]
        "#,
    );
    assert!(check(&workspace(bump()), &listed).is_empty());
}
