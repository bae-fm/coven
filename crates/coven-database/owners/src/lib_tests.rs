use crate::test_support::TestStore;
use crate::DatabaseBuilder;
use coven_database_base::OpenError;

#[tokio::test]
async fn required_builder_choices_are_typed() {
    let store = TestStore::new();
    for (builder, expected) in [
        (DatabaseBuilder::new(store.directory(), crate::test_utils::BUILD), "synced_tables"),
        (
            DatabaseBuilder::new(store.directory(), crate::test_utils::BUILD).synced_tables(vec![]),
            "migrations",
        ),
    ] {
        assert!(
            matches!(builder.open().await.err().unwrap(), OpenError::MissingConfiguration { field } if field == expected)
        );
    }
}

pub(crate) fn lean_model(runner: &std::ffi::OsStr, input: serde_json::Value) -> serde_json::Value {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let mut child = Command::new(runner)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
}
