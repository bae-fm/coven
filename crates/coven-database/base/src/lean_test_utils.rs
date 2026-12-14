//! Running the Lean models the differential tests compare coven against.

use serde_json::Value;
use std::ffi::OsStr;
use std::io::Write as _;
use std::process::{Command, Stdio};

/// What the Lean runner at `runner` answers for `input`.
pub fn run_lean(runner: &OsStr, input: &Value) -> Value {
    let mut child = Command::new(runner)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start Lean merge runner");
    child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
    let result = child.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "Lean input {input}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let mut result: Value = serde_json::from_slice(&result.stdout).expect("Lean JSON result");
    sort_frozen(&mut result);
    result
}

/// Order the frozen records of a runner's `result`, which it lists in no
/// order of its own.
pub fn sort_frozen(result: &mut Value) {
    if let Some(frozen) = result.get_mut("frozen") {
        frozen.as_array_mut().expect("frozen records").sort_by_key(Value::to_string);
    }
}
