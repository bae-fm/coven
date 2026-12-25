use super::*;

fn provenance(generation: Option<u8>, setters: &[u8]) -> Provenance<u8> {
    Provenance { generation, setters: setters.to_vec(), execution: Vec::new(), causes: Vec::new() }
}

/// Only dropped sources are named, in the order of generation, setters,
/// execution and causes, with repeats.
#[test]
fn failed_sources_keep_role_order_and_repeats() {
    let provenance = Provenance {
        generation: Some(3),
        setters: vec![0, 2, 3],
        execution: vec![1, 0],
        causes: vec![3, 2],
    };
    assert_eq!(provenance.dropped_sources(&BTreeSet::from([1, 2, 3])), [3, 2, 3, 1, 3, 2]);
}

/// A cycle of causes drops only when a dropped change is one of its sources.
#[test]
fn a_cycle_with_no_dropped_cause_drops_nothing() {
    let caused_by = |causes: &[u8]| Provenance { causes: causes.to_vec(), ..provenance(None, &[]) };
    let mut changes = BTreeMap::from([(0, caused_by(&[1])), (1, caused_by(&[0]))]);
    let mut dropped = BTreeSet::new();
    drop_dependents(&changes, &mut dropped);
    assert_eq!(dropped, BTreeSet::new());
    changes.insert(1, caused_by(&[0, 2]));
    dropped.insert(2);
    drop_dependents(&changes, &mut dropped);
    assert_eq!(dropped, BTreeSet::from([0, 1, 2]));
}

/// Lean `DataDependency.retained` and `droppedSources` against
/// [`drop_dependents`] and [`Provenance::dropped_sources`] over generated
/// rows: each change has its own admission, an optional earlier generation
/// source and earlier replaced setters, with repeats.
#[test]
#[ignore = "requires COVEN_RECEIVE_LEAN"]
fn mg_differential_data_dependency() {
    use serde_json::{json, Value};
    use std::io::Write;
    use std::process::{Command, Stdio};
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    let mut cases = Vec::new();
    let mut actual = Vec::new();
    for _ in 0..400 {
        let length = 1 + next(6) as u8;
        // Keys run against the authored order, so the rule meets a change
        // before its sources and must follow a chain back.
        let key = |index: u8| length - 1 - index;
        let mut inputs = Vec::new();
        let mut changes = BTreeMap::new();
        let mut dropped = BTreeSet::new();
        for index in 0..length {
            let admitted = next(4) != 0;
            let earlier = |next: &mut dyn FnMut(u64) -> u64| next(u64::from(index)) as u8;
            let generation = (index > 0 && next(3) != 0).then(|| earlier(&mut next));
            let setters: Vec<u8> = if index == 0 {
                Vec::new()
            } else {
                (0..next(4)).map(|_| earlier(&mut next)).collect()
            };
            inputs.push(json!({ "base": admitted, "generation": generation, "setters": setters }));
            let keyed: Vec<u8> = setters.into_iter().map(key).collect();
            changes.insert(key(index), provenance(generation.map(key), &keyed));
            if !admitted {
                dropped.insert(key(index));
            }
        }
        drop_dependents(&changes, &mut dropped);
        cases.push(json!({ "check": "dependency", "changes": inputs }));
        actual.push(Value::Array(
            (0..length)
                .map(|index| {
                    // `key` is its own inverse: it turns keys back into indexes.
                    let sources: Vec<u8> = changes[&key(index)]
                        .dropped_sources(&dropped)
                        .into_iter()
                        .map(key)
                        .collect();
                    json!({"retained": !dropped.contains(&key(index)), "dropped": sources})
                })
                .collect(),
        ));
    }
    let runner = std::env::var("COVEN_RECEIVE_LEAN").expect("Lean receive runner");
    let mut child =
        Command::new(runner).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    child.stdin.take().unwrap().write_all(&serde_json::to_vec(&cases).unwrap()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let expected: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(Value::Array(actual), expected);
}
