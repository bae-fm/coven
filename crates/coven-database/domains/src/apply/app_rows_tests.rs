use super::{Change, Plan};
use std::collections::{BTreeMap, BTreeSet};

/// Rows named by their position's letter, and the order `Plan::groups` gives.
fn plan(rows: usize) -> Plan {
    Plan::new(BTreeMap::from_iter(
        (0..rows).map(|row| (("rows".into(), vec![row as u8]), Change::Delete)),
    ))
}

fn groups(plan: &Plan) -> Vec<Vec<usize>> {
    plan.groups(&(0..plan.rows().len()).collect::<BTreeSet<_>>())
}

/// A child takes a parent that comes back with the value the child gives up:
/// the parent can't be inserted while the child still shows the value, so the
/// child changes first and its foreign key is checked at the commit.
#[test]
fn a_child_that_gives_its_value_up_goes_before_its_parent() {
    let (child, parent) = (0, 1);
    let mut claimed = plan(2);
    claimed.wait(parent, child);
    claimed.follow(child, parent);
    assert_eq!(groups(&claimed), [[child], [parent]]);
    // Without the claim the parent goes first.
    let mut free = plan(2);
    free.follow(child, parent);
    assert_eq!(groups(&free), [[parent], [child]]);
}

/// Rows that wait for each other make one group, after the rows they wait for
/// and before the rows that wait for them.
#[test]
fn rows_that_wait_for_each_other_are_one_group() {
    let mut plan = plan(6);
    for (row, other) in [(0, 1), (1, 2), (2, 3), (3, 1), (3, 4), (5, 2)] {
        plan.wait(row, other);
    }
    assert_eq!(groups(&plan), [vec![4], vec![1, 2, 3], vec![0], vec![5]]);
}
