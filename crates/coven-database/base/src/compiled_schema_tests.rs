use super::{check_compiled_fills, CompiledSchema};
use crate::{DbError, Fill, RowIdentity, SyncedTable};

const FILL: Fill = Fill { name: "index", triggers: &["t"], tables: &["i"], sql: "DELETE FROM i" };

#[test]
fn a_value_checks_the_fills_it_passed_once() {
    let compiled = CompiledSchema::new(&[]).unwrap();
    let tables = [SyncedTable::new("notes", RowIdentity::SharedKey)];
    let mut checks = 0;
    let mut check = |tables: &[SyncedTable], fills: &[Fill], passes: bool| {
        let checked = check_compiled_fills(&compiled, tables, fills, || {
            checks += 1;
            passes.then_some(()).ok_or(DbError::StoreClosed)
        });
        assert_eq!(checked.is_ok(), passes);
        checks
    };
    // A check that fails isn't recorded.
    assert_eq!(check(&tables, &[FILL], false), 1);
    assert_eq!(check(&tables, &[FILL], true), 2);
    assert_eq!(check(&tables, &[FILL], true), 2);
    assert_eq!(check(&tables, &[Fill { sql: "DELETE FROM j", ..FILL }], true), 3);
    assert_eq!(check(&[], &[FILL], true), 4);
}
