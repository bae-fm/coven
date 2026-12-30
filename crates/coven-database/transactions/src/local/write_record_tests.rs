use super::*;
use crate::test_support::{local_write, AppStore};
use coven_database_base::{DbError, RowIdentity, SyncedTable};
use coven_merge::Timestamp;
use std::collections::BTreeMap;
use std::time::UNIX_EPOCH;

#[test]
fn exhausted_write_numbers_return_an_error_before_timestamp_exhaustion() {
    let store = AppStore::open(
        vec![SyncedTable::new("notes", RowIdentity::SharedKey)],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)",
    );
    store.in_write(|db, call, _| {
        let device = DeviceId(41);
        // Starting at timestamp zero permits one more timestamp than the
        // positive write-number representation has identities.
        let latest = Timestamp::new(Timestamp::MAX_MILLISECONDS, u16::MAX - 1, device).unwrap();
        let timestamp = coven_format::merge_fields::encode_timestamp(&latest).unwrap();
        coven_database_domains::merge::write_commit::record_write(
            db,
            &timestamp,
            u64::MAX,
            0,
            None,
        );
        let error = changed(db, call, device, UNIX_EPOCH, BTreeMap::new()).unwrap_err();
        assert!(matches!(error, DbError::WriteNumberExhausted));
    });
}

/// Finding the rows a write moves reads only rows that were shown before
/// it: an inserted row's shown values are read once, for its change, and
/// its generation and stored audiences once.
#[test]
fn an_inserted_row_is_read_once() {
    let store = AppStore::open(
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ],
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,
             parent TEXT NOT NULL REFERENCES parents(id) ON DELETE CASCADE)",
    );
    local_write(&store, |files| {
        files.execute("INSERT INTO parents VALUES('p')", [])?;
        for i in 0..20 {
            files.execute("INSERT INTO children VALUES(?1,'p')", [format!("c{i}")])?;
        }
        Ok::<_, DbError>(())
    })
    .unwrap();
    let statements = store.on_writer(|writer, _| writer.profiled_statements());
    let reads = statements
        .iter()
        .filter(|s| s.sql.starts_with("SELECT \"id\",\"parent\" FROM main.\"children\""))
        .count();
    assert_eq!(reads, 20);
    // Its stored generations are read once too, by the merge store that its
    // operations, its record and its merge share.
    let generations = statements
        .iter()
        .filter(|s| s.sql.starts_with("SELECT r.id,r.generation,w.id,w.timestamp,w.number,w.read_through,w.slot,w.schema_version FROM _coven_rows r"))
        .count();
    assert_eq!(generations, 21);
    // And the audiences its keys are stored in, once for every key the write
    // changed together, for the merge's views before and after the write, and
    // by no key's own statement.
    let audiences = statements
        .iter()
        .filter(|s| {
            s.sql.starts_with("WITH k(t,k) AS (VALUES (?,?)")
                && s.sql.contains("FROM k CROSS JOIN _coven_rows r")
        })
        .count();
    assert_eq!(audiences, 1);
    let one_key_at_a_time = statements
        .iter()
        .filter(|s| s.sql.starts_with("SELECT DISTINCT table_name,key,audience FROM _coven_rows"))
        .count();
    assert_eq!(one_key_at_a_time, 0);
}

/// A write's rows are recorded on statements SQLite prepares once a write,
/// not once a row: binding each row's table, key and audience to coven's
/// cached reads of its stored generations and losses never makes SQLite
/// parse and plan them again, so a write of twenty rows prepares its
/// statements again exactly as often as one of five.
#[test]
fn recording_a_writes_rows_prepares_no_statement_again_per_row() {
    let store = AppStore::open(
        vec![SyncedTable::new("parents", RowIdentity::SharedKey)],
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY)",
    );
    let mut prepared_again = Vec::new();
    for rows in [0..1, 1..6, 6..26] {
        local_write(&store, |files| {
            for i in rows {
                files.execute("INSERT INTO parents VALUES(?1)", [format!("p{i}")])?;
            }
            Ok::<_, DbError>(())
        })
        .unwrap();
        prepared_again.push(reprepares(&store.on_writer(|writer, _| writer.profiled_statements())));
    }
    assert_eq!(prepared_again[2], prepared_again[1]);
}

/// How many times SQLite prepared each statement again during one write.
fn reprepares(statements: &[sqlive::ProfiledStatement]) -> BTreeMap<String, i32> {
    let mut first = BTreeMap::new();
    let mut again = BTreeMap::new();
    for statement in statements {
        let at = *first.entry(statement.sql.clone()).or_insert(statement.reprepares);
        if statement.reprepares > at {
            again.insert(statement.sql.clone(), statement.reprepares - at);
        }
    }
    again
}

/// The executions a write's rows record.
mod execution_capture {
    use crate::test_support::{local_write, queued_records, text_key, write_batch, AppStore};
    use coven_database_base::{DbError, RowIdentity, SyncedTable};
    use coven_database_domains::test_support::{join_circle, Classified};
    use coven_format::value::Value;
    use coven_format::write::{Half, RowExecution, Step};
    use coven_foundation::id_source::CircleId;
    use coven_merge::{Audience, Operation, RowId};

    const SCHEMA: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, title TEXT);
    CREATE TABLE reviews(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id) ON DELETE CASCADE ON UPDATE CASCADE, body TEXT);
    CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id) ON DELETE SET NULL, body TEXT);
    CREATE TABLE marks(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id));
    CREATE TRIGGER unmark AFTER DELETE ON tracks WHEN NOT coven_applying() BEGIN DELETE FROM marks WHERE track=old.id; END;
    CREATE TRIGGER audit AFTER DELETE ON reviews WHEN NOT coven_applying() BEGIN UPDATE notes SET body='review gone' WHERE id='audited'; END;";

    fn tables() -> Vec<SyncedTable> {
        vec![
            SyncedTable::new("tracks", RowIdentity::SharedKey).shared_trigger("unmark"),
            SyncedTable::new("reviews", RowIdentity::SharedKey).shared_trigger("audit"),
            SyncedTable::new("notes", RowIdentity::SharedKey),
            SyncedTable::new("marks", RowIdentity::SharedKey),
        ]
    }

    fn database() -> AppStore {
        let store = AppStore::open(tables(), SCHEMA);
        write_batch(
            &store,
            "INSERT INTO tracks VALUES('t','Song');
             INSERT INTO reviews VALUES('r','t','good');
             INSERT INTO notes VALUES('n','t','listen');
             INSERT INTO notes VALUES('audited',NULL,'');
             INSERT INTO marks VALUES('m','t');",
        );
        store
    }

    fn row(table: &str, key: &str) -> RowId {
        RowId { table: table.into(), key: text_key(key), audience: Audience::Store }
    }

    /// Each step of the row's cause, or `None` for a direct step.
    fn origin(operations: &Classified, table: &str, key: &str) -> Vec<Option<(RowId, u32)>> {
        operations.origin(&row(table, key))
    }

    fn cause(table: &str, key: &str, sequence: u32) -> Option<(RowId, u32)> {
        Some((row(table, key), sequence))
    }

    /// Deleting a track cascades to its review and sets its note's reference
    /// to NULL; a trigger's own deletes and updates stay direct, even one fired
    /// by the cascade (§9.6).
    #[test]
    fn foreign_key_actions_name_their_cause_and_trigger_writes_stay_direct() {
        let store = database();
        write_batch(&store, "DELETE FROM tracks WHERE id='t'");
        let operations = Classified::last(&store);
        let track = &operations.steps[&row("tracks", "t")];
        assert_eq!(track.len(), 1);
        assert!(matches!(track[0].change.operation, Operation::Delete));
        let deleted = track[0].sequence;
        assert_eq!(origin(&operations, "tracks", "t"), [None]);
        assert_eq!(origin(&operations, "reviews", "r"), [cause("tracks", "t", deleted)]);
        assert_eq!(origin(&operations, "notes", "n"), [cause("tracks", "t", deleted)]);
        assert_eq!(origin(&operations, "marks", "m"), [None]);
        assert_eq!(origin(&operations, "notes", "audited"), [None]);
        // SET NULL writes exactly the reference column, from generation one.
        let note = &operations.steps[&row("notes", "n")][0];
        let Operation::Update(columns) = &note.change.operation else {
            panic!("SET NULL is an update")
        };
        assert_eq!(note.change.generation, 1);
        assert_eq!(columns.keys().collect::<Vec<_>>(), ["track"]);
        assert_eq!(columns["track"].value, Value::Null);
        assert!(columns["track"].parents.is_empty());
    }

    /// A primary-key update is a delete and an insert at one position; the
    /// child's ON UPDATE CASCADE names the delete half as its cause.
    #[test]
    fn a_key_update_is_two_halves_at_one_position() {
        let store = database();
        // The mark's and note's references have no ON UPDATE action.
        write_batch(
            &store,
            "DELETE FROM marks; UPDATE notes SET track=NULL; UPDATE tracks SET id='u' WHERE id='t'",
        );
        let operations = Classified::last(&store);
        let old = &operations.steps[&row("tracks", "t")][0];
        let new = &operations.steps[&row("tracks", "u")][0];
        assert_eq!(old.sequence, new.sequence);
        assert!(old.half == Half::OldKey && matches!(old.change.operation, Operation::Delete));
        assert!(new.half == Half::Whole && matches!(new.change.operation, Operation::Insert(_)));
        assert_eq!(origin(&operations, "reviews", "r"), [cause("tracks", "t", old.sequence)]);
        let review = &operations.steps[&row("reviews", "r")][0];
        let Operation::Update(columns) = &review.change.operation else {
            panic!("ON UPDATE CASCADE is an update")
        };
        assert_eq!(columns["track"].value, Value::Text("u".into()));
        // The new reference names the parent's new row, as it is now.
        assert_eq!(columns["track"].parents.values().next().unwrap().row, row("tracks", "u"));
    }

    /// Statements that revisit a row keep every step; a row inserted and
    /// deleted again in one write has steps and no net change (§9.6, D5).
    #[test]
    fn revisited_and_cancelled_rows_keep_each_operation() {
        let store = database();
        write_batch(
            &store,
            "UPDATE reviews SET body='better' WHERE id='r';
             UPDATE reviews SET body='best' WHERE id='r';
             INSERT INTO tracks VALUES('gone','Brief');
             DELETE FROM tracks WHERE id='gone';",
        );
        let operations = Classified::last(&store);
        assert_eq!(origin(&operations, "reviews", "r"), [None, None]);
        let record = queued_records(&store).pop().unwrap();
        let review =
            record.parts[0].rows.iter().find(|change| change.row == row("reviews", "r")).unwrap();
        assert_eq!(review.execution.steps.len(), 2);
        assert!(review.execution.steps[0].sequence < review.execution.steps[1].sequence);
        let cancelled: Vec<&RowExecution> = record.parts[0]
            .executions
            .iter()
            .filter(|execution| execution.row == row("tracks", "gone"))
            .collect();
        assert_eq!(cancelled.len(), 1);
        let steps = &cancelled[0].execution.steps;
        assert!(matches!(steps[0].change.operation, Operation::Insert(_)));
        assert!(matches!(steps[1].change.operation, Operation::Delete));
        assert_eq!(steps[1].change.generation, 1);
        assert!(record.parts[0].rows.iter().all(|change| change.row != row("tracks", "gone")));
    }

    fn join(store: &AppStore, circle: CircleId) {
        store.on_writer(|writer, _| join_circle(writer, store.device, circle));
    }

    /// A row whose own update changes its audience moves: a delete of its old
    /// audience's row and an insert of the new one's, both halves at the
    /// update's position, and a later update continues from that insert. No
    /// foreign key acts on the delete (§15.4, D5).
    #[test]
    fn a_move_is_two_halves_at_one_position() {
        const NOTE: &str = "00000000-0000-4000-8000-0000000000a1";
        let store = AppStore::open(
            vec![
                SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience")
            ],
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, body TEXT)",
        );
        let circle = CircleId(uuid::Uuid::from_u128(10));
        join(&store, circle);
        write_batch(
            &store,
            "INSERT INTO notes VALUES('00000000-0000-4000-8000-0000000000a1','store','draft')",
        );
        let audience = circle.to_string();
        local_write(&store, |files| {
            files.execute(
                "UPDATE notes SET audience=?1, body='moved' WHERE id=?2",
                [&audience, NOTE],
            )?;
            files.execute("UPDATE notes SET body='later' WHERE id=?1", [NOTE])?;
            Ok::<_, DbError>(())
        })
        .unwrap();
        let operations = Classified::last(&store);
        let old = row("notes", NOTE);
        let new = RowId { audience: Audience::Circle(circle), ..old.clone() };
        let [delete] = &operations.steps[&old][..] else { panic!("one step in the store") };
        let [insert, later] = &operations.steps[&new][..] else {
            panic!("two steps in the circle")
        };
        assert_eq!(delete.sequence, insert.sequence);
        assert_eq!([delete.half, insert.half, later.half], [Half::Move, Half::Move, Half::Whole]);
        assert_eq!((delete.change.generation, insert.change.generation), (1, 0));
        assert_eq!(delete.change.operation, Operation::Delete);
        let Operation::Insert(columns) = &insert.change.operation else {
            panic!("the move inserts")
        };
        assert_eq!(columns["body"].value, Value::Text("moved".into()));
        assert_eq!(columns["audience"].value, Value::Text(circle.to_string()));
        assert_eq!(later.change.generation, 1);
        assert!(operations.causes.is_empty());
    }

    const ALBUM: &str = "00000000-0000-4000-8000-0000000000a2";
    const OLD_TRACK: &str = "00000000-0000-4000-8000-0000000000a3";
    const NEW_TRACK: &str = "00000000-0000-4000-8000-0000000000a4";

    /// Albums whose audience their tracks follow, one album in the store with
    /// one track, on a device in a circle.
    fn albums(deferred: bool) -> (AppStore, CircleId) {
        let schema = if deferred {
            "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL);
             CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
               album TEXT NOT NULL REFERENCES albums(id) DEFERRABLE INITIALLY DEFERRED, body TEXT)"
        } else {
            "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL);
             CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
               album TEXT NOT NULL REFERENCES albums(id), body TEXT)"
        };
        let store = AppStore::open(
            vec![
                SyncedTable::new("albums", RowIdentity::IndependentUuid)
                    .audience_column("audience"),
                SyncedTable::new("tracks", RowIdentity::IndependentUuid).audience_from("album"),
            ],
            schema,
        );
        let circle = CircleId(uuid::Uuid::from_u128(10));
        join(&store, circle);
        write_batch(
            &store,
            "INSERT INTO albums VALUES('00000000-0000-4000-8000-0000000000a2','store');
             INSERT INTO tracks VALUES('00000000-0000-4000-8000-0000000000a3',
               '00000000-0000-4000-8000-0000000000a2','draft')",
        );
        (store, circle)
    }

    /// Each step's position, half, generation and whether it deletes.
    fn shape(steps: &[Step]) -> Vec<(u32, Half, u64, bool)> {
        steps
            .iter()
            .map(|step| {
                let delete = step.change.operation == Operation::Delete;
                (step.sequence, step.half, step.change.generation, delete)
            })
            .collect()
    }

    /// The album's move carries its tracks at its own position: the track that
    /// was there before the write, and the one the write inserted before the
    /// move, each a delete of its store row and an insert of its circle row. A
    /// later update of a carried track continues from that insert (§15.4, D5).
    #[test]
    fn a_move_carries_the_rows_that_follow_its_audience() {
        let (store, circle) = albums(false);
        let audience = circle.to_string();
        local_write(&store, |files| {
            files.execute("INSERT INTO tracks VALUES(?1,?2,'new')", [NEW_TRACK, ALBUM])?;
            files
                .execute("UPDATE albums SET audience=?1 WHERE id=?2", [audience.as_str(), ALBUM])?;
            files.execute("UPDATE tracks SET body='later' WHERE id=?1", [OLD_TRACK])?;
            Ok::<_, DbError>(())
        })
        .unwrap();
        let operations = Classified::last(&store);
        let moved = |table: &str, key: &str| {
            let stored = row(table, key);
            let carried = RowId { audience: Audience::Circle(circle), ..stored.clone() };
            (shape(&operations.steps[&stored]), shape(&operations.steps[&carried]))
        };
        assert_eq!(
            moved("albums", ALBUM),
            (vec![(1, Half::Move, 1, true)], vec![(1, Half::Move, 0, false)])
        );
        assert_eq!(
            moved("tracks", OLD_TRACK),
            (
                vec![(1, Half::Move, 1, true)],
                vec![(1, Half::Move, 0, false), (2, Half::Whole, 1, false)]
            )
        );
        assert_eq!(
            moved("tracks", NEW_TRACK),
            (
                vec![(0, Half::Whole, 0, false), (1, Half::Move, 1, true)],
                vec![(1, Half::Move, 0, false)]
            )
        );
        assert!(operations.causes.is_empty());
    }

    /// A track whose album the write deletes and adds again in the circle,
    /// under a deferred key, stays where it was while it has no album, and
    /// follows the album at its insert (§15.4, D5).
    #[test]
    fn an_insert_carries_the_rows_still_naming_its_key() {
        let (store, circle) = albums(true);
        let audience = circle.to_string();
        local_write(&store, |files| {
            files.execute("DELETE FROM albums WHERE id=?1", [ALBUM])?;
            files.execute("UPDATE tracks SET body='orphan' WHERE id=?1", [OLD_TRACK])?;
            files.execute("INSERT INTO albums VALUES(?1,?2)", [ALBUM, audience.as_str()])?;
            Ok::<_, DbError>(())
        })
        .unwrap();
        let operations = Classified::last(&store);
        let stored = row("tracks", OLD_TRACK);
        let carried = RowId { audience: Audience::Circle(circle), ..stored.clone() };
        assert_eq!(
            shape(&operations.steps[&stored]),
            vec![(1, Half::Whole, 1, false), (2, Half::Move, 1, true)]
        );
        assert_eq!(shape(&operations.steps[&carried]), vec![(2, Half::Move, 0, false)]);
    }
}
