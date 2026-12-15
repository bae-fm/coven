//! Receipt of foreign-key effects and direct changes of owned rows (§9.6).
//! Ana's, Ben's and Carol's devices declare every table `owner_only()`.
//! Mallory is another device of Ben's member whose app declares no owner
//! tables, so its writes carry whatever Ben's member did: what a receiver
//! accepts is decided by its own check alone.
use crate::database::tests::snapshots::snapshot_write::stream;
use crate::test_support::records;
use crate::test_support::store_row;
use crate::test_support::TestStore;
use crate::write::tests::author_judgement::{deliver, member, tables, ANA, BEN, SCHEMA};
use crate::write::tests::{count, sql};
use crate::StoreDatabase;
use coven_database_base::{
    LostValue, Replacement, RowAuthorizationFailure, RowIdentity, SyncedTable,
};
use coven_database_domains::judging::judge::*;
use coven_format::loss::AuthorizationFailure;
use coven_format::snapshot_rows::ChangeVerdict;
use coven_format::value::Value;
use coven_format::write::RowChange;
use coven_format::write::WriteRecord;
use coven_format::write_sources::ChangeId;
use coven_foundation::id_source::SequentialIds;
use coven_merge::RowId;
use coven_merge::{Audience, ColumnValue};

pub(crate) const CAROL: u8 = 3;

pub(crate) struct Devices {
    ana: StoreDatabase,
    ben: StoreDatabase,
    mallory: StoreDatabase,
    carol: StoreDatabase,
    /// A device of Carol's member that has received nothing.
    dan: StoreDatabase,
    _stores: Vec<TestStore>,
    ids: SequentialIds,
    tables: Vec<SyncedTable>,
    schema: &'static str,
}

/// Every table as Mallory's app declares it: the same, but none owner-only.
fn unchecked() -> Vec<SyncedTable> {
    tables()
        .into_iter()
        .map(|declared| {
            let plain = SyncedTable::new(&declared.name, RowIdentity::SharedKey);
            match declared.name.as_str() {
                "albums" => plain.shared_trigger("album_gone"),
                "reviews" => plain.shared_trigger("review_gone"),
                _ => plain,
            }
        })
        .collect()
}

impl Devices {
    pub(crate) async fn new() -> Self {
        Self::with(tables(), unchecked(), SCHEMA).await
    }

    /// The devices with Mallory's app declaring `unchecked` tables.
    pub(crate) async fn with(
        tables: Vec<SyncedTable>,
        unchecked: Vec<SyncedTable>,
        schema: &'static str,
    ) -> Self {
        let ids = SequentialIds::new();
        let stores: Vec<_> = (0..5).map(|_| TestStore::with_ids(&ids)).collect();
        let ana = stores[0].schema(tables.clone(), schema).await.unwrap();
        let ben = stores[1].schema(tables.clone(), schema).await.unwrap();
        let mallory = stores[2].schema(unchecked, schema).await.unwrap();
        let carol = stores[3].schema(tables.clone(), schema).await.unwrap();
        let dan = stores[4].schema(tables.clone(), schema).await.unwrap();
        let devices = Self { ana, ben, mallory, carol, dan, _stores: stores, ids, tables, schema };
        for db in [&devices.ana, &devices.ben, &devices.mallory, &devices.carol, &devices.dan] {
            devices.register(db);
        }
        devices
    }

    /// Every device's member, registered on `db`.
    fn register(&self, db: &StoreDatabase) {
        let stores = &self._stores;
        TestStore::register(db, stores[0].device(), ANA);
        TestStore::register(db, stores[1].device(), BEN);
        TestStore::register(db, stores[2].device(), BEN);
        TestStore::register(db, stores[3].device(), CAROL);
        TestStore::register(db, stores[4].device(), CAROL);
    }

    /// A new device of Carol's member that has received nothing, and its store.
    pub(crate) async fn fresh(&self) -> (TestStore, StoreDatabase) {
        let store = TestStore::with_ids(&self.ids);
        let db = store.schema(self.tables.clone(), self.schema).await.unwrap();
        self.register(&db);
        TestStore::register(&db, store.device(), CAROL);
        (store, db)
    }

    /// Ben's tracks, keys and album; Ana's reviews, comments, pin, labels and
    /// log; every device holds all of them.
    pub(crate) async fn seeded() -> Self {
        let devices = Self::new().await;
        sql(
            &devices.ben,
            "INSERT INTO tracks VALUES('t','Song'),('s','Other'),('w','Watched'),('p','Pinned');
             INSERT INTO keys VALUES('7'),('9');
             INSERT INTO albums VALUES('a');",
        )
        .await
        .unwrap();
        deliver(&devices.ben, &devices.ana).await;
        sql(
            &devices.ana,
            "INSERT INTO reviews VALUES('r','t','good'),('q','s','fine'),('watched','w','seen');
             INSERT INTO comments VALUES('c','r');
             INSERT INTO pins VALUES('pin','p');
             INSERT INTO labels VALUES('l7','7','free'),('l9','9','nine'),('m9',NULL,'other');
             INSERT INTO logs VALUES('log',0);",
        )
        .await
        .unwrap();
        for to in [&devices.ben, &devices.mallory, &devices.carol] {
            deliver(&devices.ben, to).await;
            deliver(&devices.ana, to).await;
        }
        devices
    }

    pub(crate) async fn close(self) {
        for db in [self.ana, self.ben, self.mallory, self.carol, self.dan] {
            db.close().await.unwrap();
        }
    }
}

/// Deliver one write, as its author's device published it.
pub(crate) async fn receive(
    to: &StoreDatabase,
    record: &WriteRecord,
) -> coven_database_base::ApplyOutcome {
    to.receive_stream(stream(record), || Ok(())).await.unwrap()
}

/// The verdict a device recorded for one original change.
pub(crate) fn verdict(db: &StoreDatabase, record: &WriteRecord, row: &RowId) -> ChangeVerdict {
    db.inspect_writer(|c, _| stored(c, &record.header, row).unwrap())
}

pub(crate) fn text(db: &StoreDatabase, sql: &'static str) -> Option<String> {
    db.inspect_writer(|c, _| c.query_row(sql, [], |r| r.get::<_, Option<String>>(0)).unwrap())
}

pub(crate) fn causes(record: &WriteRecord, rows: &[(&str, &str)]) -> Vec<ChangeId> {
    rows.iter()
        .map(|(table, k)| ChangeId { write: record.header.position, row: store_row(table, k) })
        .collect()
}

pub(crate) fn not_owner(owner: u8) -> ChangeVerdict {
    ChangeVerdict::NotAuthorized(AuthorizationFailure::NotOwner { owner: member(owner) })
}

/// The lost values of one table's row on a device.
async fn lost(db: &StoreDatabase, table: &str, row: &str) -> Vec<LostValue> {
    db.lost_values()
        .await
        .unwrap()
        .into_iter()
        .filter(|value| {
            value.table == table
                && value.key.0 == [sqlive::rusqlite::types::Value::Text(row.into())]
        })
        .collect()
}

/// Ben's member deletes his track: the cascade reaches Ana's review and on
/// to her comment, each recorded as derived from its causes, with no loss.
#[tokio::test]
async fn authorized_cascades_apply_and_record_their_causes() {
    let devices = Devices::seeded().await;
    sql(&devices.mallory, "DELETE FROM tracks WHERE id='t'").await.unwrap();
    let record = records(&devices.mallory).pop().unwrap();
    receive(&devices.ana, &record).await;
    assert_eq!(count(&devices.ana, "comments"), 0);
    assert_eq!(text(&devices.ana, "SELECT (SELECT id FROM reviews WHERE id='r')"), None);
    assert_eq!(verdict(&devices.ana, &record, &store_row("tracks", "t")), ChangeVerdict::Applied);
    assert_eq!(
        verdict(&devices.ana, &record, &store_row("reviews", "r")),
        ChangeVerdict::Derived(causes(&record, &[("tracks", "t")]))
    );
    assert_eq!(
        verdict(&devices.ana, &record, &store_row("comments", "c")),
        ChangeVerdict::Derived(causes(&record, &[("tracks", "t"), ("reviews", "r")]))
    );
    assert!(devices.ana.lost_values().await.unwrap().is_empty());
    // The author's own device recorded the same verdicts when it committed.
    assert_eq!(
        verdict(&devices.mallory, &record, &store_row("comments", "c")),
        verdict(&devices.ana, &record, &store_row("comments", "c"))
    );
    devices.close().await;
}

/// A write changing Ben's track and Ana's review directly: the track change
/// applies; the review change is Ana's to make, so it is a frozen loss
/// naming her, and her review keeps its body (§9.6).
#[tokio::test]
async fn a_direct_change_of_another_members_row_is_refused_alone() {
    let devices = Devices::seeded().await;
    sql(
        &devices.mallory,
        "UPDATE tracks SET title='kept' WHERE id='s'; UPDATE reviews SET body='mine' WHERE id='r'",
    )
    .await
    .unwrap();
    let record = records(&devices.mallory).pop().unwrap();
    receive(&devices.ana, &record).await;
    assert_eq!(text(&devices.ana, "SELECT title FROM tracks WHERE id='s'"), Some("kept".into()));
    assert_eq!(text(&devices.ana, "SELECT body FROM reviews WHERE id='r'"), Some("good".into()));
    assert_eq!(verdict(&devices.ana, &record, &store_row("reviews", "r")), not_owner(ANA));
    let lost = lost(&devices.ana, "reviews", "r").await;
    assert_eq!(lost.len(), 1);
    assert_eq!(
        lost[0].replaced_by,
        Replacement::NotAuthorized {
            write: record.header.position,
            reason: RowAuthorizationFailure::NotOwner { owner: member(ANA) },
        }
    );
    // Dismissing it changes no row.
    devices.ana.dismiss_lost_values(&lost).await.unwrap();
    assert!(lost_is_empty(&devices.ana, "reviews", "r").await);
    assert_eq!(text(&devices.ana, "SELECT body FROM reviews WHERE id='r'"), Some("good".into()));
    devices.close().await;
}

async fn lost_is_empty(db: &StoreDatabase, table: &str, row: &str) -> bool {
    lost(db, table, row).await.is_empty()
}

/// A shared trigger's write is direct even when a cascade fires it; the
/// unauthorized root of a cascade authorizes none of its effects.
#[tokio::test]
async fn trigger_writes_and_unauthorized_roots_authorize_nothing() {
    let devices = Devices::seeded().await;
    // The trigger on Ben's album writes Ana's review.
    sql(&devices.mallory, "DELETE FROM albums WHERE id='a'").await.unwrap();
    let trigger = records(&devices.mallory).pop().unwrap();
    // Deleting Ana's review directly cascades to her comment.
    sql(&devices.mallory, "DELETE FROM reviews WHERE id='r'").await.unwrap();
    let root = records(&devices.mallory).pop().unwrap();
    receive(&devices.ana, &trigger).await;
    receive(&devices.ana, &root).await;
    assert_eq!(verdict(&devices.ana, &trigger, &store_row("albums", "a")), ChangeVerdict::Applied);
    assert_eq!(verdict(&devices.ana, &trigger, &store_row("reviews", "r")), not_owner(ANA));
    assert_eq!(verdict(&devices.ana, &root, &store_row("reviews", "r")), not_owner(ANA));
    assert_eq!(verdict(&devices.ana, &root, &store_row("comments", "c")), not_owner(ANA));
    assert_eq!(count(&devices.ana, "albums"), 0);
    assert_eq!(count(&devices.ana, "comments"), 1);
    assert_eq!(text(&devices.ana, "SELECT body FROM reviews WHERE id='r'"), Some("good".into()));
    devices.close().await;
}

/// Set one column in a row change's net change and in each of its steps.
fn set(row: &mut RowChange, column: &str, value: Value) {
    for operation in std::iter::once(&mut row.change.operation)
        .chain(row.execution.steps.iter_mut().map(|step| &mut step.change.operation))
    {
        if let coven_merge::Operation::Update(columns) = operation {
            columns.insert(
                column.into(),
                ColumnValue { value: value.clone(), parents: Default::default() },
            );
        }
    }
}

/// Ben's key changing 7 to 8 sets Ana's label's reference NULL. Any other
/// payload makes it a direct change of her label.
#[tokio::test]
async fn forged_action_payloads_are_direct_changes() {
    let label = store_row("labels", "l7");
    let forge = |genuine: &WriteRecord, change: &dyn Fn(&mut RowChange)| {
        let mut forged = genuine.clone();
        change(forged.parts[0].rows.iter_mut().find(|row| row.row == label).unwrap());
        forged
    };
    let cases: [&dyn Fn(&mut RowChange); 3] = [
        // A changed scalar where the action writes NULL.
        &|row| set(row, "key", Value::Text("x".into())),
        // An additional column beside the action's.
        &|row| {
            set(row, "slot", Value::Text("taken".into()));
        },
        // The net change differs from the action that produced it.
        &|row| {
            let coven_merge::Operation::Update(columns) = &mut row.change.operation else {
                unreachable!("SET NULL is an update")
            };
            columns.get_mut("key").unwrap().value = Value::Text("y".into());
        },
    ];
    for case in cases {
        let devices = Devices::seeded().await;
        sql(&devices.mallory, "UPDATE keys SET id='8' WHERE id='7'").await.unwrap();
        let genuine = records(&devices.mallory).pop().unwrap();
        let forged = forge(&genuine, case);
        receive(&devices.ana, &forged).await;
        assert_eq!(verdict(&devices.ana, &forged, &label), not_owner(ANA));
        assert_eq!(verdict(&devices.ana, &forged, &store_row("keys", "7")), ChangeVerdict::Applied);
        // Without the action, Ana's label still points at Ben's old key, whose
        // deletion takes it out under its NO ACTION delete rule (§9.1).
        assert_eq!(count(&devices.ana, "labels"), 2);
        let lost = lost(&devices.ana, "labels", "l7").await;
        assert!(lost.iter().any(|value| matches!(
            &value.replaced_by,
            Replacement::NotAuthorized { reason: RowAuthorizationFailure::NotOwner { owner }, .. }
                if *owner == member(ANA)
        )));
        assert!(lost.iter().any(|value| matches!(value.replaced_by, Replacement::Rules(_))));
        // The genuine write's action applies on another device.
        receive(&devices.carol, &genuine).await;
        assert_eq!(
            verdict(&devices.carol, &genuine, &label),
            ChangeVerdict::Derived(causes(&genuine, &[("keys", "7")]))
        );
        assert_eq!(text(&devices.carol, "SELECT (SELECT key FROM labels WHERE id='l7')"), None);
        assert_eq!(count(&devices.carol, "labels"), 3);
        devices.close().await;
    }
}

/// Every device judges the same writes the same way, whichever arrives
/// first.
#[tokio::test]
async fn verdicts_agree_in_both_arrival_orders() {
    let devices = Devices::seeded().await;
    sql(
        &devices.mallory,
        "UPDATE reviews SET body='mine' WHERE id='q'; DELETE FROM tracks WHERE id='t'",
    )
    .await
    .unwrap();
    let forged = records(&devices.mallory).pop().unwrap();
    sql(&devices.ana, "UPDATE labels SET slot='ana' WHERE id='m9'").await.unwrap();
    let concurrent = records(&devices.ana).pop().unwrap();
    receive(&devices.carol, &forged).await;
    receive(&devices.carol, &concurrent).await;
    receive(&devices.ben, &concurrent).await;
    receive(&devices.ben, &forged).await;
    for db in [&devices.ben, &devices.carol] {
        assert_eq!(verdict(db, &forged, &store_row("reviews", "q")), not_owner(ANA));
        assert_eq!(
            verdict(db, &forged, &store_row("reviews", "r")),
            ChangeVerdict::Derived(causes(&forged, &[("tracks", "t")]))
        );
    }
    let state = |db: &StoreDatabase| {
        db.inspect_writer(|c, _| {
            c.query("SELECT id,body FROM reviews ORDER BY id", [], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .unwrap()
        })
    };
    assert_eq!(state(&devices.ben), state(&devices.carol));
    assert_eq!(
        devices.ben.lost_values().await.unwrap(),
        devices.carol.lost_values().await.unwrap()
    );
    devices.close().await;
}

/// Notes point at two tracks, each reference set NULL when its track goes.
const TWO_PARENTS: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, title TEXT);
CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,
  a TEXT REFERENCES tracks(id) ON DELETE SET NULL,
  b TEXT REFERENCES tracks(id) ON DELETE SET NULL, body TEXT);";

fn two_parents(owned: bool) -> Vec<SyncedTable> {
    ["tracks", "notes"]
        .into_iter()
        .map(|table| {
            let declared = SyncedTable::new(table, RowIdentity::SharedKey);
            if owned {
                declared.owner_only()
            } else {
                declared
            }
        })
        .collect()
}

/// Ben's tracks x and y, and Ana's note pointing at both, on every device.
async fn two_parent_devices() -> Devices {
    let devices = Devices::with(two_parents(true), two_parents(false), TWO_PARENTS).await;
    sql(&devices.ben, "INSERT INTO tracks VALUES('x','X'),('y','Y')").await.unwrap();
    deliver(&devices.ben, &devices.ana).await;
    sql(&devices.ana, "INSERT INTO notes VALUES('n','x','y','both')").await.unwrap();
    for to in [&devices.ben, &devices.mallory, &devices.carol] {
        deliver(&devices.ben, to).await;
        deliver(&devices.ana, to).await;
    }
    devices
}

/// Deleting both tracks in one write sets each of the note's references
/// NULL: the note's change is both actions combined, caused by both deletes.
/// When one delete is refused, the combined change goes with it, while the
/// other delete still applies (`dropped_contributing_root_no_effect`).
#[tokio::test]
async fn coalesced_actions_keep_every_cause_and_lose_with_any() {
    let devices = two_parent_devices().await;
    sql(&devices.mallory, "DELETE FROM tracks").await.unwrap();
    let genuine = records(&devices.mallory).pop().unwrap();
    let note = store_row("notes", "n");
    let change = genuine.parts[0].rows.iter().find(|row| row.row == note).unwrap();
    assert_eq!(change.execution.steps.len(), 2);
    receive(&devices.carol, &genuine).await;
    assert_eq!(
        verdict(&devices.carol, &genuine, &note),
        ChangeVerdict::Derived(causes(&genuine, &[("tracks", "x"), ("tracks", "y")]))
    );
    assert_eq!(
        text(&devices.carol, "SELECT coalesce(a,'') || coalesce(b,'') FROM notes"),
        Some(String::new())
    );
    // Track y's net change no longer is where its delete ends: its delete
    // causes nothing, and the note's combined change loses with it.
    let forged = inconsistent_root(&genuine);
    receive(&devices.ana, &forged).await;
    assert_eq!(
        verdict(&devices.ana, &forged, &store_row("tracks", "y")),
        ChangeVerdict::NotAuthorized(AuthorizationFailure::InvalidForeignKeyEffect)
    );
    assert_eq!(verdict(&devices.ana, &forged, &store_row("tracks", "x")), ChangeVerdict::Applied);
    assert_eq!(
        verdict(&devices.ana, &forged, &note),
        ChangeVerdict::Dependent(causes(&forged, &[("tracks", "y")]))
    );
    // The note keeps both written references; x's applied delete shows its
    // reference as NULL, as for any child whose parent went (§9.1).
    assert_eq!(
        text(&devices.ana, "SELECT coalesce(a,'-') || b FROM notes WHERE id='n'"),
        Some("-y".into())
    );
    let lost = lost(&devices.ana, "notes", "n").await;
    assert!(lost.iter().any(|value| matches!(
        &value.replaced_by,
        Replacement::DataDependency { sources, .. }
            if sources.len() == 1 && sources[0].table == "tracks"
    )));
    devices.close().await;
}

/// Set one column in a row change's net change only.
fn set_net(row: &mut RowChange, column: &str, value: Value) {
    if let coven_merge::Operation::Update(columns) = &mut row.change.operation {
        columns.get_mut(column).unwrap().value = value;
    }
}

/// The write with track y's net change an update its steps never made.
fn inconsistent_root(genuine: &WriteRecord) -> WriteRecord {
    let mut forged = genuine.clone();
    let y =
        forged.parts[0].rows.iter_mut().find(|row| row.row == store_row("tracks", "y")).unwrap();
    let title = y.sources.setters["title"].clone();
    y.change.operation = coven_merge::Operation::Update(
        [(
            "title".to_owned(),
            ColumnValue { value: Value::Text("still here".into()), parents: Default::default() },
        )]
        .into(),
    );
    y.old.clear();
    y.sources.setters = [("title".to_owned(), title)].into();
    forged
}

/// A snapshot carries every verdict with its data: the device loading it
/// shows the same refusals, and later changes built on a refused change
/// are judged against the loaded verdict.
#[tokio::test]
async fn snapshots_carry_verdicts_and_refusals() {
    let devices = Devices::seeded().await;
    sql(
        &devices.mallory,
        "UPDATE reviews SET body='mine' WHERE id='r'; DELETE FROM tracks WHERE id='s'",
    )
    .await
    .unwrap();
    let forged = records(&devices.mallory).pop().unwrap();
    receive(&devices.carol, &forged).await;
    let snapshot =
        crate::database::tests::snapshots::snapshot_write::frames(&devices.carol, Audience::Store)
            .await;
    let (id, prefix, input, _) = snapshot.input();
    crate::database::tests::snapshots::snapshot_write::load_one(&devices.dan, id, prefix, input)
        .await
        .unwrap();
    for row in [store_row("reviews", "r"), store_row("reviews", "q"), store_row("tracks", "s")] {
        assert_eq!(
            verdict(&devices.dan, &forged, &row),
            verdict(&devices.carol, &forged, &row),
            "{row:?}"
        );
    }
    assert_eq!(verdict(&devices.dan, &forged, &store_row("reviews", "r")), not_owner(ANA));
    assert_eq!(
        devices.dan.lost_values().await.unwrap(),
        devices.carol.lost_values().await.unwrap()
    );
    devices.close().await;
}

/// Codes have INTEGER keys that tags hold as text. Codes are unowned, so Ana
/// can insert one after the tag that references it, as a deferred key allows.
const AFFINITY: &str = "CREATE TABLE codes(id INT NOT NULL PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, code TEXT REFERENCES codes(id)
  ON DELETE CASCADE ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED);";

fn coded(owned: bool) -> Vec<SyncedTable> {
    let tags = SyncedTable::new("tags", RowIdentity::SharedKey);
    vec![
        SyncedTable::new("codes", RowIdentity::SharedKey),
        if owned { tags.owner_only() } else { tags },
    ]
}

/// SQLite compares Ana's text '7' with code 7 in the code's affinity, and a
/// cascade stores the new key 8 as the text '8'. Ben's delete and key update
/// reach her tag whether she inserted the code before or after the tag: his
/// own device commits them, and a receiver records the same derived change.
#[tokio::test]
async fn actions_across_affinities_are_actions() {
    for seed in [
        "INSERT INTO tags VALUES('k','7'); INSERT INTO codes VALUES(7);",
        "INSERT INTO codes VALUES(7); INSERT INTO tags VALUES('k','7');",
    ] {
        for (statement, left) in
            [("DELETE FROM codes", None), ("UPDATE codes SET id=8", Some("8".to_owned()))]
        {
            let devices = Devices::with(coded(true), coded(false), AFFINITY).await;
            sql(&devices.ana, seed).await.unwrap();
            deliver(&devices.ana, &devices.ben).await;
            deliver(&devices.ana, &devices.carol).await;
            sql(&devices.ben, statement).await.unwrap();
            let record = records(&devices.ben).pop().unwrap();
            let tag = store_row("tags", "k");
            let code = RowId {
                table: "codes".into(),
                key: coven_format::key::encode_key(&[Value::Integer(7)]).unwrap(),
                audience: Audience::Store,
            };
            let derived =
                ChangeVerdict::Derived(vec![ChangeId { write: record.header.position, row: code }]);
            assert_eq!(verdict(&devices.ben, &record, &tag), derived, "{seed} {statement}");
            receive(&devices.carol, &record).await;
            assert_eq!(verdict(&devices.carol, &record, &tag), derived, "{seed} {statement}");
            assert_eq!(text(&devices.carol, "SELECT (SELECT code FROM tags WHERE id='k')"), left);
            devices.close().await;
        }
    }
}

/// Ben's artists and album, keyed by artist and id; Ana's track refers to
/// its artist, and to its album through both columns.
const OVERLAP: &str = "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE albums(artist TEXT NOT NULL REFERENCES artists(id), id TEXT NOT NULL,
  PRIMARY KEY(artist,id));
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, artist TEXT REFERENCES artists(id), album TEXT,
  FOREIGN KEY(artist,album) REFERENCES albums(artist,id) ON UPDATE CASCADE ON DELETE CASCADE);";

fn overlapping(owned: bool) -> Vec<SyncedTable> {
    ["artists", "albums", "tracks"]
        .into_iter()
        .map(|table| {
            let mut declared = SyncedTable::new(table, RowIdentity::SharedKey);
            if table == "albums" {
                declared = declared.key_columns(["artist", "id"]);
            }
            if owned {
                declared.owner_only()
            } else {
                declared
            }
        })
        .collect()
}

/// Ben's artists a and b, his album (a, x), and Ana's track on it, on every
/// device.
async fn overlap_devices() -> Devices {
    let devices = Devices::with(overlapping(true), overlapping(false), OVERLAP).await;
    sql(&devices.ben, "INSERT INTO artists VALUES('a'),('b'); INSERT INTO albums VALUES('a','x');")
        .await
        .unwrap();
    deliver(&devices.ben, &devices.ana).await;
    sql(&devices.ana, "INSERT INTO tracks VALUES('t','a','x')").await.unwrap();
    for to in [&devices.ben, &devices.mallory, &devices.carol] {
        deliver(&devices.ben, to).await;
        deliver(&devices.ana, to).await;
    }
    devices
}

/// The cascade into Ana's track also writes its artist column, which its
/// artist reference shares. Changing the album's id leaves that reference as
/// it was; moving the album to an artist Ben inserts first points it at
/// that artist. Both are actions: Ben's device commits them and a receiver
/// records them as derived. Moving the album to an artist the write never
/// touches names that artist's incarnation in Ben's view, which no step
/// carries: receivers refuse it, so Ben's device refuses it too (§9.6,
/// B18 `Overlapping`).
#[tokio::test]
async fn actions_through_shared_columns_are_actions_when_the_write_names_their_parents() {
    for (statement, accepted) in [
        ("UPDATE albums SET id='y' WHERE id='x'", true),
        ("INSERT INTO artists VALUES('c'); UPDATE albums SET artist='c' WHERE id='x'", true),
        ("UPDATE albums SET artist='b' WHERE id='x'", false),
    ] {
        let devices = overlap_devices().await;
        let track = store_row("tracks", "t");
        let local = sql(&devices.ben, statement).await;
        assert_eq!(local.is_ok(), accepted, "{statement}: {local:?}");
        sql(&devices.mallory, statement).await.unwrap();
        let record = records(&devices.mallory).pop().unwrap();
        receive(&devices.carol, &record).await;
        let verdict = verdict(&devices.carol, &record, &track);
        if accepted {
            let own = records(&devices.ben).pop().unwrap();
            assert_eq!(
                cause_rows(&verdict),
                cause_rows(&crate::database::tests::sync::judge::verdict(
                    &devices.ben,
                    &own,
                    &track
                )),
                "{statement}"
            );
        } else {
            assert_eq!(verdict, not_owner(ANA), "{statement}");
        }
        devices.close().await;
    }
}

/// The rows a derived verdict names as causes.
fn cause_rows(verdict: &ChangeVerdict) -> Vec<RowId> {
    match verdict {
        ChangeVerdict::Derived(causes) => causes.iter().map(|cause| cause.row.clone()).collect(),
        verdict => panic!("not derived: {verdict:?}"),
    }
}

/// Ben's albums; Ana's notes show whether they hold an album, and her tracks
/// go with theirs. Each table has a VIRTUAL and a STORED generated column.
pub(crate) const GENERATED: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT,
  sort TEXT GENERATED ALWAYS AS (lower(title)) VIRTUAL,
  shout TEXT GENERATED ALWAYS AS (upper(title)) STORED);
CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, album TEXT REFERENCES albums(id) ON DELETE SET NULL,
  pinned INTEGER GENERATED ALWAYS AS (album IS NOT NULL) VIRTUAL,
  shown TEXT GENERATED ALWAYS AS (coalesce(album, 'loose')) STORED);
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, album TEXT REFERENCES albums(id) ON DELETE CASCADE);";

/// Deleting Ben's album, or replacing it, which deletes it first.
pub(crate) const ALBUM_GONE: [&str; 2] =
    ["DELETE FROM albums", "INSERT OR REPLACE INTO albums(id,title) VALUES('a','New')"];

pub(crate) fn generated_tables(owned: bool) -> Vec<SyncedTable> {
    ["albums", "notes", "tracks"]
        .into_iter()
        .map(|table| {
            let declared = SyncedTable::new(table, RowIdentity::SharedKey);
            if owned {
                declared.owner_only()
            } else {
                declared
            }
        })
        .collect()
}

/// The write with the note's net change setting its album where the action
/// set it NULL.
pub(crate) fn album_kept(genuine: &WriteRecord) -> WriteRecord {
    let mut forged = genuine.clone();
    let note =
        forged.parts[0].rows.iter_mut().find(|row| row.row == store_row("notes", "n")).unwrap();
    set_net(note, "album", Value::Text("a".into()));
    forged
}

/// Ben's album change sets Ana's note's album NULL and deletes her track.
/// Neither the note's net change nor the album's, when a replace renames it,
/// carries a generated column, as no step does (D5), so each matches its
/// steps exactly: Ben's device commits each write and a receiver records the
/// note and track as derived, with SQLite computing the generated columns. A
/// note whose net change differs from the action is still refused.
async fn generated_action(statement: &'static str, receipt: &mut impl Receipt) {
    let devices = Devices::with(generated_tables(true), generated_tables(false), GENERATED).await;
    sql(&devices.ben, "INSERT INTO albums(id,title) VALUES('a','Old')").await.unwrap();
    deliver(&devices.ben, &devices.ana).await;
    sql(
        &devices.ana,
        "INSERT INTO notes(id,album) VALUES('n','a'); INSERT INTO tracks VALUES('t','a')",
    )
    .await
    .unwrap();
    for to in [&devices.ben, &devices.carol] {
        deliver(&devices.ben, to).await;
        deliver(&devices.ana, to).await;
    }
    sql(&devices.ben, statement).await.unwrap();
    let genuine = records(&devices.ben).pop().unwrap();
    receipt.receive(&devices, &devices.carol, &genuine).await;
    let derived = ChangeVerdict::Derived(causes(&genuine, &[("albums", "a")]));
    for row in [store_row("notes", "n"), store_row("tracks", "t")] {
        assert_eq!(verdict(&devices.carol, &genuine, &row), derived, "{statement}");
    }
    assert_eq!(
        text(&devices.carol, "SELECT pinned || shown FROM notes"),
        Some("0loose".into()),
        "{statement}"
    );
    let forged = album_kept(&genuine);
    receipt.receive(&devices, &devices.ana, &forged).await;
    assert_eq!(
        verdict(&devices.ana, &forged, &store_row("notes", "n")),
        not_owner(ANA),
        "{statement}"
    );
    devices.close().await;
}

#[tokio::test]
async fn actions_on_rows_with_generated_columns_match_exactly_after_a_delete() {
    generated_action(ALBUM_GONE[0], &mut Observed(|_: &StoreDatabase, _: &WriteRecord| {})).await;
}

#[tokio::test]
async fn actions_on_rows_with_generated_columns_match_exactly_after_a_replace() {
    generated_action(ALBUM_GONE[1], &mut Observed(|_: &StoreDatabase, _: &WriteRecord| {})).await;
}

/// The receipts the model comparison checks (`judge_view::tests`), each
/// passed with the device that received it: direct, derived, transitive and
/// coalesced changes, triggers, unauthorized roots, a forged action payload,
/// actions across affinities, by value alone and through shared columns, an
/// action whose cause is refused, and actions on rows with generated columns.
pub(crate) async fn receipts(compare: impl FnMut(&StoreDatabase, &WriteRecord)) {
    received(&mut Observed(compare)).await;
}

/// How a receipt case delivers one write to `to`, one of `devices`, which
/// holds the case's history.
pub(crate) trait Receipt {
    async fn receive(&mut self, devices: &Devices, to: &StoreDatabase, record: &WriteRecord);
}

/// Receive the write, then hand the device and the write to `F`.
pub(crate) struct Observed<F>(pub(crate) F);

impl<F: FnMut(&StoreDatabase, &WriteRecord)> Receipt for Observed<F> {
    async fn receive(&mut self, _: &Devices, to: &StoreDatabase, record: &WriteRecord) {
        receive(to, record).await;
        (self.0)(to, record);
    }
}

/// How many receipt cases [`received_case`] has.
pub(crate) const RECEIPT_CASES: usize = 18;

/// Every receipt case of [`receipts`], one after another, each delivered
/// through `receipt`.
pub(crate) async fn received(receipt: &mut impl Receipt) {
    for case in 0..RECEIPT_CASES {
        received_case(case, receipt).await;
    }
}

/// The write of each of Mallory's receipt cases 2 to 8, in a seeded store.
const SEEDED_WRITES: [&str; 7] = [
    "DELETE FROM tracks WHERE id='t'",
    "UPDATE keys SET id='8' WHERE id='7'; UPDATE keys SET id='7' WHERE id='8'",
    "UPDATE reviews SET body='mine' WHERE id='q'; DELETE FROM tracks WHERE id='t'",
    "DELETE FROM albums WHERE id='a'",
    "DELETE FROM reviews WHERE id='r'",
    "DELETE FROM tracks WHERE id='w'",
    "UPDATE keys SET id='10' WHERE id='9'; INSERT INTO tracks VALUES('new','New')",
];

/// Ana's tag holds code 7 as text; Mallory's last write inserts his own tag
/// before its code, so it names that code by value alone (receipt cases 11
/// to 13).
const BY_VALUE_ALONE: [&str; 3] = [
    "DELETE FROM codes",
    "UPDATE codes SET id=8",
    "INSERT INTO tags VALUES('b','9'); INSERT INTO codes VALUES(9);
     UPDATE codes SET id=10 WHERE id=9; DELETE FROM codes",
];

/// Cascades into Ana's track whose columns its artist reference shares
/// (receipt cases 14 to 16).
const SHARED_COLUMNS: [&str; 3] = [
    "UPDATE albums SET id='y' WHERE id='x'",
    "INSERT INTO artists VALUES('c'); UPDATE albums SET artist='c' WHERE id='x'",
    "UPDATE albums SET artist='b' WHERE id='x'",
];

/// Receipt case `case` of `RECEIPT_CASES`, delivered through `receipt`.
pub(crate) async fn received_case(case: usize, receipt: &mut impl Receipt) {
    match case {
        0..=1 => generated_action(ALBUM_GONE[case], receipt).await,
        2..=8 => {
            let devices = Devices::seeded().await;
            sql(&devices.mallory, SEEDED_WRITES[case - 2]).await.unwrap();
            let record = records(&devices.mallory).pop().unwrap();
            receipt.receive(&devices, &devices.ana, &record).await;
            devices.close().await;
        }
        9 => {
            let devices = Devices::seeded().await;
            sql(&devices.mallory, "UPDATE keys SET id='8' WHERE id='7'").await.unwrap();
            let mut forged = records(&devices.mallory).pop().unwrap();
            let label = forged.parts[0]
                .rows
                .iter_mut()
                .find(|row| row.row == store_row("labels", "l7"))
                .unwrap();
            set(label, "slot", Value::Text("taken".into()));
            receipt.receive(&devices, &devices.ana, &forged).await;
            devices.close().await;
        }
        10 => {
            // A net change of Ben's own track its steps do not end at causes
            // nothing, so it applies (`checkSteps`).
            let devices = Devices::seeded().await;
            sql(&devices.mallory, "UPDATE tracks SET title='kept' WHERE id='s'").await.unwrap();
            let mut forged = records(&devices.mallory).pop().unwrap();
            let track = forged.parts[0].rows.first_mut().unwrap();
            set_net(track, "title", Value::Text("elsewhere".into()));
            receipt.receive(&devices, &devices.ana, &forged).await;
            assert_eq!(
                verdict(&devices.ana, &forged, &store_row("tracks", "s")),
                ChangeVerdict::Applied
            );
            devices.close().await;
        }
        11..=13 => {
            let devices = Devices::with(coded(true), coded(false), AFFINITY).await;
            sql(&devices.ana, "INSERT INTO tags VALUES('k','7'); INSERT INTO codes VALUES(7);")
                .await
                .unwrap();
            deliver(&devices.ana, &devices.mallory).await;
            deliver(&devices.ana, &devices.carol).await;
            sql(&devices.mallory, BY_VALUE_ALONE[case - 11]).await.unwrap();
            let record = records(&devices.mallory).pop().unwrap();
            receipt.receive(&devices, &devices.carol, &record).await;
            devices.close().await;
        }
        14..=16 => {
            let devices = overlap_devices().await;
            sql(&devices.mallory, SHARED_COLUMNS[case - 14]).await.unwrap();
            let record = records(&devices.mallory).pop().unwrap();
            receipt.receive(&devices, &devices.carol, &record).await;
            devices.close().await;
        }
        17 => {
            let devices = two_parent_devices().await;
            sql(&devices.mallory, "DELETE FROM tracks").await.unwrap();
            let genuine = records(&devices.mallory).pop().unwrap();
            receipt.receive(&devices, &devices.carol, &genuine).await;
            let forged = inconsistent_root(&genuine);
            receipt.receive(&devices, &devices.ana, &forged).await;
            assert!(matches!(
                verdict(&devices.ana, &forged, &store_row("notes", "n")),
                ChangeVerdict::Dependent(_)
            ));
            devices.close().await;
        }
        _ => panic!("no receipt case {case}"),
    }
}

/// Deliver each write to the device holding the case's history and to a
/// device that loaded that history from a snapshot of it just before, which
/// holds only kept records of its changes (D7.3): both reach the same
/// verdict on every change and the same lost values.
pub(crate) struct LoadedAlike {
    pub(crate) compared: usize,
}

impl Receipt for LoadedAlike {
    async fn receive(&mut self, devices: &Devices, to: &StoreDatabase, record: &WriteRecord) {
        let (_store, fresh) = devices.fresh().await;
        // The device holding the history writes the snapshot as its own, as
        // every device does: it keeps evidence only for other members' writes.
        let device = to.local_device().unwrap();
        let member = to
            .inspect_writer(|db, _| {
                coven_database_domains::store::store_state_tables::device_member(db, device)
            })
            .unwrap()
            .expect("the device holding the history is registered");
        let id = coven_format::admin::SnapshotId { device, number: 1, audience: Audience::Store };
        let snapshot = crate::database::tests::snapshots::snapshot_write::frames_for(to, id).await;
        let (id, prefix, input, _) = snapshot.input();
        crate::database::tests::snapshots::snapshot_write::load_one_by(
            &fresh, id, prefix, input, member,
        )
        .await
        .unwrap();
        receive(to, record).await;
        receive(&fresh, record).await;
        for row in record.parts.iter().flat_map(|part| part.records()).map(|r| r.row().clone()) {
            assert_eq!(verdict(&fresh, record, &row), verdict(to, record, &row), "{row:?}");
            self.compared += 1;
        }
        let applied = to.lost_values().await.unwrap();
        let loaded = fresh.lost_values().await.unwrap();
        assert_eq!(loaded.len(), applied.len());
        assert!(applied.iter().all(|lost| loaded.contains(lost)));
        fresh.close().await.unwrap();
    }
}

/// Judging a write against history loaded from a snapshot reaches what
/// judging it against the same history kept from applying it does, in every
/// receipt case the model comparison checks: the kept records the snapshot
/// carries serve every source check, foreign-key action and delete's old
/// values the full records did. Each case is its own test, so nextest runs
/// them in parallel.
async fn loaded_history_judges_as_applied_history_in(case: usize) {
    let mut alike = LoadedAlike { compared: 0 };
    received_case(case, &mut alike).await;
    assert!(alike.compared >= 1, "{} changes compared in case {case}", alike.compared);
}

coven_foundation::test_cases! {
    tokio::test;
    loaded_history_judges_as_applied_history_in;
    loaded_history_judges_as_applied_history_in_receipt_case_0(0);
    loaded_history_judges_as_applied_history_in_receipt_case_1(1);
    loaded_history_judges_as_applied_history_in_receipt_case_2(2);
    loaded_history_judges_as_applied_history_in_receipt_case_3(3);
    loaded_history_judges_as_applied_history_in_receipt_case_4(4);
    loaded_history_judges_as_applied_history_in_receipt_case_5(5);
    loaded_history_judges_as_applied_history_in_receipt_case_6(6);
    loaded_history_judges_as_applied_history_in_receipt_case_7(7);
    loaded_history_judges_as_applied_history_in_receipt_case_8(8);
    loaded_history_judges_as_applied_history_in_receipt_case_9(9);
    loaded_history_judges_as_applied_history_in_receipt_case_10(10);
    loaded_history_judges_as_applied_history_in_receipt_case_11(11);
    loaded_history_judges_as_applied_history_in_receipt_case_12(12);
    loaded_history_judges_as_applied_history_in_receipt_case_13(13);
    loaded_history_judges_as_applied_history_in_receipt_case_14(14);
    loaded_history_judges_as_applied_history_in_receipt_case_15(15);
    loaded_history_judges_as_applied_history_in_receipt_case_16(16);
    loaded_history_judges_as_applied_history_in_receipt_case_17(17);
}
