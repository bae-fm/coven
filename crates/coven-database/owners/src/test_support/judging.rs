//! Ana, Ben and Carol judging each other's writes: the stores they open, the
//! writes they deliver and the verdicts they record.

use crate::test_support::snapshots::stream;
use crate::test_support::{count, records, sql, store_row, MadeStores, TestStore};
use crate::StoreDatabase;
use coven_database_base::{LostValue, RowIdentity, SyncedTable};
use coven_database_domains::judging::judge::*;
use coven_database_domains::test_support::Classified;
use coven_format::loss::AuthorizationFailure;
use coven_format::snapshot_rows::ChangeVerdict;
use coven_format::value::Value;
use coven_format::write::{RowChange, WriteRecord};
use coven_format::write_sources::ChangeId;
use coven_foundation::id_source::{MemberId, SequentialIds};
use coven_merge::{Audience, ColumnValue, RowId};

/// Ben's tracks and Ana's reviews of them, all owned by their creators.
/// Reviews cascade from a track, comments from a review; a pin restricts a
/// track's deletion; a label's key reference is set NULL when its key
/// changes. Two shared triggers write Ana's rows from Ben's changes.
pub const SCHEMA: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, title TEXT);
CREATE TABLE reviews(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id) ON DELETE CASCADE, body TEXT);
CREATE TABLE comments(id TEXT NOT NULL PRIMARY KEY, review TEXT REFERENCES reviews(id) ON DELETE CASCADE);
CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id) ON DELETE RESTRICT);
CREATE TABLE keys(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE labels(id TEXT NOT NULL PRIMARY KEY, key TEXT REFERENCES keys(id) ON UPDATE SET NULL, slot TEXT);
CREATE UNIQUE INDEX label_slots ON labels(coalesce(key, slot));
CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE logs(id TEXT NOT NULL PRIMARY KEY, n INTEGER NOT NULL);
CREATE TRIGGER album_gone AFTER DELETE ON albums WHEN NOT coven_applying()
  BEGIN UPDATE reviews SET body='album gone' WHERE id='r'; END;
CREATE TRIGGER review_gone AFTER DELETE ON reviews WHEN NOT coven_applying() AND old.id='watched'
  BEGIN UPDATE logs SET n=n+1 WHERE id='log'; END;";

pub fn tables() -> Vec<SyncedTable> {
    ["tracks", "reviews", "comments", "pins", "keys", "labels", "albums", "logs"]
        .into_iter()
        .map(|table| {
            let declared = SyncedTable::new(table, RowIdentity::SharedKey).owner_only();
            match table {
                "albums" => declared.shared_trigger("album_gone"),
                "reviews" => declared.shared_trigger("review_gone"),
                _ => declared,
            }
        })
        .collect()
}

pub struct Pair {
    pub ana: StoreDatabase,
    pub ben: StoreDatabase,
    pub _stores: [TestStore; 2],
}

pub const ANA: u8 = 1;

pub const BEN: u8 = 2;

pub fn member(seed: u8) -> MemberId {
    crate::test_support::member(seed)
}

/// Deliver every write `from` has queued that `to` has not applied.
pub async fn deliver(from: &StoreDatabase, to: &StoreDatabase) {
    for record in records(from) {
        from.receive_stream(stream(&record), || Ok(())).await.unwrap();
        to.receive_stream(stream(&record), || Ok(())).await.unwrap();
    }
}

/// Ben's tracks, keys and album, which Ana applies; then Ana's reviews,
/// comments, pin, labels and log.
async fn seed(ana: &StoreDatabase, ben: &StoreDatabase) {
    sql(
        ben,
        "INSERT INTO tracks VALUES('t','Song'),('s','Other'),('w','Watched'),('p','Pinned');
         INSERT INTO keys VALUES('7'),('9');
         INSERT INTO albums VALUES('a');",
    )
    .await
    .unwrap();
    deliver(ben, ana).await;
    sql(
        ana,
        "INSERT INTO reviews VALUES('r','t','good'),('q','s','fine'),('watched','w','seen');
         INSERT INTO comments VALUES('c','r');
         INSERT INTO pins VALUES('pin','p');
         INSERT INTO labels VALUES('l7','7','free'),('l9','9','nine'),('m9',NULL,'other');
         INSERT INTO logs VALUES('log',0);",
    )
    .await
    .unwrap();
}

impl Pair {
    /// Ana's and Ben's devices, each knowing both members.
    pub async fn new() -> Self {
        Self::with(tables(), SCHEMA).await
    }

    pub async fn with(tables: Vec<SyncedTable>, schema: &'static str) -> Self {
        let ids = SequentialIds::new();
        let stores = [(); 2].map(|()| TestStore::with_ids(&ids));
        let [ana, ben] = Self::open(&stores, tables, schema).await;
        Self::register(&stores, [&ana, &ben]);
        Self { ana, ben, _stores: stores }
    }

    async fn open(
        [ana, ben]: &[TestStore; 2],
        tables: Vec<SyncedTable>,
        schema: &'static str,
    ) -> [StoreDatabase; 2] {
        [
            ana.schema(tables.clone(), schema).await.unwrap(),
            ben.schema(tables, schema).await.unwrap(),
        ]
    }

    /// Both devices' members, registered on each device.
    fn register([ana, ben]: &[TestStore; 2], devices: [&StoreDatabase; 2]) {
        for db in devices {
            TestStore::register(db, ana.device(), ANA);
            TestStore::register(db, ben.device(), BEN);
        }
    }

    pub fn circle(&self, circle: coven_foundation::id_source::CircleId) {
        let [ana, ben] = &self._stores;
        ana.join_circle(&self.ana, circle);
        ben.join_circle(&self.ben, circle);
    }

    /// `seed` on both devices.
    pub async fn seeded() -> Self {
        static MADE: MadeStores<2> = MadeStores::new();
        let (stores, ()) = MADE
            .copy(&SequentialIds::new(), async |stores| {
                let [ana, ben] = Self::open(stores, tables(), SCHEMA).await;
                Self::register(stores, [&ana, &ben]);
                seed(&ana, &ben).await;
                deliver(&ana, &ben).await;
                ([ana, ben], ())
            })
            .await;
        let [ana, ben] = Self::open(&stores, tables(), SCHEMA).await;
        Self { ana, ben, _stores: stores }
    }

    pub async fn close(self) {
        self.ana.close().await.unwrap();
        self.ben.close().await.unwrap();
    }
}

pub fn value(db: &StoreDatabase, sql: &'static str) -> Option<String> {
    db.inspect_writer(|c, _| c.query_row(sql, [], |r| r.get::<_, Option<String>>(0)).unwrap())
}

pub const CAROL: u8 = 3;

pub struct Devices {
    pub ana: StoreDatabase,
    pub ben: StoreDatabase,
    pub mallory: StoreDatabase,
    pub carol: StoreDatabase,
    /// A device of Carol's member that has received nothing.
    pub dan: StoreDatabase,
    pub _stores: [TestStore; 5],
    pub ids: SequentialIds,
    pub tables: Vec<SyncedTable>,
    pub schema: &'static str,
}

/// Every table as Mallory's app declares it: the same, but none owner-only.
pub fn unchecked() -> Vec<SyncedTable> {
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
    pub async fn new() -> Self {
        Self::with(tables(), unchecked(), SCHEMA).await
    }

    /// The devices with Mallory's app declaring `unchecked` tables.
    pub async fn with(
        tables: Vec<SyncedTable>,
        unchecked: Vec<SyncedTable>,
        schema: &'static str,
    ) -> Self {
        let ids = SequentialIds::new();
        let stores = [(); 5].map(|()| TestStore::with_ids(&ids));
        let databases = Self::open(&stores, &tables, &unchecked, schema).await;
        Self::register(&stores, &databases);
        Self::of(stores, databases, ids, tables, schema)
    }

    fn of(
        stores: [TestStore; 5],
        [ana, ben, mallory, carol, dan]: [StoreDatabase; 5],
        ids: SequentialIds,
        tables: Vec<SyncedTable>,
        schema: &'static str,
    ) -> Self {
        Self { ana, ben, mallory, carol, dan, _stores: stores, ids, tables, schema }
    }

    async fn open(
        [ana, ben, mallory, carol, dan]: &[TestStore; 5],
        tables: &[SyncedTable],
        unchecked: &[SyncedTable],
        schema: &'static str,
    ) -> [StoreDatabase; 5] {
        [
            ana.schema(tables.to_vec(), schema).await.unwrap(),
            ben.schema(tables.to_vec(), schema).await.unwrap(),
            mallory.schema(unchecked.to_vec(), schema).await.unwrap(),
            carol.schema(tables.to_vec(), schema).await.unwrap(),
            dan.schema(tables.to_vec(), schema).await.unwrap(),
        ]
    }

    /// Every device's member, registered on each of `databases`.
    fn register([ana, ben, mallory, carol, dan]: &[TestStore; 5], databases: &[StoreDatabase]) {
        for db in databases {
            TestStore::register(db, ana.device(), ANA);
            TestStore::register(db, ben.device(), BEN);
            TestStore::register(db, mallory.device(), BEN);
            TestStore::register(db, carol.device(), CAROL);
            TestStore::register(db, dan.device(), CAROL);
        }
    }

    /// A new device of Carol's member that has received nothing, and its store.
    pub async fn fresh(&self) -> (TestStore, StoreDatabase) {
        let store = TestStore::with_ids(&self.ids);
        let db = store.schema(self.tables.clone(), self.schema).await.unwrap();
        Self::register(&self._stores, std::slice::from_ref(&db));
        TestStore::register(&db, store.device(), CAROL);
        (store, db)
    }

    /// `seed` on every device but Dan's.
    pub async fn seeded() -> Self {
        static MADE: MadeStores<5> = MadeStores::new();
        let (tables, unchecked) = (tables(), unchecked());
        let ids = SequentialIds::new();
        let (stores, ()) = MADE
            .copy(&ids, async |stores| {
                let databases = Self::open(stores, &tables, &unchecked, SCHEMA).await;
                Self::register(stores, &databases);
                let [ana, ben, mallory, carol, _] = &databases;
                seed(ana, ben).await;
                for to in [ben, mallory, carol] {
                    deliver(ben, to).await;
                    deliver(ana, to).await;
                }
                (databases, ())
            })
            .await;
        let databases = Self::open(&stores, &tables, &unchecked, SCHEMA).await;
        Self::of(stores, databases, ids, tables, SCHEMA)
    }

    pub async fn close(self) {
        for db in [self.ana, self.ben, self.mallory, self.carol, self.dan] {
            db.close().await.unwrap();
        }
    }
}

/// Deliver one write, as its author's device published it.
pub async fn receive(
    to: &StoreDatabase,
    record: &WriteRecord,
) -> coven_database_base::ApplyOutcome {
    to.receive_stream(stream(record), || Ok(())).await.unwrap()
}

/// The verdict a device recorded for one original change.
pub fn verdict(db: &StoreDatabase, record: &WriteRecord, row: &RowId) -> ChangeVerdict {
    db.inspect_writer(|c, _| stored(c, &record.header, row).unwrap())
}

pub fn causes(record: &WriteRecord, rows: &[(&str, &str)]) -> Vec<ChangeId> {
    rows.iter()
        .map(|(table, k)| ChangeId { write: record.header.position, row: store_row(table, k) })
        .collect()
}

pub fn not_owner(owner: u8) -> ChangeVerdict {
    ChangeVerdict::NotAuthorized(AuthorizationFailure::NotOwner { owner: member(owner) })
}

/// The lost values of one table's row on a device.
pub async fn lost(db: &StoreDatabase, table: &str, row: &str) -> Vec<LostValue> {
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

/// Set one column in a row change's net change and in each of its steps.
pub fn set(row: &mut RowChange, column: &str, value: Value) {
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

/// Notes point at two tracks, each reference set NULL when its track goes.
pub const TWO_PARENTS: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, title TEXT);
CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,
  a TEXT REFERENCES tracks(id) ON DELETE SET NULL,
  b TEXT REFERENCES tracks(id) ON DELETE SET NULL, body TEXT);";

pub fn two_parents(owned: bool) -> Vec<SyncedTable> {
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
pub async fn two_parent_devices() -> Devices {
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

/// Set one column in a row change's net change only.
pub fn set_net(row: &mut RowChange, column: &str, value: Value) {
    if let coven_merge::Operation::Update(columns) = &mut row.change.operation {
        columns.get_mut(column).unwrap().value = value;
    }
}

/// The write with track y's net change an update its steps never made.
pub fn inconsistent_root(genuine: &WriteRecord) -> WriteRecord {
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

/// Codes have INTEGER keys that tags hold as text. Codes are unowned, so Ana
/// can insert one after the tag that references it, as a deferred key allows.
pub const AFFINITY: &str = "CREATE TABLE codes(id INT NOT NULL PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, code TEXT REFERENCES codes(id)
  ON DELETE CASCADE ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED);";

pub fn coded(owned: bool) -> Vec<SyncedTable> {
    let tags = SyncedTable::new("tags", RowIdentity::SharedKey);
    vec![
        SyncedTable::new("codes", RowIdentity::SharedKey),
        if owned { tags.owner_only() } else { tags },
    ]
}

/// Ben's artists and album, keyed by artist and id; Ana's track refers to
/// its artist, and to its album through both columns.
pub const OVERLAP: &str = "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE albums(artist TEXT NOT NULL REFERENCES artists(id), id TEXT NOT NULL,
  PRIMARY KEY(artist,id));
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, artist TEXT REFERENCES artists(id), album TEXT,
  FOREIGN KEY(artist,album) REFERENCES albums(artist,id) ON UPDATE CASCADE ON DELETE CASCADE);";

pub fn overlapping(owned: bool) -> Vec<SyncedTable> {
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
pub async fn overlap_devices() -> Devices {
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

/// Ben's albums; Ana's notes show whether they hold an album, and her tracks
/// go with theirs. Each table has a VIRTUAL and a STORED generated column.
pub const GENERATED: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT,
  sort TEXT GENERATED ALWAYS AS (lower(title)) VIRTUAL,
  shout TEXT GENERATED ALWAYS AS (upper(title)) STORED);
CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, album TEXT REFERENCES albums(id) ON DELETE SET NULL,
  pinned INTEGER GENERATED ALWAYS AS (album IS NOT NULL) VIRTUAL,
  shown TEXT GENERATED ALWAYS AS (coalesce(album, 'loose')) STORED);
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, album TEXT REFERENCES albums(id) ON DELETE CASCADE);";

/// Deleting Ben's album, or replacing it, which deletes it first.
pub const ALBUM_GONE: [&str; 2] =
    ["DELETE FROM albums", "INSERT OR REPLACE INTO albums(id,title) VALUES('a','New')"];

pub fn generated_tables(owned: bool) -> Vec<SyncedTable> {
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
pub fn album_kept(genuine: &WriteRecord) -> WriteRecord {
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
pub async fn generated_action(statement: &'static str, receipt: &mut impl Receipt) {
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
        value(&devices.carol, "SELECT pinned || shown FROM notes"),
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

/// The receipts the model comparison checks (`judge_view::tests`), each
/// passed with the device that received it: direct, derived, transitive and
/// coalesced changes, triggers, unauthorized roots, a forged action payload,
/// actions across affinities, by value alone and through shared columns, an
/// action whose cause is refused, and actions on rows with generated columns.
pub async fn receipts(compare: impl FnMut(&StoreDatabase, &WriteRecord)) {
    received(&mut Observed(compare)).await;
}

/// How a receipt case delivers one write to `to`, one of `devices`, which
/// holds the case's history.
pub trait Receipt {
    fn receive(
        &mut self,
        devices: &Devices,
        to: &StoreDatabase,
        record: &WriteRecord,
    ) -> impl std::future::Future<Output = ()>;
}

/// Receive the write, then hand the device and the write to `F`.
pub struct Observed<F>(pub F);

impl<F: FnMut(&StoreDatabase, &WriteRecord)> Receipt for Observed<F> {
    async fn receive(&mut self, _: &Devices, to: &StoreDatabase, record: &WriteRecord) {
        receive(to, record).await;
        (self.0)(to, record);
    }
}

/// How many receipt cases [`received_case`] has.
pub const RECEIPT_CASES: usize = 18;

/// Every receipt case of [`receipts`], one after another, each delivered
/// through `receipt`.
pub async fn received(receipt: &mut impl Receipt) {
    for case in 0..RECEIPT_CASES {
        received_case(case, receipt).await;
    }
}

/// The write of each of Mallory's receipt cases 2 to 8, in a seeded store.
pub const SEEDED_WRITES: [&str; 7] = [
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
pub const BY_VALUE_ALONE: [&str; 3] = [
    "DELETE FROM codes",
    "UPDATE codes SET id=8",
    "INSERT INTO tags VALUES('b','9'); INSERT INTO codes VALUES(9);
     UPDATE codes SET id=10 WHERE id=9; DELETE FROM codes",
];

/// Cascades into Ana's track whose columns its artist reference shares
/// (receipt cases 14 to 16).
pub const SHARED_COLUMNS: [&str; 3] = [
    "UPDATE albums SET id='y' WHERE id='x'",
    "INSERT INTO artists VALUES('c'); UPDATE albums SET artist='c' WHERE id='x'",
    "UPDATE albums SET artist='b' WHERE id='x'",
];

/// Receipt case `case` of `RECEIPT_CASES`, delivered through `receipt`.
pub async fn received_case(case: usize, receipt: &mut impl Receipt) {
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

/// The last write the device queued or refused.
pub fn classified(db: &StoreDatabase) -> Classified {
    Classified::of(db.inspect_writer(|_, call| call.take_judged().unwrap()))
}

pub async fn cascade_deletions(
    mut compare: impl FnMut(&crate::StoreDatabase, &coven_format::write::WriteRecord),
) {
    use crate::test_support::judging::deliver;
    use crate::test_support::judging::{causes, verdict};
    use crate::test_support::store_row;
    use coven_format::snapshot_rows::ChangeVerdict;
    use coven_merge::Operation;

    for select_all in [false, true] {
        let ids = SequentialIds::new();
        let sa = TestStore::with_ids(&ids);
        let sb = TestStore::with_ids(&ids);
        let tables = || {
            vec![
                coven_database_base::SyncedTable::new(
                    "parents",
                    coven_database_base::RowIdentity::SharedKey,
                ),
                coven_database_base::SyncedTable::new(
                    "children",
                    coven_database_base::RowIdentity::SharedKey,
                )
                .owner_only(),
                coven_database_base::SyncedTable::new(
                    "grandchildren",
                    coven_database_base::RowIdentity::SharedKey,
                )
                .owner_only(),
            ]
        };
        let schema = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY,label TEXT UNIQUE);
        CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE CASCADE);
        CREATE TABLE grandchildren(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES children(id) ON DELETE CASCADE)";
        let a = sa.schema(tables(), schema).await.unwrap();
        let b = sb.schema(tables(), schema).await.unwrap();
        for db in [&a, &b] {
            TestStore::register(db, sa.device(), 1);
            TestStore::register(db, sb.device(), 2);
        }
        sql(&a, "INSERT INTO parents VALUES('a','same')").await.unwrap();
        sql(
            &b,
            "INSERT INTO parents VALUES('b','same'),('other','other');
        INSERT INTO children VALUES('c','b'),('other','other');
        INSERT INTO grandchildren VALUES('g','c')",
        )
        .await
        .unwrap();
        deliver(&a, &b).await;
        deliver(&b, &a).await;
        let losses: Vec<_> = a
            .lost_values()
            .await
            .unwrap()
            .into_iter()
            .filter(|loss| select_all || loss.table == "parents")
            .collect();
        assert_eq!(losses.len(), if select_all { 3 } else { 1 });
        let before = data(&a).await;
        a.inspect_writer(|sql, _| {
            sql.fail_at("refuse", "BEFORE INSERT ON _coven_uploads", "refuse")
        });
        assert!(a.dismiss_lost_values(&losses).await.is_err());
        assert_eq!(data(&a).await, before);
        a.inspect_writer(|sql, _| sql.batch("DROP TRIGGER refuse").unwrap());
        a.dismiss_lost_values(&losses).await.unwrap();
        let record = records(&a).pop().unwrap();
        assert_eq!(record.parts[0].rows.len(), 3);
        for change in &record.parts[0].rows {
            assert_eq!(change.change.operation, Operation::Delete);
            assert_eq!(change.change.generation, 1);
            assert_eq!(change.execution.steps.len(), 1);
        }
        b.receive(record.clone().into()).await.unwrap();
        compare(&b, &record);
        for db in [&a, &b] {
            assert_eq!(
                verdict(db, &record, &store_row("children", "c")),
                ChangeVerdict::Derived(causes(&record, &[("parents", "b")]))
            );
            assert_eq!(
                verdict(db, &record, &store_row("grandchildren", "g")),
                ChangeVerdict::Derived(causes(&record, &[("parents", "b"), ("children", "c")]))
            );
            assert!(db.lost_values().await.unwrap().is_empty());
            assert_eq!(count(db, "children"), 1);
            db.inspect_writer_schema(|writer, call, schema| {
                let app = coven_database_base::write_rows::AppView::after(writer, schema);
                let store =
                    coven_database_domains::merge::merge_store::MergeStore::new(writer, call, &app);
                for change in &record.parts[0].rows {
                    assert_eq!(store.row(&change.row).unwrap().state.generation(), 2);
                }
            });
        }
        assert_eq!(data(&a).await, data(&b).await);
        let queued = records(&a).len();
        a.dismiss_lost_values(&losses).await.unwrap();
        assert_eq!(records(&a).len(), queued);
        sql(
            &b,
            "INSERT INTO children VALUES('c','other'); INSERT INTO grandchildren VALUES('g','c')",
        )
        .await
        .unwrap();
        let restored = records(&b).pop().unwrap();
        assert!(restored.parts[0].rows.iter().all(
            |r| r.change.generation == 2 && matches!(r.change.operation, Operation::Insert(_))
        ));
        a.close().await.unwrap();
        let a = sa.schema(tables(), schema).await.unwrap();
        assert!(a.lost_values().await.unwrap().is_empty());
        assert_eq!(count(&a, "children"), 1);
        a.close().await.unwrap();
        b.close().await.unwrap();
    }
}

/// The store audience's rows and losses.
pub async fn data(
    db: &StoreDatabase,
) -> (Vec<coven_merge::RowState<coven_format::value::Value>>, Vec<coven_format::loss::Loss>) {
    crate::test_support::data(db, Audience::Store)
}
