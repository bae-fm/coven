//! What a loader takes of a claim that names a migration write, in a table that
//! had owners before the raise (§9.6, D7.5): the statement of the raise's
//! signer, about their own migration writes, and nothing from the write's
//! header alone.

use super::*;
use coven_database::test_support::{records, snapshots::edit_cells};
use coven_format::authorship::{
    root_of_hashes, Attestation, AttestedLeaf, CellKind, Creation, Evidence, Leaf, Multiproof,
};
use coven_format::snapshot::{section, SnapshotHeader};
use coven_format::snapshot_rows::ListedRow;
use coven_format::write_sources::ChangeId;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Cell, ColumnValue, RowId, RowState};
use std::collections::BTreeMap;

const UNPROVEN: &str = "snapshot claims an owned row's authorship without evidence of it";

fn breaking(version: u32, name: &'static str, sql: &'static str) -> Migration {
    Migration::breaking(version, name, sql, coven_database_base::OldWrites::Drop, owned_notes())
}

/// Version 2 of the app sets each title to upper case.
fn titles() -> Migration {
    breaking(2, "titles", "UPDATE notes SET title=upper(title)")
}

fn note(id: &str) -> RowId {
    RowId { table: "notes".into(), key: text_key(id), audience: Audience::Store }
}

/// Ana's raise of a store whose notes have had owners since they began to
/// sync.
struct Raised {
    frames: SnapshotFrames,
    announced: AttestingRaise,
    ana: DeviceId,
    ben: DeviceId,
    /// The write that made Ana's note 'a'.
    anas: WriteId,
    /// The write that made Ben's note 'b'.
    bens: WriteId,
}

/// Ana makes note 'a' and Ben, another member, note 'b'. Her app then runs
/// `migrations`, and she raises the store to the last of them.
async fn raised(migrations: Vec<Migration>) -> Raised {
    let ids = SequentialIds::new();
    let (ana_store, ben_store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let open = |store: &TestStore, migrations| store.builder(owned_notes(), migrations).open();
    let ana = open(&ana_store, vec![initial()]).await.unwrap();
    let ben = open(&ben_store, vec![initial()]).await.unwrap();
    for db in [&ana, &ben] {
        connect(db).await;
        TestStore::register(db, ana_store.device(), 1);
        TestStore::register(db, ben_store.device(), 2);
    }
    sql(&ana, "INSERT INTO notes VALUES('a','anas','body')").await.unwrap();
    let anas = records(&ana)[0].header.position;
    coven_database::test_support::publish(&ana).await.unwrap();
    sql(&ben, "INSERT INTO notes VALUES('b','bens','body')").await.unwrap();
    let theirs = records(&ben).remove(0);
    let bens = theirs.header.position;
    ana.receive(theirs.into()).await.unwrap();
    ana.close().await.unwrap();
    ben.close().await.unwrap();
    // One open for each version, as a device that runs each release does.
    let mut run = vec![initial()];
    let mut migrations = migrations.into_iter();
    run.extend(migrations.next());
    let mut ana = open(&ana_store, run.clone()).await.unwrap();
    for migration in migrations {
        run.push(migration);
        ana.close().await.unwrap();
        ana = open(&ana_store, run.clone()).await.unwrap();
    }
    let version = run.len().try_into().unwrap();
    let (frames, attests) = raise_frames(&ana, 7, version).await;
    let announced = AttestingRaise { root: attests.unwrap(), version, after: 0, applied: true };
    ana.close().await.unwrap();
    Raised { frames, announced, ana: ana_store.device(), ben: ben_store.device(), anas, bens }
}

/// The raise of the store that [`titles`] migrated, which a test process makes
/// once.
async fn titles_raised() -> &'static Raised {
    static RAISED: tokio::sync::OnceCell<Raised> = tokio::sync::OnceCell::const_new();
    RAISED.get_or_init(|| raised(vec![titles()])).await
}

impl Raised {
    fn announced(&self, raise: AttestingRaise) -> Announced {
        Announced { snapshot: decode(&self.frames).0.id, raise }
    }

    /// The next snapshot of a device that loaded the raise's.
    async fn next_snapshot(&self, migrations: Vec<Migration>) -> SnapshotFrames {
        let announced = self.announced(self.announced);
        let bytes = self.frames.concat();
        let (_store, loader, loaded) =
            load_new(500, migrations, &self.frames, bytes, announced).await;
        loaded.unwrap();
        let later = coven_database::test_support::snapshots::capture(
            &loader,
            coven_database::test_support::snapshots::id(Audience::Store),
        )
        .await;
        loader.close().await.unwrap();
        later
    }

    /// Load the snapshot of `header` and `records` into a new install, whose
    /// history holds `announced`.
    async fn load(
        &self,
        frames: &SnapshotFrames,
        header: SnapshotHeader,
        records: Vec<SnapshotRecord>,
        announced: Announced,
    ) -> Result<(), DbError> {
        let (mut encoder, mut bytes) = SnapshotEncoder::start(header).unwrap();
        for record in records {
            bytes.extend(encoder.record(record).unwrap());
        }
        bytes.extend(encoder.finish().unwrap());
        let (_store, loader, loaded) =
            load_new(600, vec![initial(), titles()], frames, bytes, announced).await;
        loader.close().await.unwrap();
        loaded
    }
}

/// Add to `records` a row 'z' of which each claim names `write`.
fn add_row(header: &mut SnapshotHeader, records: &mut Vec<SnapshotRecord>, write: WriteId) {
    let oracle = coven_database::test_support::snapshots::Oracle(
        records
            .iter()
            .filter_map(|record| match record {
                SnapshotRecord::Write(write) => Some((write.id, write.clone())),
                _ => None,
            })
            .collect(),
    );
    let row = note("z");
    let cells = [("id", "z"), ("title", "MADE UP"), ("body", "")].map(|(column, value)| {
        let value = ColumnValue { value: Value::Text(value.into()), parents: BTreeMap::new() };
        (column.to_string(), Cell { write, value })
    });
    let state = RowState::from_parts(
        row.clone(),
        BTreeMap::from([(1, write)]),
        BTreeMap::from(cells),
        BTreeMap::new(),
        &oracle,
    )
    .unwrap();
    let last_listed =
        records.iter().rposition(|record| matches!(record, SnapshotRecord::Listed(_))).unwrap();
    let listed = ListedRow { table: row.table.clone(), key: row.key.clone() };
    records.insert(last_listed + 1, SnapshotRecord::Listed(listed));
    let last_row =
        records.iter().rposition(|record| matches!(record, SnapshotRecord::Merge(_))).unwrap();
    let SnapshotRecord::Merge(mut merged) = records[last_row].clone() else { unreachable!() };
    merged.state = state;
    records.insert(last_row + 1, SnapshotRecord::Merge(merged));
    let last_creation =
        records.iter().rposition(|record| matches!(record, SnapshotRecord::Creation(_))).unwrap();
    let creation = Creation { row: row.clone(), write, creator: ChangeId { write, row } };
    records.insert(last_creation + 1, SnapshotRecord::Creation(creation));
    header.counts[section::LISTED] += 1;
    header.counts[section::MERGE] += 1;
    header.counts[section::CREATION] += 1;
}

/// Give note `id`'s title `value`, set by `write` or else by the write that set
/// it.
fn set_title(records: &mut [SnapshotRecord], id: &str, value: &str, write: Option<WriteId>) {
    edit_cells(
        records,
        |row| *row == note(id),
        |cells| {
            let title = cells.get_mut("title").unwrap();
            title.value.value = Value::Text(value.into());
            title.write = write.unwrap_or(title.write);
        },
    );
}

/// Attest `forged` in `records`, in place of the leaf of its cell, as a
/// dishonest signer of the raise would, and return the root that the signer
/// announces.
fn attest(
    header: &mut SnapshotHeader,
    records: &mut Vec<SnapshotRecord>,
    forged: AttestedLeaf,
) -> [u8; 32] {
    let mut leaves = Vec::new();
    let mut attestation = None;
    let before = records.len();
    records.retain(|record| match record {
        SnapshotRecord::Evidence(Evidence::Attestation(held)) => {
            leaves.extend(held.proof.attested().unwrap());
            attestation = Some((held.snapshot.clone(), held.key));
            false
        }
        _ => true,
    });
    header.counts[section::EVIDENCE] -= (before - records.len()) as u64;
    let cell = |leaf: &Leaf| match leaf {
        Leaf::Cell { row, column, .. } => Some((row.clone(), column.clone())),
        _ => None,
    };
    let replaced = leaves
        .iter()
        .position(|leaf| cell(&leaf.leaf) == cell(&forged.leaf))
        .expect("the raise attests the cell");
    leaves[replaced] = forged;
    let encoded: Vec<_> = leaves.iter().map(|leaf| leaf.encode().unwrap()).collect();
    let hashes: Vec<_> = encoded.iter().map(|leaf| hasher().leaf(leaf)).collect();
    let (snapshot, key) = attestation.expect("the raise attests its migration's claims");
    let after_writes = records
        .iter()
        .rposition(|record| matches!(record, SnapshotRecord::Evidence(Evidence::Write(_))))
        .unwrap()
        + 1;
    let proofs = Multiproof::split(&hashes, encoded.into_iter().map(Some).collect());
    header.counts[section::EVIDENCE] += proofs.len() as u64;
    records.splice(
        after_writes..after_writes,
        proofs.into_iter().map(|proof| {
            let attestation = Attestation { snapshot: snapshot.clone(), key, proof };
            SnapshotRecord::Evidence(Evidence::Attestation(attestation))
        }),
    );
    root_of_hashes(&hashes)
}

fn title_leaf(write: WriteId, id: &str, value: &str) -> AttestedLeaf {
    let value = ColumnValue { value: Value::Text(value.into()), parents: BTreeMap::new() };
    let leaf = Leaf::Cell {
        row: note(id),
        generation: 1,
        kind: CellKind::Update,
        column: "title".into(),
        value,
    };
    AttestedLeaf { write, leaf }
}

/// Which snapshot a signer forges.
#[derive(Clone, Copy)]
enum Forged {
    /// The raise's own.
    Raises,
    /// The next one of a device that loaded it.
    Later,
}

/// What a signer makes up and names the migration write for.
#[derive(Clone, Copy)]
enum Forgery {
    /// A value in another member's row.
    Value,
    /// A row.
    Row,
}

/// A loader refuses `forgery` in the snapshot `forged`.
async fn a_forgery_is_refused(forged: Forged, forgery: Forgery) {
    let raised = titles_raised().await;
    let frames = match forged {
        Forged::Raises => raised.frames.clone(),
        Forged::Later => raised.next_snapshot(vec![initial(), titles()]).await,
    };
    let (mut header, mut records) = decode(&frames);
    let marker = records
        .iter()
        .find_map(|record| match record {
            SnapshotRecord::Merge(merged) if *merged.state.row() == note("b") => {
                Some(merged.state.cells()["title"].write)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(marker.device, raised.ana);
    match forgery {
        Forgery::Value => set_title(&mut records, "b", "FORGED", None),
        Forgery::Row => add_row(&mut header, &mut records, marker),
    }
    let announced = raised.announced(raised.announced);
    let loaded = raised.load(&frames, header, records, announced).await;
    assert_eq!(refused(loaded), UNPROVEN);
}

/// Attesting anew what the raise attested loads, so what the tests of
/// [`an_attested_leaf_is_refused`] forge differs from an honest attestation in
/// the forged leaf alone.
#[tokio::test]
async fn attesting_anew_what_a_raise_attested_loads() {
    let raised = titles_raised().await;
    let (mut header, mut records) = decode(&raised.frames);
    let marker = records
        .iter()
        .find_map(|record| match record {
            SnapshotRecord::Merge(merged) => Some(merged.state.cells()["title"].write),
            _ => None,
        })
        .unwrap();
    let root = attest(&mut header, &mut records, title_leaf(marker, "b", "BENS"));
    assert_eq!(root, raised.announced.root);
    let announced = raised.announced(raised.announced);
    raised.load(&raised.frames, header, records, announced).await.unwrap();
}

/// A loader refuses the raise's signer's statement that the ordinary write
/// `writer` picks set the title of note `id`.
async fn an_attested_leaf_is_refused(id: &'static str, writer: fn(&Raised) -> WriteId) {
    let raised = titles_raised().await;
    assert_eq!((raised.anas.device, raised.bens.device), (raised.ana, raised.ben));
    let write = writer(raised);
    let (mut header, mut records) = decode(&raised.frames);
    set_title(&mut records, id, "FORGED", Some(write));
    let root = attest(&mut header, &mut records, title_leaf(write, id, "FORGED"));
    let announced = raised.announced(AttestingRaise { root, ..raised.announced });
    let loaded = raised.load(&raised.frames, header, records, announced).await;
    assert_eq!(refused(loaded), UNPROVEN);
}

/// An attested leaf of a table that had owners counts only for a migration
/// write of the device that signed the raise: Ben's device, signing a raise
/// that attests Ana's migration write, is refused.
#[tokio::test]
async fn an_attested_leaf_of_another_devices_migration_write_is_refused() {
    let raised = titles_raised().await;
    let (header, mut records) = decode(&raised.frames);
    let mut theirs = raised.announced(raised.announced);
    theirs.snapshot.device = raised.ben;
    for record in &mut records {
        if let SnapshotRecord::Evidence(Evidence::Attestation(attestation)) = record {
            attestation.snapshot.device = raised.ben;
        }
    }
    let loaded = raised.load(&raised.frames, header, records, theirs).await;
    assert_eq!(refused(loaded), UNPROVEN);
}

coven_foundation::test_cases! {
    tokio::test;
    a_forgery_is_refused;
    a_changed_value_in_a_raises_snapshot_is_refused(Forged::Raises, Forgery::Value);
    a_changed_value_in_a_later_snapshot_is_refused(Forged::Later, Forgery::Value);
    a_made_up_row_in_a_raises_snapshot_is_refused(Forged::Raises, Forgery::Row);
    a_made_up_row_in_a_later_snapshot_is_refused(Forged::Later, Forgery::Row);
}

coven_foundation::test_cases! {
    tokio::test;
    an_attested_leaf_is_refused;
    an_attested_leaf_of_another_members_write_is_refused("b", |raised| raised.bens);
    an_attested_leaf_of_the_signers_ordinary_write_is_refused("a", |raised| raised.anas);
}

/// Each of `raised`'s claims load on a new device, whose next snapshot loads on
/// a third one, which reads `expected` with `sql`.
async fn carried_on(migrations: Vec<Migration>, sql: &'static str, expected: &[&str]) {
    let mut run = vec![initial()];
    run.extend(migrations.clone());
    let raised = raised(migrations).await;
    let later = raised.next_snapshot(run.clone()).await;
    let announced = raised.announced(raised.announced);
    let (_store, third, loaded) = load_new(700, run, &later, later.concat(), announced).await;
    loaded.unwrap();
    let shown = third
        .read(move |db| Ok::<_, DbError>(db.query(sql, [], |row| row.get::<_, String>(0))?))
        .await
        .unwrap();
    assert_eq!(shown, expected);
    third.close().await.unwrap();
}

/// A migration fills a column that notes didn't have, in each member's row.
#[tokio::test]
async fn a_column_that_a_migration_filled_is_proven_on_each_later_device() {
    let color = breaking(
        2,
        "color",
        "ALTER TABLE notes ADD COLUMN color TEXT; UPDATE notes SET color=title",
    );
    carried_on(vec![color], "SELECT color FROM notes ORDER BY id", &["anas", "bens"]).await;
}

/// The first of two breaking migrations before one raise sets titles, and the
/// second sets bodies and leaves the titles, which still name the first one's
/// write.
#[tokio::test]
async fn the_cells_of_two_migrations_before_one_raise_are_each_proven() {
    let bodies = breaking(3, "bodies", "UPDATE notes SET body=upper(body)");
    let cells = "SELECT title||' '||body FROM notes ORDER BY id";
    carried_on(vec![titles(), bodies], cells, &["ANAS BODY", "BENS BODY"]).await;
}

/// A device that loaded the raise and then loads a circle alone keeps the
/// migration write's header, which its next snapshot of the store carries.
#[tokio::test]
async fn a_load_of_a_circle_keeps_the_header_that_the_stores_attestation_needs() {
    use coven_database::test_support::snapshots::{capture, id};
    use coven_database_transactions::SnapshotSource;
    let raised = titles_raised().await;
    let announced = raised.announced(raised.announced);
    let bytes = raised.frames.concat();
    let run = vec![initial(), titles()];
    let (store, loader, loaded) = load_new(500, run, &raised.frames, bytes, announced).await;
    loaded.unwrap();
    let evidence = |frames: SnapshotFrames| -> Vec<SnapshotRecord> {
        let records = decode(&frames).1.into_iter();
        records.filter(|record| matches!(record, SnapshotRecord::Evidence(_))).collect()
    };
    let before = evidence(capture(&loader, id(Audience::Store)).await);
    let circle = coven_foundation::id_source::CircleId(uuid::Uuid::from_u128(11));
    store.join_circle(&loader, circle);
    let mut reload = coven_database::test_support::reload::<Cursor<Vec<u8>>, std::io::Empty>(
        &loader,
        vec![],
        vec![],
        Arc::new(TestAuthorship),
    )
    .await;
    reload.snapshots = vec![
        SnapshotSource::Current(Audience::Store),
        SnapshotSource::Empty(Audience::Circle(circle), reload.target),
    ];
    loader
        .load_snapshots::<coven_database::test_support::pending::Record, _>(reload, None)
        .await
        .unwrap();
    assert_eq!(evidence(capture(&loader, id(Audience::Store)).await), before);
    loader.close().await.unwrap();
}
