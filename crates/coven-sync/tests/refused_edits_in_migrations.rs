//! A breaking migration runs over this device's queued edits, and then history
//! refuses one of them, or accepts one that it had refused. The audience is
//! rebuilt at the migration marker's place, so what this device raises has
//! nothing of an edit that doesn't count, and each edit that counts (§18.3,
//! §18.5).
#![cfg(feature = "test-utils")]
use coven_database::{DbError, FileColumn, Migration, OldWrites, RowIdentity, SyncedTable};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_sync::test_support::app_updates::{
    self, edit, group_migration, group_tables, raise, raises_of_the_store, read, send, settle,
    update_app, updated, Installs, Raises,
};
use coven_sync::test_support::group::{Device, Group};
use coven_sync_sequence::test_support::MadeStores;

/// The app a device runs. Version 2 adds columns and tables, version 3 runs `third`
/// and version 5 `fifth`, both breaking, and versions 4 and 6 each add a column.
/// Late old writes are dropped, or, with `converts`, go through a converter that
/// fails on each of them.
#[derive(Clone, Copy)]
struct App {
    version: usize,
    third: &'static str,
    fifth: &'static str,
    converts: bool,
}

impl From<App> for app_updates::App {
    fn from(app: App) -> Self {
        Self {
            tables: tables(),
            migrations: app.migrations(),
            raises: Raises::ByTheTest,
            installs: Installs::Update,
            joining: None,
        }
    }
}

const OLD: App = App { version: 2, third: "", fifth: "", converts: false };
const UPPER: &str = "UPDATE rules SET title=upper(title); UPDATE notes SET title=upper(title);
     UPDATE pins SET title=upper(title)";
const STOPS: &str = "UPDATE rules SET title=title||'.'; UPDATE notes SET title=title||'.';
     UPDATE pins SET title=title||'.'";

impl App {
    fn new(third: &'static str) -> Self {
        Self { version: 3, third, ..OLD }
    }
    fn then(self, fifth: &'static str) -> Self {
        Self { fifth, ..self }
    }
    fn at(self, version: usize) -> Self {
        Self { version, ..self }
    }

    fn old_writes(self) -> OldWrites {
        if !self.converts {
            return OldWrites::Drop;
        }
        OldWrites::Convert(std::sync::Arc::new(|_| Err(DbError::StatementFailed)))
    }

    fn migrations(self) -> Vec<Migration> {
        [
            group_migration(),
            Migration::addition(
                2,
                "rules",
                "ALTER TABLE notes ADD COLUMN color TEXT; ALTER TABLE notes ADD COLUMN label TEXT;
                 ALTER TABLE pins ADD COLUMN label TEXT;
                 CREATE TABLE rules(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL,label TEXT);
                 CREATE TABLE seals(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
                   title TEXT NOT NULL);
                 CREATE TABLE covers(id TEXT PRIMARY KEY NOT NULL,file TEXT);
                 CREATE TABLE folders(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
                 CREATE TABLE books(id TEXT PRIMARY KEY NOT NULL,
                   folder TEXT REFERENCES folders(id) ON DELETE SET NULL);
                 CREATE TABLE cards(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
                   title TEXT NOT NULL,note TEXT REFERENCES notes(id) ON DELETE CASCADE)",
            ),
            Migration::breaking(3, "third", self.third, self.old_writes(), tables()),
            Migration::addition(4, "extra", "ALTER TABLE notes ADD COLUMN extra TEXT"),
            Migration::breaking(5, "fifth", self.fifth, self.old_writes(), tables()),
            Migration::addition(6, "last", "ALTER TABLE notes ADD COLUMN last TEXT"),
        ]
        .into_iter()
        .take(self.version)
        .collect()
    }
}

/// `rules` and `seals` are the admins' tables, and each card has an owner.
fn tables() -> Vec<SyncedTable> {
    let in_audiences =
        |name| SyncedTable::new(name, RowIdentity::IndependentUuid).audience_column("audience");
    let mut tables = group_tables();
    tables.extend([
        SyncedTable::new("rules", RowIdentity::SharedKey).admin_only(),
        SyncedTable::new("covers", RowIdentity::SharedKey)
            .file_column(FileColumn::new("file").bound()),
        SyncedTable::new("folders", RowIdentity::SharedKey),
        SyncedTable::new("books", RowIdentity::SharedKey),
        in_audiences("seals").admin_only(),
        in_audiences("cards").owner_only(),
    ]);
    tables
}

/// `N` admins' devices on version 2 in a new group, Ana's and Ben's first. Each
/// has read the note and the rule `x`, titled 'first'.
async fn admins<const N: usize>(made: &MadeStores) -> (Group, [Device; N]) {
    let group = Group::new();
    let begin = async |devices: [&Device; N]| {
        for table in ["notes", "rules"] {
            edit(devices[0], format!("INSERT INTO {table}(id,title) VALUES('x','first')")).await;
        }
        for device in devices {
            device.sync.pass().await.unwrap();
        }
    };
    let devices = updated(made, &group, || OLD, begin).await;
    (group, devices)
}

/// The devices of Ana, Ben and Carol, as [`admins`] gives them.
async fn three() -> (Group, [Device; 3]) {
    static MADE: MadeStores = MadeStores::new();
    admins(&MADE).await
}

/// The devices of Ana and Ben, as [`admins`] gives them.
async fn two() -> (Group, [Device; 2]) {
    static MADE: MadeStores = MadeStores::new();
    admins(&MADE).await
}

const RULES: &str = "SELECT title FROM rules ORDER BY id";
const LABELS: &str = "SELECT label FROM rules ORDER BY id";
const NOTES: &str = "SELECT title FROM notes ORDER BY id";
const NOTE_LABELS: &str = "SELECT label FROM notes ORDER BY id";

/// Ana gives Ben the role `role`.
async fn ben_is(ana: &Device, ben: &Device, role: MemberRole) {
    let change = StoreChange::ChangeRole { member: ben.identity.member(), role };
    ana.sync.operations().administer(change).await.unwrap();
}

const PIN: &str = "00000000-0000-4000-8000-000000000001";

/// Ana makes a circle and adds `member`, who reads it.
async fn garden(ana: &Device, member: &Device) -> CircleId {
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    add(ana, member, garden).await;
    member.sync.pass().await.unwrap();
    garden
}

/// [`garden`], with a row of `table` titled 'first' that Ana adds.
async fn garden_with(ana: &Device, member: &Device, table: &str) -> CircleId {
    let garden = garden(ana, member).await;
    let row = format!("(id,audience,title) VALUES('{PIN}','{garden}','first')");
    edit(ana, format!("INSERT INTO {table}{row}")).await;
    send(ana).await;
    member.read_forward().await;
    garden
}

/// `device` raises the store to `version`, and no other audience.
async fn raise_store(device: &Device, version: u32) {
    device.sync.pass().await.unwrap();
    device.sync.operations().raise_schema(Audience::Store, version).await.unwrap();
}

/// Whether `audience` waits for its rebuild on `device`.
async fn waits(device: &Device, audience: &Audience) -> bool {
    device.database().rebuilds_waiting().await.unwrap().contains_key(audience)
}

/// `device` adds `member` to `circle`.
async fn add(device: &Device, member: &Device, circle: CircleId) {
    let change = StoreChange::AddCircleMember { circle, member: member.identity.member() };
    device.sync.operations().administer(change).await.unwrap();
}

/// Check that each device reads `expected` with `sql` and lists `lost` lost
/// values, the same ones.
async fn each_shows(devices: &[&Device], sql: &str, expected: &[&str], lost: usize) {
    let mut listed = Vec::new();
    for device in devices {
        assert_eq!(read(device.database(), sql).await, expected);
        listed.push(device.database().lost_values().await.unwrap());
    }
    assert!(listed.iter().all(|other| *other == listed[0]), "{listed:?}");
    assert_eq!(listed[0].len(), lost, "{:?}", listed[0]);
}

async fn close(devices: impl IntoIterator<Item = Device>) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Whether history counts Ben's edit of the rules: it doesn't once Ana has made
/// him a member before the edit lands.
#[derive(Clone, Copy, PartialEq)]
enum Verdict {
    Refused,
    Accepted,
}
use Verdict::{Accepted, Refused};

/// Ben makes `edits` and doesn't send, and his app migrates with `third` and
/// makes the edit `after`, if any. His edits land with `verdict`, he raises, and
/// Ana updates. Both read `expected` with `sql` and list `lost` lost values.
async fn a_captured_edit(
    third: &'static str,
    edits: &str,
    after: &str,
    verdict: Verdict,
    sql: &str,
    expected: &[&str],
    lost: usize,
) {
    let (group, [ana, ben]) = two().await;
    let new = App::new(third);
    edit(&ben, edits).await;
    let ben = update_app(&group, ben, new).await;
    if !after.is_empty() {
        edit(&ben, after).await;
    }
    if verdict == Refused {
        ben_is(&ana, &ben, MemberRole::Member).await;
    }
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], sql, expected, lost).await;
    close([ana, ben]).await;
}

const BEN: &str = "UPDATE rules SET title='ben'";
const LABEL_FIRST: &str = "UPDATE rules SET label='old' WHERE title='first'";
const DELETE_FIRST: &str = "DELETE FROM rules WHERE title='first'";
const DELETE_BEN: &str = "DELETE FROM rules WHERE title='ben'";
const INSERT_BEN: &str = "INSERT INTO rules(id,title) VALUES('y','ben')";
/// The note takes the rule's title as its label.
const LABEL_NOTE: &str = "UPDATE notes SET label=(SELECT title FROM rules WHERE id='x')";
/// The note's color is set, and its label where the rule is Ben's.
const LABEL_BEN: &str = "UPDATE notes SET color='set';
     UPDATE notes SET label='ben' WHERE EXISTS(SELECT 1 FROM rules WHERE title='ben')";
const DELETE_NOTE: &str = "DELETE FROM notes WHERE EXISTS(SELECT 1 FROM rules WHERE title='first')";
/// The note goes where the rule is Ben's.
const DELETE_NOTE_BEN: &str =
    "DELETE FROM notes WHERE EXISTS(SELECT 1 FROM rules WHERE title='ben')";

coven_foundation::test_cases! {
    tokio::test;
    a_captured_edit;
    a_raise_has_nothing_of_a_refused_edit(UPPER, BEN, "", Refused, RULES, &["FIRST"], 1);
    a_raise_has_an_accepted_edit_migrated(UPPER, BEN, "", Accepted, RULES, &["BEN"], 0);
    a_migration_changes_a_row_that_a_refused_edit_had_hidden_from_it(
        LABEL_FIRST, BEN, "", Refused, LABELS, &["old"], 1
    );
    a_migration_leaves_a_row_that_an_accepted_edit_hides_from_it(
        LABEL_FIRST, BEN, "", Accepted, LABELS, &["none"], 0
    );
    a_migration_deletes_a_row_that_a_refused_edit_had_kept(
        DELETE_FIRST, BEN, "", Refused, RULES, &[], 1
    );
    a_migration_keeps_a_row_that_an_accepted_edit_keeps(
        DELETE_FIRST, BEN, "", Accepted, RULES, &["ben"], 0
    );
    a_migration_keeps_a_row_that_a_refused_edit_had_it_delete(
        DELETE_BEN, BEN, "", Refused, RULES, &["first"], 1
    );
    a_migration_deletes_a_row_that_an_accepted_edit_has_it_delete(
        DELETE_BEN, BEN, "", Accepted, RULES, &[], 0
    );
    a_raise_has_no_row_that_a_refused_edit_made(
        UPPER, INSERT_BEN, "", Refused, RULES, &["FIRST"], 1
    );
    a_raise_has_a_row_that_an_accepted_edit_made(
        UPPER, INSERT_BEN, "", Accepted, RULES, &["FIRST", "BEN"], 0
    );
    a_raise_has_no_copy_of_a_refused_edit_in_another_row(
        LABEL_NOTE, BEN, "", Refused, NOTE_LABELS, &["first"], 1
    );
    a_raise_has_a_copy_of_an_accepted_edit_in_another_row(
        LABEL_NOTE, BEN, "", Accepted, NOTE_LABELS, &["ben"], 0
    );
    an_edit_over_a_cell_that_the_rebuilt_migration_sets_too_counts(
        LABEL_NOTE, BEN, "UPDATE notes SET label='after'", Refused, NOTE_LABELS, &["after"], 1
    );
    an_edit_over_a_cell_that_the_rebuilt_migration_leaves_gets_one_verdict(
        LABEL_BEN, BEN, "UPDATE notes SET label='after'", Refused, NOTE_LABELS, &["after"], 1
    );
    an_edit_of_a_note_that_the_rebuilt_migration_deletes_is_lost(
        DELETE_NOTE, BEN, "UPDATE notes SET title='after'", Refused, NOTES, &[], 2
    );
    a_note_made_again_after_a_deletion_that_the_rebuild_does_not_make_is_lost(
        DELETE_NOTE_BEN, BEN, "INSERT INTO notes(id,title) VALUES('x','again')", Refused, NOTES,
        &["first"], 2
    );
    a_note_made_again_after_a_deletion_that_counts_stays(
        DELETE_NOTE_BEN, BEN, "INSERT INTO notes(id,title) VALUES('x','again')", Accepted, NOTES,
        &["again"], 0
    );
}

#[path = "refused_edits_in_migrations/bound_files.rs"]
mod bound_files;
#[path = "refused_edits_in_migrations/failures.rs"]
mod failures;
#[path = "refused_edits_in_migrations/references.rs"]
mod references;
#[path = "refused_edits_in_migrations/reloads.rs"]
mod reloads;
#[path = "refused_edits_in_migrations/steps.rs"]
mod steps;
#[path = "refused_edits_in_migrations/waiting.rs"]
mod waiting;
