//! The app whose breaking migrations the tests of edits, restores and joins
//! around them share, and the devices that restore or join with it (§13.1,
//! §18.3).
use super::app_updates::{
    self, convert, edit, group_migration, open, send, updated, Installs, Raises,
};
use super::group::{Device, Group};
use coven_database::{types, DbError, Migration, OldWrites, RowIdentity, SyncedTable};
use coven_format::admin::StoreChange;
use coven_foundation::id_source::CircleId;
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};

/// What the breaking migration to version 3 does with the titles and colors
/// of notes and pins.
#[derive(Clone, Copy, PartialEq)]
pub enum Breaking {
    /// Sets the titles to upper case, as its converter does.
    Upper,
    /// Drops the `color` columns, which its converter takes out of a late old
    /// write.
    DropColor,
    /// Keeps the rows, and its converter leaves the color out of a late old
    /// write.
    LeaveLateColorsOut,
    /// Keeps the rows, and drops a late old write whole.
    DropOldWrites,
    /// Drops the `color` columns and moves each note to a new key, and drops a
    /// late old write whole.
    Rekey,
    /// Renames `pins` to `tacks` and drops the `color` columns, which its
    /// converter takes out of a late old write.
    Rename,
}

/// The app a device runs. Version 2 adds the colors, version 3 is the breaking
/// one, version 4 adds a table, and version 5, breaking too, ends each title
/// with a full stop.
#[derive(Clone, Copy)]
pub struct App {
    pub version: usize,
    pub breaking: Breaking,
    pub raises: Raises,
    pub installs: Installs,
    /// Whether the app registers [`joined`] as its joining write.
    pub joins: bool,
}

impl From<App> for app_updates::App {
    fn from(app: App) -> Self {
        Self {
            tables: app.tables(),
            migrations: app.migrations(),
            raises: app.raises,
            installs: app.installs,
            joining: app.joins.then_some(joined),
        }
    }
}

impl App {
    pub fn old(breaking: Breaking) -> Self {
        Self {
            version: 2,
            breaking,
            raises: Raises::ByTheTest,
            installs: Installs::Update,
            joins: false,
        }
    }
    pub fn new(breaking: Breaking) -> Self {
        Self::old(breaking).at(3)
    }
    pub fn joining(self) -> Self {
        Self { joins: true, ..self }
    }
    pub fn at(self, version: usize) -> Self {
        Self { version, ..self }
    }
    pub fn raising_in_passes(self) -> Self {
        Self { raises: Raises::InPasses, ..self }
    }

    /// The tables the app syncs at its version.
    pub fn tables(self) -> Vec<SyncedTable> {
        let mut tables = app_updates::group_tables();
        if self.version >= 3 && self.breaking == Breaking::Rename {
            tables[1] =
                SyncedTable::new("tacks", RowIdentity::IndependentUuid).audience_column("audience");
        }
        tables
    }

    /// The breaking migration to version 3, over the rows it finds and over a
    /// late old write.
    pub fn third(self) -> (&'static str, OldWrites) {
        let titles_in_upper_case = |row: &mut coven_database::RowChange| {
            for column in row.columns.iter_mut().filter(|column| column.name == "title") {
                if let types::Value::Text(title) = &mut column.value {
                    *title = title.to_uppercase();
                }
            }
        };
        let without_color = |row: &mut coven_database::RowChange| {
            row.columns.retain(|column| column.name != "color");
        };
        match self.breaking {
            Breaking::Upper => (
                "UPDATE notes SET title=upper(title); UPDATE pins SET title=upper(title)",
                convert(titles_in_upper_case),
            ),
            Breaking::DropColor => (
                "ALTER TABLE notes DROP COLUMN color; ALTER TABLE pins DROP COLUMN color",
                convert(without_color),
            ),
            Breaking::LeaveLateColorsOut => {
                ("CREATE INDEX titles ON notes(title)", convert(without_color))
            }
            Breaking::DropOldWrites => ("CREATE INDEX titles ON notes(title)", OldWrites::Drop),
            Breaking::Rekey => (
                "ALTER TABLE notes DROP COLUMN color; ALTER TABLE pins DROP COLUMN color;
                 INSERT INTO notes(id,title) SELECT 'moved-'||id,title FROM notes;
                 DELETE FROM notes WHERE id NOT LIKE 'moved-%'",
                OldWrites::Drop,
            ),
            Breaking::Rename => (
                "ALTER TABLE pins RENAME TO tacks;
                 ALTER TABLE notes DROP COLUMN color; ALTER TABLE tacks DROP COLUMN color",
                convert(without_color),
            ),
        }
    }

    pub fn migrations(self) -> Vec<Migration> {
        let (third, old_writes) = self.third();
        let stops = if self.breaking == Breaking::Rename {
            "UPDATE notes SET title=title||'.'; UPDATE tacks SET title=title||'.'"
        } else {
            "UPDATE notes SET title=title||'.'; UPDATE pins SET title=title||'.'"
        };
        [
            group_migration(),
            Migration::addition(
                2,
                "color",
                "ALTER TABLE notes ADD COLUMN color TEXT; ALTER TABLE pins ADD COLUMN color TEXT;
                 CREATE TABLE runs(member TEXT PRIMARY KEY NOT NULL,waiting INTEGER NOT NULL)",
            ),
            Migration::breaking(3, "breaking", third, old_writes, self.at(2).tables()),
            Migration::addition(4, "tags", "CREATE TABLE tags(id TEXT PRIMARY KEY NOT NULL)"),
            Migration::breaking(
                5,
                "stops",
                stops,
                convert(|row| {
                    for column in row.columns.iter_mut().filter(|column| column.name == "title") {
                        if let types::Value::Text(title) = &mut column.value {
                            title.push('.');
                        }
                    }
                }),
                self.tables(),
            ),
        ]
        .into_iter()
        .take(self.version)
        .collect()
    }
}

/// The app's joining write: it records, on the device alone, how many records
/// coven showed as pending when it ran, which each waiting audience has one
/// of, and writes a note titled 'joined', a pin titled 'mine' in the circle the
/// facts name and a pin titled 'joined' in a circle named 'Shed' of the
/// member's. A second run fails.
pub fn joined(
    sql: &coven_database::JoiningWrite<'_>,
    joining: &coven_database::Joining,
) -> Result<(), DbError> {
    let member = joining.member.to_string();
    sql.execute("INSERT INTO runs SELECT ?1,count(*) FROM coven_pending", [&member])?;
    sql.execute("INSERT INTO notes(id,title) VALUES('joined-'||?1,'joined')", [&member])?;
    sql.execute(
        "INSERT INTO pins(id,audience,title) \
         VALUES('00000000-0000-4000-8000-000000000004',?1,'mine')",
        [joining.circle],
    )?;
    sql.execute(
        "INSERT INTO pins(id,audience,title) \
         SELECT '00000000-0000-4000-8000-000000000003',circle,'joined' \
         FROM coven_circles WHERE name='Shed'",
        [],
    )?;
    Ok(())
}

/// The devices of Ana, Ben and Carol, each its own admin's, in a new group. Each
/// has read a note titled 'FIRST', and runs the app before the breaking
/// migration. That migration leaves the title as it is, so no migration's write
/// sets it.
pub async fn three(breaking: Breaking) -> (Group, [Device; 3]) {
    let group = Group::new();
    let devices = three_in(&group, breaking).await;
    (group, devices)
}

/// The devices of [`three`] in `group`, a new one.
pub async fn three_in(group: &Group, breaking: Breaking) -> [Device; 3] {
    static NOTED: MadeStores = MadeStores::new();
    // What the update does to the rows is the same for every breaking
    // migration.
    updated(
        &NOTED,
        group,
        || App::old(breaking),
        async |devices| {
            edit(devices[0], "INSERT INTO notes(id,title) VALUES('note','FIRST')").await;
            for device in devices {
                device.sync.pass().await.unwrap();
            }
        },
    )
    .await
}

/// Open `copied`, the installations of a made store in `group`, with `app`.
pub async fn open_copies(group: &Group, copied: [CopiedInstallation; 3], app: App) -> [Device; 3] {
    let open_copy =
        async |copied: CopiedInstallation| open(group, copied.temp, copied.identity, app).await;
    let [ana, ben, carol] = copied;
    [open_copy(ana).await, open_copy(ben).await, open_copy(carol).await]
}

/// Each note's title, in the order of the keys.
pub const TITLES: &str = "SELECT title FROM notes ORDER BY id";
/// Each note's color, in the order of the keys.
pub const COLORS: &str = "SELECT color FROM notes ORDER BY id";

/// A new installation of `member`'s member, which runs `app`, has read
/// nothing and isn't registered.
pub async fn restoring(group: &Group, member: &Device, app: App) -> Device {
    let (temp, _) = group.directory();
    let app = App { installs: Installs::Join, ..app };
    open(group, temp, member.identity.clone(), app).await
}

/// Register `device`, which reads the store's slots first, as a second device
/// of its member.
pub async fn register(device: &Device) {
    device
        .sync
        .operations()
        .administer(StoreChange::AddDevice {
            name: "Ana's laptop".into(),
            replaces: None,
            keeps: None,
        })
        .await
        .unwrap();
}

/// A second device of `ana`'s member, which runs `app` and has loaded the store.
pub async fn newcomer(group: &Group, ana: &Device, app: App) -> Device {
    let laptop = restoring(group, ana, app).await;
    register(&laptop).await;
    laptop.sync.pass().await.unwrap();
    laptop
}

/// The key of the pin that [`circle`] writes.
pub const PIN: &str = "00000000-0000-4000-8000-000000000001";

/// Ana makes a circle with a pin titled 'FIRST' in it, and adds `members`,
/// who read it.
pub async fn circle(ana: &Device, members: &[&Device]) -> CircleId {
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    edit(ana, format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','FIRST')"))
        .await;
    send(ana).await;
    for member in members {
        add(ana, member, garden).await;
        member.sync.pass().await.unwrap();
    }
    garden
}

/// Ana adds `member` to `garden`.
pub async fn add(ana: &Device, member: &Device, garden: CircleId) {
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember {
            circle: garden,
            member: member.identity.member(),
        })
        .await
        .unwrap();
}

/// Each pin's title, in the order of the keys.
pub const PINS: &str = "SELECT title FROM pins ORDER BY id";
