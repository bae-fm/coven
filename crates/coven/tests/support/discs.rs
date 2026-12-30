//! Ana's albums and the notes that name them, before a breaking migration
//! renames them.

use coven::{CovenError, CovenHandle, Migration, OldWrites, RowIdentity, SyncedTable};
use coven_builder::test_support::{MadeNetwork, Network};
use coven_storage::CloudProvider;

const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, album TEXT REFERENCES albums(id), draft TEXT)";

/// The table of albums, under `name`.
pub(crate) fn albums(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::SharedKey)
}

/// The table of notes, each its creator's.
pub(crate) fn notes() -> SyncedTable {
    SyncedTable::new("notes", RowIdentity::SharedKey).owner_only()
}

/// Version 1 of the app.
pub(crate) fn initial() -> Migration {
    Migration::addition(1, "notes", SCHEMA)
}

/// Version 2, which renames the albums' table to `discs`.
pub(crate) fn renamed_to_discs(old_writes: OldWrites) -> Migration {
    Migration::breaking(
        2,
        "discs",
        "ALTER TABLE albums RENAME TO discs",
        old_writes,
        vec![albums("albums"), notes()],
    )
}

/// A copy of the store of Ana's device, alone, on version 1.
pub(crate) async fn network() -> Network {
    static MADE: MadeNetwork = MadeNetwork::new();
    let make = || async {
        let network = Network::with_schema(
            CloudProvider::S3,
            vec![albums("albums"), notes()],
            vec![initial()],
        )
        .await;
        (network, ())
    };
    MADE.copy(make).await.0
}

/// Write an album, and then a note that names it.
pub(crate) async fn write_album_and_note(handle: &CovenHandle) {
    for statement in [
        "INSERT INTO albums(id) VALUES('a')",
        "INSERT INTO notes(id,album,draft) VALUES('n','a','draft')",
    ] {
        handle
            .write(move |sql| {
                sql.execute(statement, [])?;
                Ok::<_, CovenError>(())
            })
            .await
            .unwrap();
    }
}
