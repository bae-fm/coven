//! A store of one synced table of notes, for the sizes of its snapshot.

use coven::{
    CovenBuilder, CovenHandle, MemoryStorage, Migration, RowIdentity, S3Credentials, SecretText,
    Storage, SyncedTable,
};
use std::sync::Arc;

/// `builder` with the notes store's synced table, `notes(id, body)`.
pub(crate) fn notes_builder(builder: CovenBuilder) -> CovenBuilder {
    builder.synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)]).migrations(vec![
        Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, body TEXT NOT NULL);",
        ),
    ])
}

/// A new store of one synced table, `notes(id, body)`, set up on `storage`
/// from `builder`, syncing.
pub(crate) async fn notes_store_builder(
    builder: CovenBuilder,
    storage: &Arc<MemoryStorage>,
) -> CovenHandle {
    let handle = notes_builder(builder)
        .storage_connector(storage.clone())
        .create_store("Notes", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    handle
        .setup_s3_storage(storage.config(), "key".into(), SecretText::new("secret".into()), |_| {})
        .await
        .unwrap();
    handle.start_sync().await.unwrap();
    handle
}

/// The key `create` set the store up with: a restore code carries none, so a
/// new device enters it.
pub(crate) fn owner_key() -> S3Credentials {
    S3Credentials {
        access_key_id: "key".into(),
        secret_access_key: SecretText::new("secret".into()),
    }
}

/// Run `statement` with one text parameter of `size` bytes, all `fill`, in
/// a write of its own.
pub(crate) async fn write(handle: &CovenHandle, statement: &'static str, size: usize, fill: u8) {
    let value = String::from_utf8(vec![fill; size]).unwrap();
    handle
        .write(move |sql| {
            sql.execute(statement, [value])?;
            Ok::<_, coven::CovenError>(())
        })
        .await
        .unwrap();
}

/// One case of a note's history: what the store holds after `edits`
/// replacements of one note's `size`-byte body, and, with `delete`, the
/// note's delete after them.
pub(crate) struct Case {
    pub(crate) size: usize,
    pub(crate) edits: usize,
    pub(crate) delete: bool,
}
