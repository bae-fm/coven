//! Ana's Household store with tables that name files, for tests of making
//! cloud files device-only (§17.3).

use coven::*;
use coven_builder::test_support::*;
use std::path::Path;

pub(crate) fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("tracks", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
        SyncedTable::new("owned_tracks", RowIdentity::SharedKey)
            .owner_only()
            .file_column(FileColumn::new("file")),
        SyncedTable::new("covers", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
        SyncedTable::new("gifts", RowIdentity::IndependentUuid)
            .audience_column("audience")
            .file_column(FileColumn::new("file")),
    ]
}

pub(crate) const SCHEMA: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, file TEXT);
    CREATE TABLE owned_tracks(id TEXT NOT NULL PRIMARY KEY, file TEXT);
    CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY, file TEXT);
    CREATE TABLE gifts(id TEXT NOT NULL PRIMARY KEY, file TEXT, audience TEXT NOT NULL);";

/// Ana's Household store on S3, with Carol joined as a member on device 1.
pub(crate) async fn household() -> Network {
    static MADE: MadeNetwork = MadeNetwork::new();
    let make = || async {
        let mut network = Network::with_schema(
            CloudProvider::S3,
            tables(),
            vec![Migration::addition(1, "tracks", SCHEMA)],
        )
        .await;
        network.join_as(1, MemberRole::Member).await;
        network.sync(0).await;
        (network, ())
    };
    MADE.copy(make).await.0
}

/// Stage `bytes` as the user's original `name` under `originals`, where
/// `place` says, in the row `insert` writes for it. Its upload isn't
/// waited for.
pub(crate) async fn stage(
    device: &Device,
    name: &str,
    originals: &Path,
    bytes: Vec<u8>,
    place: Place,
    insert: impl FnOnce(CovenWrite<'_>, FileId) -> CovenResult<()> + Send + 'static,
) -> FileId {
    let path = originals.join(name);
    std::fs::write(&path, &bytes).unwrap();
    let prepared =
        prepare_user_file(&path, &coven::FileLease::for_test().await, |_| {}).await.unwrap();
    device
        .handle
        .test_staged_write(
            move |batch| Ok(batch.put_user_file("tracks", prepared, place)),
            move |sql, file| {
                insert(sql, file)?;
                Ok::<_, CovenError>(file)
            },
        )
        .await
        .unwrap()
}

/// Import `bytes` as the user's original `name` under `originals`, for the
/// cloud, in row `name` of `table`, and wait for its upload.
pub(crate) async fn import(
    device: &Device,
    table: &'static str,
    name: &str,
    originals: &Path,
    bytes: Vec<u8>,
) -> FileId {
    let row = name.to_owned();
    let file = stage(device, name, originals, bytes, Place::Cloud, move |sql, file| {
        sql.execute(&format!("INSERT INTO {table}(id,file) VALUES(?1,?2)"), (&row, file))?;
        Ok(())
    })
    .await;
    wait_for_empty_queue(&device.handle).await;
    file
}

/// The path of the names in `relative`, written joined by `/` for short.
pub(crate) fn path(relative: &str) -> RelativePath {
    RelativePath::new(relative.split('/')).unwrap()
}

/// Each name directly in `folder`, sorted.
pub(crate) fn names(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}
