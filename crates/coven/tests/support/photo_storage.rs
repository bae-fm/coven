//! A store of photos on the storage that its location names, and a photo as
//! that storage has it.

use crate::photo_rows::with_photos;
use coven::*;

/// What opens a store with a table of photos, on the storage its location
/// names.
pub(crate) fn builder(app: &Coven) -> CovenBuilder {
    with_photos(app.builder())
}

/// The photo `id` as the store's storage has it, read with no copy of it in
/// the cache.
pub(crate) async fn read_from_storage(handle: &CovenHandle, id: &'static str) -> Vec<u8> {
    let file: FileId = handle
        .read(move |sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT file FROM photos WHERE id=?1",
                [id],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    handle.evict_file(file).await.unwrap();
    let file = handle.file_ref(file).await.unwrap();
    handle.read_file(&file, &FileLease::for_test().await).await.unwrap()
}
