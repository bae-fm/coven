//! A listing of the store's storage folder, a page at a time.

use super::object::ObjectRecord;
use super::OwnComputerStorage;
use crate::{ObjectListing, ObjectPath, ObjectPrefix, StorageError, StoredObject};

/// How many objects a listing reads while it keeps other calls waiting, and
/// so the most that one page has.
const LISTED_TOGETHER: usize = 256;

/// Where a listing of the folder is: the folders still to list, and the
/// objects of listed ones still to read.
pub(crate) struct ObjectWalk<'a> {
    provider: &'a OwnComputerStorage,
    folders: Vec<String>,
    paths: Vec<ObjectPath>,
}

impl OwnComputerStorage {
    /// List the objects under `prefix` a page at a time.
    pub(crate) fn walk(&self, prefix: &ObjectPrefix) -> ObjectWalk<'_> {
        ObjectWalk { provider: self, folders: vec![prefix.folder().to_owned()], paths: Vec::new() }
    }
}

impl ObjectWalk<'_> {
    /// The next objects, or none after the last. `listing`, whose prefix the
    /// walk has, says which names are the store's.
    pub(crate) async fn next(
        &mut self,
        listing: &mut ObjectListing,
    ) -> Result<Option<Vec<StoredObject>>, StorageError> {
        while self.paths.is_empty() {
            let Some(folder) = self.folders.pop() else {
                return Ok(None);
            };
            let listed = folder.clone();
            let entries = self
                .provider
                .run("list the store's storage folder", move |storage| {
                    storage.with_files(|files| Ok(files.entries(&listed)?))
                })
                .await?;
            for entry in entries {
                let name = format!("{folder}/{}", entry.name);
                if entry.folder {
                    if listing.object_folder(&name)? {
                        self.folders.push(name);
                    }
                } else if let Some(path) = listing.object_path(&name)? {
                    self.paths.push(path);
                }
            }
        }
        let paths = self.paths.split_off(self.paths.len().saturating_sub(LISTED_TOGETHER));
        let objects = self
            .provider
            .run("read listed objects", move |storage| {
                storage.with_files(|files| {
                    let mut objects = Vec::new();
                    for path in paths {
                        // One deleted since its folder was listed is no
                        // object of the listing.
                        if let Some(file) = files.open(path.as_str())? {
                            let (record, size) = ObjectRecord::read(&file)?;
                            objects.push(record.metadata(path, size));
                        }
                    }
                    Ok(objects)
                })
            })
            .await?;
        Ok(Some(objects))
    }
}
