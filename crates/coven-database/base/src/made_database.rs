//! A database that a test process makes once and its tests copy.

use crate::sqlite::StoreSql;
use std::path::Path;
use std::sync::OnceLock;

/// The bytes of a closed database file, made on the first copy.
pub struct MadeDatabase(OnceLock<Vec<u8>>);

impl MadeDatabase {
    /// A database not yet made.
    pub const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// Write at `path`, where no file is yet, a copy of the database that
    /// `make` fills at the path it is given, on the first call, and returns
    /// open.
    pub fn copy(&self, path: &Path, make: impl FnOnce(&Path) -> StoreSql) {
        let made = self.0.get_or_init(|| {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("store.db");
            make(&path).close().unwrap();
            std::fs::read(path).unwrap()
        });
        let mut file = std::fs::File::create_new(path).unwrap();
        std::io::Write::write_all(&mut file, made).unwrap();
    }
}
