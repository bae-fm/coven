//! What a reload's installed rows protect (§17.2, §17.10): each file an app
//! row references, and the stored bytes each file record names, brought up
//! to date for every row the install showed differently and every key whose
//! lost values it replaced. A row the app shows as before, with no lost value
//! before or after, holds the same cells and protects the same files. The
//! files that a frozen lost value names are stored with it, as the load
//! stores it. Each installed file record that nothing names is listed for this
//! device to delete ([`list_unnamed`]).
//!
//! A changed row whose key only the replaced audiences hold, with no lost
//! value and none of its rows among those the removal rules reached,
//! references exactly what its installed merge cells hold. Its protection is
//! written a table at a time from the install tables. Any other changed row
//! is brought up to date one at a time from its whole merge state and its
//! losses, and the rules' own rows are after materializing.

use crate::local::file_write::FileWrite;
use crate::snapshots::snapshot_materialize::clean;
use crate::snapshots::snapshot_preparation::StagedIn;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::staging::snapshot_layout::{SnapshotLayout, TableLayout};
use coven_foundation::id_source::FileId;
use sqlive::rusqlite::params;
use sqlive::sql::identifier;

/// Protect the stored files that the snapshot's staged rows name. A load that
/// reads them in place showed each one the rules didn't reach.
pub(crate) fn protect(
    db: &StoreSql,
    schema: &WriteSchema,
    layout: &SnapshotLayout,
    staged: StagedIn<'_>,
    files: &FileWrite<'_>,
) -> Result<(), DbError> {
    for table in &layout.tables {
        let record = coven_database_base::file_table::is_files(&table.table);
        let columns = schema.file_columns(&table.table);
        if record || !columns.is_empty() {
            let changed = if staged.in_place() {
                format!(
                    "SELECT i.{} AS key FROM {} AS i WHERE {}",
                    table.column("key"),
                    table.installed(),
                    clean(table)
                )
            } else {
                "SELECT key FROM temp._coven_install_changed WHERE table_name=?1".to_owned()
            };
            db.execute(
                &format!("INSERT INTO temp._coven_install_protected(table_name,key)
                 SELECT ?1,c.key FROM ({changed}
                   UNION SELECT key FROM temp._coven_download_lost WHERE table_name=?1) AS c
                 WHERE NOT EXISTS(SELECT 1 FROM temp._coven_install_region g WHERE g.table_name=?1 AND g.key=c.key)
                 AND NOT EXISTS(SELECT 1 FROM _coven_lost l WHERE l.table_name=?1 AND l.key=c.key)
                 AND NOT EXISTS(SELECT 1 FROM _coven_rows r WHERE r.table_name=?1 AND r.key=c.key
                   AND r.audience NOT IN (SELECT audience FROM temp._coven_download_replaced))"),
                [&table.table],
            )?;
            db.for_each(
                &format!("SELECT c.key FROM ({changed}
                   UNION SELECT key FROM temp._coven_download_lost WHERE table_name=?1) AS c
                 WHERE NOT EXISTS(SELECT 1 FROM temp._coven_install_protected p WHERE p.table_name=?1 AND p.key=c.key)
                 ORDER BY c.key"),
                [&table.table],
                |r| files.retain_received(&(table.table.clone(), r.get(0)?)),
            )?;
        } else {
            continue;
        }
        if record {
            records(db, table, files)?;
        } else {
            for column in columns {
                references(db, table, column)?;
            }
        }
    }
    released(db)?;
    files.settle_received()
}

/// The files the protected keys' rows reference through `column`, as
/// `_coven_file_references` keeps them.
pub fn references(db: &StoreSql, table: &TableLayout, column: &str) -> Result<(), DbError> {
    // A cell on a column the table no longer has references nothing.
    let Some(j) = table.columns.iter().position(|name| name == column) else {
        return Ok(());
    };
    db.execute(
        &format!(
            "INSERT INTO temp._coven_install_references(file,table_name,key,column_name)
             SELECT _coven_file_id(i.{column}),?1,i.{key},?2
             FROM temp._coven_install_protected p CROSS JOIN {installed} AS i ON i.{key}=p.key
             WHERE p.table_name=?1 AND i.{present}=1 AND i.{setter_device} IS NOT NULL
             AND _coven_file_id(i.{column}) IS NOT NULL
             ON CONFLICT DO NOTHING",
            column = identifier(&table.columns[j]),
            key = table.column("key"),
            installed = table.installed(),
            present = table.column("present"),
            setter_device = table.setter_device(j),
        ),
        params![table.table, column],
    )?;
    Ok(())
}

/// Each protected file record's stored bytes, from its installed merge cell
/// of coordinates; its stored file, from the record the app's table shows;
/// and, for a record with any of its own here, what this device keeps for
/// it, as one row at a time would settle it.
pub fn records(db: &StoreSql, table: &TableLayout, files: &FileWrite<'_>) -> Result<(), DbError> {
    let Some(j) = table.columns.iter().position(|name| {
        Some(name.as_str())
            == coven_database_domains::merge::file_protection::location(&table.table)
    }) else {
        return Err(DbError::Invariant { what: "coven's file records have coordinates" });
    };
    let key = table.column("key");
    let installed = table.installed();
    let present = table.column("present");
    db.execute(
        &format!(
            "INSERT INTO temp._coven_install_stored(device,object,table_name,key)
             SELECT _coven_stored_device(i.{column}),_coven_stored_object(i.{column}),?1,i.{key}
             FROM temp._coven_install_protected p CROSS JOIN {installed} AS i ON i.{key}=p.key
             WHERE p.table_name=?1 AND i.{present}=1 AND i.{setter_device} IS NOT NULL
             AND _coven_stored_device(i.{column}) IS NOT NULL
             ON CONFLICT DO NOTHING",
            column = identifier(&table.columns[j]),
            setter_device = table.setter_device(j),
        ),
        [&table.table],
    )?;
    db.execute(
        "DELETE FROM _coven_row_file_refs WHERE (device,object,table_name,key) IN (
           SELECT r.device,r.object,r.table_name,r.key FROM temp._coven_install_protected p
           CROSS JOIN _coven_row_file_refs r ON r.table_name=p.table_name AND r.key=p.key
           WHERE p.table_name=?1 AND NOT EXISTS(SELECT 1 FROM temp._coven_install_stored s
             WHERE s.device=r.device AND s.object=r.object AND s.table_name=r.table_name AND s.key=r.key))",
        [&table.table],
    )?;
    db.execute(
        "INSERT INTO _coven_row_file_refs(device,object,table_name,key)
         SELECT device,object,table_name,key FROM temp._coven_install_stored WHERE table_name=?1
         ON CONFLICT DO NOTHING",
        [&table.table],
    )?;
    // The records with something of their own here to settle once their
    // stored files are up to date, with the stored bytes each named before.
    db.execute(
        "INSERT INTO temp._coven_install_records(file,namespace,object_path)
         SELECT _coven_file_of_key(p.key),s.namespace,s.object_path FROM temp._coven_install_protected p
         LEFT JOIN _coven_stored_files s ON s.file=_coven_file_of_key(p.key)
         WHERE p.table_name=?1 AND (s.file IS NOT NULL
           OR EXISTS(SELECT 1 FROM _coven_user_files u WHERE u.file=_coven_file_of_key(p.key))
           OR EXISTS(SELECT 1 FROM _coven_upload_files u WHERE u.file=_coven_file_of_key(p.key))
           OR EXISTS(SELECT 1 FROM _coven_pin_requests r WHERE r.file=_coven_file_of_key(p.key))
           OR EXISTS(SELECT 1 FROM _coven_device_files d WHERE d.file=_coven_file_of_key(p.key)))",
        [&table.table],
    )?;
    db.execute(
        "INSERT INTO _coven_stored_files(file,namespace,device,object,object_path,hash)
         SELECT f.id,f.namespace,_coven_stored_device(f.coordinates),_coven_stored_object(f.coordinates),
           _coven_stored_object_path(f.coordinates),f.hash
         FROM temp._coven_install_protected p CROSS JOIN main.coven_files f ON f.id=_coven_file_of_key(p.key)
         WHERE p.table_name=?1 AND _coven_stored_device(f.coordinates) IS NOT NULL
         ON CONFLICT(file) DO UPDATE SET namespace=excluded.namespace,device=excluded.device,object=excluded.object,object_path=excluded.object_path,hash=excluded.hash
         WHERE namespace!=excluded.namespace OR device!=excluded.device OR object!=excluded.object OR hash!=excluded.hash",
        [&table.table],
    )?;
    db.execute(
        "DELETE FROM _coven_stored_files WHERE file IN (
           SELECT _coven_file_of_key(p.key) FROM temp._coven_install_protected p WHERE p.table_name=?1
           AND NOT EXISTS(SELECT 1 FROM main.coven_files f WHERE f.id=_coven_file_of_key(p.key)
             AND _coven_stored_device(f.coordinates) IS NOT NULL))",
        [&table.table],
    )?;
    db.for_each(
        "SELECT file,namespace,object_path FROM temp._coven_install_records ORDER BY file",
        [],
        |r| {
            let file: FileId = r.get(0)?;
            let cached = match (r.get::<_, Option<String>>(1)?, r.get(2)?) {
                (Some(namespace), Some(cache)) => Some((namespace, cache)),
                _ => None,
            };
            let kept = db.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM {installed} AS i WHERE i.{key}=?1 AND i.{present}=1)"
                ),
                [coven_database_base::file_table::key(file)?],
                |r| r.get::<_, bool>(0),
            )?;
            let shown = coven_database_base::file_table::Record::read(db, file)?;
            let audience = coven_database_domains::merge::reset_bytes::audience(db, file)?;
            coven_database_domains::merge::file_protection::settle_record(
                db,
                files.call(),
                file,
                cached,
                shown.as_ref(),
                kept,
                audience.as_ref(),
            )
        },
    )?;
    db.execute("DELETE FROM temp._coven_install_records", [])?;
    Ok(())
}

/// List each file whose record the load installed and that no row and no
/// frozen lost value names, for a write of this device to delete that record
/// (§17.2). No reference goes here when such a record arrives, so nothing else
/// would list it.
///
/// The rule, however a load builds its tables: at its commit, the list equals
/// the unnamed records, those this device has with no reference. The list was
/// right about a record the load leaves as it was, and `released` lists it if
/// its references went. A changed record that isn't among the protected keys
/// is brought up to date, and listed, one at a time.
///
/// Call it once the load has written its rows' references, those of the rows
/// the removal rules reached too, and stored its lost values: a file listed
/// before that could be one that a row or a lost value names.
pub fn list_unnamed(db: &StoreSql) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_unreferenced_files(file)
         SELECT f.id FROM temp._coven_install_protected p
         CROSS JOIN main.coven_files f ON f.id=_coven_file_of_key(p.key)
         WHERE p.table_name=?1
         AND NOT EXISTS(SELECT 1 FROM _coven_file_references r WHERE r.file=f.id)
         AND NOT EXISTS(SELECT 1 FROM _coven_lost_references n WHERE n.file=f.id)
         ON CONFLICT DO NOTHING",
        [coven_database_base::internal_schema::FILES],
    )?;
    Ok(())
}

/// Replace the protected keys' row references with the ones their rows
/// hold now. A file whose last reference went while this device still has
/// its record waits for this device's own write to delete it (§17.2).
pub fn released(db: &StoreSql) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO temp._coven_install_released(file)
         SELECT r.file FROM temp._coven_install_protected p
         CROSS JOIN _coven_file_references r ON r.table_name=p.table_name AND r.key=p.key
         WHERE NOT EXISTS(SELECT 1 FROM temp._coven_install_references d
           WHERE d.file=r.file AND d.table_name=r.table_name AND d.key=r.key AND d.column_name=r.column_name)
         ON CONFLICT DO NOTHING",
        [],
    )?;
    db.execute(
        "DELETE FROM _coven_file_references WHERE (file,table_name,key,column_name) IN (
           SELECT r.file,r.table_name,r.key,r.column_name FROM temp._coven_install_protected p
           CROSS JOIN _coven_file_references r ON r.table_name=p.table_name AND r.key=p.key
           WHERE NOT EXISTS(SELECT 1 FROM temp._coven_install_references d
             WHERE d.file=r.file AND d.table_name=r.table_name AND d.key=r.key AND d.column_name=r.column_name))",
        [],
    )?;
    db.execute(
        "INSERT INTO _coven_file_references(file,table_name,key,column_name)
         SELECT file,table_name,key,column_name FROM temp._coven_install_references WHERE true
         ON CONFLICT DO NOTHING",
        [],
    )?;
    db.execute(
        "INSERT INTO _coven_unreferenced_files(file)
         SELECT d.file FROM temp._coven_install_released d
         WHERE NOT EXISTS(SELECT 1 FROM _coven_file_references r WHERE r.file=d.file)
         AND NOT EXISTS(SELECT 1 FROM _coven_lost_references n WHERE n.file=d.file)
         AND EXISTS(SELECT 1 FROM main.coven_files f WHERE f.id=d.file)
         ON CONFLICT DO NOTHING",
        [],
    )?;
    Ok(())
}
