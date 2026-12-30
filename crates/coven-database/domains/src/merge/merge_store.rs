//! Indexed loading of the merge's own row state and causal metadata.

use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::row_cache::{value_weight, RowCache, Weight};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, slot_counter};
use coven_database_base::write_metadata::StoredWrite;
use coven_database_base::write_rows::AppView;
use coven_database_base::DbError;
use coven_format::{merge_fields, value::Value, write::WriteRecord};
use coven_merge::{
    Audience, Cell, ColumnValue, LostKey, LostValue, MergeError, RowId, RowState, RowUpdate,
    Timestamp, WriteId, WriteOracle,
};
use sqlive::rusqlite::params;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// The newest write by timestamp that a write had read: one in a slot it had
/// read through, or one of its author's own earlier writes. It walks the
/// writes from the newest timestamp down and stops at the first it had read,
/// so it reads only the newer writes it hadn't. SQLite would otherwise read
/// every write in the slots read through by their slot index and sort them,
/// so applying the 5,000th slot of a restore read 5,000 writes (§21.2).
pub fn newest_read() -> String {
    format!(
        "SELECT timestamp,number FROM _coven_writes INDEXED BY sqlite_autoindex__coven_writes_1 \
         WHERE (slot<=?1 OR ({WRITE_DEVICE_SQL}=?2 AND number<?3)) ORDER BY timestamp DESC LIMIT 1"
    )
}

struct WriteMetadata<'a> {
    database: &'a StoreSql,
    writes: RefCell<BTreeMap<WriteId, StoredWrite>>,
}

impl<'a> WriteMetadata<'a> {
    pub(crate) fn new(database: &'a StoreSql) -> Self {
        Self { database, writes: RefCell::new(BTreeMap::new()) }
    }
    pub(crate) fn load(&self, id: WriteId) -> Result<(), DbError> {
        if self.writes.borrow().contains_key(&id) {
            return Ok(());
        }
        let applied = coven_database_base::write_metadata::stored_write(self.database, id)?
            .ok_or(DbError::from(sqlive::rusqlite::Error::QueryReturnedNoRows))?;
        self.writes.borrow_mut().insert(id, applied);
        Ok(())
    }
    pub(crate) fn ordinal(&self, id: WriteId) -> i64 {
        self.writes.borrow()[&id].ordinal
    }
    fn retain(
        &self,
        row: &sqlive::rusqlite::Row<'_>,
        offset: usize,
    ) -> sqlive::rusqlite::Result<WriteId> {
        let timestamp =
            decoded(merge_fields::decode_timestamp(&row.get::<_, Vec<u8>>(offset + 1)?))?;
        let id = WriteId { device: timestamp.device(), number: counter(row.get(offset + 2)?)? };
        let applied = StoredWrite {
            ordinal: row.get(offset)?,
            timestamp,
            read_through: counter(row.get(offset + 3)?)?,
            slot: row.get::<_, Option<Vec<u8>>>(offset + 4)?.map(slot_counter).transpose()?,
            schema_version: row.get(offset + 5)?,
        };
        self.writes.borrow_mut().insert(id, applied);
        Ok(id)
    }
}

impl WriteOracle for WriteMetadata<'_> {
    type Error = MergeError;
    fn timestamp(&self, id: WriteId) -> Result<Option<Timestamp>, MergeError> {
        Ok(self.writes.borrow().get(&id).map(|w| w.timestamp))
    }
    fn had_read(&self, reader: WriteId, earlier: WriteId) -> Result<bool, MergeError> {
        let writes = self.writes.borrow();
        let reader_metadata = writes.get(&reader).ok_or(MergeError::MissingWrite(reader))?;
        Ok(coven_merge::had_read(
            reader,
            reader_metadata.read_through,
            earlier,
            writes.get(&earlier).and_then(|w| w.slot),
        ))
    }
}

/// What the merge records of one row.
#[derive(Clone)]
pub struct StoredRow {
    /// The row's merged state.
    pub state: RowState<Value>,
    /// The row's place in the store.
    pub ordinal: Option<i64>,
    /// The place of its lost-row record.
    pub loss: Option<i64>,
    /// The place of each of its lost values.
    pub lost_ids: BTreeMap<LostKey, i64>,
}

impl Weight for StoredRow {
    fn weight(&self) -> usize {
        let cells: usize = self
            .state
            .cells()
            .iter()
            .map(|(name, cell)| name.len() + value_weight(&cell.value.value))
            .sum();
        let lost: usize = self
            .state
            .lost()
            .iter()
            .map(|(key, lost)| key.column.len() + value_weight(&lost.value.value))
            .sum();
        cells + lost
    }
}

/// The merge's records as it loads and applies them.
pub struct MergeStore<'a> {
    database: &'a StoreSql,
    /// The call's state, where tests count the rows a merge loads.
    #[cfg_attr(
        not(any(test, feature = "test-utils")),
        expect(dead_code, reason = "only tests count a merge's loads")
    )]
    call: &'a StoreCall<'a>,
    values: RowValues<'a>,
    metadata: WriteMetadata<'a>,
    rows: RowCache<RowId, StoredRow>,
    /// The generations `generation` read, which a later read of the same
    /// row's state starts from.
    generations: RowCache<RowId, Generations>,
    /// The merge rows each app key has, by table and key.
    keys: RowCache<(String, Vec<u8>), KeyRows>,
    place: Option<Place>,
}

/// Where a rebuild's migration write merges: after each write the database
/// holds, all of which it had read, though its header is from when it was
/// queued (coven.md §18.3).
#[derive(Clone, Copy, Debug)]
pub struct Place {
    /// The slot before the marker's: the writes of the marker's own slot are its
    /// device's earlier ones, which each of its writes had read.
    pub read_through: u64,
    /// A timestamp after each write's.
    pub timestamp: coven_merge::Timestamp,
}

impl Place {
    /// The place of the migration write `header`, whose marker is in slot
    /// `slot`, after the writes that `database` holds.
    pub fn after_each_write(
        database: &StoreSql,
        header: &coven_format::write::WriteHeader,
        slot: u64,
    ) -> Result<Self, DbError> {
        use coven_database_base::write_encoding::{latest_timestamp, timestamp};
        let latest = latest_timestamp(database)?.max(Some(header.timestamp));
        Ok(Self {
            read_through: slot - 1,
            timestamp: timestamp(latest, std::time::UNIX_EPOCH, header.position.device)?,
        })
    }
}

/// A row's stored generations, oldest first: each one's `_coven_rows` id,
/// its number, and the write that started it.
#[derive(Clone)]
struct Generations(Vec<(i64, u64, WriteId)>);

impl Weight for Generations {
    fn weight(&self) -> usize {
        std::mem::size_of_val(self.0.as_slice())
    }
}

/// How many keys one `load_key_rows` statement reads.
pub const KEY_CHUNK: usize = 500;

/// The statement reading the merge rows of `count` keys. The keys are the
/// outer loop (`CROSS JOIN` fixes the order): left to choose, the planner
/// scans all of `_coven_rows` once it expects more than a few keys, which
/// costs a write time in proportion to the store's size.
pub fn key_rows_sql(count: usize) -> String {
    let values = vec!["(?,?)"; count].join(",");
    format!("WITH k(t,k) AS (VALUES {values}) SELECT DISTINCT r.table_name,r.key,r.audience FROM k CROSS JOIN _coven_rows r ON r.table_name=k.t AND r.key=k.k")
}

/// The merge rows one app key has stored, one for each audience.
#[derive(Clone)]
pub(crate) struct KeyRows(pub(crate) BTreeSet<RowId>);

impl Weight for KeyRows {
    fn weight(&self) -> usize {
        self.0.iter().map(|row| row.table.len() + row.key.len()).sum()
    }
}

/// Where the merge reads a row's values.
pub enum RowValues<'a> {
    /// The app's rows.
    App(&'a AppView<'a>),
    /// No values, only the schema.
    Schema(&'a coven_database_base::schema::Schema),
    /// The rows a snapshot installs, for these audiences.
    Snapshot(&'a coven_database_base::schema::Schema, &'a BTreeSet<Audience>),
    /// The staged rows of a download.
    Staged(&'a coven_database_base::schema::Schema),
}

impl<'a> MergeStore<'a> {
    /// The merge over the app's rows.
    pub fn new(database: &'a StoreSql, call: &'a StoreCall<'a>, app: &'a AppView<'a>) -> Self {
        Self {
            database,
            call,
            values: RowValues::App(app),
            metadata: WriteMetadata::new(database),
            rows: RowCache::all(),
            generations: RowCache::all(),
            keys: RowCache::all(),
            place: None,
        }
    }

    /// Read values and stored references without resolving app references.
    pub fn from_schema(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        schema: &'a coven_database_base::schema::Schema,
    ) -> Self {
        Self {
            database,
            call,
            values: RowValues::Schema(schema),
            metadata: WriteMetadata::new(database),
            rows: RowCache::all(),
            generations: RowCache::all(),
            keys: RowCache::all(),
            place: None,
        }
    }

    /// Load the writes that started `state`'s generations, read from a
    /// record outside this store, so their stamps can be read.
    pub fn know(&self, state: &RowState<Value>) -> Result<(), DbError> {
        for write in state.generations().values() {
            self.metadata.load(*write)?;
        }
        Ok(())
    }
    /// The merge over a snapshot's rows of `audiences`.
    pub fn from_snapshot(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        schema: &'a coven_database_base::schema::Schema,
        audiences: &'a BTreeSet<Audience>,
    ) -> Self {
        Self {
            database,
            call,
            values: RowValues::Snapshot(schema, audiences),
            metadata: WriteMetadata::new(database),
            rows: RowCache::all(),
            generations: RowCache::all(),
            keys: RowCache::all(),
            place: None,
        }
    }

    /// The merge over a download's staged rows.
    pub fn from_staged(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        schema: &'a coven_database_base::schema::Schema,
    ) -> Self {
        Self {
            database,
            call,
            values: RowValues::Staged(schema),
            metadata: WriteMetadata::new(database),
            rows: RowCache::all(),
            generations: RowCache::all(),
            keys: RowCache::all(),
            place: None,
        }
    }

    /// Immutable reader snapshots and staged rows can be reread without keeping
    /// every row value in memory while a connected region is materialized.
    pub fn without_row_cache(mut self) -> Self {
        self.rows = RowCache::Off;
        self.generations = RowCache::Off;
        self.keys = RowCache::Off;
        self
    }

    /// Keep the rows most recently read, up to `row_cache::RECENT` bytes of
    /// their values, so a region of a streamed write is read once for each
    /// run of uses without being held whole (§21.2).
    pub fn with_recent_rows(mut self) -> Self {
        self.rows = RowCache::recent(coven_database_base::row_cache::RECENT);
        self.generations = RowCache::recent(coven_database_base::row_cache::RECENT);
        self.keys = RowCache::recent(coven_database_base::row_cache::RECENT);
        self
    }

    /// The merge rows stored for an app key, one for each audience it has
    /// been in.
    pub fn key_rows(&self, table: &str, key: &[u8]) -> Result<BTreeSet<RowId>, DbError> {
        let id = (table.to_owned(), key.to_vec());
        if let Some(rows) = self.keys.get(&id) {
            return Ok(rows.0);
        }
        let rows: BTreeSet<RowId> = self
            .database
            .query(
                "SELECT DISTINCT table_name,key,audience FROM _coven_rows WHERE table_name=?1 AND key=?2",
                params![table, key],
                coven_database_base::row_queries::read_identity,
            )?
            .into_iter()
            .collect();
        if self.keys.keeps() {
            self.keys.insert(id, KeyRows(rows.clone()));
        }
        Ok(rows)
    }

    /// Read the merge rows of every key in `keys` that `key_rows` has not
    /// kept, in one statement for each chunk of keys, and keep them as
    /// `key_rows` would: a key with no rows keeps an empty set. Nothing is
    /// read when the store keeps no rows.
    pub fn load_key_rows<'k>(
        &self,
        keys: impl IntoIterator<Item = (&'k str, &'k [u8])>,
    ) -> Result<(), DbError> {
        if !self.keys.keeps() {
            return Ok(());
        }
        let wanted: BTreeSet<(String, Vec<u8>)> = keys
            .into_iter()
            .map(|(table, key)| (table.to_owned(), key.to_vec()))
            .filter(|id| self.keys.peek(id, |_| ()).is_none())
            .collect();
        let wanted: Vec<_> = wanted.into_iter().collect();
        for chunk in wanted.chunks(KEY_CHUNK) {
            let mut found = BTreeMap::<(String, Vec<u8>), BTreeSet<RowId>>::new();
            for row in self.database.query(
                &key_rows_sql(chunk.len()),
                sqlive::rusqlite::params_from_iter(chunk.iter().flat_map(|(table, key)| {
                    [
                        sqlive::rusqlite::types::Value::Text(table.clone()),
                        sqlive::rusqlite::types::Value::Blob(key.clone()),
                    ]
                })),
                coven_database_base::row_queries::read_identity,
            )? {
                found.entry((row.table.clone(), row.key.clone())).or_default().insert(row);
            }
            for id in chunk {
                let rows = found.remove(id).unwrap_or_default();
                self.keys.insert(id.clone(), KeyRows(rows));
            }
        }
        Ok(())
    }

    /// An empty cache of other rows derived from this store's, keeping what
    /// this store keeps.
    pub fn row_cache_like<V: Clone + Weight>(&self) -> RowCache<RowId, V> {
        self.rows.like()
    }

    /// Whether values come from the transaction's download stage.
    pub fn staged(&self) -> bool {
        matches!(self.values, RowValues::Staged(_))
    }

    /// Keep the values of the rows in `region` for their materialization.
    pub fn retain_materialization_values(&self, region: &BTreeSet<RowId>) -> Result<(), DbError> {
        if matches!(self.values, RowValues::Staged(_)) {
            for row in region {
                let state = self.row(row)?.state;
                crate::staging::staged_rows::retain_values(self.database, row, &state)?;
            }
        }
        Ok(())
    }

    /// The place of the write `id` among the writes the merge names.
    pub fn write_ordinal(&self, id: WriteId) -> i64 {
        self.metadata.ordinal(id)
    }

    /// The applied-write row of `id`, a write that a row this store read names.
    pub fn write(&self, id: WriteId) -> StoredWrite {
        self.metadata.writes.borrow()[&id].clone()
    }

    /// What the merge records of the row `id`.
    pub fn row(&self, id: &RowId) -> Result<StoredRow, DbError> {
        if let Some(row) = self.rows.get(id) {
            return Ok(row);
        }
        let row = self.read_row(id, true)?;
        if self.rows.keeps() {
            self.rows.insert(id.clone(), row.clone());
        }
        Ok(row)
    }

    /// A row's stored generation, zero for a row never held. Nothing changes
    /// it before the store's write commits, so a local write's capture, its
    /// record and its merge share one read of each row's.
    pub fn generation(&self, id: &RowId) -> Result<u64, DbError> {
        if let Some(generation) = self.rows.peek(id, |row| row.state.generation()) {
            return Ok(generation);
        }
        let generations = self.generations(id, true)?;
        Ok(generations.0.last().map_or(0, |(_, generation, _)| *generation))
    }

    /// A row's generations: those a generation read kept, or read now, and
    /// kept when `keep`. A read of the row's whole state keeps that instead.
    fn generations(&self, id: &RowId, keep: bool) -> Result<Generations, DbError> {
        if let Some(generations) = self.generations.get(id) {
            return Ok(generations);
        }
        let generations = Generations(self.database.query("SELECT r.id,r.generation,w.id,w.timestamp,w.number,w.read_through,w.slot,w.schema_version FROM _coven_rows r JOIN _coven_writes w ON w.id=r.write_id WHERE r.table_name=?1 AND r.key=?2 AND r.audience=?3 ORDER BY r.generation", params![id.table, id.key, &id.audience], |r| Ok((r.get::<_,i64>(0)?, counter(r.get(1)?)?, self.metadata.retain(r,2)?)))?);
        if keep && self.generations.keeps() {
            self.generations.insert(id.clone(), generations.clone());
        }
        Ok(generations)
    }

    /// Snapshot merge records and loss validation read generations and winning
    /// cells independently of the loss section, without loading prior losses.
    pub fn row_without_losses(&self, id: &RowId) -> Result<StoredRow, DbError> {
        self.read_row(id, false)
    }

    fn read_row(&self, id: &RowId, with_losses: bool) -> Result<StoredRow, DbError> {
        #[cfg(any(test, feature = "test-utils"))]
        self.call.record_merge_load(&id.table);
        let audience = &id.audience;
        let generations = self.generations(id, false)?.0;
        let current = generations.last().map(|(ordinal, generation, _)| (*ordinal, *generation));
        let mut cells = BTreeMap::new();
        let mut loss = None;
        if let Some((ordinal, generation)) =
            current.filter(|(_, g)| coven_merge::generation_present(*g))
        {
            let retained = crate::merge::loss_record::removed(self.database, id, generation)?;
            let staged = match self.values {
                RowValues::Staged(schema) => {
                    crate::staging::staged_rows::values(self.database, schema, id)?
                }
                _ => None,
            };
            let raw_staged = staged.is_some();
            let mut values = if let Some(values) = staged {
                loss = retained.as_ref().map(|removed| removed.loss);
                values
            } else if let Some(removed) = retained {
                loss = Some(removed.loss);
                removed.columns.into_iter().map(|(n, v)| (n, v.value)).collect()
            } else {
                match self.values {
                    // A present row the app's tables don't show was taken out
                    // by removal rules, whose record holds its values: with
                    // neither, the store is damaged (§19.3).
                    RowValues::App(app) => {
                        let app = app
                            .row(&(id.table.clone(), id.key.clone()))?
                            .ok_or(DbError::DamagedDatabase)?;
                        if app.audience != id.audience {
                            return Err(DbError::DamagedDatabase);
                        }
                        app.values
                    }
                    RowValues::Snapshot(schema, audiences) if audiences.contains(&id.audience) => {
                        crate::staging::staged_rows::installed_values(self.database, schema, id)?
                    }
                    RowValues::Schema(schema)
                    | RowValues::Snapshot(schema, _)
                    | RowValues::Staged(schema) => coven_database_base::write_rows::read_values(
                        self.database,
                        &schema.tables[&id.table.to_ascii_lowercase()],
                        &id.key,
                    )?
                    .ok_or(DbError::DamagedDatabase)?,
                }
            };
            // Staged cells already contain written values. A correction for
            // an earlier displayed NULL must not replace a new target.
            if !raw_staged {
                values.extend(crate::merge::written_values::load(self.database, ordinal)?);
            }
            let mut references = BTreeMap::<String, BTreeMap<_, _>>::new();
            for (column,key,parent) in self.database.query("SELECT c.column_name,f.identity,v.parent_table,v.parent_key,v.parent_audience,v.parent_generation FROM _coven_references v JOIN _coven_foreign_keys f ON f.id=v.foreign_key_id JOIN _coven_columns c ON c.id=v.column_id WHERE v.row_id=?1", [ordinal], |r| Ok((r.get::<_,String>(0)?,decoded(merge_fields::decode_foreign_key(&r.get::<_,Vec<u8>>(1)?))?, coven_merge::Parent { row: RowId { table:r.get(2)?,key:r.get(3)?,audience:coven_database_base::write_encoding::audience(r, 4)? }, generation:counter(r.get(5)?)? })))? {
                references.entry(column).or_default().insert(key,parent);
            }
            for (name, write) in self.database.query("SELECT c.column_name,w.id,w.timestamp,w.number,w.read_through,w.slot,w.schema_version FROM _coven_cells v JOIN _coven_columns c ON c.id=v.column_id JOIN _coven_writes w ON w.id=v.write_id WHERE v.row_id=?1", [ordinal], |r| Ok((r.get::<_,String>(0)?,self.metadata.retain(r,1)?)))? {
                let parents = references.remove(&name).unwrap_or_default();
                cells.insert(name.clone(), Cell { write, value: ColumnValue { value: values[&name].clone(), parents } });
            }
            assert!(references.is_empty(), "reference names a missing cell");
        }
        let mut lost = BTreeMap::new();
        let mut lost_ids = BTreeMap::new();
        if with_losses {
            let records = self.database.query("SELECT l.id,l.generation,c.column_name,l.value,l.set_by,l.replaced_by FROM _coven_lost l JOIN _coven_columns c ON c.id=l.column_id WHERE l.table_name=?1 AND l.key=?2 AND l.audience=?3 AND l.column_id IS NOT NULL AND l.replacement_kind='write' AND l.frozen=0", params![id.table,id.key,audience], |r| Ok((r.get::<_,i64>(0)?, counter(r.get(1)?)?,r.get::<_,String>(2)?,decoded(merge_fields::decode_column_value(&r.get::<_,Vec<u8>>(3)?))?,decoded(merge_fields::decode_write_id(&r.get::<_,Vec<u8>>(4)?))?,decoded(merge_fields::decode_write_id(&r.get::<_,Vec<u8>>(5)?))?)))?;
            for (ordinal, generation, column, value, set_by, replaced_by) in records {
                self.metadata.load(set_by)?;
                self.metadata.load(replaced_by)?;
                let key = LostKey { column, write: set_by };
                lost_ids.insert(key.clone(), ordinal);
                lost.insert(key, LostValue { incarnation: generation, value, replaced_by });
            }
        }
        let state = coven_merge::RowState::from_parts(
            id.clone(),
            generations.into_iter().map(|(_, g, w)| (g, w)).collect(),
            cells,
            lost,
            &self.metadata,
        )
        .expect("stored merge state satisfies its invariants");
        Ok(StoredRow { state, ordinal: current.map(|(id, _)| id), loss, lost_ids })
    }

    /// Merge every record as a write at `place`.
    pub fn at(self, place: Option<Place>) -> Self {
        Self { place, ..self }
    }

    /// Merge `record`'s changes, and return each row's new state.
    pub fn apply(
        &self,
        record: &WriteRecord,
    ) -> Result<BTreeMap<RowId, RowUpdate<Value>>, DbError> {
        let write = self.arriving(record)?;
        let invalid = |error| DbError::InvalidWrite { write: write.id, error };
        // Skipped and excluded parts can leave no rows; their applied metadata
        // must obey the same causal rules as writes with visible changes.
        write.validate_metadata(&self.metadata).map_err(invalid)?;
        let mut updates = BTreeMap::new();
        for row in write.changes.keys() {
            let old = self.row(row)?;
            let update = coven_merge::apply(&old.state, &write, &self.metadata).map_err(invalid)?;
            updates.insert(row.clone(), update);
        }
        Ok(updates)
    }

    /// Merge `record`'s change of `state`'s row into `state`, a row's state
    /// that this store's records don't hold.
    pub fn apply_to(
        &self,
        record: &WriteRecord,
        state: &RowState<Value>,
    ) -> Result<RowUpdate<Value>, DbError> {
        for write in crate::history::forget_entries::names(state) {
            self.metadata.load(write)?;
        }
        let write = self.arriving(record)?;
        coven_merge::apply(state, &write, &self.metadata)
            .map_err(|error| DbError::InvalidWrite { write: write.id, error })
    }

    /// `record` as the merge reads an arriving write.
    fn arriving<'s>(
        &'s self,
        record: &WriteRecord,
    ) -> Result<coven_merge::Write<Value, impl coven_merge::WritePast + 's>, DbError> {
        let (timestamp, read_through) = match self.place {
            Some(place) => (place.timestamp, place.read_through),
            None => (record.header.timestamp, record.header.read_through),
        };
        let latest = self
            .database
            .query(
                &newest_read(),
                params![
                    read_through.to_be_bytes().as_slice(),
                    record.header.position.device,
                    record.header.position.number.to_be_bytes().as_slice()
                ],
                |r| {
                    let stamp = decoded(merge_fields::decode_timestamp(&r.get::<_, Vec<u8>>(0)?))?;
                    Ok(WriteId { device: stamp.device(), number: counter(r.get(1)?)? })
                },
            )?
            .pop();
        if let Some(latest) = latest {
            self.metadata.load(latest)?;
        }
        let past = coven_merge::SlotPast::new(
            record.header.position,
            read_through,
            |id: &WriteId| self.metadata.writes.borrow().get(id).and_then(|w| w.slot),
            latest,
        );
        Ok(coven_merge::Write {
            id: record.header.position,
            timestamp,
            had_read: past,
            changes: record
                .parts
                .iter()
                .flat_map(|p| &p.rows)
                .map(|c| (c.row.clone(), c.change.clone()))
                .collect(),
        })
    }
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (
            "merge_store.rs",
            "WITH k(t,k) AS (VALUES {values}) SELECT DISTINCT r.table_name,r.key,r.audience FROM k CROSS JOIN _coven_rows r ON r.table_name=k.t AND r.key=k.k",
            "2" | "k",
        ) => Some("a write's keys are the statement's own values"),
        _ => None,
    }
}

#[cfg(test)]
#[path = "merge_store_tests.rs"]
mod tests;
