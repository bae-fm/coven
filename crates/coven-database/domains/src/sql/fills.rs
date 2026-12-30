//! The app's fills (§9.4): the checks an open runs on them, and running one.
//! A fill's SQL makes what some of the app's triggers keep from the rows the
//! store has, so a load that brings most of those rows runs it once in place
//! of the triggers for each row (§16.5).

use coven_database_base::internal_schema::reserved_name;
use coven_database_base::sqlite::{rowid_guard, StoreSql};
use coven_database_base::write_rows::dangling_reference;
use coven_database_base::{DbError, Fill, FillProblem, SchemaError, SyncedTable};
use sqlive::sql::{identifier, tokens, Token};
use sqlive::{trigger_event, Access, TriggerEvent};
use std::collections::{BTreeMap, BTreeSet};

/// A trigger of the main schema that the app made.
struct Trigger {
    name: String,
    /// The table or view it follows, lowercase.
    table: String,
    event: TriggerEvent,
}

/// What the checks read of the main schema.
struct Schema {
    /// The app's triggers.
    triggers: Vec<Trigger>,
    /// The tables, lowercase. A trigger that follows none of them follows a
    /// view.
    tables: BTreeSet<String>,
    /// Each FTS5 table that indexes another's rows, with that table or view
    /// and the tables a view of it reads, all lowercase.
    contents: BTreeMap<String, BTreeSet<String>>,
}

impl Schema {
    fn read(db: &StoreSql) -> Result<Self, DbError> {
        let found = db.query(
            "SELECT name,tbl_name,sql FROM main.sqlite_schema WHERE type='trigger' ORDER BY rowid",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
        )?;
        let mut triggers = Vec::new();
        for (name, table, sql) in found {
            if reserved_name(&name) {
                continue;
            }
            let event = trigger_event(&sql)?
                .ok_or(DbError::Invariant { what: "a trigger follows a change of rows" })?;
            triggers.push(Trigger { name, table: table.to_ascii_lowercase(), event });
        }
        let listed = db.query(
            "SELECT lower(name),sql FROM main.sqlite_schema WHERE type='table'",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        )?;
        let mut tables = BTreeSet::new();
        let mut contents = BTreeMap::new();
        for (name, sql) in listed {
            if let Some(Index { content: Some(content) }) =
                sql.as_deref().map(index_of).transpose()?.flatten()
            {
                if !content.is_empty() {
                    contents.insert(name.clone(), content_reads(db, &content)?);
                }
            }
            tables.insert(name);
        }
        Ok(Self { triggers, tables, contents })
    }

    /// Whether `trigger` follows a table and not a view.
    fn follows_table(&self, trigger: &Trigger) -> bool {
        self.tables.contains(&trigger.table)
    }

    /// `accesses`, with a read of its content for each access to an FTS5 table
    /// that indexes another's rows: FTS5 reads them in statements of its own,
    /// which preparing the one that names the index doesn't report.
    fn with_contents(&self, mut accesses: Vec<Access>) -> Vec<Access> {
        let read: Vec<_> = accesses
            .iter()
            .filter_map(|access| Some((self.contents.get(&access.table)?, &access.accessor)))
            .flat_map(|(contents, accessor)| {
                contents.iter().map(|table| Access {
                    table: table.clone(),
                    write: false,
                    accessor: accessor.clone(),
                })
            })
            .collect();
        accesses.extend(read);
        accesses
    }
}

/// What the triggers that `trigger`'s change fires read and write, the views
/// they read included.
fn accesses_of(db: &StoreSql, schema: &Schema, trigger: &Trigger) -> Result<Vec<Access>, DbError> {
    let change = change(db, &trigger.table, trigger.event)?;
    Ok(schema.with_contents(db.trigger_accesses(&change)?))
}

/// An FTS5 table, as its `CREATE VIRTUAL TABLE` declares it.
struct Index {
    /// Its `content` option: the table or view whose rows it indexes, or
    /// empty for one that keeps none; none when it keeps its own.
    content: Option<String>,
}

/// The FTS5 table that `sql` makes, if it makes one.
fn index_of(sql: &str) -> Result<Option<Index>, DbError> {
    let tokens = tokens(sql)?;
    let module = tokens.windows(2).find(|pair| pair[0].word("using")).map(|pair| &pair[1]);
    if !module.is_some_and(|module| module.word("fts5")) {
        return Ok(None);
    }
    let content = tokens.windows(3).find_map(|part| {
        let option = part[0].word("content") && part[1] == Token::Symbol('=');
        option.then(|| match &part[2] {
            Token::Word(name) | Token::Quoted(name) | Token::String(name) => {
                name.to_ascii_lowercase()
            }
            Token::Symbol(_) => String::new(),
        })
    });
    Ok(Some(Index { content }))
}

/// The table or view `content`, and the tables that a view of that name reads.
fn content_reads(db: &StoreSql, content: &str) -> Result<BTreeSet<String>, DbError> {
    let select = format!("SELECT * FROM main.{}", identifier(content));
    let ((), accesses) = db.accesses(|db| Ok::<_, DbError>(db.prepare_host(&select)?))?;
    let mut read: BTreeSet<_> = accesses.into_iter().map(|access| access.table).collect();
    read.insert(content.to_owned());
    Ok(read)
}

/// A change of `table` that fires its triggers of `event`.
fn change(db: &StoreSql, table: &str, event: TriggerEvent) -> Result<String, DbError> {
    let name = format!("main.{}", identifier(table));
    Ok(match event {
        TriggerEvent::Insert => format!("INSERT INTO {name} DEFAULT VALUES"),
        TriggerEvent::Delete => format!("DELETE FROM {name}"),
        // Every column that a statement can set, so each UPDATE OF fires.
        TriggerEvent::Update => {
            let columns = db.query(
                "SELECT name FROM pragma_table_xinfo(?1,'main') WHERE hidden=0",
                [table],
                |r| r.get::<_, String>(0),
            )?;
            let set: Vec<_> =
                columns.iter().map(|column| format!("{0}={0}", identifier(column))).collect();
            format!("UPDATE {name} SET {}", set.join(","))
        }
    })
}

/// `names`, lowercase.
fn lowercase(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| name.to_ascii_lowercase()).collect()
}

/// Refuse the fill `fill`.
fn refused(fill: &Fill, problem: FillProblem) -> DbError {
    SchemaError::Fill { fill: fill.name.to_owned(), problem }.into()
}

/// Refuse the app's fills that a load couldn't run in place of their triggers
/// (§9.4). The open's migrations are done, and the caller holds a transaction:
/// the checks drop triggers in savepoints, which roll back.
pub fn check(db: &StoreSql, synced: &[SyncedTable], fills: &[Fill]) -> Result<(), DbError> {
    let schema = Schema::read(db)?;
    check_names(&schema, synced, fills)?;
    for (position, fill) in fills.iter().enumerate() {
        check_outside_triggers(db, &schema, synced, fill)?;
        check_own_triggers(db, &schema, fill)?;
        check_sql(db, &schema, fill, &fills[position + 1..])?;
    }
    Ok(())
}

/// Refuse a fill that names what the main schema doesn't have, what another
/// name in the fills already has, or what a fill can't keep.
fn check_names(schema: &Schema, synced: &[SyncedTable], fills: &[Fill]) -> Result<(), DbError> {
    let syncs: BTreeSet<_> = synced.iter().map(|table| table.name.to_ascii_lowercase()).collect();
    let shared = lowercase(&shared_triggers(synced));
    let triggers: BTreeMap<_, _> = schema
        .triggers
        .iter()
        .map(|trigger| (trigger.name.to_ascii_lowercase(), trigger))
        .collect();
    let mut named_triggers = BTreeSet::new();
    let mut named_tables = BTreeSet::new();
    for fill in fills {
        for &trigger in fill.triggers {
            let key = trigger.to_ascii_lowercase();
            let trigger = trigger.to_owned();
            let problem = if !triggers.contains_key(&key) {
                FillProblem::MissingTrigger { trigger }
            } else if shared.contains(&key) {
                FillProblem::SharedTrigger { trigger }
            } else if !schema.follows_table(triggers[&key]) {
                FillProblem::ViewTrigger { trigger }
            } else if !named_triggers.insert(key) {
                FillProblem::RepeatedTrigger { trigger }
            } else {
                continue;
            };
            return Err(refused(fill, problem));
        }
        for &table in fill.tables {
            let key = table.to_ascii_lowercase();
            let table = table.to_owned();
            let problem = if reserved_name(&key) {
                FillProblem::CovenTable { table }
            } else if syncs.contains(&key) {
                FillProblem::SyncedTable { table }
            } else if !schema.tables.contains(&key) {
                FillProblem::MissingTable { table }
            } else if !named_tables.insert(key) {
                FillProblem::RepeatedTable { table }
            } else {
                continue;
            };
            return Err(refused(fill, problem));
        }
    }
    Ok(())
}

/// The shared triggers that the synced tables declare.
fn shared_triggers(synced: &[SyncedTable]) -> Vec<&str> {
    synced.iter().flat_map(|table| table.shared_triggers()).map(String::as_str).collect()
}

/// Refuse the fill when a trigger outside it follows, writes or reads one of
/// its tables. The shared triggers aren't checked: a load changes rows as
/// applying, and each of them is skipped then.
fn check_outside_triggers(
    db: &StoreSql,
    schema: &Schema,
    synced: &[SyncedTable],
    fill: &Fill,
) -> Result<(), DbError> {
    let tables = lowercase(fill.tables);
    let dropped: Vec<_> = fill.triggers.iter().copied().chain(shared_triggers(synced)).collect();
    let left_out = lowercase(&dropped);
    let outside: Vec<_> = schema
        .triggers
        .iter()
        .filter(|trigger| !left_out.contains(&trigger.name.to_ascii_lowercase()))
        .collect();
    if let Some(trigger) = outside.iter().find(|trigger| tables.contains(&trigger.table)) {
        let problem = FillProblem::TableFollowed {
            table: trigger.table.clone(),
            trigger: trigger.name.clone(),
        };
        return Err(refused(fill, problem));
    }
    // SQLite names the innermost trigger or view that reads a table, so a
    // trigger that reads through a view can't be told by name. Without the
    // fill's own triggers, whatever a trigger or a view of one still does to
    // the fill's tables is an outside trigger's. The change of a view reads
    // the view's tables before its trigger runs, and no load changes a view:
    // of a view's trigger, only what it writes counts here, and a load reaches
    // its reads through a trigger on a table.
    let touches = |changed: &Trigger, access: &Access| {
        tables.contains(&access.table)
            && (access.write || schema.follows_table(changed))
            && access.accessor.as_deref().is_some_and(|name| !rowid_guard(name))
    };
    db.discarded_savepoint(|db| {
        db.without_triggers(&dropped, |db| {
            let mut changes = BTreeSet::new();
            for &trigger in &outside {
                if !changes.insert((&trigger.table, trigger.event)) {
                    continue;
                }
                let accesses = accesses_of(db, schema, trigger)?;
                if accesses.iter().any(|access| touches(trigger, access)) {
                    return Err(refused(fill, outside_problem(db, schema, &outside, &touches)?));
                }
            }
            Ok(())
        })
    })
}

/// Which of the `outside` triggers reads or writes a table that `touches`
/// takes, and how: what its change does with every other table's trigger
/// dropped. A view's triggers stay, since a statement that writes the view
/// doesn't prepare without them.
fn outside_problem(
    db: &StoreSql,
    schema: &Schema,
    outside: &[&Trigger],
    touches: &dyn Fn(&Trigger, &Access) -> bool,
) -> Result<FillProblem, DbError> {
    for &trigger in outside {
        let others: Vec<_> = outside
            .iter()
            .filter(|other| other.name != trigger.name && schema.follows_table(other))
            .map(|other| other.name.as_str())
            .collect();
        let accesses = db.without_triggers(&others, |db| accesses_of(db, schema, trigger))?;
        let touching = || accesses.iter().filter(|access| touches(trigger, access));
        if let Some(access) = touching().find(|a| a.write).or_else(|| touching().next()) {
            // The access is of a trigger, the changed one or one that its
            // change reaches through a view, or of a view that it reads.
            let does = outside.iter().find(|other| {
                access
                    .accessor
                    .as_deref()
                    .is_some_and(|name| name.eq_ignore_ascii_case(&other.name))
            });
            let (table, trigger) = (access.table.clone(), does.unwrap_or(&trigger).name.clone());
            return Ok(if access.write {
                FillProblem::TableWritten { table, trigger }
            } else {
                FillProblem::TableRead { table, trigger }
            });
        }
    }
    Err(DbError::Invariant { what: "one trigger reads or writes what its change does" })
}

/// Refuse the fill when one of its triggers writes a table outside it.
fn check_own_triggers(db: &StoreSql, schema: &Schema, fill: &Fill) -> Result<(), DbError> {
    let tables = lowercase(fill.tables);
    let own = lowercase(fill.triggers);
    for trigger in &schema.triggers {
        if !own.contains(&trigger.name.to_ascii_lowercase()) {
            continue;
        }
        let outside = accesses_of(db, schema, trigger)?.into_iter().find(|access| {
            access.write
                && !tables.contains(&access.table)
                && access
                    .accessor
                    .as_deref()
                    .is_some_and(|name| own.contains(&name.to_ascii_lowercase()))
        });
        if let Some(Access { table, accessor: Some(trigger), .. }) = outside {
            return Err(refused(fill, FillProblem::TriggerWrites { trigger, table }));
        }
    }
    Ok(())
}

/// Refuse the fill when its SQL doesn't prepare, writes a table outside it,
/// leaves one of its tables unwritten, or reads a table of one of the fills
/// `later` than it.
fn check_sql(db: &StoreSql, schema: &Schema, fill: &Fill, later: &[Fill]) -> Result<(), DbError> {
    // Without the fill's triggers, as a load runs it, so that a table which
    // only a trigger would write doesn't count as written.
    let prepared = db.discarded_savepoint(|db| {
        db.without_triggers(fill.triggers, |db| {
            Ok::<_, DbError>(db.accesses(|db| {
                let _scope = db.write_scope();
                db.app_batch_each(fill.sql, |_, _| Ok(())).map_err(DbError::from)
            }))
        })
    })?;
    let accesses = match prepared {
        Ok(((), accesses)) => schema.with_contents(accesses),
        // A failure of the store's, not of the statement.
        Err(error @ (DbError::DamagedDatabase | DbError::Bug(_))) => return Err(error),
        Err(error) if error.is_disk() => return Err(error),
        Err(error) => return Err(refused(fill, FillProblem::Sql { reason: error.to_string() })),
    };
    let tables = lowercase(fill.tables);
    if let Some(access) = accesses.iter().find(|a| a.write && !tables.contains(&a.table)) {
        return Err(refused(fill, FillProblem::SqlWrites { table: access.table.clone() }));
    }
    let unwritten = fill
        .tables
        .iter()
        .find(|table| !accesses.iter().any(|a| a.write && a.table.eq_ignore_ascii_case(table)));
    if let Some(&table) = unwritten {
        return Err(refused(fill, FillProblem::TableUnwritten { table: table.to_owned() }));
    }
    for access in &accesses {
        let runs_after = later.iter().find(|other| lowercase(other.tables).contains(&access.table));
        if let Some(other) = runs_after {
            let problem =
                FillProblem::SqlReads { table: access.table.clone(), later: other.name.to_owned() };
            return Err(refused(fill, problem));
        }
    }
    Ok(())
}

/// Run each of `fills` in the open transaction, with every foreign key
/// deferred to its commit, so that a fill can empty a table that a key refers
/// to and fill it again. [`check_keys`] checks those keys before the commit.
pub fn run_all(db: &StoreSql, fills: &[Fill]) -> Result<(), DbError> {
    if fills.is_empty() {
        return Ok(());
    }
    // Turned off again, SQLite would forget the keys that are broken, so it
    // stays on until the transaction ends.
    db.batch("PRAGMA defer_foreign_keys=ON")?;
    fills.iter().try_for_each(|fill| run(db, fill))
}

/// Run `fill`'s SQL as app SQL in the local scope, in the open transaction.
fn run(db: &StoreSql, fill: &Fill) -> Result<(), DbError> {
    let _scope = db.local_scope();
    let ran = db
        .app_batch(fill.sql)
        .map_err(DbError::from)
        // SQLite ending the transaction says more than the statement that
        // ended it.
        .and_then(|()| Ok(db.require_transaction()?));
    // What says a bug, a shutdown or a damaged database stays as it is, for
    // those who ask an error which of these it is.
    ran.map_err(|error| match error {
        error @ (DbError::DamagedDatabase | DbError::Bug(_) | DbError::Shutdown(_)) => error,
        error => failed(fill, error),
    })
}

fn failed(fill: &Fill, source: DbError) -> DbError {
    DbError::FillFailed { fill: fill.name.to_owned(), source: Box::new(source) }
}

/// Fail, naming the fill, when a key of a table of one of `fills`, or of a
/// table that refers to one, names no row. The commit would fail, and not say
/// which fill left the key so.
pub fn check_keys(db: &StoreSql, fills: &[Fill]) -> Result<(), DbError> {
    for fill in fills {
        for table in fill.tables {
            let keyed = db.query(
                "SELECT ?1 UNION SELECT m.name FROM main.sqlite_schema AS m
                 JOIN pragma_foreign_key_list(m.name,'main') AS k
                 WHERE m.type='table' AND k.\"table\"=?1 COLLATE NOCASE",
                [table],
                |r| r.get::<_, String>(0),
            )?;
            for keyed in keyed {
                let check = format!("PRAGMA main.foreign_key_check({})", identifier(&keyed));
                if !db.query(&check, [], |_| Ok(()))?.is_empty() {
                    return Err(failed(fill, dangling_reference()));
                }
            }
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "fills_check.rs"]
mod compare;
#[cfg(any(test, feature = "test-utils"))]
pub use compare::{compare, FillCheckError};
