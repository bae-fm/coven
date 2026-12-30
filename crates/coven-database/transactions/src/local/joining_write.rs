//! The app's write for a member's device as its registration applies (§13.2):
//! the person's profile, from the facts of its member's latest admission, or
//! of slot 1 for the store's creator (§10.3). It is written in the transaction
//! that first applies the device's registration, or, where audiences then wait
//! for their rebuild, in the one after which none waits (§18.3).

use crate::local::file_write::{FileWrite, WriteFiles};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, StoreState};
use coven_foundation::id_source::{CircleId, DeviceId, MemberId};
use sqlive::rusqlite::{Params, Row};

/// The facts of a member's latest admission, or of slot 1 for the store's
/// creator, which the joining write reads (§10.3, §13.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Joining {
    /// The member whose device registers.
    pub member: MemberId,
    /// The name the member's join request carried, or the creator's
    /// `create_store` was given; none after a recovery.
    pub person: Option<String>,
    /// The circle their latest admission made, or the creator's private
    /// circle slot 1 made.
    pub circle: CircleId,
}

/// App SQL inside a joining write: the statements of a local write and
/// nothing of coven's steps, so no operation, file or journal can be reached
/// from it. Returning an error rolls back the write and the transaction it
/// runs in: the registration's, or for an owed write the rebuild's install,
/// load or slot after which no audience waited.
pub struct JoiningWrite<'write> {
    files: &'write FileWrite<'write>,
}

impl<'write> JoiningWrite<'write> {
    /// The joining write whose files are `files`.
    pub fn new(files: &'write FileWrite<'write>) -> Self {
        Self { files }
    }

    /// Execute one app statement with parameters.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> sqlive::rusqlite::Result<usize> {
        self.files.execute(sql, params)
    }

    /// Execute app statements within this write's transaction.
    pub fn execute_batch(&self, sql: &str) -> sqlive::rusqlite::Result<()> {
        self.files.execute_batch(sql)
    }

    /// Map one app row, including changes already made by this write.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.files.query_row(sql, params, map)
    }

    /// Map all app rows produced by a query within this write.
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.files.query(sql, params, map)
    }

    /// Map all rows of a compiled read within this write
    /// (`SqlRead::query_compiled`).
    pub fn query_compiled<T, P, F>(
        &self,
        statement: sqlive::CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.files.query_compiled(statement, params, map)
    }
}

impl coven_database_domains::SqlRead for JoiningWrite<'_> {
    fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        JoiningWrite::query_row(self, sql, params, map)
    }

    fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        JoiningWrite::query(self, sql, params, map)
    }

    fn query_compiled<T, P, F>(
        &self,
        statement: sqlive::CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        JoiningWrite::query_compiled(self, statement, params, map)
    }
}

/// The app's joining write, as the database keeps it.
pub type JoiningHook = dyn Fn(&JoiningWrite<'_>, &Joining) -> Result<(), DbError> + Send + Sync;

/// A joining write that a transaction may owe: the app's write and the facts
/// it takes, with what a local write needs.
pub struct Registering<'a> {
    hook: &'a JoiningHook,
    joining: Joining,
    schema: &'a WriteSchema,
    device: DeviceId,
    now: std::time::SystemTime,
    files: &'a WriteFiles<'a>,
    /// Whether the transaction is the one that registers this device, not a
    /// later one, after which no audience may wait.
    registers: bool,
}

/// Whether `registering`'s write is made in this transaction, once it has
/// applied what it applies: when no audience waits then, since a waiting one
/// would refuse it. A registration with audiences that wait records the write
/// as owed, and the commit after which none waits makes it.
pub fn due(db: &StoreSql, registering: &Registering<'_>) -> Result<bool, DbError> {
    let owes = |owed| coven_database_domains::store::store_state_tables::set_joining_owed(db, owed);
    if coven_database_base::reload_gate::any_reloading(db)? {
        if registering.registers {
            owes(true)?;
        }
        return Ok(false);
    }
    if !registering.registers {
        owes(false)?;
    }
    Ok(true)
}

impl Registering<'_> {
    /// Make the owed write through `write`, which runs a local write's phases
    /// on its transaction with what that write needs and the app's SQL.
    pub fn make<R>(
        &self,
        write: impl FnOnce(
            &WriteSchema,
            DeviceId,
            std::time::SystemTime,
            &WriteFiles<'_>,
            &dyn Fn(&FileWrite<'_>) -> Result<(), DbError>,
        ) -> R,
    ) -> R {
        write(self.schema, self.device, self.now, self.files, &|files| {
            (self.hook)(&JoiningWrite::new(files), &self.joining)
        })
    }
}

/// The joining write the transaction that commits `state` may owe: the app
/// registered one, this device is a device of an active member who reads the
/// circle the facts name, and either the state the database has doesn't
/// register it yet or the write is owed from the registration. A write into a
/// circle the member no longer reads would be refused. Read before the transaction begins, so the write
/// runs in one transaction, and in none after it (§13.2).
pub fn owed<'a>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    hook: Option<&'a JoiningHook>,
    state: &StoreState,
    schema: &'a WriteSchema,
    now: std::time::SystemTime,
    files: &'a WriteFiles<'a>,
) -> Result<Option<Registering<'a>>, DbError> {
    let (Some(hook), Some(device)) = (hook, call.local_device()) else {
        return Ok(None);
    };
    let registers =
        coven_database_domains::store::store_state_tables::device_member(db, device)?.is_none();
    if !registers && !coven_database_domains::store::store_state_tables::joining_owed(db)? {
        return Ok(None);
    }
    let Some(registered) = state.devices.get(&device) else {
        return Ok(None);
    };
    let Some(member) = state.active_member(&registered.member).filter(|_| registered.active())
    else {
        return Ok(None);
    };
    let joined = &member.joined;
    if !state.reads_circle(joined.circle, &registered.member) {
        return Ok(None);
    }
    Ok(Some(Registering {
        hook,
        joining: Joining {
            member: registered.member,
            person: joined.person.clone(),
            circle: joined.circle,
        },
        schema,
        device,
        now,
        files,
        registers,
    }))
}
