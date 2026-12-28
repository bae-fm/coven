//! The connection of an upkeep thread, which opens at the thread's first
//! wake: a database whose commits never wake the thread never opens it.

use crate::authorization::{Policy, PolicyError};
use crate::connection::HostSql;
use crate::database::Connections;
use panic_as_error::locks::{into_unpoisoned, lock_unpoisoned};
use std::sync::{Arc, Mutex};

/// What an upkeep thread's connection is for, which decides how it is set up
/// as it opens.
pub(crate) enum Role {
    /// Checkpoints the WAL, and sends the main file's size to `sizes` after
    /// each checkpoint. It waits no longer for readers than a checkpoint's
    /// last step may.
    Checkpointer { sizes: tokio::sync::watch::Sender<u64> },
    /// Gathers the planner's statistics. When the database has a
    /// checkpointer, its commits leave checkpoints to it.
    Statistics { leave_checkpoints: bool },
}

/// One upkeep thread's connection, not open until a call runs on it. The
/// call holds it for as long as it runs.
pub(crate) struct LazyConnection<P: Policy> {
    connections: Arc<Connections<P>>,
    role: Role,
    slot: Mutex<Option<HostSql<P>>>,
}

impl<P: Policy> LazyConnection<P> {
    pub(crate) fn new(connections: Arc<Connections<P>>, role: Role) -> Self {
        Self { connections, role, slot: Mutex::new(None) }
    }

    /// Run `run` on the connection, once no other call holds it, opening and
    /// setting it up for its role first when no call has.
    pub(crate) fn with<R>(
        &self,
        run: impl FnOnce(&mut HostSql<P>) -> Result<R, PolicyError<P>>,
    ) -> Result<R, PolicyError<P>> {
        let mut slot = lock_unpoisoned(&self.slot);
        if slot.is_none() {
            let mut opened = self.connections.open(false)?;
            match &self.role {
                Role::Checkpointer { sizes } => {
                    opened.send_checkpointed_sizes(sizes.clone());
                    opened.batch(&format!(
                        "PRAGMA busy_timeout = {}",
                        crate::wal_checkpoints::READER_WAIT.as_millis()
                    ))?;
                }
                Role::Statistics { leave_checkpoints } => {
                    if *leave_checkpoints {
                        crate::wal_checkpoints::leave_checkpoints_to_checkpointer(&opened)?;
                    }
                }
            }
            *slot = Some(opened);
        }
        run(slot.as_mut().expect("opened above"))
    }

    /// Run `visit` on the connection, opening it first: a test reaches every
    /// connection of a database through this.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn visit(&self, visit: impl FnOnce(&HostSql<P>)) {
        self.with(|connection| {
            visit(connection);
            Ok(())
        })
        .expect("a test's upkeep connection opens");
    }

    /// Close the connection if a call opened it, so the next call opens
    /// another.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn reopen(&self) -> Result<(), PolicyError<P>> {
        match lock_unpoisoned(&self.slot).take() {
            Some(connection) => connection.close(),
            None => Ok(()),
        }
    }

    /// Close the connection if a call opened it.
    pub(crate) fn close(self) -> Result<(), PolicyError<P>> {
        match into_unpoisoned(self.slot) {
            Some(connection) => connection.close(),
            None => Ok(()),
        }
    }
}
