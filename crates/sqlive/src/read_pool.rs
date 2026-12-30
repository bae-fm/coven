//! Reader reservations keep committed reads independent of the writer.

use super::Connections;
use crate::authorization::Policy;
use crate::authorization::PolicyError;
use crate::connection::HostSql;
use panic_as_error::locks::lock_unpoisoned;
use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex};

pub(super) struct ReadPool<P: Policy> {
    /// Opens a reader the first time a call takes its slot.
    connections: Arc<Connections<P>>,
    /// The handle each reader serves.
    handle: crate::Handle<P::Failure>,
    /// Each slot holds its reader once a call has taken it.
    readers: Vec<Mutex<Option<HostSql<P>>>>,
    /// What each reader runs before a call uses it (`Database::prepare_readers`).
    script: Option<String>,
    idle_readers: Mutex<Vec<usize>>,
    reader_ready: Condvar,
    #[cfg(any(test, feature = "test-utils"))]
    waiting: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl<P: Policy> ReadPool<P> {
    /// Run `visit` on each reader in turn, under its own lock, opening the
    /// readers no call has taken yet.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn each(&self, mut visit: impl FnMut(&mut HostSql<P>)) {
        for reader in &self.readers {
            super::with_locked(reader, |reader| {
                open_reader(&self.connections, &self.handle, self.script.as_deref(), reader)
                    .expect("a test's reader opens");
                visit(reader.as_mut().expect("opened above"));
            });
        }
    }

    /// A pool of `count` slots, the first holding `first` when the database
    /// already opened a reader.
    pub(super) fn new(
        connections: Arc<Connections<P>>,
        handle: crate::Handle<P::Failure>,
        count: NonZeroUsize,
        first: Option<HostSql<P>>,
    ) -> Self {
        let mut readers: Vec<_> = (0..count.get()).map(|_| Mutex::new(None)).collect();
        readers[0] = Mutex::new(first);
        Self {
            connections,
            handle,
            idle_readers: Mutex::new((0..count.get()).collect()),
            readers,
            script: None,
            reader_ready: Condvar::new(),
            #[cfg(any(test, feature = "test-utils"))]
            waiting: Mutex::new(None),
        }
    }

    /// Run `script` on the readers already open, and keep it for the others.
    pub(super) fn prepare(&mut self, script: String) -> Result<(), PolicyError<P>> {
        for reader in &self.readers {
            if let Some(open) = lock_unpoisoned(reader).as_ref() {
                open.batch(&script)?;
            }
        }
        self.script = Some(script);
        Ok(())
    }

    pub(super) fn close(self) -> Vec<PolicyError<P>> {
        let mut failures = Vec::new();
        for reader in self.readers {
            if let Some(reader) = panic_as_error::locks::into_unpoisoned(reader) {
                if let Err(error) = reader.close() {
                    failures.push(error);
                }
            }
        }
        failures
    }

    /// A free reader, opened now when no call has taken its slot before. A
    /// reader that fails to open goes back to the pool, and its error goes to
    /// the caller.
    pub(super) fn acquire_reader(&self) -> Result<Reader<'_, P>, PolicyError<P>> {
        let reader = self.take_slot();
        let mut slot = lock_unpoisoned(&self.readers[reader.index]);
        open_reader(&self.connections, &self.handle, self.script.as_deref(), &mut slot)?;
        drop(slot);
        Ok(reader)
    }

    fn take_slot(&self) -> Reader<'_, P> {
        let mut idle = lock_unpoisoned(&self.idle_readers);
        loop {
            if let Some(index) = idle.pop() {
                return Reader { pool: self, index };
            }
            #[cfg(any(test, feature = "test-utils"))]
            if let Some(waiting) = lock_unpoisoned(&self.waiting).take() {
                waiting.send(()).unwrap();
            }
            idle = panic_as_error::locks::wait_unpoisoned(&self.reader_ready, idle);
        }
    }
}

/// One of a database's readers, reserved for its caller until it drops.
/// Dropping it wakes a caller waiting for a reader, even when a call on it
/// panics.
pub struct Reader<'a, P: Policy> {
    pool: &'a ReadPool<P>,
    index: usize,
}

impl<P: Policy> Reader<'_, P> {
    /// Run `read` on the reader.
    pub fn host<R>(&self, read: impl FnOnce(&HostSql<P>) -> R) -> R {
        super::with_locked(&self.pool.readers[self.index], |reader| {
            read(reader.as_ref().expect("a reader opens as a call takes it"))
        })
    }
}

impl<P: Policy> Drop for Reader<'_, P> {
    fn drop(&mut self) {
        lock_unpoisoned(&self.pool.idle_readers).push(self.index);
        self.pool.reader_ready.notify_one();
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl<P: Policy> ReadPool<P> {
    /// Return a receiver that gets a message when the next caller waits for
    /// a reader.
    pub(super) fn observe_next_wait(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        assert!(lock_unpoisoned(&self.waiting).replace(sender).is_none());
        receiver
    }
}

/// Open the reader of `slot` when no call has taken the slot before, and
/// run `script` on it before the slot holds it.
fn open_reader<P: Policy>(
    connections: &Connections<P>,
    handle: &crate::Handle<P::Failure>,
    script: Option<&str>,
    slot: &mut Option<HostSql<P>>,
) -> Result<(), PolicyError<P>> {
    if slot.is_none() {
        let mut opened = connections.open(true)?;
        opened.serve(handle.clone(), None);
        if let Some(script) = script {
            opened.batch(script)?;
        }
        *slot = Some(opened);
    }
    Ok(())
}
