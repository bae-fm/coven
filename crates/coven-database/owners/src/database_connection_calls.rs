//! How a call on a store's connections gets one: a reader or the writer,
//! with the state coven keeps for that call beside it.

use super::DatabaseAccess;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::DbError;
use coven_foundation::task::CarriesBug;

impl<L> DatabaseAccess<L> {
    /// Read one committed state on a reader: read-only decisions never take
    /// the writer (§21.2).
    pub(super) fn with_committed<R, E: From<DbError> + CarriesBug>(
        &self,
        run: impl FnOnce(&StoreSql, &StoreCall<'_>) -> Result<R, E>,
    ) -> Result<R, E> {
        self.call(|| {
            self.with_reader(|reader, call| {
                coven_database_base::transaction_constants::read_with_constants(
                    reader,
                    call,
                    || run(reader, call),
                )
            })
        })
    }

    /// Run `run` on an idle reader, with constants of its own.
    ///
    /// A reader opens the first time a call takes it, so a call whose result
    /// is a `Result` fails with the error of a reader that would not open.
    pub(super) fn with_reader<R: ReaderResult>(
        &self,
        run: impl FnOnce(&StoreSql, &StoreCall<'_>) -> R,
    ) -> R {
        match self.database.reader() {
            Ok(reader) => self.with_leased(&reader, run),
            Err(error) => R::reader_failed(error.into()),
        }
    }

    /// Run `run` on `reader`, which the caller reserved, with constants of its own.
    pub(super) fn with_leased<R>(
        &self,
        reader: &sqlive::Reader<'_, coven_database_base::app_policy::CovenPolicy>,
        run: impl FnOnce(&StoreSql, &StoreCall<'_>) -> R,
    ) -> R {
        reader.host(|reader| run(reader, &StoreCall::new(None, None, &self.tests)))
    }

    pub(super) fn with_writer<R, E: From<DbError>>(
        &self,
        run: impl FnOnce(&mut StoreSql, &StoreCall<'_>) -> Result<R, E>,
    ) -> Result<R, E> {
        self.database.host(|writer| {
            #[cfg(any(test, feature = "test-utils"))]
            self.tests.record_work(|work| work.writer_holds += 1);
            if let Some(error) = self.observer.error() {
                return Err(DbError::from(error).into());
            }
            let device = writer.observes_commits().then_some(self.device);
            let call = StoreCall::new(device, Some(self.build), &self.tests);
            #[cfg(any(test, feature = "test-utils"))]
            let run = |writer, call| coven_foundation::test_work::writing(|| run(writer, call));
            run(writer, &call)
        })
    }
}

/// What a call run on a reader returns when no reader could open for it.
pub(crate) trait ReaderResult {
    /// The result of a call that never ran, because `error` stopped its
    /// reader from opening.
    fn reader_failed(error: DbError) -> Self;
}

impl<T, E: From<DbError>> ReaderResult for Result<T, E> {
    fn reader_failed(error: DbError) -> Self {
        Err(error.into())
    }
}
