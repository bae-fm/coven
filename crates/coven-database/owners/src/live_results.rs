//! A live query's results for code on an async executor.

use coven_database_base::{DbError, LiveQuery};
use coven_foundation::task::{blocking_completing, Bug, CarriesBug};

/// A live query's next answer from the blocking pool.
pub enum LiveResult<T, E> {
    /// The query answered and can run again.
    Next(LiveQuery<T, E>, Result<T, E>),
    /// The query failed and ended.
    Failed(E),
    /// The query had already ended.
    Ended,
}

struct RunError<T, E> {
    query: LiveQuery<T, E>,
    error: E,
}

impl<T, E: CarriesBug> CarriesBug for RunError<T, E> {
    fn bug(&self) -> Option<&Bug> {
        self.error.bug()
    }
}

/// Wait for `changed()` on the executor, run the query on tokio's blocking
/// pool, and wait again when a write-caused result equals the last. A panic
/// in the blocking task or a pool that dropped it ends the query with
/// `DbError::Bug` or `DbError::Shutdown`, respectively (E15).
///
/// Dropping this future loses the query, since the pool's thread holds it. A
/// run that has already started ends on its own thread, and a bug in its
/// result goes to the store's bug sink (E15).
pub async fn next_result<T, E>(mut query: LiveQuery<T, E>) -> LiveResult<T, E>
where
    T: Clone + PartialEq + Send + 'static,
    E: From<DbError> + CarriesBug + Send + 'static,
{
    loop {
        if query.has_ended() {
            return LiveResult::Ended;
        }
        query.changed().await;
        let bugs = query.bugs().clone();
        let result = blocking_completing(
            "live query",
            bugs,
            coven_database_base::commit_task::bind(move || match query.run_changed() {
                None => Ok((query, None)),
                Some(Ok(value)) => Ok((query, Some(value))),
                Some(Err(error)) => Err(RunError { query, error }),
            }),
        )
        .await;
        match result {
            Ok(Ok((next, None))) => query = next,
            Ok(Ok((next, Some(value)))) => return LiveResult::Next(next, Ok(value)),
            Ok(Err(RunError { query, error })) if query.has_ended() => {
                return LiveResult::Failed(error);
            }
            Ok(Err(RunError { query, error })) => return LiveResult::Next(query, Err(error)),
            Err(failure) => return LiveResult::Failed(DbError::from(failure).into()),
        }
    }
}

#[cfg(test)]
#[path = "live_results_tests.rs"]
mod tests;
