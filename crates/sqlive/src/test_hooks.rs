//! Hooks a test uses to make a connection fail, panic or end the process
//! where it chooses.

use super::{HostSql, Policy};

impl<P: Policy> HostSql<P> {
    /// Run `run` at each named point this connection passes from now on
    /// ([`Self::test_point`]), in place of what an earlier call set.
    pub fn on_test_point(&self, run: impl Fn(&Self, &str) + Send + 'static) {
        *self.test_points.borrow_mut() = Some(Box::new(run));
    }

    /// Pass the point `name`: coven and sqlive call this where a test may
    /// stop or change their work.
    pub fn test_point(&self, name: &str) {
        if let Some(run) = self.test_points.borrow().as_ref() {
            run(self, name);
        }
    }

    /// Fail each statement that fires `event` with `message`, through a
    /// trigger named `name`.
    pub fn fail_at(&self, name: &str, event: &str, message: &str) {
        self.batch(&format!(
            "CREATE TRIGGER {} {event} BEGIN SELECT RAISE(ABORT,'{}'); END",
            crate::sql::identifier(name),
            message.replace('\'', "''")
        ))
        .unwrap();
    }

    /// Set the most bytes a string or BLOB can hold on this connection,
    /// returning the limit it had.
    pub fn set_value_limit(&self, bytes: i32) -> i32 {
        self.connection.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, bytes).unwrap()
    }

    /// Set the most parameters a statement can bind on this connection. A
    /// statement prepared after the call is refused when it has more.
    pub fn set_bound_parameter_limit(&self, parameters: i32) {
        self.connection
            .set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_VARIABLE_NUMBER, parameters)
            .unwrap();
    }

    /// End the process with status 86 as the next commit writes the WAL.
    pub fn crash_after_next_commit(&mut self) {
        self.connection
            .wal_hook(Some(|_: &mut rusqlite::hooks::Wal, _| std::process::exit(86)))
            .unwrap();
    }

    /// Run `step` between the steps of each statement this connection runs
    /// from now on, in place of its step limit.
    #[cfg(test)]
    pub(crate) fn between_steps(&mut self, mut step: impl FnMut() + Send + 'static) {
        self.connection
            .progress_handler(
                1,
                Some(move || {
                    step();
                    false
                }),
            )
            .unwrap();
    }

    /// Panic in the next call of one of the host's SQL functions on this
    /// connection.
    pub fn panic_next_function(&self) {
        self.authorization.panic_next_function();
    }

    /// Panic in the next judgment of this connection's authorizer.
    pub fn panic_next_authorization(&self) {
        self.authorization.panic_next();
    }

    /// Panic in the next call of a write transaction's hook on this
    /// connection.
    pub fn panic_in_next_hook(&self) {
        self.hook_panics.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Have the authorizer refuse every COMMIT and ROLLBACK when `refuse` is
    /// true.
    pub fn refuse_transaction_end(&mut self, refuse: bool) {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
        let mut authorize = self.authorization.callback();
        self.connection
            .authorizer(Some(move |context: AuthContext<'_>| {
                if refuse
                    && matches!(
                        context.action,
                        AuthAction::Transaction { operation }
                            if !matches!(operation, TransactionOperation::Begin)
                    )
                {
                    Authorization::Deny
                } else {
                    authorize(context)
                }
            }))
            .unwrap();
    }

    /// End the process with status 86 after each `action` on `table`.
    pub fn crash_after(&self, table: &str, action: &str) {
        self.connection
            .create_scalar_function(
                "test_crash",
                0,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8
                    | rusqlite::functions::FunctionFlags::SQLITE_INNOCUOUS,
                |_| -> rusqlite::Result<i64> { std::process::exit(86) },
            )
            .unwrap();
        self.batch(&format!(
            "CREATE TRIGGER _coven_crash AFTER {action} ON {table} BEGIN SELECT test_crash(); END"
        ))
        .unwrap();
    }
}
