//! What every connection to a store's database registers before any SQL runs
//! on it: coven's functions, the app's, and coven's views (§4).

use crate::sql::coven_functions::Views;
use coven_database_base::app_policy::CovenPolicy;
use std::sync::Arc;

/// What every connection to a store's database registers before any SQL
/// runs on it: coven's functions, with that connection's `policy`; the
/// app's `functions`; and coven's `views`, when the database has them.
pub fn setup<'a>(
    functions: &'a crate::SqlFunctions,
    views: Option<&'a Views<'a>>,
) -> impl Fn(
    &sqlive::Setup<'_, coven_database_base::app_policy::CovenPolicy>,
    &CovenPolicy,
) -> sqlive::rusqlite::Result<()>
       + 'a {
    move |setup, policy| {
        crate::sql::coven_functions::register(setup, policy)?;
        functions.register(setup)?;
        match views {
            Some(views) => views(setup),
            None => Ok(()),
        }
    }
}

/// Coven's views, registered by a setup that outlives the open call that made
/// it.
pub type OwnedViews =
    dyn Fn(&sqlive::Setup<'_, CovenPolicy>) -> sqlive::rusqlite::Result<()> + Send + Sync;

/// [`setup`] for the connections a database opens after its open returns: it
/// owns the app's `functions` and the `views`.
pub fn owned_setup(
    functions: crate::SqlFunctions,
    views: Option<Arc<OwnedViews>>,
) -> sqlive::SetupFn<CovenPolicy> {
    Arc::new(move |connection_setup, policy| {
        let views = views.as_deref().map(|views| views as &Views<'_>);
        setup(&functions, views)(connection_setup, policy)
    })
}

/// Coven's views, registered with the device id, the process's facts and the
/// sync computations the code that opens the store passes
/// (`coven_functions::register_views`), for a setup that outlives the open
/// call that made it.
pub fn owned_views(
    device: coven_foundation::id_source::DeviceId,
    facts: crate::sql::memory_facts::ProcessFacts,
    sync_functions: Option<crate::SyncFunctions>,
) -> Arc<OwnedViews> {
    Arc::new(move |setup| {
        crate::sql::coven_functions::register_views(setup, device, &facts, sync_functions.as_ref())
    })
}

#[cfg(test)]
#[path = "connection_setup_tests.rs"]
pub(crate) mod tests;
