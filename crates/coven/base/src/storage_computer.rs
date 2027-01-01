//! The way to another computer that keeps the store (§6.7, §20.2): which kind
//! of address reaches it now and the relay's limit, which coven's views show,
//! and the app's search for it on the local network, which runs while sync is
//! started.

use super::*;
use coven_crypto::ComputerKey;
use coven_database::RelayFacts;
use coven_storage::ComputerReach;

/// Another computer keeps the store, and this follows the way to it while the
/// store is open.
pub(super) struct AnotherComputer {
    computer: ComputerKey,
    reach: Arc<ComputerReach>,
    waits: Arc<coven_sync::RetryWaits>,
    following: std::sync::Mutex<Option<crate::task::OwnedTask>>,
}

impl AnotherComputer {
    /// Show the way to the computer with the key `computer`, which the store's
    /// connections take through `reach`, then follow it.
    pub(super) fn follow(
        computer: ComputerKey,
        reach: Arc<ComputerReach>,
        waits: Arc<coven_sync::RetryWaits>,
        database: coven_database::StoreDatabase,
    ) -> Self {
        let shown = reach.route();
        database.record_route(shown.name());
        let bugs = database.bugs().clone();
        let (found, followed) = (waits.clone(), reach.clone());
        // A panic goes to the store's bug sink. The route stays as it was last
        // shown, and nothing looks for the computer, until the store reopens.
        let following = crate::task::spawn_owned(
            "follow the way to the computer that keeps the store",
            bugs,
            async move {
                tokio::join!(
                    show_route(&followed, shown, &database),
                    show_limit(&followed, &database),
                    look_while_syncing(&followed, computer, &found),
                );
            },
            |_| async {},
        );
        Self { computer, reach, waits, following: std::sync::Mutex::new(Some(following)) }
    }

    /// Run `load`, the first load of a store that a join published, as the part
    /// of the join that it is: the app looks for the computer meanwhile, though
    /// sync isn't started, and the load waits for what it finds (§20.2).
    pub(super) async fn during_join<T>(&self, load: impl std::future::Future<Output = T>) -> T {
        self.reach.during_call(self.computer, || self.waits.report_found(), load).await
    }

    /// The person needs the computer now (§6.7).
    pub(super) fn needed(&self) {
        self.waits.report_needed();
    }

    /// Follow the way no more: the app's search has been let go once this
    /// returns.
    pub(super) async fn close(&self) {
        let following = lock_unpoisoned(&self.following).take();
        if let Some(following) = following {
            following.abort();
            following.ended().await;
        }
    }
}

/// An app can drop the store without closing it: the work ends then too, and
/// the app's search with it.
impl Drop for AnotherComputer {
    fn drop(&mut self) {
        if let Some(following) = &*lock_unpoisoned(&self.following) {
            following.abort();
        }
    }
}

/// Show each kind of address that reaches the computer, after `shown`.
async fn show_route(
    reach: &ComputerReach,
    mut shown: coven_storage::ComputerRoute,
    database: &coven_database::StoreDatabase,
) {
    let mut way = reach.follow();
    loop {
        let route = reach.route();
        if route != shown {
            shown = route;
            database.record_route(route.name());
        }
        way.changed().await;
    }
}

/// Show the limit of the relay's that holds this device back, as it changes.
async fn show_limit(reach: &ComputerReach, database: &coven_database::StoreDatabase) {
    let show = |held: Option<coven_storage::RelayHeld>| {
        database.record_relay(held.map_or(RelayFacts::Silent, |held| {
            RelayFacts::Limit(held.limit.name(), held.until.map(millis))
        }));
    };
    match reach.show_relay_limits(show).await {}
}

/// A time of the relay's as the status row holds it.
pub(super) fn millis(time: std::time::SystemTime) -> i64 {
    let since = time.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since.as_millis()).expect("the relay's times end with the year 9999")
}

/// Have the app look for the computer while sync is started. Each address it
/// finds ends the waits for the computer.
async fn look_while_syncing(
    reach: &ComputerReach,
    computer: ComputerKey,
    waits: &coven_sync::RetryWaits,
) {
    let mut syncing = waits.syncing();
    loop {
        let changed = async {
            if syncing.changed().await.is_err() {
                // The schedule goes only with the store.
                std::future::pending::<()>().await;
            }
        };
        if waits.started() {
            tokio::select! {
                biased;
                () = changed => {}
                never = reach.look(computer, || waits.report_found()) => match never {},
            }
        } else {
            changed.await;
        }
    }
}

#[cfg(test)]
#[path = "storage_computer_tests.rs"]
mod tests;
