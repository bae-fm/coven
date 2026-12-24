//! The follower of the account the store's provider signs in to outside coven:
//! while sync is started, a change of it makes a new connection (§6.7).

use super::*;
use coven_foundation::locks::lock_unpoisoned;
use coven_storage::providers::AccountWatch;
use std::sync::Weak;
use tokio::sync::oneshot;

/// The task that follows the account.
pub(super) struct AccountFollower {
    /// Dropping this tells the task to end.
    end: oneshot::Sender<()>,
    task: crate::task::OwnedTask,
}

impl StorageConnections {
    /// Follow the account of `location`, if its provider has one outside
    /// coven and nothing follows it yet.
    pub(super) fn follow_account(self: &Arc<Self>, location: &StorageConfig) {
        let mut follower = lock_unpoisoned(&self.account);
        if follower.as_ref().is_some_and(|follower| !follower.task.is_finished()) {
            return;
        }
        let Some(account) = self.connector.watch_account(location, self.database.bugs()) else {
            return;
        };
        let (end, ended) = oneshot::channel();
        let attempts = self.attempts.clone();
        let task = crate::task::spawn_owned(
            "follow the storage account",
            self.database.bugs().clone(),
            follow(Arc::downgrade(self), account, ended),
            |bug| async move { attempts.panicked(bug).await },
        );
        *follower = Some(AccountFollower { end, task });
    }

    /// End the follower, once a change it is acting on is made. One waiting
    /// for the call lock gives up its wait, so a caller holding that lock can
    /// end it.
    pub(super) async fn stop_following(&self) {
        let follower = lock_unpoisoned(&self.account).take();
        if let Some(AccountFollower { end, task }) = follower {
            drop(end);
            task.ended().await;
        }
    }

    /// The account changed, so what a connection reaches and whether storage
    /// accepts its sign-in may differ: a new connection replaces it, while
    /// sync is started. The caller holds the call lock.
    async fn account_changed(self: &Arc<Self>) {
        if !self.waits.started() {
            return;
        }
        if let Err(error) = self.connect_again().await {
            let error = crate::task::reported(self.database.bugs().as_ref(), error);
            #[expect(
                clippy::let_underscore_must_use,
                reason = "nobody waits for the change; a failed write has failed the handle, which reports it"
            )]
            let _ = self.show(LastPass::failed(error)).await;
        }
    }

    /// Leave a made connection released, keeping the retries that wait for the
    /// one that follows, and begin an attempt, unless one that has made no
    /// connection yet runs: that one builds a new client. Backoffs and
    /// cooldowns stay as they are.
    async fn connect_again(self: &Arc<Self>) -> Result<(), SyncError> {
        let mut live = self.live.lock().await;
        let connected = !matches!(&*live, ConnectionState::Released);
        let released = if connected { self.disconnect(&mut live).await } else { Ok(()) };
        drop(live);
        self.waits.connection_changed();
        if !connected && self.attempts.under_way().await {
            return released;
        }
        let begun = self.attempts.begin(self.clone()).await;
        released.and(begun)
    }
}

/// Make a new connection at each change of `account`, one call at a time,
/// until told to end.
async fn follow(
    connections: Weak<StorageConnections>,
    mut account: AccountWatch,
    mut ended: oneshot::Receiver<()>,
) {
    loop {
        tokio::select! {
            biased;
            _ = &mut ended => return,
            () = account.changed() => {}
        }
        // Connections dropped without closing dropped `ended`'s sender with
        // them, and leave nothing to connect.
        let Some(connections) = connections.upgrade() else {
            return;
        };
        let _call = tokio::select! {
            biased;
            _ = &mut ended => return,
            call = connections.lock_calls() => call,
        };
        connections.account_changed().await;
    }
}
