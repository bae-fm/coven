//! The sign-in the app completes for this session (§20.2, E10): setup
//! publishes it, and folder choices and new Dropbox folders are made with it.

use super::*;
use coven_storage::{
    providers::{OAuthExchange, OAuthFlow},
    OAuthTokens, ProviderAuth,
};
use coven_sync::SessionSignIn;

/// The app's OAuth flow and clients, and the sign-in this session keeps.
pub(super) struct StorageSignIn {
    flow: Option<OAuthFlow>,
    /// The app's clients, which refresh a session sign-in.
    clients: Option<OAuthExchange>,
    /// The latest completed sign-in, kept until setup publishes it.
    held: tokio::sync::Mutex<Option<Arc<SessionSignIn>>>,
}

impl StorageSignIn {
    /// Starts with `held`, a sign-in the app completed before the store
    /// opened, if it completed one.
    pub(super) fn new(
        flow: Option<OAuthFlow>,
        clients: Option<OAuthExchange>,
        held: Option<Arc<SessionSignIn>>,
    ) -> Self {
        Self { flow, clients, held: tokio::sync::Mutex::new(held) }
    }

    /// Sign in with `access`'s provider, and keep the sign-in for this session
    /// until setup publishes it. A failure or a dropped call keeps the
    /// earlier one.
    pub(super) async fn authenticate(&self, access: OAuthAccess) -> Result<(), StorageSetupError> {
        let flow = self.flow.as_ref().ok_or(OAuthError::Unavailable(access.provider()))?;
        let tokens = flow.authenticate(access).await?;
        *self.held.lock().await = Some(self.session(tokens));
        Ok(())
    }

    /// A session sign-in of `tokens`, which refreshes through the app's
    /// clients.
    pub(super) fn session(&self, tokens: OAuthTokens) -> Arc<SessionSignIn> {
        SessionSignIn::new(tokens, self.clients.clone())
    }

    /// Run setup's `run` with the sign-in kept for `provider`, or none, and
    /// stop keeping it once `run` succeeds. A kept sign-in serves only its
    /// own provider. No other call changes the sign-in while `run` runs.
    pub(super) async fn setup<T>(
        &self,
        provider: CloudProvider,
        run: impl AsyncFnOnce(
            Option<(ProviderAuth, Arc<SessionSignIn>)>,
        ) -> Result<T, StorageSetupError>,
    ) -> Result<T, StorageSetupError> {
        let mut held = self.held.lock().await;
        let signed_in = match held.as_ref() {
            Some(sign_in) => {
                Some((crate::authentication::held_auth(sign_in, provider)?, sign_in.clone()))
            }
            None => None,
        };
        let done = run(signed_in).await?;
        held.take();
        Ok(done)
    }

    /// How a connection starts with the kept sign-in, which `provider` must
    /// have completed.
    pub(super) async fn held_auth(
        &self,
        provider: CloudProvider,
    ) -> Result<ProviderAuth, StorageSetupError> {
        let held = self.held.lock().await;
        let sign_in = held.as_ref().ok_or(OAuthError::Reauthorize(provider))?;
        crate::authentication::held_auth(sign_in, provider)
    }

    /// Keep `sign_in` in place of the earlier one, as a completed sign-in
    /// does, for a test of a part that takes the sign-in.
    #[cfg(test)]
    pub(super) async fn keep(&self, sign_in: Arc<SessionSignIn>) {
        *self.held.lock().await = Some(sign_in);
    }

    /// Drop the kept sign-in, as the store closes.
    pub(super) async fn close(&self) {
        self.held.lock().await.take();
    }
}

#[cfg(test)]
#[path = "storage_sign_in_tests.rs"]
mod tests;
