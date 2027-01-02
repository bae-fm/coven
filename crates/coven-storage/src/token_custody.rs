//! Where a connection's OAuth sign-in is held, and its one refresh after the
//! provider rejects a token (§20.2, E10). No device clock decides expiry.

use crate::{OAuthTokens, OwnComputerAccess, S3Credentials, StorageCredentials, StorageError};
use coven_crypto::{AccessKeys, ComputerKeys};
use coven_kept_objects::KeptObjects;
use std::sync::Arc;

/// The custody of a connection's sign-in: coven's session custody before
/// setup or bootstrap publishes the store, device custody afterwards (§20.2).
#[async_trait::async_trait]
pub trait TokenCustody: Send + Sync {
    /// Replace tokens the provider rejected with HTTP 401. When the held
    /// sign-in no longer is `rejected` (another connection refreshed it, or a
    /// new sign-in was committed), return the held one; otherwise refresh once
    /// and commit the replacement here before returning it. A failed refresh
    /// or commit returns its error and installs nothing.
    async fn replace(&self, rejected: &OAuthTokens) -> Result<OAuthTokens, StorageError>;
}

/// What a connection authenticates with (§20.2).
#[derive(Clone)]
pub enum ProviderAuth {
    /// This member's S3 key.
    S3(S3Credentials),
    /// A provider sign-in, refreshed in its custody when the provider rejects it.
    OAuth {
        /// The tokens the connection starts with.
        tokens: OAuthTokens,
        /// Where a rejected token's replacement is committed.
        custody: Arc<dyn TokenCustody>,
    },
    /// The device's Apple account.
    CloudKit,
    /// The store that this computer keeps.
    OwnComputer {
        /// The pair whose public half is the store's location.
        keys: ComputerKeys,
        /// The objects of the store's storage folder.
        objects: KeptObjects,
    },
    /// A store that another computer keeps.
    AnotherComputer {
        /// This device's access pair.
        access: AccessKeys,
        /// What this device tells that computer, and where it keeps what the
        /// computer answers.
        introduction: Arc<dyn crate::Introduction>,
        /// How this device reaches that computer.
        reach: Arc<crate::ComputerReach>,
    },
    /// A store that a storage service keeps.
    StorageService {
        /// This device's access pair.
        access: AccessKeys,
        /// What this device tells the service, and where it keeps a stop that
        /// the service answers.
        introduction: Arc<dyn crate::Introduction>,
    },
}

impl ProviderAuth {
    /// Committed credentials, with the custody that refreshes an OAuth
    /// sign-in, the `objects` of the store's storage folder, which a store that
    /// this computer keeps has, and this device's `introduction` to another
    /// computer that keeps it, which it reaches through `reach`, or to a storage
    /// service.
    pub fn new(
        credentials: StorageCredentials,
        custody: Arc<dyn TokenCustody>,
        objects: KeptObjects,
        introduction: Arc<dyn crate::Introduction>,
        reach: Arc<crate::ComputerReach>,
    ) -> Self {
        match credentials {
            StorageCredentials::S3(keys) => Self::S3(keys),
            StorageCredentials::OAuth(tokens) => Self::OAuth { tokens, custody },
            StorageCredentials::CloudKit => Self::CloudKit,
            StorageCredentials::OwnComputer(access) => {
                Self::own_computer(access, objects, introduction, reach)
            }
            StorageCredentials::StorageService(access) => {
                Self::StorageService { access, introduction }
            }
        }
    }

    /// What this device has for a store that a computer keeps: with the
    /// computer's pair, `objects` is the store's folder on this computer, and
    /// with an access pair, `introduction` tells the computer who connects, and
    /// `reach` leads there.
    pub fn own_computer(
        access: OwnComputerAccess,
        objects: KeptObjects,
        introduction: Arc<dyn crate::Introduction>,
        reach: Arc<crate::ComputerReach>,
    ) -> Self {
        match access {
            OwnComputerAccess::Keeping(keys) => Self::OwnComputer { keys, objects },
            OwnComputerAccess::Elsewhere(access) => {
                Self::AnotherComputer { access, introduction, reach }
            }
        }
    }

    /// The credentials this connection starts with.
    pub fn credentials(&self) -> StorageCredentials {
        match self {
            Self::S3(keys) => StorageCredentials::S3(keys.clone()),
            Self::OAuth { tokens, .. } => StorageCredentials::OAuth(tokens.clone()),
            Self::CloudKit => StorageCredentials::CloudKit,
            Self::OwnComputer { keys, .. } => {
                StorageCredentials::OwnComputer(OwnComputerAccess::Keeping(keys.clone()))
            }
            Self::AnotherComputer { access, .. } => {
                StorageCredentials::OwnComputer(OwnComputerAccess::Elsewhere(access.clone()))
            }
            Self::StorageService { access, .. } => {
                StorageCredentials::StorageService(access.clone())
            }
        }
    }
}

/// The tokens one connection sends, and its single path to a replacement.
/// Requests rejected concurrently with the same token share one replacement.
pub(crate) struct HeldTokens {
    current: tokio::sync::RwLock<OAuthTokens>,
    custody: Arc<dyn TokenCustody>,
    replacing: tokio::sync::Mutex<()>,
    /// How many times an install or rejection has found a replacement in
    /// flight and waited for it, for a test.
    #[cfg(test)]
    waits: tokio::sync::watch::Sender<usize>,
}

impl HeldTokens {
    pub(crate) fn new(tokens: OAuthTokens, custody: Arc<dyn TokenCustody>) -> Self {
        Self {
            current: tokio::sync::RwLock::new(tokens),
            custody,
            replacing: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            waits: tokio::sync::watch::channel(0).0,
        }
    }

    /// One replacement at a time: an install or rejection waits for the
    /// one in flight, and a test hears that it waits.
    async fn one_replacement(&self) -> tokio::sync::MutexGuard<'_, ()> {
        #[cfg(test)]
        match self.replacing.try_lock() {
            Ok(one) => return one,
            Err(_) => self.waits.send_modify(|waits| *waits += 1),
        }
        self.replacing.lock().await
    }

    /// Wait until an install or rejection finds a replacement in flight and
    /// waits for it, after this call.
    #[cfg(test)]
    pub(crate) fn waiting_from_now(&self) -> impl std::future::Future<Output = ()> {
        let mut waits = self.waits.subscribe();
        let now = *waits.borrow_and_update();
        async move {
            coven_foundation::clock::within(waits.wait_for(|waits| *waits > now))
                .await
                .expect("a call waits for the replacement")
                .expect("the waits are kept");
        }
    }

    /// Hold the tokens so requests wait for them.
    #[cfg(test)]
    pub(crate) async fn hold(&self) -> tokio::sync::RwLockWriteGuard<'_, OAuthTokens> {
        self.current.write().await
    }

    /// The tokens the next request sends.
    pub(crate) async fn current(&self) -> OAuthTokens {
        self.current.read().await.clone()
    }

    /// Install tokens its owner has already committed to custody. A
    /// replacement in flight finishes first: it was committed earlier, so
    /// these later tokens must not be overwritten by it.
    pub(crate) async fn install(&self, tokens: OAuthTokens) {
        let _one = self.one_replacement().await;
        *self.current.write().await = tokens;
    }

    /// The tokens to retry with after the provider rejected `used`.
    pub(crate) async fn rejected(&self, used: &OAuthTokens) -> Result<OAuthTokens, StorageError> {
        let _one = self.one_replacement().await;
        let current = self.current().await;
        if current.access_token.as_str() != used.access_token.as_str() {
            return Ok(current);
        }
        let replacement = self.custody.replace(used).await?;
        *self.current.write().await = replacement.clone();
        Ok(replacement)
    }
}

#[cfg(test)]
#[path = "token_custody_tests.rs"]
pub(crate) mod tests;
