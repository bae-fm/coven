//! Setup with an account signed in with OAuth, and with iCloud: the provider
//! calls each makes before the store is connected (§20.2, §20.3).

use super::*;

impl StorageConnections {
    /// Set up `storage`, an account signed in with OAuth, as the store's location,
    /// reporting each step to `progress`.
    pub async fn setup_oauth(
        self: &Arc<Self>,
        storage: StorageConfig,
        progress: SetupProgress,
    ) -> Result<StorageSetup, StorageSetupError> {
        let call = self.runs.start_setup()?;
        self.call(move |owner| async move {
            let mut progress = ProgressReport::new(progress, owner.clock.clone());
            let waits = SetupWaits::default();
            let provider = storage.provider();
            if !provider.signs_in_with_oauth() {
                return Err(OAuthError::Unavailable(provider).into());
            }
            owner.check_location(&storage).await?;
            let sign_in = owner.sign_in.clone();
            sign_in
                .setup(provider, async move |held| {
                    let (auth, sign_in) = match held {
                        Some((auth, sign_in)) => (auth, Some(sign_in)),
                        None => {
                            let data = owner
                                .codes
                                .connection()
                                .await
                                .map_err(setup_error)?
                                .ok_or(OAuthError::Reauthorize(provider))?;
                            if data.location.provider() != provider {
                                return Err(OAuthError::Reauthorize(provider).into());
                            }
                            let auth = owner.codes.provider_auth(data.credentials).await;
                            (auth.map_err(setup_error)?, None)
                        }
                    };
                    let journal = owner.begin_setup(call, &auth.credentials()).await?;
                    let setup = owner.run_setup(journal, async |journal| {
                        owner
                            .check_new_location(
                                journal,
                                &storage,
                                auth.clone(),
                                &waits,
                                &mut progress,
                            )
                            .await?;
                        let (connector, cooldown) = (owner.connector.as_ref(), &owner.waits);
                        let (location, signed_in) = (&storage, &auth);
                        let reading = waits.resend(owner.clock.as_ref(), move || {
                            crate::authentication::label_location(
                                connector,
                                location.clone(),
                                signed_in.clone(),
                                cooldown.clone(),
                            )
                        });
                        let storage = setup_step::single(
                            &mut progress,
                            StorageSetupStep::ReadingAccount,
                            reading,
                        )
                        .await?;
                        owner
                            .setup_connection(journal, storage, auth, sign_in, waits, &mut progress)
                            .await
                    });
                    setup.await
                })
                .await
        })
        .await
    }

    /// Set up CloudKit's `container` as the store's location, reporting each step
    /// to `progress`.
    pub async fn setup_cloudkit(
        self: &Arc<Self>,
        container: &str,
        progress: SetupProgress,
    ) -> Result<StorageSetup, StorageSetupError> {
        let container = container.to_owned();
        let call = self.runs.start_setup()?;
        self.call(move |owner| async move {
            let mut progress = ProgressReport::new(progress, owner.clock.clone());
            let waits = SetupWaits::default();
            let recorded = owner.codes.location().await.map_err(setup_error)?;
            if recorded.as_ref().is_some_and(|recorded| {
                !matches!(recorded, StorageConfig::CloudKit { container: kept, .. } if *kept == container)
            }) {
                return Err(StorageSetupError::LocationChangeUnsupported);
            }
            let journal = owner.begin_setup(call, &StorageCredentials::CloudKit).await?;
            owner
                .run_setup(journal, async |journal| {
                    let storage = match recorded {
                        Some(storage) => storage,
                        None => {
                            // Preparing reads the account and saves the zone,
                            // as it does for a zone that already exists: a
                            // refusal can be sent again.
                            let (connector, container, store) =
                                (owner.connector.as_ref(), container.as_str(), owner.store());
                            let preparing = waits.resend(owner.clock.as_ref(), move || {
                                connector.prepare_cloudkit(container, store)
                            });
                            setup_step::single(
                                &mut progress,
                                StorageSetupStep::PreparingZone,
                                preparing,
                            )
                            .await?
                        }
                    };
                    owner
                        .setup_connection(
                            journal,
                            storage,
                            ProviderAuth::CloudKit,
                            None,
                            waits,
                            &mut progress,
                        )
                        .await
                })
                .await
        })
        .await
    }
}

#[cfg(test)]
#[path = "storage_setup_oauth_tests.rs"]
mod tests;
