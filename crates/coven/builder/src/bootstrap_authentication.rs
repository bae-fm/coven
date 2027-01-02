//! Where a bootstrap connection's provider sign-in is held and refreshes: the
//! builder's session custody until a restore publishes it, or the device
//! custody a join keeps it in beside its saved code (§13.2, §20.2, E10).

use super::*;
use coven_storage::{OAuthTokens, ProviderAuth};
use coven_sync::{DeviceCredentials, SessionIntroduction, SessionSignIn};

/// The connection to `location` through the sign-in the builder holds for
/// its provider, with that sign-in.
pub(super) fn held_connection(
    builder: &CovenBuilder,
    location: StorageConfig,
) -> Result<(ConnectionCredentials, Arc<SessionSignIn>), BootstrapError> {
    let provider = location.provider();
    if !builder.signs_in() {
        return Err(OAuthError::Unavailable(provider).into());
    }
    let held = builder.authentication.as_ref().ok_or(OAuthError::Reauthorize(provider))?;
    crate::check_provider(held, provider)?;
    let data =
        ConnectionCredentials { location, credentials: StorageCredentials::OAuth(held.tokens()?) };
    data.validate().map_err(SyncError::from)?;
    Ok((data, held.clone()))
}

/// Where a bootstrap connection's sign-in refreshes when the provider rejects
/// its token.
#[derive(Clone)]
pub(super) enum SignInCustody {
    /// An S3 key or the Apple account: nothing refreshes.
    None,
    /// A restore's sign-in, held for this session until the restore records
    /// itself, or publication commits it with the store.
    Session(Arc<SessionSignIn>),
    /// A join's sign-in, kept in the store's device credentials beside its
    /// saved invite code, or a recorded restore's, beside its record. The
    /// store's handle goes on using this custody.
    Device {
        credentials: Arc<DeviceCredentials>,
        /// The call started from the sign-in an earlier call kept, not from
        /// a new one the builder holds.
        kept: bool,
    },
}

impl SignInCustody {
    /// A kept sign-in the provider refused, even after its one refresh, needs
    /// a new sign-in: the call ends with `OAuthError::Reauthorize`, as when
    /// none is kept, and the join stays unfinished (§13.2). A new sign-in the
    /// provider refuses keeps the provider's own failure.
    pub(super) fn refused<T>(
        &self,
        provider: CloudProvider,
        result: Result<T, BootstrapError>,
    ) -> Result<T, BootstrapError> {
        match self {
            Self::Device { kept: true, .. } => kept_sign_in_refused(provider, result),
            _ => result,
        }
    }
}

/// A call that connected through a sign-in an earlier call kept, which the
/// provider refused even after its one refresh, needs a new sign-in: it ends
/// with `OAuthError::Reauthorize`, as when none is kept (§13.2, §19.3).
pub(super) fn kept_sign_in_refused<T>(
    provider: CloudProvider,
    result: Result<T, BootstrapError>,
) -> Result<T, BootstrapError> {
    match result {
        Err(BootstrapError::Sync(SyncError::Storage(error)))
            if error.failure() == StorageFailure::Authentication =>
        {
            Err(OAuthError::Reauthorize(provider).into())
        }
        result => result,
    }
}

/// Why a call that connects through a sign-in has none: the app can sign in
/// and call again, or it configured no sign-in.
pub(super) fn sign_in_missing(builder: &CovenBuilder, provider: CloudProvider) -> OAuthError {
    match builder.signs_in() {
        true => OAuthError::Reauthorize(provider),
        false => OAuthError::Unavailable(provider),
    }
}

/// The sign-in a join on Dropbox or OneDrive connects through, kept in
/// `store`'s device credentials from now until the join ends. A sign-in the
/// builder holds replaces the kept one once it is shown to grant `location`'s
/// access and, for a join, to be the account its invite shared the folder
/// with (`invited`); one that doesn't is refused and leaves the kept one,
/// and another account's fails with `BootstrapError::WrongAccount`. Without
/// one, the join resumes from the kept sign-in; with neither, the call needs
/// a sign-in (§13.2).
pub(super) async fn join_sign_in(
    builder: &mut CovenBuilder,
    store: StoreId,
    location: &StorageConfig,
    invited: Option<&coven_storage::SharedWith>,
) -> Result<(SignInCustody, OAuthTokens), BootstrapError> {
    let provider = location.provider();
    let credentials = crate::builder::device_credentials(
        builder.keychain()?,
        store,
        builder.directories.store_dir(&store),
        builder.oauth_exchange(),
    );
    let kept = builder.authentication.is_none();
    let tokens = if kept {
        if credentials.write(|keychains| keychains.storage_credentials())?.is_none() {
            return Err(sign_in_missing(builder, provider).into());
        }
        credentials.tokens()?
    } else {
        // Only a sign-in that makes credentials for the location is kept.
        let (_, held) = held_connection(builder, location.clone())?;
        let tokens = held.tokens()?;
        if let Some(invited) = invited {
            // One read of the provider's identity API, before anything of
            // this sign-in is kept or used to accept the share.
            let signed_in = builder
                .connector()
                .signed_in_account(
                    ProviderAuth::OAuth { tokens: tokens.clone(), custody: held.clone() },
                    Arc::new(coven_storage::NoCooldown),
                )
                .await
                .map_err(SyncError::from)?;
            if !invited.is(&signed_in) {
                return Err(BootstrapError::WrongAccount {
                    invited: invited.address().to_owned(),
                    signed_in: signed_in.address,
                });
            }
        }
        // Its refreshes commit there from now on, before any connection uses
        // them (§20.2).
        held.publish(&credentials, |keychains, tokens| {
            coven_sync::commit_credentials(
                keychains,
                &StorageCredentials::OAuth(tokens.clone()),
                None,
            )
            .map(drop)
        })?;
        tokens
    };
    Ok((SignInCustody::Device { credentials, kept }, tokens))
}

/// How bootstrap reaches `data`: an S3 key, the Apple account, the store's
/// `storage` folder on this computer, the computer that keeps the store, to
/// which `introduction` names this device and `reach` leads, the storage service
/// that keeps it, which hears the introduction too, or the sign-in in `custody`,
/// with the tokens it holds now.
pub(super) fn provider_auth(
    data: &ConnectionCredentials,
    custody: &SignInCustody,
    objects: KeptObjects,
    introduction: SessionIntroduction,
    reach: Arc<coven_storage::ComputerReach>,
) -> Result<ProviderAuth, BootstrapError> {
    Ok(match (&data.credentials, custody) {
        (StorageCredentials::OAuth(_), SignInCustody::Session(sign_in)) => {
            ProviderAuth::OAuth { tokens: sign_in.tokens()?, custody: sign_in.clone() }
        }
        (StorageCredentials::OAuth(_), SignInCustody::Device { credentials, .. }) => {
            ProviderAuth::OAuth { tokens: credentials.tokens()?, custody: credentials.clone() }
        }
        (StorageCredentials::S3(keys), SignInCustody::None) => ProviderAuth::S3(keys.clone()),
        (StorageCredentials::CloudKit, SignInCustody::None) => ProviderAuth::CloudKit,
        (StorageCredentials::OwnComputer(access), SignInCustody::None) => {
            ProviderAuth::own_computer(access.clone(), objects, Arc::new(introduction), reach)
        }
        (StorageCredentials::StorageService(access), SignInCustody::None) => {
            let introduction = Arc::new(introduction);
            ProviderAuth::StorageService { access: access.clone(), introduction }
        }
        _ => {
            return Err(SyncError::from(
                StorageFailure::InvalidConfiguration
                    .with_source("only an OAuth location connects through a sign-in"),
            )
            .into())
        }
    })
}

/// Connect to the location `data` names as the device of `introduction`,
/// replacing the location with the label its provider gives it (§20.2). A
/// store that this computer keeps is in the folder of `objects`, and another
/// computer that keeps it hears the introduction, over `reach`.
pub(super) async fn connect_storage(
    builder: &mut CovenBuilder,
    objects: KeptObjects,
    data: &mut ConnectionCredentials,
    sign_in: &SignInCustody,
    introduction: SessionIntroduction,
    reach: Arc<coven_storage::ComputerReach>,
    state: &Arc<coven_sync::SequenceState>,
    waits: &Arc<coven_sync::RetryWaits>,
) -> Result<Arc<coven_storage::StorageConnection>, BootstrapError> {
    let device = introduction.device();
    data.location = crate::label_location(
        builder.connector().as_ref(),
        data.location.clone(),
        provider_auth(data, sign_in, objects.clone(), introduction.clone(), reach.clone())?,
        waits.clone(),
    )
    .await
    .map_err(SyncError::from)?;
    Ok(builder
        .connector()
        .connect(
            data.location.clone(),
            provider_auth(data, sign_in, objects, introduction, reach)?,
            device,
            state.clone(),
            waits.clone(),
            builder.transfers.clone(),
        )
        .await
        .map_err(SyncError::from)?)
}
