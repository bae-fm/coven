//! The session's sign-in: whose provider it serves, how long it is kept, and
//! what a dropped sign-in leaves (§20.2, E10).

use super::*;
use coven_foundation::clock::SystemClock;
use coven_storage::test_utils::SignIn;
use coven_storage::DropboxAccess;

/// A sign-in part with the app's clients and presenter, keeping none yet.
fn signing_in(fake: &SignIn) -> StorageSignIn {
    let exchange = OAuthExchange::new(fake.clients(), Arc::new(SystemClock));
    let flow = OAuthFlow::new(exchange.clone(), fake.presenter.clone());
    StorageSignIn::new(Some(flow), Some(exchange), None)
}

fn dropbox() -> OAuthAccess {
    OAuthAccess::Dropbox(DropboxAccess::FullDropbox)
}

/// The access token of `auth`.
fn token(auth: &ProviderAuth) -> &str {
    let ProviderAuth::OAuth { tokens, .. } = auth else {
        panic!("an OAuth sign-in");
    };
    tokens.access_token.as_str()
}

/// The token of the sign-in kept for Dropbox.
async fn kept(sign_in: &StorageSignIn) -> String {
    token(&sign_in.held_auth(CloudProvider::Dropbox).await.unwrap()).to_owned()
}

fn needs_sign_in<T>(result: Result<T, StorageSetupError>, provider: CloudProvider) {
    assert!(
        matches!(
            result,
            Err(StorageSetupError::OAuth(OAuthError::Reauthorize(needed))) if needed == provider
        ),
        "a sign-in with {provider:?} is needed"
    );
}

/// Dropping `authenticate` while the provider's page is presented, or while
/// its token reply is awaited, ends sign-in at once: the earlier sign-in is
/// still the one setup is given (§20.2).
#[tokio::test]
async fn dropping_sign_in_while_presenting_or_exchanging_cancels_it_and_keeps_the_prior_sign_in() {
    let fake = SignIn::new().await;
    let sign_in = signing_in(&fake);
    sign_in.authenticate(dropbox()).await.unwrap();
    assert_eq!(fake.request_count(), 1);

    let (reached, presenting) = tokio::sync::oneshot::channel();
    *fake.presenter.held.lock().await = Some(reached);
    let mut replacing = Box::pin(sign_in.authenticate(dropbox()));
    tokio::select! {
        biased;
        _ = &mut replacing => panic!("sign-in finished while its page was held"),
        reached = presenting => reached.unwrap(),
    }
    drop(replacing);
    assert_eq!(fake.request_count(), 1, "no token was asked for while presenting");

    let (reached, exchanging) = tokio::sync::oneshot::channel();
    *fake.server.held.lock().await = Some(reached);
    let mut replacing = Box::pin(sign_in.authenticate(dropbox()));
    tokio::select! {
        biased;
        _ = &mut replacing => panic!("sign-in finished while its token reply was held"),
        reached = exchanging => reached.unwrap(),
    }
    drop(replacing);
    assert_eq!(fake.request_count(), 2, "the held exchange was the second token request");

    let given = sign_in
        .setup(CloudProvider::Dropbox, async |held| {
            Ok(token(&held.expect("a sign-in is kept").0).to_owned())
        })
        .await
        .unwrap();
    assert_eq!(given, "access-0");
}

#[tokio::test]
async fn a_sign_in_serves_only_its_own_providers_auth() {
    let fake = SignIn::new().await;
    let sign_in = signing_in(&fake);
    needs_sign_in(sign_in.held_auth(CloudProvider::Dropbox).await, CloudProvider::Dropbox);
    sign_in.authenticate(dropbox()).await.unwrap();
    assert_eq!(kept(&sign_in).await, "access-0");
    needs_sign_in(sign_in.held_auth(CloudProvider::OneDrive).await, CloudProvider::OneDrive);
}

#[tokio::test]
async fn setup_takes_the_kept_sign_in_only_when_its_run_succeeds() {
    let fake = SignIn::new().await;
    let sign_in = signing_in(&fake);
    sign_in.authenticate(dropbox()).await.unwrap();

    let failed: Result<(), _> =
        sign_in.setup(CloudProvider::Dropbox, async |_| Err(StorageSetupError::Cancelled)).await;
    assert!(matches!(failed, Err(StorageSetupError::Cancelled)), "{failed:?}");
    assert_eq!(kept(&sign_in).await, "access-0");
    let other: Result<(), _> = sign_in
        .setup(CloudProvider::OneDrive, async |_| {
            panic!("a Dropbox sign-in serves no OneDrive run")
        })
        .await;
    needs_sign_in(other, CloudProvider::OneDrive);
    assert_eq!(kept(&sign_in).await, "access-0");

    sign_in
        .setup(CloudProvider::Dropbox, async |held| {
            assert_eq!(token(&held.expect("a sign-in is kept").0), "access-0");
            Ok(())
        })
        .await
        .unwrap();
    needs_sign_in(sign_in.held_auth(CloudProvider::Dropbox).await, CloudProvider::Dropbox);
    sign_in
        .setup(CloudProvider::Dropbox, async |held| {
            assert!(held.is_none(), "the run before took the sign-in");
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn close_drops_the_kept_sign_in() {
    let fake = SignIn::new().await;
    let sign_in = signing_in(&fake);
    sign_in.authenticate(dropbox()).await.unwrap();
    sign_in.close().await;
    needs_sign_in(sign_in.held_auth(CloudProvider::Dropbox).await, CloudProvider::Dropbox);
}
