//! A provider's sign-in, as an app's builder is configured with it.
use super::*;

/// Configure a builder to sign in with the fake's clients and presenter.
pub trait ConfigureSignIn {
    /// `builder`, signing in through this fake.
    fn configure(&self, builder: CovenBuilder) -> CovenBuilder;
}

impl ConfigureSignIn for SignIn {
    fn configure(&self, builder: CovenBuilder) -> CovenBuilder {
        builder.oauth_clients(self.clients()).oauth_presenter(self.presenter.clone())
    }
}
