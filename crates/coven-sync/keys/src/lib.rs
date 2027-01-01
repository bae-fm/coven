//! Circle key rotation, member key replacement, provider access and access
//! keys, a cut-off device's accounts, new storage credentials, restore codes,
//! credential custody and sign-in.

mod keys_facet;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use keys_facet::test_support;

pub use keys_facet::credential_custody::{
    commit_credentials, CredentialKeychains, CredentialRollback,
};
pub use keys_facet::introduction::{with_heard_addresses, SessionIntroduction, StoreIntroduction};
pub use keys_facet::restore_codes::{
    location_code, read_connection, read_location, RestoreCodes, StorageCommit, StorageRollback,
};
pub use keys_facet::sign_in::{DeviceCredentials, SessionSignIn};
pub use keys_facet::vouch_record::StoreVouch;
pub use keys_facet::Keys;
