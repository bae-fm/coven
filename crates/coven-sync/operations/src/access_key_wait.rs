//! Whether a journaled S3 key was ever taken by this connection (§14.3).
use crate::sequence_operations::Request;
use crate::Operations;
use coven_crypto::MemberIdentity;
use coven_format::{admin::StoreChange, MemberAccess};

impl Operations {
    /// Whether `request` records an S3 key as this member's own that this
    /// connection doesn't sign with: an install that never happened, so the
    /// entry ends without claiming (§14.3).
    pub(crate) async fn awaits_access_key(
        &self,
        member: &MemberIdentity,
        request: &Request,
    ) -> bool {
        let Request::Change(StoreChange::SetAccess {
            member: recorded,
            access: MemberAccess::S3AccessKey { access_key_id },
        }) = request
        else {
            return false;
        };
        *recorded == member.member()
            && self.history.storage.config().provider() == coven_storage::CloudProvider::S3
            && self.history.storage.s3_access_key_id().await.as_deref()
                != Some(access_key_id.as_str())
    }
}
