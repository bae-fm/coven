//! Exact reads of D10's unsealed location marker at the bucket's root.
use super::*;
use crate::location_claim::{check_marker_size, LOCATION_MARKER, LOCATION_MARKER_SIZE};

impl S3Storage {
    /// Read the fixed root object, without listing or accepting a prefix of
    /// its bytes. Bounded reading also refuses an oversized external marker.
    pub(super) async fn location_marker_bytes(&self) -> Result<Vec<u8>, StorageError> {
        let get = GetObject {
            key: LOCATION_MARKER,
            range: None,
            checksums: self.client.settings().request_checksums,
        };
        let (object, mut body) = self.client.get(&get).await?;
        check_marker_size(object.length)?;
        crate::providers::http_body::bounded(&mut body, LOCATION_MARKER_SIZE + 1).await
    }
}
