//! An object's bytes, read as S3 sends them.

use super::*;

impl S3Storage {
    pub(super) async fn get(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<ObjectStream<'static>, StorageError> {
        let settings = self.client.settings();
        let get = GetObject { key: path.as_str(), range, checksums: settings.request_checksums };
        let (object, body) = self.client.get(&get).await?;
        let length = object.length;
        let complete_size = match range {
            Some(range) => crate::providers::http::validate_content_range(
                object
                    .content_range
                    .as_deref()
                    .ok_or(StorageFailure::Protocol.with_source("S3 omitted Content-Range"))?,
                range,
            )?,
            None => length,
        };
        if length != range.map_or(complete_size, ByteRange::byte_count) {
            return Err(
                StorageFailure::Protocol.with_source("S3 content length disagrees with its range")
            );
        }
        let metadata = metadata::observation(&settings, path, object, complete_size)?;
        ObjectStream::new(metadata, range, body)
    }
}

#[cfg(test)]
#[path = "s3_read_tests.rs"]
mod tests;
