#![cfg(test)]

//! Concurrent certification uses native publication replies: adapter recovery
//! must not hide two accepted writes. Preparation finishes before release.
use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) enum Race {
    Put,
    Multipart,
    Mixed,
    Replace,
}

pub(super) enum Write {
    Put {
        header: &'static str,
        value: String,
    },
    Complete(UploadSession),
    /// A staged or assembled temporary, published by the profile's copy.
    Copy {
        temporary: String,
        condition: S3CopyCondition,
    },
}

pub(super) use crate::providers::tests::sequence_live::{judge, Reply};

pub(super) async fn prepare(
    s: &StorageConnection<S3Storage>,
    target: &ObjectPath,
    bytes: &[u8],
) -> Result<Write, StorageError> {
    let mut session = s.begin_upload(target, bytes.len() as u64).await?;
    s.upload_part(&mut session, bytes).await?;
    if let Some(condition) = s.provider().client.settings().copy_publication.multipart() {
        // The profile's publication request is the copy, not temporary assembly.
        s.provider().complete(&session, false, None).await?;
        Ok(Write::Copy { temporary: s.provider().session_key(&session)?, condition })
    } else {
        Ok(Write::Complete(session))
    }
}

/// A single-request create as the profile publishes it: a conditional PUT,
/// or on a profile publishing every object by copy, a staged temporary whose
/// copy is the publication request.
pub(super) async fn single(
    s: &S3Storage,
    target: &ObjectPath,
    bytes: &[u8],
) -> Result<Write, StorageError> {
    let Some(condition) = s.client.settings().copy_publication.single_request() else {
        let (header, value) = s.client.settings().single_put.header();
        return Ok(Write::Put { header, value: value.to_owned() });
    };
    let token = SecretText::new(s.ids.new_id().to_string());
    let temporary = s.create_temporary_key(target, bytes, crate::test_utils::DEVICE)?;
    let put = PutObject {
        key: &temporary,
        bytes,
        markers: Markers { upload: Some(token.as_str()), revision: None },
        condition: None,
        sent: &ByteProgress::unread(),
    };
    s.client.send(&put, None).await?;
    Ok(Write::Copy { temporary, condition })
}

pub(super) async fn fire(
    s: &S3Storage,
    target: &ObjectPath,
    bytes: Vec<u8>,
    write: Write,
) -> Result<(), StorageError> {
    match write {
        Write::Put { header, value } => {
            // Keep the adapter's replacement metadata so the verifying read
            // checks the current object through the real metadata parser too.
            let revision = (target.is_replaceable()
                && s.client.settings().revision == S3Revision::ETag)
                .then(|| s.ids.new_id().to_string());
            let put = PutObject {
                key: target.as_str(),
                bytes: &bytes,
                markers: Markers { upload: None, revision: revision.as_deref() },
                condition: Some((header, &value)),
                sent: &ByteProgress::unread(),
            };
            s.client.send(&put, None).await
        }
        Write::Complete(session) => s.complete(&session, true, None).await,
        Write::Copy { temporary, condition } => {
            s.copy(None, &temporary, Destination::Object(target), condition, None).await
        }
    }
}

#[cfg(test)]
#[path = "s3_race_tests.rs"]
mod tests;
