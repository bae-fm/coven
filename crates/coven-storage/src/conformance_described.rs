//! The promises of an object that the computer which keeps the store makes from
//! a person's original. The computer's own connection and a device's connection
//! to the server each keep them.

use super::Conformance;
use crate::*;
use coven_format::chunks::CHUNK_SIZE;
use coven_foundation::files::{KeptStorage, OriginalProblem};
use coven_foundation::id_source::{DeviceId, ObjectId};
use coven_kept_objects::test_utils::{describe, edit_keeping_time, original, sealed};
use std::path::Path;
use uuid::Uuid;

const DEVICE: DeviceId = DeviceId(4242);

fn problem<T>(result: Result<T, StorageError>) -> OriginalProblem {
    match result.err().expect("the original has a problem").failure() {
        StorageFailure::Original(problem) => problem,
        other => panic!("not an original's problem: {other:?}"),
    }
}

impl Conformance {
    /// Check each promise over the store whose folder is `folder`, with the
    /// person's files in `person`.
    pub async fn described_object(&self, folder: &KeptStorage, person: &Path) {
        let (connection, store) = (&self.storage, self.store);
        assert_eq!(connection.config().provider(), CloudProvider::OwnComputer);
        let bytes: Vec<u8> = (0..20 * CHUNK_SIZE + 1).map(|at| (at % 251) as u8).collect();
        let path = ObjectPath::file(store, DEVICE, ObjectId(Uuid::from_u128(1)));
        let track = original(&person.join("track"), &bytes);
        describe(folder, &path, &track, &bytes);
        let expected = sealed(&path, &bytes);

        let status = connection.status(&path).await.unwrap().unwrap();
        assert_eq!(status.size, expected.len() as u64);
        let listed = connection.list(&ObjectPrefix::files(store)).await.unwrap();
        assert_eq!(listed, std::slice::from_ref(&status));
        assert_eq!(connection.read(&path).await.unwrap(), expected);
        let (start, end) = (CHUNK_SIZE as u64 - 3, 2 * CHUNK_SIZE as u64 + 90);
        let range = ByteRange::new(start, end).unwrap();
        assert_eq!(
            connection.read_range(&path, range).await.unwrap(),
            expected[start as usize..end as usize]
        );
        let past = ByteRange::new(status.size, status.size + 1).unwrap();
        let refused = connection.read_range(&path, past).await.unwrap_err();
        assert_eq!(refused.failure(), StorageFailure::InvalidRange);
        let again = connection.create(&path, b"another").await.unwrap_err();
        assert_eq!(again.failure(), StorageFailure::AlreadyExists);

        // Edited with its size and time kept: the chunks before the edit arrive,
        // and then its name.
        let mut edited = bytes.clone();
        edited[18 * CHUNK_SIZE] ^= 1;
        edit_keeping_time(&track, &edited);
        let mut stream = connection.stream_object(&path, None).await.unwrap();
        let (mut arrived, mut step) = (Vec::new(), vec![0; CHUNK_SIZE]);
        let ended = loop {
            match stream.read(&mut step).await {
                Ok(0) => panic!("the whole of an edited original arrived"),
                Ok(count) => arrived.extend_from_slice(&step[..count]),
                Err(error) => break error,
            }
        };
        drop(stream);
        assert_eq!(problem(Err::<(), _>(ended)), OriginalProblem::Changed);
        assert_eq!(arrived, expected[..11 + 18 * (CHUNK_SIZE + 16)]);
        edit_keeping_time(&track, &bytes);

        // Gone, and back again. The object is listed all the while.
        let aside = person.join("aside");
        std::fs::rename(&track.path, &aside).unwrap();
        assert_eq!(problem(connection.status(&path).await), OriginalProblem::Missing);
        assert_eq!(problem(connection.read(&path).await), OriginalProblem::Missing);
        assert_eq!(
            connection.list(&ObjectPrefix::files(store)).await.unwrap(),
            std::slice::from_ref(&status)
        );
        std::fs::rename(&aside, &track.path).unwrap();
        assert_eq!(connection.read(&path).await.unwrap(), expected);

        connection.delete(&path).await.unwrap();
        assert_eq!(connection.status(&path).await.unwrap(), None);
        assert_eq!(std::fs::read(&track.path).unwrap(), bytes);
    }
}
