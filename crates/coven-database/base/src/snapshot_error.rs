//! Snapshot input errors leave the loading transaction unchanged.

/// Snapshots or their gap writes could not be loaded into this database.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// A selected snapshot's plaintext failed while the reload transaction was
    /// reading it: the loader's format, schema and merge checks, or reading
    /// the input itself.
    #[error("reload snapshot {snapshot:?}: {error}")]
    Body {
        /// The supplied snapshot's identity.
        snapshot: coven_format::admin::SnapshotFileId,
        /// The failed read or check.
        #[source]
        error: Box<crate::DbError>,
        /// The digest of its staged records as the failed read left them,
        /// read back once it failed, to tell damage on this device from the
        /// snapshot's own (§19.1); `None` until then.
        staged: Option<StagedDigest>,
    },
    /// Reading the plaintext supplied by sync failed.
    #[error("reading reload input: {0}")]
    Read(#[source] std::io::Error),
    /// A frame or its merge state failed the format's checks.
    #[error(transparent)]
    Format(#[from] coven_format::Error),
    /// The snapshot needs a different application schema.
    #[error("snapshot schema {snapshot} cannot load into database schema {database}")]
    Schema {
        /// Version declared by the snapshot.
        snapshot: u32,
        /// Version prepared on the database connection.
        database: u32,
    },
    /// Authenticating a write that the snapshot carries needs
    /// a key this device has not opened yet (§9.6, D9): loading waits for it.
    #[error("snapshot write evidence needs key {key} of {audience:?}")]
    KeyUnavailable {
        /// The audience whose key seals the evidence.
        audience: coven_merge::Audience,
        /// The key the write named.
        key: coven_foundation::id_source::KeyId,
    },
    /// Individually valid records disagree with one another or the schema.
    #[error("inconsistent snapshot: {0}")]
    Inconsistent(&'static str),
    /// A write that the snapshot carries does not
    /// authenticate: its sealed header does not open with the store key its
    /// prefix names, or its header signature does not verify (D9).
    #[error("snapshot write evidence does not authenticate: {0}")]
    Unauthentic(#[source] coven_crypto::CryptoError),
    /// A write that the snapshot carries names a device that,
    /// at the write's read-through, did not belong to a member of every
    /// audience the write has a part of (D9).
    #[error("snapshot write evidence names an author who could not write it")]
    Unauthorized,
}

/// A snapshot that is invalid for `reason`.
pub fn invalid(reason: &'static str) -> crate::DbError {
    SnapshotError::Inconsistent(reason).into()
}

/// A digest of one staging's records, as staging wrote them or as its tables
/// have them when they are read back. Staging is a function of the snapshot's
/// bytes, so two stagings of the same snapshot write the same records, and
/// their digests differ only where this device's disk changed one (§19.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StagedDigest(pub [u8; 32]);
