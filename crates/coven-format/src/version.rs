//! Supported object formats, independent of the format selected for new objects.

use crate::Error;

/// The format of an object or a persisted upload attempt (Appendix C.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatVersion {
    /// format.md's first format.
    V1,
}

impl FormatVersion {
    /// The format selected for a new object. Retries use their recorded value.
    pub const CURRENT: Self = Self::V1;

    /// The version number written after the object's kind.
    pub const fn number(self) -> u16 {
        match self {
            Self::V1 => 1,
        }
    }

    /// The three clear bytes that start every stored object: `kind | version`.
    pub(crate) const fn prefix(self, kind: u8) -> [u8; 3] {
        let [high, low] = self.number().to_be_bytes();
        [kind, high, low]
    }

    /// Read the format from a clear `kind | version` prefix, before parsing
    /// version-specific fields. The object's decoder checks the kind separately.
    pub fn decode(prefix: &[u8]) -> Result<Self, Error> {
        let bytes = prefix.get(..3).ok_or(Error::Truncated)?;
        match u16::from_be_bytes([bytes[1], bytes[2]]) {
            1 => Ok(Self::V1),
            version => Err(Error::UnsupportedVersion(version)),
        }
    }
}

/// The software version required to decode or apply an input from storage:
/// the app schema its writes use, a synced table that the app must declare, or
/// the object format it is encoded in. Sync, setup and unlock all report it,
/// so it lives with the formats.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RequiredUpdate {
    /// The application's schema.
    AppSchema {
        /// Required application schema version.
        version: u32,
    },
    /// An app that declares a table as synced, which this one doesn't
    /// (§18.3).
    SyncedTable {
        /// The table.
        table: String,
    },
    /// Coven's stored-object format.
    CovenFormat {
        /// Required object format version.
        version: u16,
    },
}

#[cfg(test)]
#[path = "version_tests.rs"]
mod tests;
