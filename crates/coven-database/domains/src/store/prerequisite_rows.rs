//! The rows whose commits can change what a waiting operation needs (§6.7,
//! §21.2; IO `WaitingEvidence`). A commit changing one of a wait's rows
//! is evidence for that wait; no other commit is. The rows are exactly what
//! the waiting work reads, including advancement of the shared prefix.

use coven_database_base::WriteId;
use coven_foundation::id_source::DeviceId;
use coven_merge::Audience;
use sqlive::{RowScope, SqlValue, TableRead};

/// Committed state a waiting operation names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrerequisiteRows {
    /// The applied store prefix.
    Slot,
    /// This installation's active claim and settlement.
    Claim,
    /// An original write's queue and counted prefix.
    Write(WriteId),
    /// An audience's pending reload.
    Reload(Audience),
    /// A provider account's access record.
    ProviderAccess(String),
    /// Another operation's journal row: it advances or finishes.
    Operation(coven_database_base::OperationId),
}

/// A bytes value of a prerequisite row.
pub fn blob(value: impl Into<Vec<u8>>) -> SqlValue {
    SqlValue::Blob(value.into())
}

/// A text value of a prerequisite row.
pub fn text(value: &str) -> SqlValue {
    SqlValue::Text(value.as_bytes().to_vec())
}

/// A device id as a prerequisite row holds it.
pub fn device(device: DeviceId) -> SqlValue {
    blob(device.0.to_be_bytes())
}

/// An integer value of a prerequisite row.
pub fn number(number: u64) -> SqlValue {
    blob(number.to_be_bytes())
}

/// Rows of `table` whose primary key, or another unique key, holds `key`,
/// through every listed column, so an update to any of them counts.
pub fn rows(table: &str, key: &[(&str, SqlValue)], columns: &[&str]) -> TableRead {
    let scope = key
        .iter()
        .map(|(column, value)| RowScope::equal((*column).into(), vec![value.clone()]))
        .fold(RowScope::All, RowScope::and);
    TableRead::new(
        table.into(),
        columns.iter().map(|column| (*column).into()).collect(),
        scope,
        false,
    )
}

/// The columns an upload's prerequisite reads.
pub const UPLOADS: &[&str] = &["record"];
/// The columns a sealing key's prerequisite reads.
pub const UPLOAD_KEYS: &[&str] = &["sealing_keys"];
/// The columns a claim's prerequisite reads.
pub const UPLOAD_CLAIMS: &[&str] = &["claim"];
/// The columns a reload's prerequisite reads. `attempted` is left out: no
/// waiting operation reads it, so a change of it is no evidence (§18.3).
pub const DATA_RELOADS: &[&str] = &["subject", "rebuild", "marker", "failed", "waiting"];
/// The columns a provider access request's prerequisite reads.
pub const PROVIDER_ACCESS: &[&str] = &["intended", "granted", "invitation", "operation", "target"];
/// The columns an operation's prerequisite reads.
pub const OPERATIONS: &[&str] = &["kind", "last_step", "data", "started_by"];

impl PrerequisiteRows {
    /// The tables and columns these rows are read from.
    pub fn reads(&self) -> Vec<TableRead> {
        match self {
            Self::Slot => vec![rows("_coven_sequence", &[], &["applied"])],
            Self::Claim => vec![rows(
                "_coven_claim_journal",
                &[],
                &["through", "operation", "settlement", "singleton"],
            )],
            Self::Write(write) => {
                let at = [("device", device(write.device)), ("number", number(write.number))];
                vec![
                    rows("_coven_sequence", &[], &["applied"]),
                    rows("_coven_uploads", &at, UPLOADS),
                    rows("_coven_upload_keys", &at, UPLOAD_KEYS),
                    rows("_coven_upload_claims", &at, UPLOAD_CLAIMS),
                ]
            }
            Self::Reload(audience) => vec![rows(
                "_coven_data_reloads",
                &[("audience", text(&audience.to_string()))],
                DATA_RELOADS,
            )],
            Self::ProviderAccess(account) => {
                vec![rows("_coven_provider_access", &[("account", text(account))], PROVIDER_ACCESS)]
            }
            Self::Operation(id) => {
                vec![rows("_coven_operations", &[("id", SqlValue::Integer(id.0))], OPERATIONS)]
            }
        }
    }
}

#[cfg(test)]
#[path = "prerequisite_rows_tests.rs"]
mod tests;
