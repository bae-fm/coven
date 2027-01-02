//! The identity of a download the app asked for (§17.8): what its retry
//! wait, its pending record and its copies name it by.

/// One download's identity on this device, never reused.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct DownloadId(pub i64);

/// A download id bound and read as an SQL integer, as `coven_downloads.id`
/// holds it.
impl sqlive::rusqlite::ToSql for DownloadId {
    fn to_sql(&self) -> sqlive::rusqlite::Result<sqlive::rusqlite::types::ToSqlOutput<'_>> {
        Ok(self.0.into())
    }
}

impl sqlive::rusqlite::types::FromSql for DownloadId {
    fn column_result(
        value: sqlive::rusqlite::types::ValueRef<'_>,
    ) -> sqlive::rusqlite::types::FromSqlResult<Self> {
        i64::column_result(value).map(Self)
    }
}
