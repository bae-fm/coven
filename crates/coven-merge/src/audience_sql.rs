//! An audience's text spelling (`audience_text`) at the SQL value boundary.

use crate::Audience;
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, Value, ValueRef};
use rusqlite::ToSql;

impl From<&Audience> for Value {
    fn from(audience: &Audience) -> Self {
        Self::Text(audience.to_string())
    }
}

impl ToSql for Audience {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Owned(self.into()))
    }
}

impl FromSql for Audience {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        value.as_str()?.parse().map_err(|error| FromSqlError::Other(Box::new(error)))
    }
}

#[cfg(test)]
#[path = "audience_sql_tests.rs"]
mod tests;
