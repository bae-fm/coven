//! Queue a write for upload: check that its author may write it, keep its
//! authored sources, put its plaintext on the upload queue, record the files
//! it queues, offer its creations and judge it.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::encoded;
use coven_database_base::DbError;
use coven_format::{write::WriteRecord, write_stream::WriteEncoder};
use coven_foundation::id_source::{DeviceId, ObjectId};
use std::collections::BTreeSet;

/// Queue a new write only after authorizing every circle part and every row
/// change. The caller's write transaction holds the writer lock through these
/// checks and commit, so a membership change cannot race the authorization.
/// `replaced` is [`retain_queue`]'s.
pub fn queue(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::write_schema::WriteSchema,
    record: &WriteRecord,
    replaced: BTreeSet<(DeviceId, ObjectId)>,
) -> Result<(), DbError> {
    let mut encoded = Vec::with_capacity(record.parts.len());
    for part in &record.parts {
        if coven_database_base::reload_gate::reloading(database, &part.audience)? {
            return Err(DbError::AudienceReloading(part.audience.clone()));
        }
        coven_database_domains::store::store_state_tables::check_membership(
            database,
            record.header.position.device,
            &part.audience,
        )?;
        // Each record is encoded, and so validated, once for the write: the
        // queued plaintext holds these bytes.
        let frames =
            coven_database_domains::history::write_sources::encode_records(&record.header, part)?;
        for row in part.records() {
            coven_database_domains::history::write_sources::validate(
                database,
                call,
                &record.header,
                row,
            )?;
        }
        encoded.push(frames);
    }
    retain_queue(database, call, schema, record, &encoded, replaced)?;
    for part in &record.parts {
        coven_database_domains::store::ownership::offer_part(database, call, &record.header, part)?;
    }
    if record.parts.is_empty() {
        return Ok(());
    }
    coven_database_domains::judging::author_judgement::judge_own_write(
        database, call, schema, record,
    )
}

/// Retain already committed work even after its author leaves a circle (§15.8).
/// The header is followed by its parts' plaintext frame streams; sync records
/// sealing keys before the first upload attempt. `replaced` holds the stored
/// paths the write moves its file records off, which it protects until it
/// is published (§17.10).
pub fn retain_queue(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::write_schema::WriteSchema,
    record: &WriteRecord,
    frames: &[Vec<Vec<u8>>],
    replaced: BTreeSet<(DeviceId, ObjectId)>,
) -> Result<(), DbError> {
    let form = coven_database_domains::history::write_sources::KeptForm::new(
        schema,
        record.header.schema_version,
    );
    for part in &record.parts {
        for row in part.records() {
            coven_database_domains::history::write_sources::retain_authored(
                database,
                call,
                &form,
                &record.header,
                row,
            )?;
        }
    }
    let encoder = encoded(WriteEncoder::with_records(record, frames))?;
    let bytes = plaintext(database, encoder)?;
    coven_database_domains::sending::upload::queue(
        database,
        record.header.position,
        &bytes,
        record.parts.iter().flat_map(|part| part.dismissals.iter().map(|d| &d.row)),
    )?;
    coven_database_domains::merge::file_protection::queued(database, record, replaced)
}

/// Check the encoder's exact plaintext length against SQLite's connection limit
/// before allocating the queue buffer, reserving room for its sealing keys.
pub fn plaintext(database: &StoreSql, encoder: WriteEncoder<'_>) -> Result<Vec<u8>, DbError> {
    let length = check_value_length(database, "write plaintext", encoder.plaintext_length())?;
    // D9's prefix records one store key and the counted part keys. SQLite's
    // row header and the two eight-byte identity fields need at most 32 bytes.
    let keys_length = coven_format::sealed_write::WriteObjectPrefix::encoded_length(
        encoder.header().parts.len(),
    )? as u64;
    check_value_length(database, "write queue row", length as u64 + keys_length + 32)?;
    let mut bytes = vec![0; length];
    encoded(encoder.encode_plaintext(&mut bytes))?;
    Ok(bytes)
}

/// Refuse a queued value before allocating it, using `sql`'s limit.
pub fn check_value_length(
    sql: &StoreSql,
    field: &'static str,
    length: u64,
) -> Result<usize, DbError> {
    let maximum = sql.length_limit()? as u64;
    if length > maximum {
        return Err(DbError::TooLarge { field, actual: length, maximum });
    }
    Ok(length as usize)
}

#[cfg(test)]
#[path = "queue_write_tests.rs"]
mod tests;
