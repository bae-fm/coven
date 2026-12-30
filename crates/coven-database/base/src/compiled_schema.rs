//! The schema an app's build compiled its statements against (§4.2): one
//! value, which an app makes once and gives to every open of its stores.

use crate::sqlite::{check_followed_triggers, StoreSql};
use crate::{DbError, Fill, SyncedTable};
use sqlive::{SchemaFingerprint, UnusableFingerprint};
use std::sync::{Arc, OnceLock};

/// The schema the app's build compiled its statements against, from the
/// fingerprint texts the build wrote (§4.2). Clones are the same value. Each
/// open compares its store's whole schema with it. What coven checks of the
/// schema alone, the app's triggers on coven's tables and its fills (§9.4),
/// the value remembers passing, so an app that gives one value to every open
/// checks each once.
#[derive(Clone, Debug)]
pub struct CompiledSchema(Arc<Compiled>);

#[derive(Debug)]
struct Compiled {
    fingerprint: SchemaFingerprint,
    /// The synced tables under which this schema's triggers passed: which
    /// tables sync, and which triggers they share, decides what a trigger may
    /// write.
    triggers_passed: OnceLock<Vec<SyncedTable>>,
    /// The synced tables and fills under which this schema's fills passed,
    /// which only an open that writes checks.
    fills_passed: OnceLock<(Vec<SyncedTable>, Vec<Fill>)>,
}

impl CompiledSchema {
    /// The schema that `texts` give together: the whole setup's fingerprint,
    /// or the pieces of the parts the store creates.
    ///
    /// # Errors
    ///
    /// Fails when a text is no fingerprint this coven's sqlive writes, or two
    /// give one entry otherwise.
    pub fn new(texts: &[&str]) -> Result<Self, UnusableFingerprint> {
        Ok(Self(Arc::new(Compiled {
            fingerprint: SchemaFingerprint::merged(texts)?,
            triggers_passed: OnceLock::new(),
            fills_passed: OnceLock::new(),
        })))
    }
}

/// Check that the store's schema is `compiled`, then that its triggers on
/// coven's tables do only what app SQL may, unless they passed under the
/// same `tables` before: the comparison covers each trigger's SQL and each
/// table and function it names.
pub fn check_compiled_schema(
    compiled: &CompiledSchema,
    sql: &StoreSql,
    tables: &[SyncedTable],
) -> Result<(), DbError> {
    let CompiledSchema(compiled) = compiled;
    sql.check_compiled_schema(&compiled.fingerprint)?;
    if compiled.triggers_passed.get().is_some_and(|passed| passed == tables) {
        return Ok(());
    }
    check_followed_triggers(sql)?;
    compiled.triggers_passed.get_or_init(|| tables.to_vec());
    Ok(())
}

/// Run `check`, the check of the app's `fills` against the schema, unless they
/// passed under the same `tables` and `fills` before. The caller has compared
/// the store's schema with `compiled`, so the check's answer depends on
/// nothing of the store's.
pub fn check_compiled_fills(
    compiled: &CompiledSchema,
    tables: &[SyncedTable],
    fills: &[Fill],
    check: impl FnOnce() -> Result<(), DbError>,
) -> Result<(), DbError> {
    let CompiledSchema(compiled) = compiled;
    let passed = compiled.fills_passed.get();
    if passed.is_some_and(|(passed_tables, passed_fills)| {
        passed_tables == tables && passed_fills == fills
    }) {
        return Ok(());
    }
    check()?;
    compiled.fills_passed.get_or_init(|| (tables.to_vec(), fills.to_vec()));
    Ok(())
}

#[cfg(test)]
#[path = "compiled_schema_tests.rs"]
mod tests;
