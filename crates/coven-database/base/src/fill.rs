//! The app's fills: SQL that makes what some of its triggers keep from the
//! rows that the store has (§9.4).

/// SQL that fills the local tables which some of the app's triggers keep. A
/// load that brings most of the rows those triggers follow runs `sql` once,
/// in place of the triggers for each row (§9.4). Only those triggers write
/// `tables`: the app's writes, bulk writes and before-commit functions don't,
/// since such a load would lose what they wrote, and coven can't check it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fill {
    /// The name that coven's errors give the fill.
    pub name: &'static str,
    /// The triggers of the main schema that keep `tables`.
    pub triggers: &'static [&'static str],
    /// The device-local tables that those triggers keep.
    pub tables: &'static [&'static str],
    /// One or more statements that empty `tables` and fill them from what the
    /// store has, with the rows that the triggers would have left.
    pub sql: &'static str,
}
