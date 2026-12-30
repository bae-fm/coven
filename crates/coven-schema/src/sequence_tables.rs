//! The applied sequence prefix and what the sequence settles: this device's own
//! states and its migrations' losses, and the applied slots' records.

macro_rules! coven_sequence_tables {
    ($visit:ident) => {
        coven_own_states_tables!($visit);
        coven_migration_losses_tables!($visit);
        coven_applied_sequence_tables!($visit);
        coven_sequence_application_tables!($visit);
    };
}
