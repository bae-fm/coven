//! A migration declared as an addition or as breaking, against the kind SQLite
//! makes of its statements: a mismatch refuses the batch and rolls back every
//! pending step.

use coven_database::test_support::migration_kinds::compare_statement;

/// One test for each statement, so a slow platform runs nine short tests
/// side by side, not one long one.
macro_rules! mismatch_tests {
    ($($name:ident = $statement:expr),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $name() {
                compare_statement(None, $statement).await;
            }
        )*
    };
}

mismatch_tests! {
    a_renamed_column_declared_as_an_addition_rolls_back_every_pending_step = 0,
    an_update_declared_as_an_addition_rolls_back_every_pending_step = 1,
    a_delete_declared_as_an_addition_rolls_back_every_pending_step = 2,
    an_insert_declared_as_an_addition_rolls_back_every_pending_step = 3,
    an_added_column_declared_as_breaking_rolls_back_every_pending_step = 4,
    a_new_table_with_a_row_declared_as_breaking_rolls_back_every_pending_step = 5,
    a_new_table_with_a_checked_column_declared_as_breaking_rolls_back_every_pending_step = 6,
    a_new_table_with_an_index_declared_as_breaking_rolls_back_every_pending_step = 7,
    a_select_declared_as_breaking_rolls_back_every_pending_step = 8,
}
