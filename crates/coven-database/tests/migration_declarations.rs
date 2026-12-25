//! A migration declared as an addition or as breaking, against the kind SQLite
//! makes of its statements: a mismatch refuses the batch and rolls back every
//! pending step.

use coven_database::test_support::migration_kinds::refuse_mismatch;

coven_foundation::test_cases! {
    tokio::test;
    refuse_mismatch;
    a_renamed_column_in_sql_declared_as_an_addition_rolls_back_an_empty_store(0, false, false);
    a_renamed_column_in_sql_declared_as_an_addition_rolls_back_waiting_writes(0, true, false);
    a_renamed_column_in_code_declared_as_an_addition_rolls_back_an_empty_store(0, false, true);
    a_renamed_column_in_code_declared_as_an_addition_rolls_back_waiting_writes(0, true, true);
    an_update_in_sql_declared_as_an_addition_rolls_back_an_empty_store(1, false, false);
    an_update_in_sql_declared_as_an_addition_rolls_back_waiting_writes(1, true, false);
    an_update_in_code_declared_as_an_addition_rolls_back_an_empty_store(1, false, true);
    an_update_in_code_declared_as_an_addition_rolls_back_waiting_writes(1, true, true);
    a_delete_in_sql_declared_as_an_addition_rolls_back_an_empty_store(2, false, false);
    a_delete_in_sql_declared_as_an_addition_rolls_back_waiting_writes(2, true, false);
    a_delete_in_code_declared_as_an_addition_rolls_back_an_empty_store(2, false, true);
    a_delete_in_code_declared_as_an_addition_rolls_back_waiting_writes(2, true, true);
    an_insert_in_sql_declared_as_an_addition_rolls_back_an_empty_store(3, false, false);
    an_insert_in_sql_declared_as_an_addition_rolls_back_waiting_writes(3, true, false);
    an_insert_in_code_declared_as_an_addition_rolls_back_an_empty_store(3, false, true);
    an_insert_in_code_declared_as_an_addition_rolls_back_waiting_writes(3, true, true);
    an_added_column_in_sql_declared_as_breaking_rolls_back_an_empty_store(4, false, false);
    an_added_column_in_sql_declared_as_breaking_rolls_back_waiting_writes(4, true, false);
    an_added_column_in_code_declared_as_breaking_rolls_back_an_empty_store(4, false, true);
    an_added_column_in_code_declared_as_breaking_rolls_back_waiting_writes(4, true, true);
    a_new_table_with_a_row_in_sql_declared_as_breaking_rolls_back_an_empty_store(5, false, false);
    a_new_table_with_a_row_in_sql_declared_as_breaking_rolls_back_waiting_writes(5, true, false);
    a_new_table_with_a_row_in_code_declared_as_breaking_rolls_back_an_empty_store(5, false, true);
    a_new_table_with_a_row_in_code_declared_as_breaking_rolls_back_waiting_writes(5, true, true);
    a_new_table_with_a_checked_column_in_sql_declared_as_breaking_rolls_back_an_empty_store(
        6,
        false,
        false
    );
    a_new_table_with_a_checked_column_in_sql_declared_as_breaking_rolls_back_waiting_writes(
        6,
        true,
        false
    );
    a_new_table_with_a_checked_column_in_code_declared_as_breaking_rolls_back_an_empty_store(
        6,
        false,
        true
    );
    a_new_table_with_a_checked_column_in_code_declared_as_breaking_rolls_back_waiting_writes(
        6,
        true,
        true
    );
    a_new_table_with_an_index_in_sql_declared_as_breaking_rolls_back_an_empty_store(
        7,
        false,
        false
    );
    a_new_table_with_an_index_in_sql_declared_as_breaking_rolls_back_waiting_writes(7, true, false);
    a_new_table_with_an_index_in_code_declared_as_breaking_rolls_back_an_empty_store(
        7,
        false,
        true
    );
    a_new_table_with_an_index_in_code_declared_as_breaking_rolls_back_waiting_writes(7, true, true);
    a_select_in_sql_declared_as_breaking_rolls_back_an_empty_store(8, false, false);
    a_select_in_sql_declared_as_breaking_rolls_back_waiting_writes(8, true, false);
    a_select_in_code_declared_as_breaking_rolls_back_an_empty_store(8, false, true);
    a_select_in_code_declared_as_breaking_rolls_back_waiting_writes(8, true, true);
}
