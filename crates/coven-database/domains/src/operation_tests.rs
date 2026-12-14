/// The app's SQL can't add to the operation journal.
#[test]
fn app_statements_cannot_write_the_journal() {
    crate::connection_setup::tests::refused_as_internal(super::APP_JOURNAL_WRITE);
}
