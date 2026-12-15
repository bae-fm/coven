/// The app's SQL can't add to the operation journal.
#[test]
fn app_statements_cannot_write_the_journal() {
    crate::test_support::refused_as_internal(super::APP_JOURNAL_WRITE);
}
