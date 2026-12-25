use crate::test_support::refused_as_internal;

// An app migration can't change the merge store's rows, or index or follow
// them with objects of its own.
coven_foundation::test_cases! {
    test;
    refused_as_internal;
    an_app_cannot_update_the_merge_store("UPDATE _coven_rows SET audience = 'store'");
    an_app_cannot_index_the_merge_store("CREATE INDEX bad ON _coven_rows(audience)");
    an_app_cannot_follow_the_merge_store(
        "CREATE TRIGGER bad AFTER INSERT ON _coven_rows BEGIN SELECT 1; END"
    );
}
