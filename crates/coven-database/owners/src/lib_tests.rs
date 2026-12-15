use crate::test_support::TestStore;
use crate::DatabaseBuilder;
use coven_database_base::OpenError;

#[tokio::test]
async fn required_builder_choices_are_typed() {
    let store = TestStore::new();
    for (builder, expected) in [
        (DatabaseBuilder::new(store.directory(), crate::test_utils::BUILD), "synced_tables"),
        (
            DatabaseBuilder::new(store.directory(), crate::test_utils::BUILD).synced_tables(vec![]),
            "migrations",
        ),
    ] {
        assert!(
            matches!(builder.open().await.err().unwrap(), OpenError::MissingConfiguration { field } if field == expected)
        );
    }
}
