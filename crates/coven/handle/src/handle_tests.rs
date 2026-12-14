use coven_database::{types, RowKey};

#[test]
fn row_keys_preserve_column_order_and_sql_storage_classes() {
    use types::Value;
    assert_eq!(RowKey::from("track").values(), &[Value::Text("track".into())]);
    assert_eq!(
        RowKey::from(("album".to_owned(), 7_i64)).values(),
        &[Value::Text("album".into()), Value::Integer(7)]
    );
    let values = vec![
        Value::Blob(vec![0, 255]),
        Value::Integer(i64::MIN),
        Value::Real(1.5),
        Value::Text("track\0title".into()),
        Value::Null,
    ];
    assert_eq!(RowKey::from(values.clone()).values(), values.as_slice());
    assert!(RowKey::from(Vec::<Value>::new()).values().is_empty());
}
