use crate::DbError;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;

/// A stored key coven can't decode is damage, however the key is read:
/// as a row's reported key or as the values that select its row.
#[test]
fn an_undecodable_stored_key_is_damaged_database() {
    let key = [0xff];
    assert!(matches!(crate::RowKey::decode(&key), Err(DbError::DamagedDatabase)));
    assert!(matches!(crate::write_rows::key_parameters(&key), Err(DbError::DamagedDatabase)));
}

#[test]
fn ordered_key_component_and_byte_limits_keep_the_exact_boundary() {
    use coven_format::value::Value;
    let components = 65_536;
    let mut values = vec![Value::Integer(0); components];
    assert_eq!(crate::write_rows::equality_key(&values).unwrap(), vec![0x12; components]);
    values.push(Value::Integer(0));
    assert!(matches!(
        crate::write_rows::equality_key(&values),
        Err(DbError::TooLarge { field: "key components", actual: 65_537, maximum: 65_536 })
    ));
    let maximum = 8 * 1024 * 1024;
    // A blob component has one tag and a two-byte terminator. Nonzero
    // payload bytes need no escaping, so this exercises the encoded limit.
    for length in [maximum - 3, maximum - 2] {
        let result = crate::write_rows::equality_key(&[Value::Blob(vec![1; length])]);
        if length == maximum - 3 {
            let key = result.unwrap();
            assert_eq!(key.len(), maximum);
            assert_eq!(key[0], 0x30);
            assert_eq!(&key[maximum - 2..], [0, 0]);
        } else {
            assert!(matches!(result,
                Err(DbError::TooLarge { field: "key bytes", actual, maximum: bound })
                    if actual == maximum as u64 + 1 && bound == maximum as u64));
        }
    }
}

#[test]
fn row_id_order_keeps_table_key_and_audience_precedence() {
    use coven_format::value::Value;
    let circle = |id| Audience::Circle(CircleId(uuid::Uuid::from_u128(id)));
    let ordered = [
        ("a", 2, circle(u128::MAX)),
        ("b", 1, circle(u128::MAX)),
        ("b", 2, Audience::Store),
        ("b", 2, circle(1)),
        ("b", 2, circle(2)),
    ]
    .map(|(table, key, audience)| {
        let key_value = Value::Integer(key);
        let encoded = crate::write_rows::equality_key(std::slice::from_ref(&key_value)).unwrap();
        crate::write_rows::row_id(
            &(table.into(), encoded),
            &crate::write_rows::AppRow {
                values: [("id".into(), key_value)].into(),
                audience,
                parents: Default::default(),
            },
        )
    });
    for pair in ordered.windows(2) {
        assert!(pair[0] < pair[1], "{pair:?}");
    }
}

/// Rows noted at one count of changed rows are served while the count
/// holds, and none after any row changes.
#[test]
fn noted_rows_are_served_only_while_no_row_changes() {
    use coven_format::value::Value;
    let key = ("notes".to_string(), vec![1]);
    let values = Some(crate::write_rows::AppValues::from([("id".to_string(), Value::Integer(1))]));
    let mut read = crate::write_rows::RowsRead::default();
    read.note(5, &key, &values);
    assert_eq!(read.get(5, &key), Some(values.clone()));
    assert_eq!(read.get(6, &key), None, "a row changed since it was read");
    assert_eq!(read.get(5, &key), None, "a count that went back doesn't bring them back");
    read.note(6, &key, &None);
    assert_eq!(read.get(6, &key), Some(None), "a row found missing is noted too");
}
