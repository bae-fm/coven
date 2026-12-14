use crate::DbError;
use coven_merge::Audience;

#[test]
fn other_local_format_errors_panic_naming_the_invariant() {
    let panic = std::panic::catch_unwind(|| {
        crate::write_encoding::encoded::<()>(Err(coven_format::Error::Invalid {
            field: "old columns",
            rule: coven_format::error::Rule::ColumnOperation,
        }))
    })
    .unwrap_err();
    let message = panic.downcast::<String>().unwrap();
    assert!(message.contains("old columns") && message.contains("ColumnOperation"));
}

#[test]
fn stored_scalar_fields_pin_sqlite_classes_and_primitive_bytes() {
    use sqlive::rusqlite::types::ValueRef;
    for (sql, expected) in [
        (ValueRef::Null, &[0][..]),
        (ValueRef::Integer(-2), &[1, 255, 255, 255, 255, 255, 255, 255, 254]),
        (ValueRef::Integer(i64::MIN), &[1, 128, 0, 0, 0, 0, 0, 0, 0]),
        (ValueRef::Integer(i64::MAX), &[1, 127, 255, 255, 255, 255, 255, 255, 255]),
        (ValueRef::Real(1.5), &[2, 63, 248, 0, 0, 0, 0, 0, 0]),
        (ValueRef::Text("é\0".as_bytes()), &[3, 0, 0, 0, 3, 195, 169, 0]),
        (ValueRef::Text("e\u{301}".as_bytes()), &[3, 0, 0, 0, 3, 101, 204, 129]),
        (ValueRef::Text(b""), &[3, 0, 0, 0, 0]),
        (ValueRef::Blob(&[0, 255]), &[4, 0, 0, 0, 2, 0, 255]),
    ] {
        let value = coven_merge::ColumnValue {
            value: crate::write_encoding::value(sql).unwrap(),
            parents: std::collections::BTreeMap::new(),
        };
        // A stored ColumnValue follows its scalar with an empty parent map.
        let bytes = [expected, &[0, 0, 0, 0]].concat();
        assert_eq!(coven_format::merge_fields::encode_column_value(&value).unwrap(), bytes);
        assert_eq!(coven_format::merge_fields::decode_column_value(&bytes).unwrap(), value);
    }
}

/// §19.3: an audience column is read through `Audience`'s SQL form; text no
/// audience is spelled as, or a value of another type, is damage.
#[test]
fn a_stored_audience_that_does_not_decode_is_damaged_database() {
    let db = sqlive::rusqlite::Connection::open_in_memory().unwrap();
    let read = |sql: &str| -> Result<Audience, DbError> {
        Ok(db.query_row(sql, [], |r| crate::write_encoding::audience(r, 0))?)
    };
    assert_eq!(read("SELECT 'store'").unwrap(), Audience::Store);
    for broken in ["SELECT 'Store'", "SELECT 'Gifts'", "SELECT x'00'", "SELECT 1", "SELECT NULL"] {
        assert!(matches!(read(broken), Err(DbError::DamagedDatabase)), "{broken}");
    }
}

/// Slot 0 names no slot: a stored 0 where a slot belongs is damage.
#[test]
fn a_stored_slot_number_of_zero_is_damage() {
    let stored = |number: u64| crate::write_encoding::slot_counter(number.to_be_bytes().to_vec());
    assert_eq!(stored(1).unwrap(), coven_merge::slot(1));
    assert!(matches!(DbError::from(stored(0).unwrap_err()), DbError::DamagedDatabase));
}

/// A slot kept in journaled JSON reads back only as a positive number.
#[test]
fn a_journaled_slot_number_of_zero_is_refused() {
    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct Kept {
        #[serde(with = "crate::slot_json")]
        one: coven_merge::Slot,
        #[serde(with = "crate::slot_json::list")]
        many: Vec<coven_merge::Slot>,
    }
    let kept = Kept { one: coven_merge::slot(3), many: vec![coven_merge::slot(1)] };
    let json = serde_json::to_string(&kept).unwrap();
    assert_eq!(json, r#"{"one":3,"many":[1]}"#);
    assert_eq!(serde_json::from_str::<Kept>(&json).unwrap(), kept);
    assert!(serde_json::from_str::<Kept>(r#"{"one":0,"many":[1]}"#).is_err());
    assert!(serde_json::from_str::<Kept>(r#"{"one":3,"many":[1,0]}"#).is_err());
}
