use super::*;

fn encode(access: &MemberAccess) -> Result<Vec<u8>, Error> {
    let mut out = Encoder::new();
    access.put(&mut out)?;
    Ok(out.bytes)
}

fn decode(bytes: &[u8]) -> Result<MemberAccess, Error> {
    let mut input = Decoder::new(bytes)?;
    let access = MemberAccess::get(&mut input)?;
    input.finish()?;
    Ok(access)
}

#[test]
fn each_kind_of_access_round_trips() {
    let key = MemberAccess::S3AccessKey { access_key_id: "key".into() };
    let bytes = encode(&key).unwrap();
    assert_eq!(decode(&bytes).unwrap(), key);
    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end]).is_err());
    }
    let account = MemberAccess::ProviderAccount("ana@example.test".into());
    assert_eq!(decode(&encode(&account).unwrap()).unwrap(), account);
    let key = coven_crypto::ComputerKeys::generate().unwrap().public();
    let computer = MemberAccess::KeepingComputer { key };
    let bytes = encode(&computer).unwrap();
    assert_eq!(bytes, [&[2][..], key.as_bytes()].concat());
    assert_eq!(decode(&bytes).unwrap(), computer);
    assert!(decode(&bytes[..32]).is_err());
    let another = coven_crypto::ComputerKeys::generate().unwrap().public();
    assert!(computer.same_kind(&MemberAccess::KeepingComputer { key: another }));
    assert!(!computer.same_credential(&MemberAccess::KeepingComputer { key: another }));
    let service = MemberAccess::StorageService;
    assert_eq!(encode(&service).unwrap(), [3]);
    assert_eq!(decode(&[3]).unwrap(), service);
    assert!(service.same_credential(&service) && !service.same_kind(&computer));
}

#[test]
fn a_key_id_is_bounded_and_the_kind_tagged() {
    let access = MemberAccess::S3AccessKey { access_key_id: "a".repeat(1025) };
    assert!(matches!(
        encode(&access),
        Err(Error::Limit { field: "member access", actual: 1025, maximum: 1024 })
    ));
    let mut bytes = encode(&MemberAccess::S3AccessKey { access_key_id: "key".into() }).unwrap();
    bytes[0] = 4;
    assert!(matches!(decode(&bytes), Err(Error::UnknownTag { field: "member access", tag: 4 })));
}

#[test]
fn credentials_compare_by_account_or_key_id() {
    let key = |id: &str| MemberAccess::S3AccessKey { access_key_id: id.into() };
    assert!(key("a").same_credential(&key("a")));
    assert!(!key("a").same_credential(&key("b")));
    assert!(MemberAccess::ProviderAccount(" Ana@Example.test".into())
        .same_credential(&MemberAccess::ProviderAccount("ana@example.test ".into())));
    assert!(!MemberAccess::ProviderAccount("a".into()).same_credential(&key("a")));
}

/// `from_columns` returns the account, the key id, or `None` when both
/// columns are NULL, and returns `BothAccesses` when both are set.
#[test]
fn the_two_access_columns_read_as_one_access() {
    assert_eq!(MemberAccess::from_columns(None, None), Ok(None));
    assert_eq!(
        MemberAccess::from_columns(Some("ana@example.test".into()), None),
        Ok(Some(MemberAccess::ProviderAccount("ana@example.test".into())))
    );
    assert_eq!(
        MemberAccess::from_columns(None, Some("key".into())),
        Ok(Some(MemberAccess::S3AccessKey { access_key_id: "key".into() }))
    );
    assert_eq!(
        MemberAccess::from_columns(Some("ana@example.test".into()), Some("key".into())),
        Err(BothAccesses)
    );
}
