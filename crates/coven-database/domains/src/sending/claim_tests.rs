use super::JournalDamage;
use crate::sending::claim_preparation::PreparedClaim;
use crate::test_support::coven_tables;
use crate::ClaimAttempt;
use coven_database_base::DbError;
use coven_foundation::id_source::DeviceId;

/// §19.3: a stored claim whose settlement or work doesn't decode is
/// damage, not a query error.
fn a_damaged_claim_fails_the_read(broken: JournalDamage) {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    let path = coven_format::path::ObjectPath::slot(
        coven_format::test_utils::STORE_ID,
        1.try_into().unwrap(),
    );
    let mut hasher = coven_crypto::ObjectHasher::new();
    hasher.update(b"slot");
    let prepared = PreparedClaim {
        attempt: ClaimAttempt {
            path,
            membership: None,
            bytes: std::io::Cursor::new(b"slot".to_vec()),
        },
        digest: hasher.finish(),
        size: 4,
    };
    super::begin(&sql, DeviceId(1), super::ClaimWork::Writes(0), 1, prepared).unwrap();
    super::damage_journal(&sql, broken);
    let read = super::current(&sql);
    assert!(matches!(read, Err(DbError::DamagedDatabase)), "{broken:?}: {read:?}");
}

coven_foundation::test_cases! {
    test;
    a_damaged_claim_fails_the_read;
    a_claims_undecodable_settlement_is_damaged_database(JournalDamage::Settlement);
    a_claims_undecodable_work_is_damaged_database(JournalDamage::Through);
}
