//! The sequence claims of uploads: how a claim reads, settles and lands the writes it covers.
use coven_crypto::{ObjectDigest, ObjectHasher};
use coven_database::test_support::lean::{run_lean_batch, Generator};
use coven_database::test_support::TestStore;
use coven_database::DatabaseBuilder;
use coven_database_domains::{ClaimAttempt, ClaimRead, ClaimSettlement, ClaimWork};
use coven_database_transactions::Migration;
use coven_foundation::files::StoreDirAccess;

fn digest(bytes: &[u8]) -> ObjectDigest {
    let mut hash = ObjectHasher::new();
    hash.update(bytes);
    hash.finish()
}
use coven_format::{
    path::ObjectPath, sealed_snapshot::SnapshotObjectPrefix, snapshot::SnapshotRecord,
    snapshot_stream::SnapshotChunkDecoder, test_utils::fixture_bytes as hex,
};
use coven_foundation::{
    files::StoreDirectories,
    id_source::{DeviceId, IdSource, SequentialIds},
};
use serde_json::json;
use std::io::Cursor;

type Settlement = (u64, u64, usize, bool, usize);

/// Settles each case in one store's claims and checks each outcome against
/// the model, which one Lean process answers for all of them.
async fn settlements_match_lean(cases: &[Settlement]) {
    let runner = std::env::var_os("COVEN_SEQUENCE_LEAN").expect("sequenceRunner");
    let store = TestStore::new();
    let db =
        store.schema(vec![], "CREATE TABLE local(value TEXT NOT NULL PRIMARY KEY)").await.unwrap();
    // kept observations have already passed sync's authenticated own-id check;
    // its copy detection is exercised in the sync settlement differential.
    let mut inputs = Vec::new();
    let mut outcomes = Vec::new();
    for (slot, first, relative, same_digest, current) in cases {
        let bytes = format!("attempt at {slot}").into_bytes();
        let path = ObjectPath::slot(store.id(), (*slot).try_into().unwrap());
        let saved = bytes.clone();
        let claim = db
            .begin_claim(ClaimWork::Writes(0), move |_| {
                Ok::<_, coven_database_base::DbError>(ClaimAttempt {
                    membership: None,
                    path,
                    bytes: Cursor::new(saved),
                })
            })
            .await
            .unwrap();
        let n = claim.number;
        let last = match relative {
            0 => 0,
            1 => n - 1,
            2 => n,
            3 => n + 1,
            _ => unreachable!(),
        };
        let other = digest(b"different complete bytes");
        let digest = digest(&bytes);
        let covered = if *same_digest { digest.as_bytes() } else { other.as_bytes() };
        let digest_token = format!("{:?}", digest.as_bytes());
        let current_json = match current {
            0 => serde_json::Value::Null,
            1 => {
                json!({"device":store.device().0,"number":n,"bytes":String::from_utf8(bytes.clone()).unwrap()})
            }
            2 => json!({"device":store.device().0+1,"number":n,"bytes":"different"}),
            _ => unreachable!(),
        };
        let input = json!({"kind":"settle",
            "recorded":{"device":store.device().0,"number":n,"slot":slot,"bytes":String::from_utf8(bytes.clone()).unwrap(),"digest":digest_token},
            "current":current_json,"floor":{"first_kept":first,
                "last_claims":if last==0 {vec![]} else {vec![json!([store.device().0,last,format!("{covered:?}")])]}}});
        let read = if first > slot {
            ClaimRead::Compacted {
                first: *first,
                covers: first - 1,
                last_claim: last,
                digest: (last > 0).then_some(*covered),
            }
        } else {
            ClaimRead::Kept(match current {
                0 => None,
                1 => Some(Box::new(Cursor::new(bytes))),
                2 => Some(Box::new(Cursor::new(b"different".to_vec()))),
                _ => unreachable!(),
            })
        };
        let result = db.settle_claim(read).await.unwrap();
        let rust = match result {
            ClaimSettlement::Landed => "landed",
            ClaimSettlement::NotLanded => "notLanded",
            ClaimSettlement::Retry => "retry",
            ClaimSettlement::DeviceIdInUse => "copy",
            ClaimSettlement::Unknown => panic!("unsettled"),
        };
        inputs.push(input);
        outcomes.push(json!(rust));
        assert_eq!(db.current_claim().await.unwrap().unwrap().settlement, result);
        // End the retry fixture with an authoritative competing occupant.
        if result == ClaimSettlement::Retry {
            db.settle_claim(ClaimRead::Kept(Some(Box::new(Cursor::new(b"competitor".to_vec())))))
                .await
                .unwrap();
        }
        db.finish_claim(None).await.unwrap();
    }
    db.close().await.unwrap();
    let answers = run_lean_batch(&runner, inputs.clone());
    for ((input, outcome), expected) in inputs.iter().zip(&outcomes).zip(&answers) {
        assert_eq!(outcome, expected, "{input}");
    }
    eprintln!("sequence settle: {} database cases", cases.len());
}

/// The exhaustive cases of one claim slot.
async fn exhaustive(slot: u64) {
    let mut cases = Vec::new();
    for first in 1..=4 {
        for relative in 0..4 {
            for same_digest in [false, true] {
                for current in 0..3 {
                    cases.push((slot, first, relative, same_digest, current));
                }
            }
        }
    }
    settlements_match_lean(&cases).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_settlement_slot_1_matches_lean() {
    exhaustive(1).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_settlement_slot_2_matches_lean() {
    exhaustive(2).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_settlement_slot_3_matches_lean() {
    exhaustive(3).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_settlement_seeded_matches_lean() {
    let mut cases = Vec::new();
    let mut rng = Generator::new(0x5e771e);
    for _ in 0..128 {
        cases.push((
            1 + rng.pick(100) as u64,
            1 + rng.pick(101) as u64,
            rng.pick(4),
            rng.pick(2) == 0,
            rng.pick(3),
        ));
    }
    settlements_match_lean(&cases).await;
}

struct FixtureDevice(SequentialIds);
impl IdSource for FixtureDevice {
    fn new_id(&self) -> uuid::Uuid {
        self.0.new_id()
    }
    fn new_device_id(&self) -> DeviceId {
        DeviceId(1)
    }
}

/// Each line is the sealed snapshot whose last claims count one slot kind's claim.
const COUNTED_CLAIMS: &str =
    include_str!("../../coven-format/fixtures/snapshot-settlement-claims.hex");
/// Each line is the sealed records of a snapshot that counts a refused slot's claim.
const REFUSED_CLAIMS: &str = include_str!("../../coven-format/fixtures/snapshot-claims.hex");

fn prefix_covering_10() -> SnapshotObjectPrefix {
    let mut prefix =
        coven_format::test_utils::snapshot_prefix(&coven_format::test_utils::snapshot_header());
    prefix.through = 10;
    prefix
}

/// A device whose claim `number` reached `slot` without a reply reads the
/// last claims of the snapshot in `snapshots`' line `line`, which has its
/// prefix unless `prefix` gives one, and settles the claim as landed.
async fn a_lost_reply_settles_from_a_pinned_last_claim(
    slot: u64,
    number: u64,
    object: &str,
    snapshots: &str,
    line: usize,
    prefix: Option<SnapshotObjectPrefix>,
) {
    let temporary = tempfile::tempdir().unwrap();
    let directory = StoreDirectories::new(
        temporary.path().to_owned(),
        coven_foundation::task::HeardBugs::shared(),
    )
    .create_store_dir(coven_format::test_utils::STORE_ID, &FixtureDevice(SequentialIds::new()))
    .unwrap();
    let device = directory.settings().unwrap().device_id;
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![])
        .migrations(vec![Migration::addition(
            1,
            "local",
            "CREATE TABLE local(value TEXT NOT NULL PRIMARY KEY)",
        )])
        .open()
        .await
        .unwrap();
    let bytes = hex(object);
    let snapshot = hex(snapshots.lines().nth(line).unwrap());
    let path = coven_format::path::ObjectPath::slot(
        coven_format::test_utils::STORE_ID,
        slot.try_into().unwrap(),
    );
    for reserved in 1..=number {
        let saved = bytes.clone();
        let path = path.clone();
        let claim = database
            .begin_claim(ClaimWork::Writes(0), move |_| {
                Ok::<_, coven_database_base::DbError>(ClaimAttempt {
                    membership: None,
                    path,
                    bytes: Cursor::new(saved),
                })
            })
            .await
            .unwrap();
        assert_eq!(claim.number, reserved);
        if reserved < number {
            database
                .settle_claim(ClaimRead::Kept(Some(Box::new(Cursor::new(vec![])))))
                .await
                .unwrap();
            database.finish_claim(None).await.unwrap();
        }
    }
    let (prefix, mut input) = match prefix {
        Some(prefix) => (prefix, snapshot.as_slice()),
        None => {
            let length = SnapshotObjectPrefix::length(&snapshot).unwrap();
            (SnapshotObjectPrefix::decode(&snapshot[..length]).unwrap(), &snapshot[length..])
        }
    };
    let covers = prefix.through;
    assert!(covers >= slot);
    let mut decoder = SnapshotChunkDecoder::new(prefix);
    let mut included = None;
    while let Some(record) =
        decoder.next_record(&mut input, &coven_format::test_utils::oracle()).unwrap()
    {
        if let SnapshotRecord::Claim(claim) = record {
            if claim.device == device {
                assert!(included.replace(claim).is_none());
            }
        }
    }
    decoder.finish().unwrap();
    let included = included.unwrap();
    assert_eq!(included.device, device);
    assert_eq!(included.number, number);
    assert_eq!(
        database
            .settle_claim(ClaimRead::Compacted {
                first: covers + 1,
                covers,
                last_claim: included.number,
                digest: included.digest
            })
            .await
            .unwrap(),
        ClaimSettlement::Landed
    );
    database.finish_claim(None).await.unwrap();
    database.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_lost_reply_settles_from_a_pinned_last_claim;
    a_creations_lost_reply_settles_from_a_pinned_last_claim(
        1,
        1,
        include_str!("../../coven-format/fixtures/sealed-creation.hex"),
        COUNTED_CLAIMS,
        0,
        None
    );
    a_store_keys_lost_reply_settles_from_a_pinned_last_claim(
        2,
        2,
        include_str!("../../coven-format/fixtures/sealed-store-key.hex"),
        COUNTED_CLAIMS,
        1,
        None
    );
    a_writes_slots_lost_reply_settles_from_a_pinned_last_claim(
        6,
        5,
        include_str!("../../coven-format/fixtures/sealed-writes-slot.hex"),
        COUNTED_CLAIMS,
        2,
        None
    );
    a_circle_announcements_lost_reply_settles_from_a_pinned_last_claim(
        9,
        8,
        include_str!("../../coven-format/fixtures/sealed-circle-announcement.hex"),
        COUNTED_CLAIMS,
        3,
        None
    );
    a_refused_writes_slots_lost_reply_settles_from_a_pinned_last_claim(
        9,
        8,
        include_str!("../../coven-format/fixtures/sealed-refused-writes-slot.hex"),
        REFUSED_CLAIMS,
        0,
        Some(prefix_covering_10())
    );
    a_reset_ignored_writes_slots_lost_reply_settles_from_a_pinned_last_claim(
        10,
        9,
        include_str!("../../coven-format/fixtures/sealed-reset-ignored-writes-slot.hex"),
        REFUSED_CLAIMS,
        1,
        Some(prefix_covering_10())
    );
}
