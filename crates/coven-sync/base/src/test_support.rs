//! What coven-sync's parts share to test themselves.

#[path = "effects_support.rs"]
pub mod effects;

/// The answers the Lean IO runner gives to `cases`.
pub fn io_runner(cases: &[serde_json::Value]) -> Vec<serde_json::Value> {
    serde_json::from_value(run_lean("COVEN_IO_LEAN", &serde_json::json!(cases))).unwrap()
}

/// The answer the Lean runner named by the environment variable `variable` gives to `cases`.
pub fn run_lean(variable: &str, cases: &serde_json::Value) -> serde_json::Value {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let runner = std::env::var(variable).expect("Lean runner");
    let mut child =
        Command::new(runner).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    child.stdin.take().unwrap().write_all(&serde_json::to_vec(cases).unwrap()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Every case in one Lean process: the sequence runner's `batch` answers one
/// result per case, in order.
pub fn run_lean_batch(variable: &str, cases: Vec<serde_json::Value>) -> Vec<serde_json::Value> {
    let count = cases.len();
    let answers = run_lean(variable, &serde_json::json!({"kind": "batch", "cases": cases}));
    let answers = answers.as_array().expect("one answer per case").clone();
    assert_eq!(answers.len(), count);
    answers
}

/// A case the real code has run: the input the model answers, and what the
/// code did, in the model's shape.
pub struct LeanCase {
    /// What the runner reads.
    pub input: serde_json::Value,
    /// What the Rust code did, in the model's shape.
    pub actual: serde_json::Value,
    /// The name a failure prints.
    pub label: String,
}

impl LeanCase {
    /// A case with an empty label.
    pub fn new(input: serde_json::Value, actual: serde_json::Value) -> Self {
        Self { input, actual, label: String::new() }
    }
}

/// Starts the Lean runner once and checks that it answers each case as the
/// real code did.
pub fn assert_lean_agrees(cases: Vec<LeanCase>) {
    let answers = run_lean_batch(
        "COVEN_SEQUENCE_LEAN",
        cases.iter().map(|case| case.input.clone()).collect(),
    );
    for (case, expected) in cases.iter().zip(answers) {
        assert_eq!(case.actual, expected, "{} {}", case.label, case.input);
    }
}

/// One ignored differential test for each `name(argument) => run` line, which
/// calls `run(argument)` (awaited after `async`). Each part is its own
/// test, so the parts run in parallel.
#[macro_export]
macro_rules! lean_test_cases {
    (async $($name:ident($arg:expr) => $run:ident;)*) => {$(
        #[tokio::test]
        #[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
        async fn $name() {
            $run($arg).await;
        }
    )*};
    ($($name:ident($arg:expr) => $run:ident;)*) => {$(
        #[test]
        #[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
        fn $name() {
            $run($arg);
        }
    )*};
}

/// Apply `record` to `database` as a downloaded write.
pub async fn apply_write(
    database: &coven_database::StoreDatabase,
    record: coven_format::write::WriteRecord,
) -> Result<coven_database::ApplyOutcome, coven_database::DbError> {
    use coven_database::{DownloadedPartStream, DownloadedWriteStream, IncomingSlot, SlotContent};
    let position = record.header.position;
    // After an applied creation the write's slot follows it.
    let at = position.number.max(database.applied_slot().await? + 1);
    let encoder = coven_format::write_stream::WriteEncoder::new(&record)?;
    let stream = DownloadedWriteStream {
        header: encoder.header().clone(),
        signer: coven_database::test_utils::signer(),
        authorship: coven_database::test_utils::TestAuthorship::write(&record),
        parts: (0..record.parts.len())
            .map(|index| {
                let chunks = encoder.part_chunks(index)?.collect::<Result<Vec<_>, _>>()?;
                Ok(DownloadedPartStream::Opened(std::io::Cursor::new(chunks.concat())))
            })
            .collect::<Result<_, coven_format::Error>>()?,
    };
    database
        .apply_slot::<crate::PendingRecord, _, _>(
            IncomingSlot {
                slot: coven_merge::slot(at),
                digest: [1; 32],
                header: coven_format::sequence::SlotHeader {
                    device: position.device,
                    claim: position.number,
                    author: coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(
                        position.device.0 as u128,
                    )),
                    after: at - 1,
                },
                content: SlotContent::Writes { size: 1, writes: vec![stream] },
            },
            coven_database::test_support::member(1),
            coven_database::test_utils::idle_writers(),
            || Ok(()),
        )
        .await
}

/// The files of a new store `store` once `open` has made its database, which
/// this closes: a test process makes a store once, and each test copies it.
#[cfg(test)]
pub(crate) async fn made_store<F>(
    store: coven_foundation::id_source::StoreId,
    open: impl FnOnce(coven_foundation::files::StoreDir) -> F,
) -> coven_foundation::files::StoreFiles
where
    F: std::future::Future<Output = coven_database::StoreDatabase>,
{
    let temporary = tempfile::tempdir().unwrap();
    let directory = coven_foundation::files::StoreDirectories::new(
        temporary.path().to_owned(),
        coven_foundation::task::HeardBugs::shared(),
    )
    .create_store_dir(store, &coven_foundation::id_source::SequentialIds::new())
    .unwrap();
    open(directory.clone()).await.close().await.unwrap();
    directory.read_files().unwrap()
}

/// An S3 access key whose id is `name`.
pub fn access(name: &str) -> coven_format::MemberAccess {
    coven_format::MemberAccess::S3AccessKey { access_key_id: name.into() }
}

/// Apply slot 1 to `database`, creating `store` with `member` as its first
/// admin on `device`, with the format fixtures' store key and private circle,
/// as creating the store applies it.
pub async fn apply_creation(
    database: &coven_database::StoreDatabase,
    store: coven_foundation::id_source::StoreId,
    device: coven_foundation::id_source::DeviceId,
    member: &coven_crypto::MemberIdentity,
) {
    let key = coven_format::test_utils::store_key();
    let circle = coven_format::test_utils::created_circle();
    let change = coven_format::admin::StoreChange::CreateStore {
        store,
        name: "files".into(),
        admin: member.keys().public_keys(),
        key: key.id(),
        key_hash: key.hash(),
        device_name: "Files".into(),
        person: "Ana".into(),
        circle: coven_format::admin::NewCircle {
            breaking_version: database.breaking_version().await.unwrap(),
            ..circle
        },
        circles: vec![],
    };
    let header =
        coven_format::sequence::SlotHeader { device, claim: 1, author: member.member(), after: 0 };
    let slot = coven_merge::Slot::FIRST;
    let effect = crate::effects::checked_change(
        &coven_database::StoreState::default(),
        &header,
        slot,
        &change,
        &Default::default(),
        &[],
    )
    .unwrap();
    database
        .apply_slot::<crate::PendingRecord, std::io::Empty, _>(
            coven_database::IncomingSlot {
                slot,
                digest: [1; 32],
                header,
                content: coven_database::SlotContent::Admin {
                    original: coven_format::floor::OriginalSlot { slot, object: Vec::new() },
                    effect,
                },
            },
            member.member(),
            coven_database::test_utils::idle_writers(),
            || Ok(()),
        )
        .await
        .unwrap();
}
