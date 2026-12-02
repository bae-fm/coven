pub(crate) fn io_runner(cases: &[serde_json::Value]) -> Vec<serde_json::Value> {
    serde_json::from_value(run_lean("COVEN_IO_LEAN", &serde_json::json!(cases))).unwrap()
}

pub(crate) fn run_lean(variable: &str, cases: &serde_json::Value) -> serde_json::Value {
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
pub(crate) fn run_lean_batch(
    variable: &str,
    cases: Vec<serde_json::Value>,
) -> Vec<serde_json::Value> {
    let count = cases.len();
    let answers = run_lean(variable, &serde_json::json!({"kind": "batch", "cases": cases}));
    let answers = answers.as_array().expect("one answer per case").clone();
    assert_eq!(answers.len(), count);
    answers
}

/// A case the real code has run: the input the model answers, and what the
/// code did, in the model's shape.
pub(crate) struct LeanCase {
    pub(crate) input: serde_json::Value,
    pub(crate) actual: serde_json::Value,
    pub(crate) label: String,
}

impl LeanCase {
    pub(crate) fn new(input: serde_json::Value, actual: serde_json::Value) -> Self {
        Self { input, actual, label: String::new() }
    }
}

/// Starts the Lean runner once and checks that it answers each case as the
/// real code did.
pub(crate) fn assert_lean_agrees(cases: Vec<LeanCase>) {
    let answers = run_lean_batch(
        "COVEN_SEQUENCE_LEAN",
        cases.iter().map(|case| case.input.clone()).collect(),
    );
    for (case, expected) in cases.iter().zip(answers) {
        assert_eq!(case.actual, expected, "{} {}", case.label, case.input);
    }
}

/// One ignored differential test for each `name(argument) => run` line, which
/// calls `run(argument)` (awaited after `async`). Each part is its own nextest
/// case, so the parts run in parallel.
macro_rules! lean_test_cases {
    (async $($name:ident($arg:expr) => $run:ident;)*) => {$(
        #[tokio::test]
        #[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
        async fn $name() {
            $run($arg).await;
        }
    )*};
    ($($name:ident($arg:expr) => $run:ident;)*) => {$(
        #[test]
        #[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
        fn $name() {
            $run($arg);
        }
    )*};
}
pub(crate) use lean_test_cases;

pub(crate) async fn apply_write(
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
            coven_database::test_utils::idle_writers(),
            || Ok(()),
        )
        .await
}
