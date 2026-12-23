#![cfg(test)]

//! Whether a publishing copy's reply describes the object exactly as a HEAD
//! right after it does (suite 6). Each trial sends the requests the adapter's
//! copy publication sends: stage a temporary carrying the session marker, then
//! one `CopyObject` with the profile's destination condition. Only fixed
//! labels, timestamps and comparison outcomes enter output.
use super::*;
use crate::providers::http::ProviderResponse;
use crate::providers::s3::client::Operation;
use crate::providers::s3::reply::{date, header, required, root, text, xml, ReplyError};
use coven_crypto::ChecksumAlgorithm;
use coven_format::value::StorageTime;
use coven_foundation::clock::Clock;

/// Single-request trials, spread across a second by `SPACING`.
const SINGLE_TRIALS: u64 = 20;
/// Multipart trials, each a two-part upload (8 MiB and one byte).
const MULTIPART_TRIALS: u64 = 5;
/// Between trials, so the copies' fractional times cover the whole second.
const SPACING: std::time::Duration = std::time::Duration::from_millis(50);

/// The two verdicts, kept apart: the time question, and whether every field
/// a status answer takes from HEAD came back in the copy reply as well.
struct Verdict {
    time: bool,
    metadata: bool,
    /// Replies whose time had a fraction, and those whose fraction was half
    /// a second or more. A HEAD date that rounds the copy's time differs from
    /// one that truncates it only in the upper half.
    fractional: u64,
    upper_half: u64,
}

/// Observe in a fresh store and print both verdicts; a profile without copy
/// publication has no copy reply to observe.
pub(super) async fn report(settings: &live::LiveS3, profile: S3Settings) {
    if profile.copy_publication.multipart().is_none() {
        println!("copy_reply publication=none");
        return;
    }
    let verdict = in_namespace(settings, "copy_reply", profile, observe).await;
    if let Some(verdict) = &verdict {
        println!(
            "copy_reply SUMMARY fractional={} upper_half={}",
            verdict.fractional, verdict.upper_half
        );
    }
    let shown = |held: Option<bool>| match held {
        Some(true) => "PASS",
        Some(false) => "FAIL",
        None => "FAIL (not observed)",
    };
    println!(
        "copy_reply_time_equals_status {} cleanup=PASS",
        shown(
            verdict
                .as_ref()
                .map(|verdict| verdict.time && (verdict.fractional == 0 || verdict.upper_half > 0))
        )
    );
    println!(
        "copy_reply_metadata_equals_status {} cleanup=PASS",
        shown(verdict.as_ref().map(|verdict| verdict.metadata))
    );
}

/// Each publication the profile makes by copy: single-request creates on a
/// profile publishing every object by copy (a slot, and the floor, whose
/// revision may come from the copied marker), and multipart uploads.
async fn observe(
    s: Arc<StorageConnection<S3Storage>>,
    store: StoreId,
) -> Result<Verdict, StorageError> {
    let mut verdict = Verdict { time: true, metadata: true, fractional: 0, upper_half: 0 };
    let settings = s.provider().client.settings();
    let clock = coven_foundation::clock::SystemClock;
    if let Some(condition) = settings.copy_publication.single_request() {
        for trial in 1..=SINGLE_TRIALS {
            let target = path(store, trial);
            let bytes = format!("copy reply trial={trial}").into_bytes();
            let observed = single(s.provider(), &target, &bytes, condition).await?;
            verdict.add(compare("single", trial, &observed));
            clock.wait_out(SPACING).await;
        }
        let floor = ObjectPath::floor(store);
        let observed = single(s.provider(), &floor, b"copy reply floor", condition).await?;
        verdict.add(compare("floor", 1, &observed));
    }
    if let Some(condition) = settings.copy_publication.multipart() {
        for trial in 1..=MULTIPART_TRIALS {
            let target = path(store, SINGLE_TRIALS + trial);
            let observed = multipart(&s, &target, trial, condition).await?;
            verdict.add(compare("multipart", trial, &observed));
            clock.wait_out(SPACING).await;
        }
    }
    Ok(verdict)
}

impl Verdict {
    fn add(&mut self, trial: Verdict) {
        self.time &= trial.time;
        self.metadata &= trial.metadata;
        self.fractional += trial.fractional;
        self.upper_half += trial.upper_half;
    }
}

/// A copy's reply and the HEAD sent after it, with the marker the copied
/// temporary carried, and whether it carried that marker as its revision too.
struct Observed {
    reply: CopyReply,
    head: ObjectHeaders,
    token: SecretText,
    revision_marker: bool,
}

/// What a copy's reply says of the object: publication reads none of it.
struct CopyReply {
    /// With its fraction of a second, when it has one.
    last_modified: Option<StorageTime>,
    etag: Option<String>,
    version: Option<String>,
    checksums: Checksums,
}

impl CopyReply {
    fn read(reply: &ProviderResponse) -> Result<Self, ReplyError> {
        let document = xml(reply)?;
        let result = root(&document, "CopyObjectResult")?;
        let version = match header(reply.headers(), "x-goog-generation")? {
            Some(generation) => Some(generation),
            None => header(reply.headers(), "x-amz-version-id")?,
        };
        let stated = [
            ("ChecksumCRC64NVME", ChecksumAlgorithm::Crc64Nvme),
            ("ChecksumCRC32C", ChecksumAlgorithm::Crc32c),
            ("ChecksumCRC32", ChecksumAlgorithm::Crc32),
            ("ChecksumSHA1", ChecksumAlgorithm::Sha1),
            ("ChecksumSHA256", ChecksumAlgorithm::Sha256),
        ]
        .into_iter()
        .filter_map(|(name, algorithm)| Some((algorithm, text(result, name)?.to_owned())));
        Ok(Self {
            last_modified: date(result, "LastModified").ok(),
            etag: required(result, "ETag").ok(),
            version: version.map(str::to_owned),
            checksums: (text(result, "ChecksumType").map(str::to_owned), stated.collect()),
        })
    }
}

/// Stage `bytes` at the create's temporary, as `publish_by_copy` does, and copy it.
async fn single(
    s: &S3Storage,
    target: &ObjectPath,
    bytes: &[u8],
    condition: S3CopyCondition,
) -> Result<Observed, StorageError> {
    let token = SecretText::new(s.ids.new_id().to_string());
    let temporary = s.create_temporary_key(target, bytes, crate::test_utils::DEVICE)?;
    let put = PutObject {
        key: &temporary,
        bytes,
        markers: Markers {
            upload: Some(token.as_str()),
            revision: target.is_replaceable().then(|| token.as_str()),
        },
        condition: None,
        sent: &ByteProgress::unread(),
    };
    s.client.send(&put, None).await?;
    let revision_marker = target.is_replaceable();
    publish(s, &temporary, target, condition, token, revision_marker).await
}

/// Assemble a two-part upload at its session's temporary, as `finish_upload`
/// does before its copy, and copy it.
async fn multipart(
    s: &StorageConnection<S3Storage>,
    target: &ObjectPath,
    trial: u64,
    condition: S3CopyCondition,
) -> Result<Observed, StorageError> {
    let mut bytes = format!("copy reply multipart trial={trial} ")
        .repeat(1 + 8 * 1024 * 1024 / 32)
        .into_bytes();
    bytes.truncate(8 * 1024 * 1024 + 1);
    let mut session = s.begin_upload(target, bytes.len() as u64).await?;
    for part in bytes.chunks(session.part_size()) {
        s.upload_part(&mut session, part).await?;
    }
    let SessionState::S3 { token, .. } = &session.state else {
        return Err(StorageFailure::SessionMismatch.into());
    };
    let temporary = s.provider().session_key(&session)?;
    s.provider().complete(&session, false, None).await?;
    // Initiation stores the session token as both markers.
    publish(s.provider(), &temporary, target, condition, token.clone(), true).await
}

/// The publishing copy, the HEAD right after it, then the temporary's deletion.
async fn publish(
    s: &S3Storage,
    temporary: &str,
    target: &ObjectPath,
    condition: S3CopyCondition,
    token: SecretText,
    revision_marker: bool,
) -> Result<Observed, StorageError> {
    let copy = CopyObject {
        bucket: &s.bucket,
        source: temporary,
        key: target.as_str(),
        condition: condition.header(),
    };
    let reply = s.client.reply(&copy.request()?, None, None).await?;
    let reply =
        CopyReply::read(&reply).map_err(|error| StorageFailure::Protocol.with_source(error))?;
    // The request status sends: checksum mode where the profile asks for it.
    let checksums = s.client.settings().request_checksums;
    let head = s.client.send(&HeadObject { key: target.as_str(), checksums }, None).await?;
    s.delete_key(temporary).await?;
    Ok(Observed { reply, head, token, revision_marker })
}

/// The stated scope, and each checksum in one order, as status reads them.
type Checksums = (Option<String>, Vec<(ChecksumAlgorithm, String)>);

/// A native version, where "null" means none, as revisions read it.
fn version(id: Option<&str>) -> Option<&str> {
    id.filter(|id| *id != "null")
}

/// One trial's comparison, printed, with its two verdicts.
fn compare(publication: &str, trial: u64, observed: &Observed) -> Verdict {
    let Observed { reply, head, token, revision_marker } = observed;
    // HEAD's HTTP date has whole seconds; status keeps them as they are.
    let head_time = head.last_modified;
    // The copy's XML time may carry a fraction. A listing's time is read at
    // whole seconds so it equals HEAD's (§20.5); the copy's is read the same way.
    let time = reply.last_modified.is_some_and(|time| time.seconds() == head_time.seconds());
    let etag_equal = reply.etag.as_deref() == Some(head.etag.as_str());
    let reply_version = version(reply.version.as_deref());
    let version_equal = reply_version == version(head.version.as_deref());
    let stated = head.checksums.iter().map(|stated| (stated.algorithm, stated.value.clone()));
    let head_checksums = (head.checksum_scope.clone(), stated.collect());
    let checksum_equal = reply.checksums == head_checksums;
    // The copy carries the temporary's markers: the session marker that
    // settles a lost reply, and the revision a floor without a native version
    // takes from it.
    let marker_equal = head.upload_marker.as_deref() == Some(token.as_str())
        && (!revision_marker || head.revision_marker.as_deref() == Some(token.as_str()));
    let shown = |time: StorageTime| format!("{}.{:09}", time.seconds(), time.nanos());
    println!(
        "copy_reply publication={publication} trial={trial} reply_time={} head_time={} time_equal={time} etag_equal={etag_equal} version={} checksum={} marker_equal={marker_equal}",
        reply.last_modified.map_or("absent".into(), shown),
        shown(head_time),
        match (reply_version, version_equal) {
            (_, false) => "differs",
            (Some(_), true) => "equal",
            (None, true) => "none",
        },
        match (head_checksums == (None, Vec::new()), checksum_equal) {
            (_, false) => "differs",
            (true, true) => "none",
            (false, true) => "equal",
        },
    );
    let fraction = reply.last_modified.map_or(0, |time| time.nanos());
    Verdict {
        time,
        metadata: time && etag_equal && version_equal && checksum_equal && marker_equal,
        fractional: u64::from(fraction > 0),
        upper_half: u64::from(fraction >= 500_000_000),
    }
}
