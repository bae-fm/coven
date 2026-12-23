//! Detection's response-header observations: checksums and their scope, and
//! GCS's generation and hash headers, as the service itself sent them
//! (Appendix E.7).
use super::*;
use crate::providers::s3::object_headers::NativeHeaders;
use crate::S3Probe;

/// HEAD the first key without and with checksum mode, then HEAD and GET
/// every key, requesting checksums only where the service accepts that mode.
pub(super) async fn observe(probes: &mut Probes<'_>, keys: &[String]) -> Result<(), StorageError> {
    let first = keys.first().ok_or(StorageFailure::Protocol.with_source("no checksum probe"))?;
    let mut facts = probes.head(first, false).await?.native;
    let passive = facts.checksum;
    let requested = probes.head(first, true).await;
    let mode = requested.is_ok();
    let detail = outcome(&requested);
    match requested {
        Ok(object) => facts = facts.or(object.native),
        Err(error) if unsupported(&error) => {}
        Err(error) => return Err(error),
    }
    for key in keys {
        facts = facts.or(probes.head(key, mode).await?.native);
        let (object, _) = probes.object(key, mode).await?;
        facts = facts.or(object.native);
    }
    let NativeHeaders { checksum, unstated_scope, google_hash, google_generation } = facts;
    let summary = format!(
        "checksum={checksum} unstated={unstated_scope} google_hash={google_hash} \
         generation={google_generation}"
    );
    probes.observe(S3Probe::ChecksumMode, mode, detail);
    probes.observe(S3Probe::PassiveChecksum, passive, summary.clone());
    probes.observe(S3Probe::ChecksumReturned, checksum, summary.clone());
    probes.observe(S3Probe::ChecksumScopeStated, !unstated_scope, summary.clone());
    probes.observe(S3Probe::GoogleGeneration, google_generation, summary.clone());
    probes.observe(S3Probe::GoogleHeaders, google_hash || google_generation, summary);
    Ok(())
}
