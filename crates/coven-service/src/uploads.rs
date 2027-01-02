//! What goes to the storage supplier. A device sends the parts of a large
//! object straight there, and the service sends a small file there itself. The
//! service puts the object at its path once the supplier has each byte.
//!
//! The service makes up a name at the supplier for each object, and records it
//! on the list of what to remove before it asks the supplier for anything. The
//! step that puts the object at its path takes the name off the list. So
//! whatever fails in between, nothing stays at the supplier that no path has.

use crate::access::ObjectChange;
use crate::bucket::Parts;
use crate::caller::{Caller, Need};
use crate::host::Host;
use crate::library::{Answer, Denied, Library, State};
use crate::objects::Ready;
use crate::protocol::{Failed, ObjectNote, Progress, Refusal, Reply, ServiceObject, Upload};
use crate::records::{self, LeftRecord, Place, UploadRecord, LEFT};
use coven_crypto::AccessStatement;
use coven_format::path::ObjectPath;
use coven_foundation::id_source::DeviceId;
use std::time::{Duration, UNIX_EPOCH};
use uuid::Uuid;

/// The most parts that an upload has.
const MOST_PARTS: u64 = 10_000;

/// Each part but the last is a whole multiple of this.
const PART_UNIT: u64 = 8 * 1024 * 1024;

/// How long an upload may take, in milliseconds.
const UPLOAD_LIFETIME: u64 = 7 * 24 * 60 * 60 * 1000;

/// The names that one run of [`Library::tidy`] removes at most.
const TIDY_TOGETHER: usize = 50;

/// How long a removal that failed waits, in milliseconds, for each time that it
/// failed.
const TIDY_RETRY: u64 = 10 * 60 * 1000;

/// The bytes of each part, but the last, of an object of `size` bytes: the
/// fewest units with which the object has no more parts than an upload may.
pub const fn part_size(size: u64) -> u64 {
    let units = size.div_ceil(PART_UNIT * MOST_PARTS);
    if units == 0 {
        PART_UNIT
    } else {
        units * PART_UNIT
    }
}

/// How many parts an object of `size` bytes has.
pub const fn part_count(size: u64) -> u32 {
    size.div_ceil(part_size(size)) as u32
}

/// The bytes of part `number`, from 1, of an object of `size` bytes, where it
/// has such a part.
fn size_of_part(size: u64, number: u32) -> Option<u64> {
    let start = u64::from(number.checked_sub(1)?) * part_size(size);
    (start < size).then(|| part_size(size).min(size - start))
}

/// An object of an upload that the supplier has.
struct Arrived {
    /// The key of the upload's record.
    key: String,
    /// The object's id.
    id: Uuid,
    /// The supplier's version of it, or none where the supplier has neither the
    /// upload nor its object.
    version: Option<String>,
}

impl<H: Host> Library<H> {
    /// The unfinished uploads that `device` began, with their keys.
    pub(crate) fn uploads_of(
        &self,
        device: DeviceId,
    ) -> Result<Vec<(String, UploadRecord)>, Denied> {
        let listed = self.host.list(&records::uploads(device), None, usize::MAX);
        self.kept("listing uploads", listed)?
            .into_iter()
            .map(|(key, record)| {
                serde_json::from_slice(&record)
                    .map(|record| (key, record))
                    .map_err(|error| self.unavailable("reading an upload", &error))
            })
            .collect()
    }

    /// The record of `upload`, which `device` began and didn't finish.
    fn upload(&self, device: DeviceId, upload: &Upload) -> Result<Option<UploadRecord>, Denied> {
        match self.record::<UploadRecord>(&records::upload(device, upload.id))? {
            // The id is another upload's.
            Some(record) if !record.is(upload) => Err(Refusal::Malformed.into()),
            record => Ok(record),
        }
    }

    /// The record at `key`, if its upload still has `name` at the supplier.
    fn still(&self, key: &str, name: &str) -> Result<Option<UploadRecord>, Denied> {
        Ok(self.record::<UploadRecord>(key)?.filter(|now| now.name == name))
    }

    /// Record an upload that begins, which counts from now on.
    fn plan(
        &self,
        device: DeviceId,
        upload: &Upload,
        note: ObjectNote,
    ) -> Result<UploadRecord, Denied> {
        let mut state = self.state()?;
        let Upload { path, size, .. } = upload.clone();
        let record = UploadRecord {
            path: path.clone(),
            size,
            note,
            name: format!("{}/{}", self.store, self.host.new_id()),
            supplier_id: None,
            asked_again: false,
            expires: self.now_ms() + UPLOAD_LIFETIME,
        };
        self.reserve(&mut state, record.load())?;
        let key = records::upload(device, upload.id);
        let left =
            LeftRecord { name: record.name.clone(), path, upload: Some(key.clone()), failures: 0 };
        state.put(records::left(record.expires, &record.name), &left);
        state.put(key, &record);
        self.commit(state)?;
        Ok(record)
    }

    /// Whether the object at the upload's path is the upload's.
    fn published(&self, upload: &Upload) -> Result<bool, Denied> {
        Ok(self.object(&upload.path)?.is_some_and(|object| object.id == upload.id))
    }

    pub(crate) async fn begin_upload(
        &self,
        device: DeviceId,
        upload: Upload,
        note: ObjectNote,
    ) -> Result<Answer, Denied> {
        if upload.size == 0 {
            return Err(Refusal::Malformed.into());
        }
        self.may_come(&self.state()?, &upload.path, &note)?;
        let key = records::upload(device, upload.id);
        let record = match self.upload(device, &upload)? {
            Some(begun) if begun.supplier_id.is_some() => return Ok((Reply::Done, Vec::new())),
            // The device asks again, and the supplier's answer to the first
            // request is lost or still on its way.
            Some(begun) => {
                let mut state = self.state()?;
                let begun = UploadRecord { asked_again: true, ..begun };
                state.put(key.clone(), &begun);
                self.commit(state)?;
                begun
            }
            None => self.plan(device, &upload, note)?,
        };
        let region = self.state()?.library.region;
        let begun = self.bucket(region)?.begin(&record.name).await;
        let supplier_id = self.supplied("beginning an upload", begun)?;
        let mut state = self.state()?;
        match self.still(&key, &record.name)? {
            // The device sends its parts to the upload that is recorded.
            Some(UploadRecord { supplier_id: Some(_), .. }) => Ok((Reply::Done, Vec::new())),
            Some(now) => {
                state.put(key, &UploadRecord { supplier_id: Some(supplier_id), ..now });
                self.commit(state)?;
                Ok((Reply::Done, Vec::new()))
            }
            // It was finished or ended meanwhile, perhaps before the supplier
            // had this one.
            None => {
                self.discard(&mut state, record.path, &record.name);
                self.commit(state)?;
                Err(Failed::SessionExpired.into())
            }
        }
    }

    pub(crate) async fn resume_upload(
        &self,
        device: DeviceId,
        upload: &Upload,
    ) -> Result<Answer, Denied> {
        let resumed = |progress| Ok((Reply::Resumed(progress), Vec::new()));
        if self.published(upload)? {
            return resumed(Progress::Published);
        }
        let record = self.upload(device, upload)?.ok_or(Failed::SessionExpired)?;
        let Some(supplier_id) = &record.supplier_id else {
            return Err(Failed::SessionExpired.into());
        };
        let region = self.state()?.library.region;
        let parts = self.bucket(region)?.parts(&record.name, supplier_id).await;
        match self.supplied("listing an upload's parts", parts)? {
            Parts::Arrived(parts) => resumed(Progress::Parts(
                parts
                    .iter()
                    .filter(|part| size_of_part(upload.size, part.number) == Some(part.size))
                    .map(|part| part.number)
                    .collect(),
            )),
            // Its completion lost its answer: finishing it again finds the
            // object.
            Parts::NoUpload => resumed(Progress::Parts((1..=part_count(upload.size)).collect())),
        }
    }

    pub(crate) fn sign_part(
        &self,
        device: DeviceId,
        upload: &Upload,
        number: u32,
        sha256: &[u8; 32],
    ) -> Result<Answer, Denied> {
        let size = size_of_part(upload.size, number).ok_or(Failed::InvalidPart)?;
        let record = self.upload(device, upload)?.ok_or(Failed::SessionExpired)?;
        let supplier_id = record.supplier_id.ok_or(Failed::SessionExpired)?;
        let region = self.state()?.library.region;
        let url = self
            .bucket(region)?
            .part_link(&record.name, &supplier_id, number, size, sha256)
            .map_err(|error| self.unavailable("signing a part", &error))?;
        Ok((Reply::SendPartTo { url }, Vec::new()))
    }

    /// Complete the upload at the supplier, then put its object at its path.
    pub(crate) async fn finish_upload(
        &self,
        caller: &Caller,
        device: DeviceId,
        upload: &Upload,
    ) -> Result<Answer, Denied> {
        let done = Ok((Reply::Done, Vec::new()));
        if self.published(upload)? {
            return done;
        }
        let record = self.upload(device, upload)?.ok_or(Failed::SessionExpired)?;
        let version = self.complete(&record).await?;
        // A request beside this one finished it.
        if self.published(upload)? {
            return done;
        }
        let need = Need::Change(ObjectChange::Create, &upload.path);
        // The device can have replaced its member's keys since it made this
        // request. It then says again who it is, and finishes the upload.
        if let Err(refused) = self.judged(caller, &need) {
            if self.state()?.roster.is_active(device) {
                return Err(refused);
            }
        }
        let arrived = Arrived { key: records::upload(device, upload.id), id: upload.id, version };
        self.place(caller, &need, &record, arrived, |state, author, ready| {
            self.may_come(state, &ready.path, &ready.note)?;
            self.publish(state, author, ready)
        })?;
        done
    }

    /// Store a file that came with the request at the supplier. Then `put` gives
    /// it its path, when the caller may still do what `need` says.
    pub(crate) async fn store_file(
        &self,
        caller: &Caller,
        device: DeviceId,
        need: &Need<'_>,
        (path, note, bytes): (ObjectPath, ObjectNote, &[u8]),
        put: impl FnOnce(&mut State, Option<&AccessStatement>, Ready) -> Result<ServiceObject, Denied>,
    ) -> Result<ServiceObject, Denied> {
        let upload = Upload { path, id: self.host.new_id(), size: bytes.len() as u64 };
        let record = self.plan(device, &upload, note)?;
        let key = records::upload(device, upload.id);
        let stored = self.bucket(self.state()?.library.region)?.put(&record.name, bytes).await;
        match self.supplied("storing a file", stored) {
            Ok(version) => {
                let arrived = Arrived { key, id: upload.id, version: Some(version) };
                self.place(caller, need, &record, arrived, put)
            }
            Err(denied) => {
                self.give_up(key, &record)?;
                Err(denied)
            }
        }
    }

    /// Have `put` give the object of `record` its path, now that it arrived at
    /// the supplier. The caller, the path and the upload can all have changed
    /// while the supplier worked, so this step judges the caller again and
    /// `put` the path. Without a version the upload ends.
    fn place(
        &self,
        caller: &Caller,
        need: &Need<'_>,
        record: &UploadRecord,
        Arrived { key, id, version }: Arrived,
        put: impl FnOnce(&mut State, Option<&AccessStatement>, Ready) -> Result<ServiceObject, Denied>,
    ) -> Result<ServiceObject, Denied> {
        let mut state = self.state()?;
        let placed = self.judged(caller, need).and_then(|author| {
            let now = self.still(&key, &record.name)?;
            let (now, version) = now.zip(version).ok_or(Failed::SessionExpired)?;
            state.remove(key.clone());
            state.remove(records::left(now.expires, &now.name));
            if now.asked_again {
                self.discard(&mut state, now.path.clone(), &now.name);
            }
            let UploadRecord { path, size, note, name, .. } = now;
            let place = Place::Supplier { name, version };
            put(&mut state, author.as_ref(), Ready { path, size, id, note, place })
        });
        match placed {
            Ok(object) => {
                self.commit(state)?;
                Ok(object)
            }
            Err(denied @ Denied::Failed(Failed::Unavailable)) => Err(denied),
            Err(denied) => {
                self.give_up(key, record)?;
                Err(denied)
            }
        }
    }

    /// End an upload whose object gets no path, also where it ended already:
    /// the supplier can have got the object after that.
    fn give_up(&self, key: String, record: &UploadRecord) -> Result<(), Denied> {
        let mut state = self.state()?;
        match self.still(&key, &record.name)? {
            Some(now) => self.end(&mut state, key, &now),
            None => self.discard(&mut state, record.path.clone(), &record.name),
        }
        self.commit(state)
    }

    /// Complete an upload whose parts all arrived whole. Returns the version
    /// that the supplier gave the object, or none where it has no such upload.
    async fn complete(&self, record: &UploadRecord) -> Result<Option<String>, Denied> {
        const DOING: &str = "completing an upload";
        let supplier_id = record.supplier_id.as_ref().ok_or(Failed::SessionExpired)?;
        let region = self.state()?.library.region;
        let bucket = self.bucket(region)?;
        let parts = self.supplied(DOING, bucket.parts(&record.name, supplier_id).await)?;
        if let Parts::Arrived(parts) = parts {
            let whole = parts.len() == part_count(record.size) as usize
                && parts
                    .iter()
                    .all(|part| size_of_part(record.size, part.number) == Some(part.size));
            if !whole {
                return Err(Failed::InvalidPart.into());
            }
            let completed = bucket.complete(&record.name, supplier_id, &parts).await;
            if let Some(version) = self.supplied(DOING, completed)? {
                return Ok(Some(version));
            }
        }
        // An earlier completion lost its answer, or a request beside this one
        // completed it.
        let found = self.supplied(DOING, bucket.find(&record.name).await)?;
        Ok(found.filter(|(_, size)| *size == record.size).map(|(version, _)| version))
    }

    pub(crate) fn device_uploads(&self, device: DeviceId) -> Result<Answer, Denied> {
        let uploads = self.uploads_of(device)?;
        let ids = uploads.iter().map(|(key, _)| {
            let id = key.rsplit('/').next().expect("a key has a last part");
            id.parse::<Uuid>().expect("an upload's key ends with its id")
        });
        Ok((Reply::Uploads(ids.collect()), Vec::new()))
    }

    pub(crate) fn end_upload(&self, device: DeviceId, id: Uuid) -> Result<Answer, Denied> {
        let key = records::upload(device, id);
        if let Some(record) = self.record::<UploadRecord>(&key)? {
            let mut state = self.state()?;
            self.end(&mut state, key, &record);
            self.commit(state)?;
        }
        Ok((Reply::Done, Vec::new()))
    }

    /// Ask for the next [`Library::tidy`] at the time of the first name on the
    /// list of what to remove.
    pub(crate) fn wake(&self) -> Result<(), H::Error> {
        let first = self.host.list(LEFT, None, 1)?;
        match first.first().and_then(|(key, _)| records::left_at(key)) {
            Some(at) => self.host.tidy_at(UNIX_EPOCH + Duration::from_millis(at)),
            None => Ok(()),
        }
    }

    /// Remove from the supplier each name on the list whose time has come, and
    /// end each upload that has one of them. A removal that the supplier fails
    /// gets a later time. Fails when the records do: the host then runs it
    /// again later.
    pub async fn tidy(&self) -> Result<(), NotTidied> {
        const DOING: &str = "tidying";
        let listed = self.host.list(LEFT, None, TIDY_TOGETHER);
        let now = self.now_ms();
        let mut tidied = Ok(());
        for (key, _) in self.kept(DOING, listed).map_err(NotTidied::logged)? {
            if records::left_at(&key).is_some_and(|at| at > now) {
                break;
            }
            // The next name goes also when this one fails.
            if let Err(denied) = self.remove_left(key).await {
                tidied = Err(NotTidied::logged(denied));
            }
        }
        tidied?;
        self.kept(DOING, self.wake()).map_err(NotTidied::logged)
    }

    /// Remove what the record at `key` names, unless the record is gone: the
    /// library can have put the object at its path while the supplier removed
    /// another.
    async fn remove_left(&self, key: String) -> Result<(), Denied> {
        let Some(left) = self.record::<LeftRecord>(&key)? else { return Ok(()) };
        let mut state = self.state()?;
        let region = state.library.region;
        if let Some(upload) = &left.upload {
            if let Some(record) = self.record::<UploadRecord>(upload)? {
                state.library.used.remove(record.load());
                state.remove(upload.clone());
                state.put(key.clone(), &LeftRecord { upload: None, ..left.clone() });
                self.commit(state)?;
            }
        }
        // From here on no step puts the name at a path.
        let published =
            self.object(&left.path)?.is_some_and(|object| object.place.is_named(&left.name));
        let bucket = self.bucket(region)?;
        let removed = if published {
            bucket.end_uploads(&left.name).await
        } else {
            bucket.remove(&left.name).await
        };
        let mut state = self.state()?;
        state.remove(key);
        if let Err(error) = removed {
            self.host.failed("removing what is left of an object", &error);
            let failures = left.failures + 1;
            let at = self.now_ms() + TIDY_RETRY * u64::from(failures);
            let later = LeftRecord { upload: None, failures, ..left };
            state.put(records::left(at, &later.name), &later);
        }
        self.commit(state)
    }
}

/// The records failed while the library tidied, which the host's log has.
#[derive(Debug, thiserror::Error)]
#[error("the library's records failed while it removed what is left at the supplier")]
pub struct NotTidied;

impl NotTidied {
    /// Where a request would hear of the failure, the log alone has it.
    fn logged(_: Denied) -> Self {
        Self
    }
}

#[cfg(test)]
#[path = "uploads_tests.rs"]
mod tests;
