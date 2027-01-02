//! What is at each path of a library.

use crate::access::ObjectChange;
use crate::amount::Load;
use crate::caller::{Caller, Need};
use crate::host::{Host, RecordChange};
use crate::library::{Answer, Denied, Library, State};
use crate::protocol::{
    Failed, ObjectNote, RateLimit, Refusal, Reply, ServiceObject, SMALL_OBJECT_LIMIT,
};
use crate::records::{self, LeftRecord, ObjectRecord, Place, UploadRecord, ROSTER};
use crate::roster::NotTheirs;
use coven_crypto::AccessStatement;
use coven_format::membership::MembershipChange;
use coven_format::path::{ObjectPath, ObjectPrefix};
use coven_format::value::StorageTime;
use std::ops::Range;
use uuid::Uuid;

/// An object that is ready to get its path.
pub(crate) struct Ready {
    pub(crate) path: ObjectPath,
    pub(crate) size: u64,
    pub(crate) id: Uuid,
    pub(crate) note: ObjectNote,
    pub(crate) place: Place,
}

impl<H: Host> Library<H> {
    /// Create an object whose bytes came with the request. The supplier stores
    /// a file, and the service itself each other object.
    pub(crate) async fn create(
        &self,
        caller: &Caller,
        author: Option<&AccessStatement>,
        path: ObjectPath,
        note: ObjectNote,
        bytes: &[u8],
    ) -> Result<Answer, Denied> {
        if bytes.len() > SMALL_OBJECT_LIMIT {
            return Err(Refusal::Malformed.into());
        }
        let mut state = self.state()?;
        let size = bytes.len() as u64;
        self.may_come(&state, &path, &note)?;
        if path.object_id().is_some() {
            let device = author.ok_or(Refusal::NotAllowed)?.device;
            let own = path.clone();
            let need = Need::Create(&own, bytes.len());
            let file = (path, note, bytes);
            let created = self.store_file(caller, device, &need, file, |state, author, ready| {
                self.may_come(state, &ready.path, &ready.note)?;
                self.publish(state, author, ready)
            });
            return Ok((Reply::Created(created.await?), Vec::new()));
        }
        self.reserve(&mut state, Load::new(&path, size, false))?;
        state.changes.push(RecordChange::Put(records::content(&path), bytes.to_vec()));
        let ready = Ready { path, size, id: self.host.new_id(), note, place: Place::Here };
        let created = self.publish(&mut state, author, ready)?;
        self.commit(state)?;
        Ok((Reply::Created(created), Vec::new()))
    }

    /// Whether an object can come to `path`: the path is empty, and a slot is
    /// the one after the last that was ever created.
    pub(crate) fn may_come(
        &self,
        state: &State,
        path: &ObjectPath,
        note: &ObjectNote,
    ) -> Result<(), Denied> {
        let slot = path.slot_number();
        let told = match note {
            ObjectNote::Plain => true,
            ObjectNote::Bound => path.object_id().is_some(),
            ObjectNote::Membership(_) => slot.is_some(),
        };
        if !told {
            return Err(Refusal::Malformed.into());
        }
        if let Some(slot) = slot {
            if slot.get() <= state.library.last_slot {
                return Err(Failed::AlreadyExists.into());
            }
            if slot.get() > state.library.last_slot + 1 {
                return Err(Refusal::NotAllowed.into());
            }
        }
        match self.object(path)? {
            Some(_) => Err(Failed::AlreadyExists.into()),
            None => Ok(()),
        }
    }

    /// Count `load`, if the library has room for it.
    pub(crate) fn reserve(&self, state: &mut State, load: Load) -> Result<(), Denied> {
        let library = &mut state.library;
        library.permitted.room(&library.used, load, self.now()).map_err(Failed::Full)?;
        library.used.add(load);
        Ok(())
    }

    /// Put a counted object at its path, which is empty. The entry of a slot
    /// changes the roster in the same step.
    pub(crate) fn publish(
        &self,
        state: &mut State,
        author: Option<&AccessStatement>,
        ready: Ready,
    ) -> Result<ServiceObject, Denied> {
        let Ready { path, size, id, note, place } = ready;
        if let Some(slot) = path.slot_number() {
            state.library.last_slot = slot.get();
            let author = author.ok_or(Refusal::NotAllowed)?;
            if let ObjectNote::Membership(change) = &note {
                self.change_members(state, author, slot.into(), change, &place)?;
            }
            // A device's first slot is the one that registers it.
            if !state.roster.registered(author.device) {
                return Err(Refusal::NotAllowed.into());
            }
        }
        let record = ObjectRecord {
            size,
            stored_at: StorageTime::since_epoch(self.since_epoch()),
            id,
            revision: self.host.new_id(),
            bound: note == ObjectNote::Bound,
            place,
        };
        state.put(records::object(&path), &record);
        Ok(record.told(path))
    }

    /// Apply a change of who belongs to the store, and end the uploads of each
    /// device that it stops, but for the one that brought the slot at `place`.
    fn change_members(
        &self,
        state: &mut State,
        author: &AccessStatement,
        slot: std::num::NonZeroU64,
        change: &MembershipChange,
        place: &Place,
    ) -> Result<(), Denied> {
        let stopped =
            state.roster.apply(author, slot, change).map_err(|NotTheirs| Refusal::NotAllowed)?;
        for device in stopped {
            for (key, upload) in self.uploads_of(device)? {
                if !place.is_named(&upload.name) {
                    self.end(state, key, &upload);
                }
            }
        }
        state.put(ROSTER.to_owned(), &state.roster.clone());
        Ok(())
    }

    /// End an unfinished upload: give its room back, and have what it left at
    /// the supplier removed now.
    pub(crate) fn end(&self, state: &mut State, key: String, upload: &UploadRecord) {
        state.library.used.remove(upload.load());
        state.remove(key);
        state.remove(records::left(upload.expires, &upload.name));
        self.discard(state, upload.path.clone(), &upload.name);
    }

    /// Have whatever is at the supplier under `name` removed now, but for the
    /// object at `path`, if it has that name.
    pub(crate) fn discard(&self, state: &mut State, path: ObjectPath, name: &str) {
        let left = LeftRecord { name: name.to_owned(), path, upload: None, failures: 0 };
        state.put(records::left(self.now_ms(), name), &left);
    }

    /// Replace the object at `path` with one whose bytes came with the request,
    /// if its revision is still `revision`. Each goes where [`Self::create`]
    /// puts such an object.
    pub(crate) async fn replace(
        &self,
        caller: &Caller,
        author: Option<&AccessStatement>,
        path: ObjectPath,
        revision: Uuid,
        bytes: &[u8],
    ) -> Result<Answer, Denied> {
        if bytes.len() > SMALL_OBJECT_LIMIT {
            return Err(Refusal::Malformed.into());
        }
        let ObjectRecord { id, bound, .. } = self.revised(&path, revision)?;
        let note = if bound { ObjectNote::Bound } else { ObjectNote::Plain };
        if path.object_id().is_some() {
            let device = author.ok_or(Refusal::NotAllowed)?.device;
            let own = path.clone();
            let need = Need::Change(ObjectChange::Replace, &own);
            let file = (path, note, bytes);
            let replaced = self.store_file(caller, device, &need, file, |state, _, ready| {
                self.put_in_place(state, revision, ready)
            });
            replaced.await?;
            return Ok((Reply::Done, Vec::new()));
        }
        let mut state = self.state()?;
        let size = bytes.len() as u64;
        let (content, load) = (records::content(&path), Load::new(&path, size, bound));
        let ready = Ready { path, size, id, note, place: Place::Here };
        self.put_in_place(&mut state, revision, ready)?;
        self.reserve(&mut state, load)?;
        state.changes.push(RecordChange::Put(content, bytes.to_vec()));
        self.commit(state)?;
        Ok((Reply::Done, Vec::new()))
    }

    /// What is at `path`, if its revision is still `revision`.
    fn revised(&self, path: &ObjectPath, revision: Uuid) -> Result<ObjectRecord, Denied> {
        let found = self.object(path)?.filter(|found| found.revision == revision);
        found.ok_or(Failed::Conflict.into())
    }

    /// Put an object in the place of the one whose revision is `revision`,
    /// whose id it keeps.
    fn put_in_place(
        &self,
        state: &mut State,
        revision: Uuid,
        Ready { path, size, place, .. }: Ready,
    ) -> Result<ServiceObject, Denied> {
        let previous = self.revised(&path, revision)?;
        self.forget(state, &path, &previous);
        let record = ObjectRecord {
            size,
            stored_at: StorageTime::since_epoch(self.since_epoch()),
            revision: self.host.new_id(),
            place,
            ..previous
        };
        state.put(records::object(&path), &record);
        Ok(record.told(path))
    }

    /// Take an object off its path.
    fn forget(&self, state: &mut State, path: &ObjectPath, object: &ObjectRecord) {
        state.library.used.remove(object.load(path));
        state.remove(records::object(path));
        match &object.place {
            Place::Here => state.remove(records::content(path)),
            Place::Supplier { name, .. } => self.discard(state, path.clone(), name),
        }
    }

    pub(crate) fn status(&self, path: ObjectPath) -> Result<Answer, Denied> {
        let found = self.object(&path)?;
        Ok((Reply::Status(found.map(|record| record.told(path))), Vec::new()))
    }

    pub(crate) async fn read(
        &self,
        path: ObjectPath,
        range: Option<(u64, u64)>,
    ) -> Result<Answer, Denied> {
        let record = self.object(&path)?.ok_or(Failed::NotFound)?;
        let range = range.map(|(start, end)| start..end);
        if range.as_ref().is_some_and(|range| range.is_empty() || range.end > record.size) {
            return Err(Failed::InvalidRange.into());
        }
        let library = self.state()?.library;
        let small = record.size <= SMALL_OBJECT_LIMIT as u64;
        let (name, version) = match &record.place {
            Place::Here => {
                let bytes = self.content(&path)?;
                return Ok((Reply::Reading(record.told(path)), within(bytes, range)));
            }
            Place::Supplier { name, version } if small => {
                let found = self.bucket(library.region)?.get(name, version).await;
                // It was deleted while the supplier worked.
                let bytes = self.supplied("reading an object", found)?.ok_or(Failed::NotFound)?;
                return Ok((Reply::Reading(record.told(path)), within(bytes, range)));
            }
            Place::Supplier { name, version } => (name, version),
        };
        let Range { start, end } = range.unwrap_or(0..record.size);
        let end = end.min(start + self.settings.link_bytes);
        self.take(RateLimit::Downloads, end - start, &library)?;
        let url = self
            .bucket(library.region)?
            .read_link(name, version, start..end)
            .map_err(|error| self.unavailable("signing a download", &error))?;
        Ok((Reply::ReadAt { object: record.told(path), url, range: (start, end) }, Vec::new()))
    }

    pub(crate) fn list(
        &self,
        prefix: &ObjectPrefix,
        after: Option<&ObjectPath>,
    ) -> Result<Answer, Denied> {
        let (prefix, after) = (records::objects(prefix), after.map(records::object));
        // One more than a page says whether another follows.
        let page = self.settings.listing_page;
        let listed = self.host.list(&prefix, after.as_deref(), page + 1);
        let listed = self.kept("listing objects", listed)?;
        let more = listed.len() > page;
        let objects = listed
            .into_iter()
            .take(page)
            .map(|(key, record)| {
                let path = key.strip_prefix("object/").expect("the listing's prefix");
                let path = ObjectPath::parse(path)
                    .map_err(|error| self.unavailable("reading a listed path", &error))?;
                let record: ObjectRecord = serde_json::from_slice(&record)
                    .map_err(|error| self.unavailable("reading a listed object", &error))?;
                Ok(record.told(path))
            })
            .collect::<Result<_, Denied>>()?;
        Ok((Reply::Listed { objects, more }, Vec::new()))
    }

    pub(crate) fn delete(&self, path: &ObjectPath) -> Result<Answer, Denied> {
        let mut state = self.state()?;
        if let Some(record) = self.object(path)? {
            self.forget(&mut state, path, &record);
            self.commit(state)?;
        }
        Ok((Reply::Done, Vec::new()))
    }
}

/// The bytes of `range`, or each where there is none.
fn within(bytes: Vec<u8>, range: Option<Range<u64>>) -> Vec<u8> {
    match range {
        Some(range) => bytes[range.start as usize..range.end as usize].to_vec(),
        None => bytes,
    }
}
