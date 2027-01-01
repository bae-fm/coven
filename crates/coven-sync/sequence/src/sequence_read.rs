//! Read forward: the slots after the applied prefix, until one is missing,
//! then the floor, before applying any of them (§6.1, §6.2).

use crate::{Sequence, SlotReading};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{LoadStep, PassMove, PassProgress, SlotContent};
use coven_foundation::{id_source::CircleId, progress::ProgressReport};
use coven_merge::{Audience, Slot, SlotRange};
use coven_sync_base::{PendingRecord, Refusal, SequenceStatus, SyncError};
use coven_sync_history::{next_slot, Session, SlotReads};
use coven_sync_objects::slot_object;

/// A stuck circle whose parts the reader consumes unopened, from its stop
/// through the slot that takes this member out of the circle: the scan for
/// the key met that slot before any copy of the key, so the member never
/// reads those parts, and they go at that slot anyway (§12.1, §15.6, §15.9).
struct Skip {
    circle: CircleId,
    through: Slot,
}

impl Skip {
    /// Whether the reader consumes `audience`'s part of slot `slot` unopened.
    fn covers(&self, audience: &Audience, slot: Slot) -> bool {
        *audience == Audience::Circle(self.circle) && slot <= self.through
    }
}

impl Sequence {
    /// The front of every pass: begin it, read forward, check admission,
    /// settle the open work, resume rebuilds, then send the queue captured at
    /// the start and settle that send. Returns the keyring and the member the
    /// parts after the reads run with.
    pub async fn read_and_send(
        &self,
        session: &mut Session,
    ) -> Result<(StoreKeyring, MemberIdentity), SyncError> {
        let history = &self.history;
        let (member, queued) = history.begin_pass().await?;
        let mut ring = self.ring(session, &member).await?;
        self.read_forward(session, &mut ring, &member).await?;
        history.check_admitted(session, &member).await?;
        self.settle_open(session, &mut ring, &member).await?;
        history.resume_rebuilds(session, &ring, &member).await?;
        if let Some(queued) = &queued {
            let sent = self.send_writes(session, &mut ring, &member, queued.through()).await;
            history.settle_send(session, &member, queued, sent).await?;
        }
        Ok((ring, member))
    }

    /// Exponential existence checks bracket the end; binary checks narrow it.
    /// These observations never supply data or advance the applied prefix.
    pub(super) async fn locate_end(&self, start: u64) -> Result<u64, SyncError> {
        let mut low = start;
        let mut step = 1u64;
        let high = loop {
            let Some(probe) = start.checked_add(step).and_then(Slot::new) else {
                break u64::MAX;
            };
            if self.storage.status(&self.history.path(probe)).await?.is_none() {
                break probe.get();
            }
            low = probe.get();
            let Some(next_step) = step.checked_mul(2) else {
                break u64::MAX;
            };
            step = next_step;
        };
        let mut high = high;
        while high - low > 1 {
            // Between `low` and `high` the probe is past 0.
            let middle = Slot::new(low + (high - low) / 2).expect("a probe past low is positive");
            if self.storage.status(&self.history.path(middle)).await?.is_some() {
                low = middle.get();
            } else {
                high = middle.get();
            }
        }
        Ok(low)
    }

    /// Read the slots after the applied one, then the floor, and apply them.
    pub async fn read_forward(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        self.read_forward_reporting(session, ring, member, None).await
    }

    /// Read forward, reporting loading's steps to `progress` when given: a
    /// new installation's floor snapshots and their install, then the slots
    /// after them. Reporting finds the end of those slots before reading
    /// them, so the Reading step has a total (§13.4).
    pub(crate) async fn read_forward_reporting(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        mut progress: Option<&mut ProgressReport<LoadStep>>,
    ) -> Result<(), SyncError> {
        if let SequenceStatus::Stopped(_) = self.state.status() {
            return self.state.check();
        }
        self.resume_reload(session, ring, member).await?;
        if let Some(record) = session.blocked() {
            if !self.database.pending_can_retry::<PendingRecord>(record.subject.clone()).await? {
                return Err(SyncError::Pending(Box::new(record.clone())));
            }
        }
        // A new installation starts from the floor's snapshots whenever a
        // floor exists, even while `first` is still slot 1 (§16.4).
        if session.through() == 0 {
            let floor = self.history.read_floor(session.floor(), ring, member).await?;
            if let Some(floor) = floor {
                self.history
                    .reload_floor(session, floor, ring, member, progress.as_deref_mut())
                    .await?;
            }
        }
        let mut skips: Vec<Skip> = Vec::new();
        loop {
            let first = next_slot(session.through())?;
            let mut next = first;
            let mut known_end = session.through();
            // Whether `known_end` is the last slot, as found by looking, so
            // that the slots read and applied count towards it.
            let mut located = false;
            // Slots read so far, out of the end known so far, for the
            // Reading step.
            let mut reading = SlotStep::new(LoadStep::Reading, session.through());
            if let Some(progress) = progress.as_deref_mut() {
                known_end = self.locate_end(session.through()).await?;
                located = true;
                reading.count(progress, session.through(), known_end);
            }
            let mut virtual_history = session.history().clone();
            let mut tentative_ring = ring.clone();
            let mut slots = Vec::new();
            let mut failure = None;
            let mut timing = SlotReading::new(self.clock.elapsed());
            let floor = loop {
                let mut reads = SlotReads::new(&self.history, SlotRange::new(next, u64::MAX));
                loop {
                    let path = self.history.path(next);
                    let fetching = self.clock.elapsed();
                    let fetched = reads.next().await;
                    timing.fetched(self.clock.elapsed() - fetching, &fetched);
                    let input = match fetched {
                        // A slot read moves data: the sync state shows the
                        // pass syncing (§19.1).
                        Ok(Some(input)) => {
                            self.state.moved(PassMove::Read);
                            input
                        }
                        Ok(None) => {
                            if next.get() <= known_end {
                                failure = Some((
                                    next,
                                    coven_sync_base::write_object::damaged(
                                        &path,
                                        Refusal::Parse { cause: None },
                                    ),
                                ));
                            }
                            break;
                        }
                        Err(error) => {
                            failure = Some((next, error));
                            break;
                        }
                    };
                    let opening = self.clock.elapsed();
                    let received = slot_object::open(
                        input.local_bytes().await?,
                        &path,
                        &tentative_ring,
                        &virtual_history,
                        |audience| {
                            coven_sync_base::effects::belongs(
                                &virtual_history.state,
                                audience,
                                &member.member(),
                            ) && !skips.iter().any(|skip| skip.covers(audience, next))
                        },
                    );
                    timing.opening += self.clock.elapsed() - opening;
                    let received = match received {
                        Ok(slot) => slot,
                        Err(error) => {
                            failure = Some((next, error));
                            break;
                        }
                    };
                    if let Err(error) = self.history.check_copy(&received, &path).await {
                        failure = Some((next, error));
                        break;
                    }
                    let metadata = !received.writes();
                    let incoming = virtual_history.consume(received, member.member());
                    if let Err(error) = virtual_history.acquire(&mut tentative_ring, member) {
                        failure = Some((next, error));
                        break;
                    }
                    slots.push((incoming, metadata.then(|| virtual_history.clone()), input));
                    known_end = known_end.max(next.get());
                    if slots.len() == 32 {
                        let locating = self.clock.elapsed();
                        known_end = reads.beside(self.locate_end(next.get())).await?;
                        located = true;
                        timing.locating += self.clock.elapsed() - locating;
                    }
                    self.database.pass_progress().report(located.then(|| PassProgress::Reading {
                        read: slots.len() as u64,
                        applied: 0,
                        total: known_end - (first.get() - 1),
                    }));
                    if let Some(progress) = progress.as_deref_mut() {
                        reading.count(progress, next.get(), known_end);
                    }
                    next = next_slot(next.get())?;
                }
                // Cancel the reads past the stop: one left unpolled can be
                // given a lock that the floor read waits for.
                drop(reads);
                // The final floor observation follows every input read. A
                // floor written after the ending miss may name new slots: read
                // them before deciding that a hole or signer is missing.
                let reading_floor = self.clock.elapsed();
                let floor =
                    self.history.read_floor(session.floor(), &mut tentative_ring, member).await?;
                timing.floor += self.clock.elapsed() - reading_floor;
                if floor.as_ref().is_some_and(|floor| floor.header.first > first) {
                    break floor;
                }
                if failure.is_none()
                    && floor.as_ref().is_some_and(|floor| floor.header.at >= next.get())
                {
                    known_end = floor.as_ref().expect("observed floor").header.at;
                    if let Some(progress) = progress.as_deref_mut() {
                        reading.count(progress, next.get() - 1, known_end);
                    }
                    continue;
                }
                // Checking the floor reads the history through its `at`. A
                // stop at or below `at` leaves that history unread: the floor
                // stays unchecked, and the stop is reported (§6.1, §6.2).
                if let Some(floor) = floor.as_ref().filter(|floor| {
                    floor.header.at < next.get() && session.checked_floor() != Some(floor.object())
                }) {
                    self.history
                        .authenticate_floor(floor, &virtual_history, &mut tentative_ring, member)
                        .await?;
                    session.checked(floor.object().clone());
                }
                break floor;
            };
            if floor.as_ref().is_some_and(|floor| floor.header.first > first) {
                for (_, _, input) in slots {
                    input.release().await?;
                }
                // What was read went stale: loading starts over from the
                // newer floor's snapshots.
                if let Some(progress) = progress.as_deref_mut() {
                    progress.restart();
                }
                self.database.pass_progress().report(None);
                self.history
                    .reload_floor(
                        session,
                        floor.expect("floor passed first"),
                        ring,
                        member,
                        progress.as_deref_mut(),
                    )
                    .await?;
                continue;
            }
            // A failed keychain change fails this pass before any of its
            // slots applies; it is not a fault of the slot, so nothing blocks.
            self.history.follow_person_entries(session.history(), &virtual_history, member)?;
            // The slots before the stop apply under the floor's first kept
            // slot; the session keeps the last floor it checked.
            if floor.as_ref().is_none_or(|floor| floor.header.at < next.get()) {
                self.history.found_floor(session, floor);
            }
            let applying = self.clock.elapsed();
            let count = slots.len();
            if let Some(progress) = progress.as_deref_mut().filter(|_| count > 0) {
                progress.begin(LoadStep::Applying, count as u64);
            }
            let writes: usize = slots
                .iter()
                .map(|(incoming, _, _)| match &incoming.content {
                    SlotContent::Writes { writes, .. } => writes.len(),
                    _ => 0,
                })
                .sum();
            for (done, (incoming, history, input)) in slots.into_iter().enumerate() {
                let at = incoming.slot;
                if let Err(error) = self
                    .history
                    .apply(
                        session,
                        incoming,
                        history.unwrap_or_else(|| session.history().clone()),
                        &tentative_ring,
                        member,
                    )
                    .await
                {
                    // A local failure that clears by itself, such as a locked
                    // keychain, fails only this pass; the next one applies
                    // the slot again (§19.1).
                    if error.local_failure_clears_by_itself() {
                        return Err(error);
                    }
                    return Err(self.history.block(session, at, error).await);
                }
                input.release().await?;
                if located {
                    self.database.pass_progress().report(Some(PassProgress::Reading {
                        read: count as u64,
                        applied: done as u64 + 1,
                        total: known_end - (first.get() - 1),
                    }));
                }
                if let Some(progress) = progress.as_deref_mut() {
                    progress.advance();
                }
            }
            if count > 0 {
                timing.log(count, writes, applying, self.clock.elapsed());
            }
            *ring = tentative_ring;
            // Slots past one that replaced or removed this member's pair are
            // no longer this installation's to read: a later slot it can't
            // open, under a key rotated since, would otherwise hide why it
            // stopped (§13.1).
            if failure.is_some() || next.get() <= known_end {
                self.check_left(session, member)?;
            }
            if let Some((slot, error)) = failure {
                // A failed slot read supplies no bytes to apply, and a local
                // failure says nothing about the slot. A failure during
                // application, including its required reload, blocks.
                if matches!(error, SyncError::Storage(_)) || error.local_failure_clears_by_itself()
                {
                    return Err(error);
                }
                // A circle key with no copy below the slot that needs it may
                // have one above: reading in order never gets there, so scan
                // ahead for it. The key's introduction applied below the
                // slot, so its commitment checks the copy (§5.4, §12.1).
                // The scan also looks for a slot that takes this member out of
                // the circle; met before any copy, the reader skips the
                // circle's parts up to it (§12.1, §15.6).
                if let SyncError::KeyUnavailable { key, .. } = error {
                    if let Some((circle, hash)) = session.history().circle_commitment(key) {
                        let found = self
                            .history
                            .scan_for_stuck_key(
                                session,
                                member,
                                next_slot(slot.get())?,
                                circle,
                                key,
                                &hash,
                            )
                            .await?;
                        let copy_at = found.as_ref().map(|(at, _)| *at);
                        if let Some(through) = self
                            .taken_out(session, ring, member, slot, circle, copy_at, &skips)
                            .await?
                        {
                            skips.push(Skip { circle, through });
                            continue;
                        }
                        if let Some((_, found)) = found {
                            found.insert(ring)?;
                            self.keys.persist(ring)?;
                            continue;
                        }
                    }
                }
                return Err(self.history.block(session, slot, error).await);
            }
            if next.get() <= known_end {
                let error = coven_sync_base::write_object::damaged(
                    &self.history.path(next),
                    Refusal::Parse { cause: None },
                );
                return Err(self.history.block(session, next, error).await);
            }
            session.resumed();
            self.history.check_binding(session, member)?;
            self.state.set(SequenceStatus::Synced { through: session.through() });
            return Ok(());
        }
    }

    /// The slot, from the stop `stop` on and below `before`, that takes this
    /// member out of `circle`, which the stop's part needs a key of: the
    /// slots read in order from the applied history, with `circle`'s parts
    /// and those `skips` covers consumed unopened, until this member no
    /// longer reads the circle.
    /// Nothing is applied. A slot that can't be read or opened, or the
    /// sequence's end, ends the look with no such slot, and the reader stays
    /// stopped.
    async fn taken_out(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        stop: Slot,
        circle: CircleId,
        before: Option<Slot>,
        skips: &[Skip],
    ) -> Result<Option<Slot>, SyncError> {
        let me = member.member();
        let stuck = Audience::Circle(circle);
        let mut history = session.history().clone();
        let mut ring = ring.clone();
        let mut next = stop;
        let mut reads = SlotReads::new(&self.history, SlotRange::new(next, u64::MAX));
        while before.is_none_or(|before| next < before) {
            let Some(input) = reads.next().await? else {
                return Ok(None);
            };
            let received = slot_object::open(
                input.local_bytes().await?,
                &self.history.path(next),
                &ring,
                &history,
                |audience| {
                    *audience != stuck
                        && !skips.iter().any(|skip| skip.covers(audience, next))
                        && coven_sync_base::effects::belongs(&history.state, audience, &me)
                },
            );
            input.release().await?;
            let received = match received {
                Ok(received) => received,
                Err(error) => {
                    tracing::warn!(
                        slot = next.get(),
                        "the look for a slot taking this member out of a stuck circle stops \
                         at a slot it can't open: {error}"
                    );
                    return Ok(None);
                }
            };
            history.consume(received, me);
            if let Err(error) = history.acquire(&mut ring, member) {
                tracing::warn!(
                    slot = next.get(),
                    "the look for a slot taking this member out of a stuck circle stops at \
                     a key copy it can't open: {error}"
                );
                return Ok(None);
            }
            if !coven_sync_base::effects::belongs(&history.state, &stuck, &me) {
                return Ok(Some(next));
            }
            next = next_slot(next.get())?;
        }
        Ok(None)
    }
}

/// A step counted in slots, Reading or FindingKeys: the slots passed since
/// it began, out of the end of the sequence known so far. The step begins
/// once there is a slot to count, and its total grows as later slots turn up
/// (§13.4).
pub(super) struct SlotStep {
    step: LoadStep,
    /// The slot before the step's first.
    after: u64,
    total: u64,
}

impl SlotStep {
    /// The step `step`, counting the slots after `after`.
    pub(crate) fn new(step: LoadStep, after: u64) -> Self {
        Self { step, after, total: 0 }
    }

    /// The slots through `at` are passed, and the sequence is known to
    /// reach `end`.
    pub(super) fn count(&mut self, progress: &mut ProgressReport<LoadStep>, at: u64, end: u64) {
        let passed = at.saturating_sub(self.after);
        let total = self.total.max(passed).max(end.saturating_sub(self.after));
        if self.total == 0 && total > 0 {
            progress.begin(self.step.clone(), total);
        } else if total > self.total {
            progress.grow(total);
        }
        self.total = total;
        if passed > 0 {
            progress.done(passed);
        }
    }
}

#[cfg(test)]
#[path = "sequence_read_tests.rs"]
mod tests;
