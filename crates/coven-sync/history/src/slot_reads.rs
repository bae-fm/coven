//! Consecutive slots read in order, several requests ahead of the reader once
//! slots keep arriving (§21.1).

use crate::SequenceHistory;
use coven_merge::SlotRange;
use coven_sync_base::{object_input::ObjectInput, SyncError};
use futures_util::{stream::FuturesOrdered, StreamExt};
use std::{collections::VecDeque, future::Future, pin::Pin};

/// The most slot reads in flight at once. They don't count against the
/// app's download limit, which is for files (api.md E5): an installation
/// reads the sequence in one place at a time, so this bounds them alone.
const AHEAD: usize = 16;

/// A slot's bytes, and whether they came from the provider.
type SlotReply = Result<(Option<ObjectInput>, bool), SyncError>;

type SlotRead<'a> = Pin<Box<dyn Future<Output = SlotReply> + Send + 'a>>;

/// Reads the slots of a range in order.
/// It starts with one read, so a quiet pass sends only the one miss, and a
/// pass that finds one new slot only the miss after it. From the second
/// slot the provider sends, it doubles the reads in flight with each, up to
/// `AHEAD` (16); slots this device already holds don't widen it. So reading a
/// long history waits for one round trip per `AHEAD` slots rather than one
/// per slot, and past the end it sends at most `AHEAD - 1` reads whose slots
/// are absent. Dropping it cancels the reads still in flight; what they
/// received stays retained for the next read of the slot.
///
/// The reads in flight move only inside `next` and `beside`. One left
/// unpolled can be handed a lock, such as the one a token refresh takes,
/// and keep it from every later request. So a caller about to send another
/// request drops this first, or sends the request through `beside`.
pub struct SlotReads<'a> {
    sync: &'a SequenceHistory,
    /// The slots still to send a read for.
    requested: SlotRange,
    ahead: usize,
    /// Whether the provider has sent a slot yet: the first leaves the
    /// window at one read.
    sent_one: bool,
    reads: FuturesOrdered<SlotRead<'a>>,
    /// The replies that came in beside other work, in slot order. Their
    /// slots come before those of `reads`.
    replies: VecDeque<SlotReply>,
}

impl<'a> SlotReads<'a> {
    /// The reads of `slots` from `sync`'s storage, which start as the first is polled.
    pub fn new(sync: &'a SequenceHistory, slots: SlotRange) -> Self {
        Self {
            sync,
            requested: slots,
            ahead: 1,
            sent_one: false,
            reads: FuturesOrdered::new(),
            replies: VecDeque::new(),
        }
    }

    /// The next slot in order, None once it is absent or past the range.
    pub async fn next(&mut self) -> Result<Option<ObjectInput>, SyncError> {
        while self.replies.len() + self.reads.len() < self.ahead {
            let Some(slot) = self.requested.next() else {
                break;
            };
            let sync = self.sync;
            self.reads.push_back(Box::pin(async move {
                let path = sync.path(slot);
                match sync.held_slot(&path).await? {
                    Some(input) => Ok((Some(input), false)),
                    None => Ok((sync.read_slot(&path).await?, true)),
                }
            }));
        }
        let reply = match self.replies.pop_front() {
            Some(reply) => reply,
            None => match self.reads.next().await {
                Some(reply) => reply,
                None => return Ok(None),
            },
        };
        let (input, sent) = reply?;
        if sent && input.is_some() {
            if self.sent_one {
                self.ahead = (self.ahead * 2).min(AHEAD);
            }
            self.sent_one = true;
        }
        Ok(input)
    }

    /// Run `work` while the reads in flight go on, keeping their replies for
    /// `next`. It starts no read.
    pub async fn beside<T>(&mut self, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        loop {
            tokio::select! {
                done = &mut work => return done,
                Some(reply) = self.reads.next(), if !self.reads.is_empty() => {
                    self.replies.push_back(reply);
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "slot_reads_tests.rs"]
mod tests;
