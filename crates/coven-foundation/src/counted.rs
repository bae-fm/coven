//! Counts that others wait for and read: how often something happened, as one
//! owner raises it, and how much of some work is under way.

use tokio::sync::watch;

/// How often something happened, as its owner counts it.
#[derive(Debug)]
pub struct Count(watch::Sender<u64>);

impl Count {
    /// Nothing happened yet.
    #[allow(clippy::new_without_default, reason = "an owner says where its count starts")]
    pub fn new() -> Self {
        Self(watch::channel(0).0)
    }

    /// Count one more.
    pub fn raise(&self) {
        self.raise_with(|_| ());
    }

    /// Count one more, and have `noted` do what has to be done before anyone
    /// hears of the new count, which it is given.
    pub fn raise_with<T>(&self, noted: impl FnOnce(u64) -> T) -> T {
        let mut done = None;
        self.0.send_modify(|count| {
            *count += 1;
            done = Some(noted(*count));
        });
        done.expect("a change of the count runs once")
    }

    /// The count so far.
    pub fn count(&self) -> u64 {
        self.count_with(|count| count)
    }

    /// Give `read` the count so far, which doesn't move while it runs.
    pub fn count_with<T>(&self, read: impl FnOnce(u64) -> T) -> T {
        read(*self.0.borrow())
    }

    /// Hear the count move.
    pub fn watch(&self) -> CountWatch {
        CountWatch(self.0.subscribe())
    }
}

/// Hears a [`Count`] move.
#[derive(Clone, Debug)]
pub struct CountWatch(watch::Receiver<u64>);

impl CountWatch {
    /// Resolves once the count moves again; an error once its owner is gone.
    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.0.changed().await
    }

    /// Count what moved so far as heard: `changed` then waits for more.
    pub fn read(&mut self) {
        self.0.mark_unchanged();
    }
}

/// How much of one kind of work is under way. Clones share the count.
#[derive(Clone, Debug)]
pub struct UnderWay(watch::Sender<usize>);

impl UnderWay {
    /// None yet.
    #[allow(clippy::new_without_default, reason = "an owner says where its count starts")]
    pub fn new() -> Self {
        Self(watch::Sender::new(0))
    }

    /// Count one piece of the work until the returned guard drops.
    pub fn begin(&self) -> Working {
        self.0.send_modify(|count| *count += 1);
        Working(self.clone())
    }

    /// Resolves once none is under way.
    pub async fn done(&self) {
        let mut count = self.0.subscribe();
        // `self` keeps the sender, so the wait ends only with the count.
        let _ended = count.wait_for(|count| *count == 0).await;
    }
}

/// One piece of work that an [`UnderWay`] counts.
#[derive(Debug)]
pub struct Working(UnderWay);

impl Drop for Working {
    fn drop(&mut self) {
        self.0 .0.send_modify(|count| *count -= 1);
    }
}
