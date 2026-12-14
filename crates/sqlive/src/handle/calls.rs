//! Which of a handle's calls a bug that fails it belongs to (E15): the call
//! its own work ran in returns it, and any other goes to the handle's bug
//! sink.

use super::{Failure, Handle};
use panic_as_error::Bug;
use std::{cell::RefCell, sync::Arc};

thread_local! {
    /// The handle's call this thread runs, if any, and the bug its own work
    /// failed that handle with (E15).
    // Clippy asks for a `const` initializer this already has where the
    // target has no native thread locals, as Android: std builds those
    // from a function, which the lint reads as the initializer.
    #[cfg_attr(target_os = "android", allow(clippy::missing_const_for_thread_local))]
    static CALL: RefCell<Option<Call>> = const { RefCell::new(None) };
}

/// One of a handle's calls running on this thread.
struct Call {
    /// The handle the call is on, by its state's address.
    handle: usize,
    /// The first bug the call's work failed the handle with, which the call
    /// returns as its own.
    bug: Option<Bug>,
}

impl<F: Clone + Send + Sync + 'static> Handle<F> {
    /// Fail the handle with `bug`, a panic in work that may have held its
    /// state or a fault a drop found in it. The handle fails with this bug,
    /// not the one a poisoned lock would name. The bug goes to one
    /// reporter: the handle's call this thread runs, which returns it as
    /// its own (`calling`), or the handle's bug sink, outside such a call or
    /// once the call has a bug of its own already (E15).
    pub fn fail_with_bug(&self, bug: Bug) {
        {
            let mut state = self.state.lock().unwrap_or_else(|poisoned| {
                self.state.clear_poison();
                poisoned.into_inner()
            });
            state.fail(Failure::Bug(bug.clone()));
        }
        let handle = self.id();
        // A drop as this thread ends finds its locals gone: no call runs.
        let unclaimed = CALL
            .try_with(|call| match call.borrow_mut().as_mut() {
                Some(call) if call.handle == handle && call.bug.is_none() => {
                    call.bug = Some(bug.clone());
                    None
                }
                _ => Some(bug.clone()),
            })
            .unwrap_or(Some(bug));
        if let Some(bug) = unclaimed {
            self.report(&bug);
        }
    }

    /// Run `call`, one of this handle's calls, on this thread. Beside its
    /// result comes the bug its own work failed the handle with, if any,
    /// which the call returns as its own (E15). A call that unwinds leaves
    /// that bug to the sink: its panic is the call's bug then. A call made
    /// inside another on the same handle is part of it, and leaves its bug
    /// to the outer one, which the app hears from.
    pub fn calling<R>(&self, call: impl FnOnce() -> R) -> (R, Option<Bug>) {
        let handle = self.id();
        if CALL
            .with(|running| running.borrow().as_ref().is_some_and(|outer| outer.handle == handle))
        {
            return (call(), None);
        }
        let outer = CALL.with(|running| running.replace(Some(Call { handle, bug: None })));
        let scope = CallScope { outer, observer: self };
        let result = call();
        let bug =
            CALL.with(|running| running.borrow_mut().as_mut().and_then(|call| call.bug.take()));
        drop(scope);
        (result, bug)
    }

    /// Hand `bug`, which no call returns, to the handle's bug sink (E15).
    pub fn report(&self, bug: &Bug) {
        panic_as_error::report(self.bugs.as_ref(), bug);
    }

    /// This handle, as `CALL` names it.
    fn id(&self) -> usize {
        Arc::as_ptr(&self.state) as usize
    }
}

/// One of a handle's calls running on a thread (`Handle::calling`), which
/// restores the call it runs inside, if any, as it ends.
struct CallScope<'a, F: Clone + Send + Sync + 'static> {
    outer: Option<Call>,
    observer: &'a Handle<F>,
}

impl<F: Clone + Send + Sync + 'static> Drop for CallScope<'_, F> {
    fn drop(&mut self) {
        let ended = CALL.with(|call| call.replace(self.outer.take()));
        if let Some(bug) = ended.and_then(|ended| ended.bug) {
            self.observer.report(&bug);
        }
    }
}
