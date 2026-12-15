use super::expire;
use crate::test_support::*;
use crate::*;
use coven_database::{operation_kind, DbError};
use coven_foundation::clock::Clock;
use coven_foundation::clock::HANG_GUARD;
use coven_sync_base::*;
use std::sync::Arc;

/// A wall clock a person sets by hand, as on a phone: its elapsed time and
/// its sleeps never move, and its wall waits are the shared clock's. It
/// tells the instant of each wall wait it is handed.
struct HandSetClock(
    Arc<coven_foundation::clock::FixedClock>,
    tokio::sync::watch::Sender<Vec<std::time::SystemTime>>,
);

impl Clock for HandSetClock {
    fn now(&self) -> std::time::SystemTime {
        self.0.now()
    }
    fn elapsed(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn deadline(
        &self,
        _duration: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(std::future::pending())
    }
    fn sleep_until(
        &self,
        at: std::time::SystemTime,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<(), coven_foundation::clock::WallTimerError>>
                + Send,
        >,
    > {
        self.1.send_modify(|armed| armed.push(at));
        self.0.sleep_until(at)
    }
}

/// Ana sets her phone's clock by hand while an invite is open, with no time
/// passing. The handle wakes when the wall clock reaches the invite's
/// expiry, however it gets there: set back a day, then forward to a second
/// before the expiry, the invite stays open; set to its expiry, the handle
/// ends it at once (§13.2).
#[tokio::test]
async fn the_expiry_wake_follows_a_clock_set_by_hand() {
    use std::time::Duration;
    let group = InvitesGroup::shared();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let invite = invite(&ana).await;
    let (armed, mut arming) = tokio::sync::watch::channel(Vec::new());
    let expiry = InviteExpiry::start(
        ana.invites.history.database.clone(),
        Arc::new(HandSetClock(group.clock.clone(), armed)),
        ana.invites.history.waits.clone(),
        ana.invites.history.state.clone(),
    );
    let mut open: coven_database::LiveQuery<_, coven_database::DbError> =
        ana.invites.history.database.subscribe(Invite::live()).process(|invites| Ok(invites.len()));
    assert_eq!(open.next_inline().await.unwrap().unwrap(), 1);
    // The handle waits for the wall clock to reach the expiry; only a setting
    // at or past it ends that wait.
    tokio::time::timeout(HANG_GUARD, arming.wait_for(|armed| armed.contains(&invite.expires_at)))
        .await
        .expect("the handle waits for the invite's expiry")
        .unwrap();
    group.clock.set(group.clock.now() - Duration::from_secs(86_400));
    group.clock.set(invite.expires_at - Duration::from_secs(1));
    group.clock.set(invite.expires_at);
    let ended = tokio::time::timeout(HANG_GUARD, open.next_inline()).await;
    assert_eq!(ended.expect("the handle woke at the expiry").unwrap().unwrap(), 0);
    expiry.close().await;
    ana.invites.history.database.close().await.unwrap();
}

/// A clock that can't wait for an open invite's expiry fails the handle
/// with its cause, rather than leave the invite open past its lifetime
/// (§13.2).
#[tokio::test]
async fn a_clock_that_cant_wait_for_an_expiry_fails_the_handle() {
    let group = InvitesGroup::shared();
    let ana = group.device(1).await;
    group.create(&ana).await;
    invite(&ana).await;
    let now = group.clock.now();
    let expiry = InviteExpiry::start(
        ana.invites.history.database.clone(),
        Arc::new(coven_foundation::clock::ClosureClock(move || now)),
        ana.invites.history.waits.clone(),
        ana.invites.history.state.clone(),
    );
    let mut open =
        ana.invites.history.database.subscribe(Invite::live()).process(|invites| Ok(invites.len()));
    let failure = loop {
        match open.next_inline().await.expect("the live query reports the failure") {
            Ok(_) => continue,
            Err(error) => break error,
        }
    };
    assert!(matches!(failure, DbError::WallTimer(_)), "{failure:?}");
    let read = ana.invites.history.database.read(Invite::list).await;
    assert!(matches!(read, Err(DbError::WallTimer(_))), "{read:?}");
    expiry.close().await;
    ana.invites.history.database.close().await.unwrap();
}

/// Ana's invite expires while a pass is looking for its request. The pass
/// read the invite before the expiry ended it, and finds no request: that
/// finding belongs to a step the invite has left, so it records no wait over
/// the expiry, and the next pass finishes the ended invite (§13.2, §11.4).
#[tokio::test]
async fn a_pass_under_way_records_nothing_over_an_expiry() {
    let group = InvitesGroup::shared();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let invite = invite(&ana).await;
    let operation =
        ana.database().first_operation(operation_kind::INVITE).await.unwrap().unwrap().id;
    let (observed, read) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    ana.storage.hold_next_read(request_path(&invite), observed, held).await;
    let expire = async {
        read.await.unwrap();
        group.clock.set(invite.expires_at);
        let (waits, state) = (&ana.invites.history.waits, &ana.invites.history.state);
        expire(&ana.invites.history.database, group.clock.now(), waits, state).await.unwrap();
        resume.send(()).unwrap();
    };
    let (passed, ()) = tokio::join!(ana.invites.pass(), expire);
    passed.unwrap();
    assert!(listed(&ana).await.is_empty());
    assert!(ana.database().operation_pending::<PendingRecord>(operation).await.unwrap().is_none());
    assert!(ana
        .database()
        .retry_wait(coven_database::RetrySubject::Operation(operation))
        .await
        .unwrap()
        .is_none());
    ana.invites.pass().await.unwrap();
    assert!(ana.database().operation(operation).await.unwrap().is_none());
    ana.database().close().await.unwrap();
}

/// Ana declines Carol's request a moment before the invite's expiry, and
/// no pass has run since. The decline ended the invite, so the expiry at
/// its time finds it no longer open and writes nothing over the decline's
/// work (§13.2).
#[tokio::test]
async fn an_expiry_after_a_decision_writes_nothing() {
    let group = InvitesGroup::shared();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let invite = invite(&ana).await;
    let carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    let request = requests(&ana).await.remove(0);
    let steps = ana.invites.operation_steps();
    ana.invites
        .history
        .database
        .write_as(move |sql| steps.decline_join_request(&sql, &request))
        .await
        .unwrap();
    let declined = ana.database().first_operation(operation_kind::INVITE).await.unwrap().unwrap();
    group.clock.set(invite.expires_at);
    let (waits, state) = (&ana.invites.history.waits, &ana.invites.history.state);
    let next =
        expire(&ana.invites.history.database, group.clock.now(), waits, state).await.unwrap();
    assert_eq!(next, None);
    let after = ana.database().first_operation(operation_kind::INVITE).await.unwrap().unwrap();
    assert_eq!((after.last_step, after.data), (declined.last_step, declined.data));
    for device in [&ana, &carol.device] {
        device.invites.history.database.close().await.unwrap();
    }
}
