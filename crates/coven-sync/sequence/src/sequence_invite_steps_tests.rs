//! The invite lifecycle model (`InviteLifecycle.lean`) against the real
//! invite: each case drives one invite on Ana's device through the same
//! events as the Lean runner, and after each compares what the app sees
//! (`coven_invites`, `coven_operations`, `coven_pending`), the journal row,
//! the request in storage, whether Carol's account is shared, and which of
//! the app's steps a write accepts.

use crate::sequence_sync::sequence_invites::expiry;
use crate::sequence_sync::sequence_invites::tests::{carol_invite, invite};
use crate::sequence_sync::tests::*;
use crate::*;
use coven_database::DbError;
use coven_database::{OperationId, SqlContext};
use coven_format::{
    admin::{MemberRole, StoreChange},
    MemberAccess,
};
use coven_foundation::clock::Clock;
use coven_storage::Storage;
use coven_sync_base::*;
use serde_json::{json, Value};
use std::time::Duration;

/// A step probed in a write that is then rolled back.
#[derive(Debug)]
struct Probe;
impl std::fmt::Display for Probe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("probe rolled back")
    }
}
impl std::error::Error for Probe {}

struct Case {
    group: Group,
    ana: Device,
    ben: Device,
    /// Ana's other device, which takes back the share of her removed one.
    laptop: Device,
    carol: Option<JoiningDevice>,
    invite: Invite,
    operation: OperationId,
    /// The request the app was last shown.
    request: Option<JoinRequest>,
    binding: Option<OperationId>,
    op: Option<OperationId>,
    renames: u32,
    shown: bool,
    sent: bool,
    demoted: bool,
    removed: bool,
}

impl Case {
    async fn new() -> Self {
        let group = Group::shared();
        let ana = group.device(1).await;
        let ben = group.device(2).await;
        group.create(&ana).await;
        ana.sync
            .operations()
            .administer_admission(admission(
                &ben,
                MemberRole::Admin,
                MemberAccess::ProviderAccount("ben@example.org".into()),
                "Ben",
            ))
            .await
            .unwrap();
        ben.sync.pass().await.unwrap();
        let laptop = group.laptop(&ana).await;
        ana.sync.pass().await.unwrap();
        ben.sync.pass().await.unwrap();
        let invite = carol_invite(&ana, InviteLifetime::SevenDays).await;
        let operation = invite.operation;
        Self {
            group,
            ana,
            ben,
            laptop,
            carol: None,
            invite,
            operation,
            request: None,
            binding: None,
            op: None,
            renames: 0,
            shown: true,
            sent: false,
            demoted: false,
            removed: false,
        }
    }

    async fn write<T: Send + 'static>(
        &self,
        step: impl FnOnce(&SqlContext<'_, '_>) -> Result<T, SyncError> + Send + 'static,
    ) -> Result<T, SyncError> {
        self.ana.database().write_as(move |sql| step(&sql)).await
    }

    /// Whether a write accepts the step; the write is rolled back.
    async fn accepts(
        &self,
        step: impl FnOnce(&SqlContext<'_, '_>) -> Result<(), SyncError> + Send + 'static,
    ) -> bool {
        let result: Result<(), SyncError> = self
            .ana
            .database()
            .write_as(move |sql| {
                step(&sql)?;
                Err(SyncError::Failed {
                    failure: coven_sync_base::LocalFailure::Operation,
                    source: std::sync::Arc::new(Probe),
                })
            })
            .await;
        matches!(result, Err(SyncError::Failed { source, .. }) if source.is::<Probe>())
    }

    fn approve_step(
        &self,
        request: JoinRequest,
    ) -> impl FnOnce(&SqlContext<'_, '_>) -> Result<OperationId, SyncError> + Send + 'static {
        let steps = self.ana.sync.invites().operation_steps();
        move |sql| steps.approve_join_request(sql, &request)
    }

    fn decline_step(
        &self,
        request: JoinRequest,
    ) -> impl FnOnce(&SqlContext<'_, '_>) -> Result<(), SyncError> + Send + 'static {
        let steps = self.ana.sync.invites().operation_steps();
        move |sql| steps.decline_join_request(sql, &request)
    }

    fn cancel_step(
        &self,
    ) -> impl FnOnce(&SqlContext<'_, '_>) -> Result<(), SyncError> + Send + 'static {
        let steps = self.ana.sync.invites().operation_steps();
        let invite = self.invite.id;
        move |sql| steps.cancel_invite(sql, invite)
    }

    fn retry_step(
        &self,
    ) -> impl FnOnce(&SqlContext<'_, '_>) -> Result<(), SyncError> + Send + 'static {
        let (steps, id) = (self.ana.sync.invites().operation_steps(), self.operation);
        move |sql| steps.retry_pending_operation(sql, id)
    }

    fn ack_step(
        id: Option<OperationId>,
    ) -> impl FnOnce(&SqlContext<'_, '_>) -> Result<(), SyncError> + Send + 'static {
        move |sql| match id {
            Some(id) => sql.acknowledge_operation(id).map_err(SyncError::from),
            None => Err(SyncError::InvitationChanged),
        }
    }

    async fn listed(&self) -> Option<Invite> {
        listed(&self.ana).await.into_iter().find(|listed| listed.id == self.invite.id)
    }

    /// The journal row still exists.
    async fn journaled(&self) -> bool {
        self.ana.database().operation(self.operation).await.unwrap().is_some()
    }

    async fn pass(&mut self) {
        self.group.clock.set(self.group.clock.now() + Duration::from_secs(301));
        passed(self.ana.sync.pass().await);
    }

    /// A pass with `during` committed while it reads the request, when it
    /// reads one; otherwise after it.
    async fn race(&mut self, during: &'static str) {
        let reads = !self.removed
            && self.group.clock.now() < self.invite.expires_at
            && matches!(
                self.listed().await.map(|invite| invite.stage),
                Some(InviteStage::Waiting { request: None, .. })
            );
        self.group.clock.set(self.group.clock.now() + Duration::from_secs(301));
        if !reads {
            passed(self.ana.sync.pass().await);
            self.during(during).await;
            return;
        }
        let (observed, read) = tokio::sync::oneshot::channel();
        let (resume, held) = tokio::sync::oneshot::channel();
        self.ana
            .storage
            .hold_next_read(
                coven_storage::ObjectPath::join_request(
                    self.group.store,
                    self.ana.sync.history.device,
                    self.invite.id,
                ),
                observed,
                held,
            )
            .await;
        let sync = self.ana.sync.clone();
        let pass = tokio::spawn(async move { sync.pass().await });
        read.await.unwrap();
        self.during(during).await;
        resume.send(()).unwrap();
        passed(pass.await.unwrap());
    }

    async fn during(&mut self, step: &str) {
        match step {
            "cancel" => drop(self.write(self.cancel_step()).await),
            "expire" => self.expire().await,
            _ => unreachable!("a race commits a cancel or an expiry"),
        }
    }

    async fn expire(&self) {
        self.group.clock.set(self.group.clock.now().max(self.invite.expires_at));
        let (waits, state) = (&self.ana.sync.history.waits, &self.ana.sync.history.state);
        expiry::expire(self.ana.database(), self.group.clock.now(), waits, state).await.unwrap();
    }

    async fn event(&mut self, name: &str) -> &'static str {
        let ok = |accepted: bool| if accepted { "ok" } else { "refused" };
        match name {
            "pass" => {
                self.pass().await;
                "ok"
            }
            "raceCancel" => {
                self.race("cancel").await;
                "ok"
            }
            "raceExpire" => {
                self.race("expire").await;
                "ok"
            }
            "approve" => match self.request.clone() {
                Some(request) => match self.write(self.approve_step(request)).await {
                    Ok(binding) => {
                        self.binding = Some(binding);
                        "ok"
                    }
                    Err(_) => "refused",
                },
                None => "refused",
            },
            "decline" => match self.request.clone() {
                Some(request) => ok(self.write(self.decline_step(request)).await.is_ok()),
                None => "refused",
            },
            "cancel" => ok(self.write(self.cancel_step()).await.is_ok()),
            "retry" => ok(self.write(self.retry_step()).await.is_ok()),
            "ack" => ok(self.write(Self::ack_step(self.binding)).await.is_ok()),
            "ackOp" => {
                let acked = self.write(Self::ack_step(self.op)).await.is_ok();
                if acked {
                    self.op = None;
                }
                ok(acked)
            }
            "administer" => {
                if self.op.is_some() {
                    return "skipped";
                }
                self.renames += 1;
                let name = format!("Household {}", self.renames);
                let steps = self.ana.sync.invites().operation_steps();
                let change = StoreChange::RenameStore { name };
                match self.write(move |sql| steps.administer(sql, change)).await {
                    Ok(op) => {
                        self.op = Some(op.expect("a new name journals a rename"));
                        "ok"
                    }
                    Err(_) => "refused",
                }
            }
            "send" | "sendUsed" => {
                if !self.shown || self.sent || !self.journaled().await {
                    return "skipped";
                }
                self.sent = true;
                // Ana's laptop took back the share of her removed device:
                // Carol's phone can't reach the folder, and sends nothing.
                if !self.group.storage.shared_with("carol@example.org").await {
                    return "ok";
                }
                let code = self.invite.shown_code().to_owned();
                if name == "sendUsed" {
                    self.send_used(&code).await;
                    return "ok";
                }
                let carol = joiner(&self.group, &code, "Carol's phone").await;
                // Once Ben's pass has ended the requests of Ana's removed
                // device, its gone marker turns this one away (§13.2).
                carol.device.sync.invites().submit_join(&carol.request).await.unwrap();
                self.carol = Some(carol);
                "ok"
            }
            "expire" => {
                self.expire().await;
                "ok"
            }
            "demote" => {
                if self.demoted {
                    return "skipped";
                }
                self.demoted = true;
                self.ben.sync.pass().await.unwrap();
                let member = self.ana.identity.member();
                let change = StoreChange::ChangeRole { member, role: MemberRole::Member };
                self.ben.sync.operations().administer(change).await.unwrap();
                "ok"
            }
            "remove" => {
                if self.removed {
                    return "skipped";
                }
                self.removed = true;
                self.ben.sync.pass().await.unwrap();
                let change = StoreChange::RemoveDevice { device: self.ana.sync.history.device };
                self.ben.sync.operations().administer(change).await.unwrap();
                // Ben's pass ends the requests of Ana's device, gone for good,
                // and her laptop's takes back the share it recorded.
                self.ben.sync.pass().await.unwrap();
                self.laptop.sync.pass().await.unwrap();
                "ok"
            }
            other => panic!("unknown event {other}"),
        }
    }

    /// Send the invite's request carrying Ben's keys, which history bound
    /// when he joined, signed by them, as a joining device does: none once
    /// the gone marker of Ana's removed device is there (§13.2).
    async fn send_used(&self, code: &str) {
        let code = read_invite_code(code).unwrap();
        let gone = coven_storage::ObjectPath::device_gone(self.group.store, code.inviting_writer);
        if self.group.storage.status(&gone).await.unwrap().is_some() {
            return;
        }
        let request = coven_format::objects::JoinRequest {
            invite: code.invite,
            member: code.member,
            keys: self.ben.identity.keys().public_keys(),
            device: coven_foundation::id_source::DeviceId(70),
            device_name: "Carol's phone".into(),
            joiner: crate::sequence_sync::sequence_invites::tests::carol_asks(
                &code,
                &self.ben.identity.keys().public_keys().sealing,
            ),
        };
        let path = code.request_path();
        let bytes =
            sealed_join_request(&code.secret, &path, &request, self.ben.identity.keys()).unwrap();
        self.group.storage.create(&path, &bytes).await.unwrap();
    }

    /// An operation as `coven_operations` lists it.
    async fn entry(&self, id: Option<OperationId>) -> Value {
        let Some(id) = id else { return Value::Null };
        let listed = self
            .ana
            .database()
            .read(move |sql| {
                Ok::<_, DbError>(sql.query(
                    "SELECT outcome_kind FROM coven_operations WHERE operation=?1",
                    [id.0],
                    |row| row.get::<_, Option<String>>(0),
                )?)
            })
            .await
            .unwrap();
        match listed.first().map(Option::as_deref) {
            None => Value::Null,
            Some(None) => json!("running"),
            Some(Some("landed" | "satisfied")) => json!("landed"),
            Some(Some("rejected")) => json!("rejected"),
            Some(Some("stopped")) => json!("stopped"),
            // A rename and a binding end no other way, and the
            // differential drives storage that always answers.
            Some(Some(other)) => unreachable!("a rename or a binding never ends {other}"),
        }
    }

    async fn observe(&mut self, result: &str) -> Value {
        let listed = self.listed().await;
        if let Some(listed) = &listed {
            match &listed.stage {
                InviteStage::Waiting { request: Some(request), .. } => {
                    self.request = Some(request.clone());
                }
                InviteStage::Approving { binding, .. } => self.binding = Some(*binding),
                _ => (),
            }
            if !matches!(listed.stage, InviteStage::Granting) {
                self.invite = listed.clone();
                self.shown = true;
            }
        }
        let invite = match listed.map(|invite| invite.stage) {
            None => Value::Null,
            Some(InviteStage::Granting) => json!("granting"),
            Some(InviteStage::Waiting { request: None, .. }) => json!("waiting"),
            Some(InviteStage::Waiting { request: Some(_), .. }) => json!("requested"),
            Some(InviteStage::Approving { .. }) => json!("approving"),
        };
        let pending = match self
            .ana
            .database()
            .operation_pending::<PendingRecord>(self.operation)
            .await
            .unwrap()
            .map(|record| record.retry())
        {
            None => Value::Null,
            Some(Retry::Automatic) => json!("auto"),
            Some(Retry::AppAction) => json!("app"),
            Some(Retry::Never | Retry::AfterUpdate) => json!("never"),
        };
        let path = coven_storage::ObjectPath::join_request(
            self.group.store,
            self.ana.sync.history.device,
            self.invite.id,
        );
        // An ended invite's marker in the request's place is no request.
        let request = match self.group.storage.read(&path).await {
            Ok(found) => coven_format::invite_end::InviteEnd::decode(&found).is_err(),
            Err(error) if error.failure() == coven_storage::StorageFailure::NotFound => false,
            Err(error) => panic!("reading the request: {error}"),
        };
        let mut accepted = Vec::new();
        if let Some(request) = self.request.clone() {
            let step = self.approve_step(request.clone());
            if self.accepts(move |sql| step(sql).map(drop)).await {
                accepted.push("approve");
            }
            if self.accepts(self.decline_step(request)).await {
                accepted.push("decline");
            }
        }
        if self.accepts(self.cancel_step()).await {
            accepted.push("cancel");
        }
        if self.accepts(self.retry_step()).await {
            accepted.push("retry");
        }
        if self.accepts(Self::ack_step(self.binding)).await {
            accepted.push("ack");
        }
        if self.accepts(Self::ack_step(self.op)).await {
            accepted.push("ackOp");
        }
        json!({
            "result": result,
            "invite": invite,
            "binding": self.entry(self.binding).await,
            "op": self.entry(self.op).await,
            "pending": pending,
            "journal": self.journaled().await,
            "request": request,
            "shared": self.group.storage.shared_with("carol@example.org").await,
            "accepted": accepted,
        })
    }

    async fn close(self) {
        for device in [&self.ana, &self.ben, &self.laptop] {
            device.database().close().await.unwrap();
        }
        if let Some(carol) = self.carol {
            carol.device.database().close().await.unwrap();
        }
    }
}

/// A pass ends in `Removed` once this device stops, which the views say; any
/// other failure fails the case.
fn passed(result: Result<SequenceStatus, SyncError>) {
    match result {
        Ok(_) | Err(SyncError::Removed(_)) => (),
        Err(error) => panic!("the pass failed: {error}"),
    }
}

/// The event sequences: one per gap and fixed bug the model names, then
/// seeded ones over every event.
fn cases() -> Vec<Vec<&'static str>> {
    let mut cases = vec![
        vec!["send", "pass", "approve", "pass", "ack"],
        vec!["send", "pass", "pass", "retry", "decline", "pass"],
        vec!["pass", "send", "pass", "cancel", "pass", "send"],
        vec!["raceCancel", "pass"],
        vec!["send", "raceCancel", "pass"],
        vec!["send", "raceExpire", "pass"],
        vec!["demote", "send", "pass"],
        // An approval under way when the device stops.
        vec!["send", "pass", "approve", "remove", "pass", "expire", "cancel"],
        // Another admin's device ends the stopped device's requests, and its
        // gone marker turns a later one away.
        vec!["send", "remove", "pass"],
        vec!["remove", "send", "pass"],
        // Waiting invites and the app's operation on a stopped device.
        vec!["administer", "send", "pass", "remove", "pass", "cancel", "pass"],
        // A demoted approver's decisions.
        vec!["send", "pass", "demote", "pass", "approve", "decline", "pass"],
        vec!["send", "pass", "approve", "demote", "pass", "ack"],
        vec!["demote", "pass", "pass", "retry", "cancel", "pass"],
        vec!["send", "pass", "expire", "approve", "pass"],
        vec!["administer", "pass", "ackOp", "administer", "demote", "pass", "ackOp"],
        // The share's end applies in the pass that ends the invite, and the
        // next takes the account back; a removed device's share is taken
        // back by the laptop, unless Carol is a member by then.
        vec!["send", "pass", "decline", "pass", "pass"],
        vec!["pass", "remove", "send", "pass"],
        vec!["send", "pass", "remove", "pass"],
        // A request whose keys a member already holds is neither offered
        // nor approved: the pass that reads it ends the invite, which no
        // retry, cancel or expiry reaches after, and the next pass takes the
        // share back.
        vec!["sendUsed", "pass", "retry", "pass", "expire", "pass"],
        vec!["sendUsed", "pass", "pass", "cancel", "pass"],
        vec!["sendUsed", "raceCancel", "pass"],
    ];
    const EVENTS: [&str; 16] = [
        "pass",
        "pass",
        "send",
        "sendUsed",
        "approve",
        "decline",
        "cancel",
        "retry",
        "ack",
        "ackOp",
        "administer",
        "expire",
        "demote",
        "remove",
        "raceCancel",
        "raceExpire",
    ];
    let mut seed: u64 = 0x5eed;
    for _ in 0..48 {
        let mut events = Vec::new();
        for _ in 0..8 {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            events.push(EVENTS[(seed >> 33) as usize % EVENTS.len()]);
        }
        cases.push(events);
    }
    cases
}

/// The event sequences at an index congruent to `part` modulo `PARTS`, one
/// Lean process for all of them.
const PARTS: usize = 4;
async fn lifecycles(part: usize) {
    let mut checked = Vec::new();
    for events in cases().into_iter().skip(part).step_by(PARTS) {
        let mut case = Case::new().await;
        let mut actual = vec![case.observe("ok").await];
        for event in &events {
            let result = case.event(event).await;
            actual.push(case.observe(result).await);
        }
        case.close().await;
        checked.push(coven_sync_base::test_support::LeanCase {
            input: json!({ "kind": "inviteLifecycle", "events": events }),
            actual: Value::Array(actual),
            label: format!("{events:?}"),
        });
    }
    coven_sync_base::test_support::assert_lean_agrees(checked);
}

coven_sync_base::lean_test_cases! {
    async
    invite_lifecycle_0_matches_lean(0) => lifecycles;
    invite_lifecycle_1_matches_lean(1) => lifecycles;
    invite_lifecycle_2_matches_lean(2) => lifecycles;
    invite_lifecycle_3_matches_lean(3) => lifecycles;
}

/// A statement that selects `coven_invites`' columns in its own order decodes,
/// through `Invite::from_columns`, the invites `Invite::list` returns.
#[tokio::test]
async fn a_statement_over_coven_invites_decodes_the_invites_list_returns() {
    let group = Group::shared();
    let ana = group.device(1).await;
    group.create(&ana).await;
    invite(&ana).await;
    carol_invite(&ana, InviteLifetime::SevenDays).await;

    let decoded = ana
        .sync
        .history
        .database
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT operation, invite FROM coven_invites ORDER BY operation",
                [],
                |row| {
                    let data: Vec<u8> = row.get(1)?;
                    Ok(Invite::from_columns(&data, coven_database::OperationId(row.get(0)?)))
                },
            )?)
        })
        .await
        .unwrap()
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    let listed = ana.sync.history.database.read(Invite::list).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(decoded, listed);
}
