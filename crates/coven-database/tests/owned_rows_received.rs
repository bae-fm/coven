//! Receipt of foreign-key effects and direct changes of owned rows (§9.6).
//! Ana's, Ben's and Carol's devices declare every table `owner_only()`.
//! Mallory is another device of Ben's member whose app declares no owner
//! tables, so its writes carry whatever Ben's member did: what a receiver
//! accepts is decided by its own check alone.

use coven_database::test_support::judging::{
    causes, coded, deliver, inconsistent_root, lost, member, not_owner, overlap_devices, receive,
    received_case, set, two_parent_devices, value, verdict, Devices, Receipt, AFFINITY, ANA,
};
use coven_database::test_support::{count, records, sql, store_row};
use coven_database::StoreDatabase;
use coven_database_base::judgement::ChangeVerdict;
use coven_database_base::{Replacement, RowAuthorizationFailure, RowIdentity, SyncedTable};
use coven_format::loss::AuthorizationFailure;
use coven_format::value::Value;
use coven_format::write::{RowChange, WriteRecord};
use coven_format::write_sources::ChangeId;
use coven_merge::{Audience, RowId};

/// Ben's member deletes his track: the cascade reaches Ana's review and on
/// to her comment, each recorded as derived from its causes, with no loss.
#[tokio::test]
async fn authorized_cascades_apply_and_record_their_causes() {
    let devices = Devices::seeded().await;
    sql(&devices.mallory, "DELETE FROM tracks WHERE id='t'").await.unwrap();
    let record = records(&devices.mallory).pop().unwrap();
    receive(&devices.ana, &record).await;
    assert_eq!(count(&devices.ana, "comments"), 0);
    assert_eq!(value(&devices.ana, "SELECT (SELECT id FROM reviews WHERE id='r')"), None);
    assert_eq!(verdict(&devices.ana, &record, &store_row("tracks", "t")), ChangeVerdict::Applied);
    assert_eq!(
        verdict(&devices.ana, &record, &store_row("reviews", "r")),
        ChangeVerdict::Derived(causes(&record, &[("tracks", "t")]))
    );
    assert_eq!(
        verdict(&devices.ana, &record, &store_row("comments", "c")),
        ChangeVerdict::Derived(causes(&record, &[("tracks", "t"), ("reviews", "r")]))
    );
    assert!(devices.ana.lost_values().await.unwrap().is_empty());
    // The author's own device recorded the same verdicts when it committed.
    assert_eq!(
        verdict(&devices.mallory, &record, &store_row("comments", "c")),
        verdict(&devices.ana, &record, &store_row("comments", "c"))
    );
    devices.close().await;
}

/// A write changing Ben's track and Ana's review directly: the track change
/// applies; the review change is Ana's to make, so it is a frozen loss
/// naming her, and her review keeps its body (§9.6).
#[tokio::test]
async fn a_direct_change_of_another_members_row_is_refused_alone() {
    let devices = Devices::seeded().await;
    sql(
        &devices.mallory,
        "UPDATE tracks SET title='kept' WHERE id='s'; UPDATE reviews SET body='mine' WHERE id='r'",
    )
    .await
    .unwrap();
    let record = records(&devices.mallory).pop().unwrap();
    receive(&devices.ana, &record).await;
    assert_eq!(value(&devices.ana, "SELECT title FROM tracks WHERE id='s'"), Some("kept".into()));
    assert_eq!(value(&devices.ana, "SELECT body FROM reviews WHERE id='r'"), Some("good".into()));
    assert_eq!(verdict(&devices.ana, &record, &store_row("reviews", "r")), not_owner(ANA));
    let lost = lost(&devices.ana, "reviews", "r").await;
    assert_eq!(lost.len(), 1);
    assert_eq!(
        lost[0].replaced_by,
        Replacement::NotAuthorized {
            write: record.header.position,
            reason: RowAuthorizationFailure::NotOwner { owner: member(ANA) },
        }
    );
    // Dismissing it changes no row.
    devices.ana.dismiss_lost_values(&lost).await.unwrap();
    assert!(lost_is_empty(&devices.ana, "reviews", "r").await);
    assert_eq!(value(&devices.ana, "SELECT body FROM reviews WHERE id='r'"), Some("good".into()));
    devices.close().await;
}

async fn lost_is_empty(db: &StoreDatabase, table: &str, row: &str) -> bool {
    lost(db, table, row).await.is_empty()
}

/// A shared trigger's write is direct even when a cascade fires it; the
/// unauthorized root of a cascade authorizes none of its effects.
#[tokio::test]
async fn trigger_writes_and_unauthorized_roots_authorize_nothing() {
    let devices = Devices::seeded().await;
    // The trigger on Ben's album writes Ana's review.
    sql(&devices.mallory, "DELETE FROM albums WHERE id='a'").await.unwrap();
    let trigger = records(&devices.mallory).pop().unwrap();
    // Deleting Ana's review directly cascades to her comment.
    sql(&devices.mallory, "DELETE FROM reviews WHERE id='r'").await.unwrap();
    let root = records(&devices.mallory).pop().unwrap();
    receive(&devices.ana, &trigger).await;
    receive(&devices.ana, &root).await;
    assert_eq!(verdict(&devices.ana, &trigger, &store_row("albums", "a")), ChangeVerdict::Applied);
    assert_eq!(verdict(&devices.ana, &trigger, &store_row("reviews", "r")), not_owner(ANA));
    // The delete builds on the refused change of the same review, which is the
    // cause shown for it; its cascade still authorizes nothing.
    assert_eq!(
        verdict(&devices.ana, &root, &store_row("reviews", "r")),
        ChangeVerdict::Dependent(vec![ChangeId {
            write: trigger.header.position,
            row: store_row("reviews", "r"),
        }])
    );
    assert_eq!(verdict(&devices.ana, &root, &store_row("comments", "c")), not_owner(ANA));
    assert_eq!(count(&devices.ana, "albums"), 0);
    assert_eq!(count(&devices.ana, "comments"), 1);
    assert_eq!(value(&devices.ana, "SELECT body FROM reviews WHERE id='r'"), Some("good".into()));
    devices.close().await;
}

/// What Ana does with her review of Ben's track 't', and what Mallory then says of
/// it as she deletes that track and names Ana's first write of the review.
#[derive(Clone, Copy, Debug)]
enum Reviewed {
    /// Ana points it at the track 's'. Mallory had read that.
    PointedElsewhere,
    /// Ana deletes it and writes it again, for the track 's'. Mallory says that
    /// she hadn't read either.
    WrittenAgain,
}

/// A cascade can't reach another member's row through a reference that the row
/// had before: not when the write had read what replaced it, and not in a later
/// incarnation of the row (§9.6).
async fn a_forged_cascade_through_an_earlier_reference_is_refused(reviewed: Reviewed) {
    let devices = Devices::seeded().await;
    let first = records(&devices.ana)
        .into_iter()
        .find(|write| write.parts[0].rows.iter().any(|r| r.row == store_row("reviews", "r")))
        .unwrap();
    let statements: &[&str] = match reviewed {
        Reviewed::PointedElsewhere => &["UPDATE reviews SET track='s' WHERE id='r'"],
        Reviewed::WrittenAgain => {
            &["DELETE FROM reviews WHERE id='r'", "INSERT INTO reviews VALUES('r','s','good')"]
        }
    };
    for statement in statements {
        sql(&devices.ana, statement).await.unwrap();
        let write = records(&devices.ana).pop().unwrap();
        receive(&devices.ana, &write).await;
        receive(&devices.mallory, &write).await;
    }
    sql(&devices.mallory, "DELETE FROM tracks WHERE id='t'; DELETE FROM tracks WHERE id='s'")
        .await
        .unwrap();
    // The cascade came from 's'. The forged write leaves that delete out and
    // names Ana's first write, which had pointed the review at 't'.
    let mut forged = records(&devices.mallory).pop().unwrap();
    let rows = &mut forged.parts[0].rows;
    rows.retain(|change| change.row != store_row("tracks", "s"));
    let review = rows.iter_mut().find(|r| r.row == store_row("reviews", "r")).unwrap();
    match reviewed {
        Reviewed::PointedElsewhere => {
            review.sources.setters.get_mut("track").unwrap().change.write = first.header.position;
        }
        Reviewed::WrittenAgain => {
            review.sources.generation.as_mut().unwrap().write = first.header.position;
            for setter in review.sources.setters.values_mut() {
                setter.change.write = first.header.position;
            }
            forged.header.read_through -= statements.len() as u64;
        }
    }
    receive(&devices.ana, &forged).await;
    assert_eq!(verdict(&devices.ana, &forged, &store_row("tracks", "t")), ChangeVerdict::Applied);
    assert_eq!(verdict(&devices.ana, &forged, &store_row("reviews", "r")), not_owner(ANA));
    assert_eq!(value(&devices.ana, "SELECT track FROM reviews WHERE id='r'"), Some("s".into()));
    devices.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_forged_cascade_through_an_earlier_reference_is_refused;
    a_cascade_through_a_reference_it_saw_replaced_is_refused(Reviewed::PointedElsewhere);
    a_cascade_through_an_earlier_incarnations_reference_is_refused(Reviewed::WrittenAgain);
}

/// Mallory points Ana's review at the track 's', which Ana's device refuses, and
/// deletes that track. The cascade's lost value names the refused change, since
/// nothing is left of the reference it wrote.
#[tokio::test]
async fn a_cascade_over_a_refused_reference_names_the_refused_change() {
    let devices = Devices::seeded().await;
    sql(&devices.mallory, "UPDATE reviews SET track='s' WHERE id='r'").await.unwrap();
    let pointed = records(&devices.mallory).pop().unwrap();
    sql(&devices.mallory, "DELETE FROM tracks WHERE id='s'").await.unwrap();
    let deleted = records(&devices.mallory).pop().unwrap();
    receive(&devices.ana, &pointed).await;
    receive(&devices.ana, &deleted).await;
    let review = store_row("reviews", "r");
    assert_eq!(verdict(&devices.ana, &pointed, &review), not_owner(ANA));
    assert_eq!(verdict(&devices.ana, &deleted, &store_row("tracks", "s")), ChangeVerdict::Applied);
    let refused = ChangeId { write: pointed.header.position, row: review.clone() };
    assert_eq!(
        verdict(&devices.ana, &deleted, &review),
        ChangeVerdict::Dependent(vec![refused.clone()])
    );
    let lost = lost(&devices.ana, "reviews", "r").await;
    assert!(lost.iter().any(|lost| matches!(
        &lost.replaced_by,
        Replacement::DataDependency { write, .. } if *write == deleted.header.position
    )));
    assert_eq!(value(&devices.ana, "SELECT track FROM reviews WHERE id='r'"), Some("t".into()));
    devices.close().await;
}

/// Ana's review names an artist and, through three columns, one of the artist's
/// takes. Hers names no track, so it names no take. Ben deletes the artist
/// before he reads the write in which Ana gives the review another take. His
/// cascade reaches the review as he had read it.
#[tokio::test]
async fn a_cascade_counts_over_replaced_cells_of_a_key_that_named_no_parent() {
    const TAKES: &str = "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE takes(artist TEXT NOT NULL, track TEXT NOT NULL, take INTEGER NOT NULL,
  PRIMARY KEY(artist,track,take));
CREATE TABLE reviews(id TEXT NOT NULL PRIMARY KEY,
  artist TEXT REFERENCES artists(id) ON DELETE CASCADE, track TEXT, take INTEGER,
  FOREIGN KEY(artist,track,take) REFERENCES takes(artist,track,take) ON DELETE CASCADE);";
    let tables = || {
        let takes = SyncedTable::new("takes", RowIdentity::SharedKey)
            .key_columns(["artist", "track", "take"]);
        vec![
            SyncedTable::new("artists", RowIdentity::SharedKey).owner_only(),
            takes.owner_only(),
            SyncedTable::new("reviews", RowIdentity::SharedKey).owner_only(),
        ]
    };
    let devices = Devices::with(tables(), tables(), TAKES).await;
    sql(&devices.ben, "INSERT INTO artists VALUES('a'),('b'); INSERT INTO takes VALUES('b','t',7)")
        .await
        .unwrap();
    deliver(&devices.ben, &devices.ana).await;
    deliver(&devices.ben, &devices.carol).await;
    sql(&devices.ana, "INSERT INTO reviews VALUES('r','a',NULL,5)").await.unwrap();
    deliver(&devices.ana, &devices.ben).await;
    deliver(&devices.ana, &devices.carol).await;
    sql(&devices.ana, "UPDATE reviews SET artist='b', track='t', take=7").await.unwrap();
    let moved = records(&devices.ana).pop().unwrap();
    sql(&devices.ben, "DELETE FROM artists WHERE id='a'").await.unwrap();
    let deleted = records(&devices.ben).pop().unwrap();
    for db in [&devices.carol, &devices.ana, &devices.ben] {
        receive(db, &moved).await;
        receive(db, &deleted).await;
        assert_eq!(
            verdict(db, &deleted, &store_row("reviews", "r")),
            ChangeVerdict::Derived(causes(&deleted, &[("artists", "a")]))
        );
        assert_eq!(count(db, "reviews"), 0);
    }
    devices.close().await;
}

/// Forge a changed scalar where the action writes NULL.
fn set_the_key(row: &mut RowChange) {
    set(row, "key", Value::Text("x".into()));
}

/// Forge an additional column beside the action's.
fn set_the_slot_too(row: &mut RowChange) {
    set(row, "slot", Value::Text("taken".into()));
}

/// Forge a net change that differs from the action that produced it.
fn set_the_net_key(row: &mut RowChange) {
    let coven_merge::Operation::Update(columns) = &mut row.change.operation else {
        unreachable!("SET NULL is an update")
    };
    columns.get_mut("key").unwrap().value = Value::Text("y".into());
}

/// Ben's key changing 7 to 8 sets Ana's label's reference NULL. Any other
/// payload makes it a direct change of her label.
async fn a_forged_action_payload_is_a_direct_change(forge: fn(&mut RowChange)) {
    let label = store_row("labels", "l7");
    let devices = Devices::seeded().await;
    sql(&devices.mallory, "UPDATE keys SET id='8' WHERE id='7'").await.unwrap();
    let genuine = records(&devices.mallory).pop().unwrap();
    let mut forged = genuine.clone();
    forge(forged.parts[0].rows.iter_mut().find(|row| row.row == label).unwrap());
    receive(&devices.ana, &forged).await;
    assert_eq!(verdict(&devices.ana, &forged, &label), not_owner(ANA));
    assert_eq!(verdict(&devices.ana, &forged, &store_row("keys", "7")), ChangeVerdict::Applied);
    // Without the action, Ana's label still points at Ben's old key, whose
    // deletion takes it out under its NO ACTION delete rule (§9.1).
    assert_eq!(count(&devices.ana, "labels"), 2);
    let lost = lost(&devices.ana, "labels", "l7").await;
    assert!(lost.iter().any(|value| matches!(
        &value.replaced_by,
        Replacement::NotAuthorized { reason: RowAuthorizationFailure::NotOwner { owner }, .. }
            if *owner == member(ANA)
    )));
    assert!(lost.iter().any(|value| matches!(value.replaced_by, Replacement::Rules(_))));
    // The genuine write's action applies on another device.
    receive(&devices.carol, &genuine).await;
    assert_eq!(
        verdict(&devices.carol, &genuine, &label),
        ChangeVerdict::Derived(causes(&genuine, &[("keys", "7")]))
    );
    assert_eq!(value(&devices.carol, "SELECT (SELECT key FROM labels WHERE id='l7')"), None);
    assert_eq!(count(&devices.carol, "labels"), 3);
    devices.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_forged_action_payload_is_a_direct_change;
    an_action_forged_to_write_a_value_is_a_direct_change(set_the_key);
    an_action_forged_to_write_another_column_is_a_direct_change(set_the_slot_too);
    an_action_whose_net_change_is_forged_is_a_direct_change(set_the_net_key);
}

/// Every device judges the same writes the same way, whichever arrives
/// first.
#[tokio::test]
async fn verdicts_agree_in_both_arrival_orders() {
    let devices = Devices::seeded().await;
    sql(
        &devices.mallory,
        "UPDATE reviews SET body='mine' WHERE id='q'; DELETE FROM tracks WHERE id='t'",
    )
    .await
    .unwrap();
    let forged = records(&devices.mallory).pop().unwrap();
    sql(&devices.ana, "UPDATE labels SET slot='ana' WHERE id='m9'").await.unwrap();
    let concurrent = records(&devices.ana).pop().unwrap();
    receive(&devices.carol, &forged).await;
    receive(&devices.carol, &concurrent).await;
    receive(&devices.ben, &concurrent).await;
    receive(&devices.ben, &forged).await;
    for db in [&devices.ben, &devices.carol] {
        assert_eq!(verdict(db, &forged, &store_row("reviews", "q")), not_owner(ANA));
        assert_eq!(
            verdict(db, &forged, &store_row("reviews", "r")),
            ChangeVerdict::Derived(causes(&forged, &[("tracks", "t")]))
        );
    }
    let state = |db: &StoreDatabase| {
        db.inspect_writer(|c, _| {
            c.query("SELECT id,body FROM reviews ORDER BY id", [], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .unwrap()
        })
    };
    assert_eq!(state(&devices.ben), state(&devices.carol));
    assert_eq!(
        devices.ben.lost_values().await.unwrap(),
        devices.carol.lost_values().await.unwrap()
    );
    devices.close().await;
}

/// Deleting both tracks in one write sets each of the note's references
/// NULL: the note's change is both actions combined, caused by both deletes.
/// When one delete is refused, the combined change goes with it, while the
/// other delete still applies (`dropped_contributing_root_no_effect`).
#[tokio::test]
async fn coalesced_actions_keep_every_cause_and_lose_with_any() {
    let devices = two_parent_devices().await;
    sql(&devices.mallory, "DELETE FROM tracks").await.unwrap();
    let genuine = records(&devices.mallory).pop().unwrap();
    let note = store_row("notes", "n");
    let change = genuine.parts[0].rows.iter().find(|row| row.row == note).unwrap();
    assert_eq!(change.execution.steps.len(), 2);
    receive(&devices.carol, &genuine).await;
    assert_eq!(
        verdict(&devices.carol, &genuine, &note),
        ChangeVerdict::Derived(causes(&genuine, &[("tracks", "x"), ("tracks", "y")]))
    );
    assert_eq!(
        value(&devices.carol, "SELECT coalesce(a,'') || coalesce(b,'') FROM notes"),
        Some(String::new())
    );
    // Track y's net change no longer is where its delete ends: its delete
    // causes nothing, and the note's combined change loses with it.
    let forged = inconsistent_root(&genuine);
    receive(&devices.ana, &forged).await;
    assert_eq!(
        verdict(&devices.ana, &forged, &store_row("tracks", "y")),
        ChangeVerdict::NotAuthorized(AuthorizationFailure::InvalidForeignKeyEffect)
    );
    assert_eq!(verdict(&devices.ana, &forged, &store_row("tracks", "x")), ChangeVerdict::Applied);
    assert_eq!(
        verdict(&devices.ana, &forged, &note),
        ChangeVerdict::Dependent(causes(&forged, &[("tracks", "y")]))
    );
    // The note keeps both written references; x's applied delete shows its
    // reference as NULL, as for any child whose parent went (§9.1).
    assert_eq!(
        value(&devices.ana, "SELECT coalesce(a,'-') || b FROM notes WHERE id='n'"),
        Some("-y".into())
    );
    let lost = lost(&devices.ana, "notes", "n").await;
    assert!(lost.iter().any(|value| matches!(
        &value.replaced_by,
        Replacement::DataDependency { sources, .. }
            if sources.len() == 1 && sources[0].table == "tracks"
    )));
    devices.close().await;
}

/// A device that loaded a snapshot counts the changes that the snapshot's
/// writer counts: Mallory's later edits of a refused change and of an accepted
/// delete get one verdict on both.
#[tokio::test]
async fn snapshots_carry_which_changes_count() {
    let devices = Devices::seeded().await;
    sql(
        &devices.mallory,
        "UPDATE reviews SET body='mine' WHERE id='r'; DELETE FROM tracks WHERE id='s'",
    )
    .await
    .unwrap();
    let forged = records(&devices.mallory).pop().unwrap();
    receive(&devices.carol, &forged).await;
    let snapshot =
        coven_database::test_support::snapshots::frames(&devices.carol, Audience::Store).await;
    let (id, prefix, input) = snapshot.input();
    coven_database::test_support::snapshots::load_one(&devices.dan, id, prefix, input)
        .await
        .unwrap();
    assert_eq!(
        devices.dan.lost_values().await.unwrap(),
        devices.carol.lost_values().await.unwrap()
    );
    sql(
        &devices.mallory,
        "UPDATE reviews SET body='again' WHERE id='r'; INSERT INTO tracks(id,title) VALUES('s','back')",
    )
    .await
    .unwrap();
    let later = records(&devices.mallory).pop().unwrap();
    let refused = ChangeId { write: forged.header.position, row: store_row("reviews", "r") };
    for db in [&devices.carol, &devices.dan] {
        receive(db, &later).await;
        assert_eq!(
            verdict(db, &later, &store_row("reviews", "r")),
            ChangeVerdict::Dependent(vec![refused.clone()])
        );
        assert_eq!(verdict(db, &later, &store_row("tracks", "s")), ChangeVerdict::Applied);
        assert_eq!(value(db, "SELECT title FROM tracks WHERE id='s'"), Some("back".into()));
    }
    devices.close().await;
}

/// SQLite compares Ana's text '7' with code 7 in the code's affinity, and a
/// cascade stores the new key 8 as the text '8'. Ben's delete and key update
/// reach her tag whether she inserted the code before or after the tag: his
/// own device commits them, and a receiver records the same derived change.
async fn an_action_across_affinities_is_an_action(
    seed: &'static str,
    statement: &'static str,
    left: Option<String>,
) {
    let devices = Devices::with(coded(true), coded(false), AFFINITY).await;
    sql(&devices.ana, seed).await.unwrap();
    deliver(&devices.ana, &devices.ben).await;
    deliver(&devices.ana, &devices.carol).await;
    sql(&devices.ben, statement).await.unwrap();
    let record = records(&devices.ben).pop().unwrap();
    let tag = store_row("tags", "k");
    let code = RowId {
        table: "codes".into(),
        key: coven_format::key::encode_key(&[Value::Integer(7)]).unwrap(),
        audience: Audience::Store,
    };
    let derived =
        ChangeVerdict::Derived(vec![ChangeId { write: record.header.position, row: code }]);
    assert_eq!(verdict(&devices.ben, &record, &tag), derived, "{seed} {statement}");
    receive(&devices.carol, &record).await;
    assert_eq!(verdict(&devices.carol, &record, &tag), derived, "{seed} {statement}");
    assert_eq!(value(&devices.carol, "SELECT (SELECT code FROM tags WHERE id='k')"), left);
    devices.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_action_across_affinities_is_an_action;
    a_delete_reaching_a_tag_inserted_before_its_code_is_an_action(
        "INSERT INTO tags VALUES('k','7'); INSERT INTO codes VALUES(7);",
        "DELETE FROM codes",
        None
    );
    a_key_update_reaching_a_tag_inserted_before_its_code_is_an_action(
        "INSERT INTO tags VALUES('k','7'); INSERT INTO codes VALUES(7);",
        "UPDATE codes SET id=8",
        Some("8".to_owned())
    );
    a_delete_reaching_a_tag_inserted_after_its_code_is_an_action(
        "INSERT INTO codes VALUES(7); INSERT INTO tags VALUES('k','7');",
        "DELETE FROM codes",
        None
    );
    a_key_update_reaching_a_tag_inserted_after_its_code_is_an_action(
        "INSERT INTO codes VALUES(7); INSERT INTO tags VALUES('k','7');",
        "UPDATE codes SET id=8",
        Some("8".to_owned())
    );
}

/// The cascade into Ana's track also writes its artist column, which its
/// artist reference shares. Changing the album's id leaves that reference as
/// it was; moving the album to an artist Ben inserts first points it at
/// that artist. Both are actions: Ben's device commits them and a receiver
/// records them as derived. Moving the album to an artist the write never
/// touches names that artist's incarnation in Ben's view, which no step
/// carries: receivers refuse it, so Ben's device refuses it too (§9.6,
/// B18 `Overlapping`).
async fn an_action_through_a_shared_column_is_an_action_when_the_write_names_its_parent(
    statement: &'static str,
    accepted: bool,
) {
    let devices = overlap_devices().await;
    let track = store_row("tracks", "t");
    let local = sql(&devices.ben, statement).await;
    assert_eq!(local.is_ok(), accepted, "{statement}: {local:?}");
    sql(&devices.mallory, statement).await.unwrap();
    let record = records(&devices.mallory).pop().unwrap();
    receive(&devices.carol, &record).await;
    let verdict = verdict(&devices.carol, &record, &track);
    if accepted {
        let own = records(&devices.ben).pop().unwrap();
        assert_eq!(
            cause_rows(&verdict),
            cause_rows(&coven_database::test_support::judging::verdict(&devices.ben, &own, &track)),
            "{statement}"
        );
    } else {
        assert_eq!(verdict, not_owner(ANA), "{statement}");
    }
    devices.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_action_through_a_shared_column_is_an_action_when_the_write_names_its_parent;
    an_album_id_change_through_a_shared_column_is_an_action(
        "UPDATE albums SET id='y' WHERE id='x'",
        true
    );
    an_album_moved_to_an_artist_the_write_inserts_is_an_action(
        "INSERT INTO artists VALUES('c'); UPDATE albums SET artist='c' WHERE id='x'",
        true
    );
    an_album_moved_to_an_artist_the_write_never_touches_is_refused(
        "UPDATE albums SET artist='b' WHERE id='x'",
        false
    );
}

/// The rows a derived verdict names as causes.
fn cause_rows(verdict: &ChangeVerdict) -> Vec<RowId> {
    match verdict {
        ChangeVerdict::Derived(causes) => causes.iter().map(|cause| cause.row.clone()).collect(),
        verdict => panic!("not derived: {verdict:?}"),
    }
}

/// Deliver each write to the device holding the case's history and to a
/// device that loaded that history from a snapshot of it just before, which
/// holds rows and entries of past changes alone (D7.3): both reach the same
/// verdict on every change and the same lost values.
pub(crate) struct LoadedAlike {
    pub(crate) compared: usize,
}

impl Receipt for LoadedAlike {
    async fn receive(&mut self, devices: &Devices, to: &StoreDatabase, record: &WriteRecord) {
        let (_store, fresh) = devices.fresh().await;
        // The device holding the history writes the snapshot as its own, as
        // every device does.
        let device = coven_database::test_support::local_device(to);
        let id =
            coven_format::admin::SnapshotFileId { device, number: 1, audience: Audience::Store };
        let snapshot = coven_database::test_support::snapshots::frames_for(to, id).await;
        let (id, prefix, input) = snapshot.input();
        coven_database::test_support::snapshots::load_one(&fresh, id, prefix, input).await.unwrap();
        receive(to, record).await;
        receive(&fresh, record).await;
        for row in record.parts.iter().flat_map(|part| part.records()).map(|r| r.row().clone()) {
            assert_eq!(verdict(&fresh, record, &row), verdict(to, record, &row), "{row:?}");
            self.compared += 1;
        }
        let applied = to.lost_values().await.unwrap();
        let loaded = fresh.lost_values().await.unwrap();
        assert_eq!(loaded.len(), applied.len());
        assert!(applied.iter().all(|lost| loaded.contains(lost)));
        fresh.close().await.unwrap();
    }
}

/// Judging a write against history loaded from a snapshot reaches what
/// judging it against the same history kept from applying it does, in every
/// receipt case the model comparison checks: the rows and the entries that the
/// snapshot has serve each source check and foreign-key action. Each case is
/// its own test, so they run in parallel.
async fn loaded_history_judges_as_applied_history_in(case: usize) {
    let mut alike = LoadedAlike { compared: 0 };
    received_case(case, &mut alike).await;
    assert!(alike.compared >= 1, "{} changes compared in case {case}", alike.compared);
}

coven_foundation::test_cases! {
    tokio::test;
    loaded_history_judges_as_applied_history_in;
    loaded_history_judges_alike_a_delete_reaching_generated_columns(0);
    loaded_history_judges_alike_a_replace_reaching_generated_columns(1);
    loaded_history_judges_alike_a_cascading_delete(2);
    loaded_history_judges_alike_a_key_changed_and_changed_back(3);
    loaded_history_judges_alike_a_direct_change_beside_a_cascading_delete(4);
    loaded_history_judges_alike_a_delete_whose_trigger_writes_another_members_row(5);
    loaded_history_judges_alike_a_delete_of_another_members_row(6);
    loaded_history_judges_alike_a_cascade_that_fires_a_trigger(7);
    loaded_history_judges_alike_a_key_change_beside_an_insert(8);
    loaded_history_judges_alike_a_forged_set_null_with_an_extra_column(9);
    loaded_history_judges_alike_a_net_change_its_steps_do_not_end_at(10);
    loaded_history_judges_alike_a_delete_reaching_a_code_named_by_value(11);
    loaded_history_judges_alike_a_key_update_reaching_a_code_named_by_value(12);
    loaded_history_judges_alike_a_tag_inserted_before_its_code(13);
    loaded_history_judges_alike_an_album_id_change_through_a_shared_column(14);
    loaded_history_judges_alike_an_album_moved_to_an_artist_the_write_inserts(15);
    loaded_history_judges_alike_an_album_moved_to_an_artist_the_write_never_touches(16);
    loaded_history_judges_alike_two_deletes_with_one_refused(17);
}
