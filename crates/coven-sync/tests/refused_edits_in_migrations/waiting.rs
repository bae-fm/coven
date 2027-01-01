//! What an audience's device does from the change that turns a verdict until its
//! rebuild commits.
use super::*;
use coven_database::{Replacement, RowAuthorizationFailure};

/// Ben's app migrates over his edit of the rule, and he edits the note after it.
/// The edit of the rule is refused. Until the rebuild commits, his app reads the
/// rows that it had, writes into the store fail, and the edit made after the
/// migration stays in the queue.
#[tokio::test]
async fn the_app_reads_the_rows_from_before_the_wait_until_the_rebuild() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    let after = edit(&ben, "UPDATE notes SET label='after'").await.position;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    assert!(ben.database().rebuilds_waiting().await.unwrap().contains_key(&Audience::Store));
    each_shows(&[&ben], RULES, &["BEN"], 0).await;
    let refused = ben
        .database()
        .write(|db| -> Result<(), DbError> {
            db.execute("UPDATE notes SET label='refused'", [])?;
            Ok(())
        })
        .await;
    assert!(matches!(refused, Err(DbError::AudienceReloading(Audience::Store))), "{refused:?}");
    let sent = app_updates::waiting(&ben).await;
    assert_eq!(sent.last().unwrap().position, after);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 1).await;
    each_shows(&[&ana, &ben], NOTE_LABELS, &["after"], 1).await;
    close([ana, ben]).await;
}

/// Ana makes Ben a member and an admin again. With `Migrates::Between`, his app
/// migrates while history refuses his queued edit, and with `Migrates::First`
/// before that. Either way his edit counts, and it is migrated.
#[derive(Clone, Copy, PartialEq)]
enum Migrates {
    First,
    Between,
}

async fn an_edit_that_counts_again(migrates: Migrates) {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    let ben = match migrates {
        Migrates::First => {
            let ben = update_app(&group, ben, new).await;
            ben_is(&ana, &ben, MemberRole::Member).await;
            ben.read_forward().await;
            ben
        }
        Migrates::Between => {
            ben_is(&ana, &ben, MemberRole::Member).await;
            ben.read_forward().await;
            update_app(&group, ben, new).await
        }
    };
    let shown = read(ben.database(), RULES).await;
    ben_is(&ana, &ben, MemberRole::Admin).await;
    ben.read_forward().await;
    assert_eq!(read(ben.database(), RULES).await, shown);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["BEN"], 0).await;
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_edit_that_counts_again;
    an_edit_refused_after_the_migration_and_accepted_again_is_migrated(Migrates::First);
    an_edit_that_the_migration_saw_refused_and_history_accepts_is_migrated(Migrates::Between);
}

/// Ana's old app edits the note between the slot that Ben's marker read through
/// and the marker's own. His edit of the rule is refused. The rebuild runs at the
/// marker's place, so Ana's edit is one of the rows that it migrates, though the
/// migration drops late writes.
#[tokio::test]
async fn an_old_edit_that_lands_before_the_marker_is_migrated() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    edit(&ana, "UPDATE notes SET title='ana'").await;
    send(&ana).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], NOTES, &["ANA"], 1).await;
    close([ana, ben]).await;
}

/// Ben's app migrates over his edit of the rule, which is refused, and updates
/// to a second breaking migration while the store waits.
#[tokio::test]
async fn an_update_while_the_store_waits_is_one_more_step() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then(STOPS);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    let ben = update_app(&group, ben, new.at(5)).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST."], 1).await;
    close([ana, ben]).await;
}

/// Ben's store waits when Ana adds him to Garden, which has a pin at the old
/// version. Garden has its own marker, and his edit after the migration stays.
#[tokio::test]
async fn a_circle_joined_while_the_store_waits_has_a_rebuild_of_its_own() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','first')");
    edit(&ana, pin).await;
    send(&ana).await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    edit(&ben, "UPDATE notes SET label='after'").await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    let store = async || ben.database().rebuilds_waiting().await.unwrap()[&Audience::Store].marker;
    ben.read_forward().await;
    let marker = store().await;
    add(&ana, &ben, garden).await;
    ben.read_forward().await;
    assert_eq!(store().await, marker);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], NOTE_LABELS, &["after"], 1).await;
    each_shows(&[&ana, &ben], "SELECT title FROM pins", &["FIRST"], 1).await;
    close([ana, ben]).await;
}

/// Ben leaves Garden and is added to it again, after his app migrated. Ana's old
/// pin landed while he was out, so it is one of the rows that he migrates.
#[tokio::test]
async fn a_circle_left_and_joined_again_is_migrated_as_it_is_then() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    let garden = garden(&ana, &ben).await;
    let ben = update_app(&group, ben, new).await;
    ana.sync.keys().remove_circle_member(garden, ben.identity.member()).await.unwrap();
    ben.read_forward().await;
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','first')");
    edit(&ana, pin).await;
    send(&ana).await;
    ben.read_forward().await;
    add(&ana, &ben, garden).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title FROM pins", &["FIRST"], 0).await;
    close([ana, ben]).await;
}

/// Ben makes Garden on his new app and adds a pin. He edits the rule before his
/// second migration, which copies it to the pin, and the edit is refused. The
/// rebuild runs the second migration over the pin again.
#[tokio::test]
async fn a_circle_made_after_the_first_migration_keeps_its_rows() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then("UPDATE pins SET label=(SELECT title FROM rules WHERE id='x')");
    let ben = update_app(&group, ben, new).await;
    let garden = ben.invites().create_circle("Garden".into()).await.unwrap();
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','pin')");
    edit(&ben, pin).await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    let ana = update_app(&group, ana, new).await;
    add(&ben, &ana, garden).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title||' '||label FROM pins", &["pin FIRST"], 1).await;
    close([ana, ben]).await;
}

/// The same with a second migration that copies the note's title, which Ben edits
/// between the two as well. That edit counts, and the pin has its title.
#[tokio::test]
async fn a_circle_made_after_the_first_migration_reads_the_stores_later_edits() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then("UPDATE pins SET label=(SELECT title FROM notes WHERE id='x')");
    let ben = update_app(&group, ben, new).await;
    let garden = ben.invites().create_circle("Garden".into()).await.unwrap();
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','pin')");
    edit(&ben, pin).await;
    edit(&ben, "UPDATE notes SET title='counts'").await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    let ana = update_app(&group, ana, new).await;
    add(&ben, &ana, garden).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title||' '||label FROM pins", &["pin counts"], 1).await;
    close([ana, ben]).await;
}

/// Carol makes Garden with a pin on version 3, before anybody raised the store, and
/// updates to version 5, so the pin is captured and lands before her raise. Ben's app
/// goes from version 2 to version 5, and she adds him. No marker of his made the
/// store's rows at version 3, which his second migration changes and reads, so the
/// rebuild makes them where his marker is, and he raises Garden.
#[tokio::test]
async fn a_circle_another_member_made_ahead_of_the_store_reads_the_stores_rows_migrated() {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new(UPPER).then(
        "UPDATE rules SET title=title||'.'; UPDATE pins SET label=(SELECT title FROM rules WHERE id='x')",
    );
    let carol = update_app(&group, carol, new).await;
    let garden = carol.invites().create_circle("Garden".into()).await.unwrap();
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','pin')");
    edit(&carol, pin).await;
    carol.sync.pass().await.unwrap();
    let carol = update_app(&group, carol, new.at(5)).await;
    carol.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, new.at(5)).await;
    add(&carol, &ben, garden).await;
    settle(&[&ben]).await;
    let raise = ben.history().await.state.schema[&Audience::Circle(garden)].clone();
    assert_eq!((raise.number, raise.snapshot.device), (5, ben.device_id()));
    settle(&[&carol, &ben]).await;
    each_shows(&[&carol, &ben], RULES, &["FIRST."], 0).await;
    each_shows(&[&carol, &ben], "SELECT title||' '||label FROM pins", &["pin FIRST."], 0).await;
    close([ana, ben, carol]).await;
}

/// Ben makes two edits, and his app migrates over both. The first lands while he
/// is an admin, and the second after Ana makes him a member: the raise has the
/// first migrated and nothing of the second.
#[tokio::test]
async fn of_two_captured_edits_the_one_that_counts_is_migrated() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    send(&ben).await;
    edit(&ben, "UPDATE rules SET title='second'").await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["BEN"], 1).await;
    close([ana, ben]).await;
}

/// The migration copies the rule, which Ben edited, to a pin in Garden, a circle
/// he already reads. The edit is refused, so Garden waits as the store does, and
/// the pin has the rule that landed.
#[tokio::test]
async fn a_circle_waits_when_its_migration_read_a_refused_store_edit() {
    let (group, [ana, ben]) = two().await;
    let new = App::new("UPDATE pins SET label=(SELECT title FROM rules WHERE id='x')");
    let garden = garden(&ana, &ben).await;
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','pin')");
    edit(&ana, pin).await;
    send(&ana).await;
    ben.read_forward().await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    let waits = ben.database().rebuilds_waiting().await.unwrap();
    assert!(waits.contains_key(&Audience::Circle(garden)), "{waits:?}");
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT label FROM pins", &["first"], 1).await;
    close([ana, ben]).await;
}

/// Ana's old app resets the store while Ben's store waits. A reset ignores each
/// write that had not read it, so his edits before it are gone, with no lost
/// value, and both devices show the reset's rows migrated.
#[tokio::test]
async fn a_reset_while_the_store_waits_ends_its_edits() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    edit(&ben, "UPDATE notes SET label='after'").await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    ana.sync.operations().reset(Audience::Store).await.unwrap();
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 0).await;
    each_shows(&[&ana, &ben], NOTE_LABELS, &["none"], 0).await;
    close([ana, ben]).await;
}

/// Ana removes Ben from Garden with his edit of the seal still queued, once Garden
/// waits for its rebuild when `waiting`. Nothing of Garden waits on his device any
/// more, his later edits go out, and Garden is Ana's alone.
async fn a_member_leaves_a_circle_that_the_migration_changed(waiting: bool) {
    let (group, [ana, ben]) = two().await;
    let new = App::new("UPDATE seals SET title=upper(title)");
    let in_passes = || app_updates::App { raises: Raises::InPasses, ..new.into() };
    let garden = garden_with(&ana, &ben, "seals").await;
    edit(&ben, "UPDATE seals SET title='ben'").await;
    let ben = update_app(&group, ben, in_passes()).await;
    if waiting {
        ben_is(&ana, &ben, MemberRole::Member).await;
        ben.read_forward().await;
    }
    assert_eq!(waits(&ben, &Audience::Circle(garden)).await, waiting);
    ana.sync.keys().remove_circle_member(garden, ben.identity.member()).await.unwrap();
    ben.read_forward().await;
    assert!(!waits(&ben, &Audience::Circle(garden)).await);
    edit(&ben, "UPDATE notes SET label='after'").await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, in_passes()).await;
    settle(&[&ana, &ben]).await;
    assert_eq!(read(ana.database(), SEALS).await, ["FIRST"]);
    for device in [&ana, &ben] {
        assert_eq!(read(device.database(), NOTE_LABELS).await, ["after"]);
    }
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_member_leaves_a_circle_that_the_migration_changed;
    a_circle_that_the_member_leaves_before_its_raise_holds_nothing_back(false);
    a_circle_that_the_member_leaves_while_it_waits_holds_nothing_back(true);
}

const SEALS: &str = "SELECT title FROM seals";

/// Ben edits Garden's seal before each of his two migrations, and Ana refuses
/// each edit after the migration. The store is raised before the second, so
/// Garden alone is rebuilt a second time.
#[tokio::test]
async fn a_circle_rebuilt_twice_has_nothing_of_either_edit() {
    let (group, [ana, ben]) = two().await;
    let new =
        App::new("UPDATE seals SET title=upper(title)").then("UPDATE seals SET title=title||'.'");
    let garden = Audience::Circle(garden_with(&ana, &ben, "seals").await);
    edit(&ben, "UPDATE seals SET title='one'").await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    each_shows(&[&ben], SEALS, &["FIRST"], 1).await;

    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    ben_is(&ana, &ben, MemberRole::Admin).await;
    ben.read_forward().await;
    edit(&ben, "UPDATE seals SET title='two'").await;
    let ben = update_app(&group, ben, new.at(5)).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    assert!(waits(&ben, &garden).await);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], SEALS, &["FIRST."], 2).await;
    close([ana, ben]).await;
}

/// Ben's old edit of the note lands above Ana's raise of the store, and the
/// migration drops late old writes. His migration had copied the edit to a pin in
/// Garden, so Garden is rebuilt with the note that history has.
#[tokio::test]
async fn a_circle_takes_nothing_of_a_store_edit_that_a_raise_leaves_out() {
    let (group, [ana, ben]) = two().await;
    let new = App::new("UPDATE pins SET label=(SELECT title FROM notes WHERE id='x')");
    garden_with(&ana, &ben, "pins").await;
    edit(&ben, "UPDATE notes SET title='ben'").await;
    let ben = update_app(&group, ben, new).await;
    let ana = update_app(&group, ana, new).await;
    raise_store(&ana, 3).await;
    settle(&[&ben]).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], PIN_LABELS, &["first"], 1).await;
    close([ana, ben]).await;
}

const PIN_LABELS: &str = "SELECT label FROM pins";

/// Ben's store waits when a floor passes the slot that he would read next. He
/// loads the floor, whose store snapshot is below his version, and the rebuild
/// still runs under his migration's marker, with Ana's later edit migrated.
#[tokio::test]
async fn a_load_while_the_store_waits_keeps_its_marker() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    let marker = ben.database().rebuilds_waiting().await.unwrap()[&Audience::Store].marker;
    let applied = ben.database().applied_slot().await.unwrap();
    for title in ["one", "two"] {
        edit(&ana, format!("UPDATE notes SET title='{title}'")).await;
        send(&ana).await;
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    }
    let past_grace = coven_sync_base::GRACE + std::time::Duration::from_secs(1);
    group.clock.set(std::time::UNIX_EPOCH + past_grace);
    ana.retain_sequence().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > applied + 1);
    ben.read_forward().await;
    let waiting = ben.database().rebuilds_waiting().await.unwrap();
    assert_eq!(waiting[&Audience::Store].marker, marker);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 1).await;
    each_shows(&[&ana, &ben], NOTES, &["TWO"], 1).await;
    close([ana, ben]).await;
}

/// Ben's old app prepares Garden, and its entry lands once his app has migrated,
/// at `version`: the migration's own, or an addition after it. His next migration
/// copies the rule to Garden's pin. His edit of the rule is refused, and the
/// rebuild has the pin with the rule that landed.
async fn a_circle_prepared_on_the_old_app(version: usize) {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then("UPDATE pins SET label=(SELECT title FROM rules WHERE id='x')");
    let entry = ben.database().applied_slot().await.unwrap() + 1;
    let path = coven_storage::ObjectPath::slot(group.store, entry.try_into().unwrap());
    let failure = (coven_storage::StorageFailure::ProviderUnavailable, 503);
    let faults = coven_storage::test_utils::Faults {
        create_failures: [(path, failure)].into(),
        ..coven_storage::test_utils::Faults::none()
    };
    ben.storage.set_faults(faults).await;
    let refused = ben.invites().create_circle("Garden".into()).await;
    assert!(refused.is_err(), "{refused:?}");
    ben.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let ben = update_app(&group, ben, new.at(version)).await;
    let operation = ben.database().operations().await.unwrap()[0].id;
    ben.retry_pending_operation(operation).await.unwrap();
    let state = ben.database().store_state().await.unwrap();
    let garden = *state.circles.iter().find(|(_, circle)| circle.name == "Garden").unwrap().0;
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','pin')");
    edit(&ben, pin).await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    add(&ben, &ana, garden).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title||' '||label FROM pins", &["pin FIRST"], 1).await;
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_circle_prepared_on_the_old_app;
    a_circle_prepared_on_the_old_app_is_rebuilt_from_its_entry(3);
    a_circle_whose_entry_applies_at_an_addition_is_rebuilt_from_its_entry(4);
}

/// Ben's store and Garden wait. Carol's new app makes a circle, Shed, at his version
/// and adds him. She then raises the store and Garden, and edits the note and a pin. A
/// floor names snapshots that cover her edits, so his load of Shed goes on to the floor
/// and loads the raised store and Garden with it, which ends both waits. With `leaves`,
/// she has then also taken him out of Garden, which keeps the rows that he had.
async fn a_load_of_another_circle_past_the_raises(leaves: bool) {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new("UPDATE notes SET title=upper(title); UPDATE pins SET title=upper(title)");
    let garden = garden_with(&ana, &ben, "pins").await;
    add(&ana, &carol, garden).await;
    let seal = format!("(id,audience,title) VALUES('{PIN}','{garden}','first')");
    edit(&ana, format!("INSERT INTO seals{seal}")).await;
    send(&ana).await;
    ben.read_forward().await;
    edit(&ben, format!("{BEN};UPDATE seals SET title='ben'")).await;
    let in_passes = app_updates::App { raises: Raises::InPasses, ..new.into() };
    let ben = update_app(&group, ben, in_passes).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    for audience in [Audience::Store, Audience::Circle(garden)] {
        assert!(waits(&ben, &audience).await);
    }
    // His device passes this pin unread.
    let id = "00000000-0000-4000-8000-000000000002";
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{id}','{garden}','second')");
    edit(&ana, pin).await;
    send(&ana).await;
    carol.read_forward().await;
    let carol = update_app(&group, carol, new).await;
    let shed = carol.invites().create_circle("Shed".into()).await.unwrap();
    ben.read_forward().await;
    let applied = ben.database().applied_slot().await.unwrap();

    add(&carol, &ben, shed).await;
    let captures = carol.database().raise_captures().await.unwrap();
    raise(&carol).await;
    let edits =
        format!("UPDATE notes SET title='carol';UPDATE pins SET title='carol' WHERE id='{id}'");
    edit(&carol, edits).await;
    send(&carol).await;
    if leaves {
        carol.sync.keys().remove_circle_member(garden, ben.identity.member()).await.unwrap();
    }
    // A floor names a snapshot of each audience.
    let raised = captures.into_iter().map(|capture| capture.audience);
    for audience in raised.chain([Audience::Circle(shed)]) {
        carol.sync.operations().snapshot(audience).await.unwrap();
    }
    carol.retain_sequence().await.unwrap();
    assert!(carol.stored_floor().await.header.first.get() <= applied + 1);

    let pins = read(ben.database(), PINS).await;
    // The pass reads the floor first.
    ben.sync.pass().await.unwrap();
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    assert_eq!(read(ben.database(), NOTES).await, ["carol"]);
    let raised = vec!["FIRST".to_string(), "carol".to_string()];
    assert_eq!(read(ben.database(), PINS).await, if leaves { pins } else { raised });
    settle(&[&ben, &carol]).await;
    // Each lists the rule and the seal. Once Ben has left Garden, his device
    // merges his edit of the seal from its own record, where the raise that it
    // didn't load judges nothing (§15.8): only an admin may make that edit.
    // Carol's device, and his while he reads Garden, lose it to the raise.
    each_shows(&[&carol], NOTES, &["carol"], 2).await;
    each_shows(&[&ben], NOTES, &["carol"], 2).await;
    let lost = ben.database().lost_values().await.unwrap();
    let seal = lost.iter().find(|value| value.table == "seals").unwrap();
    let not_admin = matches!(
        seal.replaced_by,
        Replacement::NotAuthorized { reason: RowAuthorizationFailure::NotAdmin, .. }
    );
    assert_eq!(not_admin, leaves, "{seal:?}");
    close([ana, ben, carol]).await;
}

const PINS: &str = "SELECT title FROM pins ORDER BY id";

coven_foundation::test_cases! {
    tokio::test;
    a_load_of_another_circle_past_the_raises;
    a_load_of_another_circle_past_the_raises_ends_the_waits(false);
    a_load_of_another_circle_past_the_raise_of_a_left_one_keeps_its_rows(true);
}

/// Ben's store and Garden wait. Carol's new app makes a circle, Shed, at his version
/// and adds him. Ana updates and sends the edits that she made on the old app, and a
/// floor follows. His load of Shed goes on to the floor and passes her edits unread:
/// the rebuilds read them. With `leaves`, she has also taken him out of Garden.
async fn a_load_of_another_circle_past_old_edits(leaves: bool) {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new("UPDATE notes SET title=upper(title); UPDATE pins SET title=upper(title)");
    let garden = garden_with(&ana, &ben, "pins").await;
    let seal = format!("(id,audience,title) VALUES('{PIN}','{garden}','first')");
    edit(&ana, format!("INSERT INTO seals{seal}")).await;
    send(&ana).await;
    ben.read_forward().await;
    edit(&ben, format!("{BEN};UPDATE seals SET title='ben'")).await;
    let in_passes = app_updates::App { raises: Raises::InPasses, ..new.into() };
    let ben = update_app(&group, ben, in_passes).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    for audience in [Audience::Store, Audience::Circle(garden)] {
        assert!(waits(&ben, &audience).await);
    }
    // His device passes this pin unread.
    let id = "00000000-0000-4000-8000-000000000002";
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{id}','{garden}','second')");
    edit(&ana, pin).await;
    send(&ana).await;
    for audience in [Audience::Store, Audience::Circle(garden)] {
        ana.sync.operations().snapshot(audience).await.unwrap();
    }
    edit(&ana, format!("UPDATE notes SET title='ana';UPDATE pins SET title='ana' WHERE id='{id}'"))
        .await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    let shed = carol.invites().create_circle("Shed".into()).await.unwrap();
    ben.read_forward().await;

    add(&carol, &ben, shed).await;
    send(&ana).await;
    if leaves {
        ana.sync.keys().remove_circle_member(garden, ben.identity.member()).await.unwrap();
    }
    carol.read_forward().await;
    carol.sync.operations().snapshot(Audience::Circle(shed)).await.unwrap();
    carol.retain_sequence().await.unwrap();
    let floor = carol.stored_floor().await;

    let shown = [read(ben.database(), NOTES).await, read(ben.database(), PINS).await];
    ben.history.found_floor(&mut *ben.history.lock().await, Some(floor));
    ben.read_forward().await;
    assert!(waits(&ben, &Audience::Store).await);
    assert_eq!(waits(&ben, &Audience::Circle(garden)).await, !leaves);
    assert_eq!([read(ben.database(), NOTES).await, read(ben.database(), PINS).await], shown);
    // Read by his new app, her old edits would be lost values.
    let lost = ben.database().lost_values().await.unwrap();
    assert!(lost.iter().all(|value| value.table == "seals"), "{lost:?}");
    settle(&[&ana, &ben]).await;
    assert_eq!(read(ben.database(), NOTES).await, ["ANA"]);
    if !leaves {
        assert_eq!(read(ben.database(), PINS).await, ["FIRST", "ANA"]);
    }
    close([ana, ben, carol]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_load_of_another_circle_past_old_edits;
    a_load_of_another_circle_leaves_the_rows_of_a_waiting_audience(false);
    a_load_that_ends_a_circles_wait_reads_none_of_its_later_parts(true);
}

/// Carol adds Ben to a circle at his version, and then to Garden, which is below it.
/// His load of the first goes on to the floor, past the slot that added him to Garden.
/// Garden waits for its rebuild, as after a slot of its own. With `leaves`, she has then
/// taken him out of Garden again, so nothing of it waits.
async fn a_load_past_an_addition_to_an_older_circle(leaves: bool) {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new("UPDATE pins SET title=upper(title)");
    let garden = garden_with(&ana, &carol, "pins").await;
    for audience in [Audience::Store, Audience::Circle(garden)] {
        ana.sync.operations().snapshot(audience).await.unwrap();
    }
    ben.read_forward().await;
    let ben = update_app(&group, ben, new).await;
    let carol = update_app(&group, carol, new).await;
    let shed = carol.invites().create_circle("Shed".into()).await.unwrap();
    add(&carol, &ben, shed).await;
    add(&carol, &ben, garden).await;
    if leaves {
        carol.sync.keys().remove_circle_member(garden, ben.identity.member()).await.unwrap();
    }
    carol.sync.operations().snapshot(Audience::Circle(shed)).await.unwrap();
    carol.retain_sequence().await.unwrap();
    let floor = carol.stored_floor().await;

    ben.history.found_floor(&mut *ben.history.lock().await, Some(floor));
    ben.read_forward().await;
    assert_eq!(waits(&ben, &Audience::Circle(garden)).await, !leaves);
    settle(&[&ben, &carol]).await;
    each_shows(&[&carol], PINS, &["FIRST"], 0).await;
    each_shows(&[&ben], PINS, if leaves { &[] } else { &["FIRST"] }, 0).await;
    close([ana, ben, carol]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_load_past_an_addition_to_an_older_circle;
    a_load_past_an_addition_to_an_older_circle_rebuilds_that_circle(false);
    a_load_past_a_stay_in_an_older_circle_rebuilds_nothing(true);
}
