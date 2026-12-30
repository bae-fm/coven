//! A migration that can't run over the rows that landed.
use super::*;
use coven_sync_base::{PendingReason, PendingRecord};

/// Copies each rule's title to a local table that has it once.
const ONCE: &str = "UPDATE notes SET color='once';
     CREATE TABLE names(title TEXT PRIMARY KEY NOT NULL);
     INSERT INTO names SELECT title FROM rules";

/// The two devices with a second rule, `z`, also titled 'first'. Ben gives `x`
/// another title, his app migrates with `new`, and his edit is refused.
async fn one_title_twice(new: App) -> (Group, [Device; 2]) {
    let (group, [ana, ben]) = two().await;
    edit(&ana, "INSERT INTO rules(id,title) VALUES('z','first')").await;
    send(&ana).await;
    ben.read_forward().await;
    edit(&ben, "UPDATE rules SET title='ben' WHERE id='x'").await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    (group, [ana, ben])
}

/// Run passes on `ben` and check that his store's rebuild failed, that further
/// passes queue no marker, and that no raise of the store goes out.
async fn rebuild_fails(ben: &Device) {
    for _ in 0..4 {
        ben.sync.pass().await.unwrap();
        raise(ben).await;
    }
    let waits = ben.database().rebuilds_waiting().await.unwrap();
    assert!(waits[&Audience::Store].failed.is_some(), "{waits:?}");
    let pending = ben.database().pending::<PendingRecord>().await.unwrap();
    assert!(pending.iter().any(|record| record.reason == PendingReason::RebuildFailed));
    assert!(ben.database().store_state().await.unwrap().schema.is_empty());
    let applied = ben.database().applied_slot().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), applied);
}

/// Ana gives the other rule another title on her old app and sends it once her
/// app has migrated. Her raise ends Ben's wait.
#[tokio::test]
async fn a_rebuild_that_cannot_run_ends_with_another_devices_raise() {
    let new = App::new(ONCE);
    let (group, [ana, ben]) = one_title_twice(new).await;
    edit(&ana, "UPDATE rules SET title='ana' WHERE id='z'").await;
    rebuild_fails(&ben).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["first", "ana"], 1).await;
    close([ana, ben]).await;
}

/// The same, with Ana's edit in a slot before Ben's marker: the rebuild runs.
#[tokio::test]
async fn a_rebuild_runs_over_an_edit_that_landed_before_the_marker() {
    let new = App::new(ONCE);
    let (group, [ana, ben]) = one_title_twice(new).await;
    edit(&ana, "UPDATE rules SET title='ana' WHERE id='z'").await;
    send(&ana).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["first", "ana"], 1).await;
    close([ana, ben]).await;
}

/// Ben edits the note after his migration, and his app updates to an addition
/// while the rebuild can't run. Ana's raise ends the wait, and both devices show
/// his edit.
#[tokio::test]
async fn an_edit_after_a_migration_that_cannot_run_stays() {
    let new = App::new(ONCE);
    let (group, [ana, ben]) = one_title_twice(new).await;
    edit(&ana, "UPDATE rules SET title='ana' WHERE id='z'").await;
    let ben = {
        edit(&ben, "UPDATE notes SET label='after'").await;
        rebuild_fails(&ben).await;
        update_app(&group, ben, new.at(4)).await
    };
    rebuild_fails(&ben).await;
    let ana = update_app(&group, ana, new.at(4)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["first", "ana"], 1).await;
    each_shows(&[&ana, &ben], NOTE_LABELS, &["after"], 1).await;
    close([ana, ben]).await;
}

/// The first of Ben's two migrations can't run. Ana's raise to the second one's
/// version ends the wait.
#[tokio::test]
async fn a_first_step_that_cannot_run_waits_for_a_raise() {
    let new = App::new(ONCE).then(STOPS).at(5);
    let (group, [ana, ben]) = one_title_twice(new).await;
    edit(&ana, "UPDATE rules SET title='ana' WHERE id='z'").await;
    rebuild_fails(&ben).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["first.", "ana."], 1).await;
    close([ana, ben]).await;
}

/// Ben's app updates to a build whose migration runs over the rows that landed.
/// The store tries again as it opens.
#[tokio::test]
async fn an_app_whose_migration_is_corrected_rebuilds_the_store() {
    let (group, [ana, ben]) = one_title_twice(App::new(ONCE)).await;
    rebuild_fails(&ben).await;
    let corrected = App::new(
        "UPDATE notes SET color='once';
         CREATE TABLE names(title TEXT PRIMARY KEY NOT NULL);
         INSERT OR IGNORE INTO names SELECT title FROM rules",
    );
    let ben = update_app(&group, ben, corrected).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, corrected).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["first", "first"], 1).await;
    close([ana, ben]).await;
}

/// Ben makes a circle and adds a pin there while the store's rebuild can't run.
/// The pin stays in his queue behind the marker, and goes out once Ana's raise has
/// ended the wait.
#[tokio::test]
async fn edits_of_other_audiences_wait_while_a_rebuild_cannot_run() {
    let new = App::new(ONCE);
    let (group, [ana, ben]) = one_title_twice(new).await;
    edit(&ana, "UPDATE rules SET title='ana' WHERE id='z'").await;
    rebuild_fails(&ben).await;
    let garden = ben.invites().create_circle("Garden".into()).await.unwrap();
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','pin')");
    let pin = edit(&ben, pin).await.position;
    rebuild_fails(&ben).await;
    assert_eq!(app_updates::waiting(&ben).await.last().unwrap().position, pin);
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    add(&ben, &ana, garden).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title FROM pins", &["pin"], 1).await;
    close([ana, ben]).await;
}

/// Ana's old edit of the note lands after Ben's marker, and his app's converter
/// fails on it. His rebuild can't run over it, and Ana's raise, which has her edit
/// migrated, ends the wait.
#[tokio::test]
async fn a_rebuild_whose_converter_fails_ends_with_another_devices_raise() {
    let (group, [ana, ben]) = two().await;
    let new = App { converts: true, ..App::new(UPPER) };
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    edit(&ana, "UPDATE notes SET title='ana'").await;
    let old = app_updates::waiting(&ana).await.pop().unwrap().position;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.sync.pass().await.unwrap();
    assert!(app_updates::waiting(&ben).await.is_empty());
    let ana = update_app(&group, ana, new).await;
    assert_eq!(app_updates::waiting(&ana).await[0].position, old);
    ana.sync.pass().await.unwrap();
    rebuild_fails(&ben).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 1).await;
    each_shows(&[&ana, &ben], NOTES, &["ANA"], 1).await;
    close([ana, ben]).await;
}

/// Garden has two pins with one title, and Ben's app migrates before Ana adds him, so
/// Garden's rebuild can't run. He has raised the store, and Garden has no migration of
/// his to raise, so his edit of the note goes out.
#[tokio::test]
async fn an_edit_goes_out_while_a_newly_joined_circle_cannot_be_rebuilt() {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new(
        "UPDATE notes SET color='once';
         CREATE TABLE names(title TEXT PRIMARY KEY NOT NULL);
         INSERT INTO names SELECT title FROM pins",
    );
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    for id in [PIN, "00000000-0000-4000-8000-000000000002"] {
        let row = format!("(id,audience,title) VALUES('{id}','{garden}','first')");
        edit(&ana, format!("INSERT INTO pins{row}")).await;
    }
    send(&ana).await;
    let ben = update_app(&group, ben, new).await;
    add(&ana, &ben, garden).await;
    for _ in 0..4 {
        ben.sync.pass().await.unwrap();
        raise(&ben).await;
    }
    let waits = ben.database().rebuilds_waiting().await.unwrap();
    assert!(waits[&Audience::Circle(garden)].failed.is_some(), "{waits:?}");

    edit(&ben, "UPDATE notes SET title='ben'").await;
    send(&ben).await;
    let carol = update_app(&group, carol, new).await;
    carol.sync.pass().await.unwrap();
    assert_eq!(read(carol.database(), NOTES).await, ["ben"]);
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('00000000-0000-4000-8000-000000000003','{garden}','pin')");
    let refused = ben.database().write(move |db| Ok(db.execute(&pin, []).map(drop)?)).await;
    assert!(matches!(refused, Err(coven_database::DbError::AudienceReloading(_))), "{refused:?}");
    close([ana, ben, carol]).await;
}
