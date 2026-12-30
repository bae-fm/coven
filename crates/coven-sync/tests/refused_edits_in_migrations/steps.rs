//! A rebuild of several steps: one for each breaking migration past the version
//! that it starts at.
use super::*;

const DOTS: &str = "UPDATE notes SET label=label||'.',extra=extra||'.'";

/// Ben edits the admins' rule on the old app, and his app's first migration
/// copies the rule to the note's label. He edits the label, and his second
/// migration ends it with a full stop. His edit of the rule is refused, and his
/// edit of the label goes through the second migration.
#[tokio::test]
async fn an_edit_between_two_migrations_goes_through_the_second() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(LABEL_NOTE).then(DOTS);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    edit(&ben, "UPDATE notes SET label='between'").await;
    let ben = update_app(&group, ben, new.at(5)).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], NOTE_LABELS, &["between."], 1).await;
    close([ana, ben]).await;
}

/// The same with an addition between the two migrations and one after them, and
/// an edit of each one's column.
#[tokio::test]
async fn edits_of_columns_that_additions_made_stay_in_a_rebuild() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(LABEL_NOTE).then(DOTS);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new.at(4)).await;
    edit(&ben, "UPDATE notes SET extra='between'").await;
    let ben = update_app(&group, ben, new.at(6)).await;
    edit(&ben, "UPDATE notes SET last='after'").await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(6)).await;
    settle(&[&ana, &ben]).await;
    let columns = "SELECT label||' '||extra||' '||last FROM notes";
    each_shows(&[&ana, &ben], columns, &["first. between. after"], 1).await;
    close([ana, ben]).await;
}

/// Ben updates to version 3, to the addition 4, whose column he edits, and to
/// version 5. Ana's raise to 3 lands above his first marker.
#[tokio::test]
async fn an_edit_of_an_additions_column_stays_when_a_raise_covers_the_first_marker() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then(DOTS);
    let ben = update_app(&group, ben, new).await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, new.at(4)).await;
    edit(&ben, "UPDATE notes SET extra='between'").await;
    let ben = update_app(&group, ben, new.at(5)).await;
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT extra FROM notes", &["between."], 0).await;
    close([ana, ben]).await;
}

/// Ben's app goes to version 5, and he edits the note. Ana's raise to `version`
/// lands: the first migration's, or that of the addition after it. His device runs
/// the second migration over her raise under the marker it has, so his edit comes
/// after it and stays.
async fn an_edit_after_the_newest_migration(version: usize) {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then(STOPS);
    let ben = update_app(&group, ben, new.at(5)).await;
    let marker = ben.database().raise_captures().await.unwrap()[0].through;
    edit(&ben, "UPDATE notes SET color='blue'").await;
    let ana = update_app(&group, ana, new.at(version)).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    ben.read_forward().await;
    let waits = ben.database().rebuilds_waiting().await.unwrap();
    assert_eq!(waits[&Audience::Store].marker, Some(marker));
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title||' '||color FROM notes", &["FIRST. blue"], 0).await;
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_edit_after_the_newest_migration;
    an_edit_after_the_newest_migration_stays_over_a_raise_to_an_older_version(3);
    an_edit_after_the_newest_migration_stays_over_a_raise_at_an_addition(4);
}

/// Ben's edit of the rule is refused, so Garden waits. His two markers land, in one
/// slot or, with `between`, in two with Ana's old edit of the note between them.
/// Ana raises the store alone, to version 3. The second migration copies the note
/// to Garden's pin, which has the note that history has there.
async fn a_circle_whose_store_is_raised_between_its_steps(between: bool, label: &str) {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then("UPDATE pins SET label=(SELECT title FROM notes WHERE id='x')");
    garden_with(&ana, &ben, "pins").await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    if between {
        edit(&ana, "UPDATE notes SET title='ana'").await;
        let ana_sends = ana.database().applied_slot().await.unwrap();
        ben.sync.pass().await.unwrap();
        assert!(ben.database().applied_slot().await.unwrap() >= ana_sends);
    }
    let ana = update_app(&group, ana, new).await;
    raise_store(&ana, 3).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT label FROM pins", &[label], 1).await;
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_circle_whose_store_is_raised_between_its_steps;
    a_circle_reads_the_store_as_raised_between_markers_in_one_slot(false, "FIRST");
    a_circle_reads_the_store_as_raised_between_markers_in_two_slots(true, "ANA");
}

/// Carol raises the store to version 3 before Ben sends anything. His two markers
/// land in two later slots, with her edit of the note at version 3 between them.
/// Garden waits, and the pin has the note as she left it.
#[tokio::test]
async fn a_circle_reads_the_store_past_a_raise_between_two_later_markers() {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new(UPPER).then("UPDATE pins SET label=(SELECT title FROM notes WHERE id='x')");
    let garden = Audience::Circle(garden_with(&ana, &ben, "pins").await);
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    let carol = update_app(&group, carol, new).await;
    carol.sync.pass().await.unwrap();
    raise(&carol).await;
    send(&ben).await;
    edit(&carol, "UPDATE notes SET title='carol'").await;
    send(&carol).await;
    ben.read_forward().await;
    assert!(waits(&ben, &garden).await);
    let ben = update_app(&group, ben, new.at(5)).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT label FROM pins", &["carol"], 1).await;
    close([ana, ben, carol]).await;
}

/// Ben edits the rule between his two migrations, and the second copies it to a
/// pin in Garden. Ana's raise of the store to version 3 lands. With `verdict`
/// refused, Ana makes him a member first. Garden's raise follows the store's, so
/// the pin has the rule that history has.
async fn a_circle_filled_from_the_store(verdict: Verdict, label: &str, lost: usize) {
    let (group, [ana, ben]) = two().await;
    // The first migration leaves the rule, so his edit is of what Ana sent.
    let new = App::new("UPDATE notes SET title=upper(title); UPDATE pins SET title=upper(title)")
        .then("UPDATE pins SET label=(SELECT title FROM rules WHERE id='x')");
    let garden = garden(&ana, &ben).await;
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','first')");
    edit(&ana, pin).await;
    send(&ana).await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, new).await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    if verdict == Refused {
        ben_is(&ana, &ben, MemberRole::Member).await;
    }
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT label FROM pins", &[label], lost).await;
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_circle_filled_from_the_store;
    a_circle_takes_nothing_of_a_refused_store_edit(Refused, "first", 1);
    a_circle_takes_an_accepted_store_edit(Accepted, "ben", 0);
}

/// Ben's app goes to version 5 in one update, over his edit of the rule, which
/// is refused, and Ana raises the store to version 3. Garden's rebuild migrates
/// the pin with the rule that history has.
#[tokio::test]
async fn a_circle_that_waits_reads_the_store_as_raised_by_another_device() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then("UPDATE pins SET label=(SELECT title FROM rules WHERE id='x')");
    let garden = garden(&ana, &ben).await;
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','first')");
    edit(&ana, pin).await;
    send(&ana).await;
    ben.sync.pass().await.unwrap();
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title||' '||label FROM pins", &["FIRST FIRST"], 1).await;
    close([ana, ben]).await;
}

/// Take the snapshot of `device`'s raise of the store to version 3. Its entry fails
/// to land.
async fn take_a_raise(group: &Group, device: &Device) {
    let entry = device.database().applied_slot().await.unwrap() + 2;
    let path = coven_storage::ObjectPath::slot(group.store, entry.try_into().unwrap());
    let failure = (coven_storage::StorageFailure::ProviderUnavailable, 503);
    let faults = coven_storage::test_utils::Faults {
        create_failures: [(path, failure)].into(),
        ..coven_storage::test_utils::Faults::none()
    };
    device.storage.set_faults(faults).await;
    let refused = device.sync.operations().raise_schema(Audience::Store, 3).await;
    assert!(refused.is_err(), "{refused:?}");
    device.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
}

/// Ben's old edit of the note lands between the coverage of Carol's raise of the
/// store and its slot, so each device leaves it out. The migration had copied it to
/// Garden's pin. Garden is rebuilt, and before Ben raises it he edits the seal and
/// migrates again, and that edit is refused. The second rebuild has nothing of
/// either edit.
#[tokio::test]
async fn a_circle_rebuilt_twice_before_its_raise_has_nothing_of_a_store_edit() {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new("UPDATE pins SET label=(SELECT title FROM notes WHERE id='x')")
        .then("UPDATE seals SET title=title||'.'");
    let circle = garden_with(&ana, &ben, "pins").await;
    let garden = Audience::Circle(circle);
    let seal = format!("(id,audience,title) VALUES('{PIN}','{circle}','first')");
    edit(&ana, format!("INSERT INTO seals{seal}")).await;
    send(&ana).await;
    ben.read_forward().await;
    edit(&ben, "UPDATE notes SET title='ben'").await;
    let ben = update_app(&group, ben, new).await;
    let carol = update_app(&group, carol, new).await;
    carol.sync.pass().await.unwrap();
    take_a_raise(&group, &carol).await;
    send(&ben).await;
    let operation = carol.database().operations().await.unwrap()[0].id;
    carol.retry_pending_operation(operation).await.unwrap();
    ben.read_forward().await;
    assert!(waits(&ben, &garden).await);
    // His private circle goes, so that Garden is the one audience left to raise.
    raise(&ben).await;
    ben.sync.pass().await.unwrap();
    let captures = ben.database().raise_captures().await.unwrap();
    assert!(captures.iter().all(|capture| capture.audience == garden), "{captures:?}");
    assert!(!waits(&ben, &garden).await);
    let labels = "SELECT label FROM pins";
    assert_eq!(read(ben.database(), labels).await, ["first"]);

    edit(&ben, "UPDATE seals SET title='ben'").await;
    let ben = update_app(&group, ben, new.at(5)).await;
    ben_is(&carol, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    assert!(waits(&ben, &garden).await);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], labels, &["first"], 2).await;
    each_shows(&[&ana, &ben], "SELECT title FROM seals", &["first."], 2).await;
    close([ana, ben, carol]).await;
}

/// The breaking versions that the store was raised to in the slots that `device`
/// has read.
async fn raises_of_the_store(device: &Device) -> Vec<u32> {
    let history = device.history().await;
    let raises = history.boundaries.iter().filter_map(|coverage| match &coverage.boundary {
        coven_database::Boundary::SchemaChange(raise)
            if raise.snapshot.audience == Audience::Store =>
        {
            Some(raise.number)
        }
        _ => None,
    });
    raises.collect()
}

/// The snapshot of Ben's raise to version 3 is taken. He edits the rule and
/// updates to version 5, and the edit is refused. The raise ends, and his raise to
/// version 5 has the rule without his edit.
#[tokio::test]
async fn a_raise_whose_snapshot_is_taken_ends_at_the_next_breaking_migration() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then(STOPS);
    let ben = update_app(&group, ben, new).await;
    ben.sync.pass().await.unwrap();
    take_a_raise(&group, &ben).await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    let ana = update_app(&group, ana, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    let operation = ben.database().operations().await.unwrap()[0].id;
    ben.retry_pending_operation(operation).await.unwrap();
    settle(&[&ben]).await;
    assert_eq!(raises_of_the_store(&ben).await, [5]);
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST."], 1).await;
    close([ana, ben]).await;
}

/// Ana deletes the note as Ben's app and hers go to version 3, and Ben takes the
/// snapshot of his raise. Both apps go to version 5, and Ana's marker for it
/// lands. Ben edits the note, which his own rows still have. Ana's device reads
/// the edit, and both end with the same rows.
#[tokio::test]
async fn an_edit_after_an_ended_raise_stops_no_device() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER).then(STOPS);
    let ben = update_app(&group, ben, new).await;
    edit(&ana, "DELETE FROM notes").await;
    let ana = update_app(&group, ana, new).await;
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    take_a_raise(&group, &ben).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    ana.sync.pass().await.unwrap();
    let operation = ben.database().operations().await.unwrap()[0].id;
    ben.retry_pending_operation(operation).await.unwrap();
    ben.sync.pass().await.unwrap();
    edit(&ben, "UPDATE notes SET label='ben'").await;
    settle(&[&ben, &ana]).await;
    assert_eq!(raises_of_the_store(&ana).await, [5]);
    each_shows(&[&ana, &ben], NOTE_LABELS, &["ben"], 1).await;
    close([ana, ben]).await;
}
