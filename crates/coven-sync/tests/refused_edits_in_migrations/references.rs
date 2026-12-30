//! References, owners and rows of other audiences around a rebuild.
use super::*;

const FOLDERS: &str = "SELECT folder FROM books";

/// The migration puts the book into the folder that the rule names, or, with
/// `NAMED_BEN`, into Ben's folder where the rule is his. Ben then moves the book to
/// another folder. His edit of the rule is refused. Where the rebuilt migration
/// puts the book into a folder too, each device takes his move. Where it doesn't,
/// no write gives the folder that he moved the book from, so his move is a lost
/// value on each device.
async fn a_move_of_a_book_that_the_migration_had_put_in_a_folder(
    third: &'static str,
    folder: &str,
    lost: usize,
) {
    let (group, [ana, ben]) = two().await;
    let new = App::new(third);
    let folders = "INSERT INTO folders(id,title) VALUES('first','a'),('ben','b'),('own','c');
         INSERT INTO books(id) VALUES('b')";
    edit(&ana, folders).await;
    send(&ana).await;
    ben.read_forward().await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    each_shows(&[&ben], FOLDERS, &["ben"], 0).await;
    edit(&ben, "UPDATE books SET folder='own'").await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], FOLDERS, &[folder], lost).await;
    close([ana, ben]).await;
}

const NAMED: &str = "UPDATE books SET folder=(SELECT title FROM rules WHERE id='x')";
const NAMED_BEN: &str =
    "UPDATE books SET folder='ben' WHERE EXISTS(SELECT 1 FROM rules WHERE title='ben')";

coven_foundation::test_cases! {
    tokio::test;
    a_move_of_a_book_that_the_migration_had_put_in_a_folder;
    a_move_from_a_folder_that_the_rebuilt_migration_changes_counts(NAMED, "own", 1);
    a_move_from_a_folder_that_the_rebuilt_migration_does_not_set_is_lost(NAMED_BEN, "none", 2);
}

/// Ben's migration makes a card in Garden, because the rule is his, and he moves
/// the card to the store. His edit of the rule is refused, so the rebuilt migration
/// makes no card. Ana, who reads Garden, and Carol, who doesn't, both have the card
/// in the store, and it is Ben's.
#[tokio::test]
async fn a_copy_of_a_row_that_the_rebuilt_migration_does_not_make_is_its_writers() {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new(
        "INSERT INTO cards(id,audience,title) SELECT id,audience,'made' FROM pins
           WHERE EXISTS(SELECT 1 FROM rules WHERE title='ben')",
    );
    garden_with(&ana, &ben, "pins").await;
    edit(&ben, BEN).await;
    let ben = update_app(&group, ben, new).await;
    edit(&ben, "UPDATE cards SET audience='store'").await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&ana, &ben, &carol]).await;
    for device in [&ana, &ben, &carol] {
        let card = read(device.database(), "SELECT title||' '||audience FROM cards").await;
        assert_eq!(card, ["made store"]);
    }
    for device in [&ana, &carol] {
        let taken = device
            .database()
            .write(|db| -> Result<(), DbError> {
                db.execute("UPDATE cards SET title='taken'", [])?;
                Ok(())
            })
            .await;
        let Err(DbError::NotOwner { owner, .. }) = taken else {
            panic!("the card is another member's: {taken:?}");
        };
        assert_eq!(owner, ben.identity.member());
    }
    close([ana, ben, carol]).await;
}

/// Garden waits on Ben's device, with Ana's card on the note. The store doesn't
/// wait, and Carol, who isn't in Garden, deletes the note. The card goes with it at
/// once, and stays out of Garden after the rebuild.
#[tokio::test]
async fn a_deleted_note_takes_a_card_out_of_a_circle_that_waits() {
    let (group, [ana, ben, carol]) = three().await;
    let new = App::new("UPDATE seals SET title=upper(title)");
    let garden = garden_with(&ana, &ben, "seals").await;
    let card = format!("(id,audience,title,note) VALUES('{PIN}','{garden}','card','x')");
    edit(&ana, format!("INSERT INTO cards{card}")).await;
    send(&ana).await;
    ben.read_forward().await;
    edit(&ben, "UPDATE seals SET title='ben'").await;
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    let carol = update_app(&group, carol, new).await;
    carol.sync.pass().await.unwrap();
    raise(&carol).await;
    edit(&carol, "DELETE FROM notes").await;
    send(&carol).await;
    ben.read_forward().await;
    let garden = Audience::Circle(garden);
    assert!(waits(&ben, &garden).await && !waits(&ben, &Audience::Store).await);
    let cards = "SELECT title FROM cards";
    assert!(read(ben.database(), cards).await.is_empty());
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben, &carol]).await;
    for device in [&ana, &ben] {
        assert!(read(device.database(), cards).await.is_empty());
        assert_eq!(read(device.database(), "SELECT title FROM seals").await, ["FIRST"]);
    }
    assert_eq!(
        ana.database().lost_values().await.unwrap(),
        ben.database().lost_values().await.unwrap()
    );
    close([ana, ben, carol]).await;
}
