# Example

This page builds a small notes app to show how coven fits into an app. The app
owns its schema, its UI and its product policy. coven owns the SQLite
connections, recording and merging changes, encrypted sync, members, and files.
They meet at one builder and a handful of methods after that.

The household: Ana creates a store called Household on her phone, connects
Dropbox, invites Ben, and they keep a Gifts list Carol can't read.

## The schema

Notes can be in the store or in a circle; attachments and tags follow their
note. Attachments reference the user's own files.

`schema.sql` is the app's one migration:

```sql
CREATE TABLE notes (
    id TEXT PRIMARY KEY NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    audience TEXT NOT NULL,
    UNIQUE (audience, title)
) STRICT;
CREATE TABLE attachments (
    id TEXT PRIMARY KEY NOT NULL,
    note_id TEXT NOT NULL REFERENCES notes(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    file TEXT
) STRICT;
CREATE TABLE tags (id TEXT PRIMARY KEY NOT NULL) STRICT;
CREATE TABLE note_tags (
    note_id TEXT NOT NULL REFERENCES notes(id) ON DELETE CASCADE,
    tag_id TEXT NOT NULL REFERENCES tags(id) ON DELETE CASCADE,
    PRIMARY KEY (note_id, tag_id)
) STRICT;
CREATE TABLE ui_state (key TEXT PRIMARY KEY, value TEXT) STRICT;  -- local: not declared
```

```rust
use coven::{
    Audience, Coven, DropboxAccess, DropboxLocation, FileColumn, InviteAccess,
    InviteLifetime, MemberRole, Migration, Namespace, OAuthAccess,
    Provenance, RowIdentity, StorageConfig, StoreLayout, SyncState, SyncStatus,
    SqlRead, SqlWrite, SyncedTable, UuidText,
};
use uuid::Uuid;

// The file the build script checks the app's statements against.
const SCHEMA: &str = include_str!("../schema.sql");

fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience"),
        SyncedTable::new("attachments", RowIdentity::IndependentUuid)
            .audience_from("note_id")
            .file_column(FileColumn::new("file").write_once()),
        SyncedTable::new("tags", RowIdentity::SharedKey),
        SyncedTable::new("note_tags", RowIdentity::SharedKey)
            .key_columns(["note_id", "tag_id"])
            .audience_from("note_id"),
    ]
}

fn namespaces() -> Vec<Namespace> {
    vec![Namespace::new("attachments", Provenance::UserProvided, 2 << 30)]
}

fn migrations() -> Vec<Migration> {
    vec![Migration::addition(1, "initial", SCHEMA)]
}
```

Notes and attachments get random UUID keys, so two devices never make the same
one. Tags use shared keys: Ana and Ben each adding the tag "urgent" offline make
one row. `ui_state` isn't declared, so it never leaves the device.
`UNIQUE (audience, title)` includes the audience column, as a unique constraint
on an audience root must ([Circles](/docs/circles#unique-values-don-t-cross-audiences)).
The `file` column holds the id of a file coven keeps a record of, which
staging gives it ([Files](/docs/files#declaring-files)); the store's open
declares the `attachments` namespace those files are in.

## Create the store

```rust
coven::set_keyring_service("com.example.notes")?;

let layout = StoreLayout::new(app_dir);
let handle = Coven::builder(layout.clone())
    .synced_tables(tables())
    .namespaces(namespaces())
    .migrations(migrations())
    .create_store("Household", "Ana's phone", "Ana", |member| format!("person:{member}"), &[], |_, _| Ok(()))
    .await?;
```

`create_store` makes Ana's member keys and the first store key and puts them in
the OS keychain, then creates the store on the phone with Ana as its admin and
her phone as its first device. The store records Ana's name and her private
circle, which the app names from her member id, so each of her devices can
write her profile from them. Creating needs no network. On later launches the app
opens the same store:

```rust
let store = layout.stores().await?[0].id;
let handle = Coven::builder(layout.clone())
    .synced_tables(tables())
    .namespaces(namespaces())
    .migrations(migrations())
    .open(store, |progress| show_progress(progress))
    .await?;
```

## Write and read

The app's queries are compiled statements, which its
[build script](/docs/local-data#compiled-statements) checks against
`schema.sql`:

```rust
coven::write!(AddNote(id: coven::UuidText, title: String, audience: coven::Audience), r#"
    INSERT INTO notes (id, title, audience) VALUES (:id, :title, :audience)
"#);
coven::write!(AddTag(tag: String), r#"
    INSERT INTO tags (id) VALUES (:tag) ON CONFLICT DO NOTHING
"#);
coven::write!(TagNote(note: coven::UuidText, tag: String), r#"
    INSERT INTO note_tags (note_id, tag_id) VALUES (:note, :tag)
"#);
coven::read!(NoteList, r#"
    SELECT n.id, n.title FROM notes AS n ORDER BY n.title
"#);
```

```rust
let note = UuidText(Uuid::now_v7());
handle.write(move |sql| {
    let title = "Groceries".to_owned();
    sql.run(&AddNoteParams { id: note, title, audience: Audience::Store })?;
    sql.run(&AddTagParams { tag: "urgent".to_owned() })?;
    sql.run(&TagNoteParams { note, tag: "urgent".to_owned() })?;
    Ok::<_, CovenError>(())
}).await?;
```

The write commits on the phone at once, rows and its record for upload in one
transaction. A live query reruns whenever a write changes rows it read, whether
the write was Ana's or arrived from another device:

```rust
let mut notes: LiveQuery<_, CovenError> = handle.subscribe(NoteListParams {});
// On a thread that may block.
while let Some(Ok(rows)) = notes.next_blocking() {
    show_notes(rows);
}
```

## Connect storage

Ana chooses a shared Dropbox folder. The app registers its own Dropbox app keys
and a sign-in presenter on the builder; coven runs the sign-in and keeps the
tokens.

```rust
handle.authenticate(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)).await?;
let setup = handle
    .setup_oauth_storage(
        StorageConfig::Dropbox { location: DropboxLocation::SharedFolder { namespace_id } },
        show_setup_step,
    )
    .await?;
show_blurred_qr_code(setup.restore_code.as_str());
```

Setup checks Dropbox, creates the store there, returns Ana's restore code, and
starts syncing. Her note goes out in the next pass. On later launches,
`handle.start_sync()` starts syncing again.

## Show what sync is doing

```rust
let mut status: LiveQuery<_, CovenError> = handle.subscribe(SyncStatus::live());
while let Some(result) = status.next_blocking() {
    let SyncStatus { state, last_synced } = result?;
    show_last_synced(last_synced);
    match state {
        SyncState::Synced => show_line("Synced"),
        SyncState::Syncing(_) => show_line("Syncing…"),
        SyncState::WaitingToSync(_) => show_line("Waiting to sync"),
        SyncState::Offline(_) | SyncState::OfflineWithUnsentChanges(_) => show_line("Offline"),
        // A store that a computer keeps: its name is in `storage_config()`.
        SyncState::ComputerNotReached { .. } => show_line("Can't reach the computer that keeps your notes"),
        SyncState::SignedOut { .. } => offer_sign_in(),
        SyncState::UpdateNeeded(_) => offer_update(),
        other => show_sync_problem(&other),
    }
}
```

The first value is the current state, and each later one a change: a note
written offline turns offline into offline with unsent changes at once. The
app picks the words; coven picks which state shows when several hold. Anything
that can't proceed, such as a file that can't upload or a provider share
waiting for the folder's owner, is also a record in `handle.pending()`, and in
the `coven_pending` view ([Sync](/docs/sync-model#status-and-pending-work)).

## Offer back what was lost

Ben retitles a note while Ana, offline, retitles it too. One title wins on every
device; the other is a lost value the app can show and offer back:

```rust
let mut lost = handle.subscribe_lost_values();
while let Some(Ok(values)) = lost.next_blocking() {
    for value in &values {
        offer_to_restore(value); // e.g. "Ben's title was replaced"
    }
}
```

Restoring a value is an ordinary write, and `dismiss_lost_values` in the same
write drops the loss, on every device ([Merge](/docs/merge#lost-values)).

## Attach a file

```rust
coven::write!(AddAttachment(id: coven::UuidText, note: coven::UuidText, name: String, file: coven::FileId), r#"
    INSERT INTO attachments (id, note_id, name, file) VALUES (:id, :note, :name, :file)
"#);
```

```rust
let attachment = UuidText(Uuid::now_v7());
let lease = files.lease(1).await?;
let prepared = coven::prepare_user_file(&path, &lease, |read| show_progress(read)).await?;
let staged = handle
    .stage_files(move |batch| {
        Ok::<_, CovenError>(batch.put_user_file("attachments", prepared, coven::Place::Cloud))
    })
    .await?;
let file = handle.write(move |sql| {
    let file = sql.put_staged(staged)?;
    let name = "receipt.pdf".to_owned();
    sql.run(&AddAttachmentParams { id: attachment, note, name, file })?;
    Ok::<_, CovenError>(file)
}).await?;
```

The file stays where the user keeps it; coven never moves or changes it. It
uploads in the background. On Ben's laptop the row arrives at once, with the
file on Ana's laptop until its upload completes, and the file downloads when he
opens it:

```rust
let file = handle.file_ref(file).await?;
let lease = files.lease(1).await?;
let bytes = handle.read_file(&file, &lease).await?;
```

## Invite Ben

```rust
let (invite, ben, _) = handle
    .create_invite(
        MemberRole::Member,
        InviteAccess::ProviderAccount { email: "ben@example.com".into() },
        InviteLifetime::SevenDays,
        "Ana".into(),
    )
    .await?;
// A pass shares the folder with Ben's account, then the invite shows its code.
let mut invites = handle.subscribe(Invite::list);
while let Some(open) = invites.next_blocking() {
    let found = open?.into_iter().find(|i| i.id == invite).map(|i| i.stage);
    if let Some(InviteStage::Waiting { code, .. }) = found {
        show_qr_code(&code);
        break;
    }
}
```

Ben is beside Ana, so she shows the invite in person. Ben's phone scans the
code, signs in to his own Dropbox, and calls `join_with_invite`, which writes a
join request and waits. Ana's phone reads and checks the request in its next
sync pass and approves it on its own. A sent invite waits for Ana to compare a
confirmation number instead. The whole flow, and restoring on a new device of
one's own, is on the [Sharing](/docs/sharing#adding-a-person-invites) page.

## Keep the Gifts list from Carol

```rust
// `ben` is the member id Ana's invite fixed for Ben.

let circles = handle.circles();
let gifts = circles.create("Gifts").await?;
circles.add_member(gifts, &ben).await?;

let list = UuidText(Uuid::now_v7());
handle.write(move |sql| {
    let title = "Carol's birthday".to_owned();
    sql.run(&AddNoteParams { id: list, title, audience: Audience::Circle(gifts) })?;
    Ok::<_, CovenError>(())
}).await?;
```

The note, its attachments and its tags are in Gifts: encrypted with the Gifts
key, readable on Ana's and Ben's devices and not on Carol's. Moving a note
between the store and a circle is an `UPDATE` of its `audience` column
([Circles](/docs/circles#moving-rows)).
