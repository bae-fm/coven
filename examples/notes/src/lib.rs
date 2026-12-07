//! A notes app's queries, written as an app that uses coven writes them: each
//! statement is a `coven::read!` or `coven::write!` that the build script
//! checks and compiles, and this crate depends on `coven` alone to run them.
//! The list's read takes a `coven::choice!` of the column it sorts by.

use coven::{
    CovenError, CovenHandle, CovenResult, LiveQuery, Migration, SqlRead, SqlWrite, UuidText,
};

/// The app's schema, which its one migration runs and its build compiles the
/// statements against.
pub const SCHEMA: &str = include_str!("../schema.sql");

/// The views the build wrote of the app's fragments that read no input, which
/// its one migration runs after `SCHEMA`.
pub const VIEWS: &str = include_str!(concat!(env!("OUT_DIR"), "/views.sql"));

/// The fingerprint of the schema the build compiled the statements against,
/// coven's part, `SCHEMA` and `VIEWS`, which the app opens its store with
/// (`CovenBuilder::compiled_schema`).
pub const SCHEMA_FINGERPRINT: &str =
    include_str!(concat!(env!("OUT_DIR"), "/schema_fingerprint.json"));

/// The app's one migration: its schema, then the views of its fragments.
pub fn migration() -> Migration {
    Migration::addition_with(1, "initial", |context| {
        context.execute_batch(SCHEMA)?;
        context.execute_batch(VIEWS)?;
        Ok(())
    })
}

coven::fragment!(
    Note,
    r#"
    SELECT n.id, n.title FROM notes AS n
"#
);

/// A note as the list shows it: the rows of the list's read, shaped into a
/// value the live query compares with its last.
#[derive(Clone, Debug, PartialEq)]
pub struct ListedNote {
    /// The note's id, as the database holds it.
    pub id: String,
    /// The note's title.
    pub title: String,
}

coven::choice!(NoteOrder { Title = title, Added = id });

coven::read!(
    NoteList(order: crate::NoteOrder),
    r#"
    SELECT note.* FROM @crate::Note AS note ORDER BY note.{order}, note.id
"#
);

// The state of sync, a view of coven's.
coven::read!(
    SyncLine { state: String },
    r#"
    SELECT s.state FROM coven_sync_state AS s
"#
);

coven::write!(
    AddNote(id: coven::UuidText, title: String),
    r#"
    INSERT INTO notes (id, title) VALUES (:id, :title)
"#
);

coven::write!(
    Retitle(id: coven::UuidText, title: String),
    r#"
    UPDATE notes SET title = :title WHERE id = :id RETURNING title
"#
);

/// Adds a note, and returns how many rows that added.
pub async fn add_note(handle: &CovenHandle, id: UuidText, title: String) -> CovenResult<usize> {
    handle.write(move |sql| Ok::<_, CovenError>(sql.run(&AddNoteParams { id, title })?)).await
}

/// Retitles the note `id`, and returns the title each row it changed now has.
pub async fn retitle(
    handle: &CovenHandle,
    id: UuidText,
    title: String,
) -> CovenResult<Vec<String>> {
    handle
        .write(move |sql| {
            let rows = sql.run_returning(&RetitleParams { id, title })?;
            Ok::<_, CovenError>(rows.into_iter().map(|row| row.title).collect())
        })
        .await
}

/// The notes in `order`, by title or in the order they were added, whose ids
/// are UUIDv7s, as a live query.
pub fn notes(handle: &CovenHandle, order: NoteOrder) -> LiveQuery<Vec<ListedNote>, CovenError> {
    handle.subscribe(NoteListParams { order }).process(|rows: Vec<NoteListRow>| {
        let listed =
            rows.into_iter().map(|row| ListedNote { id: row.note.id, title: row.note.title });
        Ok(listed.collect())
    })
}

/// The state of sync now.
pub async fn sync_state(handle: &CovenHandle) -> CovenResult<String> {
    handle.read(|sql| Ok::<_, CovenError>(sql.fetch_row(&SyncLineParams {})?.state)).await
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
