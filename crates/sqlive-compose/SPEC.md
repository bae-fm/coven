# sqlive-compose

sqlive-compose composes an app's reads and writes from SQL fragments while the
app compiles. The parts of the app, its domains, write the SELECTs they offer to
others as *fragments*. A screen's *read* names the fragments it needs, and the
compiler puts them together into one SQL statement, checks that statement
against the app's schema, and generates the Rust types its rows decode into. The
statement is a constant in the app's code, and the app runs it as a live query
of [sqlive](../sqlive/SPEC.md): a query that runs again when a write changes
what it read. The compiler also builds the statement's footprint, which says
what sqlive narrows such a query by, so that sqlive builds none as the app runs.
A *write* is one INSERT, REPLACE, UPDATE or DELETE that the compiler composes
and checks the same way, which the app runs in place of SQL text it wrote by
hand (section 11). [relay](https://relay.dev) composes GraphQL the same way: each
component writes a fragment, and relay's compiler builds one operation from the
fragments a page names.

The examples in this document come from an issue tracker. Its domains are
issues, people, labels and comments, each in a crate of its own, and its screens
are in the crate `tracker`. Its schema holds these tables:

```sql
CREATE TABLE people (
    id TEXT NOT NULL PRIMARY KEY,
    name TEXT NOT NULL,
    photo BLOB NOT NULL
) STRICT;
CREATE TABLE projects (
    id TEXT NOT NULL PRIMARY KEY,
    name TEXT NOT NULL
) STRICT;
CREATE TABLE issues (
    id TEXT NOT NULL PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects (id),
    number INTEGER NOT NULL,
    title TEXT NOT NULL,
    state TEXT NOT NULL,
    author_id TEXT NOT NULL REFERENCES people (id),
    assignee_id TEXT REFERENCES people (id),
    opened_at INTEGER NOT NULL
) STRICT;
CREATE TABLE labels (
    id TEXT NOT NULL PRIMARY KEY,
    name TEXT NOT NULL,
    hidden INTEGER NOT NULL
) STRICT;
CREATE TABLE issue_labels (
    issue_id TEXT NOT NULL REFERENCES issues (id),
    label_id TEXT NOT NULL REFERENCES labels (id),
    PRIMARY KEY (issue_id, label_id)
) STRICT;
CREATE TABLE comments (
    id TEXT NOT NULL PRIMARY KEY,
    issue_id TEXT NOT NULL REFERENCES issues (id),
    author_id TEXT NOT NULL REFERENCES people (id),
    body TEXT NOT NULL,
    written_at INTEGER NOT NULL
) STRICT;
CREATE TABLE comment_reads (
    issue_id TEXT NOT NULL,
    person_id TEXT NOT NULL,
    read_at INTEGER NOT NULL,
    PRIMARY KEY (issue_id, person_id)
) STRICT;
```

The people crate offers a person as a fragment. The `fragment!` macro takes a
header, which Rust parses, and the SQL in a raw string. The header names the
fragment and, in braces, gives the Rust type of each column whose type the
schema alone doesn't give:

```rust
// people/src/lib.rs
sqlive_compose::fragment!(Person { person_id: PersonId }, r#"
    SELECT p.id AS person_id, p.name, p.photo
    FROM people AS p
"#);
```

The issues crate offers `Issue` and `Project` the same way:

```rust
// issues/src/lib.rs
sqlive_compose::fragment!(
    Issue {
        issue_id: IssueId,
        project_id: ProjectId,
        state: IssueState,
        author_id: PersonId,
        assignee_id: Option<PersonId>,
        opened_at: Timestamp,
    },
    r#"
    SELECT i.id AS issue_id, i.project_id, i.number, i.title, i.state,
           i.author_id, i.assignee_id, i.opened_at
    FROM issues AS i
"#);

sqlive_compose::fragment!(Project { project_id: ProjectId }, r#"
    SELECT j.id AS project_id, j.name
    FROM projects AS j
"#);
```

The issue page draws an issue with its author and its project. Its `read!` macro
names the request's fields in the header and, in the SQL, names each fragment
after an `@`, with the fragment's Rust path. Naming a fragment in SQL this way
is a *spread*:

```rust
// tracker/src/issue_page.rs
sqlive_compose::read!(IssuePage(issue: Option<IssueId>), r#"
    SELECT issue.*, author.*, project.*
    FROM @issues::Issue AS issue
    JOIN @people::Person AS author ON author.person_id = issue.author_id
    JOIN @issues::Project AS project ON project.project_id = issue.project_id
    WHERE issue.issue_id = :issue
"#);
```

None of these fragments reads a value from outside, so the compiler writes each
as a view of the app's schema, named for its crate and its name in lowercase.
Each crate's views are its *view part*, which the app runs as part of its schema
(section 10):

```sql
-- the view part of issues
CREATE VIEW issues__issue AS SELECT i.id AS issue_id, i.project_id, i.number, i.title,
    i.state, i.author_id, i.assignee_id, i.opened_at FROM issues AS i;
CREATE VIEW issues__project AS SELECT j.id AS project_id, j.name FROM projects AS j;
-- the view part of people
CREATE VIEW people__person AS SELECT p.id AS person_id, p.name, p.photo FROM people AS p;
```

The compiler replaces each spread with the name of its fragment's view:

```sql
SELECT issue.*, author.*, project.*
FROM issues__issue AS issue
JOIN people__person AS author ON author.person_id = issue.author_id
JOIN issues__project AS project ON project.project_id = issue.project_id
WHERE issue.issue_id = :issue
```

So the SQL of such a fragment appears once in the app's schema, however many
reads spread it. A crate that no schema lists, such as an interface's crate
that spreads fragments of its own over the domains' fragments, says so in its
build, and the compiler writes each of its fragments that reads no value from
outside as a WITH entry of the statements that spread it instead, as it does a
fragment with parameters (sections 4 and 10). Section 3 shows where the SQL
of a fragment that reads values from outside goes.

The compiler also generates the row type, which holds one field for each spread,
typed as that fragment's type:

```rust
pub struct IssuePageRow {
    pub(crate) issue: issues::Issue,
    pub(crate) author: people::Person,
    pub(crate) project: issues::Project,
}
```

The app's build script runs the compiler once for each crate that writes
fragments or reads. The macros themselves only include the Rust that the
compiler wrote.

## 1. Why a read is one statement

A one-shot read can be a Rust closure that runs several statements in one
snapshot of the database. Written that way, the issue page's read reads the
issue, then reads the author that the issue names, and reads the assignee only
when the issue has one:

```rust
let issue = sql.query_row("SELECT … FROM issues WHERE id = ?1", [id], issue_of)?;
let person = "SELECT … FROM people WHERE id = ?1";
let author = sql.query_row(person, [&issue.author_id], person_of)?;
let assignee = match &issue.assignee_id {
    Some(id) => Some(sql.query_row(person, [id], person_of)?),
    None => None,
};
```

The second statement binds a value that the first returned, and Rust decides
whether the third runs. No build step can read that query as a whole: the SQL is
in pieces between lines of Rust, and what the code reads depends on the data. A
column that a later migration renames fails when the statement runs.

A read composed into one statement can hold neither form. One `SELECT` has no
statement before it to take a value from, and Rust runs only after the row is
read. So the whole read is one constant, and the build can prepare it against
the schema, give each of its columns a type, and ask sqlive what it depends on
(section 8).

The closure above reads one snapshot, so its statements agree with each other,
as one statement's parts do. A live query takes statements alone, each bound by
its own values (sqlive's spec, section 3), so it reads the issue page as the
composed statement, and runs it again as a whole when a write changes anything
the statement read.

## 2. Fragments

A fragment is one `SELECT`, with a name and typed columns, that a domain writes
beside the Rust code that uses its rows. The `SELECT` may declare CTEs of its
own. The fragment's name becomes a Rust type, and other crates spread it by that
type's path.

A fragment gets values from outside in three ways, and its header declares each
one:

- A *parameter* is a value that the request binds, such as the person who is
  looking at the screen.
- A *parent row* is a row of the statement that spreads the fragment, such as
  the issue whose labels the fragment reads.
- A *relation* is a set of rows that the statement hands to the fragment, such
  as the issues whose labels the fragment counts.

A parameter goes in parentheses after the name, with its Rust type, and the SQL
writes the parameter as `:name`. The fragment below reads the projects that hold
an issue in a given state:

```rust
// issues/src/lib.rs
sqlive_compose::fragment!(
    ProjectsWith(state: IssueState) { project_id: ProjectId },
    r#"
    SELECT j.id AS project_id, j.name
    FROM projects AS j
    WHERE EXISTS (SELECT 1 FROM issues AS i
                  WHERE i.project_id = j.id AND i.state = :state)
"#);
```

A parent row follows `on`, and a relation follows `with`. Section 3 shows both.

After those, the braces hold *declarations*, each of which gives a column its
Rust type. A column that the SQL takes unchanged from a table, such as
`p.name` in `Person`, needs none: the compiler takes its type from the table's
STRICT type. Whether it can be NULL comes from the table, its `NOT NULL` and its
rowid, and from the queries the column passes through (section 8). A column that
the SQL computes, such as `count(*) AS unread`, always needs one, since SQLite
gives a computed column no type. A declaration on a table's column replaces the
type the schema gives, as `person_id: PersonId` does in `Person`. Section 9
gives the rules in full.

A column that only SQL reads, such as a key that another statement joins on or
a term that the statement's own `ORDER BY` names, is declared `column: sql`,
and so is a value spread's column under its alias.
The compiler gives it no type and no field, so no generated struct holds a
column that no Rust code reads (section 9). A `write!` refuses the
declaration, because only Rust reads the columns that a write returns:

```rust
sqlive_compose::read!(IssuesByTitle(project: ProjectId) { folded: sql }, r#"
    SELECT i.id, i.title, fold_case(i.title) AS folded
    FROM issues AS i
    WHERE i.project_id = :project
    ORDER BY folded, i.id
"#);
```

A fragment's column for SQL alone is for the statements that spread the
fragment, and those can be in any crate that depends on the fragment's crate,
which the fragment's crate's build never sees. So no crate's build checks
that a statement names it. One check of the whole workspace does, as a step
after every crate has built: it takes the calls that each crate's fragments
manifest carries (section 10) and fails on each such column that no statement
names.
A statement names the column when the fragment's own SQL names it outside the
result column that returns it, as in its own `ORDER BY`, or when a
statement that spreads the fragment names it, as `alias.column` of the
spread's alias or as a bare name. A read with a choice (section 5) has a
statement for each variant of the choice, and each statement names its
variant's column where the read writes the choice's marker. So `ranked.{sort}`
names the column that each variant of `sort` gives. A fragment that returns a
spread's columns with `alias.*` or `*` returns the column too, so a statement
that names it of that fragment names it. Some spreads hand on their columns with
no name:

- A spread that stands as a value, such as `SET number = @issues::NextNumber`
  or `json(@labels::IssueLabels(parent: i))`, gives its column by its place, and so
  does a spread that a relation's argument holds, at any depth, whose columns
  the relation takes in order under its own names. Such a spread names every
  column of its fragment.
- The innermost CTE or subquery around a spread passes the spread's columns
  on when it selects them with `alias.*` or `*`, such as
  `WITH picks AS (SELECT picked.* FROM @issues::Picked AS picked)`. A
  statement names the column through it as a column of the CTE's or the
  subquery's name, or of an alias of a `FROM` item that reads it, as
  `pick.issue_id` after `JOIN picks AS pick`. A CTE passes them on in each
  form SQLite takes: under `WITH RECURSIVE`, and with `MATERIALIZED` or
  `NOT MATERIALIZED` before its body. A CTE that lists its columns after its
  name, such as `picks (id, title) AS (...)`, takes the spread's columns in
  order under the list's names, as a relation does, so the spread names every
  column of its fragment. When a spread's argument in that
  statement selects every column of the CTE with `*`, such as
  `chosen: (SELECT * FROM picks)`, the CTE's columns reach a relation in order,
  and the statement names every column the star passes on. A `*` in a query
  around no spread passes nothing on.

The check reports a column that none of these names:

```text
issues/src/lib.rs:40:1: issues::RankedIssues declares rank for SQL alone, and no statement names it: remove the column, or give it a field
```

**A complete fragment.** A domain can write its fragments to state every fact
of what they read, whether or not a caller reads it, and leave each caller to
write a fragment of its own over them that selects the columns it uses. SQLite
skips the work of a column that nobody selects for a plain `SELECT` (section
4), so the facts no caller reads cost nothing. The header marks such a fragment
`complete`, after its name:

```rust
sqlive_compose::fragment!(IssueDetails complete { issue_id: IssueId }, r#"
    SELECT i.id AS issue_id, i.number, i.title, i.opened_at FROM issues AS i
"#);
```

A complete fragment's struct allows a field that no code of its crate reads,
its record may leave columns out (sections 9 and 12), and the workspace check
above skips its columns for SQL alone. A read and a write
are never complete, since what they return is what their caller reads.

## 3. Three ways to spread a fragment

### As a table

A fragment with no parent row stands as a table in `FROM`. The issue page
spreads three that way. The spread takes an alias, and the statement selects
the fragment's columns with `alias.*`.

The spread names a table that holds the fragment's SQL once. A fragment with no
parameter and no relation is a view of the app's schema, as at the top of this
document, unless its crate has no view part (section 10). A fragment with
parameters or relations can't be a view: SQLite
refuses a parameter in a view, and each spread can give a relation other rows.
So the compiler adds the fragment to the statement as a *WITH entry*, named for
its crate, its name and a number, with the values the spread binds inside it,
so that SQLite filters by them first. Each spread in the statement that binds
the same values reads that one entry (section 4). A read of the projects that
hold an open issue spreads `ProjectsWith`:

```sql
SELECT project.* FROM @issues::ProjectsWith(state: :state) AS project
```

```sql
WITH issues__ProjectsWith__1 AS (
    SELECT j.id AS project_id, j.name
    FROM projects AS j
    WHERE EXISTS (SELECT 1 FROM issues AS i
                  WHERE i.project_id = j.id AND i.state = :state))
SELECT project.* FROM issues__ProjectsWith__1 AS project
```

A fragment with no parent row that returns one column may also stand where a
value goes, outside `FROM`, such as the next number of a project's issues in an
`INSERT`'s `VALUES`. The compiler writes such a spread as a subquery that reads
the view or the WITH entry:

```rust
sqlive_compose::fragment!(NextNumber(project: ProjectId) { next: i64 }, r#"
    SELECT coalesce(max(i.number) + 1, 1) AS next
    FROM issues AS i WHERE i.project_id = :project
"#);
```

```sql
INSERT INTO issues (id, project_id, number)
VALUES (:id, :project, @issues::NextNumber(project: :project))
```

```sql
WITH issues__NextNumber__1 AS (
    SELECT coalesce(max(i.number) + 1, 1) AS next
    FROM issues AS i WHERE i.project_id = :project)
INSERT INTO issues (id, project_id, number)
VALUES (:id, :project, (SELECT * FROM issues__NextNumber__1))
```

An issue need not have an assignee, so a read that shows one uses a `LEFT JOIN`.
When no row joins, the row type's field is `None`:

```rust
sqlive_compose::read!(IssueAssignee(issue: IssueId), r#"
    SELECT issue.*, assignee.*
    FROM @issues::Issue AS issue
    LEFT JOIN @people::Person AS assignee
           ON assignee.person_id = issue.assignee_id
    WHERE issue.issue_id = :issue
"#);
```

```rust
pub struct IssueAssigneeRow {
    pub(crate) issue: issues::Issue,
    pub(crate) assignee: Option<people::Person>,
}
```

The generated reader tells a missing row from a row by the fragment's first
column that can't be NULL (section 8): the field is `None` when that column is
NULL. A column declared for SQL alone (section 2) can be that column too: the
reader reads it to test the row and gives it no field. Such a column tells a
missing row only when the compiler knows that it can't be NULL, which it knows
of a table's column and of a scalar subquery that never gives NULL, and never
of a column the SQL computes. A fragment with no such column gives the reader
nothing to test, so a `LEFT JOIN` spread of one fails the build.

### As a value from a parent row

The issue list draws each issue with its labels. A join would repeat the issue
once for each label, and a `FROM` subquery can't read the labels of the issue
beside it: SQLite gives a subquery in `FROM` no access to the other rows of that
`FROM`. A subquery in a result column can read them, and returns one value. So a
fragment that depends on a row of the statement around it spreads as a value.

The header names the parent row's table after `on`, and the SQL names the row's
columns with `@parent`:

```rust
// labels/src/lib.rs
sqlive_compose::fragment!(
    IssueLabels on issues {
        struct Label { name: String, hidden: bool }
        labels: json<Vec<Label>>
    },
    r#"
    SELECT json_group_array(json_object(
               'name', l.name,
               'hidden', json(iif(l.hidden, 'true', 'false')))
               ORDER BY l.name) AS labels
    FROM issue_labels AS il
    JOIN labels AS l ON l.id = il.label_id
    WHERE il.issue_id = @parent.id
"#);
```

A list of labels becomes one value as a JSON array. The header declares the
array's shape field by field, the compiler compares that shape with the SQL's
`json_object` keys (section 8), and the generated reader decodes the array into
`Vec<Label>`.

The statement that spreads the fragment says which of its `FROM` items gives the
parent row, with `parent:` and the item's alias. The item must read the table
that the header names:

```sql
SELECT i.title, @labels::IssueLabels(parent: i) AS labels
FROM issues AS i
WHERE i.project_id = :project
```

The compiler writes the spread as a subquery in parentheses, with the alias in
place of `@parent`:

```sql
SELECT i.title,
       (SELECT json_group_array(json_object(
                   'name', l.name,
                   'hidden', json(iif(l.hidden, 'true', 'false')))
                   ORDER BY l.name) AS labels
        FROM issue_labels AS il
        JOIN labels AS l ON l.id = il.label_id
        WHERE il.issue_id = i.id) AS labels
FROM issues AS i
WHERE i.project_id = :project
```

A value that is one row works the same way. A comment shows its author, and the
people crate offers the author of a comment as one JSON object:

```rust
// people/src/lib.rs
sqlive_compose::fragment!(
    CommentAuthor on comments {
        struct Author { id: PersonId, name: String, photo: hex }
        author: json<Author>
    },
    r#"
    SELECT json_object('id', p.id, 'name', p.name, 'photo', hex(p.photo)) AS author
    FROM people AS p
    WHERE p.id = @parent.author_id
"#);
```

```rust
// comments/src/lib.rs
sqlive_compose::read!(
    IssueComments(issue: IssueId) { id: CommentId, written_at: Timestamp },
    r#"
    SELECT c.id, c.body, c.written_at, @people::CommentAuthor(parent: c) AS author
    FROM comments AS c
    WHERE c.issue_id = :issue
    ORDER BY c.written_at, c.id
"#);
```

JSON has no type for bytes, so the SQL writes the photo as hexadecimal text, and
the shape's `hex` field makes the generated reader turn the text back into
bytes.

A fragment with a parent row returns exactly one column, and a spread of it in
`FROM` fails the build.

A value for each row belongs in a parent-row spread, never in a fragment that
groups its rows by the parent's key and joins as a table. A fragment written
the second way returns the same labels:

```rust
// labels/src/lib.rs
sqlive_compose::fragment!(
    LabelLists { issue_id: IssueId, labels: json<Vec<String>> },
    r#"
    SELECT il.issue_id, json_group_array(l.name) AS labels
    FROM issue_labels AS il
    JOIN labels AS l ON l.id = il.label_id
    GROUP BY il.issue_id
"#);
```

```sql
SELECT i.title, lists.labels
FROM issues AS i
LEFT JOIN @labels::LabelLists AS lists ON lists.issue_id = i.id
WHERE i.project_id = :project
```

sqlive narrows this read as it narrows `IssueLabels`: a condition on a column
that the `GROUP BY` lists passes into the group, so a write to another project's
labels doesn't run it again. SQLite runs the read differently: it computes
`LabelLists` for every issue in the tracker, then picks the project's issues
from the result, on each run, even when the statement fixes one issue by its id.
A parent-row spread becomes a subquery that SQLite runs once for each issue the
read returns. sqlive reports the grouped join as narrowed, so the whole-table
warning (section 8) never names it.

### With rows from the caller

Beside the issue list, the tracker shows how many of the listed issues carry
each label. The labels crate can count labels over any set of issues, but only
the caller knows which issues the list holds. So the fragment declares the
caller's rows as a relation, after `with`, and reads the relation as a table:

```rust
// labels/src/lib.rs
sqlive_compose::fragment!(
    LabelUse with chosen(issue_id TEXT) { label_id: LabelId, uses: i64 },
    r#"
    SELECT l.id AS label_id, l.name, count(*) AS uses
    FROM chosen
    JOIN issue_labels AS il ON il.issue_id = chosen.issue_id
    JOIN labels AS l ON l.id = il.label_id
    GROUP BY l.id
"#);
```

A relation's columns have SQLite's STRICT type names, such as `TEXT`, since the
rows stay inside SQL and never reach Rust.

The spread gives the relation as another spread, or as a subquery in
parentheses, that returns the columns the header lists, in the same order. The
issues crate offers the open issues of a project, and the issue list's screen
hands them to `LabelUse`:

```rust
// issues/src/lib.rs
sqlive_compose::fragment!(
    OpenIssueIds(project: ProjectId) { issue_id: IssueId },
    r#"
    SELECT i.id AS issue_id
    FROM issues AS i
    WHERE i.project_id = :project AND i.state = 'open'
"#);
```

```rust
// tracker/src/issue_list.rs
sqlive_compose::read!(OpenLabelUse(project: ProjectId), r#"
    SELECT used.*
    FROM @labels::LabelUse(chosen: @issues::OpenIssueIds(project: :project)) AS used
    ORDER BY used.uses DESC, used.label_id
"#);
```

The compiler gives the relation's rows a WITH entry of their own, whose name
holds the crate, the fragment, the relation and a number, and which lists the
relation's columns. The fragment's entry reads that entry where its SQL names
the relation. `OpenIssueIds` reads a parameter, so it is an entry too, and the
statement takes the three in one WITH, each after the entries it reads:

```sql
WITH issues__OpenIssueIds__1 AS (
         SELECT i.id AS issue_id
         FROM issues AS i
         WHERE i.project_id = :project AND i.state = 'open'),
     labels__LabelUse__chosen__1 (issue_id) AS (
         SELECT * FROM issues__OpenIssueIds__1),
     labels__LabelUse__1 AS (
         SELECT l.id AS label_id, l.name, count(*) AS uses
         FROM labels__LabelUse__chosen__1 AS chosen
         JOIN issue_labels AS il ON il.issue_id = chosen.issue_id
         JOIN labels AS l ON l.id = il.label_id
         GROUP BY l.id)
SELECT used.*
FROM labels__LabelUse__1 AS used
ORDER BY used.uses DESC, used.label_id
```

Two spreads of `LabelUse` whose rows are the same SQL, token by token, read one
entry for the rows and one for the fragment.

Rows that read a column of a row around the spread, such as a subquery that
names an alias of the query the spread stands in, can't be an entry at the top
of the statement, where that row is out of reach. The compiler then keeps the
spread where it stands, as a subquery in parentheses whose own WITH gives the
fragment the rows. It tells such rows by preparing them at the top of the
statement, after its entries: SQLite refuses a name it can't reach there.

## 4. Fragments inside fragments

A fragment spreads other fragments as a read does. A row of the issue list shows
the issue, its assignee, its labels, and how many comments the person looking at
the list hasn't read. The comments crate offers that last count, for a parent
issue and a person:

```rust
// comments/src/lib.rs
sqlive_compose::fragment!(
    UnreadCount(viewer: PersonId) on issues { unread: i64 },
    r#"
    SELECT count(*) AS unread
    FROM comments AS c
    WHERE c.issue_id = @parent.id
      AND c.written_at > COALESCE((SELECT r.read_at FROM comment_reads AS r
                                   WHERE r.issue_id = c.issue_id
                                     AND r.person_id = :viewer), 0)
"#);
```

The issues crate composes the row from fragments of the other three domains:

```rust
// issues/src/lib.rs
sqlive_compose::fragment!(
    IssueListItem(viewer: PersonId) {
        issue_id: IssueId,
        project_id: ProjectId,
        state: IssueState,
    },
    r#"
    SELECT i.id AS issue_id, i.project_id, i.number, i.title, i.state,
           assignee.*,
           @labels::IssueLabels(parent: i) AS labels,
           @comments::UnreadCount(parent: i, viewer: :viewer) AS unread
    FROM issues AS i
    LEFT JOIN @people::Person AS assignee ON assignee.person_id = i.assignee_id
"#);
```

A spread inside a fragment becomes a field of the fragment's type, by the rules
that a spread inside a read follows:

```rust
pub struct IssueListItem {
    pub(crate) issue_id: IssueId,
    pub(crate) project_id: ProjectId,
    pub(crate) number: i64,
    pub(crate) title: String,
    pub(crate) state: IssueState,
    pub(crate) assignee: Option<people::Person>,
    pub(crate) labels: labels::IssueLabels,
    pub(crate) unread: comments::UnreadCount,
}
```

The issue list's read spreads `IssueListItem` alone, and names neither the
people, the labels nor the comments that each row shows:

```rust
// tracker/src/issue_list.rs
sqlive_compose::read!(
    IssueList(project: ProjectId, state: IssueState, me: PersonId),
    r#"
    SELECT item.*
    FROM @issues::IssueListItem(viewer: :me) AS item
    WHERE item.project_id = :project AND item.state = :state
    ORDER BY item.number DESC
"#);
```

The compiler expands the innermost spreads first. When it compiles the issues
crate, it puts the name of `Person`'s view and the SQL of `IssueLabels` and
`UnreadCount`, which read the row of `i`, into `IssueListItem`. `IssueListItem`
reads a parameter, so when the compiler compiles the tracker crate, it puts the
expanded `IssueListItem` in a WITH entry of `IssueList`:

```sql
WITH issues__IssueListItem__1 AS (
    SELECT i.id AS issue_id, i.project_id, i.number, i.title, i.state,
           assignee.*,
           (SELECT json_group_array(json_object(
                       'name', l.name,
                       'hidden', json(iif(l.hidden, 'true', 'false')))
                       ORDER BY l.name) AS labels
            FROM issue_labels AS il
            JOIN labels AS l ON l.id = il.label_id
            WHERE il.issue_id = i.id) AS labels,
           (SELECT count(*) AS unread
            FROM comments AS c
            WHERE c.issue_id = i.id
              AND c.written_at > COALESCE((SELECT r.read_at FROM comment_reads AS r
                                           WHERE r.issue_id = c.issue_id
                                             AND r.person_id = :me), 0)) AS unread
    FROM issues AS i
    LEFT JOIN people__person AS assignee ON assignee.person_id = i.assignee_id)
SELECT item.*
FROM issues__IssueListItem__1 AS item
WHERE item.project_id = :project AND item.state = :state
ORDER BY item.number DESC
```

A fragment that reads no value from outside and spreads another such fragment
becomes a view that names the other's view, in a crate with a view part.
Each crate's view part lists its views in an order where each comes after the
views it names.

The entries that a fragment's spreads add stay apart from its SQL. Each
fragment that is no view carries its SQL with the WITH entries that SQL reads,
and a statement that spreads it adds those entries to its own WITH, beside the
entries of its own spreads. So the entries of one statement count each distinct
set of values once, however deep the spreads that bind them. A statement that
spreads `ProjectsWith(state: :state)` and also a fragment whose SQL spreads
`ProjectsWith` with its own parameter, which the statement binds to `:state`,
holds one entry for `ProjectsWith`, which both read. A spread that binds
`:other` instead adds `issues__ProjectsWith__2`. The compiler compares two
spreads by the values they bind and by the SQL of the rows they give each
relation, token by token, and never merges two fragments.

A fragment that reads a parent row stays where its spread stands, and so does a
spread whose relation reads a row around it (section 3), since a WITH entry at
the top of the statement can't see that row. A spread inside such a fragment
still adds its entry at the top: a WITH entry is visible in every subquery of
its statement.

A view holds the entries of its own spreads in its own WITH, since a statement
that reads the view doesn't reach inside it. Each of their names starts with
the view's name, such as `issues__open__labels__LabelUse__1` in the view of a
fragment `Open` of the issues crate.

Every spread binds each of the fragment's parameters to a `:parameter` of the
statement around it, and the compiler rewrites the fragment's parameter to that
name. `UnreadCount` calls the person `:viewer`, and so does `IssueListItem`,
which passes its own `:viewer` on. `IssueList` calls the person `:me`, so the
composed statement reads `:me`. However many fragments need the person, the
statement has one `:me`, and the request binds that value once.

The compiler also renames each CTE that a fragment declares to
`<crate>__<fragment>__<cte>`, so that no two fragments' CTEs share a name. A
WITH entry's name ends with a number, which no CTE's name can start with, so no
CTE takes an entry's name. A view's name joins its crate and its fragment by a
double underscore, so an app's table takes it only by such a name. The long
names also keep the names of a statement apart from the names inside a view that
sqlive reads whole, and the view's name in front of its entries' names does that
for entries. sqlive can't tell the reads through two equal names apart, and then
narrows neither ([sqlive's spec, section
8](../sqlive/SPEC.md#subqueries-in-from-ctes-and-views)).

**What SQLite skips.** A fragment over another fragment may select only some of
its columns, so that a crate writes one fragment that states every fact of a
thing and each caller's fragment takes the facts it needs. SQLite skips the
work of the columns that nobody selects for some shapes of the inner fragment
and not for others. A fragment of the issues crate counts each issue's
comments:

```rust
sqlive_compose::fragment!(IssueFacts { comment_count: i64 }, r#"
    SELECT i.id AS issue_id, i.title,
           (SELECT count(*) FROM comments AS c WHERE c.issue_id = i.id) AS comment_count
    FROM issues AS i
"#);

sqlive_compose::fragment!(IssueTitle, r#"
    SELECT facts.issue_id, facts.title FROM @crate::IssueFacts AS facts
"#);
```

A read of `IssueTitle` never counts comments. SQLite skips an unused column's
work, whether the inner fragment is a view or a WITH entry, when the inner
fragment is a plain `SELECT` with or without joins, a `UNION ALL`, or a
`SELECT` with a `LIMIT`, and when the outer statement joins it with
`LEFT JOIN`. A correlated subquery that aggregates, such as a `count(*)` or a
`json_group_array`, is skipped like any other column. SQLite computes every
column of an inner fragment whose own `SELECT` groups with `GROUP BY`, has
`DISTINCT` or calls a window function. So a fragment that other fragments
select from writes an aggregate as a correlated subquery per row, not with
`GROUP BY`, or leaves the aggregate to a fragment of its own that a read joins
only when it needs it. sqlive-compose's tests check each
of these shapes with `EXPLAIN QUERY PLAN` against the SQLite coven builds, so
a SQLite that plans them otherwise fails a test.

A crate spreads the fragments of the crates it depends on directly. Within one
crate, fragments may spread each other in any order, but not in a circle: when
`A` spreads `B` and `B` spreads `A`, the build fails and names both.

## 5. Reads and their request

A read is the statement an app runs. Its header lists the fields of the request,
each with its Rust type, and its SQL names each field as a parameter. The
generated parameters struct has one field for each, so Rust code that leaves one
out or misspells one doesn't compile:

```rust
let params = IssueListParams { project, state: IssueState::Open, me };
```

The issue page has an issue to show only after the person picks one. Its
request's field is an `Option`, and `None` binds NULL. `issue.issue_id = NULL`
is true of no row, so the read at the top of this document then returns no row.
Nothing in Rust has to skip the query.

Other screens need a row even when the request names nothing, or names an issue
that a write has since deleted. Such a read starts from the request itself, as
its *root*: a subquery that returns the request's key as one row. The screen's
fragments join the root with `LEFT JOIN`, and each is `None` when nothing joins.
The issue page, written from a root and with its assignee, is:

```rust
// tracker/src/issue_page.rs
sqlive_compose::read!(IssuePage(issue: Option<IssueId>), r#"
    SELECT issue.*, author.*, project.*, assignee.*
    FROM (SELECT :issue AS issue) AS page
    LEFT JOIN @issues::Issue AS issue ON issue.issue_id = :issue
    LEFT JOIN @people::Person AS author ON author.person_id = issue.author_id
    LEFT JOIN @issues::Project AS project ON project.project_id = issue.project_id
    LEFT JOIN @people::Person AS assignee ON assignee.person_id = issue.assignee_id
"#);
```

```rust
pub struct IssuePageRow {
    pub(crate) issue: Option<issues::Issue>,
    pub(crate) author: Option<people::Person>,
    pub(crate) project: Option<issues::Project>,
    pub(crate) assignee: Option<people::Person>,
}
```

The join to the root compares with `:issue`, the parameter, although the root
holds the same value in `page.issue`. sqlive reads the conditions of a live
query's statement to find which rows it depends on, so that a write to any other
row doesn't run the query again. A comparison with a parameter tells sqlive
which rows those are. A comparison with a column of the root tells sqlive less,
in either order. sqlive reports what the read depends on in `issues` for each
form:

| The join's condition | What sqlive reports for `issues` |
|---|---|
| `issue.issue_id = :issue` | `keyed by id` |
| `issue.issue_id = page.issue` or `page.issue = issue.issue_id` | `looked up` |

*Keyed* means that sqlive files the query under the issue's id, so a write to
another issue doesn't have to judge the query at all. *Looked up* means that
sqlive narrows the rows but files the query under no one value, so each write to
`issues` judges the query. For a join, the write asks with a small SELECT
whether the row it changed is one the query depends on. The later sections also
meet a third answer, *whole*: the query depends on every row, so a write to any
issue can run it again. A read therefore compares with the request's parameter
and uses the root only to return a row.

**A choice of column.** A parameter binds a value, never a column's name, so a
list that the person can sort by its number, its opening time or its title
needs a statement for each column. A *choice* writes those statements from one
read. The crate declares the choice once, with `choice!`, which names each
column after a variant:

```rust
// tracker/src/issue_list.rs
sqlive_compose::choice!(IssueSort { Number = number, Opened = opened_at, Title = title });
```

The compiler writes an enum of the variants, which derives `Clone`, `Copy`,
`Debug`, `PartialEq` and `Eq`:

```rust
pub enum IssueSort {
    Number,
    Opened,
    Title,
}
```

A read takes the choice as a parameter whose type is the choice's path from
`crate::`, and its SQL writes `{sort}` where the column's name goes:

```rust
// tracker/src/issue_list.rs
sqlive_compose::read!(
    SortedIssues(sort: crate::issue_list::IssueSort, project: ProjectId) { sort_key: SortKey },
    r#"
    SELECT i.{sort} AS sort_key, i.id, i.title
    FROM issues AS i
    WHERE i.project_id = :project
    ORDER BY i.{sort}, i.id
"#);
```

The compiler composes and checks the read once for each variant, with the
variant's column in place of each `{sort}`, so `SortedIssues` has three
statements, each with its own footprint. The choice binds no value: the
request's `sort` picks which statement runs, and Rust code writes it as any
other field:

```rust
let params = SortedIssuesParams { sort: IssueSort::Opened, project };
```

Each statement is fixed SQL, so a live query of `SortedIssues` depends on the
rows that a read written for its one column depends on. The read has one row
type for all its statements. `number` and `title` have different types, so
the header declares `sort_key`, as it would declare a computed column (section
9). A choice is a choice of the crate that writes the read, and a read takes
one. A fragment and a write take none.

## 6. Joining spreads

A statement may name a spread's columns in its conditions and its `ORDER BY`, as
`issue.author_id` in the issue page's join and `item.number` in the issue list.
It may also select one column of a spread, beside the whole spread or without
it. That column is a field of the statement's own row, typed as any result
column is (section 9): a table's column takes the type of its STRICT type, an
`Option` where it can be NULL, and a declaration in the statement's own header
replaces that type, or gives a computed column its type. The types that the
fragment's header declares are those of the fragment's fields, so the
statement declares its own. A list that keys each row by its place selects
that column beside the row:

```sql
SELECT item.number, item.*
FROM @issues::IssueListItem(viewer: :me) AS item
ORDER BY item.number DESC
```

**The join rule.** A fragment joins its parent on columns it passes through
unchanged, never through a computed CTE column.

`Person` passes `people.id` through as `person_id`, so when the issue page joins
on `author.person_id`, sqlive reads the condition as one on `people.id` and
finds which people the read depends on. A value that a CTE computes is in no
table's column, so a condition on it says nothing to sqlive about the table's
rows.

The two fragments below give an issue's title by its id. `Comment`, a fragment
of the comments crate, gives a comment's id as `comment_id`, its issue's id and
its body. A read that shows a comment beside its issue's title joins `Comment`
with either of the two:

```rust
sqlive_compose::fragment!(IssueTitle { issue_id: IssueId }, r#"
    WITH named AS (SELECT i.id, i.title FROM issues AS i)
    SELECT named.id AS issue_id, named.title FROM named
"#);

sqlive_compose::fragment!(FoldedIssueTitle { issue_id: String }, r#"
    WITH named AS (SELECT lower(i.id) AS issue_id, i.title FROM issues AS i)
    SELECT named.issue_id, named.title FROM named
"#);
```

```sql
SELECT comment.*, title.*
FROM @comments::Comment AS comment
JOIN @issues::IssueTitle AS title ON title.issue_id = comment.issue_id
WHERE comment.comment_id = :comment
```

sqlive reports `issues` as `looked up` for the read that joins `IssueTitle`. For
the same read with `FoldedIssueTitle`, sqlive reports ``whole: nothing narrows
`i` ``, and a write to any issue can run it again.

The rule holds for the other side of the join too. When `comment.issue_id` is
the computed column, sqlive reports `issues` as `looked up` when the condition
names `title.issue_id` first, and as `whole` when it names `comment.issue_id`
first. Even the lookup is worse than one on a table's column: for each issue
that a write changes, it runs the CTE, up to the number of steps that sqlive
allows a lookup. A fragment that needs a computed value returns it beside the
column the join uses.

[sqlive's spec](../sqlive/SPEC.md#5-narrowing-one-table), sections 5 to 8,
states in full which conditions and joins sqlive narrows by.

## 7. One read per concern

A screen subscribes one read for each of its *concerns*. A concern is a part of
the screen that shows its own rows for its own request. The tracker's main
screen has three: the list of a project's issues, the counts above the list, and
the issue that the person selected. Each is a read:

| Concern | Read | What sqlive reports for `issues` |
|---|---|---|
| The list | `IssueList` | `keyed by project_id` |
| The counts | `ProjectCounts` | `keyed by project_id` |
| The selected issue | `IssuePage` | `keyed by id` |

```rust
// issues/src/lib.rs
sqlive_compose::read!(
    ProjectCounts(project: ProjectId) { open: i64, closed: i64 },
    r#"
    SELECT count(*) FILTER (WHERE i.state = 'open') AS open,
           count(*) FILTER (WHERE i.state = 'closed') AS closed
    FROM issues AS i
    WHERE i.project_id = :project
"#);
```

Within a concern, everything goes in one read: the issue page's author, project
and assignee are one read with its issue, because they change with the issue and
the page draws them together. A read may hold as much as it can without reading
a table whole, and the author judges where one concern ends. The compiler checks
only for whole-table reads.

Across concerns, one statement reruns more than separate ones. A read of the
list and the selected issue together runs both again after a write to the rows
of either, and selecting another issue would also run the list again.

A count of every issue in the tracker, added to the issue page, makes it depend
on every issue:

```sql
SELECT (SELECT count(*) FROM issues AS every) AS total, issue.*
FROM @issues::Issue AS issue
WHERE issue.issue_id = :issue
```

sqlive reports `issues` whole where the count names it, with the reason
``nothing narrows `every` ``, so a write to any issue runs the issue page again.
The compiler warns on such a read (section 8), and the author moves the count
into a read of its own.

**A list inside a row.** SQLite returns a flat set of rows, so a row with
several lists needs a form for them.

- A *JSON value for each list* keeps the lists apart, as `IssueLabels` does in
  `IssueListItem`. A fragment with a parent row gives each one.
- A *join* repeats the row for each item of the list. Two lists joined to one
  row give the product: an issue with 3 labels and 200 comments gives 600 rows.
  So a join suits at most one list.
- A *`UNION ALL`* of rows of different kinds, padded to one width with a column
  that says which kind each row is, suits one ordered stream of mixed rows. The
  Rust code then groups the rows by that column.

**A request that changes the SQL.** SQL fixes its sort direction and the columns
it compares, so a finite set of choices becomes one statement for each. A
choice among columns is one read with a choice parameter, whose compiler writes
a statement for each column (section 5). Any other choice becomes one read for
each, and Rust picks one of them by the request. A read that tries to hold
both in one text loses sqlive's narrowing and SQLite's indexes:

```sql
-- Reads every issue, whatever :project is.
SELECT issue.* FROM @issues::Issue AS issue
WHERE :project IS NULL OR issue.project_id = :project
```

sqlive reports this one's `issues` whole, with the reason
``nothing narrows `i` ``. As two reads, `ProjectIssues` is keyed by
`project_id`, and only `AllIssues` reads every issue.

A list whose length the request decides, such as the issues the person selected,
goes in one parameter: a JSON array of their ids, read with `json_each`. SQL
that reads a table function, such as `json_each`, qualifies every column it
names, or the build fails (section 8). sqlive doesn't know the columns of a
table function, so beside one it can't tell which table a bare name belongs to,
and a condition on a bare name narrows nothing.

## 8. What the build checks

The compiler runs the checks below in this order, when the app compiles. A
mistake stops the build with an error, and each error says which macro call it
concerns: its file, line and column. The messages here are as the tracker's
build script prints them.

**The schema.** The compiler opens an in-memory database and runs the app's
setup step on it (section 10), so every check below runs against the schema that
the app's migrations build.

**Choices.** A `{name}` marker names a choice parameter of its read's header,
and each choice parameter has at least one marker. The compiler takes a
parameter for a choice parameter only when its type is the path of a
`choice!` of the crate from `crate::`, so a type that a `use` brings in names
no choice:

```text
tracker/src/issue_list.rs:8:1: SortedIssues writes {sort}, and sort is no choice parameter of its header: a choice parameter's type is a choice! of the crate, written from crate::
tracker/src/issue_list.rs:8:1: SortedIssues declares the choice sort, which its SQL never writes as {sort}
tracker/src/issue_list.rs:8:1: SortedIssues reads :sort, and the choice sort binds no value: write {sort}
```

A read with a second choice parameter fails, and so does a fragment or a
write with a choice parameter or a marker.

Every later check runs once for each variant of a read's choice, on the
statement with the variant's column, and an error names the variant. With
`Opened = opend_at` in `IssueSort`:

```text
tracker/src/issue_list.rs:8:1: SortedIssues with sort = IssueSort::Opened: no such column: i.opend_at
```

The statements of a read give one row type. A column whose Rust type differs
between two variants fails, unless the header declares its type, and so does a
column that one variant's statement returns and another's doesn't:

```text
tracker/src/issue_list.rs:8:1: SortedIssues types sort_key as i64 with sort = IssueSort::Number and as String with sort = IssueSort::Title, so its header gives sort_key one type
```

**Spreads.** A spread must name a fragment of the crate or of a direct
dependency. The spread must bind each of the fragment's parameters to a
`:parameter` of the statement, the parent row to a `FROM` item that reads the
parent table, and each relation to a subquery or a spread. SQLite takes `@name`
as a parameter of its own, so the compiler reserves `@` for its markers and
fails on an `@` parameter.

```sql
SELECT item.* FROM @issues::IssueListItem AS item
```

```text
tracker/src/issue_list.rs:8:1: the spread of issues::IssueListItem binds no value to its parameter viewer
```

A fragment with a parent row can't stand in `FROM`:

```sql
SELECT i.title, labels.* FROM issues AS i, @labels::IssueLabels(parent: i) AS labels
```

```text
tracker/src/issue_list.rs:8:1: labels::IssueLabels reads a parent row, so its spread is a value, not a table in FROM
```

A circle of fragments fails and names them:

```text
issues/src/lib.rs:40:1: issues::A spreads itself: issues::A, issues::B, issues::A
```

**Prepare.** SQLite prepares each fragment on its own and each composed read and
write. A fragment that reads no value from outside, in a crate with a view
part, becomes a view of the in-memory database once it prepares, so the
fragments and statements that the compiler prepares after it read the view.
The compiler prepares a fragment with a parent row with each `@parent.column`
written as a subquery that reads that column of the parent table, so the
fragment's own columns keep their tables and types. It prepares a fragment with
a relation over an empty set of rows of the declared types. SQLite reports what
it can't find, and the error holds SQLite's message:

```sql
SELECT i.id AS issue_id, i.titel FROM issues AS i
```

```text
issues/src/lib.rs:12:1: no such column: i.titel
```

SQLite refuses an unknown table, function and collation the same way. SQLite
also refuses a statement that reads a WITH table after it has opened as many
tables as its expression depth limit, 4,000 in the SQLite coven builds, and
the compiler refuses to compile with a SQLite built with another limit. Each
name of a WITH table or a view, and each spread, opens its tables again,
MATERIALIZED or not.

**Parameters.** A `:parameter` that the header doesn't declare fails, and so
does a header field that the SQL doesn't name:

```text
tracker/src/issue_page.rs:6:1: IssuePage reads :isue, which its header does not declare
tracker/src/issue_page.rs:6:1: IssuePage declares issue, which its SQL does not read
```

**Columns beside a table function.** When the own SQL of a `read!` or a
`fragment!` reads a table function anywhere, every column that SQL names has its
table (section 7):

```sql
SELECT i.title FROM issues AS i, json_each(:ids) AS w WHERE id = w.value
```

```text
tracker/src/picked.rs:3:1: Picked reads a table function, so each column it names needs its table: `id` has none
```

A call's own SQL includes what it writes in the arguments that its spreads bind
to relations. It doesn't include the SQL of the fragments it spreads, which the
compiler checks where it compiles each fragment. Two kinds of bare name pass,
because no table can qualify them: `true` and `false`, and a whole `ORDER BY`
term that is the name `AS` gives a result column. In a compound, whose
`ORDER BY` names only result columns, the term can also be the name of a column
that one of its `SELECT`s takes. Every other bare name fails, among them a
result column's name in a `WHERE` or a `GROUP BY`, and a text in double quotes.
The compiler doesn't check a `write!` this way, since no live query runs it.

**Column types.** A computed column with no declaration fails:

```rust
sqlive_compose::fragment!(Titles(project: ProjectId), r#"
    SELECT i.id AS issue_id, upper(i.title) AS title
    FROM issues AS i WHERE i.project_id = :project
"#);
```

```text
issues/src/lib.rs:20:1: Titles computes the column title, and its header gives title no type
```

A table function's column that the statement takes unchanged, such as `value`
of `json_each`, has no table's type either, so the header declares one. The
column can be NULL (below), so that type is an `Option`.

A column that can be NULL needs an `Option`. A table's column can be NULL when
the table doesn't declare it `NOT NULL` and it isn't the rowid, and when a
query that the column passes through gives NULL of its own (below). A scalar
subquery as a result column can be NULL unless the compiler can tell that it
never is, or that it finds a row whose computed value the header types
(below). A declaration that gives such a column a type other than an `Option`
fails:

```rust
sqlive_compose::fragment!(Assignee { assignee_id: PersonId }, r#"
    SELECT i.id AS issue_id, i.assignee_id FROM issues AS i
"#);
```

```text
issues/src/lib.rs:30:1: assignee_id can be NULL, and the header types it PersonId, which holds no NULL
```

A `json<T>` column that can be NULL needs `T` to be an `Option`:

```text
people/src/lib.rs:8:1: author can be NULL, and the header types it json<Author>, which holds no NULL
```

The generated reader of a `json<Option<Author>>` column gives `None` for NULL
and for a document that is JSON's `null`.

**The queries a column passes through.** SQLite names a table's column as the
origin of a result column that takes it unchanged, through any number of
subqueries in `FROM`, CTEs and views. The compiler reads each of those queries
through sqlive's schema probe. The column can be NULL when one of them, or the
statement itself, does one of these, and no `WHERE` that requires the column
`IS NOT NULL` removes the NULLs (**A `WHERE` that requires a column**, below):

- places the `FROM` item it takes the column from where a join gives that item
  NULL: on the right of a `LEFT JOIN`, on the left of a `RIGHT JOIN`, or on
  either side of a `FULL JOIN`, in parentheses or not;
- calls an aggregate with no `GROUP BY`, which gives one row even over no rows.
  An aggregate in a subquery of a result column counts when SQLite gives it to
  this query: it qualifies columns, each with a name of this query's `FROM`;
- is a compound, and one of its `SELECT`s can give NULL in the column;
- takes the column from a scalar subquery that can give NULL (**Scalar
  subqueries**, below);
- takes it from `NULL`, from a computed expression other than a literal and a
  scalar subquery, from a table function, from a recursive CTE where it reads
  itself, or from a view that the probe's parser can't read.

```sql
SELECT shown.name AS assignee
FROM (SELECT p.name
      FROM issues AS i LEFT JOIN people AS p ON p.id = i.assignee_id) AS shown
```

`people.name` is `NOT NULL`, but `assignee` can be NULL: the subquery gives
NULL for an issue with no assignee.

A CTE that another CTE's SQL declares is one of those queries too. A spread's
WITH entry holds the WITH of a fragment whose SQL declares CTEs (section 4), so
a column of the fragment that can't be NULL can't be NULL in a statement that
reads it through the entry, also when the fragment's SQL is a recursive CTE.

**A `WHERE` that requires a column.** A `SELECT` keeps only the rows that its
`WHERE` holds true for, so a column holds no NULL in a `SELECT` whose `WHERE`
requires it `IS NOT NULL`. This holds in each query that the column passes
through, and in each `SELECT` of a compound, which its own `WHERE` alone
filters. The `WHERE` requires the column when the whole predicate, or one of the
terms it joins with `AND`, in parentheses or not, is `x IS NOT NULL`,
`x NOT NULL` or `x NOTNULL`, where `x` is the column's name, qualified or not,
in that `SELECT`'s `FROM`. A term under an `OR` or a `NOT`, or about a computed
value of the column, requires nothing. Such a term also drops each row where a
join gives the column's `FROM` item NULL, so the item's other columns hold NULL
only where they otherwise can, and the item's row is never missing. An aggregate
with no `GROUP BY` gives its row over no rows after the `WHERE` has filtered
them, so that row can still hold NULL. A bare name that `USING` or `NATURAL`
compares in a `RIGHT` or `FULL JOIN` requires neither side's column. A
`RETURNING` takes nothing from its write's `WHERE`: an `UPDATE` can set to NULL a
column that the `WHERE` matched.

```sql
SELECT r.group_id AS album_key FROM releases AS r WHERE r.group_id IS NOT NULL
UNION ALL
SELECT r.id FROM releases AS r WHERE r.group_id IS NULL
```

`releases.group_id` can be NULL, but `album_key` can't.

The compiler takes each column of a statement that the probe can't read, as one
with a comment that never ends, to be one that can be NULL, and each table
spread in it to be one whose row can be missing. sqlive can't analyze such a
read, so only a write gets that far.

**The rowid.** No row holds NULL in its rowid. So `rowid`, `_rowid_` and `oid`
can't be NULL, unless the table has a column of its own under that name, and
neither can an `INTEGER PRIMARY KEY` column, which is the rowid under the
column's name. Another primary key column can be NULL when the table doesn't
declare it `NOT NULL`: an `INT PRIMARY KEY`, an `INTEGER PRIMARY KEY DESC`
declared on the column, or a column of a primary key of two columns. A STRICT
table and a `WITHOUT ROWID` table make each primary key column `NOT NULL`.

**Scalar subqueries.** A subquery that is a whole result column, with or
without a `WITH` clause, never gives NULL when two things hold. sqlive's schema
probe checks both for such a subquery in the statement, in each `SELECT` of a
compound, in a `RETURNING`, in a row of a `VALUES` and in each query a column
passes through.

- *It returns exactly one row.* Its result column calls an aggregate over its
  own rows, and it has no `GROUP BY`, `HAVING`, `LIMIT` or compound operator.
  SQLite gives an aggregate that reads only an outer query's columns to that
  query. The compiler sees that when the aggregate qualifies columns, and none
  with a name of the subquery's `FROM`, so SQL that passes an aggregate an
  outer column writes the column's qualifier.
- *Its one value is never NULL.* The value is one of these:
  - a number, a string or a blob;
  - `count`, `total`, `json_group_array`, `json_group_object` or the `jsonb_`
    form of either, with or without `FILTER`;
  - `json_object`, `json_array` or the `jsonb_` form of either;
  - `json` or `jsonb` of such a value, `coalesce` or `ifnull` with one among its
    arguments, and `iif` of a condition and two such values;
  - a `CASE` with an `ELSE`, whose every `THEN` and `ELSE` is such a value;
  - `EXISTS`, `IS`, `IS NOT`, `ISNULL` or `NOTNULL`, whatever their operands;
  - `NOT`, `AND`, `OR`, `||` or a comparison whose every operand is such a
    value;
  - `+`, `-` and `*` of counts and whole numbers (other arithmetic can give
    NULL, as `/` by zero and infinity minus infinity do);
  - such a value in parentheses, or another subquery that never gives NULL.

A subquery also returns a row when it picks a row around it, or that row's
parent. A comment shows its number among its issue's comments, which a
relation fragment counts, and the name of its author:

```rust
// comments/src/lib.rs
sqlive_compose::fragment!(
    Numbered with chosen(id TEXT, issue_id TEXT, written_at INTEGER) {
        comment_id: sql,
        number: i64
    },
    r#"
    SELECT r.id AS comment_id,
           row_number() OVER (PARTITION BY r.issue_id ORDER BY r.written_at) AS number
    FROM chosen AS r
"#);

sqlive_compose::fragment!(NumberedComment { number: i64 }, r#"
    SELECT c.id,
           (SELECT n.number
            FROM @crate::Numbered(chosen: (SELECT o.id, o.issue_id, o.written_at
                                           FROM comments AS o
                                           WHERE o.issue_id = c.issue_id)) AS n
            WHERE n.comment_id = c.id) AS number,
           (SELECT p.name FROM people AS p WHERE p.id = c.author_id) AS author
    FROM comments AS c
"#);
```

Both subqueries find a row for every comment. `Numbered` gets every comment of
`c`'s issue, `c` among them, and the first subquery picks `c`'s own row.
`comments.author_id` is a foreign key to `people`, so the person it names
exists. `author` is `people.name`, which is `NOT NULL`, so its field is a
`String`. `number` is a value the SQL computes, so the header's type says
whether it can be NULL, as for any computed column. With one more term in the
relation's `WHERE`, such as `o.body <> ''`, `Numbered` can leave `c` out, and
`number: i64` fails the build.

The probe looks for such a row among the rows around the subquery. A `FROM`
item of the `SELECT` whose result column the subquery is gives such rows when it
reads a table of the schema and no join gives it NULL: its own row, and its
parent through each foreign key of its table whose child columns are all
`NOT NULL`, where each child column has the declared type and the collation of
the parent column it names. A key with no parent columns names the parent's
primary key. A foreign key proves its parent because sqlive turns foreign keys
on for every connection (sqlive's [SPEC.md](../sqlive/SPEC.md), section 10), and
coven's merge leaves every key satisfied at each commit. A key declared
`DEFERRABLE INITIALLY DEFERRED` doesn't count: SQLite checks it only at commit,
so a later statement of the same write can see a child before its parent.
The probe reports an error if SQLite can't supply column metadata for a table
the proof resolved, or if the probe counts more or fewer than one result
column in a prepared scalar subquery whose row it proves exists.

The subquery finds the row when its `SELECT` returns the row whatever else the
database contains. A query returns one of those rows in these cases:

- A `FROM` item that reads the row's table returns it. A CTE, a subquery in
  `FROM` or a view returns the rows its `SELECT` returns, under its column list
  where it has one. A view's SQL names no row around the subquery. The probe
  takes a CTE that reads itself, a view its parser can't read and a table
  function to return none of them.
- A `SELECT` returns a row when, for one such row of each of its `FROM` items,
  every term that `AND` joins in its `ON`s and its `WHERE` is true. A term is
  true when it is `x = y`, in either order, and `x` and `y` each equal the same
  `NOT NULL` column of the item around the subquery: each is a column of those
  rows that equals it, or the item's own column, qualified by the item's alias
  or its table's name. Any other term makes the probe take the `SELECT` to
  return none of them.
- The probe also takes a `SELECT` to return none of them when it has no `FROM`,
  a compound operator, `LIMIT`, `DISTINCT`, `GROUP BY`, `HAVING` or an
  aggregate over its own rows, or when it joins with anything but a comma,
  `JOIN` or `INNER JOIN`, or with `USING` or `NATURAL`. A window function is no
  aggregate.
- A result column that names a column equal to one of the item's columns, bare
  or through `*` or `alias.*`, equals that column too.

A bare name never names the item around the subquery, and neither does a
qualified name when a `FROM` item of a query between the name and that item has
the same alias.

Such a subquery gives what its `SELECT` gives its column, taken through the
queries above: no NULL from a column that holds none, a computed value whose
header type says whether it can be NULL, and a value that can be NULL
otherwise. A `RETURNING` and a row of a `VALUES` have no `FROM` item around a
subquery, so there only the first form counts.

The compiler takes every scalar subquery that neither form covers to be one
that can give NULL. It checks no computed column other than a scalar subquery
and, in a compound, the literal `NULL`: elsewhere the header's type says
whether the column can be NULL.

**Compounds.** Each `SELECT` of a statement's compound gives the result columns
values of its own, so the compiler checks them all. A column that the header
types without an `Option` fails the build when one of the `SELECT`s can give it
NULL: from a table's column that can be NULL, taken through the queries above,
from a join or an aggregate that leaves its `FROM` item without a row, from the
literal `NULL`, from a scalar subquery that can give NULL, or from a table
function or a query the probe can't read. The error names the first such
`SELECT`. Another computed value of a `SELECT` leaves the header's type to say
whether the column can be NULL.

```rust
sqlive_compose::fragment!(Names { name: String }, r#"
    SELECT p.name FROM people AS p UNION ALL SELECT NULL
"#);
```

```text
people/src/lib.rs:12:1: name can be NULL in SELECT 2 of the compound, and the header types it String, which holds no NULL
```

A spread in the first `SELECT` of a compound types the columns of every
`SELECT` as its fragment. Each later `SELECT` gives rows of the fragment, which
fill each column that the fragment types without an `Option`, or rows that hold
none. The reader tells that a row holds none by the NULL in one column (section
3), so a later `SELECT` gives rows that hold none where it can give NULL in
that column, and the spread's field is then an `Option` (section 9). The build
fails when a later `SELECT` can give NULL, as above, in another column that the
fragment types without an `Option`, unless it gives NULL there only in rows
where that one column is NULL too: where it gives that column the literal
`NULL`, or takes both columns from one `FROM` item that can have no row, and
that holds a value in the other column of each row it has. With `Person` typing
`name` as a `String`:

```rust
sqlive_compose::fragment!(Named, r#"
    SELECT a.* FROM @crate::Person AS a UNION ALL SELECT 'nobody', NULL
"#);
```

```text
people/src/lib.rs:16:1: Named: SELECT 2 of the compound can give NULL in a.name, where each row of people::Person holds a value
```

**JSON keys.** The compiler reads the `json_object` and `json_group_array` calls
of a `json<T>` column and compares their keys, and how they nest, with `T`'s
fields. The compiler looks inside a `COALESCE` and inside a scalar subquery that
returns the document, so it checks the array in this column:

```sql
SELECT COALESCE((SELECT json_group_array(json_object('name', l.name, 'color', l.hidden))
                 FROM issue_labels AS il JOIN labels AS l ON l.id = il.label_id
                 WHERE il.issue_id = @parent.id), '[]') AS labels
```

```text
labels/src/lib.rs:8:1: labels: the document has the key color, which Label lacks, and lacks Label's key hidden
```

A JSON boolean reads `true` or `false`. SQLite writes an INTEGER column as a
number, so SQL for a `bool` field makes the JSON text, as `json(iif(l.hidden,
'true', 'false'))` does in `IssueLabels`.

`json<T>` with `T` the path of a type that the header doesn't declare is an
*opaque* document. The compiler skips the key check, and the crate's own tests
decode real rows.

**Shapes sqlive can't analyze.** The compiler asks sqlive what each composed
read depends on, with the same report that section 5 quotes: the report of the
read's footprint, which the compiler builds and ships with the read (section
9). When sqlive can't analyze one part of a statement, the read depends on every
row of every table the statement reads. So the build fails and names the reason:

```sql
SELECT issue.* FROM @issues::Issue AS issue
RIGHT JOIN @people::Person AS author ON author.person_id = issue.author_id
```

```text
tracker/src/issue_page.rs:6:1: sqlive can't analyze IssuePage: a NATURAL or RIGHT join
```

Section 12 lists the shapes. A read of a view that the parser can't read fails
too: its footprint would count every column of every table in the compiler's schema
as read, and the database the app opens holds tables that schema lacks. The
compiler asks sqlive before it types the columns, so a shape that sqlive can't
analyze is the error a call reports, not the column error that the shape also
causes.

**Whole-table reads.** sqlive's report has an entry for each place a statement
reads a table (sqlive's [SPEC.md](../sqlive/SPEC.md), section 12). For each
place of a read that the report calls whole, the compiler gives one warning,
which names the table, the place and the reason, so the author knows which place
to change. A place that the statement narrows gets no warning, even when another
place reads the same table whole. The build goes on, because some reads need
every row, as `AllIssues` does:

```sql
SELECT issue.* FROM @issues::Issue AS issue
```

```text
warning: tracker/src/all_issues.rs:5:1: AllIssues reads every row of issues in `issues__issue`: nothing narrows `i`
```

A line and a column count from 1 in the text of the call's SQL, and a column
counts characters. The warning says where a place is in one of three ways:

- Where the call's own SQL names the table, it gives the line and column of the
  name: `at line 3, column 34 of its SQL`.
- Where a spread brings the name, in the WITH entry or the subquery of its
  fragment or in SQL that its arguments write, it gives the spread's marker and
  the marker's line and column: `in @issues::ProjectsWith, spread at line 1,
  column 23 of its SQL`. So two such places of one spread give two warnings
  that name the same spread, and an entry that several spreads read gives its
  warnings at the first of them.
- Where a view's SQL names the table, the view of a fragment among them, it
  gives the view, or the CTE of the view's SQL that names it, as above or
  ``in `assignees` ``.

A CTE of the SQL that a read runs gives one warning for each place it reads a
table whole, however many names read the CTE.

A read with a choice gives one warning for each place that any of its
statements reads whole, and the warning lists each variant whose statement
does. `SortedIssues` without its `WHERE` warns:

```text
warning: tracker/src/issue_list.rs:8:1: SortedIssues reads every row of issues at line 3, column 10 of its SQL: nothing narrows `i`, with sort = IssueSort::Number or sort = IssueSort::Opened or sort = IssueSort::Title
```

A line and a column count in the SQL as the call writes it, with its markers.

A recursive CTE, one whose SQL names itself, reads every row of each table its
SQL reads, through other CTEs and views too (sqlive's SPEC.md, section 8). The
compiler gives one warning for each such table at each place that names the
CTE, and the rest of the read narrows as it would without the CTE. A read that
counts the issues after one issue in its project's numbering warns once, at the
`later` that its count reads:

```sql
WITH RECURSIVE later(number) AS (
    SELECT i.number FROM issues AS i WHERE i.id = :issue
    UNION SELECT n.number FROM issues AS n JOIN later ON n.number = later.number + 1)
SELECT p.name, (SELECT count(*) FROM later) AS later FROM people AS p WHERE p.id = :person
```

```text
warning: tracker/src/later_issues.rs:3:1: LaterIssues reads every row of issues at line 4, column 38 of its SQL: a recursive CTE
```

The warning names what sqlive reruns the read for, not what SQLite reads on
each run. A fragment that groups its rows and joins as a table can read every
row of its tables while sqlive narrows it (section 3).

## 9. Generated types

The compiler writes the Rust for each macro call. A fragment becomes a struct
with one field for each column and spread:

```rust
/// The columns of `Person`.
#[derive(Clone, Debug)]
pub struct Person {
    pub(crate) person_id: PersonId,
    pub(crate) name: String,
    pub(crate) photo: Vec<u8>,
}

impl Person {
    /// Reads the fragment's columns from `row`, the first at `offset`.
    pub fn read(row: &Row<'_>, offset: usize) -> rusqlite::Result<Self> { /* … */ }
}
```

The compiler writes the struct when other crates can name it, which is when
every module around the call is `pub`, or when a read's row names it, as a
field or through a field of another struct it writes. No code names the struct
of any other fragment, so the fragment's file is empty: an app that refuses dead
code can spread such a fragment in writes and FROM clauses alone.

The fields are `pub(crate)`, so only the crate that writes the fragment reads
its columns. The domain decides what other crates see, with methods it writes:

```rust
// people/src/lib.rs
impl Person {
    /// The name this person shows.
    pub fn name(&self) -> &str { &self.name }
}
```

The tracker crate draws the issue's author with `row.author.name()`, and can't
read `row.author.photo`. A domain can rename a column or compute one differently
without changing the crates that spread its fragment. relay gives a component
only the fields of its own fragment for the same reason.

A read becomes three items:

```rust
/// The `IssuePage` read.
pub struct IssuePage;

impl IssuePage {
    /// The composed statement.
    pub const SQL: &str = "SELECT issue.*, author.*, …";
}

/// What the read's request binds.
pub struct IssuePageParams {
    pub issue: Option<IssueId>,
}

/// A row of the read.
#[derive(Clone, Debug)]
pub struct IssuePageRow {
    pub(crate) issue: Option<issues::Issue>,
    pub(crate) author: Option<people::Person>,
    pub(crate) project: Option<issues::Project>,
    pub(crate) assignee: Option<people::Person>,
}
```

The request's struct implements traits of `sqlive-compose`, so that a store
takes a generated read by its type and no other string. A caller binds the
read's parameters and reads its rows through those traits alone:

```rust
/// A statement the compiler generated.
pub trait Statement {
    /// The composed statement for these parameters.
    fn sql(&self) -> &'static str;
    /// The parameters by their names in the statement.
    fn params(&self) -> Vec<(&'static str, &dyn ToSql)>;
}

/// A generated statement that returns rows.
pub trait Returning: Statement {
    /// The row of the statement.
    type Row;
    /// Reads a row of the statement.
    fn read(row: &Row<'_>) -> rusqlite::Result<Self::Row>;
}

/// A generated read, with the footprint the compiler built of it.
pub trait Read: Returning {
    /// The footprint of the statement that `sql` gives, built against the
    /// app's schema and encoded.
    fn footprint(&self) -> &'static [u8];
    /// The statement with its footprint.
    fn compiled(&self) -> CompiledStatement;
}
```

`IssuePageParams` implements `Statement` with `IssuePage::SQL` and the
parameters it binds, `Returning` with `Row = IssuePageRow` and the row's `read`,
and `Read` with the read's footprint. The compiler builds the footprint as sqlive
would when a live query first ran the read ([sqlive's
spec](../sqlive/SPEC.md), section 4), and a store runs the statement that the
parameters' `compiled()` gives, so sqlive builds no footprint as the app runs.
`footprint` gives the footprint compressed, as sqlive encodes it. The traits
are public whatever the visibility of the read's items.

**A read with a choice** has a statement for each variant of its choice
(section 5), so it has no unit struct and no one `SQL`. Its parameters struct
holds the choice as a field, and `sql` and `footprint` give the statement and
footprint of the field's variant. `params` binds every other field:

```rust
pub struct SortedIssuesParams {
    pub sort: IssueSort,
    pub project: ProjectId,
}

impl Statement for SortedIssuesParams {
    fn sql(&self) -> &'static str {
        match self.sort {
            IssueSort::Number => "SELECT i.number AS sort_key, …",
            IssueSort::Opened => "SELECT i.opened_at AS sort_key, …",
            IssueSort::Title => "SELECT i.title AS sort_key, …",
        }
    }
    fn params(&self) -> Vec<(&'static str, &dyn ToSql)> { /* :project */ }
}
```

Every method that runs a read or a write takes one parameters value, with or
without a choice.

The row and each fragment struct derive `Clone` and `Debug`, so an app can keep
a row and print it. They derive no `PartialEq`, and a read's row fields are
`pub(crate)`, as a fragment's are. A derived `eq` reads every field, and so can
code in another crate, so with either rustc can't tell a field that no Rust
code reads. Without them, rustc's `dead_code` lint names each field that no
code of the crate reads, and the app removes its column from the SQL or
declares it for SQL alone (section 2). A complete fragment's struct allows
`dead_code`, since such a fragment states facts that no code may read
(section 2). An app that compares rows, such as a
live query that skips a result equal to its last, compares a value that it
shapes from them, as `process` gives it ([sqlive's spec](../sqlive/SPEC.md),
section 3). A call can declare that value as its record, which the compiler
writes and fills (section 12).

**Visibility.** A read's items are `pub` when every module from the crate's
root to the `read!` call is `pub`, and `pub(crate)` otherwise: the unit struct
and its `SQL`, the parameters struct and its fields, the row struct, and the
structs of the read's JSON documents. The row's fields are `pub(crate)` either
way. A choice's enum follows the same rule for its
`choice!` call. A read in a private module therefore has no `pub`
item that nothing can reach, and the app needs no `#[expect(unreachable_pub)]`
for it. A
fragment follows the same rule for its struct, its `read` and the structs of
its JSON documents; its fields are `pub(crate)` either way. A crate that
spreads a fragment by its path needs every module on that path to be `pub`
anyway, so a fragment in a private module has no other crate to reach it.

The row struct has one field for each spread, named by the spread's alias, and
one for each column that the read itself returns, as `IssueComments` returns
`id`, `body` and `written_at`, except a column declared for SQL alone. A value
spread's alias names its column, so a declaration of that alias for SQL alone,
such as `label_count: sql` for `@issues::LabelCount(parent: i) AS label_count`,
leaves the spread with no field, and the column is a scalar subquery for SQL
alone (section 3). A
fragment or a read whose every column is declared for SQL alone, such as one
that only other statements' SQL or SQLite's planner reads, has a struct with
no field, and its reader names the row it reads nothing of `_row`, and a
fragment's offset `_offset`, so rustc warns on no unused argument.

**Columns.** A column that comes unchanged from a table takes the Rust type of
its STRICT type, such as `i64` for `INTEGER` and `String` for `TEXT` (section
11). A declaration replaces that type with any type that implements rusqlite's
`FromSql`, as `IssueState` does over `state`, and gives a computed column its
type. A declared `bool` reads an INTEGER 0 or 1. The field is an `Option` where
the column can be NULL.

**Spreads.** Whether a spread's field is an `Option` depends on the spread and
on the fragment:

| Spread | Field |
|---|---|
| In `FROM`, where each row the statement returns has a row of it | `Fragment` |
| In `FROM`, where a join gives it NULL: on the right of a `LEFT JOIN`, on the left of a `RIGHT JOIN`, or on either side of a `FULL JOIN`, in parentheses or not | `Option<Fragment>` |
| In the `FROM` of a statement that calls an aggregate with no `GROUP BY` (section 8), which returns a row even over no rows | `Option<Fragment>` |
| In the first `SELECT` of a compound, in `FROM` or as a value, where a later `SELECT` can give NULL in the column that tells a missing row from a row (sections 3 and 8) | `Option<Fragment>` |
| As a value, when the fragment always returns one row | `Fragment` |
| As a value otherwise | `Option<Fragment>` |

A fragment with no column that tells a missing row from a row holds NULL in
each of its fields, so a later `SELECT` of a compound leaves its spread a
`Fragment`.

A fragment always returns one row when its `SELECT` calls an aggregate over its
own rows and has no `GROUP BY`, `HAVING`, `LIMIT` or compound operator (section
8). `UnreadCount` counts, so each issue has a
count, 0 when it has no comments. `IssueLabels` gathers labels into an array,
`[]` when there are none. With a `HAVING count(*) > 0`, the same `SELECT` would
return no row for an issue without labels, and the field would be an `Option`.
`CommentAuthor` selects a person by key with no aggregate, so its field is an
`Option`. A foreign key says that the person exists, but the compiler types a
spread from the fragment's own SQL, and the parent row a spread gives can be
missing where a join gives it NULL.

**JSON documents.** A shape that the header declares becomes a struct with
`Deserialize`, and the column's field holds it. `labels: json<Vec<Label>>` in
`IssueLabels` gives a `labels: Vec<Label>` field. A `hex` field holds bytes: the
generated reader decodes the hexadecimal text that `hex(p.photo)` wrote into
`Vec<u8>`. A field whose value is a bare column is an `Option` where that column
can be NULL.

## 10. How an app's build runs the compiler

The macros and the compiler are in two crates. `sqlive-compose-macros` holds
`fragment!`, `read!`, `write!`, `choice!` and `records!`, because Rust puts
procedural macros in a crate of their own. `sqlive-compose` re-exports them, so
an app writes `sqlive_compose::fragment!`, `sqlive_compose::read!`,
`sqlive_compose::write!`, `sqlive_compose::choice!` and
`sqlive_compose::records!`. Another crate can re-export the macros, with
`sqlive-compose`'s hidden `generated` module beside them, so that an app names
them through that crate: a coven app writes `coven::read!`. With its `compiler`
feature, `sqlive-compose` also holds the compiler, which an app's build script
takes as a build dependency. A crate that writes fragments lists both:

```toml
[package]
name = "issues"
links = "issues_sql"

[dependencies]
people = { path = "../people" }
labels = { path = "../labels" }
comments = { path = "../comments" }
sqlive-compose = { workspace = true }

[build-dependencies]
sqlive-compose = { workspace = true, features = ["compiler"] }
```

The app's own binary compiles the macros, and only the build script compiles the
compiler.

Each macro expands to one line that includes the file that the compiler wrote
for it:

```rust
include!(concat!(env!("OUT_DIR"), "/sqlive_compose/IssuePage.rs"));
```

Each fragment, read, write and choice has a name that no other call of its
crate has, because the name is the file's name.

Beside each call's file, the compiler writes `<Name>.call.json`, which names
where the call is: the file below the crate's folder, as the source reader got
it, and the line of the call's macro path, as in `{"file": "src/issues.rs",
"line": 12}`. A tool that finds an item in a generated file can then name the
call that declared it: coven's unused-pub check reports a generated item at its
call.

Each item of a call's file carries the call's own `#[cfg(…)]` attributes. The
call's `cfg` already decides whether the items compile, but rustc keeps no trace
of it on what the call expands to, so a tool that reads the compiled items, such
as coven's unused-pub check, reads the `cfg` on each item.

**The compiler takes and returns values.** The compiler reads no file and no
environment variable, and opens its in-memory database through sqlive, so it
uses none of the capabilities in [coven's spec,
F.2](../../spec/coven.md#f2-capabilities), itself. Its one entry point is
`compile_crate`, which takes:

- the crate's name;
- the *macros' crate*, the crate through which its code names the macros, such as
  `coven` or `sqlive_compose`;
- a *source reader*, a function that the build script hands in, which takes a
  module file's path and returns the file's text;
- the fragment manifest of each crate the crate depends on directly, as text;
- the *setup step*, the schema as data;
- whether the app's schema runs the crate's view part (`views`):
  `Views::InSchema` for a crate that the schema lists, or
  `Views::Absent` for a crate that no schema lists, such as an interface's
  crate, which a domain's schema can't name without depending on it. One
  switch covers every fragment of the crate;
- the `cfg` names that the setup step's builds decide (`cfgs`), each with
  whether they set it, such as `desktop` for an app whose schema differs
  between its desktop and phone builds;
- the crate features that only the app's tests turn on (`test_features`), whose
  reads and writes the lists leave out ([section
  13](#13-testing-what-a-read-or-a-write-costs)).

`compile_crate` finds the crate's macro calls, those written
`<macros' crate>::fragment!`, `<macros' crate>::read!`, `<macros'
crate>::write!` and `<macros' crate>::choice!`, by walking its modules from
`src/lib.rs` with the source reader. The code it writes names the statement
traits and everything else it uses in `::<macros' crate>::generated`, so the
crate it compiles needs no dependency on `sqlive-compose` when its macros'
crate is another one. A macros' crate that isn't one Rust identifier fails
the build.

**The compiler skips a call that the setup's builds don't compile.** The
`#[cfg(…)]` attributes of a call, and of the modules around it, decide that.
Of the names in them, the builds decide those in `cfgs`. Every other
predicate stays open, such as `test`, a feature or `target_os`. `all`, `any`
and `not` give true or false where the decided names settle it, whatever the
open predicates are. The compiler skips a call only when one of its attributes
is false. So for builds that don't set `desktop`, `compile_crate` skips a call
under `desktop` or `all(desktop, test)`, and compiles a call under
`any(desktop, test)` or under no `cfg`. A call it skips reads no table,
declares no fragment or record, and adds nothing to the manifest or the files.
A build script that checks a crate against several schemas calls
`compile_crate` once for each, with that schema's `cfgs`.

When everything passes, it returns:

- each generated file's name and text, with the crate's records macro in
  `crate-records.rs` (section 12), a name that no call's name gives;
- the crate's own fragment manifest, as text;
- every path the source reader gave a file for, so that Cargo runs the build
  script again when one changes;
- its warnings;
- each `fragment!`, `read!` and `write!` call it compiled, in the order the walk
  finds them: which macro it is,
  its name, its location, its SQL as its author wrote it, with the spreads in
  place, the SQL of each variant of a read's choice, with the spreads in place,
  which is empty for a call with no choice, and the tables and views its own SQL
  reads. The reads are the names after FROM and JOIN at any depth, lowercase,
  with a schema's prefix dropped.
  They leave out the call's own CTEs and relations, table-valued functions,
  what the fragments it spreads read and the table that a write's INSERT, UPDATE
  or DELETE changes, so a tool that checks which tables a crate's calls read
  takes the compiler's own list and finds the calls, reads the SQL and names the
  tables by no rule of its own. Each call also gives its Rust path from its
  crate's name, each spread its SQL writes, with the fragment's path, the
  spread's alias and whether it stands as a FROM item, each spread a
  relation's argument writes, and, of a fragment, the columns its header
  declares for SQL alone. A module marked
  `#[cfg(test)]` is not walked, and its calls are not reported;
- the crate's reads (`reads`): each `read!` call that a build of the app without
  its tests may compile, with the parameters it binds and the SQL of each of its
  statements, which the app's test of what its reads cost runs ([section
  13](#13-testing-what-a-read-or-a-write-costs));
- the crate's writes (`writes`): each `write!` call that such a build may
  compile, with its SQL, which the saves of the app's test of what its writes
  cost run ([section 13](#13-testing-what-a-read-or-a-write-costs));
- the setup step's schema fingerprint, whole (`fingerprint`) and in pieces
  (`pieces`): one piece of the database before the setup, one for each function
  and each collation, and one for each SQL text ([sqlive's
  spec](../sqlive/SPEC.md), section 4);
- the crate's *view part* (`view_part`): a `CREATE VIEW` statement for each of
  its fragments that reads no value from outside, each after the views it
  names, and the view part's piece of the schema fingerprint, which lists those
  views. A crate whose view part is `Views::Absent` has no views: each such
  fragment is a WITH entry of the statements that spread it, in its own crate
  and in the crates that depend on it, and its view part is empty.

`compile_crate` runs the setup step on its in-memory database, then the view
part of each crate that the manifests give, in their order. It writes the
crate's own views as their fragments compile, runs each, and then compiles the
crate's reads and writes. The program runs the same SQL in its database: it
runs each crate's view part after its setup and after the view parts of the
crates that crate depends on. Each crate's build script hands its view part and
its piece to the program, as it hands on its manifest, and the program merges
each piece into the fingerprint it passes as its database opens. A database
without the views, or with other views, then fails to open.

`unread_sql_columns` takes the fragments manifest of every crate of a
workspace, and returns each column for SQL alone of a fragment that is not
complete that no statement names (section 2), with the fragment's location.
The workspace runs it as a step of its own after its crates' builds. A
workspace of one crate, such as coven's notes example, runs it in that crate's
build script, over the crate's own manifest.

`pieces_after` takes a setup step and SQL texts that run after the setup's own,
and returns the piece of each of those texts. A program whose database runs a
text that the setup step doesn't hold, such as a migration that only some
builds run, merges that text's piece into the fingerprint it passes.

When something fails, it returns its errors instead. Each error is a typed
variant that holds its location, what it concerns and its cause, such as
SQLite's own error in the example of section 8. A warning holds its location,
the read's name, the table, the place, the reason and, for a read with a
choice, the variants whose statements read the place whole. The build script
turns both into text.

**The setup step** holds the schema's SQL texts, in the order to run, and the
name, argument count and determinism of each SQL function, and the name of each
collation, that the program registers on its database. SQLite fails to prepare
a statement that names an unknown function or collation, so the compiler
registers a stand-in under each of those names.
The program passes the setup's fingerprint, with the pieces of the view parts
merged in, as its database opens, and the open checks the database's whole
schema against it before any read runs: the open
fails when the database shows a table, index, view, trigger, function or
collation otherwise than the compiler's setup did ([sqlive's
spec](../sqlive/SPEC.md), section 4). So the setup step lists every function
and collation the program registers, not only those its SQL names. The
tracker's setup step runs its migrations in order:

```rust
// tracker-schema/src/lib.rs
pub fn setup() -> Setup {
    Setup {
        sql: vec![
            include_str!("../migrations/0001_tables.sql").into(),
            include_str!("../migrations/0002_comment_reads.sql").into(),
        ],
        functions: vec![Function { name: "fold_case".into(), arguments: 1, deterministic: true }],
        collations: vec![],
    }
}
```

**A crate hands its fragments to the crates that spread them** through a
*manifest*, a JSON text that holds each fragment's Rust path, parameters, parent
table and relations, how many columns it returns, the positions of the columns
that each of its rows holds a value in, the first of which tells a missing row
from a row, whether it always returns one row, and the path of the record it
declares, which a record that nests its spread holds. For each fragment it also
holds the fragment's class: a view, with the view's name; a WITH entry; or a
fragment that stays where it stands. A fragment that is no view comes with its
SQL, every spread expanded, and the WITH entries that SQL reads, each after the
entries it reads (section 4). The manifest also holds the crate's own calls,
as the compiler reports them (above), and the crate's view part,
after the view parts of the crates it depends on, by crate. Two manifests that
give one crate's view part otherwise fail the build.

Because the SQL is expanded already, a crate needs only the manifests of the
crates it depends on directly: the manifest of `issues` holds `IssueListItem`
with the SQL of `UnreadCount` inside it, and the view part of `people`, so the
tracker crate composes `IssueList` without the manifests of `comments` and
`people`.

Cargo passes on the manifest's path. A crate that sets `links`, as `issues` does
above, can print metadata from its build script, and Cargo runs that script
before the scripts of the crates that depend on it directly. The path reaches
them in the environment variable `DEP_<LINKS>_<KEY>`. So the build script of
`tracker` reads `DEP_ISSUES_SQL_SQLIVE_FRAGMENTS`:

```rust
// tracker/build.rs
use sqlive_compose::compiler::{compile_crate, Input, Views};
use std::{collections::BTreeMap, env, fs, path::PathBuf};

fn main() {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let out = PathBuf::from(env::var("OUT_DIR").unwrap());
    let generated = out.join("sqlive_compose");
    fs::create_dir_all(&generated).unwrap();

    // One manifest for each direct dependency that writes fragments.
    let manifests = ["PEOPLE", "LABELS", "ISSUES"]
        .iter()
        .map(|links| {
            let path = env::var(format!("DEP_{links}_SQL_SQLIVE_FRAGMENTS")).unwrap();
            println!("cargo::rerun-if-changed={path}");
            fs::read_to_string(path).unwrap()
        })
        .collect();

    let output = match compile_crate(Input {
        crate_name: "tracker".into(),
        macros_crate: "sqlive_compose".into(),
        source_reader: &|path| fs::read_to_string(root.join(path)),
        manifests,
        setup: tracker_schema::setup(),
        views: Views::InSchema,
        // The tracker has one schema, so no `cfg` leaves a call out of it.
        cfgs: BTreeMap::new(),
        // No feature of the tracker is for its tests alone (section 13).
        test_features: Vec::new(),
    }) {
        Ok(output) => output,
        Err(errors) => {
            // The script's own function gives each error its text.
            errors.iter().for_each(|error| println!("cargo::error={}", text_of_error(error)));
            std::process::exit(1);
        }
    };
    for (name, text) in &output.files {
        fs::write(generated.join(name), text).unwrap();
    }
    for path in &output.read {
        println!("cargo::rerun-if-changed={}", root.join(path).display());
    }
    for warning in &output.warnings {
        println!("cargo::warning={}", text_of_warning(warning));
    }
    // The app runs this crate's view part in its schema, and passes the
    // fingerprint with each crate's view part merged in as its database opens.
    fs::write(out.join("views.sql"), &output.view_part.sql).unwrap();
    fs::write(out.join("view_piece.json"), output.view_part.piece.encode()).unwrap();
    fs::write(out.join("schema_fingerprint.json"), output.fingerprint.encode()).unwrap();
    // The app's test of what its reads cost runs each of them, and the one of
    // what its writes cost runs saves that run each of them (section 13).
    let reads = serde_json::to_string(&output.reads).unwrap();
    fs::write(out.join("reads.json"), reads).unwrap();
    let writes = serde_json::to_string(&output.writes).unwrap();
    fs::write(out.join("writes.json"), writes).unwrap();
    // Offer this crate's own fragments to the crates that depend on it.
    let manifest = out.join("fragments.json");
    fs::write(&manifest, &output.manifest).unwrap();
    println!("cargo::metadata=sqlive_fragments={}", manifest.display());
}
```

Here the crate `tracker-schema` embeds the schema's SQL, and each build script
takes it as a build dependency, so Cargo runs the script again when a migration
changes.

## 11. Writes

A store that takes only generated statements still has to write. The `write!`
macro declares a write with the header of a read and one statement of SQL: an
INSERT, REPLACE, UPDATE or DELETE, with the `OR` forms, an upsert, a WITH clause
before it, `UPDATE … FROM` and RETURNING. A write is its own macro, and not a
`read!` that happens to write, for two reasons. No live query runs a write, so
sqlive analyzes none of it and a write gets no whole-table warning. A write also
returns a count of changed rows, and rows only when it has RETURNING.

The issue tracker marks a person's comments read with an upsert:

```rust
// comments/src/lib.rs
sqlive_compose::write!(
    MarkRead(issue: IssueId, person: PersonId, at: Timestamp),
    r#"
    INSERT INTO comment_reads (issue_id, person_id, read_at)
    VALUES (:issue, :person, :at)
    ON CONFLICT (issue_id, person_id) DO UPDATE SET read_at = excluded.read_at
"#);
```

A write that returns rows names them after RETURNING. A column that comes from
the table needs no declaration, and a computed one is declared in braces, as in
a read (section 9):

```rust
// issues/src/lib.rs
sqlive_compose::write!(
    OpenIssue(id: IssueId, project: ProjectId, title: &'p str, author: PersonId, at: Timestamp),
    r#"
    INSERT INTO issues (id, project_id, number, title, state, author_id, opened_at)
    SELECT :id, :project, COALESCE(MAX(i.number), 0) + 1, :title, 'open', :author, :at
    FROM issues AS i
    WHERE i.project_id = :project
    RETURNING number
"#);
```

**Parameters.** Each parameter has a Rust type that implements rusqlite's
`ToSql`, and the SQL writes it `:name`. A write's parameters may borrow what the
caller holds for the one call, so a parameter's type may name the lifetime `'p`,
as `title: &'p str` does, or `'static`. A reference with no lifetime, and any
other lifetime, fails the build. A read's parameters stay owned, because a live
query keeps its request. A write has no parent row and no relations.

**Spreads.** A write spreads a fragment as a read does (sections 3 and 4): in any
`FROM` of the statement, such as the SELECT of an INSERT, the `FROM` of an
UPDATE, or a subquery in a WHERE. The labels crate labels every open issue of a
project with the issues crate's `OpenIssueIds`:

```rust
// labels/src/lib.rs
sqlive_compose::write!(LabelOpenIssues(project: ProjectId, label: LabelId), r#"
    INSERT OR IGNORE INTO issue_labels (issue_id, label_id)
    SELECT open_issue.issue_id, :label
    FROM @issues::OpenIssueIds(project: :project) AS open_issue
"#);
```

A write takes the WITH entries of its spreads before its INSERT, REPLACE, UPDATE
or DELETE, in one WITH with its own CTEs, as a read does:

```sql
WITH issues__OpenIssueIds__1 AS (
    SELECT i.id AS issue_id
    FROM issues AS i
    WHERE i.project_id = :project AND i.state = 'open')
INSERT OR IGNORE INTO issue_labels (issue_id, label_id)
SELECT open_issue.issue_id, :label
FROM issues__OpenIssueIds__1 AS open_issue
```

The table that an UPDATE, a DELETE or an INSERT changes is a `FROM` item for the
spread of a fragment with a parent row, under its alias or its name. So an
UPDATE sets a column from a fragment that reads the row it changes:

```sql
UPDATE issues SET labels_seen = @labels::IssueLabelCount(parent: issues)
WHERE id = :id
```

**What the build checks.** The compiler runs these checks on a write call, in
this order:

1. *Spreads*, as for a read (section 8).
2. *One write.* The SQL is one statement whose first word after its WITH clause
   is INSERT, REPLACE, UPDATE or DELETE. SQLite refuses a second statement, and
   the compiler refuses SQL that is any other statement. A `read!` or a
   `fragment!` whose statement writes fails too: SQLite says whether a prepared
   statement changes the database, and only `write!` may.
3. *Prepare.* SQLite prepares the statement on the schema. That refuses an
   unknown table or column, an `ON CONFLICT` target that matches no primary key
   or unique constraint, and a trigger of the schema that the statement fires
   and whose body doesn't prepare.
4. *Parameters*, as for a read: each `:name` is declared and each declared one
   is read.
5. *NULL into NOT NULL.* SQLite prepares a statement that binds NULL to a NOT
   NULL column and refuses it only when it runs. So a parameter whose type is an
   `Option` fails the build when it is the whole value of a NOT NULL column: an
   item of VALUES, an item of the SELECT of an INSERT, or the value in a SET of
   an UPDATE or of an upsert's DO UPDATE. The compiler pairs the columns and
   values of a row assignment such as `SET (title, body) = (:title, :body)`
   in order, even when more parentheses surround the whole row value.
   An INSERT with no column list takes the table's visible
   columns that it can set, in order. The compiler reports an error if
   it can't read the target's columns or pair a VALUES row with them.
   When a row assignment takes its values from a subquery, the compiler
   reports an error even when COLLATE applies to the result. The check covers
   a parameter that provides the whole value. SQLite checks values from
   expressions such as `:a || :b` when the write runs.
6. *RETURNING columns*, typed by the rules of a read's result columns (section
   9): from the table's column, or from a declaration. A RETURNING item reads
   the table the statement changes.

The compiler doesn't ask sqlive what a write depends on, so a write's own SQL
may hold a shape that section 14 lists, such as a `NATURAL` join. The compiler
checked the fragments it spreads when their crate compiled. It renames a write's
CTEs to `<crate>__<write>__<cte>`, as it does a read's.

**What it generates.** For `OpenIssue`, the compiler writes:

```rust
/// The `OpenIssue` write.
pub(crate) struct OpenIssue;

impl OpenIssue {
    /// The composed statement.
    pub(crate) const SQL: &'static str = "INSERT INTO issues …";
}

/// What the `OpenIssue` write binds.
pub(crate) struct OpenIssueParams<'p> {
    pub(crate) id: IssueId,
    pub(crate) project: ProjectId,
    pub(crate) title: &'p str,
    pub(crate) author: PersonId,
    pub(crate) at: Timestamp,
}

/// A row that the `OpenIssue` write returns.
#[derive(Clone, Debug)]
pub(crate) struct OpenIssueRow {
    pub(crate) number: i64,
}
```

The parameters struct implements the traits of section 9, which a store takes:

| Trait | Implemented by | What it adds to `Statement` |
|---|---|---|
| `Write` | the parameters of a write with no RETURNING | nothing |
| `WriteReturning` | the parameters of a write with RETURNING | `Returning`'s `Row` and `read` of one row |

The struct has the lifetime `'p` only when a parameter names it, and the row
exists only when the statement returns columns. A write's items are always
`pub(crate)`, whatever the modules around the call: only the crate of a domain
writes its tables, and it hands other crates functions that take an open write,
never its statements.

## 12. Records

A row and a fragment's struct keep their fields `pub(crate)` (section 9), so a
crate that hands a screen's values to another layer, such as the bindings of an
app's interface, copies them into a struct of its own. A *record* is that struct,
which the compiler writes from the call's header. Each field names the column
or spread it takes, and the compiler checks that every column of the call
reaches a field. So no column reaches the other layer by a copy that someone
wrote by hand and forgot to remove, and no column is read that no field takes.

The tracker's issue page shows an issue's title and number with its author. The
people crate declares the author's record on its fragment, and the page's read
declares its own, which nests the author's:

```rust
// people/src/lib.rs
sqlive_compose::fragment!(
    Person { person_id: PersonId }
    record PersonCard { id = person_id, name, photo },
    r#"
    SELECT p.id AS person_id, p.name, p.photo FROM people AS p
"#);
```

```rust
// tracker/src/issue_page.rs
sqlive_compose::read!(
    IssueHeading(issue: IssueId)
    record Option<IssueHeadingCard> {
        title,
        number: u32 = checked number,
        author,
    },
    r#"
    SELECT i.title, i.number, author.*
    FROM issues AS i
    JOIN @people::Person AS author ON author.person_id = i.author_id
    WHERE i.id = :issue
"#);
```

The compiler writes the records beside the call's other items:

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct PersonCard {
    pub id: PersonId,
    pub name: String,
    pub photo: Vec<u8>,
}

impl Person {
    /// Builds the record `PersonCard` of the fragment's columns.
    pub fn record(self) -> rusqlite::Result<PersonCard> { /* … */ }
}

#[derive(Clone, Debug, PartialEq)]
pub struct IssueHeadingCard {
    pub title: String,
    pub number: u32,
    pub author: people::PersonCard,
}

impl IssueHeadingRow {
    /// Builds the record `IssueHeadingCard` of the read's rows.
    pub fn records(rows: Vec<Self>) -> rusqlite::Result<Option<IssueHeadingCard>> { /* … */ }
}
```

A live query of the read gives the record as its value, which compares with
its last value since the record derives `PartialEq`:

```rust
handle.subscribe(IssueHeadingParams { issue })
    .process(|rows: Vec<IssueHeadingRow>| Ok(IssueHeadingRow::records(rows)?))
```

**The declaration.** A record follows the call's declarations, after
`record`. A fragment's record is one for each of its rows: `record Name { … }`.
A read's record says what its rows give: `record Vec<Name> { … }` is one record
for each row, and `record Option<Name> { … }` is the record of at most one row,
`None` for no row, where a second row fails the read. A write declares no
record, since its rows go to the code that runs it. Each field is one of these:

- `name` takes the column or spread `name` of the call's row, with its type.
- `name = other` takes the column or spread `other` under the field's name, as
  `id = person_id` does.
- `name = alias.column` takes a column of the spread `alias`, when the spread's
  fragment is one of the call's own crate. Another crate's fragment keeps its
  columns to itself (section 9), so a record nests its record instead.
- `name: Type = column`, where the column is an `Option` of `Type`, takes the
  value and fails the read on NULL, naming the column.
- `name: Type = checked column` converts an integer to a narrower type, with
  Rust's `TryFrom`, and fails the read with the column's name and its value
  when the value doesn't fit. With `Option<Type>`, NULL stays `None`.
- `name: Type = path(input, …)` calls a function of the crate on columns and
  spreads of the row, each passed as an argument of its own, in the order the
  declaration names them, and takes what it returns. `path(input, …)?` calls a
  function that returns a `Result`, and its error fails the read.

A field that names a whole spread nests the record of the spread's fragment,
built by the fragment's `record`, so the fragment's crate decides what the
record holds. The field is an `Option` where the spread's field is (section 9).
A spread whose fragment declares no record can't be such a field, but can be an
input of a function.

**Every column reaches the record.** Each column and spread of the call's row,
but of a complete fragment's (section 2), is taken by a field, or is an input
of a function. A column that only SQL
reads is declared `column: sql` and has no field to take (section 2). The build
fails on any other column:

```text
people/src/lib.rs:2:1: Person returns photo, which no field of its record PersonCard takes and no shaping function reads: take it in a field, pass it to a function, or declare it photo: sql
```

So each column that a record's call returns reaches a field that the other
layer can read, or a function that rustc checks reads each of its arguments.

**One record for one list.** A list can read its rows with several reads, such
as a window from the top and one from a given row. Each of them names the same
record, and the compiler writes the record's struct once, in the file of the
first call that names it, in the order the compiler finds the calls. Two calls
that give one record other fields or types fail the build:

```text
tracker/src/issue_list.rs:30:1: IssuesFrom gives the record IssueLine { title: String, number: i64 }, and the call at tracker/src/issue_list.rs:12:1 gives it { title: String, number: u32 }
```

A record's name is unique in its crate, so the struct's path is the module of
its first call and the name.

**A head and a list.** A short list that is never windowed, such as the
comments under an issue, can come with the values the page shows once, such as
the issue. The read joins those values `ON 1`, from spreads that give one row,
and its `Option` record declares one field of the form `name: Vec<Item> { … }`,
whose fields make a record of each row. The other fields are the *head*: they
take their values from the first row, and name only spreads, since each row
repeats a spread joined `ON 1` and a column can differ between rows. No row
gives `None`:

```rust
sqlive_compose::read!(
    Thread(issue: IssueId)
    record Option<ThreadPage> { issue, comments: Vec<ThreadComment> { id, body } },
    r#"
    SELECT issue.*, c.id, c.body
    FROM @issues::OpenedIssue(issue: :issue) AS issue JOIN comments AS c ON 1
    WHERE c.issue_id = :issue
"#);
```

The record's struct declares its fields in the order the header names them,
the list in its place among the head's fields, and the records macro passes
them in that order. A binding that writes a record's constructor from its
fields, such as one with a label for each, keeps the order the header gives.

A windowed list reads its head with a read of its own, since a window of the
list holds a part of the rows.

**Failures.** A record's function fails with the errors a read's row fails
with, so code that reads a row reads a record the same way:

| What fails | Error |
|---|---|
| NULL in a field that holds none | `InvalidColumnType`, with the column's place and name |
| A value that `checked` can't convert | `FromSqlConversionFailure`, with the column's place and an error that names the column and the value |
| A function's error | `UserFunctionError`, with an error that names the record and field |
| A second row of an `Option` record without a list | `QueryReturnedMoreThanOneRow` |

**Visibility.** A record and its fields are `pub` when any call that names the
record is `pub` to other crates (section 9), and `pub(crate)` otherwise, as are
its fragment's `record` and its read's `records`.

**The records macro.** A crate that hands its records to a crate that declares
them for another layer, such as a crate of interface bindings, writes
`records!();` at its root. The macro includes a `macro_rules!` macro that the
compiler writes for the crate, named `<crate>_records` and exported from the
crate's root. It passes the macro its caller names each `pub` record of the
crate, with the record's path and its fields' names and types, each path from
`crate::` written from `$crate::`:

```rust
// issues-bindings/src/lib.rs
macro_rules! mirror {
    ($($record:path { $($field:ident: $ty:ty),* })*) => { /* … */ };
}
issues::issues_records!(mirror);
```

The other crate expands what it needs from them, such as a declaration of each
record for its bindings, and nobody writes those declarations by hand. A field's
type passes as its call writes it, so a record that another crate declares
names each type by a path that resolves there, such as one from `crate::`.

**Edge cases.** A record of a fragment that no read nests and that no other
crate can name is dead code, which the app's `dead_code` lint names. Each
function's code moves each column into its field at its last use and clones it
before, and the head clones each value of the first row. A record that
takes the name of another struct the compiler writes in its module, such as
`<Read>Row`, fails to compile.

## 13. Testing what a read or a write costs

A person waits for each read of a screen. A read of one project's issues that
takes 1 ms for a project of 10 can take 10 seconds for a project of 1,000, when
SQLite goes through the issues once for each issue. A test on a store of a few
rows passes with either plan, so the app's test runs each read on stores of
growing size and counts SQLite's steps. SQLite counts the same steps on a slow
computer and a busy one, so the test compares no times.

The compiler returns the list of a crate's reads (`Output::reads`), and the
build script writes it for the test. The list gives each read's Rust path, the
parameters it binds, and the SQL it runs, a statement for each variant of its
choice. A read that only tests compile is not on it: one under `#[cfg(test)]`,
or under a feature that the build script names in `Input::test_features`. A new
read is on the list with no one adding it, so no read goes unmeasured.

The app's test builds the stores in *series*, runs each read on each store, and
gives `growth::failures` the names of the reads' statements, the series, the most
steps a read may take and the app's allowances. The stores of one series differ in
one count, such as 10, 100 and 1,000 issues in the one project whose id the reads
bind, or 10, 100 and 1,000 other projects. A series also states the largest such
count that a store of the app can have, such as 100,000 issues (`Series::reaches`).
A run says how many steps SQLite took and how many rows it returned. A statement
fails when:

- it did not run to its end on one of the stores, because the app gave no value
  for a parameter, SQLite failed it, the test stopped it after a number of steps
  or the test has no run of it;
- it returned no row on any store, since a value that names nothing in the store
  makes each read short;
- it took more than the most steps, on a store of any size;
- it would take more than the most steps on a store of the size that the series
  reaches. The check adds as many steps for each issue past the last store as the
  statement took for each issue between the last two stores. A read that goes
  through every issue at 4 steps each, and takes 20,000 other steps, takes 24,000
  steps with 1,000 issues, a fifth more than with 100, and would take 420,000 with
  100,000 issues. The check does not extend the steps of a read that returned more
  rows on the last store than on the one before it, and names a read that failed
  on the test's stores for that alone;
- its steps grew faster than its rows from one store to the next. A read of one
  project that goes through every project's issues returns the same rows on each
  store of the second series and takes more steps, so it fails.

Twice the growth of the rows passes, because a sort takes more steps for each row
when it has more rows. Growth from fewer than 1,000 steps counts as growth from
1,000, because so short a statement spends most of its steps on starting.

**Writes.** A write that goes through a whole table to change one row, or whose
triggers do, makes each save slower as the store grows. The compiler returns the
list of a crate's writes as well (`Output::writes`), with each write's Rust path
and its SQL, and leaves out one that only tests compile. A write can't run alone
on made-up values, because its constraints and triggers hold only for a save's own
values. So the app's test runs the app's own saves on each store of a series,
the same saves on each. For each write, the store counts the steps that its runs
and their triggers took, and the rows that the write itself changed. The store
does not count the rows that triggers changed. The test gives `growth::failures`
the writes' names, and the check judges a write as it judges a read, by the rows
it changed instead of the rows it returned. A write that no save ran has no run,
so it fails, and a new write needs a save in the test. A write that a save runs
and that changes no row on any store fails too.

An `INSTEAD OF` trigger makes the changes of a write to a view, so the store
counts no row for the write itself. The test gives such a write
`Allows::NoRows`, and the check then judges its steps as those of a write that
changes one row.

An *allowance* lets one read or write do one of these things, and says why:

- `Allows::GrowthWith("issues")`: take steps that grow as the stores of that
  series do. A count of a project's issues returns one row and reads each issue.
  Its steps still fail when they grow faster than the stores. The read may also
  take more than the most steps at the size that the series reaches, but not on
  the test's stores.
- `Allows::MoreSteps`: take more than the most steps on the test's stores, such as
  an export of every issue.
- `Allows::NoRows`: return or change no row, such as a list of errors that the
  stores have none of.

No allowance excuses a read that did not run to its end, so a test that stops
its reads gives a number of steps above what a read with `Allows::MoreSteps`
takes. An allowance fails when it gives no
reason, when it names no statement or no series of the test, and when its read or
write passes without it. The test itself fails when it has
no series, and when a series has fewer than two stores, an empty store, or a
store no larger than the one before it, because it then measured no growth. The
test also fails when a store is larger than the series reaches, because the size
that the test states is then wrong.

The `growth` feature has this check. sqlive-compose opens no database, so the
app's store runs the statements and counts the steps: coven's `run_reads` runs the
reads, and its `run_writes` runs the app's saves and says what their writes took
([api.md E4](../../spec/api.md#e4-reading)). Each first replaces the statistics
from which SQLite picks its plans, so two runs of the test count the same steps.

## 14. Reference

### Headers

```text
fragment!(Name <complete> <parameters> <parent> <relations> <declarations> <record>, r#"SQL"#);
read!(Name <parameters> <declarations> <record>, r#"SQL"#);
write!(Name <parameters> <declarations>, r#"SQL"#);
choice!(Name { Variant = column, … });
records!();

complete      complete
parameters    (name: RustType, …)
parent        on table
relations     with relation(column STRICT_TYPE, …), …
declarations  { column: RustType, column: json<RustType>, column: sql, …
                struct Shape { field: RustType, … } }
record        record Name { fields }          in a fragment
              record Vec<Name> { fields }     in a read, a record for each row
              record Option<Name> { fields }  in a read, at most one row
fields        name, name = source, name: RustType = source,
              name: RustType = checked source,
              name: RustType = path(source, …), name: RustType = path(source, …)?,
              name: Vec<Item> { fields }      once, in a read's Option record
source        column, spread, alias.column
```

Every part of a header after the name is optional. A `struct` in the
declarations is the shape of a JSON document, for a column that the same header
declares as `json<T>`. Its fields may have the type `hex`. `column: sql`
declares a column that only SQL reads, which gets no field, in a fragment or
a read. A read's parameter
whose type is `crate::…::Name` of a `choice!` is its choice parameter. A
choice lists at least one variant, each once, and each column is one SQL
identifier.

### Markers

| Marker | Where | Meaning |
|---|---|---|
| `@path::Fragment` | in `FROM`, or where a value goes | Spreads the fragment. The path is the fragment type's Rust path: `crate::…` for this crate, `<dependency>::…` for another. |
| `(name: :parameter)` | after a fragment's path | Binds the fragment's parameter `name` to the statement's `:parameter`. |
| `(parent: alias)` | after a fragment's path | Takes the parent row from the `FROM` item `alias`. |
| `(relation: (SELECT …))`, `(relation: @path::Fragment)` | after a fragment's path | Gives the relation its rows. |
| `@parent.column` | in a fragment with a parent row | Names a column of the parent row. |
| `{name}` | in a read with the choice parameter `name` | Stands for the column of the choice's variant, in the statement of that variant. |

Arguments in one pair of parentheses are separated by commas.

### Types

The compiler gives a column that comes unchanged from a table this Rust type:

| STRICT type | Rust type |
|---|---|
| `INTEGER` | `i64` |
| `TEXT` | `String` |
| `BLOB` | `Vec<u8>` |
| `REAL` | `f64` |
| `ANY` | `SqlValue` |

### Shapes sqlive can't analyze

A read that holds one of these in a place sqlive reads fails the build. A
write's own SQL may hold them, since sqlive reads none of it:

- a `NATURAL` or `RIGHT` join;
- a parenthesized join that has an alias, starts with another parenthesized
  join, or joins by `USING`, and one whose rows aren't its tables joined in turn;
- `USING` inside a parenthesized join;
- `x IN table`;
- a hidden column of an FTS5 table, such as `rank`;
- a table or table function outside the main schema, and a name that is no CTE,
  ordinary table, view or FTS5 table that keeps its own content;
- a CTE whose column list has another length than its `SELECT`'s columns;
- SQL that sqlive's parser can't read, or that is more than one `SELECT`.

In an app's view, such a shape makes sqlive read that view whole and analyze the
rest of the statement, so the compiler warns and the build goes on.

### Generated names

| Macro call | Generated |
|---|---|
| `fragment!(Person …)` | `Person`, with `read`, and one struct for each JSON shape |
| `read!(IssuePage …)` | `IssuePage::SQL`, `IssuePageParams` with its `Statement`, `Returning` and `Read` impls, `IssuePageRow` |
| `read!(SortedIssues(sort: crate::…::IssueSort, …) …)` | `SortedIssuesParams` with its `Statement`, `Returning` and `Read` impls, `SortedIssuesRow`, and no unit struct |
| `choice!(IssueSort …)` | the enum `IssueSort`, with a variant for each column |
| `fragment!(Person … record PersonCard …)` | `PersonCard`, and `Person`'s `record` |
| `read!(IssueHeading … record Option<IssueHeadingCard> …)` | `IssueHeadingCard`, and `IssueHeadingRow`'s `records` |
| `records!()` in the crate `issues` | the macro `issues_records`, at the crate's root |
| `write!(OpenIssue …)` | `OpenIssue::SQL`, `OpenIssueParams` with its `Statement` impl and its `Write` impl, or its `Returning` and `WriteReturning` impls, and `OpenIssueRow` when it returns columns |
| A fragment that reads no value from outside | the view `<crate>__<fragment>`, lowercase, in the crate's view part, or, in a crate whose view part is `Views::Absent`, the WITH entry `<crate>__<fragment>__1` |
| A fragment with parameters or relations, for the `k`th distinct set of values a statement's spreads bind it to | the WITH entry `<crate>__<fragment>__<k>` |
| A fragment's relation, for the `k`th distinct rows a statement's spreads give it | the WITH entry `<crate>__<fragment>__<relation>__<k>` |
| A WITH entry inside a view | the entry's name after `<view>__` |
| A CTE of a fragment | `<crate>__<fragment>__<name>` |
| The file of each macro | `OUT_DIR/sqlive_compose/<Name>.rs` |
| The file that names where each macro's call is | `OUT_DIR/sqlive_compose/<Name>.call.json` |
| The file of the crate's records macro | `OUT_DIR/sqlive_compose/crate-records.rs` |
