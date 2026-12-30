import CovenQueue.ConversionChain

/-! §18.1: a migration's kind comes from the app's migrations and newest
declarations alone.

A breaking migration's `startsFrom` states the synced tables and their
declarations just before it. So the declarations a schema version has are the
`startsFrom` of the first breaking migration past it, or the app's newest ones
after the last (`declarationsAt`, Rust `migration_declarations::at`). A migration is
judged by the declarations before and after it: which tables count as synced,
and what it changes about them.

A device also records the declarations of its last open. A new install, a join,
a restore, a creator's first open and a rebuild's database record none. The
record refuses an open whose app disagrees with it (`admits`), and it never
decides a kind (`kinds_of_a_new_install`). Deciding kinds by the record makes
devices disagree (`recorded_classification_diverges`).

A table's rows have merge records from the writes of an open that declares it,
or from the migration write of a breaking migration that starts syncing it. So
an open refuses a table that would sync with rows that have neither, and one
that a breaking migration stopped and none that the device ran since starts,
whose changes the device has left out (`unstarted`, `stillStopped`).

An app stops syncing a table that it keeps only with a breaking migration, so
an open also refuses to leave one out that the last open declared
(`unstopped`). The record is one device's, so two devices can still differ on a
table that one of them never declared (`versions_can_differ`). Each device
therefore leaves out a change made before a breaking migration that it ran
stopped the table, also once the table syncs again, and stops at any other
change of a table its app doesn't declare (`receives`).

A device records, as it runs a breaking migration, the tables that the migration
stops. A later release that declares such a table again changes what its
migrations say of the earlier one (`declarationsAt`), so the record can't be
worked out again (`later_release_hides_a_stop`). -/

namespace CovenQueue.Kinds

/-- One synced table's declaration: who may write its rows, and its file
reference columns, each with whether it is write-once. -/
structure Declared where
  permission : Nat
  files : List (Nat × Bool)
  deriving DecidableEq, Repr

/-- The synced tables of one set of declarations, by name. -/
abbrev Declarations := List (Nat × Declared)

/-- One app migration as every device runs it. Tables and columns are named by
number. -/
structure Migration where
  version : Nat
  declaration : Chain.Declaration
  /-- The synced tables just before a breaking migration; empty for an
  addition. -/
  startsFrom : Declarations
  /-- Each table that survives it: its name before and after. -/
  tables : List (Nat × Nat)
  /-- Each column that survives it: its table's name before, its name before
  and its name after. -/
  columns : List (Nat × Nat × Nat)
  /-- The tables whose definition it changes beyond an addition, whose rows its
  statements write, or that it drops, by their names at that point, and a
  table it creates and then renames by its later name too. -/
  touched : List Nat
  /-- It drops or renames a table. -/
  removes : Bool

/-- The declarations of the schema at `version`. -/
def declarationsAt (migrations : List Migration) (newest : Declarations)
    (version : Nat) : Declarations :=
  match migrations.find? fun m => m.declaration.isBreaking && decide (version < m.version) with
  | some m => m.startsFrom
  | none => newest

/-- The tables that sync before the migration, and those that sync after it,
under their names on both sides of its renames. -/
def synced (before after : Declarations) (m : Migration) : List Nat :=
  before.map Prod.fst ++ after.map Prod.fst ++
    (m.tables.filter fun names => (after.lookup names.2).isSome).map Prod.fst

/-- A table's file columns before the migration under their names after it. A
column the migration drops has none. -/
def carried (m : Migration) (table : Nat) (files : List (Nat × Bool)) : List (Nat × Bool) :=
  files.filterMap fun (column, once) =>
    (m.columns.find? fun c => c.1 == table && c.2.1 == column).map fun c => (c.2.2, once)

def sameFiles (a b : List (Nat × Bool)) : Bool :=
  a.all (b.contains ·) && b.all (a.contains ·)

/-- Whether the migration changes what the app declares of a table it keeps:
whether the table syncs, or the write permission or the file columns of one
that syncs before and after it, a new column declared as a file reference
among them. -/
def declarationChanged (before after : Declarations) (m : Migration) : Bool :=
  m.tables.any fun (old, new) =>
    match before.lookup old, after.lookup new with
    | some b, some a =>
        b.permission != a.permission || !sameFiles (carried m old b.files) a.files
    | b, a => b.isSome != a.isSome

/-- The kind coven finds: breaking or not. -/
def kind (migrations : List Migration) (newest : Declarations) (m : Migration) : Bool :=
  let before := declarationsAt migrations newest (m.version - 1)
  let after := declarationsAt migrations newest m.version
  m.removes || m.touched.any ((synced before after m).contains ·) ||
    declarationChanged before after m

/-- The step §18.6 reads of a migration: the same on every device. -/
def step (migrations : List Migration) (newest : Declarations) (m : Migration) : Chain.Step :=
  ⟨m.version, kind migrations newest m, false, m.declaration⟩

/-- What a device's database holds of earlier opens: the version it reached, and
the declarations of its last open. -/
structure Device where
  current : Nat
  recorded : Option Declarations

/-- A new install, a join, a restore, a creator's first open and a rebuild. -/
def newInstall : Device := ⟨0, none⟩

/-- The kinds a device finds as it runs the migrations past its version. -/
def found (migrations : List Migration) (newest : Declarations) (d : Device) :
    List (Nat × Bool) :=
  (migrations.filter fun m => decide (d.current < m.version)).map fun m =>
    (m.version, kind migrations newest m)

/-- Every device finds, for each migration it runs, the kind a new install finds:
neither its record nor the version it upgrades from decides one. -/
theorem kinds_of_a_new_install (migrations : List Migration) (newest : Declarations)
    (d : Device) (numbered : ∀ m ∈ migrations, 0 < m.version) :
    found migrations newest d =
      (found migrations newest newInstall).filter fun k => decide (d.current < k.1) := by
  have all : migrations.filter (fun m => decide (newInstall.current < m.version)) = migrations :=
    List.filter_eq_self.mpr fun m member => decide_eq_true (numbered m member)
  unfold found
  rw [all, List.filter_map]
  rfl

/-- Whether a device's record agrees with the app: each table it recorded that
syncs before its first pending migration is declared alike there, and each
other one does not sync after that migration, under the name the migration
gives it. `unstopped` decides about a table that syncs on neither side.

A table that the record leaves out has no earlier declaration to compare, such
as one that the app stopped declaring and declares again: `unstarted` decides
whether it may sync. -/
def admits (migrations : List Migration) (newest : Declarations) (d : Device) : Bool :=
  match d.recorded, migrations.find? fun m => decide (d.current < m.version) with
  | some recorded, some first =>
      recorded.all fun (table, was) =>
        match (declarationsAt migrations newest d.current).lookup table with
        | some is => was == is
        | none =>
            !((declarationsAt migrations newest first.version).lookup
              ((first.tables.lookup table).getD table)).isSome
  | _, _ => true

/-- A device that recorded a table that its first pending migration leaves out
of `startsFrom`, and that syncs after it, is refused. -/
theorem omitted_table_refused (migrations : List Migration) (newest : Declarations)
    (current table : Nat) (recorded : Declarations) (was is : Declared) (first : Migration)
    (next : migrations.find? (fun m => decide (current < m.version)) = some first)
    (held : (table, was) ∈ recorded)
    (omitted : (declarationsAt migrations newest current).lookup table = none)
    (after : (declarationsAt migrations newest first.version).lookup
      ((first.tables.lookup table).getD table) = some is) :
    admits migrations newest ⟨current, some recorded⟩ = false := by
  simp only [admits, next]
  apply List.all_eq_false.mpr
  exact ⟨(table, was), held, by simp [omitted, after]⟩

/-- A device whose record declares a table otherwise than the migrations do just
before its first pending one, as an app leaves it that changes a declaration with
no breaking migration for it, is refused. -/
theorem changed_declaration_refused (migrations : List Migration) (newest : Declarations)
    (current table : Nat) (recorded : Declarations) (was is : Declared) (first : Migration)
    (next : migrations.find? (fun m => decide (current < m.version)) = some first)
    (held : (table, was) ∈ recorded)
    (declared : (declarationsAt migrations newest current).lookup table = some is)
    (changed : was ≠ is) :
    admits migrations newest ⟨current, some recorded⟩ = false := by
  simp only [admits, next]
  apply List.all_eq_false.mpr
  exact ⟨(table, was), held, by simp [declared, changed]⟩

/-- A new column that is declared a file reference, of a table that syncs after
the migration, makes the migration breaking, whether or not the table synced
before it. -/
theorem new_file_column_breaking (migrations : List Migration) (newest : Declarations)
    (m : Migration) (old new column : Nat) (once : Bool) (a : Declared)
    (survives : (old, new) ∈ m.tables)
    (after : (declarationsAt migrations newest m.version).lookup new = some a)
    (file : (column, once) ∈ a.files)
    (added : ∀ c ∈ m.columns, c.1 = old → c.2.2 ≠ column) :
    kind migrations newest m = true := by
  have changed : declarationChanged (declarationsAt migrations newest (m.version - 1))
      (declarationsAt migrations newest m.version) m = true := by
    refine List.any_eq_true.mpr ⟨(old, new), survives, ?_⟩
    cases before : (declarationsAt migrations newest (m.version - 1)).lookup old with
    | some b =>
      have absent : (carried m old b.files).contains (column, once) = false := by
        rw [Bool.eq_false_iff]
        intro present
        obtain ⟨⟨source, flag⟩, _, carriedTo⟩ :=
          List.mem_filterMap.mp (List.contains_iff_mem.mp present)
        obtain ⟨c, at_, same⟩ := Option.map_eq_some_iff.mp carriedTo
        have named := List.find?_some at_
        simp only [Bool.and_eq_true, beq_iff_eq] at named
        exact added c (List.mem_of_find?_eq_some at_) named.1 (Prod.mk.inj same).1
      have differ : sameFiles (carried m old b.files) a.files = false := by
        rw [sameFiles, Bool.and_eq_false_iff]
        exact Or.inr (List.all_eq_false.mpr ⟨(column, once), file, by simp only [absent]; simp⟩)
      simp [before, after, differ]
    | none => simp [before, after]
  simp [kind, changed]

/-- A migration after which the app no longer declares a table that it keeps is
breaking. So an app that later stops declaring a table still has, for this
migration, the kind its earlier releases found. -/
theorem left_table_breaking (migrations : List Migration) (newest : Declarations)
    (m : Migration) (old new : Nat) (b : Declared)
    (survives : (old, new) ∈ m.tables)
    (before : (declarationsAt migrations newest (m.version - 1)).lookup old = some b)
    (after : (declarationsAt migrations newest m.version).lookup new = none) :
    kind migrations newest m = true := by
  have changed : declarationChanged (declarationsAt migrations newest (m.version - 1))
      (declarationsAt migrations newest m.version) m = true :=
    List.any_eq_true.mpr ⟨(old, new), survives, by simp [before, after]⟩
  simp [kind, changed]

/-- A migration at which a table that it keeps starts syncing is breaking: its
rows count as inserted. -/
theorem started_table_breaking (migrations : List Migration) (newest : Declarations)
    (m : Migration) (old new : Nat) (a : Declared)
    (survives : (old, new) ∈ m.tables)
    (before : (declarationsAt migrations newest (m.version - 1)).lookup old = none)
    (after : (declarationsAt migrations newest m.version).lookup new = some a) :
    kind migrations newest m = true := by
  have changed : declarationChanged (declarationsAt migrations newest (m.version - 1))
      (declarationsAt migrations newest m.version) m = true :=
    List.any_eq_true.mpr ⟨(old, new), survives, by simp [before, after]⟩
  simp [kind, changed]

/-- Whether one of the migrations `run`, newest first, is a breaking one at
which the table that the newest of them names `table` starts syncing. -/
def starts (migrations : List Migration) (newest : Declarations) :
    List Migration → Nat → Bool
  | [], _ => false
  | m :: earlier, table =>
    match m.tables.find? fun names => names.2 == table with
    | some (old, _) =>
        (m.declaration.isBreaking &&
          ((declarationsAt migrations newest (m.version - 1)).lookup old).isNone &&
          ((declarationsAt migrations newest m.version).lookup table).isSome) ||
        starts migrations newest earlier old
    | none => false

/-- The name that `table`, as the migrations `run`, newest first, leave it, had
before them, as Rust `migration_declarations::origin` follows it back through
each migration in turn. None when one of them creates it, also when an earlier
one dropped that name: such a table has no rows from before. -/
def origin : List Migration → Nat → Option Nat
  | [], table => some table
  | m :: earlier, table =>
    (m.tables.find? fun names => names.2 == table).bind fun names => origin earlier names.1

/-- The version of the newest of the migrations `run`, newest first, that is a
breaking one at which the table that the newest of them names `table` stops
syncing. A device that runs them records it (Rust `source_names::stopped`). -/
def stoppedAt (migrations : List Migration) (newest : Declarations) :
    List Migration → Nat → Option Nat
  | [], _ => none
  | m :: earlier, table =>
    match m.tables.find? fun names => names.2 == table with
    | some (old, _) =>
        if m.declaration.isBreaking &&
            ((declarationsAt migrations newest (m.version - 1)).lookup old).isSome &&
            ((declarationsAt migrations newest m.version).lookup table).isNone
        then some m.version
        else stoppedAt migrations newest earlier old
    | none => none

/-- The migrations past the device's version, newest first. -/
def pending (migrations : List Migration) (d : Device) : List Migration :=
  (migrations.filter fun m => decide (d.current < m.version)).reverse

/-- What a device recorded of the breaking migrations it ran: for each table
that one of them stopped, by its name now, the version of the newest one that
did. The entry stays once a later migration syncs the table again. It is the
table's and not the name's (`stoppedAt`, `a_stop_follows_its_table`). -/
abbrev Stopped := List (Nat × Nat)

/-- Whether a breaking migration that the device ran stopped `table`, by its
name before the run, and none that it ran since starts it, by what the app's
migrations declare now. The device may have run that start with a release that
left the table out. -/
def stillStopped (migrations : List Migration) (newest : Declarations) (d : Device)
    (stopped : Stopped) (table : Nat) : Bool :=
  (stopped.lookup table).any fun stop =>
    !starts migrations newest
      (migrations.filter fun m =>
        decide (stop < m.version) && decide (m.version ≤ d.current)).reverse table

/-- Whether coven refuses the open because `table`, as the run leaves it, would
start to sync with rows that have no merge record, or while the device's record
has it stopped. `rows` says which tables have rows before the run, and
`stopped` is the device's record, each by the tables' names then. A table that
the last open left out, that no breaking migration of the run starts syncing, is
refused when it has rows or is `stillStopped`. -/
def unstarted (migrations : List Migration) (newest : Declarations) (d : Device)
    (rows : Nat → Bool) (stopped : Stopped) (table : Nat) : Bool :=
  (newest.lookup table).isSome &&
    match origin (pending migrations d) table with
    | some old =>
        ((d.recorded.getD []).lookup old).isNone &&
          !starts migrations newest (pending migrations d) table &&
          (rows old || stillStopped migrations newest d stopped old)
    | none => false

/-- The name that `table` has after the migrations `run`, oldest first. None
when one of them drops it. -/
def survives : List Migration → Nat → Option Nat
  | [], table => some table
  | m :: later, table =>
    (m.tables.find? fun names => names.1 == table).bind fun names => survives later names.2

/-- Whether coven refuses the open because `old`, a table that the last open
declared, would stop syncing with no breaking migration that stops it: the run
keeps it, the app doesn't declare it, and no breaking migration of the run
stops it. -/
def unstopped (migrations : List Migration) (newest : Declarations) (d : Device)
    (old : Nat) : Bool :=
  ((d.recorded.getD []).lookup old).isSome &&
    match survives (migrations.filter fun m => decide (d.current < m.version)) old with
    | some new =>
        (newest.lookup new).isNone &&
          (stoppedAt migrations newest (pending migrations d) new).isNone
    | none => false

/-- A table that the last open declared, that still exists after the run and
that no breaking migration of the run stopped, is declared after an open that
passes. -/
theorem recorded_table_stays_declared (migrations : List Migration)
    (newest : Declarations) (d : Device) (old new : Nat) (was : Declared)
    (passes : unstopped migrations newest d old = false)
    (held : (d.recorded.getD []).lookup old = some was)
    (still : survives (migrations.filter fun m => decide (d.current < m.version)) old = some new)
    (kept : stoppedAt migrations newest (pending migrations d) new = none) :
    (newest.lookup new).isSome = true := by
  cases declared : newest.lookup new with
  | some _ => rfl
  | none => simp [unstopped, held, still, kept, declared] at passes

/-- After an open that passes, each row that a declared table had before the run
has a merge record: the last open declared the table, or the migration write of
a breaking migration that starts syncing it records each of its rows
(`restated_rows_recorded`). A row that the run itself wrote is in its migration
write. -/
theorem declared_table_rows_recorded (migrations : List Migration)
    (newest : Declarations) (d : Device) (rows : Nat → Bool) (stopped : Stopped)
    (table old : Nat)
    (passes : unstarted migrations newest d rows stopped table = false)
    (declared : (newest.lookup table).isSome = true)
    (named : origin (pending migrations d) table = some old)
    (had : rows old = true) :
    ((d.recorded.getD []).lookup old).isSome = true ∨
      starts migrations newest (pending migrations d) table = true := by
  cases held : (d.recorded.getD []).lookup old with
  | some _ => exact Or.inl rfl
  | none =>
    cases started : starts migrations newest (pending migrations d) table with
    | true => exact Or.inr rfl
    | false => simp [unstarted, declared, named, held, started, had] at passes

/-- A table that the last open declared, under the name it had before the run,
is not refused. -/
theorem declared_table_opens (migrations : List Migration) (newest : Declarations)
    (d : Device) (rows : Nat → Bool) (stopped : Stopped) (old table : Nat) (was : Declared)
    (named : origin (pending migrations d) table = some old)
    (held : (d.recorded.getD []).lookup old = some was) :
    unstarted migrations newest d rows stopped table = false := by
  simp [unstarted, named, held]

/-- A table that the run creates is not refused. -/
theorem created_table_opens (migrations : List Migration) (newest : Declarations)
    (d : Device) (rows : Nat → Bool) (stopped : Stopped) (table : Nat)
    (created : origin (pending migrations d) table = none) :
    unstarted migrations newest d rows stopped table = false := by
  simp [unstarted, created]

/-- With no migration pending, a table that the last open left out and that the
app declares is refused when it has rows, or when it is `stillStopped`. -/
theorem undeclared_table_refused (migrations : List Migration) (newest : Declarations)
    (d : Device) (rows : Nat → Bool) (stopped : Stopped) (table : Nat) (is : Declared)
    (declared : newest.lookup table = some is)
    (left : (d.recorded.getD []).lookup table = none)
    (done : (migrations.filter fun m => decide (d.current < m.version)) = [])
    (passed : rows table = true ∨ stillStopped migrations newest d stopped table = true) :
    unstarted migrations newest d rows stopped table = true := by
  have none : pending migrations d = [] := by simp [pending, done]
  rcases passed with had | stopped
  · simp [unstarted, declared, left, none, origin, starts, had]
  · simp [unstarted, declared, left, none, origin, starts, stopped]

/-- A table with no rows that is not `stillStopped` is declared again with no
pending migration that starts it: no row lacks a merge record, and the device
has left out no change of the table made since it last started. -/
theorem empty_table_opens (migrations : List Migration) (newest : Declarations)
    (d : Device) (rows : Nat → Bool) (stopped : Stopped) (table old : Nat)
    (named : origin (pending migrations d) table = some old)
    (empty : rows old = false)
    (never : stillStopped migrations newest d stopped old = false) :
    unstarted migrations newest d rows stopped table = false := by
  simp [unstarted, named, empty, never]

/-- What a device does with a change of a table. -/
inductive Received where
  /-- The app declares the table: the change merges. -/
  | merged
  /-- A breaking migration stopped the table after the change was made. -/
  | leftOut
  /-- The device stops at the change and leaves nothing out. -/
  | halts
  deriving DecidableEq, Repr

/-- What a device whose app declares `newest` does with a change that was made
at version `written` of the table that the device names `table`, in a part that
no cut-off or reset leaves out. -/
def receives (newest : Declarations) (stopped : Stopped) (written table : Nat) : Received :=
  if (stopped.lookup table).any (fun stop => decide (written < stop)) then .leftOut
  else if (newest.lookup table).isSome then .merged
  else .halts

/-- A device leaves out a change of a table exactly when a breaking migration
that it ran stopped the table after the change was made, whether or not the
table has started to sync again. -/
theorem left_out_only_after_a_stop (newest : Declarations) (stopped : Stopped)
    (written table : Nat) :
    receives newest stopped written table = .leftOut ↔
      ∃ stop, stopped.lookup table = some stop ∧ written < stop := by
  unfold receives
  cases stopped.lookup table with
  | none => cases (newest.lookup table).isSome <;> simp
  | some stop =>
    by_cases before : written < stop
    · simp [before]
    · cases (newest.lookup table).isSome <;> simp [before]

/-- A device that stopped at a change of a table merges it once its app declares
the table. -/
theorem declared_table_merges (newest : Declarations) (stopped : Stopped)
    (written table : Nat) (is : Declared) (declared : newest.lookup table = some is)
    (halted : receives [] stopped written table = .halts) :
    receives newest stopped written table = .merged := by
  unfold receives at halted ⊢
  split at halted
  · cases halted
  next not_before => simp [not_before, declared]

def notes : Nat := 0
def cache : Nat := 1
def draft : Nat := 2
def anyone : Declared := ⟨0, []⟩
def owner : Declared := ⟨1, []⟩

/-- Version 1 creates `notes`; version 2 is breaking and has no statement: the
app now declares `notes` owner-only. -/
def ownersOnly : List Migration :=
  [ ⟨1, .addition, [], [], [], [], false⟩,
    ⟨2, .breaking .drop, [(notes, anyone)], [(notes, notes)], [(notes, 0, 0)], [], false⟩ ]

/-- The alternative coven does not take: the tables a device recorded sync too,
and a difference between its record and the newest declarations makes its first
pending migration breaking. -/
def byRecord (newest : Declarations) (d : Device) (first : Bool) (m : Migration) : Bool :=
  let recorded := d.recorded.getD []
  m.removes || m.touched.any (((recorded ++ newest).map Prod.fst).contains ·) ||
    (first && recorded.any fun (table, was) => newest.lookup table != some was)

/-- Decided by the record, a device that ran version 1 finds version 2 breaking,
and a new install finds no change in it. -/
theorem recorded_classification_diverges :
    byRecord [(notes, owner)] ⟨1, some [(notes, anyone)]⟩ true ownersOnly[1] ≠
      byRecord [(notes, owner)] newInstall false ownersOnly[1] := by
  decide

/-- Decided by the migrations, both find it breaking, and the existing device's
record admits it. -/
theorem declaration_change_breaking_on_each_device :
    found ownersOnly [(notes, owner)] ⟨1, some [(notes, anyone)]⟩ = [(2, true)] ∧
      found ownersOnly [(notes, owner)] newInstall = [(1, false), (2, true)] ∧
      admits ownersOnly [(notes, owner)] ⟨1, some [(notes, anyone)]⟩ = true := by
  decide

/-- Version 2 renames a column of `notes`, version 3 adds a table and a column,
and version 4 is breaking with no statement: the app now declares `notes`
owner-only. -/
def twoBreaking : List Migration :=
  [ ⟨1, .addition, [], [], [], [], false⟩,
    ⟨2, .breaking .drop, [(notes, anyone)], [(notes, notes)], [(notes, 0, 1)], [notes], false⟩,
    ⟨3, .addition, [], [(notes, notes)], [(notes, 1, 1)], [], false⟩,
    ⟨4, .breaking .drop, [(notes, anyone), (cache, anyone)], [(notes, notes), (cache, cache)],
      [(notes, 1, 1)], [], false⟩ ]

/-- The change belongs to the migration that made it, also when one run upgrades
through several versions. -/
theorem change_belongs_to_its_migration :
    found twoBreaking [(notes, owner), (cache, anyone)] ⟨1, some [(notes, anyone)]⟩ =
      [(2, true), (3, false), (4, true)] := by
  decide

/-- Version 1 creates `notes` and `cache`, version 2 indexes `cache` and version 3
drops it. The newest declarations name `notes` alone, and version 2 is breaking
by the tables that synced before it. -/
def stopped : List Migration :=
  [ ⟨1, .addition, [], [], [], [], false⟩,
    ⟨2, .breaking .drop, [(notes, anyone), (cache, anyone)], [(notes, notes), (cache, cache)],
      [], [cache], false⟩,
    ⟨3, .breaking .drop, [(notes, anyone), (cache, anyone)], [(notes, notes)], [], [cache], true⟩ ]

theorem stopped_table_counts_before_it_stops :
    found stopped [(notes, anyone)] newInstall = [(1, false), (2, true), (3, true)] := by
  decide

/-- A migration that fills a table it creates, which the app declares synced
after it, is breaking. -/
theorem filled_new_table_breaking :
    found [⟨1, .breaking .drop, [], [], [], [notes], false⟩] [(notes, anyone)] newInstall =
      [(1, true)] := by
  decide

/-- Version 2 renames a column of `notes`, and the app declares `notes` alone. A
device that skipped the release which stopped `cache` recorded both. It opens
where the tables that version 2 starts from name `cache`, so version 2 stops
it, and is refused where they leave it out. -/
theorem skipped_release_runs_the_stop :
    let app (startsFrom : Declarations) : List Migration :=
      [ ⟨1, .addition, [], [], [], [], false⟩,
        ⟨2, .breaking .drop, startsFrom, [(notes, notes), (cache, cache)], [(notes, 0, 1)],
          [notes], false⟩ ]
    let device : Device := ⟨1, some [(notes, anyone), (cache, anyone)]⟩
    unstopped (app [(notes, anyone), (cache, anyone)]) [(notes, anyone)] device cache = false ∧
      unstopped (app [(notes, anyone)]) [(notes, anyone)] device cache = true := by
  decide

/-- An app that stops declaring `cache` with no migration, with an addition, and
with a breaking migration that says nothing of it: each open is refused. -/
theorem stop_needs_a_breaking_migration :
    let created : Migration := ⟨1, .addition, [], [], [], [], false⟩
    let device : Device := ⟨1, some [(notes, anyone), (cache, anyone)]⟩
    let names := [(notes, notes), (cache, cache)]
    let left := [(notes, anyone)]
    unstopped [created] left device cache = true ∧
      unstopped [created, ⟨2, .addition, [], names, [], [], false⟩] left device cache = true ∧
      unstopped [created, ⟨2, .breaking .drop, left, names, [], [notes], false⟩] left device
        cache = true := by
  decide

/-- Version 1 creates `notes` and version 2 creates `draft`. One device opened
the release that declares both. Another skipped it and opens a release with the
same migrations that declares `notes` alone. Each open passes, so two devices at
version 2 differ on `draft`, and the second stops at the first one's change. -/
theorem versions_can_differ :
    let migrations : List Migration :=
      [ ⟨1, .addition, [], [], [], [], false⟩,
        ⟨2, .addition, [], [(notes, notes)], [], [], false⟩ ]
    let device : Device := ⟨1, some [(notes, anyone)]⟩
    let both := [(notes, anyone), (draft, anyone)]
    let one := [(notes, anyone)]
    let empty : Nat → Bool := fun _ => false
    (∀ table ∈ [notes, draft],
      unstarted migrations both device empty [] table = false ∧
        unstopped migrations both device table = false ∧
        unstarted migrations one device empty [] table = false ∧
        unstopped migrations one device table = false) ∧
      (both.lookup draft).isSome = true ∧ (one.lookup draft).isSome = false ∧
      receives one [] 2 draft = .halts := by
  decide

/-- Version 1 creates `notes` and `cache`, and the app declares `notes` alone. An
update then declares `cache`, which has rows, too. With no migration pending,
with an addition pending, and with a breaking one whose list names `cache`, the
open is refused. -/
theorem local_table_needs_a_breaking_start :
    let created : Migration := ⟨1, .addition, [], [], [], [], false⟩
    let device : Device := ⟨1, some [(notes, anyone)]⟩
    let names := [(notes, notes), (cache, cache)]
    let declared := [(notes, anyone), (cache, anyone)]
    let rows : Nat → Bool := fun _ => true
    unstarted [created] declared device rows [] cache = true ∧
      unstarted [created, ⟨2, .addition, [], names, [], [], false⟩] declared device rows []
        cache = true ∧
      unstarted [created, ⟨2, .breaking .drop, declared, names, [], [notes], false⟩] declared
        device rows [] cache = true := by
  decide

/-- Version 2 stops `cache`: it renames a column of `notes`, and the release that
ships it declares `notes` alone. The next release declares `cache` again with no
migration. Its migrations name no stop, and the record that the device made as
it ran version 2 refuses the open, also with no row in `cache`. -/
theorem later_release_hides_a_stop :
    let migrations : List Migration :=
      [ ⟨1, .addition, [], [], [], [], false⟩,
        ⟨2, .breaking .drop, [(notes, anyone), (cache, anyone)], [(notes, notes), (cache, cache)],
          [(notes, 0, 1)], [notes], false⟩ ]
    let before := [(notes, anyone)]
    let after := [(notes, anyone), (cache, anyone)]
    stoppedAt migrations before migrations.reverse cache = some 2 ∧
      stoppedAt migrations after migrations.reverse cache = none ∧
      unstarted migrations after ⟨2, some before⟩ (fun _ => false) [(cache, 2)] cache = true := by
  decide

/-- Version 2 stops `cache` and version 3 starts it again. A device that ran
both with a release that left `cache` out recorded the stop alone. A release
that declares `cache` opens on it with no migration while `cache` has no rows,
and is refused where version 3 doesn't start it. -/
theorem restarted_table_opens :
    let app (atThree : Declarations) : List Migration :=
      [ ⟨1, .addition, [], [], [], [], false⟩,
        ⟨2, .breaking .drop, [(notes, anyone), (cache, anyone)], [(notes, notes), (cache, cache)],
          [(notes, 0, 1)], [notes], false⟩,
        ⟨3, .breaking .drop, atThree, [(notes, notes), (cache, cache)], [(notes, 1, 2)],
          [notes], false⟩ ]
    let declared := [(notes, anyone), (cache, anyone)]
    let device : Device := ⟨3, some [(notes, anyone)]⟩
    unstarted (app [(notes, anyone)]) declared device (fun _ => false) [(cache, 2)] cache =
        false ∧
      unstarted (app declared) declared device (fun _ => false) [(cache, 2)] cache = true := by
  decide

/-- Version 2 stops `cache`. Where version 3 renames it to `draft`, the stop is
`draft`'s. Where version 3 drops it and version 4 creates a `cache` again, the
new `cache` has no stop. -/
theorem a_stop_follows_its_table :
    let created : Migration := ⟨1, .addition, [], [], [], [], false⟩
    let stop : Migration :=
      ⟨2, .breaking .drop, [(notes, anyone), (cache, anyone)], [(notes, notes), (cache, cache)],
        [(notes, 0, 1)], [notes], false⟩
    let declared := [(notes, anyone)]
    let renamed : List Migration :=
      [created, stop, ⟨3, .addition, [], [(notes, notes), (cache, draft)], [], [], false⟩]
    let again : List Migration :=
      [created, stop, ⟨3, .breaking .drop, declared, [(notes, notes)], [], [cache], true⟩,
        ⟨4, .addition, [], [(notes, notes)], [], [], false⟩]
    stoppedAt renamed declared renamed.reverse draft = some 2 ∧
      stoppedAt again declared again.reverse cache = none := by
  decide

/-- A breaking migration whose list leaves `cache` out starts syncing it, also as
the second of two that one run takes, the first of which stops it. -/
theorem breaking_start_opens :
    let created : Migration := ⟨1, .addition, [], [], [], [], false⟩
    let device : Device := ⟨1, some [(notes, anyone)]⟩
    let names := [(notes, notes), (cache, cache)]
    let declared := [(notes, anyone), (cache, anyone)]
    let rows : Nat → Bool := fun _ => true
    unstarted [created, ⟨2, .breaking .drop, [(notes, anyone)], names, [], [], false⟩] declared
        device rows [] cache = false ∧
      unstarted
        [created, ⟨2, .breaking .drop, declared, names, [], [], false⟩,
          ⟨3, .breaking .drop, [(notes, anyone)], names, [], [], false⟩]
        declared device rows [] cache = false := by
  decide

/-- After `DROP TABLE cache; ALTER TABLE draft RENAME TO cache`, with `draft`
declared before, the new `cache` is the old `draft`, which the last open
declared: it opens. -/
theorem renamed_table_follows_its_old_name :
    unstarted [⟨2, .breaking .drop, [(draft, anyone)], [(draft, cache)], [], [cache], true⟩]
      [(cache, anyone)] ⟨1, some [(draft, anyone)]⟩ (fun _ => true) [] cache = false := by
  decide

/-- Version 2 drops `cache`, which the app doesn't declare, and version 3
creates it again, declared: the open passes. -/
theorem recreated_table_opens :
    unstarted
      [ ⟨2, .breaking .drop, [(notes, anyone)], [(notes, notes)], [], [cache], true⟩,
        ⟨3, .addition, [], [(notes, notes)], [], [], false⟩ ]
      [(notes, anyone), (cache, anyone)] ⟨1, some [(notes, anyone)]⟩ (fun _ => true) [] cache =
        false := by
  decide

end CovenQueue.Kinds
