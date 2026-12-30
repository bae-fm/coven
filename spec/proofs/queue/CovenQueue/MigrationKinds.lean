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
devices disagree (`recorded_classification_diverges`). -/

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
gives it. A table that syncs on neither side has stopped syncing.

The model leaves out a table that the app stopped declaring and declares again.
The database still has its columns, and coven compares it as a table that
anyone writes and that has no file column. -/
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

def notes : Nat := 0
def cache : Nat := 1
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

/-- Version 2 renames a column of `notes`. The app declares `notes` alone, and
a device that skipped the release which stopped declaring `cache` recorded
both: it opens. -/
theorem skipped_release_admitted :
    admits
      [ ⟨1, .addition, [], [], [], [], false⟩,
        ⟨2, .breaking .drop, [(notes, anyone)], [(notes, notes), (cache, cache)], [(notes, 0, 1)],
          [notes], false⟩ ]
      [(notes, anyone)] ⟨1, some [(notes, anyone), (cache, anyone)]⟩ = true := by
  decide

end CovenQueue.Kinds
