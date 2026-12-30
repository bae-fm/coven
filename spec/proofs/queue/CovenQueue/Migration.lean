import CovenMerge.Model
import CovenQueue.Model

namespace CovenQueue

structure FrozenCell where
  column : String
  scalar : Nat
  setter : WriteId
  deriving DecidableEq, Repr

/-- No live reference is retained in old-shape values (D7, §18.7). -/
structure FrozenRow where
  generation : Nat
  migration : WriteId
  version : Nat
  cells : List FrozenCell
  deriving DecidableEq, Repr

def freezeRow (generation : Nat) (migration : WriteId) (version : Nat)
    (values : List FrozenCell) : FrozenRow := ⟨generation, migration, version, values⟩

theorem frozen_values_keep_setters (g : Nat) (m : WriteId) (v : Nat) (cells : List FrozenCell) :
    (freezeRow g m v cells).cells = cells := rfl

/-- The hidden-row part of a breaking migration authors ordinary deletes.
Its row identities include table, key and audience, as in the merge model. -/
def migrationWrites {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration : W) (hidden : Row → Bool) : CovenMerge.Writes W Row Col :=
  { M with chg := fun w row => if w = migration then
      if hidden row then some ⟨.del, s.gen row, fun _ => false⟩ else none
    else M.chg w row }

/-- Deletion and the whole frozen row are one result of the atomic migration.
All pre-migration values are captured, including values read by the migration. -/
def migrateHiddenRows {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration : W) (migrationId : WriteId) (version : Nat)
    (hidden : Row → Bool) (values : Row → List FrozenCell) :
    CovenMerge.St W Row Col × (Row → Option FrozenRow) :=
  (CovenMerge.step (migrationWrites M s migration hidden) s migration,
    fun row => if hidden row then
      some (freezeRow (s.gen row) migrationId version (values row)) else none)

theorem hidden_row_retired_and_frozen {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration : W) (migrationId : WriteId) (version : Nat)
    (hidden : Row → Bool) (values : Row → List FrozenCell)
    (row : Row) (column : Col) (n : Nat)
    (h : hidden row = true) (live : s.gen row = 2 * n + 1)
    (future : s.genWrite row (2 * n + 2) = none) :
    let result := migrateHiddenRows M s migration migrationId version hidden values
    result.1.gen row = 2 * n + 2 ∧ result.1.cell row column = none ∧
      result.1.genWrite row (2 * n + 2) = some migration ∧
      result.2 row = some ⟨2 * n + 1, migrationId, version, values row⟩ := by
  simp [migrateHiddenRows, migrationWrites, h, freezeRow,
    CovenMerge.step, CovenMerge.genStep, CovenMerge.cellStep,
    CovenMerge.genWriteStep, CovenMerge.minBy, live, future, Nat.add_assoc]

/-- The queue's converted edit keeps its old generation. This theorem uses
the existing merge's actual `step`, not a second implementation of merge.
The deletion keeps its generation record and the late value loses to it. -/
theorem retired_edit_loses {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration edit : W) (row : Row) (column : Col) (g : Nat)
    (hg : s.gen row = g)
    (future : s.genWrite row (g + 1) = none)
    (deleted : M.chg migration row = some ⟨.del, g, fun _ => false⟩)
    (changed : M.chg edit row = some ⟨.upd, g, fun _ => true⟩) :
    let retired := CovenMerge.step M s migration
    let after := CovenMerge.step M retired edit
    retired.gen row = g + 1 ∧ after.gen row = g + 1 ∧
      after.cell row column = none ∧ after.lost row column edit = some (g, migration) := by
  simp [CovenMerge.step, CovenMerge.genStep, CovenMerge.genWriteStep,
    CovenMerge.cellStep, CovenMerge.lostStep, CovenMerge.minBy, CovenMerge.Change.inc,
    hg, future, deleted, changed]

theorem migrated_hidden_row_rejects_late_edit {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration edit : W) (migrationId : WriteId) (version : Nat)
    (hidden : Row → Bool) (values : Row → List FrozenCell)
    (row : Row) (column : Col) (g : Nat)
    (h : hidden row = true) (distinct : edit ≠ migration)
    (hg : s.gen row = g) (future : s.genWrite row (g + 1) = none)
    (changed : M.chg edit row = some ⟨.upd, g, fun _ => true⟩) :
    let retired := (migrateHiddenRows M s migration migrationId version hidden values).1
    let after := CovenMerge.step (migrationWrites M s migration hidden) retired edit
    retired.gen row = g + 1 ∧ after.gen row = g + 1 ∧
      after.cell row column = none ∧ after.lost row column edit = some (g, migration) := by
  exact retired_edit_loses (migrationWrites M s migration hidden) s migration edit row column g
    hg future (by simp [migrationWrites, h, hg])
    (by simp [migrationWrites, distinct, changed])

/-- The row may be re-added later; an edit at the retired generation still
cannot change the new incarnation, however large its timestamp (§8.3). -/
theorem retired_edit_cannot_touch_readded {W Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Unit Col) (old : Option W) (edit : W) (column : Col)
    (g current : Nat) (h : g < current) :
    CovenMerge.cellStep M current old column edit (some ⟨.upd, g, fun _ => true⟩) = old := by
  simp [CovenMerge.cellStep, CovenMerge.Change.inc, Nat.ne_of_lt h]

/-- The migration write's changes to a table that the last open didn't declare
(§18.4). The app may have changed any of its rows with no record, and a cell's
record has no value to compare with. So the write states each row that the app's
table `has`, with each of its synced columns: an insert where no present
generation is recorded, and an update at the recorded generation where one is.
It states a delete for each recorded present row that the table lacks. A row is
one table, key and audience, so a row that the app moved to another audience is
a delete and an insert. -/
def restatedWrites {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration : W) (has : Row → Bool) : CovenMerge.Writes W Row Col :=
  { M with chg := fun w row => if w = migration then
      if has row then
        some ⟨if s.gen row % 2 = 0 then .ins else .upd, s.gen row, fun _ => true⟩
      else if s.gen row % 2 = 1 then some ⟨.del, s.gen row, fun _ => false⟩ else none
    else M.chg w row }

/-- After the migration write, a row is recorded as present exactly when the
app's table has it, and the migration write sets each of its cells, so each
device that loads the raise shows the app's values. The write is newer than
every record. -/
theorem restated_rows_recorded {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration : W) (has : Row → Bool) (row : Row) (column : Col)
    (newer : ∀ a, s.cell row column = some a → M.ts a < M.ts migration) :
    let after := CovenMerge.step (restatedWrites M s migration has) s migration
    (after.gen row % 2 = 1 ↔ has row = true) ∧
      (has row = true → after.cell row column = some migration) := by
  cases present : has row <;> by_cases even : s.gen row % 2 = 0
  · have : ¬ s.gen row % 2 = 1 := by omega
    simp [CovenMerge.step, CovenMerge.genStep, restatedWrites, present, this]
  · have odd : s.gen row % 2 = 1 := by omega
    have next : (s.gen row + 1) % 2 = 0 := by omega
    simp [CovenMerge.step, CovenMerge.genStep, restatedWrites, present, odd, next]
  · have next : (s.gen row + 1) % 2 = 1 := by omega
    simp [CovenMerge.step, CovenMerge.genStep, CovenMerge.cellStep, restatedWrites, present,
      even, next]
  · have odd : s.gen row % 2 = 1 := by omega
    cases set : s.cell row column with
    | none =>
      simp [CovenMerge.step, CovenMerge.genStep, CovenMerge.cellStep, CovenMerge.Change.inc,
        CovenMerge.maxBy, restatedWrites, present, odd, set]
    | some a =>
      have older : M.ts a < M.ts migration := newer a set
      simp [CovenMerge.step, CovenMerge.genStep, CovenMerge.cellStep, CovenMerge.Change.inc,
        CovenMerge.maxBy, restatedWrites, present, odd, set, older]

/-- The rows the migration write states of a table that the last open didn't
declare: the ones the app's table `has`, but for those of a circle the applied
sequence has `deleted`, which coven takes out of the table first (§15.9,
§18.4). -/
def kept {Row : Type} (has deleted : Row → Bool) : Row → Bool :=
  fun row => has row && !deleted row

/-- That write leaves no record of a row of a deleted circle present, and gives
such a row no value: its change of one is a delete, or it has none. -/
theorem deleted_circle_rows_end {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration : W) (has deleted : Row → Bool) (row : Row) (gone : deleted row = true) :
    let writes := restatedWrites M s migration (kept has deleted)
    (CovenMerge.step writes s migration).gen row % 2 = 0 ∧
      ∀ change, writes.chg migration row = some change → change.kind = .del := by
  have absent : kept has deleted row = false := by simp [kept, gone]
  by_cases even : s.gen row % 2 = 0
  · have : ¬ s.gen row % 2 = 1 := by omega
    simp [CovenMerge.step, CovenMerge.genStep, restatedWrites, absent, this, even]
  · have odd : s.gen row % 2 = 1 := by omega
    have next : (s.gen row + 1) % 2 = 0 := by omega
    refine ⟨by simp [CovenMerge.step, CovenMerge.genStep, restatedWrites, absent, odd, next], ?_⟩
    intro change stated
    simp [restatedWrites, absent, odd] at stated
    rw [← stated]

/-- The rows a synced table has after a load: the snapshot's, and each row it
`had` that no merge record names, since a load deletes only rows that have one
(§16.5, §18.4). -/
def loadedRows {Row : Type} (snapshot had recorded : Row → Bool) : Row → Bool :=
  fun row => snapshot row || (had row && !recorded row)

/-- A load keeps a row that no record names, whatever its snapshot has. -/
theorem load_keeps_unnamed_row {Row : Type} (snapshot had recorded : Row → Bool) (row : Row)
    (present : had row = true) (unnamed : recorded row = false) :
    loadedRows snapshot had recorded row = true := by
  simp [loadedRows, present, unnamed]

/-- Where a record names each row the table had, or it had none, as after a run
that makes no migration write and takes its synced rows out, a load shows the
snapshot's rows. -/
theorem load_shows_snapshot {Row : Type} (snapshot had recorded : Row → Bool)
    (named : ∀ row, had row = true → recorded row = true) :
    loadedRows snapshot had recorded = snapshot := by
  funext row
  cases present : had row
  · simp [loadedRows, present]
  · simp [loadedRows, present, named row present]

/-- The differences between the app's table before and after a migration don't
give that: a row that the write leaves unstated keeps its records as they were,
so one that the app inserted while the table was undeclared has none, and one
that it changed keeps the setter of another value. -/
theorem unstated_row_keeps_record {W Row Col : Type} [DecidableEq W]
    (M : CovenMerge.Writes W Row Col) (s : CovenMerge.St W Row Col)
    (migration : W) (row : Row) (column : Col) (unstated : M.chg migration row = none) :
    let after := CovenMerge.step M s migration
    after.gen row = s.gen row ∧ after.cell row column = s.cell row column := by
  simp [CovenMerge.step, CovenMerge.genStep, CovenMerge.cellStep, unstated]

end CovenQueue
