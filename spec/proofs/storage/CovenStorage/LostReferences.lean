import CovenStorage.UnreferencedFiles

namespace CovenStorage.LostReferences

open CovenStorage.Files CovenStorage.UnreferencedFiles

/-! §17.2, §18.7: the files a frozen lost value names. Its cells keep the
table and column names they were frozen under, and their values.

Proved here: naming files by the declared file columns loses a file once a
column is renamed or dropped; a lost value of one audience names no file whose
record is in another; a frozen lost value that a transaction keeps, whatever
the transaction does to the rows' references, keeps its file referenced, and
settling keeps the file's record; and once no row and no lost value names a
file, the transaction lists it and settling deletes its record. -/

/-- One cell of a frozen lost value: the names it was frozen under, and the
file whose id its value is, when the value is a file id in canonical form. -/
structure Cell where
  table : String
  column : String
  file : Option Nat

/-- A frozen lost value: its audience and its cells. -/
structure Frozen where
  audience : Nat
  cells : List Cell

/-- The file ids among a frozen lost value's values. -/
def ids (lost : Frozen) : List Nat := lost.cells.filterMap (·.file)

/-- The files a frozen lost value names: each whose id is among its values and
whose record is in its audience, which `audience` gives for each file. -/
def named (audience : Nat → Nat) (lost : Frozen) : List Nat :=
  (ids lost).filter fun file => audience file == lost.audience

/-- Naming by declarations: a cell names its file while `declared`, the file
columns as tables and columns, has the names it was frozen under. -/
def namedByColumn (declared : List (String × String)) (lost : Frozen) : List Nat :=
  ids { lost with cells := lost.cells.filter fun cell => declared.contains (cell.table, cell.column) }

/-- File 1, which a lost value of `pictures.file` names, in the audience of
the file's record. -/
def lostPhoto : Frozen := ⟨0, [⟨"pictures", "file", some 1⟩]⟩

theorem rename_loses_a_file_named_by_column :
    namedByColumn [("pictures", "file")] lostPhoto = [1] ∧
      namedByColumn [("pictures", "image")] lostPhoto = [] ∧
      named (fun _ => 0) lostPhoto = [1] := by
  decide

theorem drop_loses_a_file_named_by_column :
    namedByColumn [] lostPhoto = [] ∧ named (fun _ => 0) lostPhoto = [1] := by
  decide

/-- §17.2: a lost value of one audience names no file whose record is in
another. -/
theorem other_audience_unnamed (audience : Nat → Nat) (value : Frozen) (file : Nat)
    (h : audience file ≠ value.audience) : file ∉ named audience value := by
  simp [named, h]

/-- §17.2: a device's references: those of its rows, as (row, file), and each
frozen lost value's, under the lost value's number. The list of unnamed
records asks only which files have one. -/
def references (audience : Nat → Nat) (rows : List (Nat × Nat)) (lost : List (Nat × Frozen)) :
    List (Nat × Nat) :=
  rows ++ lost.flatMap fun value => (named audience value.2).map (value.1, ·)

/-- A file has a reference exactly when a row or a frozen lost value names
it. -/
theorem referenced_iff (s : State) (audience : Nat → Nat) (rows : List (Nat × Nat))
    (lost : List (Nat × Frozen)) (file : Nat) :
    ({ s with refs := references audience rows lost } : State).referenced file = true ↔
      (∃ row, (row, file) ∈ rows) ∨ ∃ value ∈ lost, file ∈ named audience value.2 := by
  simp only [State.referenced, references, List.any_eq_true, List.mem_append, List.mem_flatMap,
    List.mem_map, beq_iff_eq]
  constructor
  · rintro ⟨pair, hrow | ⟨value, hvalue, id, hid, rfl⟩, hfile⟩
    · exact Or.inl ⟨pair.1, hfile ▸ hrow⟩
    · exact Or.inr ⟨value, hvalue, hfile ▸ hid⟩
  · rintro (⟨row, hrow⟩ | ⟨value, hvalue, hfile⟩)
    · exact ⟨(row, file), Or.inl hrow, rfl⟩
    · exact ⟨(value.1, file), Or.inr ⟨value, hvalue, file, hfile, rfl⟩, rfl⟩

theorem settle_keeps_referenced (s : State) (accepted : List Nat) (id : Nat)
    (hknown : s.known id = true) (href : s.referenced id = true) :
    (settle s accepted).known id = true := by
  obtain ⟨rec, hrec, hid⟩ := List.any_eq_true.mp hknown
  refine List.any_eq_true.mpr ⟨rec, ?_, hid⟩
  unfold settle
  split
  · exact hrec
  · refine (drop_all_records _ s rec).mpr ⟨hrec, fun h => ?_⟩
    have hnone := ((mem_unreferenced s accepted rec.id).mp h).2.2
    rw [beq_iff_eq.mp hid, href] at hnone
    exact Bool.noConfusion hnone

/-- §17.2: whatever a transaction does to the rows' references, a frozen lost
value it keeps leaves its file off the list, and settling keeps the file's
record. -/
theorem kept_lost_value_keeps_its_record (d : Device) (after : State) (audience : Nat → Nat)
    (rows : List (Nat × Nat)) (lost : List (Nat × Frozen)) (value : Nat × Frozen)
    (hvalue : value ∈ lost) (file : Nat) (hfile : file ∈ named audience value.2)
    (hknown : after.known file = true) (accepted : List Nat) :
    file ∉ (transaction d { after with refs := references audience rows lost }).list ∧
      (settleListed (transaction d { after with refs := references audience rows lost })
        accepted).known file = true := by
  have href :
      ({ after with refs := references audience rows lost } : State).referenced file = true :=
    (referenced_iff after audience rows lost file).mpr (Or.inr ⟨value, hvalue, hfile⟩)
  refine ⟨fun hlisted => ?_, settle_keeps_referenced _ _ file hknown href⟩
  simp only [transaction, commit, List.mem_filter, href, Bool.not_true, Bool.and_false,
    Bool.false_eq_true, and_false] at hlisted

/-- §17.2: once no row and no frozen lost value names a file whose record the
device has, the transaction lists it, and settling deletes its record. -/
theorem unnamed_file_is_listed_and_deleted (d : Device) (h : Listed d) (after : State)
    (audience : Nat → Nat) (rows : List (Nat × Nat)) (lost : List (Nat × Frozen)) (file : Nat)
    (hrows : ∀ row, (row, file) ∉ rows) (hlost : ∀ value ∈ lost, file ∉ named audience value.2)
    (hknown : after.known file = true) (accepted : List Nat) (haccepted : file ∈ accepted) :
    file ∈ (transaction d { after with refs := references audience rows lost }).list ∧
      (settleListed (transaction d { after with refs := references audience rows lost })
        accepted).known file = false := by
  have hnone :
      ({ after with refs := references audience rows lost } : State).referenced file = false := by
    rw [← Bool.not_eq_true, referenced_iff]
    rintro (⟨row, hrow⟩ | ⟨value, hvalue, hfile⟩)
    · exact hrows row hrow
    · exact hlost value hvalue hfile
  have hlisted := listed_transaction d { after with refs := references audience rows lost } h
  refine ⟨(hlisted file).mpr ⟨hknown, hnone⟩, ?_⟩
  have hsettled := settling_leaves_none_unnamed _ hlisted accepted file haccepted
  rw [← Bool.not_eq_true]
  refine fun hstill => hsettled ⟨hstill, ?_⟩
  simpa only [settleListed, transaction, commit, State.referenced, settle_refs] using hnone

end CovenStorage.LostReferences
