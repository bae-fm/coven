import CovenSequence.SnapshotFiles

/-!
# Which rows a file has

An approved storage design that coven doesn't implement yet.

A device writes a file from its own tables, and it has to know which rows
changed in the file's slots. It keeps a mark for a row: the last slot that could
have changed the row's record. A file of the slots after `after` lists the rows
with a mark above `after`.

A mark is needed for the slots past `base` alone, where the newest whole file
that the device's snapshot has ends. No later file starts below it, except a
whole one, which lists each row and reads no mark. So a row that nobody edits has
no mark.

`Marked` is what has to hold. Applying a slot, dropping the marks at a whole
file's end, and loading a snapshot's files keep it, and a file written from the
marks is `Honest` (`from_marks_honest`), which is what a load needs of it
(`SnapshotFiles.load_is_state`). A mark too many is allowed: a refused edit's row
is marked, and a loaded row's mark is the end of the file that gave it.

A `Key` is a table's name with a row's key, as a record spells them. A row of a
renamed table can have records under two of them: its merge row under the new
name, and what a write from before the raise left under the old one. A slot marks
each name of a row change's row (`names_marked`). A dismissal's row has one name,
the lost value's own.
-/

namespace CovenSequence.ChangedRows

open SnapshotFiles

variable {Key Rec : Type}

/-- What a device has: each row's record, and the marks. -/
structure Device (Key Rec : Type) where
  /-- The slot it has applied through. -/
  through : Nat
  recs : Key → Rec
  /-- The end of the newest whole file, below which no mark is kept. -/
  base : Nat
  marks : Key → Option Nat

structure Marked (Same : Rec → Rec → Prop) (state : Nat → Key → Rec) (d : Device Key Rec) :
    Prop where
  has : ∀ k, Same (d.recs k) (state d.through k)
  /-- A slot past `base` that the row's mark is not past left the record as it
  was. -/
  quiet : ∀ k s, d.base ≤ s → s < d.through → (∀ m, d.marks k = some m → m ≤ s) →
    Same (state s k) (state (s + 1) k)

/-- The file of the slots after `after`, written from the marks. -/
def fromMarks (d : Device Key Rec) (after : Nat) : File Key Rec where
  after := after
  through := d.through
  recs k := match d.marks k with
    | some m => if after < m then some (d.recs k) else none
    | none => none

/-- A whole file lists each row. -/
def whole (d : Device Key Rec) : File Key Rec := ⟨0, d.through, fun k => some (d.recs k)⟩

variable {Same : Rec → Rec → Prop} {state : Nat → Key → Rec} {d : Device Key Rec}

/-- **A file written from the marks has each change of its slots.** -/
theorem from_marks_honest (marked : Marked Same state d) {after : Nat} (le : d.base ≤ after) :
    Honest Same state (fromMarks d after) := by
  refine ⟨fun k x h => ?_, fun k h s ge lt => ?_⟩
  · have : x = d.recs k := by
      simp only [fromMarks] at h
      split at h
      · split at h <;> simp_all
      · cases h
    exact this ▸ marked.has k
  · refine marked.quiet k s (Nat.le_trans le ge) lt fun m is => ?_
    simp only [fromMarks, is] at h ge
    split at h
    · cases h
    · omega

theorem whole_honest (marked : Marked Same state d) : Honest Same state (whole d) :=
  ⟨fun k x h => by simp only [whole, Option.some.injEq] at h; exact h ▸ marked.has k,
    fun k h => by simp [whole] at h⟩

/-- Applies the next slot, and marks each row it names. -/
def apply (d : Device Key Rec) (named : Key → Bool) (recs : Key → Rec) : Device Key Rec where
  through := d.through + 1
  recs := recs
  base := d.base
  marks k := if named k then some (d.through + 1) else d.marks k

/-- A slot changes the shared record of no row but those it names. -/
theorem apply_marked (marked : Marked Same state d) {named : Key → Bool} {recs : Key → Rec}
    (has : ∀ k, Same (recs k) (state (d.through + 1) k))
    (unnamed : ∀ k, named k = false → Same (state d.through k) (state (d.through + 1) k)) :
    Marked Same state (apply d named recs) := by
  refine ⟨has, fun k s ge lt below => ?_⟩
  simp only [apply] at ge lt below
  cases is : named k with
  | true =>
    have := below (d.through + 1) (by simp [is])
    omega
  | false =>
    by_cases last : s = d.through
    · exact last ▸ unnamed k is
    · exact marked.quiet k s ge (by omega) fun m h => below m (by simp [is, h])

/-- **Marking each name of a changed row is enough.** `rows` are the rows that the
slot's writes name, and `names` gives each name that a row's table has had. -/
theorem names_marked {Row : Type} [BEq Key] [LawfulBEq Key] (marked : Marked Same state d)
    {rows : List Row} {names : Row → List Key} {recs : Key → Rec}
    (has : ∀ k, Same (recs k) (state (d.through + 1) k))
    (others : ∀ k, (∀ r ∈ rows, k ∉ names r) →
      Same (state d.through k) (state (d.through + 1) k)) :
    Marked Same state (apply d (fun k => rows.any fun r => (names r).contains k) recs) := by
  refine apply_marked marked has fun k no => others k fun r m has => ?_
  simp only [List.any_eq_false, List.contains_iff_mem] at no
  exact no r m has

/-- Forgets the marks at or below the end of a newer whole file. -/
def drop (d : Device Key Rec) (base : Nat) : Device Key Rec :=
  { d with base, marks := fun k => (d.marks k).filter fun m => decide (base < m) }

theorem drop_marked (marked : Marked Same state d) {base : Nat} (le : d.base ≤ base) :
    Marked Same state (drop d base) := by
  refine ⟨marked.has, fun k s ge lt below => ?_⟩
  simp only [drop] at ge lt below
  refine marked.quiet k s (Nat.le_trans le ge) lt fun m is => ?_
  by_cases kept : base < m
  · exact below m (by simp [is, kept, Option.filter])
  · omega

/-- What a load of `fs` leaves: each row's record and mark from the file that
reaches furthest among those that list it, and no mark where that file is whole. -/
structure Loaded (fs : List (File Key Rec)) (n : Nat) (d : Device Key Rec) : Prop where
  through : d.through = n
  /-- `base` is at or past the end of each whole file. -/
  base : ∀ f ∈ fs, f.after = 0 → f.through ≤ d.base
  listed : ∀ k f x, Furthest fs k f x → d.recs k = x ∧ (f.after ≠ 0 → d.marks k = some f.through)

/-- A list of files has one that reaches furthest among those that list `k`. -/
theorem exists_furthest (k : Key) : ∀ fs : List (File Key Rec),
    (∀ f ∈ fs, f.recs k = none) ∨ ∃ f x, Furthest fs k f x := by
  intro fs
  induction fs with
  | nil => exact .inl (by simp)
  | cons g rest ih =>
    cases own : g.recs k with
    | none =>
      rcases ih with none' | ⟨f, x, mem, rec, top⟩
      · refine .inl fun f m => ?_
        rcases List.mem_cons.mp m with rfl | m
        · exact own
        · exact none' f m
      · refine .inr ⟨f, x, List.mem_cons_of_mem _ mem, rec, fun h m has => ?_⟩
        rcases List.mem_cons.mp m with rfl | m
        · exact absurd own has
        · exact top h m has
    | some y =>
      rcases ih with none' | ⟨f, x, mem, rec, top⟩
      · refine .inr ⟨g, y, List.mem_cons_self, own, fun h m has => ?_⟩
        rcases List.mem_cons.mp m with rfl | m
        · exact Nat.le_refl _
        · exact absurd (none' h m) has
      · by_cases le : g.through ≤ f.through
        · refine .inr ⟨f, x, List.mem_cons_of_mem _ mem, rec, fun h m has => ?_⟩
          rcases List.mem_cons.mp m with rfl | m
          · exact le
          · exact top h m has
        · refine .inr ⟨g, y, List.mem_cons_self, own, fun h m has => ?_⟩
          rcases List.mem_cons.mp m with rfl | m
          · exact Nat.le_refl _
          · have := top h m has; omega

/-- **A device that loaded can write the next file.** Its marks say as much as
those of a device that read each slot, for the slots past `base`. -/
theorem load_marked (refl : ∀ x, Same x x) (trans : ∀ {x y z}, Same x y → Same y z → Same x z)
    {fs : List (File Key Rec)} (honest : ∀ f ∈ fs, Honest Same state f) {n : Nat}
    (covers : Covers fs n) (each : ∀ k, ∃ f ∈ fs, f.recs k ≠ none) (loaded : Loaded fs n d) :
    Marked Same state d := by
  refine ⟨fun k => ?_, fun k s ge lt below => ?_⟩
  · rcases exists_furthest k fs with none' | ⟨f, x, pick⟩
    · obtain ⟨f, m, has⟩ := each k
      exact absurd (none' f m) has
    · rw [(loaded.listed k f x pick).1, loaded.through]
      exact load_is_state refl trans honest covers pick
  · rw [loaded.through] at lt
    obtain ⟨g, mem, ga, gb⟩ := covers.2 s lt
    refine (honest g mem).leaves k ?_ s ga gb
    cases has : g.recs k with
    | none => rfl
    | some y =>
      exfalso
      rcases exists_furthest k fs with none' | ⟨f, x, pick⟩
      · simp [none' g mem] at has
      · have far := pick.2.2 g mem (by simp [has])
        by_cases start : f.after = 0
        · have := loaded.base f pick.1 start; omega
        · have := below f.through ((loaded.listed k f x pick).2 start); omega

/-! ## Why each part is needed -/

/-- One row, whose record is the number of slots that edited it. -/
def edits (slots : List Nat) (s : Nat) (_ : Unit) : Nat := (slots.filter (· ≤ s)).length

/-- **Counterexample: a file that starts below `base`.** Slots 1 and 3 edited the
row, and a whole file ends at 3, so its mark is gone. A file of the slots after 2
that is written from the marks lacks the edit. -/
theorem below_base_misses :
    let d : Device Unit Nat := ⟨3, edits [1, 3] 3, 3, fun _ => none⟩
    Marked Eq (edits [1, 3]) d ∧ ¬ Honest Eq (edits [1, 3]) (fromMarks d 2) := by
  refine ⟨⟨fun _ => rfl, fun _ s ge lt _ => ?_⟩, fun honest => ?_⟩
  · simp only at ge lt; omega
  · exact absurd (honest.leaves () rfl 2 (by simp [fromMarks]) (by simp [fromMarks])) (by decide)

/-- One row under its old name (`false`) and its new one (`true`). Slot 1 edits the
row by its new name, which ends a record under the old one. -/
def renamed (s : Nat) (_ : Bool) : Nat := if 1 ≤ s then 1 else 0

/-- **Counterexample: a mark under the name alone that the write uses.** The file
lacks the record that changed under the row's other name. -/
theorem one_name_misses :
    let d : Device Bool Nat := ⟨0, renamed 0, 0, fun _ => none⟩
    Marked Eq renamed d ∧
      ¬ Honest Eq renamed (fromMarks (apply d (fun k => k) (renamed 1)) 0) := by
  refine ⟨⟨fun _ => rfl, fun _ s _ lt _ => absurd lt (by simp)⟩, fun honest => ?_⟩
  exact absurd (honest.leaves false rfl 0 (by simp [fromMarks]) (by simp [fromMarks, apply]))
    (by decide)

/-- **Counterexample: a load that sets no marks.** A whole file ends at 1 and a
second file has the edit of slot 2. A device that loaded both, and kept no mark
of the row, replaces the second file with one of its own, which lacks the edit. -/
theorem unmarked_load_misses :
    let d : Device Unit Nat := ⟨2, edits [2] 2, 1, fun _ => none⟩
    ¬ Marked Eq (edits [2]) d ∧ ¬ Honest Eq (edits [2]) (fromMarks d 1) := by
  refine ⟨fun marked => ?_, fun honest => ?_⟩
  · exact absurd (marked.quiet () 1 (Nat.le_refl 1) (by decide) (by simp)) (by decide)
  · exact absurd (honest.leaves () rfl 1 (by simp [fromMarks]) (by simp [fromMarks])) (by decide)

end CovenSequence.ChangedRows
