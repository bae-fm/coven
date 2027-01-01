namespace CovenStorage.LocalBytes

/-! Appendix C.3: a device's own file bytes (staged app files, cache files,
pins) and the rows that name them, across crashes. A new file's name is
recorded for cleanup before the file exists. Its bytes are made durable before
a row naming them commits, and that commit clears the cleanup record. A
transaction releasing a row records its bytes for deletion in the same commit;
the bytes go after it, and then the record. A deletion is recorded only for
bytes no row names, and no row names bytes recorded for deletion: the database
refuses either. A crash loses bytes not yet durable, and nothing else.

On the computer that keeps the store, a name can also be an object's path in
the storage folder (§17.3, §20.3): the encrypted object of an app's file, or the
description of a person's original. It follows the same steps up to its
commit, which names it in a file's record. From then on it is storage's: the
record's last reference doesn't release it, and only storage's own delete
(§17.10) takes it.

Proved here: in every reachable state no row names bytes that aren't durable on
disk (`rows_durable`), every file on disk is named by a row or recorded for
cleanup, so some later deletion finds it (`bytes_findable`), and a deletion
never takes bytes a row names (`delete_spares_rows`), nor an object that is
storage's. An object that a committed record named is durable until storage
deletes it (`objects_durable`). Two counterexamples show
why the order matters: a row committed before its bytes are durable names
missing bytes after a crash (`early_commit_strands`), and a file created before
its name is recorded is left where nothing finds it (`unrecorded_file_lost`). -/

/-- What is on disk at a name: nothing, bytes written but not yet durable, or
durable bytes. -/
inductive Disk where
  | absent | written | durable
  deriving DecidableEq, Repr

/-- Committed rows naming bytes, the objects that are storage's, cleanup
records, and the disk. -/
structure State where
  row : Nat → Bool
  object : Nat → Bool
  record : Nat → Bool
  disk : Nat → Disk

/-- Faulty variants checked as counterexamples. -/
inductive Fault where
  | none
  /-- A row committed before its bytes are durable. -/
  | commitEarly
  /-- A file created before its name is recorded. -/
  | createUnrecorded
  deriving DecidableEq

def set {α : Type} (f : Nat → α) (n : Nat) (a : α) : Nat → α :=
  fun x => if x = n then a else f x

inductive Step (fault : Fault) : State → State → Prop where
  /-- Record a new name for cleanup before creating anything there. -/
  | recordName (s : State) (n : Nat) (fresh : s.row n = false ∧ s.disk n = .absent) :
      Step fault s { s with record := set s.record n true }
  /-- Create the file at a recorded name. -/
  | create (s : State) (n : Nat) (recorded : s.record n = true ∨ fault = .createUnrecorded)
      (empty : s.disk n = .absent) :
      Step fault s { s with disk := set s.disk n .written }
  /-- `fsync`, and the batch's flush. -/
  | sync (s : State) (n : Nat) (written : s.disk n = .written) :
      Step fault s { s with disk := set s.disk n .durable }
  /-- Commit a row naming durable bytes, clearing their cleanup record. -/
  | commitRow (s : State) (n : Nat) (ready : s.disk n = .durable ∨ fault = .commitEarly)
      (recorded : s.record n = true) :
      Step fault s { s with row := set s.row n true, record := set s.record n false }
  /-- Commit a record naming the durable object at a path, clearing its cleanup
  record: the object is storage's. -/
  | commitObject (s : State) (n : Nat) (ready : s.disk n = .durable)
      (recorded : s.record n = true) :
      Step fault s { s with object := set s.object n true, record := set s.record n false }
  /-- Storage's own delete of an object (§17.10). -/
  | deleteObject (s : State) (n : Nat) (stored : s.object n = true) :
      Step fault s { s with object := set s.object n false, disk := set s.disk n .absent }
  /-- A transaction releasing a row records its bytes for deletion. -/
  | release (s : State) (n : Nat) (named : s.row n = true) :
      Step fault s { s with row := set s.row n false, record := set s.record n true }
  /-- Delete the bytes a record names, once the writer is free. A failure is
  a step not taken: the record stays. -/
  | delete (s : State) (n : Nat) (recorded : s.record n = true) :
      Step fault s { s with disk := set s.disk n .absent }
  /-- Remove a record once its bytes are gone. -/
  | clearRecord (s : State) (n : Nat) (recorded : s.record n = true) (gone : s.disk n = .absent) :
      Step fault s { s with record := set s.record n false }
  /-- A crash: bytes not yet durable may be lost; committed rows, records and
  durable bytes stay. -/
  | crash (s : State) (lost : Nat → Bool) :
      Step fault s { s with disk := fun x =>
        if (s.disk x == .written && lost x) = true then .absent else s.disk x }

inductive Steps (fault : Fault) : State → State → Prop where
  | refl (s : State) : Steps fault s s
  | step {a b c : State} : Step fault a b → Steps fault b c → Steps fault a c

/-- What every reachable state satisfies. -/
structure Inv (s : State) : Prop where
  rows_durable : ∀ n, s.row n = true → s.disk n = .durable
  objects_durable : ∀ n, s.object n = true → s.disk n = .durable
  findable : ∀ n, s.disk n ≠ .absent → s.row n = true ∨ s.record n = true ∨ s.object n = true
  apart : ∀ n, ¬ (s.row n = true ∧ s.record n = true)
  objects_apart : ∀ n, s.object n = true → s.row n = false ∧ s.record n = false

def State.empty : State := ⟨fun _ => false, fun _ => false, fun _ => false, fun _ => .absent⟩

theorem inv_empty : Inv State.empty :=
  ⟨by simp [State.empty], by simp [State.empty], by simp [State.empty], by simp [State.empty],
    by simp [State.empty]⟩

/-- The invariant, name by name. -/
def At (s : State) (x : Nat) : Prop :=
  (s.row x = true → s.disk x = .durable) ∧
  (s.object x = true → s.disk x = .durable) ∧
  (s.disk x ≠ .absent → s.row x = true ∨ s.record x = true ∨ s.object x = true) ∧
  ¬ (s.row x = true ∧ s.record x = true) ∧
  (s.object x = true → s.row x = false ∧ s.record x = false)

theorem inv_iff (s : State) : Inv s ↔ ∀ x, At s x :=
  ⟨fun h x => ⟨h.rows_durable x, h.objects_durable x, h.findable x, h.apart x, h.objects_apart x⟩,
   fun h => ⟨fun x => (h x).1, fun x => (h x).2.1, fun x => (h x).2.2.1, fun x => (h x).2.2.2.1,
     fun x => (h x).2.2.2.2⟩⟩

theorem step_inv {s t : State} (st : Step .none s t) (hi : Inv s) : Inv t := by
  rw [inv_iff] at hi ⊢
  intro x
  have hx := hi x
  cases st with
  | crash lost =>
    obtain ⟨h1, h2, h3, h4, h5⟩ := hx
    refine ⟨fun hr => ?_, fun ho => ?_, fun hd => ?_, h4, h5⟩
    · simp [h1 hr]
    · simp [h2 ho]
    · simp only at hd
      split at hd
      · exact absurd rfl hd
      · exact h3 hd
  | _ n =>
    by_cases hn : x = n
    · subst hn
      simp only [At, set, ↓reduceIte] at hx ⊢
      cases hr : s.row x <;> cases ho : s.object x <;> cases hc : s.record x <;>
        cases hd : s.disk x <;> simp_all
    · simpa [At, set, hn] using hx

theorem steps_inv {s t : State} (run : Steps .none s t) (hi : Inv s) : Inv t := by
  induction run with
  | refl => exact hi
  | step st _ ih => exact ih (step_inv st hi)

/-- **No row names bytes that aren't durable,** after any crash. -/
theorem rows_durable {s : State} (run : Steps .none State.empty s) (n : Nat)
    (named : s.row n = true) : s.disk n = .durable :=
  (steps_inv run inv_empty).rows_durable n named

/-- **An object that is storage's stays** through crashes, durable, until
storage deletes it. -/
theorem objects_durable {s : State} (run : Steps .none State.empty s) (n : Nat)
    (stored : s.object n = true) : s.disk n = .durable :=
  (steps_inv run inv_empty).objects_durable n stored

/-- **No bytes nobody will delete:** every file on disk is named by a row,
recorded for cleanup, or storage's to delete. -/
theorem bytes_findable {s : State} (run : Steps .none State.empty s) (n : Nat)
    (there : s.disk n ≠ .absent) : s.row n = true ∨ s.record n = true ∨ s.object n = true :=
  (steps_inv run inv_empty).findable n there

/-- **A deletion never takes bytes a row names, or storage's object:** a
deletion goes by its record, and neither has one, so it needs no check of its
own. -/
theorem delete_spares_rows {s : State} (run : Steps .none State.empty s) (n : Nat)
    (recorded : s.record n = true) : s.row n = false ∧ s.object n = false := by
  have inv := steps_inv run inv_empty
  constructor
  · cases h : s.row n
    · rfl
    · exact absurd ⟨h, recorded⟩ (inv.apart n)
  · cases h : s.object n
    · rfl
    · have := (inv.objects_apart n h).2
      rw [recorded] at this; cases this

/-- **Counterexample: a row committed before its bytes are durable** names
missing bytes once a crash loses them. -/
theorem early_commit_strands :
    ∃ s, Steps .commitEarly State.empty s ∧ s.row 1 = true ∧ s.disk 1 = .absent := by
  let s1 : State := { State.empty with record := set State.empty.record 1 true }
  let s2 : State := { s1 with disk := set s1.disk 1 .written }
  let s3 : State := { s2 with row := set s2.row 1 true, record := set s2.record 1 false }
  refine ⟨{ s3 with disk := fun x =>
      if (s3.disk x == .written && (x == 1)) = true then .absent else s3.disk x },
    Steps.step (Step.recordName _ 1 (by simp [State.empty]))
      (Steps.step (Step.create _ 1 (Or.inl (by simp [set])) (by simp [State.empty]))
      (Steps.step (Step.commitRow _ 1 (Or.inr rfl) (by simp [set]))
      (Steps.step (Step.crash _ (fun x => x == 1)) (Steps.refl _)))),
    by simp [s3, set], by simp [s3, s2, set]⟩

/-- **Counterexample: a file created before its name is recorded** is on disk
with no row and no record naming it, where no deletion finds it. -/
theorem unrecorded_file_lost :
    ∃ s, Steps .createUnrecorded State.empty s ∧ s.disk 1 ≠ .absent ∧
      s.row 1 = false ∧ s.record 1 = false ∧ s.object 1 = false :=
  ⟨_, Steps.step (Step.create State.empty 1 (Or.inr rfl) rfl) (Steps.refl _),
    by simp [set], rfl, rfl, rfl⟩

end CovenStorage.LocalBytes
