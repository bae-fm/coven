import CovenStorage.Objects

/-! §20.1, Appendix E.13: a store's objects as files in a folder of the
computer that keeps it. Naming a file and making its name durable are two
steps. A rename shows the name to every reader of the folder at once; until the
folder is flushed, a power loss can take the name back, or leave it.

The provider answers nothing while a change is unflushed: it flushes first, and
an answer it can't make durable is an error. So whatever a device was told
survives a power loss, and the rest of the proofs may take a publication, or a
replacement of the floor pointer, as one durable step (`create_is_one_step`,
`replace_is_one_step`, `loss_is_before_or_after`). -/
namespace CovenStorage.FolderPublication

/-- One file: its bytes, and the revision that each replacement advances. -/
structure Stored where
  bytes : Bytes
  revision : Nat
  deriving DecidableEq, Repr

abbrev Names := Path → Option Stored

def put (names : Names) (p : Path) (x : Option Stored) : Names :=
  fun q => if q = p then x else names q

structure Folder where
  /-- What the file system shows now. -/
  shown : Names
  /-- What a power loss leaves for certain. -/
  kept : Names
  /-- The provider owes the folder a flush before its next answer. -/
  unflushed : Bool

def empty : Folder := ⟨fun _ => none, fun _ => none, false⟩

inductive Step where
  /-- Rename a flushed temporary to a name, which the file system refuses when
  the name is taken. -/
  | create (p : Path) (bytes : Bytes)
  /-- Rename a flushed temporary over a file that still has the revision read. -/
  | replace (p : Path) (observed : Nat) (bytes : Bytes)
  | delete (p : Path)
  | flush
  /-- The process ends and another opens the folder, which can't know what the
  first left unflushed. -/
  | restart
  /-- The power fails: each unflushed change landed or didn't. -/
  | powerLoss (landed : Path → Bool)

/-- What each change does to a folder's names in one step. -/
def createNow (names : Names) (p : Path) (bytes : Bytes) : Names :=
  match names p with
  | none => put names p (some ⟨bytes, 0⟩)
  | some _ => names

def replaceNow (names : Names) (p : Path) (observed : Nat) (bytes : Bytes) : Names :=
  match names p with
  | some x => if x.revision = observed then put names p (some ⟨bytes, observed + 1⟩) else names
  | none => names

/-- A change runs only on a flushed folder, and leaves it unflushed. -/
def change (f : Folder) (names : Names) : Folder :=
  if f.unflushed then f else { f with shown := names, unflushed := true }

def Step.apply (f : Folder) : Step → Folder
  | .create p bytes => change f (createNow f.shown p bytes)
  | .replace p observed bytes => change f (replaceNow f.shown p observed bytes)
  | .delete p => change f (put f.shown p none)
  | .flush => { f with kept := f.shown, unflushed := false }
  | .restart => { f with unflushed := true }
  | .powerLoss landed =>
      let left := fun p => if landed p then f.shown p else f.kept p
      ⟨left, left, true⟩

def run (f : Folder) (steps : List Step) : Folder := steps.foldl Step.apply f

/-- What the provider tells a reader of one name: nothing while a flush is
owed, else the file or its absence. -/
def answer (f : Folder) (p : Path) : Option (Option Stored) :=
  if f.unflushed then none else some (f.shown p)

/-- With no flush owed, what the folder shows is what a power loss leaves. -/
def Good (f : Folder) : Prop := f.unflushed = false → f.shown = f.kept

theorem empty_good : Good empty := fun _ => rfl

theorem change_good (f : Folder) (names : Names) (g : Good f) : Good (change f names) := by
  unfold change
  split
  · exact g
  · intro h; simp at h

theorem step_good (f : Folder) (s : Step) (g : Good f) : Good (s.apply f) := by
  cases s with
  | create p b => exact change_good f _ g
  | replace p o b => exact change_good f _ g
  | delete p => exact change_good f _ g
  | flush => intro _; rfl
  | restart => intro h; simp [Step.apply] at h
  | powerLoss l => intro _; rfl

theorem steps_good (f : Folder) (steps : List Step) (g : Good f) : Good (run f steps) := by
  induction steps generalizing f with
  | nil => exact g
  | cons s rest ih => exact ih _ (step_good f s g)

/-- No reader sees a name that a power loss could take back, nor the absence
of one it could bring back. -/
theorem answered_is_kept (f : Folder) (g : Good f) (p : Path) (x : Option Stored)
    (told : answer f p = some x) : f.shown p = x ∧ f.kept p = x := by
  cases h : f.unflushed with
  | true => simp [answer, h] at told
  | false =>
      simp [answer, h] at told
      exact ⟨told, by rw [← g h]; exact told⟩

/-- While a change waits for its flush the provider answers nothing. -/
theorem unflushed_unanswered (f : Folder) (p : Path) (owed : f.unflushed = true) :
    answer f p = none := by
  simp [answer, owed]

/-- The steps that a create-once object's name allows: any but a deletion or a
replacement of that name. -/
def Step.leaves (p : Path) : Step → Prop
  | .replace q _ _ => q ≠ p
  | .delete q => q ≠ p
  | _ => True

theorem step_keeps_object (f : Folder) (s : Step) (p : Path) (x : Stored)
    (shown : f.shown p = some x) (kept : f.kept p = some x) (ok : s.leaves p) :
    (s.apply f).shown p = some x ∧ (s.apply f).kept p = some x := by
  cases s with
  | create q b =>
      simp only [Step.apply, change]
      split
      · exact ⟨shown, kept⟩
      · refine ⟨?_, kept⟩
        simp only [createNow]
        cases hq : f.shown q with
        | some _ => exact shown
        | none =>
            have : p ≠ q := by intro e; subst e; simp [hq] at shown
            simp [put, this, shown]
  | replace q o b =>
      simp only [Step.leaves] at ok
      have : p ≠ q := fun e => ok e.symm
      simp only [Step.apply, change]
      split
      · exact ⟨shown, kept⟩
      · refine ⟨?_, kept⟩
        simp only [replaceNow]
        cases hq : f.shown q with
        | none => exact shown
        | some y =>
            simp only
            split
            · simp [put, this, shown]
            · exact shown
  | delete q =>
      simp only [Step.leaves] at ok
      have : p ≠ q := fun e => ok e.symm
      simp only [Step.apply, change]
      split
      · exact ⟨shown, kept⟩
      · exact ⟨by simp [put, this, shown], kept⟩
  | flush => exact ⟨shown, shown⟩
  | restart => exact ⟨shown, kept⟩
  | powerLoss l =>
      simp only [Step.apply]
      cases l p <;> simp [shown, kept]

/-- An object that a device was told of stays, byte for byte, through every
later create, crash, flush and power loss: the slot it read is never free
again, and history can't split there. -/
theorem answered_object_stays (f : Folder) (g : Good f) (p : Path) (x : Stored)
    (told : answer f p = some (some x)) (steps : List Step) (ok : ∀ s ∈ steps, s.leaves p) :
    (run f steps).shown p = some x := by
  obtain ⟨shown, kept⟩ := answered_is_kept f g p _ told
  clear told g
  induction steps generalizing f with
  | nil => exact shown
  | cons s rest ih =>
      have next := step_keeps_object f s p x shown kept (ok s (by simp))
      exact ih _ (fun t ht => ok t (by simp [ht])) next.1 next.2

/-- Create-once holds across a power loss: a later create of a name that a
device was told of changes nothing. -/
theorem answered_create_refused (f : Folder) (g : Good f) (p : Path) (x : Stored)
    (told : answer f p = some (some x)) (steps : List Step) (ok : ∀ s ∈ steps, s.leaves p)
    (bytes : Bytes) :
    createNow (run f steps).shown p bytes = (run f steps).shown := by
  simp [createNow, answered_object_stays f g p x told steps ok]

def AtLeast (names : Names) (p : Path) (r : Nat) : Prop :=
  ∃ x, names p = some x ∧ r ≤ x.revision

def Step.deletes (p : Path) : Step → Prop
  | .delete q => q = p
  | _ => False

theorem step_keeps_revision (f : Folder) (s : Step) (p : Path) (r : Nat)
    (shown : AtLeast f.shown p r) (kept : AtLeast f.kept p r) (ok : ¬ s.deletes p) :
    AtLeast (s.apply f).shown p r ∧ AtLeast (s.apply f).kept p r := by
  obtain ⟨x, hx, le⟩ := shown
  cases s with
  | create q b =>
      simp only [Step.apply, change]
      split
      · exact ⟨⟨x, hx, le⟩, kept⟩
      · refine ⟨⟨x, ?_, le⟩, kept⟩
        simp only [createNow]
        cases hq : f.shown q with
        | some _ => exact hx
        | none =>
            have : p ≠ q := by intro e; subst e; simp [hq] at hx
            simp [put, this, hx]
  | replace q o b =>
      simp only [Step.apply, change]
      split
      · exact ⟨⟨x, hx, le⟩, kept⟩
      · refine ⟨?_, kept⟩
        simp only [replaceNow]
        cases hq : f.shown q with
        | none => exact ⟨x, hx, le⟩
        | some y =>
            simp only
            split
            · rename_i same
              by_cases e : p = q
              · subst e
                rw [hx] at hq
                cases hq
                exact ⟨⟨b, o + 1⟩, by simp [put], by simp; omega⟩
              · exact ⟨x, by simp [put, e, hx], le⟩
            · exact ⟨x, hx, le⟩
  | delete q =>
      simp only [Step.deletes] at ok
      have : p ≠ q := fun e => ok e.symm
      simp only [Step.apply, change]
      split
      · exact ⟨⟨x, hx, le⟩, kept⟩
      · exact ⟨⟨x, by simp [put, this, hx], le⟩, kept⟩
  | flush => exact ⟨⟨x, hx, le⟩, ⟨x, hx, le⟩⟩
  | restart => exact ⟨⟨x, hx, le⟩, kept⟩
  | powerLoss l =>
      obtain ⟨y, hy, le'⟩ := kept
      simp only [Step.apply, AtLeast]
      cases l p
      · exact ⟨⟨y, by simp [hy], le'⟩, ⟨y, by simp [hy], le'⟩⟩
      · exact ⟨⟨x, by simp [hx], le⟩, ⟨x, by simp [hx], le⟩⟩

/-- The floor pointer never goes back: once a device was told of a revision,
no power loss brings an earlier one. -/
theorem answered_revision_never_back (f : Folder) (g : Good f) (p : Path) (x : Stored)
    (told : answer f p = some (some x)) (steps : List Step)
    (ok : ∀ s ∈ steps, ¬ s.deletes p) :
    AtLeast (run f steps).shown p x.revision := by
  obtain ⟨shown, kept⟩ := answered_is_kept f g p _ told
  have hs : AtLeast f.shown p x.revision := ⟨x, shown, Nat.le_refl _⟩
  have hk : AtLeast f.kept p x.revision := ⟨x, kept, Nat.le_refl _⟩
  clear told g shown kept
  induction steps generalizing f with
  | nil => exact hs
  | cons s rest ih =>
      have next := step_keeps_revision f s p x.revision hs hk (ok s (by simp))
      exact ih _ (fun t ht => ok t (by simp [ht])) next.1 next.2

/-- A create that the provider reports is one durable step: the rename and its
flush leave on disk exactly the names that an atomic create does. -/
theorem create_is_one_step (f : Folder) (g : Good f) (ready : f.unflushed = false)
    (p : Path) (bytes : Bytes) :
    (run f [.create p bytes, .flush]).kept = createNow f.kept p bytes := by
  simp [run, Step.apply, change, ready, g ready]

/-- So is a replacement, which is how `FloorPointer.Step.replace` takes it. -/
theorem replace_is_one_step (f : Folder) (g : Good f) (ready : f.unflushed = false)
    (p : Path) (observed : Nat) (bytes : Bytes) :
    (run f [.replace p observed bytes, .flush]).kept = replaceNow f.kept p observed bytes := by
  simp [run, Step.apply, change, ready, g ready]

/-- A power loss between the rename and its flush leaves the name as it was or
as the change made it, and the change was never reported. That is a request
whose reply was lost (§5.1). -/
theorem loss_is_before_or_after (f : Folder) (ready : f.unflushed = false) (names : Names)
    (landed : Path → Bool) (p : Path) :
    ((Step.powerLoss landed).apply (change f names)).shown p = names p ∨
      ((Step.powerLoss landed).apply (change f names)).shown p = f.kept p := by
  simp only [Step.apply, change, ready]
  cases landed p <;> simp

/-- A flush that fails after the name exists: the retry finds the name taken
by its own bytes, which settles the create as stored. -/
theorem failed_flush_settles (f : Folder) (ready : f.unflushed = false) (p : Path)
    (bytes : Bytes) (free : f.shown p = none) :
    ∃ x, answer (run f [.create p bytes, .restart, .flush]) p = some (some x) ∧
      compareOccupied bytes (.ok (some ⟨x.bytes, 0⟩)) = .stored := by
  refine ⟨⟨bytes, 0⟩, ?_, by simp [compareOccupied]⟩
  simp [run, Step.apply, change, ready, createNow, free, put, answer]

/-- Why an answer waits for the flush. Ana's device lands slot 1 and Ben's
reads it from the folder at once; the power fails before the flush; Carol's
device then finds the name free and lands other bytes there. -/
theorem early_answer_splits_history :
    let named := (Step.create (.slot 1) [1]).apply empty
    let after := run named [.powerLoss (fun _ => false), .flush, .create (.slot 1) [2], .flush]
    named.shown (.slot 1) = some ⟨[1], 0⟩ ∧ after.kept (.slot 1) = some ⟨[2], 0⟩ := by
  decide

/-- Why opening flushes before it answers: a process that ended left a name
unflushed, and the next one sees it as it sees any other. -/
theorem open_without_flush_loses_name :
    let opened := run empty [.create (.slot 1) [1], .restart]
    opened.shown (.slot 1) = some ⟨[1], 0⟩ ∧
      ((Step.powerLoss (fun _ => false)).apply opened).shown (.slot 1) = none := by
  decide

/-- Why a replacement waits too: read before its flush, a replaced file can go
back to the revision before. -/
theorem early_answer_goes_back :
    let first := run empty [.create (.slot 1) [1], .flush]
    let replaced := (Step.replace (.slot 1) 0 [2]).apply first
    replaced.shown (.slot 1) = some ⟨[2], 1⟩ ∧
      ((Step.powerLoss (fun _ => false)).apply replaced).shown (.slot 1) = some ⟨[1], 0⟩ := by
  decide

end CovenStorage.FolderPublication
