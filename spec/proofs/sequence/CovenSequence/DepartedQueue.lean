import CovenSequence.QueueReload

/-! A device keeps the rows of a circle that its member has left, and doesn't
load that circle again: it applies no slot's part of it (coven.md §15.6, §15.8).
It keeps two things there: the rows as of the slot through which it last read the
circle, and its queue, folded over them. It shows that fold (`shown`), which
judges a write by what the device had of the circle then, so no reset or raise
that it didn't load judges a write there.

`QueueReload.install` keeps the shown rows of an audience that the plan doesn't
follow, and leaves every write in the queue. Once the device moves past the slot
of a write, that write leaves the queue, and no slot's part of the circle gives
the write back. So the device merges it into the rows it keeps, from its own
record (`land`), in the step that moves it past the slot, however it learns that
the write landed: applying the slot, or loading a snapshot that records the
write. The rows it shows stay as they were (`landed_keeps_shown`,
`install_keeps_departed`). Dropping the write instead would take its change out
(`dropped_unmerged_loses`).

`admitted` is what `QueueReload.eligible` tests of a write. Slot cut-off never
refuses a device's own queued write (`own_writes_never_refused`). -/
namespace CovenSequence.DepartedQueue

open QueueReload

variable {S : Sig} {Stamp : Type} (R : Rules S)
  (admitted : S.Aud → Write S Stamp → Bool) (A : S.Aud)

/-- The rows a device shows of a circle its member has left: the queued writes
folded over the rows it keeps. -/
def shown (kept : Reader S) (queue : List (Write S Stamp)) : S.Rows :=
  rebuild R (fun _ => none) admitted A kept queue

/-- The device moves past the slots of `done`, the front of its queue: those
writes merge into the rows it keeps. -/
def land (kept : Reader S) (done : List (Write S Stamp)) : Reader S :=
  { kept with rows := shown R admitted A kept done }

theorem shown_append (kept : Reader S) (done rest : List (Write S Stamp)) :
    shown R admitted A kept (done ++ rest) =
      shown R admitted A (land R admitted A kept done) rest := by
  have same : eligible (fun _ => none) admitted A (land R admitted A kept done) =
      eligible (fun _ => none) admitted A kept := rfl
  simp only [shown, rebuild, reapplied, same, List.filter_append, List.foldl_append]
  rfl

/-- **The rows stay as they were once a write has landed.** With the writes of
`done` out of the queue and merged into the kept rows, the device shows what it
showed with them queued. -/
theorem landed_keeps_shown (kept : Reader S) (done rest : List (Write S Stamp)) :
    shown R admitted A (land R admitted A kept done) rest =
      shown R admitted A kept (done ++ rest) :=
  (shown_append R admitted A kept done rest).symm

/-- A write merges once: writes that land in two steps leave the rows that one
step over both leaves. -/
theorem lands_in_steps (kept : Reader S) (done more : List (Write S Stamp)) :
    land R admitted A (land R admitted A kept done) more =
      land R admitted A kept (done ++ more) := by
  simp only [land, shown_append R admitted A kept done more]

/-- **Loading leaves a departed circle as it was.** Whatever plan moves the
device past the slots of `done`, whether it applies them or loads snapshots, and
whatever it loads for other audiences, the circle's rows are the fold of the
rest of the queue over the kept rows with `done` merged. A later plan that
replays those slots keeps them: it too keeps `s.rows A`. -/
theorem install_keeps_departed (slot : Write S Stamp → Option Nat) (s : State S Stamp)
    (p : Plan S) (loaded : S.Aud → Reader S) (left : A ∉ p.follows) (kept : Reader S)
    (done rest : List (Write S Stamp))
    (shows : s.rows A = shown R admitted A kept (done ++ rest)) :
    (install R slot admitted s p loaded).rows A =
      shown R admitted A (land R admitted A kept done) rest := by
  simp [install, left, shows, landed_keeps_shown]

/-- **A deleted circle shows the same after the write landed.** Deleting a
circle takes its rows out of what the device shows, with their lost values
(coven.md §15.9): `takeOut` gives both. Landing changes neither, so the rows stay
out, and the lost values are the ones that the queued write gave. -/
theorem landed_keeps_taken_out {Lost : Type} (takeOut : S.Rows → S.Rows × Lost)
    (kept : Reader S) (done rest : List (Write S Stamp)) :
    takeOut (shown R admitted A (land R admitted A kept done) rest) =
      takeOut (shown R admitted A kept (done ++ rest)) := by
  rw [landed_keeps_shown]

/-- A write that left the queue without merging takes its change out of the
rows. -/
theorem dropped_unmerged_loses (kept : Reader S) (w : Write S Stamp)
    (counts : eligible (fun _ => none) admitted A kept w = true)
    (changes : applyOriginal R A kept.aud.version kept.rows w ≠ kept.rows) :
    shown R admitted A kept [] ≠ shown R admitted A kept [w] := by
  simpa [shown, rebuild, reapplied, counts] using changes.symm

end CovenSequence.DepartedQueue
