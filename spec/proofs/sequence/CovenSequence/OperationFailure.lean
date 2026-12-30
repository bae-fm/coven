/-!
# A pass fails when it can't apply the slot its claim took (§11.4, §19.1)

A pass runs journaled operations. An operation claims the slot after the last
one applied, and its own run then reads and applies that slot, whether its
entry landed there or another device's did. A step of an operation can fail
before it claims, or after it claimed and before the slot applied.

An operation's own failure stays with its record, and the pass goes on. A
failure that leaves a taken slot unapplied is the pass's: the pass fails.
`running_applied`: a pass that has not failed has applied every slot it knows
is taken. `kept_failure_leaves_slot_unapplied` is the counterexample for
keeping every failure with the operation's record.
-/
namespace CovenSequence.OperationFailure

/-- The last slot applied, the last slot the device knows is taken, and
whether the pass failed. -/
structure World where
  applied : Nat
  taken : Nat
  failed : Bool
  deriving DecidableEq

/-- Whether a step's failure fails the pass: a taken slot has not applied. -/
def fails (w : World) : Bool := decide (w.applied < w.taken)

/-- Every failure stays with the operation's record. -/
def keeps (_ : World) : Bool := false

/-- One step of a pass that has not failed, under `rule` for what a failure
does to it. -/
inductive Step (rule : World → Bool) : World → World → Prop
  /-- An operation claims the next slot, which then applies. -/
  | applies (w : World) (running : w.failed = false) (caughtUp : w.applied = w.taken) :
      Step rule w ⟨w.applied + 1, w.taken + 1, false⟩
  /-- An operation claims the next slot, and reading or applying it fails. -/
  | applyFails (w : World) (running : w.failed = false) (caughtUp : w.applied = w.taken) :
      Step rule w
        ⟨w.applied, w.taken + 1, rule ⟨w.applied, w.taken + 1, false⟩⟩
  /-- An operation fails with no claim of its own left to apply. -/
  | operationFails (w : World) (running : w.failed = false) :
      Step rule w { w with failed := rule w }

inductive Steps (rule : World → Bool) : World → World → Prop
  | refl (w : World) : Steps rule w w
  | step {a b c : World} : Step rule a b → Steps rule b c → Steps rule a c

/-- A pass begins having applied what it read. -/
def World.start (slot : Nat) : World := ⟨slot, slot, false⟩

def Inv (w : World) : Prop := w.failed = false → w.applied = w.taken

theorem step_inv {a b : World} (s : Step fails a b) (i : Inv a) : Inv b := by
  cases s with
  | applies _ caughtUp => intro _; simp [caughtUp]
  | applyFails _ caughtUp =>
    intro running
    simp [fails, caughtUp] at running
  | operationFails running => intro _; exact i running

theorem steps_inv {a b : World} (run : Steps fails a b) (i : Inv a) : Inv b := by
  induction run with
  | refl => exact i
  | step s _ ih => exact ih (step_inv s i)

/-- **A pass that has not failed has applied every slot it knows is taken**,
so one that ends synced is behind no slot of its own claims. -/
theorem running_applied {slot : Nat} {w : World} (run : Steps fails (World.start slot) w)
    (running : w.failed = false) : w.applied = w.taken :=
  steps_inv run (fun _ => rfl) running

/-- **An operation's own failure leaves the pass running**: with no taken slot
left to apply, the failure stays with the operation's record. -/
theorem operation_failure_goes_on {w : World} (applied : w.applied = w.taken) :
    fails w = false := by
  simp [fails, applied]

/-- **Counterexample: keep every failure with the operation's record.** The
pass that claimed the slot goes on, and ends synced, with the slot
unapplied. -/
theorem kept_failure_leaves_slot_unapplied :
    ∃ w : World, Steps keeps (World.start 4) w ∧ w.failed = false ∧ w.applied < w.taken :=
  ⟨⟨4, 5, false⟩, .step (.applyFails _ rfl rfl) (.refl _), rfl, by decide⟩

end CovenSequence.OperationFailure
