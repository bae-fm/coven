/-!
# Which connection finishes a setup

A setup past its point of no return finishes as the device connects with the
credentials setup was given (`Setup`, spec §11.6, §20.8). At most one thing
runs a device's sync at a time: the loop of a connection it made, or the
attempt that makes one. Only an attempt connects, so only an attempt finishes
a setup.

A setup call can fail past that point on a device that syncs already. The call
then closes the earlier connection and begins an attempt. Keeping the earlier
loop would leave no attempt, and starting sync starts the loop there is, so
the setup would stay unfinished until sync stopped or the store closed.

An attempt whose claim is refused undoes the setup and goes on: it records no
failure of its own and connects with the credentials the device had committed.
The refusal is the setup's outcome. A failure the device kept of it would hold
later attempts, once the app had closed the store and opened it again too, and
the setup it was about would be gone.

A setup call that claims on a device that syncs holds the passes of the earlier
loop while it does. A claim refused to the call undoes the setup, and the call
lets those passes run again: left held, the loop would run no pass, and
starting sync, which starts the loop there is, would change nothing.

The model is of a device in the store. A device that has stopped for good
connects no more: an attempt that finds the stop ends the setup and returns
the stop, which holds later attempts.

When an attempt tries again after a failure is `CovenIO.RetryAnswer`'s.
-/

namespace CovenSequence.SetupConnection

/-- What runs the device's sync. -/
inductive Runs where
  /-- Nothing: sync is stopped, or the store has just opened. -/
  | nothing
  /-- An attempt to connect. -/
  | attempt
  /-- The loop of the connection the device made last. -/
  | loop
  /-- That loop with its passes held: it runs none until they are let go. -/
  | paused
  deriving DecidableEq

structure World where
  /-- A setup is past its point of no return and hasn't finished. -/
  finishing : Bool
  /-- The device has recorded a failure that no attempt gets past, which
  stopping sync and closing the store keep. -/
  held : Bool
  runs : Runs
  deriving DecidableEq

/-- Faulty variants checked as counterexamples. -/
inductive Fault where
  | none
  /-- A setup that fails past the point keeps the loop that runs. -/
  | keepLoop
  /-- An attempt records the refusal of a claim as its own failure. -/
  | recordRefusal
  /-- A refused setup call leaves the earlier loop's passes held. -/
  | keepPaused
  deriving DecidableEq

/-- Starting sync: what runs goes on, and otherwise an attempt begins. -/
def start (w : World) : World :=
  if w.runs = .nothing then { w with runs := .attempt } else w

/-- What a setup call that fails past the point of no return leaves. -/
def failPast (fault : Fault) (w : World) : World :=
  if fault = .keepLoop then start { w with finishing := true }
  else start { w with finishing := true, runs := .nothing }

/-- What an attempt whose claim is refused leaves: the setup undone. -/
def refused (fault : Fault) (w : World) : World :=
  { w with finishing := false, held := w.held || fault = .recordRefusal }

/-- What a setup call whose claim is refused leaves: the setup undone, and
what ran before it going on. -/
def refusedCall (fault : Fault) (w : World) : World :=
  if fault = .keepPaused ∧ w.runs = .loop then { w with runs := .paused } else w

inductive Step (fault : Fault) : World → World → Prop
  /-- A setup call finishes, and its connection's loop runs. A setup that is
  finishing refuses another call. -/
  | finish (w : World) (hf : w.finishing = false) :
      Step fault w { w with runs := .loop }
  /-- A setup call fails past its point of no return. -/
  | failPast (w : World) (hf : w.finishing = false) : Step fault w (failPast fault w)
  /-- A setup call's claim is refused, which undoes the setup. -/
  | refuseCall (w : World) (hf : w.finishing = false) : Step fault w (refusedCall fault w)
  | start (w : World) : Step fault w (start w)
  /-- Sync stops, or the store closes and opens again. -/
  | stop (w : World) : Step fault w { w with runs := .nothing }
  /-- An attempt that nothing holds connects, finishing the setup there is. -/
  | connect (w : World) (hr : w.runs = .attempt) (hh : w.held = false) :
      Step fault w { finishing := false, held := false, runs := .loop }
  /-- An attempt's claim is refused, which undoes the setup; the attempt goes
  on. -/
  | refuse (w : World) (hr : w.runs = .attempt) (hf : w.finishing = true) :
      Step fault w (refused fault w)

inductive Steps (fault : Fault) : World → World → Prop
  | refl (w : World) : Steps fault w w
  | step {w w' w'' : World} : Step fault w w' → Steps fault w' w'' → Steps fault w w''

/-- A store that has just opened, with a setup a crash left finishing or with
none. -/
def opened (finishing : Bool) : World := { finishing, held := false, runs := .nothing }

/-- No loop runs beside a finishing setup. -/
def Inv (w : World) : Prop := w.finishing = true → w.runs ≠ .loop

theorem step_inv {w w' : World} (s : Step .none w w') (h : Inv w) : Inv w' := by
  cases s with
  | finish hf => intro hf'; simp_all
  | failPast hf => simp [Inv, SetupConnection.failPast, SetupConnection.start]
  | refuseCall hf => simpa [refusedCall] using h
  | start =>
    unfold SetupConnection.start
    split
    · simp [Inv]
    · exact h
  | stop => simp [Inv]
  | connect hr hh => simp [Inv]
  | refuse hr hf => simp [Inv, refused]

/-- **No other connection syncs while a setup is finishing.** -/
theorem finishing_has_no_loop {b : Bool} {w : World} (run : Steps .none (opened b) w) :
    Inv w := by
  have keeps : ∀ {v v' : World}, Steps .none v v' → Inv v → Inv v' := by
    intro v v' r
    induction r with
    | refl => exact id
    | step s _ ih => exact fun h => ih (step_inv s h)
  exact keeps run (by simp [Inv, opened])

/-- No attempt is held: no step records a failure that holds for good. -/
theorem step_unheld {w w' : World} (s : Step .none w w') (h : w.held = false) :
    w'.held = false := by
  cases s with
  | finish hf => exact h
  | failPast hf =>
    unfold SetupConnection.failPast SetupConnection.start
    split <;> split <;> exact h
  | refuseCall hf => simpa [refusedCall] using h
  | start =>
    unfold SetupConnection.start
    split <;> exact h
  | stop => exact h
  | connect hr hh => rfl
  | refuse hr hf => simp [refused, h]

theorem never_held {b : Bool} {w : World} (run : Steps .none (opened b) w) :
    w.held = false := by
  have keeps : ∀ {v v' : World}, Steps .none v v' → v.held = false → v'.held = false := by
    intro v v' r
    induction r with
    | refl => exact id
    | step s _ ih => exact fun h => ih (step_unheld s h)
  exact keeps run rfl

/-- No step leaves a loop's passes held. -/
theorem step_unpaused {w w' : World} (s : Step .none w w') (h : w.runs ≠ .paused) :
    w'.runs ≠ .paused := by
  cases s with
  | finish hf => simp
  | failPast hf => simp [SetupConnection.failPast, SetupConnection.start]
  | refuseCall hf => simpa [refusedCall] using h
  | start =>
    unfold SetupConnection.start
    split
    · simp
    · exact h
  | stop => simp
  | connect hr hh => simp
  | refuse hr hf => simpa [refused] using h

/-- **No setup call leaves the passes of the loop it found held.** -/
theorem never_paused {b : Bool} {w : World} (run : Steps .none (opened b) w) :
    w.runs ≠ .paused := by
  have keeps : ∀ {v v' : World}, Steps .none v v' → v.runs ≠ .paused → v'.runs ≠ .paused := by
    intro v v' r
    induction r with
    | refl => exact id
    | step s _ ih => exact fun h => ih (step_unpaused s h)
  exact keeps run (by simp [opened])

/-- **A refused setup holds nothing.** Once an attempt's claim is refused, the
attempt goes on and connects, with no setup left to finish. -/
theorem refused_attempt_connects {b : Bool} {w : World} (run : Steps .none (opened b) w)
    (hr : w.runs = .attempt) (hf : w.finishing = true) :
    Step .none w (refused .none w) ∧
      Step .none (refused .none w) { finishing := false, held := false, runs := .loop } :=
  ⟨Step.refuse _ hr hf, Step.connect _ hr (by simp [refused, never_held run])⟩

/-- **Starting sync finishes a setup.** Whatever a run did, once sync is
started an attempt runs beside a finishing setup, and its connection finishes
the setup. -/
theorem start_finishes {b : Bool} {w : World} (run : Steps .none (opened b) w)
    (hf : w.finishing = true) :
    (start w).runs = .attempt ∧
      Step .none (start w) { finishing := false, held := false, runs := .loop } := by
  have hr : (start w).runs = .attempt := by
    have h := finishing_has_no_loop run hf
    have p := never_paused run
    unfold start
    cases hw : w.runs <;> simp_all
  have hh : (start w).held = false := by
    have h := never_held run
    unfold start
    split <;> exact h
  exact ⟨hr, Step.connect _ hr hh⟩

/-- **Counterexample: a kept loop strands the setup.** The device syncs, and a
setup fails past its point of no return. With the loop kept, starting sync
changes nothing, however often, and no attempt runs that would finish the
setup. -/
theorem kept_loop_strands :
    ∃ w : World, Steps .keepLoop (opened false) w ∧ w.finishing = true ∧ start w = w ∧
      w.runs ≠ .attempt :=
  ⟨_, Steps.step (Step.finish _ rfl) (Steps.step (Step.failPast _ rfl) (Steps.refl _)),
    rfl, rfl, by decide⟩

/-- **Counterexample: held passes stay held.** The device syncs, and a setup
call's claim is refused. With the passes left held, the loop runs none, and
starting sync changes nothing. -/
theorem paused_loop_stays :
    ∃ w : World, Steps .keepPaused (opened false) w ∧ w.finishing = false ∧
      w.runs = .paused ∧ start w = w :=
  ⟨_, Steps.step (Step.finish _ rfl) (Steps.step (Step.refuseCall _ rfl) (Steps.refl _)),
    rfl, rfl, rfl⟩

/-- **Counterexample: a recorded refusal outlives its setup.** An attempt's
claim is refused and recorded as the attempt's failure. The setup is undone,
and whatever happens later the failure is still held. -/
theorem recorded_refusal_holds :
    ∃ w : World, Steps .recordRefusal (opened true) w ∧ w.finishing = false ∧
      ∀ w', Steps .recordRefusal w w' → w'.held = true := by
  have keeps : ∀ {v v' : World}, Steps .recordRefusal v v' → v.held = true →
      v'.held = true := by
    intro v v' r
    induction r with
    | refl => exact id
    | step s _ ih =>
      refine fun h => ih ?_
      cases s with
      | finish hf => exact h
      | failPast hf =>
        unfold SetupConnection.failPast SetupConnection.start
        split <;> split <;> exact h
      | refuseCall hf => simpa [refusedCall] using h
      | start =>
        unfold SetupConnection.start
        split <;> exact h
      | stop => exact h
      | connect hr hh => simp [h] at hh
      | refuse hr hf => simp [refused, h]
  exact ⟨_, Steps.step (Step.start _) (Steps.step (Step.refuse _ rfl rfl) (Steps.refl _)),
    rfl, fun _ r => keeps r rfl⟩

end CovenSequence.SetupConnection
