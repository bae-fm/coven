/-! The upload run's reads of the queue with several uploads in flight (§17.9,
"A change that comes while an attempt is out counts for that attempt"), as
`serve_uploads` in `file_upload_pool.rs` makes them.

A change is new credentials, a new connection or a start of sync. A failure a
person clears holds its upload until a change after its attempt began. The run
reads the queue when something may have made more uploads due, takes each due
upload that is not in flight, and starts what it took as it has room. A read
passes over the uploads in flight. So an attempt that fails after a change
since the run started it makes the run read the queue again.

The upload limit is left out: the model lets a read and a start happen at any
point, so what holds of every order of events holds under any limit. Timers,
newly queued uploads and network reports wake the run by events of their own.

Proved here: while the run has no read to make and no change to hear of, every
queued upload that is due is in flight or taken to start
(`due_upload_is_taken`), so no due upload waits for another upload to end
before the run reads it (`refused_while_another_runs`). -/

namespace CovenIO.UploadRun

structure Run where
  /-- The changes made so far. -/
  changes : Nat
  /-- A change the run has not heard of yet. -/
  unheard : Bool
  /-- Something may have made more uploads due since the last read. -/
  stale : Bool
  queued : Nat → Bool
  /-- For an upload that a failure a person clears holds, the changes made
  before its failed attempt began. -/
  held : Nat → Option Nat
  /-- For an upload in flight, the changes made as the run started it. -/
  started : Nat → Option Nat
  /-- Taken by the last read and not started yet. -/
  taken : Nat → Bool

/-- No failure holds the upload, or a change came since the failed attempt
began. -/
def Run.due (s : Run) (u : Nat) : Bool := s.held u != some s.changes

inductive Event
  | change
  /-- The run hears of a change. -/
  | hear
  | read
  | start (u : Nat)
  /-- The attempt stores its file. -/
  | store (u : Nat)
  /-- The attempt fails on what a person clears. It began after `seen`
  changes. -/
  | refuse (u seen : Nat)

def set {α : Type} (f : Nat → α) (u : Nat) (x : α) : Nat → α :=
  fun v => if v = u then x else f v

def step (s : Run) : Event → Option Run
  | .change => some { s with changes := s.changes + 1, unheard := true }
  | .hear => if s.unheard = true then
      some { s with unheard := false, stale := true } else none
  | .read => if s.stale = true then
      some { s with stale := false,
                    taken := fun u => s.queued u && s.due u && (s.started u).isNone }
    else none
  | .start u => if s.taken u = true ∧ s.started u = none then
      some { s with taken := set s.taken u false,
                    started := set s.started u (some s.changes) }
    else none
  | .store u => if s.started u ≠ none then
      some { s with queued := set s.queued u false, started := set s.started u none }
    else none
  | .refuse u seen => (s.started u).bind fun c =>
      if c ≤ seen ∧ seen ≤ s.changes then
        some { s with held := set s.held u (some seen),
                      started := set s.started u none,
                      stale := s.stale || c != s.changes }
      else none

def run (s : Run) : List Event → Option Run
  | [] => some s
  | e :: es => (step s e).bind fun next => run next es

/-- A run begins with a read to make. -/
def initial (queued : Nat → Bool) : Run :=
  ⟨0, false, true, queued, fun _ => none, fun _ => none, fun _ => false⟩

/-- With no read to make and no change to hear of, every due upload is taken or
in flight. -/
def Covered (s : Run) : Prop :=
  s.stale = false → s.unheard = false → ∀ u, s.queued u = true → s.due u = true →
    s.taken u = true ∨ s.started u ≠ none

theorem covered_step {s t : Run} {e : Event} (covered : Covered s)
    (h : step s e = some t) : Covered t := by
  cases e with
  | change => simp [step] at h; subst h; intro _ unheard; simp at unheard
  | hear =>
      simp [step] at h; obtain ⟨_, rfl⟩ := h
      intro stale; simp at stale
  | read =>
      simp [step] at h; obtain ⟨_, rfl⟩ := h
      intro _ _ u queued due
      cases flight : s.started u with
      | none =>
          simp [Run.due] at queued due
          exact Or.inl (by simp [Run.due, queued, due, flight])
      | some c => exact Or.inr (by simp [flight])
  | start v =>
      simp [step] at h; obtain ⟨_, rfl⟩ := h
      intro stale unheard u queued due
      by_cases same : u = v
      · exact Or.inr (by simp [set, same])
      · simpa [set, same] using covered stale unheard u queued due
  | store v =>
      simp [step] at h; obtain ⟨_, rfl⟩ := h
      intro stale unheard u queued due
      by_cases same : u = v
      · simp [set, same] at queued
      · simp [set, same] at queued
        simpa [set, same] using covered stale unheard u queued due
  | refuse v seen =>
      simp only [step, Option.bind_eq_some_iff] at h
      obtain ⟨c, _, h⟩ := h
      split at h
      · rename_i within
        simp at h; subst h
        intro stale unheard u queued due
        simp at stale
        by_cases same : u = v
        · have now : seen = s.changes := by omega
          simp [Run.due, set, same, now] at due
        · simp [Run.due, set, same] at due
          simpa [set, same] using
            covered stale.1 unheard u queued (by simpa [Run.due] using due)
      · simp at h

theorem covered_run {s t : Run} {es : List Event} (covered : Covered s)
    (h : run s es = some t) : Covered t := by
  induction es generalizing s with
  | nil => simp [run] at h; subst h; exact covered
  | cons e es ih =>
      simp only [run, Option.bind_eq_some_iff] at h
      obtain ⟨next, first, rest⟩ := h
      exact ih (covered_step covered first) rest

theorem due_upload_is_taken {queued : Nat → Bool} {es : List Event} {s : Run}
    (h : run (initial queued) es = some s) (stale : s.stale = false)
    (heard : s.unheard = false) (u : Nat) (waiting : s.queued u = true)
    (due : s.due u = true) : s.taken u = true ∨ s.started u ≠ none :=
  covered_run (s := initial queued) (by intro stale; simp [initial] at stale) h
    stale heard u waiting due

/-- Ana gives her laptop a new key while two photos upload, and the run reads
the queue with both in flight. The old key's refusal of the first arrives after
that read: the run reads again and takes the first photo, the second still in
flight. -/
theorem refused_while_another_runs :
    ((run (initial fun u => u < 2)
        [.read, .start 0, .start 1, .change, .hear, .read, .refuse 0 0, .read]).map
      fun s => (s.taken 0, s.started 1)) = some (true, some 0) := by
  decide

end CovenIO.UploadRun
