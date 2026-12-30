/-!
# A pass goes on past an audience it can't rebuild (§18.3)

A pass takes the audiences that wait for their data in order, and rebuilds or
loads each. A failure about one audience, a missing key, a missing object or a
refused one, is kept for that audience, and the pass goes on. A later pass
tries the audience again once what its attempt would read changes, or once the
failure's own condition ends: the key arrived, the wait for the missing object
ended, or another build of coven opened the store.

Audiences can start from the same object of the store. The pass reads a
damaged or missing one once: each later audience that starts from it is kept
back unread.

`others_decide_nothing`: what a pass does with an audience is what a pass over
that audience alone does with it. `shared_read_once`: a pass reads a bad object
of the store once. `due_iff` and `kept_back_reads_nothing`: when an audience is
tried again, and that it costs no read until then. `synced_keeps_none`: a pass
that ends synced keeps no audience back.
`stopping_at_first_failure_keeps_others_waiting` is the counterexample for
ending the pass at the first failure.
-/
namespace CovenSequence.RebuildFailure

/-- A failure about one audience. -/
inductive Failure
  /-- A key this device holds no copy of. -/
  | key (key : Nat)
  /-- An object that storage doesn't have. -/
  | missing (object : Nat)
  /-- An object that failed its checks. -/
  | refused (object : Nat)
  deriving DecidableEq

/-- What a pass keeps of an audience's failure. `read` names what the attempt
read, its starts and the newest floor; `build` the build of coven that made it;
`ends` when the wait for a missing object ends. -/
structure Kept where
  failure : Failure
  read : Nat
  build : Nat
  ends : Nat
  deriving DecidableEq

/-- What a pass knows with no request: the keys in the ring, its build of coven
and the time. -/
structure Now where
  ring : Nat → Bool
  build : Nat
  time : Nat

/-- Whether a kept audience is tried again, when its attempt would now read
`read`. -/
def due (kept : Kept) (now : Now) (read : Nat) : Bool :=
  decide (kept.read ≠ read) ||
    match kept.failure with
    | .key k => now.ring k
    | .missing _ => decide (kept.ends ≤ now.time)
    | .refused _ => decide (kept.build ≠ now.build)

/-- How an attempt at one audience ends. -/
inductive Outcome
  | loads
  | fails (failure : Failure)
  /-- A newer floor took what the attempt was reading: the next pass reads
  from that floor. -/
  | floorMoved
  /-- A failure each other step would meet, such as storage that can't be
  reached: the pass ends. -/
  | stops
  deriving DecidableEq

/-- One audience that waits. -/
structure Audience where
  kept : Option Kept
  /-- What its attempt would read now, by the applied history. -/
  read : Nat
  /-- The store's objects its attempt starts from, in the order it reads
  them. -/
  starts : List Nat
  /-- How its attempt ends once those have been read. -/
  own : Outcome

/-- What a pass does with one audience. -/
inductive Result
  | loaded
  /-- Its attempt failed, or would read an object the pass found bad. -/
  | failed (kept : Kept)
  /-- The pass left it as it was. -/
  | unchanged (kept : Option Kept)

/-- The failure the audience stays kept back for after the pass. -/
def Result.held : Result → Option Kept
  | .loaded => none
  | .failed kept => some kept
  | .unchanged kept => kept

/-- Which of the three the pass did. -/
inductive Kind
  | loaded
  | failed
  | unchanged
  deriving DecidableEq

def Result.kind : Result → Kind
  | .loaded => .loaded
  | .failed _ => .failed
  | .unchanged _ => .unchanged

/-- Whether the pass attempts `a`. -/
def trying (now : Now) (a : Audience) : Bool :=
  match a.kept with
  | none => true
  | some kept => due kept now a.read

/-- An attempt reads the store's objects first: the first bad one is its
failure. `store` says which failure reading an object of the store meets. -/
def attempt (store : Nat → Option Failure) (a : Audience) : Outcome :=
  match a.starts.findSome? store with
  | some failure => .fails failure
  | none => a.own

/-- The objects of the store an attempt reads: through the first bad one. -/
def readsOf (store : Nat → Option Failure) : List Nat → List Nat
  | [] => []
  | o :: os => o :: if (store o).isSome then [] else readsOf store os

/-- The failure of the first object `a` starts from that the pass found bad. -/
def foundBad (store : Nat → Option Failure) (bad : List Nat) (a : Audience) : Option Failure :=
  a.starts.findSome? fun o => if o ∈ bad then store o else none

/-- The failure of an audience, kept for `delay` if it is a missing object's. -/
def keep (now : Now) (delay : Nat) (a : Audience) (failure : Failure) : Result :=
  .failed ⟨failure, a.read, now.build, now.time + delay⟩

/-- A pass over `audiences`, having found the objects `bad` so far: what it does
with each, and the store's objects it reads. None when a failure ends it. -/
def pass (store : Nat → Option Failure) (now : Now) (delay : Nat) :
    List Nat → List Audience → Option (List Result × List Nat)
  | _, [] => some ([], [])
  | bad, a :: rest =>
    if trying now a then
      match foundBad store bad a with
      | some failure =>
        (pass store now delay bad rest).map fun r => (keep now delay a failure :: r.1, r.2)
      | none =>
        match attempt store a with
        | .loads =>
          (pass store now delay bad rest).map fun r =>
            (.loaded :: r.1, readsOf store a.starts ++ r.2)
        | .fails failure =>
          (pass store now delay (bad ++ (a.starts.find? fun o => (store o).isSome).toList) rest).map
            fun r => (keep now delay a failure :: r.1, readsOf store a.starts ++ r.2)
        | .floorMoved =>
          (pass store now delay bad rest).map fun r =>
            (.unchanged a.kept :: r.1, readsOf store a.starts ++ r.2)
        | .stops => none
    else
      (pass store now delay bad rest).map fun r => (.unchanged a.kept :: r.1, r.2)

/-- What a pass over `a` alone does with it. -/
def alone (store : Nat → Option Failure) (now : Now) (a : Audience) : Kind :=
  if trying now a then
    match attempt store a with
    | .loads => .loaded
    | .fails _ => .failed
    | .floorMoved | .stops => .unchanged
  else .unchanged

theorem foundBad_fails {store bad a failure} (found : foundBad store bad a = some failure) :
    ∃ f, attempt store a = .fails f := by
  obtain ⟨o, mem, hit⟩ := List.exists_of_findSome?_eq_some found
  have bad' : (store o).isSome := by
    split at hit
    · simp [hit]
    · cases hit
  have some' : (a.starts.findSome? store).isSome := by
    rw [List.findSome?_isSome_iff]
    exact ⟨o, mem, bad'⟩
  obtain ⟨f, hf⟩ := Option.isSome_iff_exists.mp some'
  exact ⟨f, by simp [attempt, hf]⟩

/-- **A failed audience changes no other's result.** What a pass that ends on
no failure does with each audience is what a pass over that audience alone
does, whatever the others met. -/
theorem others_decide_nothing (store : Nat → Option Failure) (now : Now) (delay : Nat)
    (bad : List Nat) (audiences : List Audience) (results : List Result) (reads : List Nat)
    (ran : pass store now delay bad audiences = some (results, reads)) :
    results.map Result.kind = audiences.map (alone store now) := by
  induction audiences generalizing bad results reads with
  | nil => simp [pass] at ran; simp [ran.1]
  | cons a rest ih =>
    simp only [pass] at ran
    split at ran
    · rename_i tried
      split at ran
      · rename_i failure found
        obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
        cases eq
        obtain ⟨f, hf⟩ := foundBad_fails found
        simp [keep, Result.kind, alone, tried, hf, ih _ _ _ next]
      · split at ran
        all_goals first
          | (rename_i outcome
             obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
             cases eq
             simp [keep, Result.kind, alone, tried, outcome, ih _ _ _ next])
          | cases ran
    · rename_i tried
      obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
      cases eq
      simp [Result.kind, alone, tried, ih _ _ _ next]

theorem count_readsOf (store : Nat → Option Failure) (o : Nat) (bad : (store o).isSome)
    (starts : List Nat) :
    (readsOf store starts).count o ≤ 1 ∧
      (o ∈ readsOf store starts → starts.find? (fun x => (store x).isSome) = some o) := by
  induction starts with
  | nil => simp [readsOf]
  | cons x xs ih =>
    by_cases hx : (store x).isSome
    · refine ⟨?_, ?_⟩
      · simp [readsOf, hx, List.count_cons]
        split <;> omega
      · intro mem
        simp [readsOf, hx] at mem
        simp [hx, mem]
    · have ne : x ≠ o := fun eq => hx (eq ▸ bad)
      refine ⟨?_, ?_⟩
      · simpa [readsOf, hx, List.count_cons, ne] using ih.1
      · intro mem
        simp [readsOf, hx, Ne.symm ne] at mem
        simpa [List.find?_cons, hx] using ih.2 mem

theorem unread_starts (store : Nat → Option Failure) (o : Nat) (isBad : (store o).isSome)
    (bad : List Nat) (known : o ∈ bad) (a : Audience) (found : foundBad store bad a = none) :
    o ∉ readsOf store a.starts := by
  intro read
  have mem : o ∈ a.starts :=
    List.mem_of_find?_eq_some ((count_readsOf store o isBad a.starts).2 read)
  have none' := List.findSome?_eq_none_iff.mp found o mem
  simp [known] at none'
  simp [none'] at isBad

/-- An object the pass has found bad is read by no later audience. -/
theorem found_is_not_read (store : Nat → Option Failure) (now : Now) (delay : Nat) (o : Nat)
    (isBad : (store o).isSome) (bad : List Nat) (known : o ∈ bad) (audiences : List Audience)
    (results : List Result) (reads : List Nat)
    (ran : pass store now delay bad audiences = some (results, reads)) : o ∉ reads := by
  induction audiences generalizing bad results reads with
  | nil => simp [pass] at ran; simp [ran.2]
  | cons a rest ih =>
    simp only [pass] at ran
    split at ran
    · split at ran
      · obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
        cases eq
        exact ih _ known _ _ next
      · rename_i found
        have unread := unread_starts store o isBad bad known a found
        split at ran
        all_goals first
          | (obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
             cases eq
             rw [List.mem_append, not_or]
             exact ⟨unread, ih _ (by simp [known]) _ _ next⟩)
          | cases ran
    · obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
      cases eq
      exact ih _ known _ _ next

/-- **A pass reads a bad object of the store once.** -/
theorem shared_read_once (store : Nat → Option Failure) (now : Now) (delay : Nat) (o : Nat)
    (isBad : (store o).isSome) (bad : List Nat) (audiences : List Audience)
    (results : List Result) (reads : List Nat)
    (ran : pass store now delay bad audiences = some (results, reads)) : reads.count o ≤ 1 := by
  induction audiences generalizing bad results reads with
  | nil => simp [pass] at ran; simp [ran.2]
  | cons a rest ih =>
    simp only [pass] at ran
    split at ran
    · split at ran
      · obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
        cases eq
        exact ih _ _ _ next
      · have once := count_readsOf store o isBad a.starts
        split at ran
        · rename_i outcome
          obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
          cases eq
          -- An audience that loaded read no bad object.
          have good : a.starts.findSome? store = none := by
            unfold attempt at outcome
            split at outcome
            · cases outcome
            · assumption
          have : o ∉ readsOf store a.starts := by
            intro read
            have mem := List.mem_of_find?_eq_some (once.2 read)
            rw [List.findSome?_eq_none_iff.mp good o mem] at isBad
            cases isBad
          rw [List.count_append, List.count_eq_zero.mpr this]
          simpa using ih _ _ _ next
        · obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
          cases eq
          rw [List.count_append]
          by_cases read : o ∈ readsOf store a.starts
          · have later := found_is_not_read store now delay o isBad _
              (by simp [once.2 read]) rest _ _ next
            rw [List.count_eq_zero.mpr later]
            simpa using once.1
          · rw [List.count_eq_zero.mpr read]
            simpa using ih _ _ _ next
        · rename_i outcome
          obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
          cases eq
          have good : a.starts.findSome? store = none := by
            unfold attempt at outcome
            split at outcome
            · cases outcome
            · assumption
          have : o ∉ readsOf store a.starts := by
            intro read
            have mem := List.mem_of_find?_eq_some (once.2 read)
            rw [List.findSome?_eq_none_iff.mp good o mem] at isBad
            cases isBad
          rw [List.count_append, List.count_eq_zero.mpr this]
          simpa using ih _ _ _ next
        · cases ran
    · obtain ⟨⟨rs, ds⟩, next, eq⟩ := Option.map_eq_some_iff.mp ran
      cases eq
      exact ih _ _ _ next

/-- **When a kept audience is tried again**: what it would read changed, its
key arrived, its missing object's wait ended, or another build runs. -/
theorem due_iff (kept : Kept) (now : Now) (read : Nat) :
    due kept now read = true ↔
      kept.read ≠ read ∨
        (∃ k, kept.failure = .key k ∧ now.ring k = true) ∨
        (∃ o, kept.failure = .missing o ∧ kept.ends ≤ now.time) ∨
        (∃ o, kept.failure = .refused o ∧ kept.build ≠ now.build) := by
  cases h : kept.failure <;> simp [due, h]

/-- A missing key is waited for by no timer and no new build. -/
theorem key_waits_for_the_key (kept : Kept) (k : Nat) (failure : kept.failure = .key k)
    (now : Now) (absent : now.ring k = false) : due kept now kept.read = false := by
  simp [due, failure, absent]

/-- **A kept audience costs no read until it is tried again.** -/
theorem kept_back_reads_nothing (store : Nat → Option Failure) (now : Now) (delay : Nat)
    (a : Audience) (kept : Kept) (keptBack : a.kept = some kept)
    (notDue : due kept now a.read = false) :
    pass store now delay [] [a] = some ([.unchanged (some kept)], []) := by
  simp [pass, trying, keptBack, notDue]

/-- Whether the pass ends synced: it keeps no audience back. -/
def synced (results : List Result) : Bool := results.all fun r => r.held.isNone

/-- **A pass that ends synced keeps no audience back.** -/
theorem synced_keeps_none (results : List Result) (ends : synced results = true) :
    ∀ r ∈ results, r.held = none := by
  intro r mem
  simpa [synced] using List.all_eq_true.mp ends r mem

theorem failed_is_not_synced (results : List Result) (kept : Kept)
    (mem : Result.failed kept ∈ results) : synced results = false := by
  cases ends : synced results
  · rfl
  · cases synced_keeps_none results ends _ mem

/-- The rule that ends the pass at the first failure: the audiences after it
stay as they were. -/
def stopping (store : Nat → Option Failure) (now : Now) (delay : Nat) :
    List Audience → List Result
  | [] => []
  | a :: rest =>
    match attempt store a with
    | .loads => .loaded :: stopping store now delay rest
    | .fails failure => keep now delay a failure :: rest.map fun a => .unchanged a.kept
    | _ => .unchanged a.kept :: stopping store now delay rest

/-- **Counterexample: end the pass at the first failure.** The second audience
would load, and stays waiting. -/
theorem stopping_at_first_failure_keeps_others_waiting :
    ∃ (first second : Audience) (now : Now),
      alone (fun _ => none) now second = .loaded ∧
        (stopping (fun _ => none) now 1 [first, second]).map Result.kind =
          [.failed, .unchanged] :=
  ⟨⟨none, 0, [], .fails (.refused 0)⟩, ⟨none, 0, [], .loads⟩, ⟨fun _ => false, 0, 0⟩,
    rfl, rfl⟩

end CovenSequence.RebuildFailure
