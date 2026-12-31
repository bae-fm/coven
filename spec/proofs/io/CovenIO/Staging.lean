/-! How a device stages a snapshot's records on several threads (§16.2), as
`SnapshotStaging::stage` does.

A snapshot's body is a stream of frames. A frame decodes by its place in the
stream, which says which section it must be of, and its record must follow the
one before it in its section's order (`stage`). A batch of frames is cut into
runs, and threads decode the runs apart from each other: each knows how many
frames come before its run and not what the last of them is (`stage` with no
record before it). The one thread that writes takes the runs in the stream's
order, and compares the first record of each with the last one before it
(`join`, `stageRuns`).

A batch commits whole or not at all, and a fault ends the staging
(`stageBatches`). So a staging ends with the records of the batches before the
fault, and with that fault.

Proved here: runs decoded apart stage what one thread stages, and fail with the
fault that comes first in the stream (`runs_stage_as_one`), however a batch was
cut (`cut_changes_nothing`). So what a staging holds when it ends, and why it
ended, depend on its batches alone (`staging_judges_the_bytes`), which is what
comparing two stagings of one snapshot needs (`Reread.refusal_judges_stored`).
Reported as soon as a thread finds one, a fault depends on which thread is first
(`first_found_depends_on_timing`). A fault that keeps the runs of its batch
written before it leaves records that depend on the cut
(`kept_runs_depend_on_the_cut`). -/

namespace CovenIO.Staging

variable {Frame Record Fault : Type}

/-- The checks of a body: what the frame at a place decodes to, whether a record
may follow another, and the fault of one that may not. -/
structure Checks (Frame Record Fault : Type) where
  decode : Nat → Frame → Except Fault Record
  follows : Record → Record → Bool
  outOfOrder : Fault

/-- The records that passed, in order, and the fault that ended them. -/
abbrev Staged (Record Fault : Type) := List Record × Option Fault

/-- Whether `record` may come after `previous`; a run's first record is
compared with none. -/
def Checks.ordered (c : Checks Frame Record Fault) (previous : Option Record)
    (record : Record) : Bool :=
  previous.all (c.follows · record)

/-- One thread decodes `frames`, the first of which is at `place`, after the
record `previous`. -/
def stage (c : Checks Frame Record Fault) : Nat → Option Record → List Frame →
    Staged Record Fault
  | _, _, [] => ([], none)
  | place, previous, frame :: rest =>
    match c.decode place frame with
    | .error fault => ([], some fault)
    | .ok record =>
      if c.ordered previous record then
        let (records, fault) := stage c (place + 1) (some record) rest
        (record :: records, fault)
      else ([], some c.outOfOrder)

/-- Put a run decoded apart after the record `previous`. -/
def join (c : Checks Frame Record Fault) (previous : Option Record)
    (run : Staged Record Fault) : Staged Record Fault :=
  match run.1 with
  | [] => run
  | first :: _ => if c.ordered previous first then run else ([], some c.outOfOrder)

/-- The writer takes `runs` in the stream's order, each decoded apart, and stops
at the first fault. -/
def stageRuns (c : Checks Frame Record Fault) : Nat → Option Record → List (List Frame) →
    Staged Record Fault
  | _, _, [] => ([], none)
  | place, previous, run :: rest =>
    match join c previous (stage c place none run) with
    | (records, some fault) => (records, some fault)
    | (records, none) =>
      let (more, fault) :=
        stageRuns c (place + run.length) (records.getLast?.or previous) rest
      (records ++ more, fault)

theorem run_apart (c : Checks Frame Record Fault) (place : Nat) (previous : Option Record)
    (run : List Frame) : join c previous (stage c place none run) = stage c place previous run := by
  cases run with
  | nil => rfl
  | cons frame rest =>
    simp only [stage]
    cases c.decode place frame with
    | error fault => rfl
    | ok record =>
      by_cases ordered : c.ordered previous record <;>
        simp [join, ordered, Checks.ordered.eq_def c none]

/-- Decoding goes on after `front` as it would have in one go. -/
theorem stage_append (c : Checks Frame Record Fault) (front back : List Frame) :
    ∀ (place : Nat) (previous : Option Record),
      stage c place previous (front ++ back) =
        match stage c place previous front with
        | (records, some fault) => (records, some fault)
        | (records, none) =>
          let (more, fault) :=
            stage c (place + front.length) (records.getLast?.or previous) back
          (records ++ more, fault) := by
  induction front with
  | nil => intro place previous; simp [stage]
  | cons frame rest ih =>
    intro place previous
    simp only [List.cons_append, stage]
    cases c.decode place frame with
    | error fault => rfl
    | ok record =>
      by_cases ordered : c.ordered previous record
      · simp only [ordered, ite_true, ih]
        rcases stage c (place + 1) (some record) rest with ⟨records, _ | fault⟩
        · have last : (record :: records).getLast?.or previous =
              records.getLast?.or (some record) := by
            cases records with
            | nil => rfl
            | cons head tail => simp [List.getLast?_cons]
          simp only [last, List.length_cons, Nat.add_assoc, Nat.add_comm 1, List.cons_append]
        · rfl
      · simp [ordered]

theorem runs_stage_as_one (c : Checks Frame Record Fault) (runs : List (List Frame)) :
    ∀ (place : Nat) (previous : Option Record),
      stageRuns c place previous runs = stage c place previous runs.flatten := by
  induction runs with
  | nil => intro place previous; rfl
  | cons run rest ih =>
    intro place previous
    simp only [stageRuns, run_apart, List.flatten_cons, stage_append, ih]

theorem cut_changes_nothing (c : Checks Frame Record Fault) (place : Nat)
    (previous : Option Record) (one other : List (List Frame))
    (same : one.flatten = other.flatten) :
    stageRuns c place previous one = stageRuns c place previous other := by
  rw [runs_stage_as_one, runs_stage_as_one, same]

/-- Stage batches one after another, each cut into runs, onto the records
`kept`: a batch with a fault keeps none of its own. -/
def stageBatches (c : Checks Frame Record Fault) (place : Nat) (kept : List Record) :
    List (List (List Frame)) → Staged Record Fault
  | [] => (kept, none)
  | batch :: rest =>
    match stageRuns c place kept.getLast? batch with
    | (_, some fault) => (kept, some fault)
    | (records, none) => stageBatches c (place + batch.flatten.length) (kept ++ records) rest

theorem staging_judges_the_bytes (c : Checks Frame Record Fault) :
    ∀ (one other : List (List (List Frame))) (place : Nat) (kept : List Record),
      one.map List.flatten = other.map List.flatten →
        stageBatches c place kept one = stageBatches c place kept other := by
  intro one
  induction one with
  | nil =>
    intro other place kept same
    cases other with
    | nil => rfl
    | cons batch rest => simp at same
  | cons batch rest ih =>
    intro other place kept same
    cases other with
    | nil => simp at same
    | cons batch' rest' =>
      simp only [List.map_cons, List.cons.injEq] at same
      simp only [stageBatches, cut_changes_nothing c place kept.getLast? batch batch' same.1,
        same.1]
      split
      · rfl
      · exact ih rest' _ _ same.2

/-! Two shapes that fail. A frame here is a number that must grow, and the
frames 0 and 1 don't decode, each with a fault of its own. -/

def numbers : Checks Nat Nat Nat where
  decode _ frame := if frame < 2 then .error frame else .ok frame
  follows a b := a < b
  outOfOrder := 2

/-- Report the first fault that a thread finds: `finished` is the order in which
the threads finish the runs. -/
def firstFound (finished : List (List Nat)) : Option Nat :=
  finished.findSome? fun run => (stage numbers 0 none run).2

theorem first_found_depends_on_timing :
    firstFound [[5, 0], [6, 1]] = some 0 ∧ firstFound [[6, 1], [5, 0]] = some 1 := by
  decide

/-- Keep the whole runs of a batch that were written before its fault. -/
def keptRuns : List (List Nat) → List Nat
  | [] => []
  | run :: rest =>
    match stage numbers 0 none run with
    | (_, some _) => []
    | (records, none) => records ++ keptRuns rest

theorem kept_runs_depend_on_the_cut :
    keptRuns [[5], [6, 0]] = [5] ∧ keptRuns [[5, 6], [0]] = [5, 6] := by
  decide

end CovenIO.Staging
