import CovenIO.Storage
import CovenIO.SyncState
import CovenStorage.Files

namespace CovenIO.Downloads

/-- How a provider failure clears (E5). -/
inductive Clears where
  | byItself | byPerson | never
  deriving DecidableEq, Repr

/-- Provider failures use the shared three classes (§17.9; Rust `storage_clears`). -/
inductive Reason where
  | noStorage | network
  /-- This device's disk, its database or coven itself failed. -/
  | failed (failure : SyncState.Local)
  | storage (clears : Clears)
  | unavailable (reason : CovenStorage.Files.MissingReason)
  | key (parent : Path)
  | authentication | contentHash
  /-- The stored file needs a newer app or coven. -/
  | update
  deriving DecidableEq, Repr

/-- Whether trying a failed download again can clear its failure with nobody
acting (§17.8; Rust `PendingRecord::retry` for `PendingSubject::Download`): a
request that got no answer, a provider failure that clears by itself, a wait
for a key, a failed database or key store, coven shutting down, a bug in coven,
a disk failure that the next three don't name, and an original that the
computer keeping the store can't read yet. The download then waits for its next
try. Any other failure ends it as failed until the app retries it: a full disk,
a folder or file that the system refuses, a file too large for the volume,
failed cryptographic work, failed operation state, no access, no storage, a
file gone from storage, and bytes that don't check out. -/
def clearsByItself : Reason → Bool
  | .network | .storage .byItself | .key _ | .unavailable (.original _) => true
  | .failed l =>
      match l with
      | .database | .diskOther | .keyCustody | .shutdown | .bug => true
      | .diskFull | .diskDenied | .fileTooLarge | .crypto | .operation => false
  | .storage .byPerson | .storage .never | .noStorage | .unavailable .lost
  | .unavailable (.source _) | .authentication | .contentHash | .update => false

/-- Before decrypting the row there is a pending write/snapshot subject, no
fabricated file reference. Acquiring its key opens the retained row bytes. -/
inductive Subject where
  | encryptedRow (parent : Path)
  | file (reference : CovenStorage.Files.Reference)
  deriving DecidableEq, Repr

def first : List (Except Reason Unit) → Option Reason
  | [] => none
  | .error r :: _ => some r
  | .ok _ :: rest => first rest

theorem first_unmet (passed : List Unit) (reason : Reason) (rest : List (Except Reason Unit)) :
    first (passed.map Except.ok ++ .error reason :: rest) = some reason := by
  induction passed with
  | nil => rfl
  | cons u us ih => simpa [first] using ih

structure Range where
  index : Nat
  bytes : Bytes
  deriving DecidableEq, Repr

/-- One stored file on this device: the verified ranges the cache keeps, whether
they are the whole file, whether it is pinned, and what the last run of a pin of
it failed on. -/
structure State where
  ranges : List Range
  whole : Bool
  pinned : Bool
  pending : Option Reason
  deriving DecidableEq, Repr

/-- A file the cache has nothing of and no pin failed for. -/
def State.new : State := ⟨[], false, false, none⟩

def progress (s : State) : Nat := (s.ranges.map (fun r => r.bytes.length)).sum

/-- A local map has exactly one current record per fixed subject (§19.1, E5).
No reader keeps a parallel progress or pending state. -/
abbrev Database := Subject → State
def pendingAt (db : Database) (s : Subject) : Option Reason := (db s).pending

def publish (db : Database) (subject : Subject) (state : State) : Database :=
  fun s => if s = subject then state else db s

theorem pending_replaced (db : Database) (subject : Subject) (state : State) :
    pendingAt (publish db subject state) subject = state.pending := by
  simp [pendingAt, publish]

/-- These outcomes come from the real provider, cryptographic reader and
local transaction. The model does not implement those boundaries. Checks
are in processing order; only a fully successful range reaches commit. A
failed pin records its first unmet condition; a failed read returns it to
its caller and leaves the state as it was. A pin's attempt is one run of its
download (§17.8): it assembles and checks the whole file apart from the cache,
so the cache keeps nothing of it, and the write that ends the download pins it
(`commitPin`). -/
structure Attempt where
  path : Path
  fetched : Except Reason Unit
  authenticated : Bool
  hashMatches : Bool
  disk : Except SyncState.Local Unit
  databaseCommitted : Bool
  range : Range
  chunks : Nat
  last : Bool
  pin : Bool
  deriving Repr

def Attempt.checks (a : Attempt) : List (Except Reason Unit) :=
  [a.fetched,
   if a.authenticated then .ok () else .error .authentication,
   if !a.last || a.hashMatches then .ok () else .error .contentHash,
   a.disk.mapError .failed,
   if a.databaseCommitted then .ok () else .error (.failed .database)]

/-- A read's verified range, kept as it commits. A read records nothing and
settles nothing: what a download waits for is the download's (§17.7). -/
def readCommit (s : State) (attempt : Attempt) : State :=
  let retained := if attempt.range.index ∈ s.ranges.map Range.index then s.ranges
    else s.ranges ++ [attempt.range]
  { s with
    ranges := retained
    whole := s.whole || (attempt.last &&
      (List.range attempt.chunks).all (fun index => index ∈ retained.map Range.index)) }

def apply (s : State) (attempt : Attempt) : State :=
  match first attempt.checks with
  | some reason => if attempt.pin then { s with pending := some reason } else s
  | none => if attempt.pin then s else readCommit s attempt

/-- §17.8: the write that ends a pin keeps the whole file that its runs
assembled, pinned, and with it goes what the last run failed on. -/
def commitPin (s : State) (whole : List Range) : State :=
  { s with ranges := whole, whole := true, pinned := true, pending := none }

/-- §17.8: one write ends a download. It pins each of its files, or, when a
record no longer names one of the files' stored bytes, none of them. -/
def commitGroup (files : List (State × List Range)) (named : Bool) : List State :=
  if named then files.map fun (s, whole) => commitPin s whole else files.map Prod.fst

/-- A pin's run pins nothing and the cache keeps nothing of it, whatever its
outcome: kept bytes and the pin come only from the write that ends it. -/
theorem run_pins_nothing (s : State) (attempt : Attempt) (pin : attempt.pin = true) :
    (apply s attempt).ranges = s.ranges ∧ (apply s attempt).pinned = s.pinned := by
  cases hf : first attempt.checks <;> simp [apply, hf, pin]

/-- The write keeps the whole file pinned, and nothing is pending for it. -/
theorem commit_pins (s : State) (whole : List Range) :
    (commitPin s whole).pinned = true ∧ (commitPin s whole).ranges = whole ∧
      (commitPin s whole).pending = none := by
  simp [commitPin]

/-- **A download ends whole.** Its write pins each of its files or changes none
of them. -/
theorem group_ends_whole (files : List (State × List Range)) (named : Bool) :
    (∀ s ∈ commitGroup files named, s.pinned = true) ∨
      commitGroup files named = files.map Prod.fst := by
  cases named
  · exact .inr rfl
  · refine .inl fun s mem => ?_
    simp only [commitGroup, ↓reduceIte, List.mem_map] at mem
    obtain ⟨file, _, rfl⟩ := mem
    rfl

theorem failure_atomic (s : State) (attempt : Attempt) (reason : Reason)
    (failed : first attempt.checks = some reason) (pin : attempt.pin = true) :
    (apply s attempt).ranges = s.ranges ∧ progress (apply s attempt) = progress s ∧
    (apply s attempt).pending = some reason ∧ (apply s attempt).pinned = s.pinned ∧
    (apply s attempt).whole = s.whole := by
  simp [apply, failed, pin, progress]

/-- §17.7: a read's failure goes to its caller only. Nothing is pending after
it that was not pending before: no record names work nothing will finish. -/
theorem failed_read_records_nothing (s : State) (attempt : Attempt) (reason : Reason)
    (failed : first attempt.checks = some reason) (read : attempt.pin = false) :
    apply s attempt = s := by
  simp [apply, failed, read]

/-- §17.7: a read leaves what a download waits for as it was, also one that
finds the file whole. -/
theorem read_keeps_pending (s : State) (attempt : Attempt) (read : attempt.pin = false) :
    (apply s attempt).pending = s.pending := by
  cases hf : first attempt.checks <;> simp [apply, hf, read, readCommit]

theorem progress_never_decreases (s : State) (attempt : Attempt) :
    progress s ≤ progress (apply s attempt) := by
  cases hf : first attempt.checks <;> cases hp : attempt.pin <;>
    simp [apply, hf, hp, progress, readCommit]
  split <;> simp [List.map_append, List.sum_append]

theorem committed_ranges_unique (s : State) (attempt : Attempt)
    (unique : (s.ranges.map Range.index).Nodup) :
    ((apply s attempt).ranges.map Range.index).Nodup := by
  cases hf : first attempt.checks <;> cases hp : attempt.pin <;>
    simp only [apply, hf, hp, Bool.false_eq_true, ↓reduceIte] <;> try exact unique
  by_cases present : attempt.range.index ∈ s.ranges.map Range.index
  · simpa [readCommit, present] using unique
  · simp only [readCommit, present, ↓reduceIte]
    simpa [List.map_append, List.nodup_append] using And.intro unique present

/-- A file that an attempt makes whole has every range. -/
theorem completion_has_all_ranges (s : State) (attempt : Attempt)
    (incomplete : s.whole = false) (done : (apply s attempt).whole = true) :
    ∀ index, index < attempt.chunks → index ∈ (apply s attempt).ranges.map Range.index := by
  cases hf : first attempt.checks <;> cases hp : attempt.pin <;>
    simp only [apply, hf, hp, Bool.false_eq_true, ↓reduceIte] at done ⊢ <;>
    try simp [incomplete] at done
  simp only [readCommit, incomplete, Bool.false_or, Bool.and_eq_true] at done ⊢
  intro index bound
  exact of_decide_eq_true (List.all_eq_true.mp done.2 index (List.mem_range.mpr bound))

theorem committed_range_checked (a : Attempt) (success : first a.checks = none) :
    a.authenticated = true ∧ (a.last = true → a.hashMatches = true) ∧
      a.disk = .ok () ∧ a.databaseCommitted = true := by
  cases hf : a.fetched <;> cases ha : a.authenticated <;>
    cases hl : a.last <;> cases hh : a.hashMatches <;>
    cases hd : a.disk <;> cases hb : a.databaseCommitted <;>
    simp_all [Attempt.checks, first, Except.mapError]

/-- Eviction takes a range of an unpinned file. -/
def evict (s : State) (index : Nat) : State :=
  if s.pinned then s
  else { s with ranges := s.ranges.filter (fun r => r.index != index), whole := false }

/-- Whether a failed download runs again: by itself for a failure that clears by
itself, and for any other only once the app `asked`. -/
def runsAgain (s : State) (asked : Bool) : Bool :=
  match s.pending with
  | none => false
  | some reason => asked || clearsByItself reason

/-- A failure that clears by itself is tried again with nobody asking: a lost
connection never ends a download. -/
theorem runs_again_by_itself (s : State) (reason : Reason) (failed : s.pending = some reason)
    (clears : clearsByItself reason = true) : runsAgain s false = true := by
  simp [runsAgain, failed, clears]

theorem lost_connection_runs_again : clearsByItself .network = true := rfl

/-- §17.7: of the disk's failures, a download waits for the app exactly over a
full disk, a folder or file that the system refuses and a file too large for
the volume, which trying again can't change. -/
theorem disk_waits_for_the_app (l : SyncState.Local)
    (disk : l ∈ [.diskFull, .diskDenied, .fileTooLarge, .diskOther]) :
    clearsByItself (.failed l) = false ↔ l ≠ .diskOther := by
  cases l <;> simp_all [clearsByItself]

/-- Any other failure waits for the app, which can always retry it. -/
theorem waits_for_the_app (s : State) (reason : Reason) (failed : s.pending = some reason)
    (stays : clearsByItself reason = false) (asked : Bool) : runsAgain s asked = asked := by
  simp [runsAgain, failed, stays]

/-- §17.6, §17.8: a confirmed absence at the path a record's coordinates
name. Coordinates say cloud only once storage confirmed the bytes, so nothing
will bring them back on their own: the download fails until the app retries it. -/
def absence : Reason := .unavailable .lost

theorem absence_waits_for_the_app : clearsByItself absence = false := rfl

theorem eviction_keeps_pending (s : State) (index : Nat) :
    (evict s index).pending = s.pending := by
  cases h : s.pinned <;> simp [evict, h]

/-- Evicting a file that no download waits for downloads nothing. -/
theorem eviction_does_not_refill (s : State) (index : Nat) (asked : Bool)
    (settled : s.pending = none) : runsAgain (evict s index) asked = false := by
  simp [runsAgain, eviction_keeps_pending, settled]

def rowWait (parent : Path) : Subject × State :=
  (.encryptedRow parent, { State.new with pending := some (.key parent) })

theorem key_wait_names_parent (parent : Path) :
    (rowWait parent).1 = .encryptedRow parent ∧ (rowWait parent).2.pending = some (.key parent) :=
  ⟨rfl, rfl⟩

/-! ## The queue (§17.8) -/

/-- One download in the queue, as the worker judges it. -/
structure Queued where
  /-- It failed for what only the app's retry clears. -/
  failed : Bool
  /-- The app's pause, a metered network or a self-replacement holds it. -/
  held : Bool
  /-- Its turn to try has come: it waits for nothing. -/
  due : Bool
  /-- It waits because its last try got no answer from storage (`Wait.retry`). -/
  unanswered : Bool
  deriving DecidableEq, Repr

/-- What a download waits for after a try that failed and can clear by itself
(Rust `download_failed`). -/
inductive Wait where
  /-- Its next try, `unanswered` when storage gave no answer. -/
  | retry (unanswered : Bool)
  /-- An original that the computer keeping the store can't read. -/
  | original
  deriving DecidableEq, Repr

/-- What a download that waited for `before`, if for anything, waits for after a
try failed with `reason`. -/
def waitAfter (before : Option Wait) : Reason → Wait
  | .unavailable (.original _) => .original
  | .network => if before = some .original then .original else .retry true
  | _ => .retry false

/-- A try that gets no answer says nothing of the original that a download waits
for, so it goes on waiting for that original. -/
theorem no_answer_keeps_the_original : waitAfter (some .original) .network = .original := by
  simp [waitAfter]

/-- The place of the download that runs next, in the order the app asked. -/
def next : List Queued → Option Nat
  | [] => none
  | d :: rest =>
      if d.failed || d.held then (next rest).map (· + 1)
      else if d.due then some 0
      else if d.unanswered then none
      else (next rest).map (· + 1)

/-- One that waits because nothing answered holds those behind it, which would
meet the same. -/
theorem unanswered_holds_the_rest (d : Queued) (rest : List Queued)
    (waits : d.due = false) (live : d.failed = false) (free : d.held = false)
    (unanswered : d.unanswered = true) : next (d :: rest) = none := by
  simp [next, waits, live, free, unanswered]

/-- One that waits after storage answered lets those behind it go on. -/
theorem answered_lets_the_rest_go_on (d : Queued) (rest : List Queued)
    (waits : d.due = false) (answered : d.unanswered = false) :
    next (d :: rest) = (next rest).map (· + 1) := by
  simp [next, waits, answered]

/-- What runs next has not failed, is held by nothing and is due. -/
theorem next_is_ready (queue : List Queued) (place : Nat) (h : next queue = some place) :
    ∃ d, queue[place]? = some d ∧ d.failed = false ∧ d.held = false ∧ d.due = true := by
  induction queue generalizing place with
  | nil => simp [next] at h
  | cons d rest ih =>
      have behind (h : (next rest).map (· + 1) = some place) :
          ∃ d', (d :: rest)[place]? = some d' ∧ d'.failed = false ∧ d'.held = false ∧
            d'.due = true := by
        obtain ⟨p, found, rfl⟩ := Option.map_eq_some_iff.mp h
        simpa using ih p found
      cases hf : d.failed <;> cases hh : d.held <;> cases hd : d.due <;>
        cases hu : d.unanswered <;> simp [next, hf, hh, hd, hu] at h <;>
        first
        | (exact behind (by simpa using h))
        | (subst h; exact ⟨d, rfl, hf, hh, hd⟩)

end CovenIO.Downloads
