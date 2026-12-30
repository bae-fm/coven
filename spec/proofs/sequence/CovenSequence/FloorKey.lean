/-!
# The store key of a floor and of the snapshot it names

A new device looks for one store key: its scan ends once a copy gives it one, and
a floor captures the copies of its own sealing key (`JoinScan.capture`). So the
floor's key has to open the store snapshot that the floor names: the slot of its
announcement and its body (coven.md §16.4).

The store's key is replaced while a snapshot waits in between: after its body is
sealed, or after it is announced. Two rules keep one key throughout. A device
takes a store snapshot again when its body has another key than the announcement
would get (`Policy.recapture`), and writes no floor whose store snapshot has
another key than the floor would get (`Policy.floorWaits`). The current floor
stays, with its copies and the slots it keeps, until a store snapshot has the new
key.

A removed member can have the newest key while an older one is unexposed: a copy
to them can land before their removal and the key's entry after another
replacement. A body can't have the newest key then, and no other key opens the
slot and the floor. So a device takes no store snapshot until the key is replaced
again (`Policy.captureWaits`).

A circle's announcement and body need neither rule. The store snapshot's history
has a copy of each older store key and of each circle key.
-/
namespace CovenSequence.FloorKey

/-- An announced store snapshot: the key of its body and of its slot. -/
structure Announced where
  body : Nat
  slot : Nat
  deriving DecidableEq

structure Floor where
  /-- The key that seals the floor, whose copies it carries. -/
  key : Nat
  store : Announced
  deriving DecidableEq

structure State where
  /-- The newest store key, which seals a new slot or floor. -/
  current : Nat
  /-- The newest store key that no removed member has, which seals new bodies. -/
  sending : Option Nat
  /-- The key of a store snapshot's body that waits for its announcement. -/
  sealed : Option Nat
  /-- The newest announced store snapshot. -/
  announced : Option Announced
  floor : Option Floor
  deriving DecidableEq

inductive Step where
  /-- An entry replaces the store's key with one that no removed member has. -/
  | rotate (key : Nat)
  /-- A removed member has the newest key, or an entry introduces one that they
  have. `older` is the newest key that they don't have. -/
  | expose (key : Nat) (older : Option Nat)
  | capture
  | announce
  /-- A retention pass that finds something new to name. -/
  | floor

/-- The three rules. coven has each. -/
structure Policy where
  recapture : Bool
  floorWaits : Bool
  captureWaits : Bool

def coven : Policy := ⟨true, true, true⟩

def step (policy : Policy) (s : State) : Step → State
  | .rotate key => { s with current := key, sending := some key }
  | .expose key older => { s with current := key, sending := older }
  | .capture =>
    if policy.captureWaits && s.sending != some s.current then s
    else { s with sealed := s.sending }
  | .announce =>
    match s.sealed with
    | none => s
    | some body =>
      if policy.recapture && body != s.current then { s with sealed := none }
      else { s with sealed := none, announced := some ⟨body, s.current⟩ }
  | .floor =>
    match s.announced with
    | none => s
    | some store =>
      if policy.floorWaits && store.slot != s.current then s
      else { s with floor := some ⟨s.current, store⟩ }

def run (policy : Policy) (s : State) (steps : List Step) : State :=
  steps.foldl (step policy) s

/-- A new store: one key, and no snapshot or floor. -/
def start (key : Nat) : State := ⟨key, some key, none, none, none⟩

/-- The key that the floor's copies give a device opens the store snapshot. -/
def Floor.Opens (floor : Floor) : Prop :=
  floor.store.slot = floor.key ∧ floor.store.body = floor.key

instance (floor : Floor) : Decidable floor.Opens := by unfold Floor.Opens; infer_instance

structure OneKey (s : State) : Prop where
  announced : ∀ store, s.announced = some store → store.body = store.slot
  floor : ∀ floor, s.floor = some floor → floor.Opens

theorem step_oneKey (s : State) (one : OneKey s) (next : Step) :
    OneKey (step coven s next) := by
  cases next with
  | rotate key => exact ⟨one.announced, one.floor⟩
  | expose key older => exact ⟨one.announced, one.floor⟩
  | capture =>
    simp only [step]
    split
    · exact one
    · exact ⟨one.announced, one.floor⟩
  | announce =>
    simp only [step]
    split
    · exact one
    · next body _ =>
      by_cases same : body = s.current
      · simp only [coven, same, bne_self_eq_false, Bool.and_false, Bool.false_eq_true, ↓reduceIte]
        exact ⟨fun store h => by cases h; rfl, one.floor⟩
      · simp only [coven, Bool.true_and, bne_iff_ne, ne_eq, same, not_false_eq_true, ↓reduceIte]
        exact ⟨one.announced, one.floor⟩
  | floor =>
    simp only [step]
    split
    · exact one
    · next store named =>
      by_cases same : store.slot = s.current
      · simp only [coven, same, bne_self_eq_false, Bool.and_false, Bool.false_eq_true, ↓reduceIte]
        refine ⟨one.announced, fun floor h => ?_⟩
        cases h
        exact ⟨same, (one.announced store named).trans same⟩
      · simp only [coven, Bool.true_and, bne_iff_ne, ne_eq, same, not_false_eq_true, ↓reduceIte]
        exact one

/-- **The key that the scan finds opens the store snapshot**, whenever the
store's key was replaced, or a removed member got it, before the floor was
written. -/
theorem scanned_key_opens_start (key : Nat) (steps : List Step) (floor : Floor)
    (written : (run coven (start key) steps).floor = some floor) : floor.Opens := by
  have all : ∀ (steps : List Step) (s : State), OneKey s → OneKey (run coven s steps) := by
    intro steps
    induction steps with
    | nil => exact fun _ one => one
    | cons next rest ih => exact fun s one => ih (step coven s next) (step_oneKey s one next)
  exact (all steps (start key) ⟨by simp [start], by simp [start]⟩).floor floor written

/-- While a removed member has the newest key, a device takes no store snapshot. -/
theorem capture_waits (s : State) (exposed : s.sending ≠ some s.current) :
    step coven s .capture = s := by
  simp [step, coven, exposed]

/-- A store snapshot taken after the next replacement lets the floor move on. -/
theorem floor_moves_on (s : State) (key : Nat) :
    (run coven s [.rotate key, .capture, .announce, .floor]).floor =
      some ⟨key, ⟨key, key⟩⟩ := by
  simp [run, step, coven]

/-- **Counterexample: a floor that doesn't wait.** The store's key is replaced
after a store snapshot, and a circle's newer snapshot gives a pass something to
name. The floor has copies of key 2 alone, and the store snapshot has key 1. -/
theorem floor_under_new_key_strands :
    ∃ floor, (run { coven with floorWaits := false } (start 1)
      [.capture, .announce, .rotate 2, .floor]).floor = some floor ∧ ¬ floor.Opens :=
  ⟨⟨2, ⟨1, 1⟩⟩, by decide, by decide⟩

/-- **Counterexample: an uploaded body announced under the new key.** The floor
and the announcement have key 2, and the body has key 1. -/
theorem old_body_strands :
    ∃ floor, (run { coven with recapture := false } (start 1)
      [.capture, .rotate 2, .announce, .floor]).floor = some floor ∧ ¬ floor.Opens :=
  ⟨⟨2, ⟨1, 2⟩⟩, by decide, by decide⟩

/-- **Counterexample: a device that takes the snapshot under an older key.** It
finds that the body lacks the announcement's key, deletes it, and is where it
was, so it uploads the same snapshot again without end. -/
theorem older_key_never_announces (s : State) (older : Nat) (exposed : s.sending = some older)
    (other : older ≠ s.current) (waits : s.sealed = none) :
    run { coven with captureWaits := false } s [.capture, .announce] = s := by
  cases s
  simp_all [run, step, coven]

end CovenSequence.FloorKey
