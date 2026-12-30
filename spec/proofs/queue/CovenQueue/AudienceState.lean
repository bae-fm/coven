/-!
# One audience's rows on one device

What a device holds of an audience, and the functions that change it: merging a
write's part (`applyPart`), a breaking migration (`convertRow`), a load
(`dated`) and forgetting (`forget`). `SharedLog` runs whole devices over one log
with them, and `OwnState` proves what they keep.

An audience has one row here, with three columns. `title` is what a breaking
migration rewrites, `color` is what it drops, and `note` is one it keeps.

For each audience a device has either the *shared* state, which every device
derives from the same slots, or its *own* one, which its breaking migration
made. A change that ends in an own state has a *pending* end, because the slot
it is dated at, that of the audience's raise, isn't known yet.
-/

namespace CovenQueue.SharedLog

/-- A write: its device and its number there. -/
structure WId where
  dev : Nat
  num : Nat
  deriving BEq, DecidableEq, ReflBEq, LawfulBEq, Hashable, Repr, Inhabited

inductive Col where | title | color | note
  deriving BEq, DecidableEq, ReflBEq, LawfulBEq, Hashable, Repr, Inhabited

/-- A value: the write that typed it, and the breaking version whose form it
has. -/
structure Val where
  typed : WId
  form : Nat := 1
  deriving BEq, DecidableEq, ReflBEq, LawfulBEq, Hashable, Repr, Inhabited

inductive Kind where | insert | update | delete
  deriving BEq, DecidableEq, ReflBEq, LawfulBEq, Hashable, Repr, Inhabited

/-- A write's change of an audience's row. `gen` is the row's generation as its
author showed it, and `srcs` are the writer of that generation and the setter
of each cell it replaced (§9.5). -/
structure Part where
  aud : Nat
  kind : Kind
  gen : Nat
  sets : List (Col × Val)
  srcs : List WId
  /-- The one of them that supplied the row's generation. -/
  made : Option WId := none
  deriving BEq, Hashable, Repr, Inhabited

structure Write where
  id : WId
  ts : Nat
  /-- The slot its author had read through. -/
  rt : Nat
  ver : Nat
  /-- A migration write, whose changes its slot doesn't carry (§18.4). -/
  marker : Bool := false
  parts : List Part
  /-- Not a fact that a device has: the write claims what no app writes. -/
  forged : Bool := false
  deriving BEq, Hashable, Repr, Inhabited

/-- Where a change stopped being current (§16.7). -/
inductive Stop where
  | current
  | at (slot : Nat)
  /-- It ended in an own state, whose raise hasn't landed. -/
  | pending
  deriving BEq, DecidableEq, ReflBEq, LawfulBEq, Hashable, Repr, Inhabited

/-- Whether a write that read through `rt` hadn't read this stop. -/
def Stop.unread (rt : Nat) : Stop → Bool
  | .at n => decide (rt < n)
  | .current | .pending => true

/-- What the model records of a change: its verdict and its stop (§9.5, §16.7). -/
structure Kept where
  w : WId
  accepted : Bool
  stop : Stop
  deriving BEq, DecidableEq, ReflBEq, LawfulBEq, Hashable, Repr, Inhabited

structure Cell where
  val : Val
  setter : WId
  ts : Nat
  deriving BEq, Hashable, Repr, Inhabited

/-- What an audience's row is, and the records kept of its changes. -/
structure AState where
  /-- The breaking version whose columns the row has. -/
  shape : Nat
  gen : Nat := 0
  supply : Option (WId × Nat) := none
  title : Option Cell := none
  color : Option Cell := none
  note : Option Cell := none
  kept : List Kept := []
  /-- The changes that didn't count. -/
  lost : List WId := []
  /-- Those of them that the log refused: a role or a dropped source did, and no
  `Drop` migration (§9.5). -/
  refused : List WId := []
  /-- Not a fact that a device has: the migration writes that changed the row. -/
  did : List WId := []
  /-- Not a fact that a device has: the writes, with their audience, whose
  values or changes a migration of the row read. -/
  read : List (Nat × WId) := []
  /-- Not a fact that a device has: each change this history accepted, whether
  its record is kept or forgotten. The promises are stated with it. -/
  accepted : List WId := []
  deriving BEq, Hashable, Repr, Inhabited

def AState.present (s : AState) : Bool := s.gen % 2 == 1

/-- The writes that hold something of the row: the one that supplied its
generation, and each cell's setter. -/
def AState.holders (s : AState) : List WId :=
  (s.supply.map (·.1)).toList ++ (s.title.map (·.setter)).toList ++
    (s.color.map (·.setter)).toList ++ (s.note.map (·.setter)).toList

/-- **The verdict on a source** (§9.5), for a write that had read through `rt`:
its change was accepted, and hadn't stopped within what the write had read. A
change with no record doesn't count. -/
def AState.counts (s : AState) (rt : Nat) (x : WId) : Bool :=
  s.kept.any fun k => k.w == x && k.accepted && k.stop.unread rt

/-- Keep a record of `w`'s change. A migration write has its record from the
migration on, before its slot. -/
def AState.record (s : AState) (w : WId) (ok : Bool) : AState :=
  { s with
    accepted := if ok then w :: s.accepted else s.accepted
    lost := if ok then s.lost else w :: s.lost
    kept := if s.kept.any (·.w == w) then s.kept else s.kept ++ [⟨w, ok, .current⟩] }

/-- Each change that no longer holds anything of the row stops at `e`.
`unlanded` are this device's migration writes that have no slot yet: they show
in its rows, and what hasn't landed can't stop. -/
def AState.close (s : AState) (e : Stop) (unlanded : List WId) : AState :=
  { s with kept := s.kept.map fun k =>
      if k.stop == .current && !s.holders.contains k.w && !unlanded.contains k.w then
        { k with stop := e } else k }

/-- The cell that `w` writes into column `c`, if it does. -/
def cellOf (sets : List (Col × Val)) (w : WId) (ts : Nat) (c : Col) : Option Cell :=
  (sets.find? (·.1 == c)).map fun x => ⟨x.2, w, ts⟩

/-- The later of two cells wins. -/
def newer : Option Cell → Option Cell → Option Cell
  | some o, some n => if o.ts ≤ n.ts then some n else some o
  | none, n => n
  | o, none => o

/-- The generation whose cells a change made at generation `g` writes. -/
def Kind.writes (k : Kind) (g : Nat) : Nat := if k == .insert then g + 1 else g

/-- Merge a change of kind `k`, made at generation `g`, into the row (§8). -/
def AState.merge (s : AState) (w : WId) (ts : Nat) (k : Kind) (g : Nat) (sets : List (Col × Val)) :
    AState :=
  let get := cellOf sets w ts
  if k != .update && decide (s.gen < g + 1) then
    -- a new generation: an insert's cells, and none after a delete
    let get c := if k == .insert then get c else none
    { s with gen := g + 1, supply := some (w, ts), title := get .title, color := get .color, note := get .note }
  else
    -- of two that make one generation, the earlier supplies it
    let supply := match s.supply with
      | some (x, t) => if k != .update && s.gen == g + 1 && decide (ts < t) then some (w, ts) else some (x, t)
      | none => none
    if k == .delete || k.writes g != s.gen then { s with supply } else
      { s with supply, title := newer s.title (get .title), color := newer s.color (get .color),
               note := newer s.note (get .note) }

/-- How a device reads a part (§18.5, §18.6). -/
inductive Reading where
  /-- In the row's columns, with the columns that the row doesn't have left out:
  a part at the row's version, or one that this device's migration read. -/
  | asWritten
  /-- What the converters make of it. -/
  | converted (sets : List (Col × Val))
  /-- A crossed migration drops it, or it is above a rebuild's version. -/
  | excluded
  deriving BEq, Repr

/-- **Merge `w`'s part `p`.** `rt` is what `w` had read of the shared state, and
`e` is where the changes that stop now are dated. -/
def AState.applyPart (s : AState) (w : Write) (p : Part) (read : Reading) (rt : Nat) (e : Stop)
    (unlanded : List WId) : AState :=
  match read with
  | .excluded => (s.record w.id false).close e unlanded
  | .asWritten | .converted _ =>
    if p.srcs.all (s.counts rt) then
      let sets := match read with
        | .converted sets => sets
        | _ => if s.shape == 1 then p.sets else p.sets.filter (·.1 != .color)
      ((s.merge w.id w.ts p.kind p.gen sets).record w.id true).close e unlanded
    else (s.record w.id false).close e unlanded

/-- **A breaking migration of the row** to `shape`, under the migration write
`w`: it drops `color`, and rewrites the title to `form` when it changes titles.
What it takes from its setters stops in the own state that it makes. -/
def AState.convertRow (s : AState) (shape : Nat) (form : Option Nat) (w : WId) (ts : Nat)
    (unlanded : List WId) : AState :=
  match s.title, form with
  | some t, some form =>
    ({ s with shape, color := none, title := some ⟨{ t.val with form }, w, ts⟩ }.record w true).close
      .pending unlanded
  | _, _ => { s with shape, color := none }.close .pending unlanded

/-- What a breaking migration does to the row besides dropping `color`. -/
structure Effect where
  /-- It rewrites the title to the form of this version. -/
  form : Option Nat := none
  /-- It sets `note` to the title. -/
  labels : Bool := false
  /-- It sets `note` to the title of the store's row. -/
  fills : Bool := false
  /-- It deletes the row whose title is the first one (`true`), or whose title is
  another one (`false`). -/
  deletes : Option Bool := none
  /-- It makes the row when there is none. -/
  creates : Option Nat := none
  deriving BEq, Hashable, Repr, Inhabited

/-- Whether the migration reads or changes any row. -/
def Effect.idle (e : Effect) : Bool :=
  e.form.isNone && !e.labels && !e.fills && e.deletes.isNone && e.creates.isNone

/-- What the row of audience `a` shows, as a migration reads it: the write that
typed its title, or the write that ended the row. -/
def AState.shows (s : AState) (a : Nat) : List (Nat × WId) :=
  match s.title with
  | some t => [(a, t.val.typed)]
  | none => ((s.supply.map (·.1)).toList).map (a, ·)

/-- **A breaking migration's whole effect** on the row of audience `a`, under the
migration write `w`. `store` is the store's row, for a circle's. -/
def AState.migrateRow (s : AState) (a shape : Nat) (e : Effect) (store : Option AState) (first w : WId)
    (ts : Nat) (unlanded : List WId) : AState :=
  let from_ := if e.idle then [] else s.shows a ++ if e.fills then (store.map (·.shows 0)).getD [] else []
  let s := { s with read := s.read ++ from_.filter (!s.read.contains ·) }
  if s.present then
    let deletes := match e.deletes, s.title with
      | some b, some t => (t.val.typed == first) == b
      | _, _ => false
    if deletes then
      let s := { s with shape, gen := s.gen + 1, supply := some (w, ts), title := none, color := none, note := none,
                        did := s.did ++ [w] }
      (s.record w true).close .pending unlanded
    else
      let titled := e.form.isSome && s.title.isSome
      let s := s.convertRow shape e.form w ts unlanded
      let s := if titled then { s with did := s.did ++ [w] } else s
      let label := if e.labels then s.title.map (·.val)
        else if e.fills then (store.bind (·.title)).map (·.val) else none
      match label with
      | some v => ({ s with note := some ⟨{ v with form := shape }, w, ts⟩, did := s.did ++ [w] }.record
          w true).close .pending unlanded
      | none => s
  else match e.creates with
    | some form =>
      let s := { s with shape, gen := s.gen + 1, supply := some (w, ts), color := none, note := none,
                        title := some ⟨⟨w, form⟩, w, ts⟩,
                        did := s.did ++ [w] }
      (s.record w true).close .pending unlanded
    | none => s.convertRow shape none w ts unlanded

/-- **A load of a raise's snapshot** gives each pending end the raise's slot. -/
def AState.dated (s : AState) (slot : Nat) : AState :=
  { s with kept := s.kept.map fun k => if k.stop == .pending then { k with stop := .at slot } else k }

/-- **Forget** the records that stopped at or below `through` (§16.7). A pending
end has no slot, so no device has read past it. -/
def AState.forget (s : AState) (through : Nat) : AState :=
  { s with kept := s.kept.filter fun k => k.stop.unread through }

/-! ## What a write had read of the shared state -/

/-- The facts of the log that say what a write had read of one audience: the
version the audience had reached at each slot, the newest breaking version at
or below a version, and the migration writes in number order. -/
structure Facts where
  reached : Nat → Nat
  breaking : Nat → Nat
  markers : List Write

/-- **What `w` had read of the shared state.** A write above the version that
its audience had reached was made in its author's own state. Its author had
read the shared state no further than its first migration write above that
version had. The slots since, it read in its own state, where another change
may have stopped, or none. -/
def Facts.sharedRead (f : Facts) (w : Write) : Nat :=
  if f.breaking w.ver ≤ f.reached w.rt then w.rt
  else match f.markers.find? fun m => m.id.dev == w.id.dev && decide (f.reached w.rt < f.breaking m.ver) with
    | some m => min m.rt w.rt
    | none => w.rt

end CovenQueue.SharedLog
