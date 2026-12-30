import CovenQueue.AudienceState

/-!
# What a device reads from one log

The slots of the log, the app's migrations, the rules under test, and the
functions that read an audience's rows from the slots: the converters, a write's
verdict, the queue laid over the landed rows, and the state that a raise's
snapshot and the slots after it give. `DeviceSteps` and `SharedLog` use them.
-/

namespace CovenQueue.SharedLog

/-- A migration of the app, from the version before it. -/
structure Migration where
  breaking : Bool := true
  /-- `OldWrites::Drop`: a late old write is kept as lost. Otherwise a
  converter reads it. -/
  drops : Bool := false
  /-- The converter leaves `note` out, though the table keeps it. -/
  omits : Bool := false
  /-- It rewrites each title. -/
  rewrites : Bool := true
  /-- It sets each note to the title. -/
  labels : Bool := false
  /-- It sets each note of a circle to the title of the store's row. -/
  fills : Bool := false
  /-- It deletes a row whose title is the first one (`true`), or another one. -/
  deletes : Option Bool := none
  /-- It makes the row where there is none. -/
  creates : Bool := false
  /-- It can't run over a row whose title is the first one. -/
  fails : Bool := false
  deriving Repr, Inhabited

/-- The app's migrations to versions 2, 3 and so on. -/
abbrev App := List Migration

/-- The newest breaking version at or below `v`: 1 when there is none. -/
def breakingAt (app : App) (v : Nat) : Nat :=
  ((app.zipIdx 2).filter fun (m, n) => m.breaking && decide (n ≤ v)).foldl (fun _ (_, n) => n) 1

/-- The rules under test. -/
structure Rules where
  /-- An end in an own state is pending until a raise lands. -/
  pendingEnds : Bool := true
  /-- A load replaces the audience's records whole. -/
  replaceKept : Bool := true
  /-- A part of this device's is read as its migration read it while the
  audience is in the own state that captured it, and by the converters after.
  Without it, one captured prefix covers each audience for good. -/
  capturedByState : Bool := true
  /-- What hasn't landed can't stop. -/
  landedEnds : Bool := true
  /-- What a write had read is worked out by `Facts.sharedRead`. -/
  sharedRead : Bool := true
  /-- Not a rule: forget a pending end once each device has read some slot. -/
  forgetPending : Bool := false
  /-- A device counts its own landed writes, as the other devices do, when it
  decides what to forget. -/
  countsItself : Bool := true
  /-- An end caused by a slot that a load reads again below the raise is dated
  at the raise. -/
  replayAtRaise : Bool := true
  /-- A captured part goes through the converters up to the version that the
  rows had when the migration read it. Without it, it is read as written. -/
  capturedAsRead : Bool := true
  /-- A rebuild migrates the rows as of its marker, and not as of the slot that
  the marker had read. -/
  rebuildAtMarker : Bool := true
  /-- The writes before the marker in its own slot are among them. -/
  rebuildInSlot : Bool := true
  /-- An audience waits for a rebuild once the log judges a captured write
  otherwise than the migration did. -/
  refusalWaits : Bool := true
  /-- So it does when the log accepts a write that the migration saw refused. -/
  acceptanceWaits : Bool := true
  /-- A verdict in the store counts for each circle that the migration captured. -/
  storeCounts : Bool := true
  /-- A device raises a circle once it has the store's shared state: another
  device's raise may still refuse what its own state of the store accepted. -/
  storeFirst : Bool := true
  /-- A circle whose migration captured an edit of the store is rebuilt once the
  device has the store's shared state, since a rebuilt circle has no record of what
  its migration read there. -/
  capturedFirst : Bool := true
  /-- A rebuild of a circle leaves out the changes that the store refused. -/
  storeVerdicts : Bool := true
  /-- A change of a generation that the row doesn't have is dropped when it names
  a migration write as the generation's source: a rebuild's run of the migration
  can leave the row as it was. -/
  missingGeneration : Bool := true
  /-- A rebuild of a circle that its device made begins at the version that the
  device's app had then. -/
  madeBase : Bool := true
  /-- Where a circle is ahead of the store, a rebuild of it runs the store's rows
  through this device's markers up to the circle's version, each at its place. -/
  storeSteps : Bool := true
  /-- A breaking migration ends each raise whose snapshot its device had taken at
  the older version: another device's newer marker may have landed since, and a
  rebuild under it starts from the rows before its place. -/
  migrationEndsRaise : Bool := true
  /-- After another device's raise to an older version, an audience waits under
  the markers that it has. Without it, it gets a new one. -/
  markersStay : Bool := true
  /-- A device that isn't registered queues no marker: the audiences that wait
  for their rebuild get one in the commit that applies its registration. -/
  markerAwaitsRegistration : Bool := true
  deriving Repr, Inhabited

inductive Slot where
  | writes (ws : List Write)
  | raise (dev aud ver covers : Nat) (body : AState)
  | snapshot (dev aud ver covers : Nat) (body : AState)
  | delete (aud : Nat)
  /-- The registration of a device that the store didn't begin with: the
  admission of one that joins by invite, which loads after it, or the entry that
  a restored one claims once it has loaded. -/
  | join (dev : Nat)
  /-- The circle `aud`, made by `dev`'s member at the version `base`. -/
  | make (dev aud base : Nat)
  /-- `dev`'s member joins the circle `aud`. -/
  | admit (dev aud : Nat)
  /-- `dev`'s member is an admin from here on, or no longer one. -/
  | role (dev : Nat) (admin : Bool)
  deriving BEq, Hashable, Repr, Inhabited

/-- What makes an audience's state a device's own. -/
structure Own where
  /-- The number of the migration write that made it. -/
  marker : Nat
  /-- What each migration of it read of this device's queue: the writes through
  this number, shown in rows of this breaking version. A rebuild read none. -/
  read : List (Nat × Nat)
  /-- Which of this device's writes, and in which audience, the newest migration
  saw refused. -/
  refused : List (Nat × WId) := []
  /-- The version of the app that made the circle, when the state began with it. -/
  made : Option Nat := none
  deriving BEq, Hashable, Repr, Inhabited

/-- Why an audience waits, and for what. -/
structure Wait where
  /-- The number of the first marker whose migrations its rebuild runs. -/
  first : Nat
  /-- The device had migrated the audience, so its capture stays. -/
  keeps : Bool := false
  made : Option Nat := none
  /-- The newest marker under which a rebuild failed, whose migrations can't run
  over the landed rows. -/
  failed : Option Nat := none
  /-- The rows that the app still reads. -/
  rows : Option AState := none
  deriving BEq, Hashable, Repr, Inhabited

inductive Held where
  /-- The device doesn't read the audience. -/
  | unread
  | state (s : AState) (own : Option Own)
  /-- The audience waits for its rebuild (§18.3). -/
  | waiting (w : Wait)
  /-- The audience waits for its rebuild, and its device, which isn't
  registered, has queued no marker and shows no rows of it (§18.3). -/
  | unmarked
  deriving BEq, Hashable, Repr, Inhabited

/-- What a device still has to raise. -/
structure Capture where
  aud : Nat
  ver : Nat
  through : Nat
  deriving BEq, Hashable, Repr, Inhabited

structure Device where
  dev : Nat
  app : Nat := 1
  applied : Nat := 0
  next : Nat := 1
  queue : List Write := []
  held : List Held
  captures : List Capture := []
  /-- Its migration writes, with the changes that their slots don't carry. -/
  markers : List Write := []
  /-- A raise's snapshot that was taken: audience, version, coverage, body. -/
  taken : List (Nat × Nat × Nat × AState) := []
  /-- A circle that its member prepared at this version. -/
  making : Option Nat := none
  /-- It hasn't joined the store, nor begun to restore it. -/
  away : Bool := false
  /-- Its program lied about what it had read. Its own state follows no rule
  then, so no promise covers it, and it announces nothing. -/
  lied : Bool := false
  /-- Why it can't go on. -/
  broken : Option String := none
  deriving BEq, Hashable, Repr, Inhabited

structure World where
  log : List Slot := []
  devs : List Device
  clock : Nat := 1
  edits : Nat := 0
  deriving BEq, Hashable, Repr, Inhabited

/-- What a promise is checked under. -/
structure Setting where
  rules : Rules := {}
  app : App := [{}]
  /-- Audience 1 is a circle: device 0 makes it in slot 1, and these devices
  join it in the slots after. With `none`, an event makes it. -/
  circle : Option (List Nat) := none
  devs : Nat := 2
  /-- How many of them, the last ones, aren't there from the start. -/
  late : Nat := 0
  /-- Whether those also restore: load first and register after, as well as
  join by invite. -/
  restores : Bool := false
  auds : Nat := 1
  /-- Admins alone may change the store's row. -/
  limited : Bool := false
  /-- The devices whose app is never updated. -/
  old : List Nat := []
  deriving Repr, Inhabited

def w0 : WId := ⟨0, 0⟩
def noRow (shape : Nat) : AState := { shape }
/-- The store as it begins: one note, which each device has read. -/
def firstRow : AState :=
  let c : Cell := ⟨⟨w0, 1⟩, w0, 0⟩
  { shape := 1, gen := 1, supply := some (w0, 0), title := some c, color := some c, note := some c,
    kept := [⟨w0, true, .current⟩], accepted := [w0] }

/-! ## Facts of the log -/

def slotsIn (log : List Slot) (after through : Nat) : List (Nat × Slot) :=
  ((log.take through).zipIdx 1).filterMap fun (s, i) => if after < i then some (i, s) else none

def landedIn (log : List Slot) (k : Nat) : List (Nat × Write) :=
  (slotsIn log 0 k).flatMap fun (i, s) => match s with
    | .writes ws => ws.map (i, ·)
    | _ => []

/-- The version that audience `a` had reached at slot `k`: 0 for a circle that
nobody had made. A circle is made at the later of the version its creation
recorded and the store's at that slot (§15.5). -/
def reached (log : List Slot) (a k : Nat) : Nat :=
  ((log.take k).foldl (init := (if a == 0 then 1 else 0, 1)) fun (v, store) s => match s with
    | .make _ b base => (if a == b then max base store else v, store)
    | .raise _ b ver _ _ =>
      (if a == b then max v ver else v, if b == 0 then max store ver else store)
    | _ => (v, store)).1

def deleted (log : List Slot) (k a : Nat) : Bool :=
  (log.take k).any fun | .delete b => a == b | _ => false

def reads (log : List Slot) (k d a : Nat) : Bool :=
  a == 0 || (log.take k).any fun
    | .make e b _ => e == d && a == b
    | .admit e b => e == d && a == b
    | _ => false

/-- The newest raise of `a` in the first `k` slots. -/
def lastRaise (log : List Slot) (k a : Nat) : Option (Nat × Nat × Nat × AState) :=
  (slotsIn log 0 k).foldl (init := none) fun r (i, s) => match s with
    | .raise _ b ver covers body => if a == b then some (i, ver, covers, body) else r
    | _ => r

def facts (app : App) (log : List Slot) (a : Nat) (queue : List Write) : Facts where
  reached := reached log a
  breaking := breakingAt app
  markers := ((landedIn log log.length).map (·.2) ++ queue).filter (·.marker)

/-- Whether `d`'s member is an admin after slot `k`. Each begins as one. -/
def isAdmin (log : List Slot) (k d : Nat) : Bool :=
  (log.take k).foldl (init := true) fun b s => match s with
    | .role e admin => if e == d then admin else b
    | _ => b

/-- A place in the log: a slot, and how many of its writes come before. -/
abbrev Pos := Nat × Nat

def Pos.lt (p q : Pos) : Bool := decide (p.1 < q.1) || (p.1 == q.1 && decide (p.2 < q.2))

/-- Where the write `x` landed. -/
def placeOf (log : List Slot) (x : WId) : Option Pos :=
  (slotsIn log 0 log.length).findSome? fun (i, s) => match s with
    | .writes ws => (ws.findIdx? (·.id == x)).map (i, ·)
    | _ => none

def before (log : List Slot) (k : Nat) (extra : List Write) (x : WId) : Bool :=
  x == w0 || (landedIn log k).any (fun (_, w) => w.id.dev == x.dev && x.num ≤ w.id.num) ||
    extra.any fun w => w.id.dev == x.dev && x.num ≤ w.id.num

/-! ## Reading a part -/

/-- The form that the migrations in `(old, new]` give a title, if one of them
rewrites it. -/
def rewritten (app : App) (old new : Nat) : Option Nat :=
  ((app.zipIdx 2).filter fun (m, n) =>
    m.breaking && m.rewrites && decide (old < n) && decide (n ≤ new)).getLast?.map (·.2)

/-- The form that titles have in rows of version `v`. -/
def formAt (app : App) (v : Nat) : Nat := (rewritten app 1 v).getD 1

/-- What the converters of the migrations in `(old, new]` make of a part. -/
def convert (app : App) (old new : Nat) (sets : List (Col × Val)) : Reading :=
  let crossed := (app.zipIdx 2).filter fun (m, n) => m.breaking && decide (old < n) && decide (n ≤ new)
  let form (n : Nat) := ((crossed.filter (·.1.rewrites)).getLast?.map (·.2)).getD n
  if crossed.any (·.1.drops) then .excluded
  else if crossed.isEmpty then .asWritten
  else .converted ((sets.filter fun (c, _) => c != .color && !(c == .note && crossed.any (·.1.omits))).map
    fun (c, v) => if c == .title then (c, { v with form := form v.form }) else (c, v))

/-- Whose eyes read the log: a device, or nobody's, as a new device's load. -/
structure Reader where
  dev : Option Nat := none
  markers : List Write := []
  queue : List Write := []
  /-- The one captured prefix that covers each audience for good, for the
  search without `capturedByState`. -/
  prefix_ : Option Nat := none

def Reader.of (dv : Device) : Reader :=
  ⟨some dv.dev, dv.markers, dv.queue, (dv.markers.map (·.id.num)).max?⟩

/-- When this device's own state shows `w`: the version of the rows in which the
migration that captured it read it. A migration write is read in the state that
it made or changed, and in no other. -/
def capturedIn (R : Rules) (reader : Reader) (s : AState) (own : Option Own) (w : Write) : Option Nat :=
  if reader.dev != some w.id.dev then none
  else if R.capturedByState then own.bind fun o =>
    if w.marker then if o.marker ≤ w.id.num then some s.shape else none
    else (o.read.find? fun (n, _) => decide (w.id.num ≤ n)).map (·.2)
  else match reader.prefix_ with
    | some n => if w.id.num ≤ n then some 1 else none
    | none => none

/-- Apply `w` to audience `a` as slot `k`, or with `slot` none as a write that
waits in the reader's queue. `seen` are the writes that landed before it or
wait before it, and `date` is the slot its ends would have. -/
def applyTo (S : Setting) (log : List Slot) (reader : Reader) (a : Nat) (s : AState) (own : Option Own)
    (w : Write) (k : Nat) (seen : WId → Bool) (date : Option Nat) : Except String AState := do
  let captured := capturedIn S.rules reader s own w
  -- a marker's changes are on its own device, and count in the state it made
  let w := if w.marker && captured.isSome then ((reader.markers.find? (·.id == w.id)).getD w) else w
  let some p := w.parts.find? (·.aud == a) | return s
  -- no device opens a deleted circle's part; its author has its own record
  if deleted log k a && reader.dev != some w.id.dev then return s
  for x in p.srcs do
    if !seen x then throw s!"source {x.dev}.{x.num} hasn't landed"
  let made := breakingAt S.app w.ver
  let known (x : WId) : Bool := (landedIn log log.length).any (fun (_, y) => y.id == x && y.marker) ||
    reader.queue.any fun y => y.id == x && y.marker
  -- the changes of a device's own migration need no permission (§9.6)
  let ahead := decide (s.gen < p.gen)
  let undone := ahead && p.made.any known
  let denied := (S.limited && a == 0 && !(w.marker && captured.isSome) &&
      !isAdmin log (k - if date.isSome then 1 else 0) w.id.dev) ||
    (S.rules.missingGeneration && undone)
  let read := if denied then .excluded else match captured with
    | some shape => if w.marker || !S.rules.capturedAsRead then .asWritten else convert S.app made shape p.sets
    | none => if made > s.shape then .excluded else convert S.app made s.shape p.sets
  let e := match date with
    | some n => if S.rules.pendingEnds && own.isSome then .pending else Stop.at n
    | none => .pending
  let rt := if S.rules.sharedRead then (facts S.app log a reader.queue).sharedRead w else w.rt
  let unlanded := if S.rules.landedEnds
    then (reader.markers.map (·.id)).filter fun m => m != w.id && !before log (k - if date.isSome then 1 else 0) [] m
    else []
  -- the promise on a genuine write's sources (`OwnState.genuine_counts`)
  if !w.forged && read != .excluded then
    for x in p.srcs do
      if s.counts rt x != s.accepted.contains x then
        throw s!"{w.id.dev}.{w.id.num} names {x.dev}.{x.num}, accepted {s.accepted.contains x}, counts {s.counts rt x}"
  -- the merge refuses the slot of a change that is ahead of its row (§8.1)
  if !w.forged && ahead && read != .excluded && p.srcs.all (s.counts rt) then
    throw s!"{w.id.dev}.{w.id.num} is ahead of its row"
  let after := s.applyPart w p read rt e unlanded
  if !after.lost.contains w.id then
    -- the merge counts a device's later write as one that had read each earlier
    -- one, so it records nothing lost: the migration has to have read it
    if date.isSome && !w.marker && !w.forged && s.did.any (fun n => n.dev == w.id.dev && decide (w.id.num < n.num)) then
      -- one that the migration saw refused lets the audience wait (`upset`)
      let saw := captured.isSome && (S.rules.acceptanceWaits || !(own.any (·.refused.contains (a, w.id))))
      if !saw then throw s!"{w.id.dev}.{w.id.num} is accepted, and a later migration that hadn't read it replaced it"
    return after
  if w.marker && date.isSome then throw "a migration write is refused"
  -- a source that a `Drop` migration left out doesn't make this a refusal
  let refused := denied || (read != .excluded && p.srcs.any fun x =>
    !s.counts rt x && !(s.lost.contains x && !s.refused.contains x))
  return if refused then { after with refused := w.id :: after.refused } else after

/-- The queue over the landed state, as the app sees it. -/
def shown (S : Setting) (log : List Slot) (dv : Device) (a : Nat) (s : AState) (own : Option Own) :
    Except String AState := do
  let mut s := s
  let mut done := []
  for w in dv.queue do
    s ← applyTo S log (.of dv) a s own w dv.applied (before log dv.applied done) none
    done := done ++ [w]
  return s

/-- Apply the writes from the place `from_` to the place `to_`, dating their ends
at `floor` or later. -/
def replayTo (S : Setting) (log : List Slot) (reader : Reader) (a : Nat) (s : AState) (own : Option Own)
    (from_ to_ : Pos) (floor : Nat) : Except String AState := do
  let mut s := s
  for (i, slot) in slotsIn log (from_.1 - 1) to_.1 do
    if let .writes ws := slot then
      let mut done := []
      for (w, n) in ws.zipIdx do
        if !Pos.lt (i, n) from_ && Pos.lt (i, n) to_ then
          let date := if S.rules.replayAtRaise then max i floor else i
          s ← applyTo S log reader a s own w i (before log (i - 1) done) (some date)
        done := done ++ [w]
  return s

/-- The same for the slots after `after` through `through`. -/
def replay (S : Setting) (log : List Slot) (reader : Reader) (a : Nat) (s : AState) (own : Option Own)
    (after through floor : Nat) : Except String AState :=
  replayTo S log reader a s own (after + 1, 0) (through + 1, 0) floor

/-- The shared state of `a` as of a place, read from the audience's beginning or
its newest raise. -/
def sharedTo (S : Setting) (log : List Slot) (a : Nat) (to_ : Pos) : Except String AState :=
  match lastRaise log (to_.1 - 1) a with
  | some (r, _, covers, body) => do
    let s ← replay S log {} a (body.dated r) none covers r r
    replayTo S log {} a s none (r + 1, 0) to_ 0
  | none => replayTo S log {} a
      (if a == 0 then firstRow else noRow (breakingAt S.app (reached log a (to_.1 - 1)))) none (1, 0) to_ 0

/-- The shared state of `a` at slot `k`: what a device that begins to read it
loads. -/
def sharedAt (S : Setting) (log : List Slot) (a k : Nat) : Except String AState := sharedTo S log a (k + 1, 0)

/-! ## The app's migrations -/

/-- What the breaking migration to version `n` does to a row of audience `a`. -/
def effectOf (m : Migration) (a n : Nat) : Effect :=
  { form := if m.rewrites then some n else none, labels := m.labels, fills := m.fills && a != 0
    deletes := m.deletes, creates := if m.creates then some n else none }

/-- Run the breaking migrations above the row's version through `ver`, under the
migration write `w`; none when one can't run. `store` is the store's row then. -/
def runMigrations (app : App) (a : Nat) (s : AState) (store : Option AState) (ver : Nat) (w : WId) (ts : Nat)
    (unlanded : List WId) : Option AState := do
  let mut s := s
  for (m, n) in app.zipIdx 2 do
    if m.breaking && decide (s.shape < n) && decide (n ≤ ver) then
      let first (r : AState) : Bool := r.title.any (·.val.typed == w0)
      if m.fails && (first s || store.any first) then none
      s := s.migrateRow a n (effectOf m a n) store w0 w ts unlanded
  return s

/-- The changes of the migration write `w` that made `after` of the row `s`. -/
def changes (a : Nat) (s after : AState) (w : WId) : List Part :=
  let supply := (s.supply.map (·.1)).toList
  let cells (r : AState) : List (Col × Cell) :=
    (r.title.map ((Col.title, ·))).toList ++ (r.note.map ((Col.note, ·))).toList
  let sets := ((cells after).filter (·.2.setter == w)).map fun (c, x) => (c, x.val)
  if after.gen != s.gen then
    let kind := if s.present then Kind.delete else .insert
    [⟨a, kind, s.gen, sets, supply ++ (cells s).map (·.2.setter), s.supply.map (·.1)⟩]
  else if sets.isEmpty then []
  else [⟨a, .update, s.gen, sets, supply ++ ((cells s).filter fun (c, _) => sets.any (·.1 == c)).map (·.2.setter), s.supply.map (·.1)⟩]

end CovenQueue.SharedLog
