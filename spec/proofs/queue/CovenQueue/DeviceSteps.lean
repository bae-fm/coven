import CovenQueue.LogReading

/-!
# What a device does with one log

Loading a shared state, waiting for a rebuild, applying a slot, forgetting and
the rebuild itself (§18.3). `SharedLog` moves whole devices with these.
-/

namespace CovenQueue.SharedLog

/-! ## A device -/

/-- Install the shared state `body` of `a`, which covers slot `covers`, and read
on through slot `k`. Whatever state the device had of it ends. -/
def install (S : Setting) (log : List Slot) (dv : Device) (a ver covers k : Nat) (body : AState)
    (raise : Option Nat) : Except String Device := do
  let old := match dv.held[a]! with | .state s _ => s.kept | _ => []
  let s := match raise with | some r => body.dated r | none => body
  if s.kept.any (·.stop == .pending) then throw "a shared state has a pending end"
  let s := if S.rules.replaceKept then s else
    { s with kept := s.kept ++ old.filter fun k => !s.kept.any (·.w == k.w) &&
        !dv.markers.any (·.id == k.w) }
  -- a marker's changes are in the body, or in no history
  let dv := { dv with
    captures := dv.captures.filter fun c => !(c.aud == a && c.ver ≤ ver)
    taken := dv.taken.filter (·.1 != a)
    markers := dv.markers.map fun m => { m with parts := m.parts.filter (·.aud != a) } }
  let s ← replay S log (.of dv) a s none covers k (raise.getD 0)
  return { dv with held := dv.held.set a (.state s none) }

/-- The slot at which `d` joined, for one that wasn't there from the start. -/
def joinedAt (log : List Slot) (k d : Nat) : Option Nat :=
  ((slotsIn log 0 k).find? fun | (_, .join e) => e == d | _ => false).map (·.1)

def joined (S : Setting) (log : List Slot) (k d : Nat) : Bool :=
  decide (d + S.late < S.devs) || (joinedAt log k d).isSome

/-- What the app reads of an audience. -/
def rowsOf (S : Setting) (log : List Slot) (dv : Device) (a : Nat) : Option AState :=
  match dv.held[a]! with
  | .unread | .unmarked => none
  | .state s own => (shown S log dv a s own).toOption
  | .waiting w => w.rows

/-- Let the audiences `auds` wait for their rebuild. A registered device queues one
migration write for them, read through slot `k`, and for those that wait with none.
A waiting raise's prefix moves to it, and each capture of the audiences ends. -/
def wait (S : Setting) (log : List Slot) (dv : Device) (auds : List Nat) (k ts : Nat) : Device :=
  let captures := dv.captures.filter fun c => !auds.contains c.aud
  let taken := dv.taken.filter fun t => !auds.contains t.1
  if S.rules.markerAwaitsRegistration && !joined S log k dv.dev then
    { dv with captures, taken, held := dv.held.zipIdx.map fun (h, a) => if auds.contains a then .unmarked else h }
  else
  let m : Write := { id := ⟨dv.dev, dv.next⟩, ts, rt := k, ver := dv.app, marker := true, parts := [] }
  { dv with
    next := dv.next + 1, queue := dv.queue ++ [m], markers := dv.markers ++ [m]
    held := dv.held.zipIdx.map fun (h, a) =>
      if auds.contains a || h == .unmarked then .waiting { first := m.id.num, rows := rowsOf S log dv a } else h
    captures := captures.map ({ · with through := m.id.num })
    taken }

/-- Let the audience `a`, whose newest shared state is at `ver`, below the app's
version, wait for a rebuild: under the markers it has past that version, or, when
it has none, under a new one. No device whose app is at `ver` reads past such a
marker's slot (`needsUpdate`), so each marker lands after that state. -/
def waitAt (S : Setting) (log : List Slot) (dv : Device) (a ver k ts : Nat) : Device :=
  let past := dv.markers.find? fun m => decide (ver < breakingAt S.app m.ver)
  let first := match dv.held[a]! with
    | .state _ (some _) => past
    | .waiting w => past.filter fun m => decide (w.first ≤ m.id.num)
    | _ => none
  match first with
  | some m =>
    if S.rules.markersStay then
      { dv with
        held := dv.held.set a (.waiting { first := m.id.num, keeps := true, rows := rowsOf S log dv a })
        taken := dv.taken.filter (·.1 != a) }
    else wait S log dv [a] k ts
  | none => wait S log dv [a] k ts

/-- Whether the migrations of the own state `own` of audience `a` read the
device's write `x` with another verdict than the one that audience `b` gives it
now: `refused` says whether `b` leaves it out. -/
def upset (R : Rules) (own : Own) (b : Nat) (x : WId) (refused : Bool) : Bool :=
  own.read.any (fun (n, _) => decide (x.num ≤ n)) &&
    let saw := own.refused.contains (b, x)
    if refused then R.refusalWaits && !saw else R.acceptanceWaits && saw

/-- Whether a breaking migration of `dv` captured its write `x`: `x` was queued then.
A marker that a wait queued is of a version that the device had already. -/
def capturedBy (S : Setting) (log : List Slot) (dv : Device) (x : WId) : Bool :=
  let rising := (dv.markers.zipIdx).filter fun (m, i) =>
    (dv.markers.take i).all fun e => decide (breakingAt S.app e.ver < breakingAt S.app m.ver)
  rising.any fun (m, _) => decide (x.num < m.id.num) && match placeOf log x with
    | some (slot, _) => decide (m.rt < slot)
    | none => true

/-- Whether the rows `now` leave out the device's write `x`: the log refused it, or
it is one that a migration of `dv` captured and it doesn't count, as when a `Drop`
migration left it out. -/
def leftOut (S : Setting) (log : List Slot) (dv : Device) (now : AState) (x : WId) : Bool :=
  now.refused.contains x || (now.lost.contains x && capturedBy S log dv x)

/-- The writes of `dv` that change audience `b`, landed or not. -/
def writesIn (log : List Slot) (dv : Device) (b : Nat) : List WId :=
  (((landedIn log dv.applied).map (·.2) ++ dv.queue).filter fun w =>
    w.id.dev == dv.dev && !w.marker && w.parts.any (·.aud == b)).map (·.id)

/-- Let each audience of `old`, whose migration read a write that the log now
judges otherwise, wait for its rebuild (§18.3). `dv` is the device after the
slot, and `turned` are the writes that the slot itself turned, by audience. -/
def keepOrWait (S : Setting) (log : List Slot) (old dv : Device) (turned : List (Nat × WId)) : Device :=
  let verdicts (b : Nat) : Option AState := match dv.held[b]! with
    | .state s own => (shown S log dv b s own).toOption
    | _ => none
  let turnedIn (own : Own) (b : Nat) : Bool :=
    (turned.any fun (c, x) => c == b && own.read.any fun (n, _) => decide (x.num ≤ n)) ||
    match verdicts b with
    | some now => (writesIn log dv b).any fun x => upset S.rules own b x (leftOut S log dv now x)
    | none => false
  let auds := (List.range dv.held.length).filter fun a => !deleted log dv.applied a && match dv.held[a]! with
    | .state _ (some own) => turnedIn own a || (S.rules.storeCounts && a != 0 && turnedIn own 0)
    | _ => false
  { dv with
    held := dv.held.zipIdx.map fun (h, a) => match h with
      | .state _ (some own) =>
        if auds.contains a then .waiting ⟨own.marker, true, own.made, none, rowsOf S log old a⟩ else h
      | _ => h }

/-- Apply slot `k`. A marker that it queues gets the timestamp `ts`. -/
def applySlot (S : Setting) (log : List Slot) (dv : Device) (k ts : Nat) (slot : Slot) :
    Except String Device := do
  let old := dv
  let dv := { dv with applied := k }
  let d := dv.dev
  let breaking := breakingAt S.app dv.app
  match slot with
  | .writes ws =>
    -- a write reads at least the slot that registered its device (§7.1)
    if ws.any fun w => decide (w.rt < (joinedAt log k w.id.dev).getD 0) then
      throw "a write read less than the slot that registered its device"
    let mut held := dv.held
    let mut turned := []
    for a in List.range held.length do
      if let .state s own := held[a]! then
        let mut s := s
        let mut stands := true
        for (w, n) in ws.zipIdx do
          if stands then
            s ← replayTo S log (.of dv) a s own (k, n) (k, n + 1) 0
            if let some o := own then
              if w.id.dev == d && !w.marker && w.parts.any (·.aud == a) &&
                  upset S.rules o a w.id (leftOut S log dv s w.id) then
                turned := turned ++ [(a, w.id)]
                stands := false
        held := held.set a (.state s own)
    return { dv with held, queue := dv.queue.filter fun q => !ws.any (·.id == q.id) } |>
      (keepOrWait S log { old with applied := k - 1 } · turned)
  | .raise _ a ver covers body =>
    if !reads log k d a || deleted log k a then return dv
    if ver < breaking then return waitAt S log dv a ver k ts
    return keepOrWait S log old (← install S log dv a ver covers k body (some k)) []
  | .role .. => return keepOrWait S log old dv []
  | .delete a => return { dv with
      captures := dv.captures.filter (·.aud != a), taken := dv.taken.filter (·.1 != a)
      held := match dv.held[a]! with | .waiting _ | .unmarked => dv.held.set a .unread | _ => dv.held }
  | .make e a _ =>
    if e != d then return dv
    let made := reached log a k
    -- a circle prepared before this device's migration applies before the
    -- store's raise: the circle has no rows yet, so its state at the newer
    -- version is the device's
    if made < breaking then
      let through := ((dv.captures.map (·.through)).max?).getD (dv.next - 1)
      return { dv with
        held := dv.held.set a (.state (noRow breaking) (some { marker := dv.next, read := [], made := some dv.app }))
        captures := dv.captures ++ [⟨a, dv.app, through⟩] }
    return { dv with held := dv.held.set a (.state (noRow (breakingAt S.app made)) none) }
  | .admit e a =>
    if e != d || deleted log k a then return dv
    if breakingAt S.app (reached log a k) < breaking then return wait S log dv [a] k ts
    return { dv with held := dv.held.set a (.state (← sharedAt S log a k) none) }
  | .join e => return if e == d && dv.held.contains .unmarked then wait S log dv [] k ts else dv
  | .snapshot .. => return dv

/-- Forget what no write that is still to be judged can name (§16.7): each
device's writes from now on had read at least what its last landed one had
(`OwnState.sharedRead_mono`). This device counts as the others do, since its
snapshots reach devices that will judge its writes. An audience is looked at
apart. -/
def forget (S : Setting) (log : List Slot) (n : Nat) (dv : Device) : Device :=
  let k := dv.applied
  let landed := (landedIn log k).map (·.2)
  let read (a : Nat) (w : Write) : Nat :=
    if S.rules.sharedRead then (facts S.app (log.take k) a dv.queue).sharedRead w else w.rt
  let queued (a : Nat) := dv.queue.map (read a)
  let through (a : Nat) : Nat :=
    -- in a deleted circle, this device judges its own queued writes and no other
    if deleted log k a then (queued a).foldl min k else
    let devs := (List.range n).filter fun d => (S.rules.countsItself || d != dv.dev) && joined S log k d
    let last := devs.map fun e =>
      ((landed.filter (·.id.dev == e)).map (read a)).foldl max ((joinedAt log k e).getD 0)
    (last ++ if S.rules.countsItself then [] else queued a).foldl min k
  { dv with held := dv.held.zipIdx.map fun (h, a) => match h with
      | .state s own =>
        let s := s.forget (through a)
        .state (if S.rules.forgetPending && through a != 0 then
          { s with kept := s.kept.filter (·.stop != .pending) } else s) own
      | h => h }

/-- A slot that a device on an older app can't apply (§18.2, §18.3). -/
def needsUpdate (dv : Device) : Slot → Bool
  | .writes ws => ws.any (·.ver > dv.app)
  | .raise _ _ ver _ _ | .snapshot _ _ ver _ _ => ver > dv.app
  | .make _ _ base => base > dv.app
  | .delete _ | .admit _ _ | .join _ | .role .. => false

/-- An audience's rows in a rebuild. -/
structure Lane where
  aud : Nat
  s : AState
  own : Option Own := none

/-- The end of the slots at which the store's rows can be at the version `v`: the
store's first raise past it. -/
def storeEnd (S : Setting) (log : List Slot) (v : Nat) : Pos :=
  (((slotsIn log 0 log.length).findSome? fun
    | (i, .raise _ b ver ..) => if b == 0 && decide (v < breakingAt S.app ver) then some i else none
    | _ => none).getD (log.length + 1), 0)

def Pos.min (p q : Pos) : Pos := if p.lt q then p else q

/-- The version that the rows of `a` start its rebuild at, whose first step runs in
slot `slot`. -/
def startsAt (S : Setting) (log : List Slot) (a slot : Nat) (w : Wait) : Nat :=
  let reached := breakingAt S.app (reached log a (slot - 1))
  match w.made with
  | some ver => if (lastRaise log (slot - 1) a).isNone then breakingAt S.app ver else reached
  | none => reached

/-- The markers that the store's rows go through before the first step of the
rebuild of the circle `a`, whose rows start at a version that the store has not
reached there: this device's own up to that version, if they reach it. -/
def storeSteps (S : Setting) (log : List Slot) (dv : Device) (a : Nat) (w : Wait) (ms : List Write) : List Write :=
  Id.run do
    let some first := ms.head? | return []
    let some (slot, _) := placeOf log first.id | return []
    if a == 0 || !S.rules.storeSteps then return []
    let base := startsAt S log a slot w
    let mut steps := []
    let mut at_ := breakingAt S.app (reached log 0 ((Pos.min (slot, 0) (storeEnd S log base)).1 - 1))
    for m in dv.markers do
      let to_ := breakingAt S.app m.ver
      if decide (m.id.num < first.id.num) && decide (at_ < to_) && decide (to_ ≤ base) then
        steps := steps ++ [m]
        at_ := to_
    return if at_ == base then steps else []

/-- **The rows of audience `a` as the markers' migrations make them** (§18.3): at
each marker's place, the migrations through its version run over the rows as of
it, and the writes to the next one land after. The store's rows go beside a
circle's, since a migration may read them, and through no slot past the store's
raise to a later version. None when a migration can't run. -/
def rebuilt (S : Setting) (log : List Slot) (dv : Device) (a : Nat) (w : Wait) (ms : List Write) :
    Except String (Option (AState × Own × List Write)) := do
  let auds := if a == 0 then [0] else [0, a]
  -- beside a circle, the store's rows leave out the device's edits that the
  -- store refused or a `Drop` migration left out
  let refused := match dv.held[0]! with
    | .state s none => if S.rules.storeVerdicts && a != 0 then s.lost.filter fun (x : WId) =>
        x.dev == dv.dev && leftOut S log dv s x else []
    | _ => []
  let whole := log
  let log (b : Nat) : List Slot := if b != 0 || refused.isEmpty then whole else whole.map fun
    | .writes ws => .writes (ws.map fun x =>
        if refused.contains x.id then { x with parts := x.parts.filter (·.aud != 0) } else x)
    | slot => slot
  let atOf (m : Write) : Except String Pos :=
    if !S.rules.rebuildAtMarker then return (m.rt + 1, 0) else
      match placeOf whole m.id with
      | some (i, n) => return if S.rules.rebuildInSlot then (i, n) else (i, 0)
      | none => throw "a rebuild's marker has no slot"
  let earlier := storeSteps S whole dv a w ms
  let mut markers := dv.markers.map fun x =>
    if (earlier ++ ms).any (·.id == x.id) then { x with parts := x.parts.filter fun p => !auds.contains p.aud } else x
  let reader (markers : List Write) : Reader := .of { dv with markers }
  let some first := ms.head? | throw "a rebuild has no marker"
  let start ← atOf first
  let mut lanes : List Lane := []
  let base := startsAt S whole a start.1 w
  let mut through : Pos := storeEnd S whole base
  if let some m := earlier.head? then
    let mut s ← sharedTo S (log 0) 0 (Pos.min (← atOf m) through)
    let own : Own := { marker := m.id.num, read := [] }
    for (m, i) in earlier.zipIdx do
      let some t := runMigrations S.app 0 s none m.ver m.id m.ts [m.id] | return none
      let parts := changes 0 s t m.id
      markers := markers.map fun x => if x.id == m.id then { x with parts := x.parts ++ parts } else x
      let to_ ← match earlier[i + 1]? with
        | some next => atOf next
        | none => pure start
      s ← replayTo S (log 0) (reader markers) 0 t (some own) (← atOf m) (Pos.min to_ through) 0
    lanes := [⟨0, s, some own⟩]
  for b in auds do
    if lanes.any (·.aud == b) then continue
    -- a circle that this device made had no rows at an older version
    let made := if S.rules.madeBase && b != 0 then w.made else none
    let lane ← match made, lastRaise whole (start.1 - 1) b with
      | some ver, none =>
        let own : Own := { marker := w.first, read := [], made }
        let at_ := ((slotsIn whole 0 whole.length).findSome? fun
          | (i, .make _ c _) => if c == b then some i else none
          | _ => none).getD 0
        pure ⟨b, ← replayTo S (log b) (reader markers) b (noRow (breakingAt S.app ver)) (some own) (at_ + 1, 0) start 0, some own⟩
      | _, _ => pure ⟨b, ← sharedTo S (log b) b (if b == a then start else Pos.min start through), none⟩
    lanes := lanes ++ [lane]
  -- the promise on this device's edits in the store that a circle's migration reads
  if let .state store none := dv.held[0]! then
    for (k, x) in landedIn whole ((Pos.min start through).1 - 1) do
      if a != 0 && x.id.dev == dv.dev && !x.forged && !x.marker && x.parts.any (·.aud == 0) &&
          !store.lost.contains x.id && decide (breakingAt S.app x.ver ≤ base) then
        let steps := (earlier.filter (·.id.num < x.id.num)).map (breakingAt S.app ·.ver)
        if steps.foldl max (breakingAt S.app (reached whole 0 (k - 1))) < breakingAt S.app x.ver then
          throw s!"reads no {x.id.dev}.{x.id.num}, which the store accepted"
  for (m, i) in ms.zipIdx do
    let from_ ← atOf m
    let to_ ← match ms[i + 1]? with
      | some next => atOf next
      | none => pure (dv.applied + 1, 0)
    let mut store : Option AState := none
    let mut moved : List Lane := []
    for lane in lanes do
      let some s := runMigrations S.app lane.aud lane.s store m.ver m.id m.ts [m.id] | return none
      let own := if s.shape == lane.s.shape then lane.own else match lane.own with
        | some o => some o
        | none => some { marker := w.first, read := [] }
      let parts := changes lane.aud lane.s s m.id
      markers := markers.map fun x => if x.id == m.id then { x with parts := x.parts ++ parts } else x
      if lane.aud == 0 then store := some s
      moved := moved ++ [{ lane with s, own }]
    lanes := []
    -- a raise of the store to the version that this step reached has its rows
    let body := a != 0 && (slotsIn whole 0 (to_.1 - 1)).any fun
      | (_, .raise _ b ver ..) => b == 0 && breakingAt S.app ver == breakingAt S.app m.ver
      | _ => false
    if body then through := storeEnd S whole (breakingAt S.app m.ver)
    for lane in moved do
      let next ← if lane.aud == a then
          pure { lane with s := ← replayTo S (log a) (reader markers) a lane.s lane.own from_ to_ 0 }
        else if body then pure { lane with s := ← sharedTo S (log 0) 0 (Pos.min to_ through), own := none }
        else pure { lane with s := ← replayTo S (log 0) (reader markers) 0 lane.s lane.own from_ (Pos.min to_ through) 0 }
      lanes := lanes ++ [next]
  let some lane := lanes.find? (·.aud == a) | throw "a rebuild has no rows"
  let own := lane.own.getD { marker := w.first, read := [] }
  -- the promise on this device's own edits in the state that it migrated
  let raised := match lastRaise whole dv.applied a with | some (_, ver, _, _) => breakingAt S.app ver | none => 0
  let since := match dv.markers.find? fun m => decide (raised < breakingAt S.app m.ver) with
    | some m => min m.id.num w.first
    | none => w.first
  for (_, x) in landedIn whole dv.applied do
    if x.id.dev == dv.dev && since ≤ x.id.num && lane.s.lost.contains x.id && !lane.s.refused.contains x.id &&
        !(x.parts.any fun p => p.aud == a && p.srcs.any lane.s.lost.contains) then
      throw s!"loses {x.id.dev}.{x.id.num}, which nothing refused"
  let kept := dv.markers.map fun x => match markers.find? (·.id == x.id) with
    | some y => if ms.any (·.id == x.id) then
        { x with parts := x.parts.filter (·.aud != a) ++ y.parts.filter (·.aud == a) } else x
    | none => x
  return some (lane.s, own, kept)

/-- **Rebuild** each audience whose newest marker has a slot (§18.3). When a
migration can't run over the landed rows, the audience waits for another device's
raise, or for an app that is updated or opened again. No device on the old app
can change the rows after the marker: it stops at the marker's slot (§18.2). -/
def rebuild (S : Setting) (log : List Slot) (dv : Device) : Except String Device := do
  let mut dv := dv
  for a in List.range dv.held.length do
    if let .waiting w := dv.held[a]! then
      let ms := dv.markers.filter fun m => decide (w.first ≤ m.id.num)
      let some newest := ms.getLast? | throw "a rebuild has no marker"
      if !before log dv.applied [] newest.id then continue
      -- what the device wrote into the store counts there for certain once the
      -- store is raised
      let captured := S.rules.capturedFirst && (writesIn log dv 0).any (capturedBy S log dv)
      let several := decide ((ms ++ storeSteps S log dv a w ms).length > 1)
      if S.rules.storeFirst && a != 0 && (several || captured) && !(dv.held[0]! matches .state _ none) then continue
      if w.failed == some newest.id.num then continue
      match ← rebuilt S log dv a w ms with
      | none => dv := { dv with held := dv.held.set a (.waiting { w with failed := some newest.id.num }) }
      | some (s, own, markers) =>
        let captures := if dv.captures.any (·.aud == a) then dv.captures
          else dv.captures ++ [⟨a, dv.app, newest.id.num⟩]
        dv := { dv with markers, captures, held := dv.held.set a (.state s (some own)) }
  return dv

/-- Read every slot there is, up to one that needs a newer app. -/
def readOn (S : Setting) (log : List Slot) (n : Nat) (dv : Device) (clock : Nat) : Device × Nat := Id.run do
  let mut dv := dv
  let mut clock := clock
  for (k, slot) in slotsIn log dv.applied log.length do
    if dv.applied < k && dv.broken.isNone then
      if needsUpdate dv slot then return (dv, clock)
      match applySlot S log dv k clock slot with
      | .ok next => dv := forget S log n next
      | .error e => dv := { dv with broken := some s!"slot {k}: {e}" }
      clock := clock + 1
  if dv.broken.isNone then
    match rebuild S log dv with
    | .ok next => dv := next
    | .error e => dv := { dv with broken := some s!"its rebuild: {e}" }
  return (dv, clock)

/-- The snapshots a device may load of `a`: each ordinary one since the last
raise, the newest first, then the raise's own. -/
def starts (log : List Slot) (k a : Nat) : List (Nat × Nat × AState × Option Nat) :=
  let raise := lastRaise log k a
  let from_ := match raise with | some (r, _) => r | none => 0
  ((slotsIn log 0 k).filterMap fun
    | (_, .snapshot _ b ver covers body) =>
      if a == b && from_ ≤ covers then some (ver, covers, body, none) else none
    | _ => none).reverse ++ match raise with
      | some (r, ver, covers, body) => [(ver, covers, body, some r)]
      | none => []

/-- Load each audience anew, as a device does whose next slots were deleted. -/
def reload (S : Setting) (log : List Slot) (n : Nat) (dv : Device) (clock : Nat) :
    Option (Device × Nat) := do
  let k := log.length
  if dv.applied ≥ k || (log.drop dv.applied).any (needsUpdate dv) then none
  let mut dv := { dv with applied := k }
  let mut waits := []
  for a in List.range dv.held.length do
    if !reads log k dv.dev a then continue
    if deleted log k a then
      -- the deletion is what a device that held the circle needs
      let .ok next := applySlot S log dv k 0 (.delete a) | none
      dv := next
    else
      let (ver, covers, body, raise) ← (starts log k a).head?
      if ver < breakingAt S.app dv.app then
        if S.rules.markersStay && !(dv.held[a]! matches .unread) then dv := waitAt S log dv a ver k clock
        else waits := a :: waits
      else match install S log dv a ver covers k body raise with
        | .ok next => dv := next
        | .error e => return ({ dv with broken := some s!"its load: {e}" }, clock)
  if !waits.isEmpty then dv := wait S log dv waits k clock
  dv := keepOrWait S log dv dv []
  return (forget S log n dv, clock + 1)

end CovenQueue.SharedLog
