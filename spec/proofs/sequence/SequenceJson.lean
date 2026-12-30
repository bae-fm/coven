import SequenceApply
import SequenceInput
import SequenceKeys
import SequenceInvites
import SequenceCircles
import CovenSequence.Settle
import CovenSequence.Causality
import CovenSequence.Device
import CovenSequence.Retention
import CovenSequence.Reload
import CovenSequence.QueueReloadExamples
import CovenSequence.MemberKeyReplacement
import CovenSequence.JoinScan
import CovenSequence.ReadPass
import CovenSequence.FloorCheck

/-! One case per process; malformed inputs fail on stderr with nonzero exit. -/
namespace SequenceJson
open CovenSequence Lean
open SequenceApply (sig Config Audience Row)
open SequenceInput

def readRole (j : Json) : Except String Role := do
  match ← j.getObjValAs? String "role" with
  | "admin" => return .admin
  | "member" => return .member
  | _ => throw "unknown role"

def member (n : Nat) (j : Json) : Except String (Fin n) := do
  let m ← nat j "member"
  if h : m < n then return ⟨m, h⟩ else throw "member outside member_count"

def readConfig (n : Nat) (j : Json) : Except String (Config n) := do
  let initial ← j.getObjVal? "initial"
  let members ← (← initial.getObjValAs? (List Json) "members").mapM fun m => do
    return (← member n m, ← readRole m, ← nat m "key_gen")
  distinct (members.map (·.1)) "initial member"
  if !members.any (fun m => m.2.1 == .admin) then throw "initial membership must contain an admin"
  let devices ← (← initial.getObjValAs? (List Json) "devices").mapM fun d => do
    let m ← member n d
    if !members.any (fun x => x.1 == m) then throw "initial device has no active member"
    return (← nat d "device", m)
  distinct (devices.map (·.1)) "initial device"
  let audiences ← (← j.getObjValAs? (List Json) "audiences").mapM fun a => do
    let writers ← a.getObjValAs? (List Nat) "writers"
    distinct writers "audience writer"
    return (⟨← nat a "audience", ← nat a "version", writers⟩ : Audience)
  distinct (audiences.map (·.id)) "audience"
  return ⟨← initial.getObjValAs? String "name", members, devices, audiences⟩

def readEntry (n : Nat) (j : Json) : Except String (Entry (sig n)) := do
  match ← j.getObjValAs? String "kind" with
  | "admitMember" => return .admit (← member n j) (← readRole j) (← nat j "device")
  | "removeMember" => return .removeMember (← member n j)
  | "changeRole" => return .changeRole (← member n j) (← readRole j)
  | "addDevice" =>
    return .addDevice (← nat j "device") (← member n j) (← j.getObjValAs? (Option Nat) "replaces")
  | "removeDevice" => return .removeDevice (← nat j "device")
  | "circleMember" => return .other ⟨← nat j "audience", ← member n j, ← j.getObjValAs? Bool "allowed"⟩
  | "renameStore" => return .renameStore (← j.getObjValAs? String "name")
  | "replaceKey" => return .replaceKey (← member n j)
  | _ => throw "unknown admin entry"

def readRow (k : Nat) (j : Json) : Except String Row := do
  let inputs ← (← j.getObjValAs? (List Json) "inputs").mapM pair
  for (s, w) in inputs do
    if s = 0 || s > k || w = 0 then throw "row setter must name a positive write at or before its slot"
  distinct inputs "row input setter"
  return ⟨← nat j "row", ← j.getObjValAs? Bool "live",
    ← j.getObjValAs? (Option Nat) "value", inputs⟩

def readPart (c : Config n) (k : Nat) (j : Json) : Except String (Nat × WPart (sig n)) := do
  let a ← nat j "audience"
  if !c.audiences.any (fun x => x.id == a) then throw "part has undeclared audience"
  let uniques ← j.getObjValAs? (List Nat) "unique_claims"
  let owners ← (← j.getObjValAs? (List Json) "owner_creations").mapM pair
  distinct uniques "unique claim"
  distinct owners "owner creation"
  let writes ← j.getObjValAs? (List Nat) "writes"
  distinct writes "write number"
  if writes.any (· == 0) then throw "write numbers must be positive"
  for (_, w) in owners do
    if w ∉ writes then throw "owner creation names no write in its part"
  let rows ← (← j.getObjValAs? (List Json) "rows").mapM (readRow k)
  distinct (rows.map (·.id)) "row update"
  return (a, ⟨← nat j "version", uniques.map Sum.inl ++ (owners.map (fun p => Sum.inr p.1)).eraseDups, ⟨writes, rows, owners⟩, ← nat j "read_through"⟩)

def readSlot (c : Config n) (k : Nat) (j : Json) : Except String (ClaimRecord String × Slot (sig n)) := do
  let claim ← positive j "claim"
  let d ← nat j "device"
  let slot ← match ← j.getObjValAs? String "kind" with
    | "admin" => pure (.admin d (← readEntry n (← j.getObjVal? "entry")))
    | "writes" => do
      let parts ← (← j.getObjValAs? (List Json) "parts").mapM (readPart c k)
      distinct (parts.map (·.1)) "part audience"
      pure (.writes d (← nat j "key_gen") (fun a => (parts.find? (fun p => p.1 == a)).map (·.2)))
    | _ => throw "unknown slot kind"
  return (⟨claim, ← j.getObjValAs? String "digest"⟩, slot)

def readApply (j : Json) : Except String Json := do
  let n ← nat j "member_count"
  let c ← readConfig n j
  let raw ← j.getObjValAs? (List Json) "slots"
  let entries ← raw.zipIdx.mapM fun (s, k) => readSlot c (k + 1) s
  for (_, x) in entries do
    match x with
    | .writes _ _ parts =>
      for a in c.audiences do
        if let some p := parts a.id then
          for row in p.batch.rows do
            for (s, w) in row.inputs do
              let some (_, source) := entries[s - 1]? | throw "row setter outside history"
              match source with
              | .writes _ _ ps =>
                let some sourcePart := ps a.id | throw "row setter has no part for its audience"
                if w ∉ sourcePart.batch.writes then throw "row setter names no write in its part"
              | _ => throw "row setter does not name a writes slot"
    | _ => pure ()
  return SequenceApply.run c entries

/-- Metadata is authenticated outside this runner; digest strings are SHA-256
tokens supplied by the caller, not hashes of JSON serialization. -/
def readClaim (j : Json) : Except String (Nat × Nat × String) := do
  return (← nat j "device", ← positive j "number", ← j.getObjValAs? String "bytes")

def readClaimRecord (j : Json) : Except String (Nat × ClaimRecord String) := do
  match (← j.getArr?).toList with
  | [d, n, h] =>
    let number ← fromJson? n
    if number = 0 then throw "snapshot claim number must be positive; omit devices with no claim"
    return (← fromJson? d, ⟨number, ← fromJson? h⟩)
  | _ => throw "expected [device, claim number, digest]"

def readSettle (j : Json) : Except String Json := do
  let claim ← j.getObjVal? "recorded"
  let own ← readClaim claim
  let slot ← positive claim "slot"
  let digest ← claim.getObjValAs? String "digest"
  let current ← match ← j.getObjVal? "current" with
    | .null => pure none
    | value => some <$> readClaim value
  if let some x := current then
    if x.2.2 = own.2.2 && (x.1 != own.1 || x.2.1 != own.2.1) then
      throw "equal bytes must have equal authenticated metadata"
  let floor ← j.getObjVal? "floor"
  let start ← nat floor "first_kept"
  let claims ← (← floor.getObjValAs? (List Json) "last_claims").mapM readClaimRecord
  distinct (claims.map (·.1)) "snapshot device"
  let covered := (claims.find? (fun c => c.1 == own.1)).map (·.2)
  let another := fun (x : Nat × Nat × String) => decide (x.1 = own.1)
  return toJson (match Settle.settle start covered slot own own.2.1 digest another current with
    | .landed => "landed" | .notLanded => "notLanded" | .retry => "retry" | .copy => "copy")

def readRead (j : Json) : Except String Json := do
  let applied ← nat j "applied"
  let fetched ← j.getObjValAs? (List Nat) "fetched"
  distinct fetched "fetched slot"
  if fetched.any (· == 0) then throw "fetched slots must be positive"
  let start ← nat j "first_kept"
  match Device.checkedSlots (← j.getObjValAs? Bool "stopped") applied start fetched with
  | none => return Json.mkObj [("reload", toJson true), ("apply", toJson ([] : List Nat))]
  | some slots => return Json.mkObj [("reload", toJson false), ("apply", toJson slots)]

/-- `ReadPass.pass`, with the floor check passing once the history held
reaches every slot that announced a snapshot the floor names. -/
def readPass (j : Json) : Except String Json := do
  let applied ← nat j "applied"
  let stop ← nat j "stop"
  if stop ≤ applied then throw "reading stops after the applied slot"
  let why ← match ← j.getObjValAs? String "why" with
    | "missing" => pure ReadPass.Stop.missing
    | "fault" => pure ReadPass.Stop.fault
    | _ => throw "unknown stop"
  let (floor, named) ← match ← j.getObjVal? "floor" with
    | .null => pure (none, [])
    | floor => do
      let named ← floor.getObjValAs? (List Nat) "named"
      if named.any (· == 0) then throw "named snapshots' slots must be positive"
      pure (some ⟨← positive floor "first", ← nat floor "at"⟩, named)
  let check := fun n => named.all (· ≤ n)
  return match ReadPass.pass check applied stop why (← nat j "known") floor with
    | .reload => toJson "reload"
    | .synced through => Json.mkObj [("synced", toJson through)]
    | .stops slot => Json.mkObj [("stops", toJson slot)]
    | .floorDamaged => toJson "floorDamaged"

/-- `FloorCheck.check`, with the floor's check passing once the history held
reaches every slot that announced a snapshot the floor names. -/
def readFloorCheck (j : Json) : Except String Json := do
  let applied ← nat j "applied"
  let covers ← nat j "covers"
  let floor ← j.getObjVal? "floor"
  let first ← positive floor "first"
  let reach ← nat floor "at"
  let named ← floor.getObjValAs? (List Nat) "named"
  if named.any (· == 0) then throw "named snapshots' slots must be positive"
  if first > covers + 1 then throw "the floor's store snapshot must cover first - 1"
  let missing ← j.getObjValAs? (List Nat) "missing"
  distinct missing "missing slot"
  let present := fun a => !missing.contains a
  let announced := fun n => named.all (· ≤ n)
  return match FloorCheck.check present announced applied covers ⟨first, reach⟩ with
    | .accepted => toJson "accepted"
    | .stops slot => Json.mkObj [("stops", toJson slot)]
    | .floorDamaged => toJson "floorDamaged"

def readEndSearch (j : Json) : Except String Json := do
  let present ← j.getObjValAs? (List Nat) "present"
  distinct present "present slot"
  return toJson (ReadPass.locateEnd (fun i => present.contains i) (← nat j "start"))

def readSelection (j : Json) : Except String (Reload.Selection Nat) := do
  let slot ← positive j "slot"
  let covers ← nat j "covers"
  if covers ≥ slot then throw "snapshot coverage must precede its announcement"
  return ⟨slot, ← nat j "audience", covers⟩

def readSelectReload (j : Json) : Except String Json := do
  let candidates ← (← j.getObjValAs? (List Json) "candidates").mapM readSelection
  return toJson ((Reload.newest candidates).map (·.slot))

/-- Bytes carry the containing slot in this projection. Timestamp and schema
are units/zero because Past does not inspect either. -/
abbrev Original := Causality.Original Nat Unit Nat

def readOriginal (j : Json) : Except String Original := do
  return ⟨← nat j "author", ← positive j "number", (), 0,
    ← nat j "read_through", ← positive j "slot"⟩

def readPast (j : Json) : Except String Json := do
  let writes ← (← j.getObjValAs? (List Json) "writes").mapM readOriginal
  distinct (writes.map fun w => (w.device, w.number)) "authored write"
  for w in writes do
    if w.bytes ≤ w.readThrough then throw "published write must follow its authored read"
    for a in writes do
      if a.bytes == w.bytes && a.device != w.device then throw "one slot must have one author"
      if a.device == w.device && a.number < w.number then
        if w.bytes < a.bytes || w.readThrough < a.readThrough then
          throw "publication violates own-number order or monotone authored reads"
  return toJson (writes.map fun w => writes.zipIdx.filterMap fun (a, i) =>
    if Causality.Past (·.bytes) w a then some i else none)

open QueueReload ReaderExamples in
/-- Rust supplies original headers, installed rows and membership, and counted
replacement slots. Keys are numbered injectively for the model's SQL-key
projection; cryptography and SQL extraction remain outside this adapter. -/
def readQueueReload (j : Json) : Except String Json := do
  match ← j.getObjValAs? String "scenario" with
  | "reset" =>
    let queue ← j.getObjValAs? (List Json) "queue"
    let after ← j.getObjVal? "after"
    let rows ← j.getObjValAs? (List String) "loaded_rows"
    let keys := (rows ++ (← (queue ++ [after]).mapM (·.getObjValAs? String "key"))).eraseDups
    let read (h : Json) : Except String (Write sig Unit) := do
      let key ← h.getObjValAs? String "key"
      return ⟨(), ← positive h "number", (), ← nat h "schema", ← nat h "read_through",
        fun _ => some (keys.idxOf key)⟩
    let originals ← queue.mapM read
    let appended ← read after
    let target ← nat j "target"
    let reset ← nat j "reset"
    let version ← nat j "version"
    let loaded : Reader sig := ⟨target, ledger0, { aud0 with lastReset := reset, version },
      rows.map keys.idxOf, fun _ => none⟩
    let state : State sig Unit := ⟨⟨← nat j "applied", appended.number, originals⟩, [()], fun _ => []⟩
    let plan : Plan sig := ⟨target, [()], fun _ => some .reset⟩
    let installed := install rules (fun _ => none) (fun _ _ => true) state plan (fun _ => loaded)
    return Json.mkObj [
      ("retained", toJson installed.authored.queue.length),
      ("replayed", toJson (installed.rows ()).length),
      ("after_replayed", toJson (rebuild rules (fun _ => none) (fun _ _ => true) () loaded
        (originals ++ [appended])).length)]
  | "breakingRaise" =>
    let before ← j.getObjValAs? (List String) "before_rows"
    let loaded ← j.getObjValAs? (List String) "loaded_rows"
    let candidate ← j.getObjValAs? String "candidate"
    let keys := (candidate :: before ++ loaded).eraseDups
    let versions ← j.getObjValAs? (List Nat) "queued_versions"
    let version ← nat j "version"
    return Json.mkObj [
      ("before_allowed", toJson (permission rules QueueReloadExamples.freshKey
        ledger0 (before.map keys.idxOf) () () (keys.idxOf candidate))),
      ("after_allowed", toJson (permission rules QueueReloadExamples.freshKey
        ledger0 (loaded.map keys.idxOf) () () (keys.idxOf candidate))),
      ("new_schema", toJson (versions.all (· == version)))]
  | "newlyReadable" =>
    let before ← j.getObjValAs? (List String) "before_rows"
    let loaded ← j.getObjValAs? (List String) "loaded_rows"
    let candidate ← j.getObjValAs? String "candidate"
    let existing ← j.getObjValAs? String "existing"
    let keys := (candidate :: existing :: before ++ loaded).eraseDups
    let oldLedger := { QueueReloadExamples.circleLedger with aux := ← j.getObjValAs? Bool "before_member" }
    let newLedger := { QueueReloadExamples.circleLedger with aux := ← j.getObjValAs? Bool "after_member" }
    let check := permission QueueReloadExamples.circleRules QueueReloadExamples.freshKey
    return Json.mkObj [
      ("before_allowed", toJson (check oldLedger (before.map keys.idxOf) true () (keys.idxOf candidate))),
      ("after_allowed", toJson (check newLedger (loaded.map keys.idxOf) true () (keys.idxOf candidate))),
      ("empty_key_allowed", toJson (check newLedger (before.map keys.idxOf) true () (keys.idxOf existing))),
      ("loaded_key_allowed", toJson (check newLedger (loaded.map keys.idxOf) true () (keys.idxOf existing)))]
  | "selfReplacement" =>
    let replacements ← j.getObjValAs? (List Nat) "replacements"
    distinct replacements "replacement slot"
    let history : Nat → Slot sig := fun slot =>
      if slot ∈ replacements then .admin () (.replaceKey ()) else .writes () 0 (fun _ => none)
    let old := ledgerAt rules history (← nat j "read_through")
    let currentSlot ← nat j "current"
    let current := ledgerAt rules history currentSlot
    let later := ledgerAt rules history (← nat j "later")
    let oldGeneration ← nat j "old_generation"
    let newGeneration ← nat j "new_generation"
    let after : Write sig Unit := ⟨(), ← positive j "after_number", (), ← nat j "after_schema",
      ← nat j "after_read_through", fun _ => none⟩
    return Json.mkObj [
      ("old_authenticates", toJson (counts old () oldGeneration)),
      ("new_authenticates", toJson (counts old () newGeneration)),
      ("old_counts", toJson (counts current () oldGeneration)),
      ("new_counts", toJson (counts current () newGeneration)),
      ("after_send", toJson (canSendOriginal rules history currentSlot after newGeneration)),
      ("later_counts", toJson (counts later () newGeneration))]
  | _ => throw "unknown queue reload scenario"

def readMemberReplacement (j : Json) : Except String Json := do
  let active ← nat j "active"
  let candidate ← nat j "candidate"
  if active = candidate then throw "candidate must be fresh"
  let current ← j.getObjValAs? (Option Nat) "current"
  let (paused, active, candidate) := match MemberKeyReplacement.resolve active candidate current with
    | .blocked => (true, active, some candidate)
    | .activate => (true, candidate, none)
    | .undo => (false, active, none)
  return Json.mkObj [("paused", toJson paused), ("active", toJson active),
    ("candidate", toJson candidate)]

/-- Timestamp upper bounds and applicability come from authenticated Rust input.
Coverage is monotone in announcement order; candidates arrive newest first.
The answer is the floor one audience gets: the snapshot it names and its
`first`, from the current floor's `first`. -/
def readRetention (j : Json) : Except String Json := do
  let candidates ← (← j.getObjValAs? (List Json) "snapshots").mapM fun item => do
    let slot ← positive item "slot"
    let covers ← nat item "covers"
    if covers ≥ slot then throw "coverage must precede its announcement"
    return ((⟨slot, covers, ← nat item "announced_at"⟩ : Retention.Snapshot),
      ← item.getObjValAs? Bool "usable")
  distinct (candidates.map (·.1.slot)) "announcement slot"
  for (newer, older) in candidates.zip (candidates.drop 1) do
    if newer.1.slot ≤ older.1.slot || newer.1.covers < older.1.covers then
      throw "announcements must be newest first with monotone coverage"
  let usable := fun s => candidates.any fun (candidate, applies) => candidate == s && applies
  let snapshots := candidates.map (·.1)
  let mature := (Retention.choose snapshots usable (← nat j "grace") (← nat j "time")).map
    Retention.Snapshot.covers
  let named := match Retention.newest snapshots usable with
    | none => Json.null
    | some s => Json.mkObj [("slot", toJson s.slot), ("covers", toJson s.covers)]
  return Json.mkObj [("named", named),
    ("first", toJson (Retention.floorFirst (← positive j "first") [mature]))]

/-- Copy slots and the captured position come from the actual sealed Rust
history. The scan and outcome are the functions proved in `JoinScan`. -/
def readJoinScan (j : Json) : Except String Json := do
  let copies ← j.getObjValAs? (List Nat) "copies"
  distinct copies "copy slot"
  -- The slots with a copy for another pair of the request's member.
  let others ← j.getObjValAs? (List Nat) "others"
  distinct others "other pair's copy slot"
  let first ← positive j "first"
  let head ← nat j "head"
  let capturedAt ← nat j "captured_at"
  if capturedAt > head || first > capturedAt + 1 then throw "invalid floor capture"
  if (copies ++ others).any (fun c => c = 0 || head < c) then throw "copy outside claimed history"
  let scanned ← positive j "scanned"
  let copy := fun slot => decide (slot ∈ copies)
  let other := fun slot => decide (slot ∈ others)
  let result := JoinScan.run copy other (fun _ => JoinScan.view copy other first head capturedAt)
    0 ⟨scanned, false, false⟩ (head + 2)
  let key ← match result with
    | .key => pure true
    | .endOfSequence _ => pure false
    | .advance _ => throw "scan did not reach its target"
  -- `reach` says the check reached the shared location with the access the
  -- join has proven; one that did not ends the join before its keys open.
  return toJson (match JoinScan.outcome key (← j.getObjValAs? Bool "pending")
      (← j.getObjValAs? Bool "reach") with
    | .waiting => "Waiting" | .admitted => "Admitted" | .declined => "Declined")

def run (j : Json) : Except String Json := do
  match ← j.getObjValAs? String "kind" with
  | "settle" => readSettle j
  | "read" => readRead j
  | "readPass" => readPass j
  | "endSearch" => readEndSearch j
  | "floorCheck" => readFloorCheck j
  | "joinScan" => readJoinScan j
  | "retention" => readRetention j
  | "floor" =>
    let audiences ← (← j.getObjValAs? (List Json) "audiences").mapM fun item => do
      return (⟨← item.getObjValAs? Bool "parts", ← item.getObjValAs? Bool "announced",
        ← item.getObjValAs? (Option Nat) "coverage"⟩ : Retention.FloorAudience)
    return toJson (Retention.floorOver audiences)
  | "selectReload" => readSelectReload j
  | "apply" => readApply j
  | "past" => readPast j
  | "keys" => SequenceKeys.readKeys j
  | "keyCustody" => SequenceKeys.readCustody j
  | "memberReplacement" => readMemberReplacement j
  | "rotation" => SequenceKeys.readRotation j
  | "queueReload" => readQueueReload j
  | "inviteLifecycle" => SequenceInvites.readCase j
  | "circleLifecycle" => SequenceCircles.readCase j
  | _ => throw "unknown case kind"

/-- The runner's entry point. A `batch` holds `cases`, each a case of any other
kind, and answers an array with the answer of each in order, so that one
process checks many histories. -/
def runBatchable (j : Json) : Except String Json := do
  match j.getObjValAs? String "kind" with
  | .ok "batch" =>
    let cases ← j.getObjValAs? (List Json) "cases"
    let mut answers := #[]
    for (c, i) in cases.zipIdx do
      match run c with
      | .ok answer => answers := answers.push answer
      | .error e => throw s!"batch case {i}: {e}"
    return Json.arr answers
  | _ => run j

end SequenceJson
