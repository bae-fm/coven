import SequenceJson

/-! Exercise the JSON entry point as well as the model decisions. An evaluation
failure fails the package build; these checks introduce no theorem axioms. -/
open Lean CovenSequence Lean.Json

namespace SequenceTests

def run (input : Json) : IO Json :=
  match SequenceJson.run input with
  | .ok value => pure value
  | .error e => throw (IO.userError e)

def equal (actual expected : Json) : IO Unit := do
  unless actual == expected do
    throw (IO.userError s!"expected {expected.compress}, got {actual.compress}")

def check (input expected : Json) : IO Unit := do equal (← run input) expected

def field (value : Json) (path : List String) : Except String Json := do
  match path with
  | [] => return value
  | key :: rest =>
    let child ← match value with
      | .arr xs => do
        let some i := key.toNat? | throw "array index must be numeric"
        let some x := xs[i]? | throw "array index out of range"
        pure x
      | _ => value.getObjVal? key
    field child rest

def checkField (value : Json) (path : List String) (expected : Json) : IO Unit := do
  match field value path with
  | .ok actual => equal actual expected
  | .error e => throw (IO.userError e)

def rejects (input : Json) : IO Unit := do
  match SequenceJson.run input with
  | .error _ => pure ()
  | .ok value => throw (IO.userError s!"unexpected acceptance: {value.compress}")

def current (device number : Nat) (bytes : String) : Json :=
  json% {"device":$(device),"number":$(number),"bytes":$(bytes)}

def settlement (slot start : Nat) (covered : Option (Nat × String)) (read : Option Json) : Json :=
  let claims := covered.toList.map fun (n, h) => json% [0,$(n),$(h)]
  json% {"kind":"settle",
    "recorded":{"device":0,"number":2,"slot":$(slot),"bytes":"ours","digest":"ours-hash"},
    "current":$(read),"floor":{"first_kept":$(start),"last_claims":$(claims ++ [json% [1,99,"remote-hash"]])}}

-- Exact bytes at the floor; authenticated different same-id claims detect
-- copies. Below the floor only the snapshot record may settle the claim.
#eval do
  let ours := some (current 0 2 "ours")
  check (settlement 2 0 none ours) (toJson "landed")
  check (settlement 2 2 none ours) (toJson "landed")
  check (settlement 2 2 (some (3,"other-hash")) ours) (toJson "landed")
  check (settlement 2 2 (some (9,"remote")) (some (current 1 2 "other"))) (toJson "notLanded")
  check (settlement 2 2 none (some (current 0 2 "other"))) (toJson "copy")
  check (settlement 2 2 none (some (current 0 3 "other"))) (toJson "copy")
  check (settlement 2 2 none (some (current 0 1 "earlier"))) (toJson "copy")
  check (settlement 2 2 (some (9,"remote")) none) (toJson "retry")
  check (settlement 2 3 (some (2,"ours-hash")) none) (toJson "landed")
  check (settlement 2 3 (some (2,"other-hash")) none) (toJson "copy")
  for digest in ["ours-hash", "other-hash"] do
    check (settlement 2 3 (some (3,digest)) ours) (toJson "copy")
    check (settlement 2 3 (some (1,digest)) ours) (toJson "notLanded")
  check (settlement 2 3 none ours) (toJson "notLanded")
  check (settlement 2 3 (some (1,"earlier-hash")) none) (toJson "notLanded")
  check (settlement 2 3 (some (2,"other-hash")) ours) (toJson "copy")
  -- The other device's record cannot confirm ours.
  check (settlement 2 3 none none) (toJson "notLanded")

-- Another copy wins slot 41 with claim 1; deletion must not confirm the loser.
#eval check (json% {"kind":"settle",
  "recorded":{"device":0,"number":1,"slot":41,"bytes":"copy-a","digest":"hash-a"},
  "current":null,"floor":{"first_kept":42,"last_claims":[[0,1,"hash-b"]]}}) (toJson "copy")

-- checked_genuine and strict order: fetched arrival order does not skip gaps.
#eval do
  check (json% {"kind":"read","stopped":false,"applied":0,"fetched":[1,2],"first_kept":0})
    (json% {"reload":false,"apply":[1,2]})
  check (json% {"kind":"read","stopped":false,"applied":0,"fetched":[1,2],"first_kept":2})
    (json% {"reload":true,"apply":[]})
  check (json% {"kind":"read","stopped":false,"applied":1,"fetched":[3,1,2,5],"first_kept":2})
    (json% {"reload":false,"apply":[2,3]})
  check (json% {"kind":"read","stopped":false,"applied":1,"fetched":[3,4],"first_kept":1})
    (json% {"reload":false,"apply":[]})
  check (json% {"kind":"read","stopped":false,"applied":4,"fetched":[2,3,4],"first_kept":5})
    (json% {"reload":false,"apply":[]})
  check (json% {"kind":"read","stopped":false,"applied":0,"fetched":[],"first_kept":1})
    (json% {"reload":false,"apply":[]})
  check (json% {"kind":"read","stopped":false,"applied":0,"fetched":[],"first_kept":2})
    (json% {"reload":true,"apply":[]})

-- own_predecessor_is_read includes own writes outside the authored prefix;
-- intervening_write_not_read excludes later-published remote writes.
#eval do
  check (json% {"kind":"past","writes":[
    {"author":0,"number":1,"slot":1,"read_through":0},
    {"author":1,"number":1,"slot":2,"read_through":1},
    {"author":0,"number":2,"slot":3,"read_through":0},
    {"author":0,"number":3,"slot":3,"read_through":0},
    {"author":1,"number":2,"slot":4,"read_through":3}]})
    (json% [[],[0],[0],[0,2],[0,1,2,3]])
  -- Input order supplies output indices, not causal order.
  check (json% {"kind":"past","writes":[
    {"author":0,"number":2,"slot":4,"read_through":1},
    {"author":1,"number":1,"slot":2,"read_through":0},
    {"author":0,"number":1,"slot":1,"read_through":0}]}) (json% [[2],[],[]])
  check (json% {"kind":"past","writes":[]}) (json% [])
  check (json% {"kind":"past","writes":[
    {"author":3,"number":1,"slot":8,"read_through":0}]}) (json% [[]])

-- Unless a fixture supplies an earlier prefix, each write is authored after
-- applying all preceding fixture slots.
def authoredSlots (slots : List Json) : List Json := slots.zipIdx.map fun (slot, before) =>
  match slot.getObjValAs? String "kind" with
  | .ok "admin" => slot
  | .ok "writes" =>
    match slot.getObjValAs? (List Json) "parts" with
    | .error error => panic! error
    | .ok parts => slot.setObjVal! "parts" (toJson (parts.map fun p =>
        match p.getObjVal? "read_through" with
        | .ok _ => p
        | .error _ => p.setObjVal! "read_through" (toJson before)))
  | _ => panic! "fixture must name an admin or writes slot"

def applyCase (slots : List Json) : Json := json% {
  "kind":"apply", "member_count":3,
  "initial":{"name":"Household","members":[{"member":0,"role":"admin","key_gen":0},
    {"member":1,"role":"member","key_gen":0}],
    "devices":[{"device":0,"member":0},{"device":1,"member":1}]},
  "audiences":[{"audience":0,"version":1,"writers":[0,1,2]},
    {"audience":1,"version":0,"writers":[0]}],"slots":$(authoredSlots slots)}

def admin (device claim : Nat) (entry : Json) : Json := json% {
  "kind":"admin","device":$(device),"claim":$(claim),"digest":$(s!"{device}:{claim}"),"entry":$(entry)}

def writes (device claim generation : Nat) (parts : List Json) : Json := json% {
  "kind":"writes","device":$(device),"claim":$(claim),"digest":$(s!"{device}:{claim}"),
  "key_gen":$(generation),"parts":$(parts)}

def part (audience version : Nat) (unique owners numbers : List Nat) (rows : List Json) : Json := json% {
  "audience":$(audience),"version":$(version),"unique_claims":$(unique),
  "owner_creations":$(owners.flatMap fun r => numbers.map fun w => [r,w]),
  "writes":$(numbers),"rows":$(rows)}

def row (id : Nat) (live : Bool) (value : Option Nat) (inputs : List (List Nat)) : Json := json% {
  "row":$(id),"live":$(live),"value":$(value),"inputs":$(inputs)}

-- first_slot_wins and owner_stays use distinct namespaces, per audience.
-- older_loser_returns: deleting row 1 reveals row 2 ahead of new row 3.
#eval do
  let result ← run (applyCase [
    writes 0 1 0 [part 0 1 [7] [7] [1] [row 1 true (some 7) [[1,1]]]],
    writes 1 1 0 [part 0 0 [7] [7] [1] [row 2 true (some 7) [[2,1]]]],
    writes 0 2 0 [part 0 1 [7] [7] [2,3]
      [row 1 false (some 7) [[1,1]], row 3 true (some 7) [[3,3]]]],
    writes 0 3 0 [part 1 0 [7] [7] [4] [row 4 true (some 7) [[4,4]]]]])
  checkField result ["slots","0","audiences","0","live_winners"] (json% [[7,1]])
  checkField result ["slots","1","audiences","0","live_winners"] (json% [[7,1]])
  checkField result ["slots","2","audiences","0","live_winners"] (json% [[7,2]])
  checkField result ["audiences","0","unique_claims"] (json% [[7,1]])
  checkField result ["audiences","0","owner_claims"] (json% [[7,1]])
  checkField result ["audiences","1","owner_claims"] (json% [[7,4]])
  checkField result ["audiences","0","owner_creations"] (json% [[7,1,1,0,0]])
  checkField result ["audiences","1","owner_creations"] (json% [[7,4,4,0,0]])
  checkField result ["ledger","last_claims"] (json% [[0,3,"0:3"],[1,1,"1:1"]])

-- first_after_release without a surviving loser, and disjoint permanent
-- namespaces even when their numeric keys coincide.
#eval do
  let result ← run (applyCase [
    writes 0 1 0 [part 0 1 [7] [] [1] [row 1 true (some 7) [[1,1]]]],
    writes 0 2 0 [part 0 1 [] [7] [2] [row 1 false (some 7) [[1,1]]]],
    writes 1 1 0 [part 0 1 [7] [7] [1] [row 2 true (some 7) [[3,1]]],
      part 1 0 [7] [7] [1] []]])
  checkField result ["slots","1","audiences","0","live_winners"] (json% [[7,null]])
  checkField result ["audiences","0","live_winners"] (json% [[7,2]])
  checkField result ["audiences","0","unique_claims"] (json% [[7,1]])
  checkField result ["audiences","0","owner_claims"] (json% [[7,2]])
  checkField result ["audiences","0","refused"] (json% [])
  checkField result ["audiences","1","refused"] (json% [3])

-- Ownership selects the lower original number even when candidates arrive reversed.
#eval do
  let result ← run (applyCase [
    writes 0 1 0 [part 0 1 [] [7] [2,1] []],
    writes 1 1 0 [part 0 1 [] [7] [1] []]])
  checkField result ["slots","0","audiences","0","owner_creations"] (json% [[7,1,1,0,0]])
  checkField result ["audiences","0","owner_creations"] (json% [[7,1,1,0,0]])

-- All three cut-offs consume refused parts without taking claims or rows.
#eval do
  for entry in [json% {"kind":"removeDevice","device":1},
                json% {"kind":"removeMember","member":1},
                json% {"kind":"replaceKey","member":1}] do
    let result ← run (applyCase [admin 0 1 entry,
      writes 1 1 0 [part 0 1 [8] [9] [1] [row 1 true (some 8) [[2,1]]]]])
    checkField result ["audiences","0","refused"] (json% [2])
    checkField result ["audiences","0","unique_claims"] (json% [])
    checkField result ["audiences","0","owner_claims"] (json% [])
    checkField result ["audiences","0","rows"] (json% [])
    checkField result ["ledger","last_claims"] (json% [[0,1,"0:1"],[1,1,"1:1"]])
    checkField result ["ledger","refused"] (json% [])
  let result ← run (applyCase [admin 0 1 (json% {"kind":"replaceKey","member":1}),
    writes 1 1 1 [part 0 1 [8] [] [1] [row 1 true (some 8) [[2,1]]]]])
  checkField result ["audiences","0","live_winners"] (json% [[8,1]])
  checkField result ["ledger","key_generations"] (json% [[0,0],[1,1],[2,0]])

-- A removed member id cannot return, even through a fresh device.
#eval do
  let result ← run (applyCase [admin 0 1 (json% {"kind":"removeMember","member":1}),
    admin 0 2 (json% {"kind":"admitMember","member":1,"role":"member","device":2}),
    admin 2 1 (json% {"kind":"addDevice","device":2,"member":1,"replaces":null}),
    writes 1 1 0 [part 0 1 [7] [] [] []],
    writes 2 2 0 [part 0 1 [7] [] [] []]])
  checkField result ["ledger","removed"] (json% [1])
  checkField result ["ledger","retired"] (json% [1])
  checkField result ["ledger","refused"] (json% [2,3])
  checkField result ["audiences","0","refused"] (json% [4,5])
  checkField result ["audiences","0","unique_claims"] (json% [])

-- Re-inviting a removed person uses a member id with no prior membership;
-- the admission registers their device.
#eval do
  let result ← run (applyCase [
    admin 0 1 (json% {"kind":"removeMember","member":1}),
    admin 0 2 (json% {"kind":"admitMember","member":2,"role":"member","device":2}),
    writes 2 1 0 [part 0 1 [7] [] [] []]])
  checkField result ["ledger","members"] (json% [[0,"admin"],[2,"member"]])
  checkField result ["ledger","retired"] (json% [1])
  checkField result ["ledger","devices"] (json% [[0,0],[1,1],[2,2]])
  checkField result ["ledger","refused"] (json% [])
  checkField result ["audiences","0","unique_claims"] (json% [[7,3]])

-- An admission registers only a fresh device, never its own author, and not
-- for a current member.
#eval do
  let result ← run (applyCase [
    admin 0 1 (json% {"kind":"admitMember","member":2,"role":"member","device":1}),
    admin 0 2 (json% {"kind":"admitMember","member":2,"role":"member","device":0}),
    admin 0 3 (json% {"kind":"admitMember","member":1,"role":"member","device":2}),
    admin 0 4 (json% {"kind":"admitMember","member":2,"role":"member","device":2})])
  checkField result ["ledger","devices"] (json% [[0,0],[1,1],[2,2]])
  checkField result ["ledger","refused"] (json% [1,2,3])

-- A member whose last device was removed registers from the fresh device.
#eval do
  let result ← run (applyCase [
    admin 1 1 (json% {"kind":"removeDevice","device":1}),
    admin 2 1 (json% {"kind":"addDevice","device":2,"member":1,"replaces":null}),
    writes 2 2 0 [part 0 1 [7] [] [] []]])
  checkField result ["slots","0","ledger","removed"] (json% [1])
  checkField result ["ledger","devices"] (json% [[0,0],[1,1],[2,1]])
  checkField result ["ledger","refused"] (json% [])
  checkField result ["ledger","last_claims"] (json% [[1,1,"1:1"],[2,2,"2:2"]])
  checkField result ["audiences","0","unique_claims"] (json% [[7,3]])

-- The admin role survives removal of all devices. Either member can recover
-- with its current key; an inactive former device cannot authorize entries.
#eval do
  let result ← run (applyCase [
    admin 0 1 (json% {"kind":"removeDevice","device":0}),
    admin 1 1 (json% {"kind":"removeDevice","device":1}),
    admin 0 2 (json% {"kind":"admitMember","member":2,"role":"member","device":5}),
    admin 2 1 (json% {"kind":"addDevice","device":2,"member":1,"replaces":null}),
    admin 3 1 (json% {"kind":"addDevice","device":3,"member":0,"replaces":null}),
    admin 3 2 (json% {"kind":"admitMember","member":2,"role":"member","device":4})])
  checkField result ["ledger","devices"] (json% [[0,0],[1,1],[2,1],[3,0],[4,2]])
  checkField result ["ledger","removed"] (json% [0,1])
  checkField result ["ledger","refused"] (json% [3])

-- Neither an admin nor a member may register another installation's id,
-- even for their own member. A refused attempt leaves that id available.
#eval do
  for (device, member) in ([(0,0), (0,1), (1,1)] : List (Nat × Nat)) do
    let result ← run (applyCase [
      admin device 1 (json% {"kind":"addDevice","device":2,"member":$(member),"replaces":null}),
      admin 2 1 (json% {"kind":"addDevice","device":2,"member":$(member),"replaces":null})])
    checkField result ["slots","0","ledger","devices"] (json% [[0,0],[1,1]])
    checkField result ["ledger","refused"] (json% [1])
    checkField result ["ledger","devices"] (json% [[0,0],[1,1],[2,$(member)]])

-- Registered ids cannot register again, including initial ids, removed ids,
-- and attempts to bind the id to another member.
#eval do
  for member in [0,1] do
    let result ← run (applyCase [
      admin 1 1 (json% {"kind":"addDevice","device":1,"member":$(member),"replaces":null}),
      admin 2 1 (json% {"kind":"addDevice","device":2,"member":1,"replaces":null}),
      admin 2 2 (json% {"kind":"addDevice","device":2,"member":$(member),"replaces":null}),
      admin 0 1 (json% {"kind":"removeDevice","device":2}),
      admin 2 3 (json% {"kind":"addDevice","device":2,"member":$(member),"replaces":null})])
    checkField result ["ledger","devices"] (json% [[0,0],[1,1],[2,1]])
    checkField result ["ledger","removed"] (json% [2])
    checkField result ["ledger","refused"] (json% [1,3,5])

-- Registration needs current membership; a removed member cannot return by
-- registering a new device, and other unregistered admin authors are refused.
#eval do
  let result ← run (applyCase [
    admin 2 1 (json% {"kind":"addDevice","device":2,"member":2,"replaces":null}),
    admin 0 1 (json% {"kind":"removeMember","member":1}),
    admin 2 2 (json% {"kind":"addDevice","device":2,"member":1,"replaces":null}),
    admin 2 3 (json% {"kind":"replaceKey","member":0}),
    admin 2 4 (json% {"kind":"removeDevice","device":0}),
    admin 2 5 (json% {"kind":"admitMember","member":2,"role":"admin","device":3})])
  checkField result ["ledger","devices"] (json% [[0,0],[1,1]])
  checkField result ["ledger","removed"] (json% [1])
  checkField result ["ledger","refused"] (json% [1,3,4,5,6])
  checkField result ["ledger","key_generations"] (json% [[0,0],[1,0],[2,0]])

-- Members replace their own keys and remove their own devices; an active
-- admin can do both for another member. Replaced-key writes remain refused.
#eval do
  for device in [0,1] do
    let result ← run (applyCase [
      admin device 1 (json% {"kind":"replaceKey","member":1}),
      writes 1 2 0 [part 0 1 [7] [] [] []],
      writes 1 3 1 [part 0 1 [8] [] [] []],
      admin device 4 (json% {"kind":"removeDevice","device":1})])
    checkField result ["ledger","key_generations"] (json% [[0,0],[1,1],[2,0]])
    checkField result ["ledger","removed"] (json% [1])
    checkField result ["ledger","refused"] (json% [])
    checkField result ["audiences","0","refused"] (json% [2])
    checkField result ["audiences","0","unique_claims"] (json% [[8,3]])
  let result ← run (applyCase [
    admin 2 1 (json% {"kind":"addDevice","device":2,"member":1,"replaces":null}),
    admin 1 1 (json% {"kind":"removeDevice","device":2})])
  checkField result ["ledger","removed"] (json% [2])
  checkField result ["ledger","refused"] (json% [])

-- Other members' devices and keys, membership and roles require an admin.
#eval do
  let result ← run (applyCase [
    admin 1 1 (json% {"kind":"removeDevice","device":0}),
    admin 1 2 (json% {"kind":"replaceKey","member":0}),
    admin 1 3 (json% {"kind":"admitMember","member":2,"role":"member","device":5}),
    admin 1 4 (json% {"kind":"removeMember","member":1}),
    admin 1 5 (json% {"kind":"changeRole","member":1,"role":"admin"}),
    admin 0 1 (json% {"kind":"removeDevice","device":1}),
    admin 1 6 (json% {"kind":"replaceKey","member":1})])
  checkField result ["ledger","members"] (json% [[0,"admin"],[1,"member"]])
  checkField result ["ledger","key_generations"] (json% [[0,0],[1,0],[2,0]])
  checkField result ["ledger","removed"] (json% [1])
  checkField result ["ledger","refused"] (json% [1,2,3,4,5,7])

-- last_admin_refused, applied_membership_authorized, and repeated identical
-- refused slots with distinct claim numbers.
#eval do
  let result ← run (applyCase [admin 0 1 (json% {"kind":"removeMember","member":0}),
    admin 0 2 (json% {"kind":"removeMember","member":0}),
    admin 0 3 (json% {"kind":"changeRole","member":0,"role":"member"}),
    admin 1 1 (json% {"kind":"admitMember","member":2,"role":"admin","device":5}),
    admin 0 4 (json% {"kind":"changeRole","member":1,"role":"admin"}),
    admin 0 5 (json% {"kind":"removeMember","member":0})])
  checkField result ["ledger","refused"] (json% [1,2,3,4])
  checkField result ["ledger","members"] (json% [[1,"admin"]])
  checkField result ["ledger","last_claims"] (json% [[0,5,"0:5"],[1,1,"1:1"]])
  checkField result ["slots","1","ledger","last_claims"] (json% [[0,2,"0:2"]])

-- An admitted member is absent after removal, but the ledger still records
-- which device's claim landed, as in `admin_state_cannot_settle`.
#eval do
  let result ← run (applyCase [
    admin 0 1 (json% {"kind":"admitMember","member":2,"role":"member","device":2}),
    admin 0 2 (json% {"kind":"removeMember","member":2})])
  checkField result ["ledger","members"] (json% [[0,"admin"],[1,"member"]])
  checkField result ["ledger","last_claims"] (json% [[0,2,"0:2"]])
  check (settlement 1 3 (some (2,"ours-hash")) none) (toJson "landed")

-- Copies may repeat or decrease numbers. The ledger retains the greatest
-- number and its digest, takes the later digest on a tie, and includes refusals.
#eval do
  let claim := fun (number : Nat) (digest : String) => json% {
    "kind":"admin","device":0,"claim":$(number),"digest":$(digest),
    "entry":{"kind":"removeMember","member":0}}
  let result ← run (applyCase [claim 2 "a", claim 1 "lower", claim 2 "b", claim 3 "higher"])
  checkField result ["slots","1","ledger","last_claims"] (json% [[0,2,"a"]])
  checkField result ["slots","2","ledger","last_claims"] (json% [[0,2,"b"]])
  checkField result ["ledger","last_claims"] (json% [[0,3,"higher"]])
  checkField result ["ledger","refused"] (json% [1,2,3,4])
  -- Feed actual ledger output back into settlement, including on an equal-number tie.
  let .ok claims := field result ["slots","2","ledger","last_claims"]
    | throw (IO.userError "missing ledger claims")
  for (digest, verdict) in [("a", "copy"), ("b", "landed")] do
    check (json% {"kind":"settle",
      "recorded":{"device":0,"number":2,"slot":3,"bytes":"recorded","digest":$(digest)},
      "current":null,"floor":{"first_kept":4,"last_claims":$(claims)}}) (toJson verdict)

-- Version and write permission are checked separately for each audience.
#eval do
  let result ← run (applyCase [writes 1 1 0 [part 0 2 [7] [] [] [], part 1 0 [8] [] [] []],
    writes 0 1 0 [part 0 0 [9] [] [] []],
    writes 9 1 0 [part 0 0 [10] [] [] []]])
  checkField result ["audiences","0","refused"] (json% [1,3])
  checkField result ["audiences","1","refused"] (json% [1])
  checkField result ["audiences","0","unique_claims"] (json% [[9,2]])
  checkField result ["ledger","last_claims"] (json% [[0,1,"0:1"],[1,1,"1:1"],[9,1,"9:1"]])
  let empty ← run (applyCase [])
  checkField empty ["slots"] (json% [])
  checkField empty ["audiences","0","version"] (toJson (1 : Nat))

-- latest input setter, within-slot number order, then primary-key rank;
-- empty, deleted and uncounted-input candidates cannot win.
#eval do
  let result ← run (applyCase [
    writes 0 1 0 [part 0 1 [] [] [1,2] [row 8 true (some 7) [[1,1]]]],
    writes 1 1 0 [part 1 0 [] [] [1] []],
    writes 0 2 0 [part 0 1 [] [] [3,4] [
      row 8 true (some 7) [[1,1],[3,4]], row 9 true (some 7) [[3,3]],
      row 2 true (some 7) [[3,3]], row 1 true (some 7) [],
      row 0 false (some 7) [[1,1]]],
      part 1 0 [] [] [3] [row 4 true (some 8) [[2,1]]]],
    writes 0 3 0 [part 0 1 [] [] [5] [row 2 false (some 7) [[3,3]],
      row 9 false (some 7) [[3,3]],row 8 false (some 7) [[1,1],[3,4]]]]])
  checkField result ["slots","2","audiences","0","live_winners"] (json% [[7,2]])
  checkField result ["slots","2","audiences","1","live_winners"] (json% [[8,null]])
  checkField result ["audiences","0","live_winners"] (json% [[7,null]])

#eval do
  rejects (json% {"kind":"settle",
    "recorded":{"device":0,"number":1,"slot":1,"bytes":"a","digest":"h"},
    "current":null,"floor":{"first_kept":2,"last_claims":[[0,1]]}})
  rejects (json% {"kind":"settle",
    "recorded":{"device":0,"number":1,"slot":1,"bytes":"a","digest":"h"},
    "current":null,"floor":{"first_kept":2,"last_claims":[[0,0,"h"]]}})
  rejects (json% {"kind":"settle",
    "recorded":{"device":0,"number":1,"slot":1,"bytes":"a","digest":"h"},
    "current":null,"floor":{"first_kept":2,"last_claims":[[0,1,"a"],[0,1,"b"]]}})
  rejects (json% {"kind":"settle",
    "recorded":{"device":0,"number":1,"slot":1,"bytes":"a","digest":"h"},
    "current":{"device":1,"number":1,"bytes":"a"},"floor":{"first_kept":1,"last_claims":[]}})
  rejects (json% {"kind":"read","stopped":false,"applied":0,"fetched":[1,1],"first_kept":1})
  rejects (json% {"kind":"read","stopped":false,"applied":0,"fetched":[0],"first_kept":1})
  rejects (applyCase [admin 0 0 (json% {"kind":"removeMember","member":1})])
  rejects (applyCase [admin 0 1 (json% {"kind":"removeMember","member":3})])
  rejects (applyCase [writes 0 1 0 [part 4 0 [] [] [] []]])
  rejects (applyCase [writes 0 1 0 [json% {"audience":0,"version":1,
    "unique_claims":[],"owner_creations":[[7,2]],"writes":[1],"rows":[]}]])
  rejects (applyCase [writes 0 1 0 [part 0 1 [] [] [1] [row 1 true (some 7) [[1,2]]]]])
  rejects (json% {"kind":"past","writes":[
    {"author":0,"number":1,"slot":1,"read_through":1}]})
  rejects (json% {"kind":"past","writes":[
    {"author":0,"number":1,"slot":2,"read_through":1},
    {"author":0,"number":2,"slot":3,"read_through":0}]})
  rejects (json% {"kind":"past","writes":[
    {"author":0,"number":1,"slot":3,"read_through":0},
    {"author":0,"number":2,"slot":2,"read_through":0}]})

def keyCase (slots held current : List Json) : Json := json% {
  "kind":"keys", "slots":$(slots), "held":$(held), "current":$(current),
  "writer":1,"store":0,"audiences":[0,1],
  "keys":[{"audience":0,"key":9},{"audience":0,"key":1},{"audience":1,"key":7}]}

#eval do
  let old := json% {"kind":"introduce","audience":0,"key":9,"hash":10}
  let copied := json% {"kind":"copy","audience":0,"key":1,"member":1,"credential":2}
  let introduced := json% {"kind":"introduce","audience":0,"key":1,"hash":20}
  let exposed := json% {"kind":"copy","audience":0,"key":9,"member":2,"credential":1}
  let held := [json% {"audience":0,"key":9,"hash":10}, json% {"audience":0,"key":1,"hash":20}]
  let current := [json% {"audience":0,"member":1,"credential":2}]
  let before ← run (keyCase [old, exposed, copied] held current)
  checkField before ["keys","1","accepted"] (toJson false)
  checkField before ["selection","0","sending"] (json% {"unavailable":9})
  checkField before ["metadata"] (toJson (9 : Nat))
  let after ← run (keyCase [old, exposed, copied, introduced] held current)
  checkField after ["selection","0","first"] (toJson (1 : Nat))
  checkField after ["metadata"] (toJson (1 : Nat))
  let late := json% {"kind":"copy","audience":0,"key":1,"member":2,"credential":1}
  let disclosed ← run (keyCase [old, exposed, copied, introduced, late] held current)
  checkField disclosed ["selection","0","sending"] (json% {"unavailable":1})
  checkField disclosed ["metadata"] (toJson (1 : Nat))
  let mismatch ← run (keyCase [old, introduced] [json% {"audience":0,"key":1,"hash":99}] current)
  checkField mismatch ["keys","1","accepted"] (toJson false)
  let conflict ← run (keyCase [old, introduced,
    json% {"kind":"introduce","audience":0,"key":1,"hash":99}] held current)
  checkField conflict ["keys","1","accepted"] (toJson false)
  checkField conflict ["metadata"] (toJson (9 : Nat))
  let departed ← run (keyCase [old, json% {"kind":"introduce","audience":1,"key":7,"hash":30},
    json% {"kind":"copy","audience":1,"key":7,"member":1,"credential":2}]
    (held ++ [json% {"audience":1,"key":7,"hash":30}]) current)
  checkField departed ["selection","1","first"] Json.null
  checkField departed ["selection","1","sending"] (json% {"key":7})
  let removed ← run (keyCase [old] held [])
  checkField removed ["selection","0","sending"] (json% {"error":"removed"})
  let rotate := json% {"kind":"rotation", "slots":$([old, exposed]), "held":$(held),
    "current":$(current),"writer":1,"store":0,"audiences":[0],
    "keys":[{"audience":0,"key":9},{"audience":0,"key":1}],
    "rotation":{"audience":0,"key":1,"hash":20,"members":[1,2]}}
  let rotated ← run rotate
  checkField rotated ["slots"] (toJson [copied, introduced])
  checkField rotated ["through"] (toJson (4 : Nat))
  checkField rotated ["after","selection","0","first"] (toJson (1 : Nat))
  checkField rotated ["after","keys","0","accepted"] (toJson true)
  rejects (json% {"kind":"keys","slots":[],"held":$(held ++ held),"current":[],
    "writer":1,"store":0,"audiences":[],"keys":[]})
  rejects (json% {"kind":"rotation","slots":$([old]),"held":$(held),"current":$(current),
    "writer":1,"store":0,"audiences":[],"keys":[],
    "rotation":{"audience":0,"key":1,"hash":20,"members":[]}})
  rejects (json% {"kind":"rotation","slots":$([old,copied]),"held":$(held),"current":$(current),
    "writer":1,"store":0,"audiences":[],"keys":[],
    "rotation":{"audience":0,"key":1,"hash":20,"members":[1]}})
-- Input-driven projections: changing a queue, row key or authored prefix
-- changes the verdict, even when the scenario name stays the same.
#eval do
  for (through, expected) in ([(2, 0), (3, 2)] : List (Nat × Nat)) do
    check (json% {"kind":"queueReload","scenario":"reset", "applied":2,
      "target":3,"reset":3,"version":1,"loaded_rows":[],
      "queue":[{"number":1,"schema":1,"read_through":$(through),"key":"a"},
               {"number":2,"schema":1,"read_through":$(through),"key":"b"}],
      "after":{"number":3,"schema":1,"read_through":3,"key":"c"}})
      (json% {"retained":2,"replayed":$(expected),"after_replayed":$(expected + 1)})
  for (key, allowed) in [("derived", false), ("other", true)] do
    check (json% {"kind":"queueReload","scenario":"breakingRaise","candidate":$(key),
      "before_rows":["source"],"loaded_rows":["source","derived"],
      "queued_versions":[2],"version":2})
      (json% {"before_allowed":true,"after_allowed":$(allowed),"new_schema":true})
  for member in [false, true] do
    check (json% {"kind":"queueReload","scenario":"newlyReadable", "candidate":"8","existing":"7",
      "before_member":false,"after_member":$(member),"before_rows":[],"loaded_rows":["7"]})
      (json% {"before_allowed":false,"after_allowed":$(member),
        "empty_key_allowed":$(member),"loaded_key_allowed":false})
  for (through, sends) in ([(3, false), (4, true)] : List (Nat × Bool)) do
    check (json% {"kind":"queueReload","scenario":"selfReplacement","replacements":[4,7],
      "read_through":2,"after_read_through":$(through),"after_number":2,"after_schema":1,
      "current":6,"later":8,"old_generation":0,"new_generation":1})
      (json% {"old_authenticates":true,"new_authenticates":false,
        "old_counts":false,"new_counts":true,"after_send":$(sends),"later_counts":false})
  rejects (json% {"kind":"queueReload","scenario":"reset"})
  rejects (json% {"kind":"queueReload","scenario":"unknown"})

-- Store creation introduces the store's key and a circle's key in one slot,
-- and carries the creator's copy of each (§10.3).
#eval do
  let creation := json% {"kind":"introduce",
    "keys":[{"audience":0,"key":9,"hash":10}, {"audience":1,"key":7,"hash":30}],
    "copies":[{"audience":0,"key":9,"member":1,"credential":2},
      {"audience":1,"key":7,"member":1,"credential":2}]}
  let held := [json% {"audience":0,"key":9,"hash":10}, json% {"audience":1,"key":7,"hash":30}]
  let current := [json% {"audience":0,"member":1,"credential":2},
    json% {"audience":1,"member":1,"credential":2}]
  let made ← run (keyCase [creation] held current)
  checkField made ["keys","0","accepted"] (toJson true)
  checkField made ["keys","2","accepted"] (toJson true)
  checkField made ["keys","0","exposed"] (toJson false)
  checkField made ["selection","1","sending"] (json% {"key":7})
  checkField made ["metadata"] (toJson (9 : Nat))

#eval do
  check (json% {"kind":"floor","audiences":[{"parts":true,"announced":false,"coverage":10},{"parts":true,"announced":false,"coverage":null}]}) Json.null
  check (json% {"kind":"floor","audiences":[{"parts":true,"announced":false,"coverage":10},{"parts":true,"announced":false,"coverage":8}]}) (toJson (9 : Nat))
  check (json% {"kind":"floor","audiences":[]}) Json.null

#eval check (json% {"kind":"read","stopped":true,"applied":0,"fetched":[1],"first_kept":10})
  (json% {"reload":false,"apply":[]})

-- A gap below the floor's `at` is reported as the gap, never as the floor; a
-- floor is checked once the slots read reach its `at`.
#eval do
  let pass := fun (stop known : Nat) (why : String) (floor : Json) =>
    json% {"kind":"readPass","applied":3,"stop":$(stop),"why":$(why),"known":$(known),"floor":$(floor)}
  let floor := json% {"first":1,"at":7,"named":[7]}
  check (pass 5 4 "missing" floor) (json% {"stops":5})
  check (pass 5 4 "fault" floor) (json% {"stops":5})
  check (pass 8 7 "missing" floor) (json% {"synced":7})
  check (pass 8 9 "missing" floor) (json% {"stops":8})
  check (pass 8 7 "missing" (json% {"first":1,"at":7,"named":[9]})) (toJson "floorDamaged")
  check (pass 5 4 "missing" (json% {"first":5,"at":7,"named":[7]})) (toJson "reload")
  check (pass 5 4 "missing" Json.null) (json% {"synced":4})
  check (pass 5 6 "missing" Json.null) (json% {"stops":5})
  rejects (pass 3 4 "missing" Json.null)
  rejects (pass 5 4 "lost" Json.null)

-- A floor whose first kept slot is at most the slot after the applied one is
-- checked from the device's slots; past it, from the floor's store snapshot,
-- and the slots between are never read.
#eval do
  let floorCheck := fun (first reach : Nat) (named missing : List Nat) =>
    json% {"kind":"floorCheck","applied":3,"covers":6,
      "floor":{"first":$(first),"at":$(reach),"named":$(named)},"missing":$(missing)}
  check (floorCheck 4 7 [7] []) (toJson "accepted")
  check (floorCheck 4 7 [7] [5]) (json% {"stops":5})
  check (floorCheck 4 7 [9] []) (toJson "floorDamaged")
  check (floorCheck 4 3 [2] []) (toJson "accepted")
  check (floorCheck 7 7 [7] [1, 2, 3, 4, 5, 6]) (toJson "accepted")
  check (floorCheck 7 7 [7] [7]) (json% {"stops":7})
  check (floorCheck 7 8 [7] [8]) (json% {"stops":8})
  rejects (floorCheck 8 9 [7] [])
  rejects (floorCheck 4 7 [0] [])
  rejects (floorCheck 4 7 [7] [5, 5])

-- A gap the end search checks reads as the end; one it skips is found.
#eval do
  let present := fun (gap : Nat) => ((List.range 21).filter (fun i => i ≠ 0 ∧ i ≠ gap))
  for (gap, found) in ([(11, 10), (12, 11), (13, 20), (14, 13), (21, 20)] : List (Nat × Nat)) do
    check (json% {"kind":"endSearch","start":10,"present":$(present gap)}) (toJson found)
  check (json% {"kind":"endSearch","start":10,"present":[]}) (toJson (10 : Nat))
  rejects (json% {"kind":"endSearch","start":10,"present":[11,11]})

-- Ben's unread removal preserves the old original; reading it forbids new
-- originals, and a later device removal still cuts off the old original.
#eval do
  let old := (part 1 1 [7] [] [1] []).setObjVal! "read_through" (toJson (0 : Nat))
  let after := (part 1 1 [8] [] [2] []).setObjVal! "read_through" (toJson (1 : Nat))
  let future := (part 1 1 [9] [] [3] []).setObjVal! "read_through" (toJson (4 : Nat))
  let input := (applyCase [admin 0 1 (json% {"kind":"circleMember","audience":1,"member":1,"allowed":false}),
    writes 1 1 0 [old], writes 1 2 0 [after], writes 1 3 0 [future],
    admin 0 2 (json% {"kind":"removeDevice","device":1}), writes 1 4 0 [old]]).setObjVal!
      "audiences" (json% [{"audience":1,"version":1,"writers":[0,1]}])
  let result ← run input
  checkField result ["audiences","0","refused"] (json% [3,4,6])
  checkField result ["audiences","0","unique_claims"] (json% [[7,2]])

#eval do
  let old := json% {"slot":2,"covers":1,"announced_at":0,"usable":true}
  let fresh := json% {"slot":9,"covers":8,"announced_at":7,"usable":true}
  let input := json% {"kind":"retention","snapshots":$([fresh,old]),"first":1,"grace":7,"time":7}
  let named := json% {"slot":9,"covers":8}
  -- The fresh snapshot is named at once; `first` follows the mature one.
  check input (json% {"named":$(named),"first":2})
  check (input.setObjVal! "time" (toJson (14 : Nat))) (json% {"named":$(named),"first":9})
  check (input.setObjVal! "time" (toJson (6 : Nat))) (json% {"named":$(named),"first":1})
  -- `first` never moves back.
  check (input.setObjVal! "first" (toJson (5 : Nat))) (json% {"named":$(named),"first":5})
  check (input.setObjVal! "snapshots" (toJson [fresh.setObjVal! "usable" (toJson false), old]))
    (json% {"named":{"slot":2,"covers":1},"first":2})
  check (input.setObjVal! "snapshots" (toJson [fresh.setObjVal! "usable" (toJson false),
    old.setObjVal! "usable" (toJson false)])) (json% {"named":null,"first":1})
  rejects (input.setObjVal! "snapshots" (toJson [old, fresh]))

-- Rename authority uses the preceding role, and refusal keeps the last applied name.
#eval do
  let result ← run (applyCase [
    admin 1 1 (json% {"kind":"renameStore","name":"Refused"}),
    admin 0 1 (json% {"kind":"renameStore","name":"Home"}),
    admin 0 2 (json% {"kind":"changeRole","member":1,"role":"admin"}),
    admin 0 3 (json% {"kind":"changeRole","member":0,"role":"member"}),
    admin 0 4 (json% {"kind":"renameStore","name":"Demoted"}),
    admin 1 2 (json% {"kind":"renameStore","name":"Family"})])
  checkField result ["slots","0","ledger","name"] (toJson "Household")
  checkField result ["slots","1","ledger","name"] (toJson "Home")
  checkField result ["slots","4","ledger","name"] (toJson "Home")
  checkField result ["ledger","name"] (toJson "Family")
  checkField result ["ledger","refused"] (json% [1,5])

-- An invite's events, through the lifecycle model's steps under the Rust's rules.
#eval do
  let case := fun (events : List String) =>
    json% {"kind":"inviteLifecycle","events":$(events)}
  -- Shown, requested, approved, bound and acknowledged.
  let approved ← run (case ["send", "pass", "approve", "pass", "ack"])
  checkField approved ["2","invite"] (toJson "requested")
  checkField approved ["2","accepted"] (json% ["approve","decline","cancel","retry"])
  checkField approved ["3","invite"] (toJson "approving")
  checkField approved ["3","binding"] (toJson "running")
  checkField approved ["4","invite"] Json.null
  checkField approved ["4","binding"] (toJson "landed")
  checkField approved ["5","binding"] Json.null
  -- A checked request waits for the app; no pass approves it.
  let waiting ← run (case ["send", "pass", "pass"])
  checkField waiting ["3","invite"] (toJson "requested")
  checkField waiting ["3","binding"] Json.null
  -- A cancel while the pass reads the request: nothing is saved over it.
  let raced ← run (case ["raceCancel"])
  checkField raced ["1","invite"] Json.null
  checkField raced ["1","pending"] Json.null
  -- A stop for good ends an approval under way with the device.
  let stopped ← run (case ["send", "pass", "approve", "remove", "pass"])
  checkField stopped ["5","invite"] Json.null
  checkField stopped ["5","journal"] (toJson false)
  checkField stopped ["5","binding"] (toJson "stopped")
  -- A request whose keys a member already holds is neither offered nor
  -- approved: the pass that reads it ends the invite, with its marker in the
  -- request's place and no pending record, and the next takes the share back.
  let used ← run (case ["sendUsed", "pass", "pass"])
  checkField used ["2","invite"] Json.null
  checkField used ["2","pending"] Json.null
  checkField used ["2","journal"] (toJson false)
  checkField used ["2","request"] (toJson false)
  checkField used ["2","accepted"] (json% [])
  checkField used ["3","shared"] (toJson false)
  -- History refuses the binding of an approval the demoted admin made: the
  -- invite ends as a decline does, the refusal is the binding's outcome,
  -- and the next pass takes the share back.
  let refused ← run (case ["send", "pass", "approve", "demote", "pass", "pass"])
  checkField refused ["5","invite"] Json.null
  checkField refused ["5","binding"] (toJson "rejected")
  checkField refused ["5","journal"] (toJson false)
  checkField refused ["5","request"] (toJson false)
  checkField refused ["6","shared"] (toJson false)
  rejects (case ["wave"])

-- Ben (2) makes Gifts and adds Cy (3); Cy renames it. Cy removes Ben, and the
-- store's removal of Cy, its last member, deletes it at slot 5. After that a
-- rename by Ben, who is still in the store, an addition by Ana (1) and making
-- a circle under its id find it gone; Cy, removed, is refused before that, and
-- a second deletion changes nothing. A device of Cy keeps Gifts from his
-- removal on, with him in it, and applies nothing after it.
#eval do
  let entry := fun (kind : String) (author circle : Nat) (extra : List (String × Json)) =>
    Json.mkObj ([("kind", toJson kind), ("author", toJson author), ("circle", toJson circle)] ++
      extra)
  let history := [
    entry "create" 2 1 [("name", toJson "Gifts"), ("base", toJson (0 : Nat))],
    entry "add" 2 1 [("member", toJson 3)],
    entry "rename" 3 1 [("name", toJson "Presents")],
    entry "remove" 3 1 [("member", toJson 2)],
    json% {"kind": "removeMember", "member": 3},
    entry "rename" 2 1 [("name", toJson "Again")],
    entry "add" 1 1 [("member", toJson 2)],
    entry "create" 1 1 [("name", toJson "Gifts"), ("base", toJson (0 : Nat))],
    entry "rename" 3 1 [("name", toJson "Again")],
    entry "delete" 2 1 []]
  let out ← run (json% {"kind": "circleLifecycle", "people": [1, 2, 3, 4], "active": [1, 2, 3],
    "circles": [1], "devices": [3], "store": 0, "histories": [$(toJson history)]})
  let slots := ["0"]
  let kept := json% [[3, {"standing": [[1, "active"], [2, "active"], [3, "removed"],
      [4, "absent"]], "circles": [[1, {"name": "Presents", "members": [3], "base": 0, "deleted": null}]]}]]
  checkField out (slots ++ ["3", "devices"])
    (json% [[3, {"standing": [[1, "active"], [2, "active"], [3, "active"], [4, "absent"]],
      "circles": [[1, {"name": "Presents", "members": [3], "base": 0, "deleted": null}]]}]])
  checkField out (slots ++ ["4", "devices"]) kept
  checkField out (slots ++ ["9", "devices"]) kept
  -- A device of Cy that reloads to any slot from his removal on stops there
  -- and installs what the device that read every slot keeps.
  checkField out (slots ++ ["4", "reloads"]) kept
  checkField out (slots ++ ["9", "reloads"]) kept
  checkField out (slots ++ ["3", "circles"])
    (json% [[1, {"name": "Presents", "members": [3], "base": 0, "deleted": null}]])
  checkField out (slots ++ ["4", "circles"])
    (json% [[1, {"name": "Presents", "members": [], "base": 0, "deleted": 5}]])
  checkField out (slots ++ ["4", "standing"])
    (json% [[1, "active"], [2, "active"], [3, "removed"], [4, "absent"]])
  for (i, outcome) in [((5 : Nat), "goneCircle"), (6, "goneCircle"), (7, "goneCircle"),
      (8, "notAllowed"), (9, "unchanged")] do
    checkField out (slots ++ [toString i, "outcome"]) (toJson outcome)
  checkField out (slots ++ ["9", "circles"])
    (json% [[1, {"name": "Presents", "members": [], "base": 0, "deleted": 5}]])
  -- A member can't remove themselves while others stay: the removal's new key
  -- would be one they made. Left alone, they can.
  let selfLeave ← run (json% {"kind": "circleLifecycle", "people": [1, 2, 3], "active": [1, 2, 3],
    "circles": [1], "store": 0, "histories": [[
      {"kind": "create", "author": 2, "circle": 1, "name": "Gifts", "base": 0},
      {"kind": "add", "author": 2, "circle": 1, "member": 3},
      {"kind": "remove", "author": 2, "circle": 1, "member": 2},
      {"kind": "remove", "author": 3, "circle": 1, "member": 2},
      {"kind": "remove", "author": 3, "circle": 1, "member": 3}]]})
  checkField selfLeave ["0", "2", "outcome"] (toJson "notAllowed")
  checkField selfLeave ["0", "2", "circles"]
    (json% [[1, {"name": "Gifts", "members": [2, 3], "base": 0, "deleted": null}]])
  checkField selfLeave ["0", "3", "outcome"] (toJson "applied")
  checkField selfLeave ["0", "4", "circles"]
    (json% [[1, {"name": "Gifts", "members": [], "base": 0, "deleted": 5}]])
  rejects (json% {"kind": "circleLifecycle", "people": [1], "active": [1], "circles": [1],
    "store": 0, "histories": [[{"kind": "add", "author": 1, "circle": 1, "member": 2}]]})

-- Ana (1) admits Dan (4) with his circle 1, and an admission of Eve (5) under
-- the same circle id is refused as gone. The same admission again changes
-- nothing. Ana recovers Ben (2) with a new circle 2, and a recovery of Eve,
-- unknown, is refused as a gone member. The store is at version 2: Dan's
-- request named version 0, so his circle starts at 2, and Ben's named 3.
#eval do
  let out ← run (json% {"kind": "circleLifecycle", "people": [1, 2, 3, 4, 5],
    "active": [1, 2, 3], "circles": [1, 2], "store": 2, "histories": [[
      {"kind": "admit", "author": 1, "member": 4, "circle": 1, "name": "Dan", "base": 0},
      {"kind": "admit", "author": 1, "member": 5, "circle": 1, "name": "Eve", "base": 0},
      {"kind": "admit", "author": 1, "member": 4, "circle": 1, "name": "Dan", "base": 0},
      {"kind": "recover", "author": 1, "member": 2, "circle": 2, "name": "Ben", "base": 3},
      {"kind": "recover", "author": 1, "member": 5, "circle": 2, "name": "Eve", "base": 0}]]})
  for (i, outcome) in [((0 : Nat), "applied"), (1, "goneCircle"), (2, "unchanged"),
      (3, "applied"), (4, "goneMember")] do
    checkField out ["0", toString i, "outcome"] (toJson outcome)
  checkField out ["0", "0", "circles"]
    (json% [[1, {"name": "Dan", "members": [4], "base": 2, "deleted": null}], [2, null]])
  checkField out ["0", "0", "standing"]
    (json% [[1, "active"], [2, "active"], [3, "active"], [4, "active"], [5, "absent"]])
  checkField out ["0", "3", "circles"]
    (json% [[1, {"name": "Dan", "members": [4], "base": 2, "deleted": null}],
      [2, {"name": "Ben", "members": [2], "base": 3, "deleted": null}]])

-- A batch answers each case as the case alone, in order, and names a failing
-- case by its index.
#eval do
  let a := json% {"kind": "floor", "audiences": []}
  let b := json% {"kind": "floor", "audiences": [{"parts": true, "announced": true, "coverage": null}]}
  let batch := json% {"kind": "batch", "cases": [$(a), $(b)]}
  match SequenceJson.runBatchable batch with
  | .ok out => equal out (Json.arr #[← run a, ← run b])
  | .error e => throw (IO.userError e)
  match SequenceJson.runBatchable (json% {"kind": "batch", "cases": [$(a), {"kind": "nope"}]}) with
  | .ok _ => throw (IO.userError "a batch with an unknown case was accepted")
  | .error e => unless e == "batch case 1: unknown case kind" do throw (IO.userError e)

end SequenceTests
