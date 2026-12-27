import SqliveNarrowing.Json
import SqliveNarrowing.References
import SqliveNarrowing.WellFormed
import SqliveNarrowing.Rules.Unread

/-! The model's runner: each line of stdin is a case, and the runner writes
the case's answer as a line of stdout before it reads the next case. It ends
at the end of stdin; a case it can't read fails on stderr with a nonzero exit.

Input: `schema` (`tables`, `views`), `statement` (a query tree whose FROM
items name the shapes sqlive reads whole), the database `before` and `after`
a write, and the write's row `changes` in order. Output: whether the write's
net change of each row (`net`) reruns the statement the model reads
(`Statement.pruned`, `Statement.rerunsReferences`) when sqlive stops no question
at its step limit, and when it stops each one it asks, whether the statement and it
are well formed (`Statement.wellFormed`), whether the model reads it whole,
each table reference's scope, and the statement's rows before and after. -/
open Lean SqliveNarrowing

def rowsJson (rows : List Row) : Json :=
  toJson (rows.map fun r => r.map fun v => (v.map fun x => (toJson x)).getD Json.null)

def run (input : Json) : Except String Json := do
  let schema ← Json.readSchema (← input.getObjVal? "schema")
  let s ← Json.readStatement schema (← input.getObjVal? "statement")
  let db ← Json.readDb schema (← input.getObjVal? "before")
  let db' ← Json.readDb schema (← input.getObjVal? "after")
  let changes ← Json.readChanges schema input
  -- sqlive reads the statement without the columns nothing reads
  -- (`Statement.pruned`).
  let pruned := s.pruned
  let reruns := pruned.rerunsReferences db (net changes) db'
  let scopes := pruned.split.tableScopes (db.split pruned)
  let shown := pruned.itemNumbers.filterMap fun i => do
    let t ← pruned.table? i
    let scopeOf ← scopes
    let scope ← scopeOf i
    pure (s!"{(schema.tables.getD t default).1}#{i}", Lean.Json.str (toString (repr scope)))
  pure <| Json.mkObj [
    ("reruns", toJson (reruns fun _ _ => false)),
    ("rerunsAllStopped", toJson (reruns fun _ _ => true)),
    ("wellFormed", toJson (s.wellFormed && pruned.wellFormed)),
    ("whole", toJson scopes.isNone),
    ("scopes", Json.mkObj shown),
    ("before", rowsJson (s.result db)),
    ("after", rowsJson (s.result db'))]

def main : IO UInt32 := do
  let stdin ← IO.getStdin
  let stdout ← IO.getStdout
  repeat
    let line ← stdin.getLine
    if line.isEmpty then break
    match Json.parse line >>= run with
    | .ok result =>
      stdout.putStrLn result.compress
      stdout.flush
    | .error err =>
      (← IO.getStderr).putStrLn err
      return 1
  return 0
