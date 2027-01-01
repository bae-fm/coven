/-! Which load a snapshot's rows take (§16.5), as `StoreDatabase::load_through`
picks it.

A load into a library with rows works out which rows are new, which changed and
which are gone (`load`). A library with no rows needs none of that: the load puts
each of the snapshot's rows in (`insertAll`). The device stages for minutes, and
the app can write a row meanwhile. So the load judges the library again once it
has the writer, when no other write can come between (`judged`).

Proved here: a load that judges the library as it is gives what the load into a
library with rows gives, whatever the library has (`judged_load_agrees`). One that
goes by what the library had as staging began can keep a row that the snapshot
doesn't have (`stale_judgment_keeps_row`), and can put a second row at one key
(`stale_judgment_repeats_key`). -/

namespace CovenIO.EmptyLoad

variable {Key Row : Type} [DecidableEq Key]

/-- The rows of a table, by key. -/
abbrev Rows (Key Row : Type) := List (Key × Row)

/-- The row of `key` in `rows`. -/
def find (rows : Rows Key Row) (key : Key) : Option Row :=
  (rows.find? fun row => row.1 = key).map Prod.snd

/-- Change each row that the snapshot has too, delete each that it doesn't have,
and insert its others. -/
def load (library snapshot : Rows Key Row) : Rows Key Row :=
  library.filterMap (fun row => (find snapshot row.1).map fun value => (row.1, value)) ++
    snapshot.filter fun row => (find library row.1).isNone

/-- Insert each of the snapshot's rows, asking nothing of the library. -/
def insertAll (library snapshot : Rows Key Row) : Rows Key Row := library ++ snapshot

/-- Judge the library `now`, and load by that. -/
def judged (now library snapshot : Rows Key Row) : Rows Key Row :=
  if now.isEmpty then insertAll library snapshot else load library snapshot

theorem judged_load_agrees (library snapshot : Rows Key Row) :
    judged library library snapshot = load library snapshot := by
  cases library with
  | nil =>
    have each : snapshot.filter (fun _ => true) = snapshot :=
      List.filter_eq_self.mpr fun _ _ => rfl
    simp [judged, insertAll, load, find, each]
  | cons row rest => simp [judged]

/-- The app wrote row `1` after staging began with an empty library. -/
theorem stale_judgment_keeps_row :
    judged [] [(1, 0)] [(2, 0)] = [(1, 0), (2, 0)] ∧ load [(1, 0)] [(2, 0)] = [(2, 0)] := by
  decide

theorem stale_judgment_repeats_key :
    judged [] [(1, 0)] [(1, 5)] = [(1, 0), (1, 5)] ∧ load [(1, 0)] [(1, 5)] = [(1, 5)] := by
  decide

end CovenIO.EmptyLoad
