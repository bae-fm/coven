import CovenIO.SyncReach

/-!
# What an upload or a download waits for (§17.4, §17.8, §17.9)

The sync state names the bound files and nothing else (`SyncState.trailing_keeps_state`).
A trailing file, whose write goes out first and whose bytes follow, has a phase
of its own in the upload queue, which an app shows where files are:

- `uploading`: an attempt sends it now;
- `stored`: storage holds its bytes, and it waits for the rest of its move;
- `waiting`, naming what holds it (`TransferWait`);
- `failed`: its pending record names a state, a failure only a person clears or
  one that never clears.

What holds every transfer comes first: sync stopped, a provider's cooldown, a
slot that can't apply. Then the app's pause, which holds a trailing upload
only, and then the device being offline, which holds every upload again. Then
what else holds a trailing upload only: a metered network the app moves files on
only unmetered, a self-replacement's write pause. Then the upload's own backoff,
then its turn. A bound upload is never `paused`, `metered` or `keysChanging`
(`paused_only_trailing`).

A download the app asked for has a phase too (`Download.phase`): `downloading`,
`waiting` for the same waits in the same order, `originalUnavailable` while it
waits for an original that the computer keeping the store can't read, and
`failed` once only the app's retry goes on. The pause holds each download, the
metered network a pin, and the write pause a move to this device, whose last
write changes synced rows.

- `phase_failed_iff`, `phase_retrying_iff`: failed exactly when the record names
  a state, retrying exactly when the record doesn't and nothing before the
  backoff holds the upload.
- `metered_holds`, `metered_only_held`: with the setting on and the network
  metered, a trailing upload waits for what holds every transfer, the pause or
  the network, never for its backoff or its turn, and waits for the network only
  then.
- `offline_tries_nothing`, `offline_downloads_nothing`: while the platform says
  that the device is offline, no transfer waits for its backoff or its turn, so
  none is tried.
- `download_failed_iff`, `download_retrying_iff`, `paused_downloads`,
  `metered_only_pins`, `keys_only_moves`: what a download's phase says.
- `every_phase`, `every_download_phase`: each phase and each wait is reached by a run of the model's
  events, so none is dead.
-/
namespace CovenIO.SyncState

/-- What a queued upload or download waits for. -/
inductive TransferWait
  /-- Sync isn't running here. -/
  | notSyncing
  /-- The provider asked every request to wait (§6.7). -/
  | coolingDown
  /-- A slot can't apply yet: no transfer goes until it does (§5.4). -/
  | sync
  /-- The app paused uploads, and this one trails, or it paused downloads. -/
  | paused
  /-- The platform says that the device can't reach storage (§6.7). -/
  | offline
  /-- The device's network is metered, the setting to transfer only on
  unmetered networks is on, and the upload trails or the download pins. -/
  | metered
  /-- A self-replacement of this member's keys pauses writes, and this upload
  trails or this download moves files to this device (§12.3). -/
  | keysChanging
  /-- Its last attempt failed; it retries after its backoff. -/
  | retrying
  /-- Its turn hasn't come. -/
  | queued
  deriving DecidableEq, Repr

/-- Where one upload stands. -/
inductive Phase
  | uploading
  | stored
  | waiting (wait : TransferWait)
  | failed
  deriving DecidableEq, Repr

/-- The uploads the setting to transfer only on unmetered networks holds while
the network is metered: the trailing ones, as the pause holds them. -/
def Upload.heldOnMetered (u : Upload) : Bool := !u.bound

/-- The setting holds this upload now: it is on, the network is metered, and
the upload is one it holds. -/
def Facts.meteredHolds (f : Facts) (u : Upload) : Bool :=
  f.unmeteredOnly && f.metered && u.heldOnMetered

/-- What one queued upload waits for: what holds every transfer first, then
the pause when it trails, then the device being offline, then what else holds a
trailing one (the metered network, a self-replacement), then its backoff. The
network comes before the backoff, since an upload whose backoff ends still can't
go out on it. -/
def Facts.transferWait (f : Facts) (u : Upload) : TransferWait :=
  if !f.running then .notSyncing
  else if f.cooling then .coolingDown
  else if f.blocked then .sync
  else if f.paused && !u.bound then .paused
  else if f.offline then .offline
  else if f.meteredHolds u then .metered
  else if f.keysChanging && !u.bound then .keysChanging
  else if u.retrying then .retrying
  else .queued

/-- The phase of one upload: sending, stored, failed once its record names a
state, else waiting for what holds it. -/
def Upload.phase (f : Facts) (u : Upload) : Phase :=
  match u.progress with
  | .moving => .uploading
  | .stored => .stored
  | .queued =>
      match u.record.bind Reason.state with
      | some _ => .failed
      | none => .waiting (f.transferWait u)

/-- **A trailing file never reaches the sync state.** Replacing the uploads
with any others that keep the bound ones leaves the state as it was. -/
theorem trailing_keeps_state (f : Facts) (us : List Upload)
    (same : us.filter (·.bound) = f.bound) : state { f with uploads := us } = state f :=
  state_view (by simp [Facts.view, Facts.bound, Facts.backoffShows, Facts.lastRetries, same])

/-- A file's phase is failed exactly when its record names a state: its
original or copy missing or changed, its stored bytes lost or refused, or a
failure only a person clears or that never clears. -/
theorem phase_failed_iff (f : Facts) (u : Upload) :
    u.phase f = .failed ↔ u.progress = .queued ∧ (u.record.bind Reason.state).isSome = true := by
  unfold Upload.phase
  cases p : u.progress <;> simp
  cases h : u.record.bind Reason.state <;> simp

/-- A file's phase is retrying exactly when it is queued, its record names no
state (a failure that clears by itself, or none), its backoff runs, and
nothing before the backoff holds it. -/
theorem phase_retrying_iff (f : Facts) (u : Upload) :
    u.phase f = .waiting .retrying ↔
      u.progress = .queued ∧ u.record.bind Reason.state = none ∧ u.retrying = true ∧
        f.heldAll = none ∧ (f.paused && !u.bound) = false ∧ f.offline = false ∧
        f.meteredHolds u = false ∧
        (f.keysChanging && !u.bound) = false := by
  unfold Upload.phase Facts.transferWait Facts.heldAll Facts.blocked
  cases p : u.progress <;> simp
  cases h : u.record.bind Reason.state
  · simp
    cases f.running <;> cases f.cooling <;> cases f.slotWait <;> cases f.paused <;>
      cases f.offline <;> cases u.bound <;> cases f.keysChanging <;> cases u.retrying <;> cases f.meteredHolds u <;>
      simp_all
  · simp
    intro hall
    cases hr : u.record <;> simp_all

/-- A bound upload is never held by the pause, the network or a
self-replacement: those hold trailing uploads only. -/
theorem paused_only_trailing (f : Facts) (u : Upload) (bound : u.bound = true) :
    u.phase f ≠ .waiting .paused ∧ u.phase f ≠ .waiting .metered ∧
      u.phase f ≠ .waiting .keysChanging := by
  unfold Upload.phase Facts.transferWait Facts.meteredHolds Upload.heldOnMetered
  cases p : u.progress <;> simp [bound]
  cases u.record.bind Reason.state <;> simp
  cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.offline <;>
    cases u.retrying <;> simp

/-- With the setting on and the network metered, a queued trailing upload
whose record names no state waits for what holds every transfer, for the
pause, or for a network it may use: never for its backoff, a self-replacement or its
turn. -/
theorem metered_holds (f : Facts) (u : Upload) (on : f.unmeteredOnly = true)
    (metered : f.metered = true) (trailing : u.bound = false) (queued : u.progress = .queued)
    (open_ : u.record.bind Reason.state = none) :
    u.phase f ≠ .waiting .retrying ∧ u.phase f ≠ .waiting .keysChanging ∧
      u.phase f ≠ .waiting .queued := by
  unfold Upload.phase Facts.transferWait Facts.meteredHolds Upload.heldOnMetered
  simp only [queued, open_, trailing, on, metered]
  cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.paused <;>
    cases f.offline <;> cases f.keysChanging <;> cases u.retrying <;> simp

/-- An upload waits for the network only while the setting is on, the network
is metered and the setting holds it. -/
theorem metered_only_held (f : Facts) (u : Upload) (h : u.phase f = .waiting .metered) :
    f.unmeteredOnly = true ∧ f.metered = true ∧ u.heldOnMetered = true := by
  unfold Upload.phase Facts.transferWait Facts.meteredHolds at h
  cases p : u.progress <;> simp [p] at h
  cases hr : u.record.bind Reason.state <;> simp [hr] at h
  revert h
  cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.paused <;>
    cases f.offline <;> cases u.bound <;> cases f.keysChanging <;> cases u.retrying <;> cases f.unmeteredOnly <;>
    cases f.metered <;> simp_all

/-- While the device is offline, a queued upload, bound or trailing, waits for
neither its backoff nor its turn: it is not tried. -/
theorem offline_tries_nothing (f : Facts) (u : Upload) (offline : f.offline = true) :
    u.phase f ≠ .waiting .retrying ∧ u.phase f ≠ .waiting .queued := by
  unfold Upload.phase Facts.transferWait
  cases p : u.progress <;> simp [offline]
  cases u.record.bind Reason.state <;> simp
  cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.paused <;>
    cases u.bound <;> simp

/-! ## Downloads -/

/-- What a download does with its files: keep them whole here, or bring them
back to this device, into a folder the person picked. -/
inductive DownloadKind
  | pin
  | move
  deriving DecidableEq, Repr

/-- What a download's last try left, when it isn't a wait for the next one. -/
inductive Left
  /-- The computer that keeps the store can't read one of its originals. -/
  | original
  /-- Trying again can't clear the failure: it waits for the app. -/
  | failed
  deriving DecidableEq, Repr

/-- One download the app asked for. -/
structure Download where
  kind : DownloadKind
  /-- This process runs it now. -/
  running : Bool
  /-- Its last try failed for what clears by itself, and its backoff runs. -/
  retrying : Bool
  left : Option Left
  deriving DecidableEq, Repr

/-- Where one download stands. -/
inductive DownloadPhase
  | downloading
  | waiting (wait : TransferWait)
  | originalUnavailable
  | failed
  deriving DecidableEq, Repr

/-- What one queued download waits for, in the order of an upload's waits.
`f.paused` is the app's pause of downloads here, which is not that of uploads:
no download and upload are asked about under the same facts. -/
def Facts.downloadWait (f : Facts) (d : Download) : TransferWait :=
  if !f.running then .notSyncing
  else if f.cooling then .coolingDown
  else if f.blocked then .sync
  else if f.paused then .paused
  else if f.offline then .offline
  else if f.unmeteredOnly && f.metered && d.kind = .pin then .metered
  else if f.keysChanging && d.kind = .move then .keysChanging
  else if d.retrying then .retrying
  else .queued

/-- The phase of one download: running, then what its last try left, else
waiting for what holds it. -/
def Download.phase (f : Facts) (d : Download) : DownloadPhase :=
  if d.running then .downloading
  else match d.left with
    | some .failed => .failed
    | some .original => .originalUnavailable
    | none => .waiting (f.downloadWait d)

/-- A download shows failed exactly when it doesn't run and its last try left a
failure that trying again can't clear. -/
theorem download_failed_iff (f : Facts) (d : Download) :
    d.phase f = .failed ↔ d.running = false ∧ d.left = some .failed := by
  unfold Download.phase
  cases d.running <;> cases h : d.left with
  | none => simp
  | some l => cases l <;> simp

/-- A download waits for its backoff exactly when it doesn't run, its last try
left nothing else, its backoff runs and nothing holds it. -/
theorem download_retrying_iff (f : Facts) (d : Download) :
    d.phase f = .waiting .retrying ↔
      d.running = false ∧ d.left = none ∧ d.retrying = true ∧ f.running = true ∧
        f.cooling = false ∧ f.blocked = false ∧ f.paused = false ∧ f.offline = false ∧
        (f.unmeteredOnly && f.metered && d.kind = .pin) = false ∧
        (f.keysChanging && d.kind = .move) = false := by
  unfold Download.phase Facts.downloadWait
  cases d.running <;> cases h : d.left with
  | none =>
      cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.paused <;>
        cases f.offline <;> cases f.unmeteredOnly <;> cases f.metered <;>
        cases f.keysChanging <;> cases d.retrying <;> cases d.kind <;> simp
  | some l => cases l <;> simp

/-- While the device is offline, a download that isn't running waits for neither
its backoff nor its turn: it is not tried. -/
theorem offline_downloads_nothing (f : Facts) (d : Download) (offline : f.offline = true) :
    d.phase f ≠ .waiting .retrying ∧ d.phase f ≠ .waiting .queued := by
  unfold Download.phase Facts.downloadWait
  cases d.running <;> cases h : d.left with
  | none =>
      cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.paused <;>
        simp [offline]
  | some l => cases l <;> simp

/-- The pause holds downloads of both kinds: one that waits under it waits for
what holds every transfer or for the pause. -/
theorem paused_downloads (f : Facts) (d : Download) (paused : f.paused = true) :
    d.phase f ≠ .waiting .retrying ∧ d.phase f ≠ .waiting .queued ∧
      d.phase f ≠ .waiting .offline := by
  unfold Download.phase Facts.downloadWait
  cases d.running <;> cases h : d.left with
  | none => cases f.running <;> cases f.cooling <;> cases f.blocked <;> simp [paused]
  | some l => cases l <;> simp

/-- A move to this device never waits for the metered network: the person asked
for it now. -/
theorem metered_only_pins (f : Facts) (d : Download) (h : d.phase f = .waiting .metered) :
    f.unmeteredOnly = true ∧ f.metered = true ∧ d.kind = .pin := by
  unfold Download.phase Facts.downloadWait at h
  revert h
  cases d.running <;> cases hl : d.left with
  | none =>
      cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.paused <;>
        cases f.offline <;> cases f.unmeteredOnly <;> cases f.metered <;>
        cases f.keysChanging <;> cases d.retrying <;> cases d.kind <;> simp
  | some l => cases l <;> simp

/-- A pin never waits for a self-replacement: it changes no synced row. -/
theorem keys_only_moves (f : Facts) (d : Download) (h : d.phase f = .waiting .keysChanging) :
    f.keysChanging = true ∧ d.kind = .move := by
  unfold Download.phase Facts.downloadWait at h
  revert h
  cases d.running <;> cases hl : d.left with
  | none =>
      cases f.running <;> cases f.cooling <;> cases f.blocked <;> cases f.paused <;>
        cases f.offline <;> cases f.unmeteredOnly <;> cases f.metered <;>
        cases f.keysChanging <;> cases d.retrying <;> cases d.kind <;> simp
  | some l => cases l <;> simp

namespace Reached

/-- Each phase's run: a device connected and synced, then one upload and the
settings that put it there. -/
def toPhase : Phase → List Event
  | .uploading => [.uploads [⟨.moving, false, false, none⟩]]
  | .stored => [.uploads [⟨.stored, false, false, none⟩]]
  | .failed => [.uploads [⟨.queued, false, false, some .originalMissing⟩]]
  | .waiting .notSyncing => [.settings false false false false, .uploads [upload false false]]
  | .waiting .coolingDown => [.settings true true false false, .uploads [upload false false]]
  | .waiting .sync =>
      [.begin, .finish (.failed (.blocked (.keyUnavailable true))) 1, .uploads [upload false false]]
  | .waiting .paused => [.settings true false true false, .uploads [upload false false]]
  | .waiting .offline => [.network false true, .uploads [upload false false]]
  | .waiting .metered =>
      [.settings true false false true, .network true false, .uploads [upload false false]]
  | .waiting .keysChanging => [.keysChanging true, .uploads [upload false false]]
  | .waiting .retrying => [.uploads [upload true false]]
  | .waiting .queued => [.uploads [upload false false]]

/-- **No phase is dead.** Every phase, and every wait a file can have, is the
phase of a trailing upload after some run of the model's events from a synced
device. -/
theorem every_phase (p : Phase) :
    (run start (toPhase p)).map (fun f => f.uploads.map (Upload.phase f)) = some [p] := by
  cases p with
  | waiting w => cases w <;> decide
  | _ => decide

/-- Each download phase's download, with the run of settings that puts it
there. -/
def toDownload : DownloadPhase → Download × List Event
  | .downloading => (⟨.pin, true, false, none⟩, [])
  | .failed => (⟨.pin, false, false, some .failed⟩, [])
  | .originalUnavailable => (⟨.pin, false, false, some .original⟩, [])
  | .waiting .retrying => (⟨.pin, false, true, none⟩, [])
  | .waiting .keysChanging => (⟨.move, false, false, none⟩, [.keysChanging true])
  | .waiting w => (⟨.pin, false, false, none⟩, toPhase (.waiting w))

/-- Every phase, and every wait a download can have, is the phase of a download
after some run of the model's events from a synced device. -/
theorem every_download_phase (p : DownloadPhase) :
    (run start (toDownload p).2).map (Download.phase · (toDownload p).1) = some p := by
  cases p with
  | waiting w => cases w <;> decide
  | _ => decide

end Reached

end CovenIO.SyncState
