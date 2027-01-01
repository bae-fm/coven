# IO and observable work

The Lean package in [io](io/) covers retained byte ranges, file downloads,
retry waits, what a refusal judges and when it is rechecked, the answer to the
person's retry, the sync state, work notifications and the removed-device file
scan. The
[sequence model](sequence.md) covers ordered reads, blocked devices, claims,
operations, snapshot selection, the floor and history deletion.

## Retained bytes and download progress

[Trace.lean](io/CovenIO/Trace.lean) models a cache by object and byte address.
A successful cache commit retains bytes; explicit eviction removes them.
Retained or in-flight bytes cannot be fetched again. The model separates
receiving bytes from applying their contents, and bytes no commit takes are
never retained (`uncommitted_never_retained`), as a pin's prepare commits none.

[Budget.lean](io/CovenIO/Budget.lean) models a namespace's cache budget as
`file_cache::trim_entries` enforces it. Over budget, it evicts the least
recently read entry it may, by last read and then cache file name, until its
unpinned entries are within budget or nothing more may go (`within_budget`);
within budget it evicts nothing (`within_budget_keeps_all`). A pinned entry's
bytes don't count toward the budget, so a pinned entry crowds nothing out:
evicting with it present evicts what evicting without it does
(`pinned_crowds_nothing`). A pinned entry never goes
(`pinned_kept`), nor a file's header while a chunk of the file is cached, and
another namespace's entries stay (`other_namespace_kept`). Every evicted entry
was read no later than every unpinned chunk of the namespace that stays
(`least_recent_first`). The app's unpin removes every entry of the unpinned
files' bytes (`unpin_removes`) and evicts nothing else, in any namespace
(`unpin_keeps_others`); clearing a namespace's cache leaves it no unpinned entry
(`clear_empties`), keeps every pinned one (`clear_keeps_pinned`) and every other
namespace's entries (`clear_other_namespace_kept`); no trim follows it, since removing bytes cannot put a
namespace over its budget. Eviction is a function of the entries, so it never
fails a read.

[Downloads.lean](io/CovenIO/Downloads.lean) models validated file chunks,
observable progress and retry disposition. Disk failure preserves validated
progress. A pin's attempt is its prepare (§17.8): it retains and pins nothing
(`prepare_retains_nothing`), a successful one clears what was pending
(`prepared_settles`), and only the app write committing it keeps the whole
file pinned (`commit_pins`), while a record still names its stored bytes
(`unnamed_commit_keeps_nothing`). Only a pin's failure is recorded
(`failure_atomic`): a read's goes
to its caller and leaves the state as it was (`failed_read_records_nothing`),
so nothing is pending after it. A read that succeeds records nothing either: one
that completes the file settles every condition, and one that stops short
settles all but a lasting one, a refusal, the file unavailable or a required
update, which stays as it was (`read_settles`). Only the app's reads and pins download, so
nothing retries a download on its own (`never_on_its_own`): a failure the
app's next read or pin can clear retries then (`next_call_retries`), refused
bytes wait for another build of coven to recheck them (below), and a
provider's outright refusal never clears (`refusal_never_retries`). A timeout
or connection failure cannot be reported as a missing file, and a confirmed
absence at the path a record's coordinates name waits for the app, never for an
upload (`absence_waits_for_the_app`): coordinates say cloud only once storage
confirmed the bytes (§17.2). The model assumes
the byte reader, validator and local writes supply truthful outcomes; it does
not prove cipher security or filesystem atomicity.

`ioRunner` exposes retained-range and download cases;
`object_input::tests::io_differential_retained_ranges_and_refusal_eviction`
compares the retained-range behavior.
`files::tests::cache::retries::io_differential_download` sends controlled
network, authentication, content-hash and disk outcomes to the download case,
through a read and through a pin's prepare and the write committing it, and
compares completion and the persisted retry disposition.
`files::tests::cache::retries::io_differential_read_settles` pins a two-chunk
file offline or over a second chunk that fails authentication, then reads its
first chunk, or the whole file once the cause is gone, and compares what stays
pending with the runner's `read_settles` case.

[Keep.lean](io/CovenIO/Keep.lean) models what an attempt at a pin coven keeps
for a file kept here reads (§17.8). An app file's attempt reads coven's copy and
reads storage only if the copy doesn't check out (`copy_reads_no_storage`,
`failed_copy_downloads`); a user's file's attempt downloads (`user_downloads`);
and no attempt reads a user's original (`original_never_read`).
The same file models where a read's bytes come from (§17.1, §17.7):
`openRead` finds the file where its record says, and judges bytes missing at
the open by the record as it then stands. On a device that doesn't keep the
store, `original_only_here` proves that a read reaches a user's original only
while the record keeps the file on this device and its bytes are there, and
`stored_reads_no_original` that a stored file reads the cache or storage. So
once the upload switches the record to storage, no read there reads the original
again. On the computer that keeps the store,
`keeping_computer_reads_its_folder` proves that a stored file reads the person's
original, when the store's folder describes it, or else the folder's object, and
neither the cache nor storage (§20.3).
`files::tests::keep::io_differential_keep` runs the real attempt for an app
file whose copy checks out, one whose copy was damaged, and a user's file whose
original was moved away, and compares whether storage was read with the
runner's `keep` case.

## Waiting and reopening

[Waiting.lean](io/CovenIO/Waiting.lean),
[WaitingEvidence.lean](io/CovenIO/WaitingEvidence.lean),
[WaitingReopen.lean](io/CovenIO/WaitingReopen.lean) and
[WaitingNetwork.lean](io/CovenIO/WaitingNetwork.lean) distinguish timed retry,
changed prerequisites and work that cannot retry. Delay records retain both
the wall deadline and full wait. Reopening arms the remaining delay bounded
by that full wait; the armed wait uses monotonic time. Provider cooldowns
remain independent of an individual operation's retry delay.

The model's waits are all saved ones. A wait whose save fails is outside it:
Rust holds that work until the app retries it (`RetryWaits::fail`), which
`retry_waits::tests::a_wait_that_cannot_be_persisted_holds_until_the_app_retries`
checks. Nor does the model reopen a provider cooldown: Rust saves it as a wait
of its own and reopens it by the same restart rule, and
`retry_waits::tests::a_provider_cooldown_holds_every_consumer_across_reopening`
checks that it outlasts the ordinary cap, survives reopening and holds every
consumer. The model assumes durable transactions and the clock values
supplied at the boundary. It does not promise elapsed real-time cooldowns
under arbitrary wall-clock jumps. `retry_waits::tests::io_differential_waiting`
compares Rust's decisions with `ioRunner`.
`sequence_sync::sequence_retry::tests::io_differential_waiting_evidence`
runs the operation owner's readiness and error recording across relevant,
unrelated, racing and own commits, then reopens the database both while
waiting and during an attempt. It compares readiness and persisted failure
counts after each attempted retry, including capped waits and a backward
wall-clock change.

WaitingNetwork.lean treats the network report, which coven makes as its watch
of the device's network sees a usable network appear or change, as a report
naming the network, the prerequisite of any wait whose attempt got no provider
response: the connection's, an operation's or an upload's. A wait after a
provider's answer names something else, so the report leaves it alone. The
person's retry (`retry_now`) is a report naming every wait, so it ends every
wait but leaves the provider cooldown. An owner acts on reports between
attempts, so a report during an attempt ends the wait that attempt fails
into. A report ends a wait its timer hasn't ended, and saves it ended, with
deadline now and no full wait left, keeping its failure count: a reopen then
finds it due under any wall clock (`report_survives_reopen`).

Where a computer keeps the store, the device's search finds that computer, or
the app says that the person needs it now. The model's `heard` gives each wait
the report it hears of them. The connection's wait, an operation's and an
upload's hear a network report (`reached_ends_wait`,
`reached_keeps_answered_wait`). A join's wait comes after an answer of the
computer, so it names no network, and a found computer ends it whatever it names
(`found_ends_join_wait`, `found_keeps_join_backoff`, `others_keep_join_wait`).
However many of them come between two attempts, they end a wait once, and each
adds at most one start (`reached_coalesce`, `reached_rate`).

[RelayWait.lean](io/CovenIO/RelayWait.lean) models the wait of a device's relay
dialer ([§20.2](../coven.md#a-computer-that-keeps-the-store)). `End` is how the
device hears that the relay's connection ended, `Dialer` has the count of
unanswered ends and the wait, and `tries` says which paths a try dials.

- `direct_never_held`, `waiting_dials_direct`: a try dials each address that the
  device knows, and while the relay waits it dials those alone.
- `mark_down_dials_no_relay`: a computer whose list has the relay off is never
  asked for at a relay.
- `event_ends_wait`, `event_keeps_count`: a network report, a found computer, the
  person's need and their retry end the wait after an end that gives no time. The
  next wait is the next longer one.
- `event_keeps_limit`, `limit_ends_at_its_time`, `event_keeps_fault`: the day's
  limit lasts until the relay's time, and the hour after a fault lasts an hour.
- `past_limit_waits`: a limit whose time is over counts as an end with no answer, so
  the relay isn't dialed again at once.
- `not_reached_ends_early`: however the relay ended, the pass that it failed has a
  wait that names the network, so each of the events ends it.
- `dial_rate`: an unanswering relay is dialed at most once a minute after six
  failures.

The model takes the relay's answer as given. That each code of the relay gives
the right `End`, and that the wait for a limit is at least a minute and at most a
day, is tested against the Rust (`relay::dialer::tests`).

`connection_retry::tests::io_differential_network_reports` runs the
connection's wait through offline and answered failures, network reports and
the person's retry between passes and during them, time passing, the wall
clock set back and reopening, and compares whether each pass was due and the
saved failure count with the runner's `evidence` case. A joining device has
no handle to retry with; while a `JoinControl::check_often` guard lives, the
approval poll's wait ends the same way once the shortest interval held has
passed since the last check, keeping its failure count, and leaves the
cooldown. `sequence_join::tests::a_held_interval_brings_a_backed_off_joins_check_forward`,
`dropping_the_guard_returns_the_check_to_the_backoff`,
`a_guard_taken_after_its_interval_checks_at_once`,
`a_guard_taken_during_the_wait_shortens_it`,
`the_shortest_of_several_guards_decides_the_joins_check` and
`a_provider_cooldown_holds_the_check_a_guard_would_make` check it. The `network_report` tests of the upload and invite owners,
`files::tests::keep::a_network_report_and_the_persons_retry_end_a_kept_pins_wait`
for the pins coven keeps, and those in `handle::sync_control::tests` check the
other Rust owners against these rules.

## The answer to the person's retry

[RetryAnswer.lean](io/CovenIO/RetryAnswer.lean) models how `retry_now` is
answered. A request is a report, so it takes the next report number. The
connection's owner acts on reports between passes and remembers how far it
acted. A pass that begins takes every waiting request the owner acted on, and
answers them when it ends: synced or failed. A request made after the owner
last acted, such as one made while a pass runs, waits for a later pass. The
connection's first attempt is the start of the first pass: a failed attempt
answers as a failed pass, and a connected one hands its requests to the
loop's first pass.

What a retry made now would do, the effect, is read from the state the
answers come from: whether a started connection will plan, and what holds the
next pass, a provider cooldown or a failure only new credentials, another
start, an iCloud account change, an update or a reset can clear. A request made
while the effect names an answer gets it at once: cooling down, failed, or not
syncing; otherwise it waits for a pass. A request already waiting when a hold
begins is answered by the owner, between passes, with that hold. Stopping sync
answers every waiting request "not syncing"; a pass already running still
answers its own requests with its result.

`answer_final` proves an answer never changes, so each request is answered at
most once. `pass_answers_acted_on`, `running_pass_skips` and
`next_pass_answers` prove the answer comes from the first pass that begins
after the owner acted on the request, never from one already running.
`concurrent_requests_share` proves requests made together share that pass.
`held_answers` and `held_runs_no_pass` cover a held pass,
`stopped_answers_at_once` and `stop_lets_pass_answer` stopping, and
`waits_only_while_syncing` that a request waits only while a started
connection will plan. `never_stranded` proves no request is left waiting:
from every reachable state, the owner's own steps answer every request,
with no outside event.

An app offers a retry only when it would run a pass, reading the effect from
`coven_retry_effect`. `ask_answers_by_effect` proves a request stands as the
effect says in the step that takes it, `effect_answers_at_once` that when the
effect names an answer, a request made then gets that answer with no other
step, and `effect_pass_runs` that when the effect is a pass, nothing answers
the request at once and the next pass answers it. `effect_steady` proves only
starting, stopping, new credentials and a change of hold change the effect.

A failure a person clears, such as storage refusing permission, holds passes
until the next start, new credentials or new connection. The model counts
those actions, and such a failure keeps the count its attempt began
with. `start_retries` proves that after a start the next pass runs and answers
a retry made then, whether or not sync ran already.
`start_during_pass_retries` proves that a start made while an attempt runs is
not lost: when that attempt fails on such a failure, nothing holds the pass
after it. `start_again_keeps` proves another start changes nothing when no
such failure was found, and `start_keeps_final` that a failure only an update
or a reset can clear still lets no pass begin. A new connection, as coven
makes after an iCloud account change, is the same action as new credentials:
`new_connection_retries` proves that while sync is started, the next pass after
one runs and answers a retry made then.

The model's atomicity is the store's. Rust keeps whether a started connection
will plan, whether a failure holds the pass and the cooldown's end in the
handle's memory, as the row of `_coven_sync_run` that `coven_retry_effect`
reads and computes the effect from. Each event that changes them puts that
row and acts on the requests in one step on the store's writer, which runs
one step at a time; a request, a pass beginning and an attempt handing its
requests back read the row in such a step too. So each event happens at
once, as one step of the model, and the effect an app reads is the one that
answers. A pass begins only when the row lets it, as `begin` requires. A
cooldown's end is a change as well, the model's `held none`: the first step
after the cooldown ends puts it, the owner's when it wakes for it, and until
then the row says the cooldown holds. New credentials and a new connection end
a hold the same way, in the owner's next step after them, while a start ends
it in the step that starts sync. The failure objects a held
answer carries stay in memory beside the row, written in the same step. The
model leaves out what a pass does, keeping only how it ends.
`retry_waits::retry_answer::tests::io_differential_retry_answer` drives the
Rust owner through requests, network reports, starting and stopping, new
credentials, holds beginning and ending, the owner planning and answering a held pass, passes
beginning and ending, and the connection's first attempt handing its requests
back. After each event it compares whether the event was taken (a pass
begins only when the row lets it), where each report number's request
stands, and the effect `coven_retry_effect` shows, with the runner's
`retry_answer` case. The other `retry_waits::retry_answer::tests` check the
requests and the row against these rules, `internal_schema::retry_effect::tests`
that the row computes the effect and a live query follows it; the retry tests
in `storage::tests::control` and
`sequence_sync::sync_loop::tests::ending::a_removed_device_never_retries_on_a_new_connection` check
the connection's first attempt and its loop, and that the row each writes is
how its retries are answered.

## The sync state

[SyncState.lean](io/CovenIO/SyncState.lean) models the one state a status
screen shows (§19.1): not synced, syncing, waiting to sync, synced, offline,
offline with unsent changes, the keeping computer not reached, signed out, no
access to storage, storage full,
storage folder missing, update needed, removed from the store, device needs
reset, clock wrong, or failed with no named cause. It is computed from
facts, never stored: whether a location is recorded and this device holds
its credentials, how the last pass that reached storage ended, what the
running pass moved last, each upload in this device's queue,
of which the bound ones, whose write waits for them, count, whether the send
queue holds a write, and the pending records the state reads. Each fact names a candidate state or none, and the state is
the candidate of highest rank: the device's own standing first (removed,
needs reset, update needed), then signing in, then what storage said of the
account or location, then reachability, then the catch-all failure, then
activity, moving before waiting.

`one_state` proves the state is a candidate no other outranks, and the only
one, since no two states share a rank. `not_synced_iff` proves not synced
means no location is recorded, and `signed_out_without_credentials` that a
recorded location without credentials is signed out unless the device's own
standing outranks it, so the two are never confused.
`offline_unsent_iff` and `offline_iff` prove that between offline and
offline with unsent changes, whether a write or a bound upload is queued
decides, and `write_while_offline` that a write committed while offline
changes one into the other in its own step, with no pass.
`trailing_keeps_state` proves replacing the trailing uploads with any others
never changes the state, `synced_bound_stored` that synced shows only with every
bound upload stored; `quiet_pass_keeps` that a pass moving nothing leaves the state as it
was while it runs, and after it when it ends as the last pass did.
`last_synced_never_back` proves the time of the last finished sync never
goes backward, even when the clock does, and `last_synced_kept` that only a
pass reaching the read end, or setup, joining or restoring finishing,
changes it: every other event, reopening included, keeps it.

A store's long-lived workers end in one of the model's events. A pass ends
with `finish`; the sync loop, or the attempt to connect that starts it,
ending on a failure of its own work or a panic, in a pass or outside one,
is `halt`: the last pass shows the failure, nothing moves, and sync stops
(api.md E15). The upload worker's panic is `halt` too, with its dropped
attempts an `uploads` change, and so is the account follower's;
`halted_uploads_wait` proves that after a halt every queued upload waits with
sync not running. The invite expiry, the network follower and a read-ahead
change no fact the state reads. `only_setup_changes_storage` proves no event but
opening, setup or forgetting changes whether storage is set up, so a
worker's failure never undoes a setup; `failed_worker_shows` proves that
after `finish` or `halt` with a failure naming a state, the state shown is
that one or one that outranks it, never synced.

Synced means nothing waits: this device's data and files are in storage.
`synced_bound_stored` proves synced shows only while every bound upload in the
queue has its bytes stored: none moving, queued or failed;
`synced_writes_sent` that it shows only with the send queue empty; and
`failed_pass_not_synced` that it shows only after a pass that ended synced.
A pass held back by a wait, an upload held or retrying, and a write in the
send queue while the next pass is held name waiting to sync, and
`waiting_not_moving` proves that state shows only while no slot and no file
moves, with a wait to name: the pass's, by `Facts.passWait`, else the first
waiting upload's, by `Facts.uploadWait`, else the write's, which waits for the
next pass as a held-back pass does. Both take what holds every transfer first,
`Facts.heldAll` (sync not running, a provider's cooldown, a blocked pass); the
pass then waits out the backoff of a failure that clears by itself, and an
upload its own backoff. With none of these the turn has come, which is no
wait: the state is syncing. A trailing upload's own waits (the pause, then a
metered network the setting to transfer only on unmetered networks holds it
on, then its backoff, else its turn) are its phase's.

[Activity.lean](io/CovenIO/Activity.lean) names what syncing does, from the same
facts: the first of what the pass moved last (`move_first`), a bound upload
moving or next in line, a write next in line, and the next pass's turn.
`syncing_iff` proves syncing shows exactly when an activity is named and no
candidate outranks syncing; `waiting_holds` that waiting to sync shows only
while something holds the work or a retry is armed, never for a turn;
`bound_before_write` that a bound upload comes before the writes it holds;
`next_write_sends` that a write committed with nothing holding it shows
syncing, sending, in the same step; and `every_activity` that each activity is
reached by a run of the model's events.

Which uploads that setting holds is one definition, `Upload.heldOnMetered`:
the trailing ones, as the pause holds them. `metered_holds` proves that with
the setting on and the network metered, every upload it holds waits for
something before its backoff and its turn, and `metered_only_held` that an
upload waits for the network only then. `network_keeps_state` proves that a
change of network never changes which state shows: the state doesn't read
the network, only what a waiting upload waits for does.

[SyncReach.lean](io/CovenIO/SyncReach.lean) goes the other way, from the facts
to the state. `state_iff` proves a state shows exactly when a fact names it and
none names one above it, and `candidate_iff` says which facts can name one: the
loop, an upload, a queued write, missing credentials or a pending
record. `synced_iff` unfolds that for synced: a connected device whose last
pass ended synced, with nothing moving, every upload stored, no write queued
and no record naming a state. `wait_facts` gives what each wait says of the
facts, with `pass_wait_holds` for the next pass's wait. `every_state` and
`every_wait` run the model's events from a synced device to each state and each
wait, so none of them is dead.

[Standing.lean](io/CovenIO/Standing.lean) says which removal and which reset
reason removed and device needs reset show. `removed_names_which` proves removed
shows exactly when a fact names a removal, the last pass, a queued bound
upload's record or a pending record, and the removal shown is the first named;
`reset_names_why` proves the same for device needs reset, which a removal
outranks. `stopped_unsent` proves both states count every write in the send
queue and every bound file with bytes to send as unsent, whatever else holds
them. The sequence package's `own_writes_never_refused` says why those are what
a stopped device loses.

[StoreReach.lean](io/CovenIO/StoreReach.lean) goes from a store history to those
facts, with the [sequence](sequence.md) package's device reading the history.
`PassEnd` says how a pass ends from where the device's readers stand; Rust's
pass makes these reports, and the link to it is by name. `synced_reached` proves
a device with its keys that can open every slot can end a pass synced.
`key_wait_reached` and `unopened_reached` prove a device held at a slot, without
the key or unable to open it, never ends synced from there, however it steps,
and shows waiting to sync on the slot, or failed, or update needed.
`removal_reached` and `replacement_reached` prove that once a reader has applied
its member's removal or a replacement of its keys, the device shows removed or
device needs reset, and `device_removal_reached` and
`device_replacement_reached` the same for its own removal and a registration in
its place, each naming which removal or which reason. `copy_stop_standing`
proves a pass that finds another installation using the device's id shows
device needs reset naming `deviceIdInUse`, which no store history reaches: the
evidence is in the device's own journal (the sequence package's `Rejoin`). The other states come from no store history: they are what a
provider or custody answers, what is recorded, or what is moving, and
`every_state` reaches them from those facts.

[FileReach.lean](io/CovenIO/FileReach.lean) does the same for files, reading the
upload queue of [`Files`](storage/CovenStorage/Files.lean). `staged_queued` and
`queue_holds_synced` prove staging a file queues its upload, and a queued upload
holds synced off. `queued_syncs` proves it shows syncing, uploading a bound
file, on an otherwise settled device, for its turn. `completed_empties` and `completed_synced`
prove that once storage confirmed the last queued upload the device shows
synced. `lost_file_fails` proves a confirmed absence is a lost file, whose record
keeps the state at failed or what outranks it. What else holds a queued upload
is a setting or a failed attempt, not a step of `Files`; `wait_facts` covers
those.

`Reason.state` maps each pending reason to one state or none, as a
function. A wait names none (`waits_name_no_state`), and so does a verdict
on an admin operation or on another member's writes, and a provider failure
that clears by itself, whose subject retries while the pass reports
reachability. A file that can't be uploaded or read names failed
(`file_failures_name_failed`): an original missing or changed, coven's copy
failing its check, stored bytes lost or refused, or the original behind them
unavailable on the computer that keeps the store (`fileOriginal`).
`bad_file_fails` proves such a record keeps the state at failed or what outranks it. A pass held
on a wait, such as a slot waiting on another device's key or a snapshot, or a
provider's cooldown, is no failure either: it waits to sync
(`waiting_pass_waits`), without moving the time of the last finished sync.
The wait a slot names is `Reason.slotWait`, the key (`keyCopy`) or the
snapshot (`snapshot`): `blocked_names_its_wait` proves the pass, every bound
upload and every write behind it wait for it, and `slot_wait_names_no_state`
that it names no state. A slot whose reload met a newer floor (`waitsFloor`)
names no wait: `floor_is_a_turn` proves the next pass's turn is syncing. A
slot blocks with no other reason that names no state and doesn't clear by
itself, so one that did names failed (`Reason.slotState`). A write recorded as
waiting for a key it can't seal under waits for that key (`Facts.writeKey`),
after what holds the pass and a bound file. A failure that clears by
itself and names no state of its own is one wait: `self_clearing_waits` proves
a pass ending on it never names failed, and `one_retry` that the same failure
as the pass's, as a slot's block or as coven's own operation's names the same
candidate, waiting to sync, retrying, once the sync scope's backoff is armed.
A pass that kept an audience back (`PassFailure.audience`, §18.3) ends on its
reason's state, or else waits for the key's copy or for the next try
(`audience_pass_names`), a wait that holds no upload and no write
(`audience_holds_nothing`).

[Transfers.lean](io/CovenIO/Transfers.lean) models what the sync state leaves
out: the phase of each upload in the queue, the one a host shows where files
are. `phase_failed_iff` and `phase_retrying_iff` say when a file shows failed
and when it shows its backoff; `paused_only_trailing` that a bound upload is
never held by the pause, the metered network or a self-replacement's write
pause, which hold trailing uploads only; `metered_holds` and
`metered_only_held` what a metered network holds and what it doesn't; and
`every_phase` that each phase and each wait is reached by a run of the
model's events.

The model takes the facts as given: that the loop records what each pass
moved, and in one commit how it ended and that it moves no more, that a loop
or attempt ending outside a pass's end records its failure and that nothing
moves, that opening records whether storage is set up, and that the live query
reads them together in one transaction.
The `sync_state` case of `ioRunner` takes a set of facts as JSON and
answers the state's name, for waiting to sync its wait, and for syncing its
activity; the
`upload_phase` case answers each upload's phase.
`sync_status::tests::io_differential_sync_state` compares the state coven
computes with the runner's for each pending reason, each provider failure
answered or not, each local failure, each way a pass ends, blocked on or
failed with each reason, each with a write queued or not, and bound
uploads under each wait, alone and behind a stored one, with a write queued
beside them or not, and the sync scope's backoff armed or not, and each
activity source alone and in pairs under each way sync can be held; the runner is also given trailing uploads of every
progress and record that coven never sees, so the comparison checks
`trailing_keeps_state` against the Rust. `sync_status::tests::io_differential_upload_phase`
compares each upload's phase with the runner's, bound and trailing, under
each wait, with the setting to transfer only on unmetered networks on or
off, the network metered or not, the pause and a self-replacement's write
pause on or off, and a record of each kind.

## Work notifications

[Wakes.lean](io/CovenIO/Wakes.lean) models queued work and the events that wake
its worker. `database::changes::tests::io_differential_wakes` compares the
Rust notification decisions with `ioRunner`. The model concerns which work
becomes runnable, not a proof of an operating system scheduler.

## The upload run's reads

[UploadRun.lean](io/CovenIO/UploadRun.lean) models how one run of the upload
worker reads the queue while several uploads are in flight, cited by §17.9. A
read passes over the uploads in flight, so an attempt that fails after a change
since it started makes the run read again. The model leaves out the upload
limit and lets a read and a start happen at any point, so what it proves holds
under any limit. It also leaves out the wakes of timers, newly queued uploads
and network reports.

`due_upload_is_taken` proves that once the run has no read to make and no change
to hear of, every queued upload that is due is in flight or taken to start.
`refused_while_another_runs` shows the case: an upload refused after a new key
is taken again while another is still in flight.
`files::tests::upload_retry::failures::a_refused_upload_goes_again_while_another_upload_runs`
in coven-sync runs that case against the upload worker.

## Gone-device file scan

[Retired.lean](io/CovenIO/Retired.lean) models the folder of an uploader gone
for good, cited by §17.10: files the gone device stores, candidates found by completed
listings, and whether a listing has completed. A pass lists the folder only
until one listing completes; the app's cleanup lists it every time it runs. A
failed listing records nothing.

`listing_finds_every_file` proves that a completed listing makes every file in
the folder a candidate, and `candidates_kept` that later events never drop
one. `failed_listing_records_nothing` and `pass_lists_once` state the retry and
the rule of one listing per entry that stops the device.
`cleanup_finds_a_later_upload` shows why the app's cleanup exists: a file
uploaded after the listing when the device went is missed by every later pass
and found by the cleanup.
`sequence_sync::sequence_files::tests::io_differential_file_scan` drives the
real uploader listing on a removed S3 member's folder through uploads, passes
and cleanups that complete or fail, and compares the recorded candidates with
`ioRunner` after each event.

Whose folders are listed, and by whom, mirrors `History::stops` and
`History::deletes_for`. `member_cutoff_covers` proves that a member's removal
stops every one of the member's devices, and a replacement of the member's
keys every one added before it but its author. `every_gone_folder_cleaned`
proves that every gone device's folder has a device that isn't gone to clean
it up, one of its own member's or, when that member has none, an active
admin's, as long as some active admin has a device that isn't gone. Without
one, nobody cleans up until an admin registers a device.

The premise matters: a successful listing is complete. That is a provider
assumption. A listing discovers candidates; retained references and snapshots
still determine whether any file can be deleted.

## Pending records

[PendingRecords.lean](io/CovenIO/PendingRecords.lean) models `_coven_pending`
(§19.1): one record per subject, naming the first unmet condition, the error
behind it if one was met in this run, and what ends it besides the work
settling: a slot's progress, a snapshot's coverage of a waiting write, a move's
cancellation, an operation advancing or finishing, a raise capturing an own
write. A reset ends all but the records of an operation that still has
provider access to settle.

- `time_keeps`, `repeat_keeps`: time passing changes no record, and neither
  does an attempt that meets the same condition again.
- `reopen_keeps_condition`: opening drops every record's cause and keeps its
  condition and what ends it.
- `ended_only_by_its_end`: a record is gone after an event only if the event
  settles its work, is the progress its record names, or is a reset.
- `condition_changes_only_by_save`: a record's condition changes only when an
  attempt records another.

The model is the writes to the table. That each Rust owner records the
condition its work meets, and settles or ends its records at the right
moment, is tested against the Rust, as is the download rule that a record
lasts only while a file over the bytes does.

## What a refusal judges

[Reread.lean](io/CovenIO/Reread.lean) models what a refused slot's verdict is
about (§19.1). A device judges the bytes a read returned, and nothing checks a
slot's transfer. The model takes faults on the way to change bytes each its own
way, so two different reads agree only when both returned the stored bytes. A
check that refuses the kept copy reads the slot again, and the slot is refused
only when the two reads agree; otherwise the read failed, the copy is dropped,
and a later pass judges a later read. So a refusal is a verdict on the stored
bytes (`refusal_judges_stored`): a slot whose stored bytes pass is never refused
(`honest_never_refused`), and a kept copy that is the stored bytes applies
(`stored_copy_applies`). Refusing on one read, one fault refuses an honest slot,
and every later check of the kept copy refuses it again
(`one_read_refuses_honest`); with the second read the next pass applies it
(`fault_recovers`).
`sequence_sync::slot_reading::tests::a_slot_garbled_on_the_way_is_read_again_not_refused`
garbles a read on its way: the pass fails as a read and the next applies the
slot, and a garbled copy an earlier build refused is applied after another build rechecks
it.

When a stored slot differs from the one that the device applied there (§16.4),
the device also forgets the size and publication time that it saw. A slot object
never changes, so a read that sees another size or publication time than the
recorded one fails, and records nothing. A load can drop a read that it sent
ahead while that read is still recording. If the device forgets after that read
has recorded, no record remains, and the next read takes what storage holds
(`waited_forget_reads_afresh`). If the device forgets at once, the dropped read
records the replaced object afterwards. The next read and every later one then
refuse the right object (`early_forget_strands`, `refused_read_stays_refused`).
`database::input_database::tests::forgetting_slots_waits_for_an_observation_its_caller_dropped`
forgets while a dropped observation still waits to record.

A snapshot is kept nowhere whole: its body streams once, and its announcement
names its digest. The model's announced objects judge a read whose bytes are the
announced ones at once, and read any other again, keeping only the first read's
digest; the model takes digests to be equal exactly when bytes are, and a fault
never to produce the announced bytes when storage holds other bytes. A refusal
is then a verdict on what storage holds: it is not the announced object, or the
announced object fails the check (`announced_refusal_judges_stored`), so an
honestly stored snapshot that passes is never refused
(`honest_announced_never_refused`). Refused as soon as its digest differs, one
fault makes it not the announced one (`digest_once_refuses_honest`); read again,
the next read applies it (`announced_fault_recovers`).
The cases of `files::tests::cache::a_byte_changed_on_the_way_is_fetched_again`
change a byte of a file's header and of its chunk on the way, for a read and a
pin, and those of
`retention_facet::sequence_snapshots::tests::published_snapshots::a_byte_changed_on_the_way_is_read_again`
one of a snapshot's prefix and of its body: each read fails with `Corrupted`
and records no refusal, and the next one succeeds.

A file's cached copy is kept only once it checked, and a chunk's check is its
authentication, which only the stored bytes pass. The model's cached objects
carry the copy as kept, which passed, and what it holds now; a copy that fails
is set aside and storage's reads are judged as `pass` judges them. The stored
bytes then pass (`cached_stored_passes`), so a file whose cached copy fails its
check is never refused (`damaged_copy_never_refused`), and a copy that passes
applies with no read of storage (`passing_copy_applies`). Refused on the copy,
a file whose stored bytes pass is refused (`copy_once_refuses_honest`).
The cases of `files::tests::read::a_damaged_copy_is_fetched_and_written_back`
change a byte of a cached header and of a cached chunk on disk, in a read's
entries and in a pin's whole copy: the next read or pin fetches them and records
nothing, a pinned file stays pinned, and the read after it asks storage for
nothing.
A cache file of another size than its entry records is such a copy: it takes
back that size, and the bytes it lost read as zeros, which fail their check.
The cases of
`files::tests::read::a_copy_of_another_size_is_fetched_and_written_back`
cut a read's header and chunk entries and a pin's whole copy short, and grow
one past its end, with the same outcome.

A snapshot's checks read its records as this device staged them on its own disk
(§16.2), and staging is a function of the snapshot's bytes. `pass` covers them
with the stagings as its reads, the staging of the stored bytes as what is
stored, and damage on this device's disk as a fault: a check that refuses a
staging stages the snapshot again from another read, and the snapshot is
refused only when the second staging's digest is the first's.
`staged_snapshots::a_staged_snapshot_damaged_before_its_load_is_not_refused`
changes a staged record before a reload's load reads it, and
`staged_snapshots::a_staged_snapshot_damaged_while_it_stages_is_not_refused`
a staged write as its staging checks it. Each fails with `DamagedDatabase` and
records no refusal, and the next one loads the snapshot.
`staged_snapshots::a_snapshot_whose_stagings_agree_on_invalid_writes_is_refused`
damages both stagings alike, and
`staged_snapshots::a_snapshot_whose_stagings_agree_on_an_unreadable_record_is_refused`
has both write an unreadable record, as a snapshot whose own records fail stages
them. The refusal stands, at the staging's check and at the load's.
A failed removal of the staging a failed check ends is a local failure outside
the model, and changes no outcome `pass` gives: the cases of
`staged_snapshots::a_body_failure_is_judged_beside_a_failed_removal` fail that
removal under both damages at a reload, and each reports the outcome with the
failed removal beside it.

A load reads the staged records once their digest is the one of the records that
staging wrote (`checked_load_reads_staged`, `intact_load_reads_staged`), so
records that changed on the disk to valid ones fail it, whether they changed
before staging ended or after (`checked_load_fails_damage`). Without the
comparison they would install as the snapshot (`unchecked_load_installs_damage`),
and with a digest that staging read back from the disk as it ended, so would
those that changed before then (`read_back_digest_installs_damage`).
`staged_snapshots::a_staged_snapshot_damaged_before_its_staging_ends_is_not_loaded`
and `staged_snapshots::a_staged_snapshot_changed_to_valid_records_is_not_loaded`
each remove a staged row, one before staging ends and one after: the reload fails
with `DamagedDatabase`, and the next one loads the snapshot.

A load into an empty library reads a staging file, whose rows also have what
coven worked out from each record (§16.2). `ComputedStaging` gives the records
and those values a digest each. The load reads only what staging wrote and
worked out (`computed_load_reads_staged`), and damage to either fails it
(`computed_load_fails_damage`). One digest over both can differ between two
stagings of one snapshot, so no snapshot would ever be refused
(`whole_digest_never_refuses`), where the digest of the records refuses it
(`records_digest_refuses`). A refused load reports a digest that also covers
the rows that a later file of the snapshot replaces. Without those rows the
digest differs from the second staging's, and the device reports damage to its
disk when the snapshot itself is bad
(`kept_rows_digest_blames_disk`, `every_row_digest_refuses`).
`snapshot_staging::file::tests::a_changed_verdict_is_damage_to_this_device`
changes a value that staging worked out, and
`snapshot_staging::file::tests::a_refused_file_has_one_digest_in_both_forms`
stages a bad older file in a staging file and in temporary tables, alone and
beside the file that replaces one of its rows.

[EmptyLoad.lean](io/CovenIO/EmptyLoad.lean) models which load a snapshot's rows
take (§16.2). A load that judges the library once it has the writer gives what
the load into a library with rows gives (`judged_load_agrees`). One that goes by
what the library had as staging began can keep a row that the snapshot doesn't
have (`stale_judgment_keeps_row`), or put a second row at one key
(`stale_judgment_repeats_key`).
The cases of `snapshot_staging::file::tests::each_form_gives_one_library` load
one snapshot in both ways, and
`snapshot_staging::file::tests::a_row_written_after_staging_loads_as_one_written_before_it`
writes a row between the staging and the load.

[Staging.lean](io/CovenIO/Staging.lean) models how several threads stage one
snapshot (§16.2). They decode runs of a batch's frames apart from each other,
and the one that writes takes the runs in the body's order and compares the first
record of each with the last one before it (`run_apart`). The outcome is that of
one thread (`runs_stage_as_one`) however the batch is cut
(`cut_changes_nothing`), so what a staging holds when it ends, and why it ended,
depend on the body's batches alone (`staging_judges_the_bytes`). Two shapes
fail: the fault that a thread finds first depends on timing
(`first_found_depends_on_timing`), and a fault that keeps the runs of its batch
written before it leaves records that depend on the cut
(`kept_runs_depend_on_the_cut`). The tests of
`staging::batch::tests` stage bodies with one fault or two, and a body that the
schema refuses, on one thread and on four: the failures, the records on the disk
and their digests are the same.

## Rechecking a refusal

[Recheck.lean](io/CovenIO/Recheck.lean) models when a refusal is checked again
(§19.1). A refusal is a verdict on bytes that never change, judged against a
history a stuck device never moves past, so only coven's own code can change it.
The record names the build of coven that last refused the input. Any other build
rechecks it (`other_build_rechecks`), so every build that would judge it
differently does (`differing_build_rechecks`); the recording build never does
(`own_refusal_waits`), and loses nothing by waiting, since it would refuse again
(`waiting_loses_nothing`). A recheck that refuses again records the running
build, so each build rechecks at most once and never loops (`recheck_once`). A
number several builds share, such as a package version development never moves,
would strand the device: a build that would accept the input never rechecks a
refusal another build with the same number recorded (`shared_key_strands`).

The model takes a build to be distinct from every build whose code differs.
Rust draws a fresh random build identity each time it compiles `coven-sync`,
whose internal crates and the crates below them make every refusal: a change to
any of that code, or to a dependency, compiles it again. A store opens with the
identity, and the database records and compares it.
`sequence_sync::slot_reading::tests::a_refused_slot_is_rechecked_once_by_another_build` runs a
device whose slot was refused over bytes that check out: the same build keeps
the slot refused, another build applies it.

## Checking

Run `lake build` in `spec/proofs/io`. The root imports every retained module;
[Axioms.lean](io/CovenIO/Axioms.lean) audits the results. `//spec/proofs/io:build`
rejects unfinished proofs and custom axioms, and the package's other tests run
the Rust tests above with `COVEN_IO_LEAN` pointing to the built runner. These models do not
specify serialized object bytes.
