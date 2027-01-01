# Storage publication, files, clocks and authorship

The Lean package in [storage](storage/) covers create-once publication,
immutable bytes, conditional floor uploads, file lifetimes, timestamp ordering,
signed openings and provider key custody. The [sequence model](sequence.md) covers device-copy
detection, claim settlement, floor coverage, cut-off and snapshot selection.
Neither package proves the binary encodings in `format.md`.

## Create-once publication

[Objects.lean](storage/CovenStorage/Objects.lean) models slots, snapshots and
files as paths with immutable contents. `create_preserves` and
`stored_history_preserved` retain occupied objects. `settled_iff_equal` requires
complete byte equality to settle a retry. `conversion_preserves_upload` keeps
tried and untried records unchanged; `first_attempt_keeps_original` preserves
the untried record through sealing. `retry_fixed` and
`retries_identical` keep the attempt unchanged. The nonce results assume the
modeled encoder and path assignment; they do not establish cipher security.

[CopyPublication.lean](storage/CovenStorage/CopyPublication.lean) models a
private staged upload copied atomically to a shared destination. Private
staging and cleanup do not publish shared objects. `race_one_winner` and
`race_occupied` establish create-once behavior under the model's conditional
copy primitive. `lost_reply_settles` and `marker_settles_bytes` use the fixed
attempt and destination evidence to settle a lost reply.

`check_then_write_two_winners` shows why a separate existence check cannot
supply that atomicity. `put_racing_copy_two_winners` shows why racing a direct
write against the copy is insufficient. `every_copy_at_most_one` and
`copied_at_most` cover one destination per copy.

The `Recorded` model journals private temporary objects. `staged_recorded`,
`retry_clears` and `failed_deletion_retry_accepted` cover retry after staging
or cleanup failures. `attempt_naming_strands` demonstrates why naming a
private object by a later attempt can strand an earlier upload.
`shared_never_fails`, `shared_occupied_identical`, `attemptCopy_retry_empty`,
`retry_publishes`, `shared_temporary_missing` and `shared_temporary_both_stored`
state the shared/private publication outcomes cited in Appendix E.10.

Atomic conditional copy, truthful reads and provider replies are assumptions.
`createRunner` compares these model operations with the S3 and OneDrive
request-level tests through `COVEN_CREATE_LEAN`. Provider certification and
live races are separate from these proofs.

[LocationClaim.lean](storage/CovenStorage/LocationClaim.lean) models the
location marker of a store that needs its location to itself: a Dropbox shared
folder, a OneDrive folder, or an S3 bucket (coven.md §20.3). Setup creates the marker with the same create as a slot and
passes only when the marker names its store; no listing appears in it.
`at_most_one_store` shows that two setups that both pass, with any creates
between them, name the same store. `retry_passes` lets a retry of one store's
setup pass, and `reconnect_refuses_other` refuses another store at a claimed
location. `createRunner` compares setup and reconnect with the S3, Dropbox and
OneDrive adapters' request-level tests.

## The keeping computer's folder

The models above take a publication, and a replacement of the floor pointer, as
one step that lasts. On a computer that keeps a store coven makes that step
itself, from a rename and a later flush of the folder (Appendix E.13).
[FolderPublication.lean](storage/CovenStorage/FolderPublication.lean) models the
state between the two: a name that every reader of the folder sees and that a
power loss can take back. The provider flushes before each answer, and an
unflushed folder answers nothing (`unflushed_unanswered`). So what a reader is
told is on the disk (`answered_is_kept`, from `empty_good`, `change_good`,
`step_good` and `steps_good`). It stays there through later creates, restarts and
power losses (`step_keeps_object`, `answered_object_stays`), a create at its name
is refused (`answered_create_refused`), and a replaced object never goes back
(`step_keeps_revision`, `answered_revision_never_back`).

With the flush, a create and a replacement each are the one lasting step that
the other models take (`create_is_one_step`, `replace_is_one_step`). A power loss
before it leaves the name as it was or as the change made it
(`loss_is_before_or_after`), and a create whose flush failed settles on its retry
(`failed_flush_settles`). Three counterexamples show why each flush is there:
`early_answer_splits_history`, `open_without_flush_loses_name` and
`early_answer_goes_back`.

The model assumes that the file system refuses an occupied name in the rename
itself, and that a flush that succeeded survives a power loss.

## The floor pointer

[FloorUpload.lean](storage/CovenStorage/FloorUpload.lean) models the floor pointer
as one small record with a revision, replaced in one request. Each write retains
either an absent-path condition or the revision its writer observed. A stale
replacement leaves the pointer unchanged; a successful one stores the whole
record. Two writes sharing one condition cannot both succeed (`stale_keeps_floor`,
`stored_whole`, `one_winner`). The model assumes atomic comparison at
replacement and a fresh revision for new pointer bytes. It does not prove a
provider's implementation. `floorUploadRunner` compares production storage calls
with the model through `COVEN_FLOOR_UPLOAD_LEAN`.

[FloorPointer.lean](storage/CovenStorage/FloorPointer.lean) models the pointer
with the bodies it names. Each body is created once at a name of its writer's own
(`floors/<device>/<n>`), and a device never uses a number twice. A device
journals a floor write before it replaces the pointer, deletes a body only once
the pointer no longer names it and no journaled write names it, and a device gone
for good has its bodies cleared by another. The pointer always names a body in
storage (`pointer_names_published`, `steps_good`), no step removes the body it
names (`named_body_kept`), and deleting a body never moves it
(`delete_keeps_pointer`). A replacement refused because the pointer moved first
leaves it as it was (`refused_replace_keeps_pointer`), so its writer deletes its
own new body without touching anything named (`delete_own_unnamed`); of two
replacements under one observed revision only one moves the pointer
(`one_pointer_winner`). A deleted name is empty again, and a delayed create can
recreate a body there; nothing reads it, because readers follow the pointer
(`late_create_unread`) and the pointer moves only to a body its writer journaled
(`pointer_moves_to_journaled`). A body upload no record names is a stray at a
name only its device looks at, which the upload session's sweep ends
(`open_sweeps`, [UploadSession.lean](storage/CovenStorage/UploadSession.lean)).
`floorPointerRunner` compares the memory provider's body creates, conditional
pointer replacements and deletes with the model.

Native request tests check the provider conditions; sequence tests check that
failed uploads, uncertain replies and failed cleanup retain the journal and
prevent early slot deletion.

## Files

[Files.lean](storage/CovenStorage/Files.lean) distinguishes absence, damage,
read failure, availability, a file on this device only while it uploads, and a
file on another device only. `available_iff` and `wrong_size_is_damage`
characterize status; `absence_is_lost` shows that a confirmed absence at a
stored file's path is missing, never uploading, and `uploading_only_here`,
`device_needs_no_storage` and `device_only_elsewhere` that only a file on this
device only is uploading, and that a file on one device only is judged with no
storage request. `read_absence_matches_status`, `read_agrees_with_status`,
`wrong_size_read_is_damage`, `past_end_is_damage`, `present_never_absent` and
`complete_object_reads` connect status with range reads. An error cannot become
an absent or valid object.

On the computer that keeps the store (§20.3) an object can be made from the
person's original, which has problems of its own. `original_problem_not_lost`
shows that such a problem gives *missing* with that reason and never *lost*, and
`read_original_matches_status` that a read gives the same one. `served_is_uploaded`
shows that what a request reads and encrypts from an original is a run of the
bytes that an upload of it stores, chunk for chunk, whatever the person does to
the file meanwhile: the request checks the bytes it read, and encrypts those.
`unchecked_original_reuses_nonce` is the counterexample without the check, and
`failed_chunk_outlives_facts` shows that a check of size and time never ends the
finding of a failed chunk. The step `stageStored` stages a file whose object is
in the folder already, and `startKeeping` is the transaction that ends such a
computer's setup. `stage_stored_queues_nothing` and `start_keeping_stores_all`
show that neither leaves an upload queued, and that the second leaves no file on
this device only.

The file model follows one device: the rows' references to files, its file
records with their coordinates, the upload queue with the files each upload
stores, what storage holds, the stored paths named by records its unpublished
writes deleted, and the deletion candidates. `stage_writes_no_cloud` shows the
staging write records no file as stored, and `stage_local_writes_no_cloud`
that staging a file on this device only, with no upload, doesn't either. This
model has one upload per switch, as a move of one file has.
`completion_stores_waiting` shows a completion switches each file still
waiting for the upload to the stored location, which storage holds, in one
write; `stale_completion_writes_nothing`
that an upload no file waits for switches nothing. `shared_file_stays` shows a
record stays while another row references it, `last_reference_deletes` that
the write removing the last reference deletes it, and
`replaced_upload_writes_nothing` that the upload of a file a write left with no
reference then writes nothing. `settle_deletes_unreferenced` shows that a
device's own write at the start of a pass deletes each record with no reference
in the audiences it may write in, `settle_keeps_unaccepted` that it leaves each
other record as it was, and `settle_with_nothing_writes_nothing` that the
device makes no write when there is none to delete. `late_reference_taken_out`
shows another device's late reference to a deleted record references nothing.
`completion_idempotent`, `completion_retires_queue` and
`unconfirmed_changes_nothing` show a completion happens once, in the
transaction that retires its upload, and that an unconfirmed attempt or a crash
before it changes nothing. Unequal bytes leave the queue intact and refuse that
file attempt; they do not request a device reset.

[UnreferencedFiles.lean](storage/CovenStorage/UnreferencedFiles.lean) models
the list of files whose records a device deletes: its records, its references
and the list. A transaction replaces the records and the references, adds the
files whose last reference went and the files whose record arrived, and then
removes those that a reference names or whose record is gone.
`listed_transaction` and `listed_run` show that a list equal to the records
with no reference stays equal to them. `arrived_record_needed` shows why a
record that arrives is added: a new device loads one with no reference.
`settling_leaves_none_unnamed` shows that a device which then settles has no
such record left in the audiences that take its write.

[LostReferences.lean](storage/CovenStorage/LostReferences.lean) models the
files a frozen lost value names: those whose ids are among its values and
whose records are in its audience. `rename_loses_a_file_named_by_column` and
`drop_loses_a_file_named_by_column` show that naming files by the declared
file columns loses a file once a migration renames or drops the column.
`other_audience_unnamed` shows that a lost value of one audience names no file
whose record is in another. `referenced_iff` gives a device's references from
those of its rows and of its frozen lost values.
`kept_lost_value_keeps_its_record` shows that whatever a transaction does to
the rows' references, a frozen lost value it keeps leaves its file off the
list and its record through settling. `unnamed_file_is_listed_and_deleted`
shows the other direction: once no row and no lost value names a file, the
transaction lists it and settling deletes its record.

[Moves.lean](storage/CovenStorage/Moves.lean) models moves of several
files: each file waits for at most one move through its upload, storing an
upload marks it stored, and a move switches every file still waiting for it,
in one step, only once every one is stored (`switch_needs_every_upload`). A
move that fails or is cancelled switches none, and a file whose last
reference goes drops out. `move_whole` shows that from a state with no moves,
in every reachable state, a move's files are all in the cloud or none is.

Each move also lists its files, which `coven_moves` shows the app. The state
gives each file at most the one move listing it, so a file is in one move at a
time: recording a move or joining one takes only a file no move lists, a
failed one included. The step recording a move lists its files, and a file
that comes to wait for a moving move, as a new file over a waiting file's
bytes does, joins it. A failure keeps the listing, a cancel or a switch ends
it, and a file whose last reference goes leaves it. `list_while_live` shows
that from a state with no moves, in every reachable state, only a moving or
failed move lists files, and every file waiting for a moving move is listed
under it. `fail_keeps_list` shows the step failing a move keeps every listing
and leaves no file waiting for it, so a failed move lists the files the app
can cancel it for.

[Shared.lean](storage/CovenStorage/Shared.lean) adds to those steps a
write making a new file over an existing file's bytes, as `existing_file`
stages one for a row in another audience and as a moved row gets one: a
record of its own with the same size, content hash and coordinates, waiting
for the same upload if one still stores them. It also adds deleting stored
bytes, which happens only to a deletion candidate that no record names, no
upload holds and no unpublished write keeps. `steps_cloud_stored` and
`steps_reachable` show both invariants above hold with these steps too, and
`purge_unnamed` that stored bytes are deleted only when no record names them.
`bytes_stay_while_either_record_names_them` follows photo A and a file over
it: deleting A's record leaves the bytes for the other, and deleting both
lets them go.

[Seen.lean](storage/CovenStorage/Seen.lean) models what the uploader can count
on from other devices before deleting a candidate (§17.10). Each other device
has its writes in the order it made them, each with the slot it had read
through and whether it names the bytes, a published prefix, the slot that
added it, and whether an entry stopped it for good (§14.1). Each write reads
at least as far as the one before, and through the slot before the one that
added its device. A device has seen a slot when it published a write that read
through it, was added after it, or is gone for good. `seen_unpublished` shows
that every write a device not gone for good that has seen the slot can still
send read through it, and `missed_published` that every write of another such
device that missed the change is then published, where the reference evidence
finds it.
`unseen_copy_unpublished` follows Ben's copy that missed Ana's delete: it names
the bytes, unpublished, while nothing published does, which is why the rule
exists. `next_write_publishes_copy` shows Ben's next write sending it, and
`gone_holds_nothing` that a device gone for good holds nothing back. The model
leaves out where a write's names come from: that a write made after reading
the change names the bytes only through a record the evidence still sees is
argued in §17.10, not proved.

[Evidence.lean](storage/CovenStorage/Evidence.lean) models what the kept
snapshots and slots say about stored files. An object carries the app version
it was written at, the keys its parts are sealed under, whether its bytes
decode, the coordinates of its file records and its lost values. It states its
names when the device holds every key and the bytes decode, and a file goes
when every kept object states its names and none names the file. The model
proves that a named file stays, that one unread object keeps every file, that a
file nothing names goes, that the app versions change nothing and that an
unfrozen lost value names nothing. Its counterexample reads only objects of the
device's own version, and keeps a file that no object names. The model takes
each object as authenticated and its records as decoded. That a load's further
checks refuse an object and add no name is argued in coven.md §17.10, not
proved.

A device keeps what it read of an object, while a snapshot's owner can delete
its body. The model's pass over a file asks storage about each object that
holds the file back, where the device may ask by then, and forgets one with no
body. `stored_holds` and `names_hold` show that a file a stored object holds
back stays whatever the device asks, and `asked_counts_stored` that, once it
has asked about each object holding the file back, it decides as the stored
objects alone do, so it asks about no other. `asking_twice` shows that asking
again changes nothing, and `unasked_deleted_keeps_file` that a device that
never asked would keep a file only a deleted body names. The model takes a
deleted body as gone for good, and leaves out when the device may ask again:
the waits of §6.7 only delay a deletion.

[Holds.lean](storage/CovenStorage/Holds.lean) models how bound uploads hold
one device's writes (§17.4). Writes are numbered as they commit, and a pass
publishes the largest prefix it may: one that ends before every queued bound
upload's first held write, and at or before a captured raise's marker. A
write staging a bound file queues an upload holding from its own write, or
from the first write a queued bound upload holds, and the write completing an
upload, or dropping its file's last reference, ends it.
`held_unpublished` shows that while a bound upload is queued, no write from
the one staging its file on is published. `held_with_completion` shows a pass
publishing a held write publishes the write that ended its upload in the
same prefix, unless a raise's marker falls between them: a held write and its
completion share a slot. The raise is published only once every write through
its marker is (§18.5). With a marker between them, `raise_waits_for_held`
shows the raise can't be published while the held write's upload is queued,
`held_with_marker` that a pass publishing the held write publishes through
the marker, and `completion_after_raise` that the completion isn't published
while the raise waits: the held write and the marker go out together, then
the raise, then the completion. The model takes the queue's order and a
slot's contents as §6.3 gives them; reading the caps and the queue in one
committed state is the code's.

[Keep.lean](storage/CovenStorage/Keep.lean) models files kept here (§17.8):
the write switching a move's files records a pin request for each one kept
here, a made pin ends its request, and the app's unpin of the file ends it
too, as do a file's record going and a switch taking the file off its stored
bytes. `requested_by_switch` shows a request appears only in the write
switching its file to the cloud, for a file kept here, and
`unkept_unrequested` that a file not kept here gets none.
`unpin_ends_request` shows the app's unpin ends the request with the pin, so
no pin of coven's follows unless a switch requests it again.
`request_ends_made_unpinned_or_gone` shows a request ends only once its pin
is made, the app has unpinned the file, its file's record is gone or the file
has left the cloud: a failed attempt and the app's own pins leave it
waiting. A failed attempt waits as an upload's does:
`change_ends_pin_wait` shows a change of credentials or connection, or a start
of sync, ends a wait for a person, and `change_in_pin_attempt_counts` that such
a change counts for the attempt then running.

The file model's `makeLocal` step is this device's one write making cloud
files device-only here (§17.3), with the app's own change in it when the
switch is a step of the app's write, and `leave` another device's published
one. `make_local_whole` shows the switch alone changes every file it names
to this device, or nothing, and `make_local_keeps_candidates` that it makes
no path a candidate: the stored paths it takes the files off stay with its
unpublished write, as a delete's do. `make_local_with_whole` and
`make_local_with_keeps_candidates` show the same of the write carrying the
app's change, which is refused whole when that change removes a switched
file's last reference; both still keep every cloud file stored and every
stored path within reach.
[DeviceOnly.lean](storage/CovenStorage/DeviceOnly.lean) models the copies
such a call writes into the person's folder and the folders it makes for
them: recorded, with which copy lies in which folder, before any of them
exist; the copies reserved while the call runs; placed, kept together by the
switch, lost to another device's switch, or removed, by the call's own
abandon or by a later write or opening once no running call reserves them.
`removal_takes_unchanged` shows removing a copy coven placed, as it left it,
leaves nothing at its path; `person_files_stay` and
`abandon_person_files_stay` that no step of coven's takes away a file the
person wrote or changed; `person_files_unchanged` and
`abandon_person_files_unchanged` that none writes onto it or marks it as
coven's own, since a copy is placed only at a path with nothing at it (the
model records presence and whether coven wrote or the person changed a file,
not its bytes, so this is the whole of coven's writes into a person's folder);
`kept_stays` and `abandon_kept_stays` that none
takes a kept copy; and `switch_whole` that a call's switch keeps every one
of its copies, each placed before it. `made_only_by_mkdir` shows a folder
counts as made only in the step whose mkdir found nothing at its path, and
`folder_removal_made_empty` that only an empty made folder no recorded copy
needs is ever taken away; so a folder that was already there stays
(`found_folder_stays`), and so does one a recorded copy lies in
(`needed_folder_stays`). `reserved_stays` shows that while a call reserves a
copy it hasn't switched, no step but its own abandon takes the copy's
record, its file or its folder links, and `released_removable` that once the
reservation drops, the next write can take it. The person's own changes to
files and folders between steps are left free, so a folder the person puts
in place of the call's own after its mkdir counts as made, and goes if
empty. `ended_description_leaves_original` shows that ending the description of
an original (§20.3) leaves the person's file as it was.

[LocalBytes.lean](storage/CovenStorage/LocalBytes.lean) models a device's own
file bytes, and on the computer that keeps the store the objects it makes in the
storage folder, and the rows naming them across crashes (Appendix C.3): a name is
recorded for cleanup before its file exists, bytes are durable before a row
naming them commits, which clears the record, a release records the bytes for
deletion in its own commit, and a crash loses only bytes not yet durable.
`rows_durable` shows no row ever names bytes that aren't durable;
`objects_durable` the same of an object of the storage folder;
`bytes_findable` that every file on disk is named by a row, is such an object or
is recorded for cleanup; and `delete_spares_rows` that a deletion, going by its
record, never takes bytes a row names or a named object. `early_commit_strands` and `unrecorded_file_lost` are
the counterexamples: a row committed before its bytes are durable names
missing bytes after a crash, and a file created before its name is recorded is
left where no deletion finds it. A flush that reaches the drive's storage is
§3's assumption, and reads that race a deletion are §17.7's.

[ResetBytes.lean](storage/CovenStorage/ResetBytes.lean) models the bytes a
device keeps for its files on it only across resets (coven.md §17.11,
§19.4): whether a record puts each file on this device, whether its bytes are
here, and the latest change that took its record off this device, a write of
its own still queued or a change applied at a slot. A reset names coverage no
lower than the audience's *bound*, the highest coverage announced and the
slot of the last raise or reset, which the sequence model's `audValid`
requires of every announcement and entry, and it may bring back the record
of any file whose change is queued or after its coverage. The device forgets
a file's bytes only while no record puts the file here and the bound has
reached its change. `reset_finds_bytes` shows that in every reachable state a
record putting a file here has its bytes, `kept_until_bound` that so does
every change the bound hasn't reached, and `bound_rises` that the bound never
falls. The counterexamples `forget_on_change_strands`,
`forget_on_landing_strands` and `forget_on_receipt_strands` forget the bytes
with this device's change, once its write lands, and with another device's
change: in each, a reset brings back a record whose bytes are gone. The model
leaves out what the reset's snapshot holds besides the record: that a change
at or below the bound is in every snapshot a later reset names is the
sequence model's rule, not proved here.

`change_keeps_candidates` and `settle_keeps_candidates` show that no write of
this device makes stored bytes a deletion candidate: a deleted record's
coordinates stay with its unpublished write, and `publish_releases` shows
publishing it releases exactly them.

Two invariants hold over every step, other devices' writes included.
`steps_cloud_stored`: every file whose coordinates say cloud is in storage,
given that other devices' writes name only stored bytes as stored.
`steps_reachable`: every stored path is named by a record, held by the upload
queue, kept by an unpublished write of this device, or a deletion candidate, so
a retired upload's bytes and a deleted record's stay within §17.10's reach.
`encrypted_chunk_is_captured` and `file_retries_fixed` require verified
original chunks before encryption and preserve retry plaintext.

`filesRunner` supplies the file staging, completion and status comparisons in
coven-sync through `COVEN_FILES_LEAN`. The model assumes truthful source
checks, authenticated chunks and atomic local transactions, and keeps lost
values and snapshots out: they only add protection, and deleting a candidate
still needs the evidence §17.10 requires. The removed-device folder scan is
proved in [IO](io.md#removed-device-file-scan).

## Upload sessions

[UploadSession.lean](storage/CovenStorage/UploadSession.lean) models one queued
upload going up in parts (coven.md §17.9): the provider's live session, with the
parts it holds, each once, in whatever order they arrived, the sessions it
began that the row never named, and the published object; the queue row, with whether a file
still waits for it, what it records of its session (nothing, a plan naming
where the next session will be, marked or not, or the session with its
confirmed parts), its pending failure and what that failure waits for; the
attempt this process is running, in memory only; and whether the upload's
place is the device's own. A part is its index. The steps are the upload
worker's: start an attempt when the upload is due, resume the recorded session
or record a plan, mark the plan, begin the planned session, record a session,
send any part the attempt hasn't confirmed, publish once every part is
recorded, complete, fail with a class, refuse a begin before its request goes
out, stop for a pause, crash, abort and forget what an upload no file waits
for records, and retire one that records nothing. Parts sent together are
part steps in the order their replies come back, so the model covers an
attempt sending several of a file's parts at once (§17.9). The provider may
lose the reply to a begin or a part, keeping the part, expire its sessions or
lose the completion reply; a part it never got changes nothing, and the
attempt fails.

`steps_good` carries one invariant through every step. The provider's session
holds each part once, and none the file lacks (`held_nodup`), and the published
object is every part once, in order (`published_whole`), after any crashes,
failed attempts, lost replies and expired sessions: publishing waits until the
row records every part. The parts an attempt counts confirmed are ones the
provider holds, each once, so it sends only parts it hasn't confirmed, and a
part whose reply was lost goes again and takes its own place
(`confirmed_held`). The recorded parts are always ones the provider holds,
each once, so the progress `uploads()` and `coven_uploads` show, which is the
recorded session's, is never ahead of them (`progress_never_ahead`). A crash
forgets only memory (`crash_keeps`): every session the provider holds stays,
one the row doesn't name yet as a stray. After it, a session the provider still
has continues from the parts it holds, whichever they are
(`resume_continues`), and one it expired starts over with a new plan
(`expired_starts_over`). No step
changes the location, key and chunk hashes the staging write fixed
(`steps_keep_fixed`).

The row records a plan before the provider begins a session, and marks it
before the request that may begin it (`begin_needs_plan`). Only that step marks
a plan, so a failure, a refused request, a pause or a crash before it leaves
the plan unmarked (`only_mark_marks`). A begin refused after the mark but
before its request goes out, as when the publication gate closes after the
part's admission, began nothing, so its failure unmarks the plan again
(`refusal_unmarks`). A session begun whose name the row never
recorded, because the begin's reply was lost or the process stopped before the
record, is a stray, and only those steps leave one (`steps_stray_le`). Where
the place is the device's own, every stray sits at the place of the marked plan
the row still records (`stray_named`), and the attempt's first
request ends them all before anything else (`open_sweeps`), as does the abort
of an upload no file waits for (`abort_sweeps`), and the upload's next run on a
provider that fails nothing leaves none (`next_run_sweeps`). An unmarked plan
has nothing at its place, so wherever it is, the attempt goes on from it
(`unmarked_resumes`) and the abort forgets it (`unmarked_aborts`). A marked
plan at a shared place may have begun a session nothing tells from another
device's, so it ends nothing there: its abort forgets the plan and keeps the
strays (`abort_sweeps`), and its attempt reads the destination instead. Finding
it empty, the attempt goes on with a fresh unmarked plan at the same name,
beside the stray (`marked_shared_restarts`); finding its own bytes published,
it completes (`marked_shared_taken_own`); finding another object, it fails as
occupied for the caller to settle (`marked_shared_occupied`). The stray can
never publish: a step changes what is published only by assembling the parts of
the session the row names (`stray_never_published`), and once something is
published at the place, no step changes it (`taken_refuses_others`,
`taken_stays`). A device that applied the taken name ends every session there
and publishes nothing by it (`end_dead_harmless`), so the next run leaves none
(`ended_dead_run_sweeps`). What a row records is forgotten only by aborting it,
which ends the provider's session, and where the place is the device's own,
every stray, first
(`forgotten_by_abort`), and an upload retires only once it records nothing
(`retire_needs_no_session`), so it retires with no session left at the
provider, named or stray (`retired_no_session`). A failed abort keeps the
upload queued with what it records, as the upload's failure
(`failed_abort_queued`). Each failure waits as its class says
(`failure_waits_by_class`): `Automatic` for its delay, `AppAction` for new
credentials, a new connection or a start of sync, `Never` for nothing. An attempt starts only when the upload is due, or the app's early
retry covers it (`start_needs_due`), and an abort only once its wait is over
(`abort_needs_ready`). `wait_ends` shows a delay ends only when it passes and a
wait for a person only on such a change, a reopened store's new connection
included, except that an attempt during which a change came leaves no wait for
a person, even one its early retry left standing. `change_in_attempt_counts`
shows such a change counts for the attempt then running, whether its request
fails or is refused, and `never_retried` that a `Never` failure is never retried, by automatic work or
the app: no step sends anything for the upload or changes its failure or its
recorded session.

The first part goes before the record names the session, as an S3 upload's
first part starts its native upload (coven.md Appendix E.10); a failure then
records the session the attempt holds. Ending the sessions at a plan's place
assumes the provider can list them there, and that at the device's own place
they are this upload's alone; coven.md §17.9 and Appendix E.10 name the places
that are a device's own. Outside the model are the provider's own behaviour,
which the model takes as truthful, and the length of each delay, which
[Clocks](#hybrid-timestamps-and-retry-time) bounds. `uploadSessionRunner` runs
the worker's runs, `run` in the model, against the upload worker over
coven-storage's in-memory provider through `COVEN_UPLOAD_SESSION_LEAN`, once at
the device's own place and once at a shared one. The module
`files::tests::abandoned_tests::sessions` in coven-sync has two tests for each
case, one at each place. Its cases also give a new key between runs and, in one
case, while a run's failing request is out, after which the run tries the
upload again. Each test compares, after each run, the queue row, the parts its session
records, the provider's live session and its parts, the sessions it began that
the row never named, the published object, the switched file and the class of
the pending failure. A run sends the parts its attempt hasn't confirmed one at a
time, in index order, as that provider takes them; parts sent together, their
replies in any order and some lost, are covered by the invariant, which holds
over every sequence of steps.

## Sharing with accounts

[ProviderAccess.lean](storage/CovenStorage/ProviderAccess.lean) models one
account on one of the owner's devices as it shares the store and takes
sharing back (§14.2, §20.9): the account's row, with whether the applied
sequence intends it shared, the grant the provider last confirmed and at most
one request; the device's call to the provider; coven's own grant there, and
the grants it leaves in place. A pass fixes a request's target from the
intention before sending it, and forgets the confirmed grant. An entry may
apply at any moment, while a request runs too, and leaves a fixed request
alone. A call may end without a reply, and the device sends the same target
again. A reply confirms its target, or, for a revocation, lists grants left in
place (`AccessRemains`); the owner may remove those, and the app retry the
revocation. Under `Rules.correct`:

- `one_request`: no earlier request runs beside the current one, and the one
  running is the target the row fixed, which applying entries leaves alone
  until its reply is recorded.
- `quiet_exact`: when nothing is listed and nothing runs for the account,
  coven's grant at the provider is the one the sequence intends, however the
  intention changed while requests ran.
- `obsolete_reversed`: a reply for a target the intention has left, a
  confirmation or grants left in place, queues the opposite request instead of
  ending the work or reporting `AccessRemains`.
- `remains_unshared`, `remains_listed`: `AccessRemains` is listed only for an
  account the sequence doesn't intend shared, and leaves the list only when
  the app retries it or an entry intends the account shared again.
- `settles`: from every reachable state, with the intention no longer
  changing, coven's own steps, the app's retry and the owner removing the
  grants coven reported end with nothing listed and nothing running. The
  proof is a measure such a step lowers from every other state (`progress`).

Each rule is needed; leaving one out is a checked counterexample:

- `overlapping_requests_strand`: a revocation queued and sent while a grant
  still runs lands first and is confirmed; the grant lands after, and the
  account stays shared against the sequence with nothing listed.
- `kept_confirmation_strands`: keeping the confirmed grant when a revocation
  fixes its target, a revocation that found a parent folder's grant ends as
  soon as an invite intends the account shared again, though coven's own
  grant is gone. Once the owner removes the parent folder's grant, as she
  was told, the account has no access and nothing is listed.
- `obsolete_finish_strands`: ending the work on every confirmation reports
  Dan's access settled while the provider still grants it, his removal having
  applied while the grant ran.
- `obsolete_revocation_reported`: reporting every revocation's grants left in
  place tells the owner to remove grants from an account the store intends
  shared, while coven's own grant stays taken back.

The model takes as given that a reply means the provider applied the request,
which the live sharing tests check (storage-certification.md), and that a
request whose call ended without a reply took effect, if at all, before it
ended. It leaves out the invitation a grant returns, the order of different
accounts' requests, which the owner's device sends one at a time, and the
owner's other devices, each of which runs the same work.

The same file puts two owner devices on one provider (`Pair`): each keeps its
own row and call, reads the sequence's entries at its own pace, and may stop
for good, after which it sends nothing and records no reply.
`gone_device_strands_share` is what coven does today, a checked
counterexample to the promise of §20.9. Ana's phone sends the grant of an
invite to Dan; before it lands, Ben removes the phone, and her laptop,
applying that, revokes Dan's account and has it confirmed. The phone's grant
then lands, and the phone stops for good reading its own removal. Dan's
account stays shared, nothing is listed on either device, and neither has a
step left that takes it back.

## Hybrid timestamps and retry time

[Clocks.lean](storage/CovenStorage/Clocks.lean) orders a local timestamp after
all observed timestamps without waiting for the wall clock. `stamp_after_latest`,
`stamp_after_every_read`, `different_devices_distinct` and
`stamp_after_snapshot` provide the causal and uniqueness properties used by
the merge. `wall_ahead_uses_zero_counter` and `wall_behind_increments` give
the stamp's value either side of the latest time; `first_stamp` and
`first_stamp_before_epoch` cover a device with no latest timestamp.
`representable_stamp_exists` states the bounded-counter premise, and
`clock_past_range_fails` and `exhausted_fails` its two failures: the model does
not allow arithmetic overflow to become a timestamp.

Storage ages and retry delays are distinct from authored timestamps. An
object's age compares the deleting device's wall clock with the provider's time
for the object plus that time's resolution (§16.6, §20.5). With a clock no
faster than real time, an aged object really was published that long ago
(`age_never_early`); a fast clock can end the wait at once
(`fast_clock_ages_at_once`). A live retry wait runs on a clock that wall-clock
changes don't move (`wall_jump_changes_no_retry`), and its delay never passes
five minutes (`retry_delay_bounded`).
Persisted wait reopening is covered in [IO](io.md#waiting-and-reopening).
`clockRunner` compares timestamp generation with
`write_encoding::tests::lean_differential_clocks` via `COVEN_CLOCK_LEAN`: a
first stamp at the edges of the range, a stamp with the wall clock ahead, and
stamps after receiving writes and loading a snapshot with the clock behind.

## Signed roots and row authorship

[RowAuthorship.lean](storage/CovenStorage/RowAuthorship.lean) models signed
roots and openings of original row changes. `revealed_authentic`,
`snapshot_authorship`, `owned_row_true_author` and `cell_true_author` connect
accepted openings to their original author and values. `multiproof_complete`,
`prune_covers`, `multiproof_minimal` and `hashes_le_absent` cover retained
openings and hashes needed for absent subtrees. `retain_root` and
`retain_revealed` cover a device that holds only an opening: pruning it again
keeps its root and the kept leaves it had open.

A proof names each opened leaf by its position in the tree size it claims, and
the root does not fix that size. `opened_stands`, `stands_first`, `stands_next`
and `stands_last` show that openings which claim one tree shape and reach the
signed root keep the signed tree's order of their leaves, its neighbours and its
ends, so a loader requires one shape of the records of one tree.

[CellProof.lean](storage/CovenStorage/CellProof.lean) separates creation
identity from per-cell values. `creation_complete`, `cell_complete`,
`every_leaf_openable` and `overwritten_not_opened` allow an original creation
and retained cells to be verified without opening overwritten scalar values.
The hash and signature properties are assumptions, not cryptographic proofs.
Snapshot freshness and owner selection belong to the sequence model;
[merge B18](merge.md#b18-owner-tables-and-row-authenticity) uses authenticated
creation identity for permissions.

`authorshipRunner` compares Rust's multiproofs and retained cell openings with
these functions through `COVEN_AUTHORSHIP_LEAN`. The database tests are
`multiproofs_match_the_storage_model` and
`retained_openings_match_the_cell_proof_model`.

## Checking

Run `lake build` in `spec/proofs/storage`. The root imports every retained
module. [Axioms.lean](storage/CovenStorage/Axioms.lean) audits their results;
Bazel's `//spec/proofs/storage:build` rejects unfinished steps and any axioms
beyond `propext`, `Classical.choice` and `Quot.sound`, and the package's other
tests are the Rust comparisons above.
