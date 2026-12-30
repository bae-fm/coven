# Queued originals, conversion and data verdicts

The Lean package in [queue](queue/) models immutable authored records,
per-change data verdicts, schema conversion and atomic local installation.
The [sequence package](sequence.md) models claim settlement, shared-slot
publication, captured raises and reload scheduling.

## Records and boundaries

[Model.lean](queue/CovenQueue/Model.lean) separates a write's identity,
version, disposition and row changes. A row change retains its generation,
operation, generation source and replaced setters. The history enumeration
is timestamp order for well-founded source lookup; it is not a storage path.
Expanded read sets and covered-write sets are inputs derived from the applied
slot prefix and selected snapshot. They are not per-device position objects.

`recorded_reads_do_not_exclude` proves that reads alone cannot change a write's
admission. Authority, reset coverage and schema eligibility are supplied
separately. [Verdicts.lean](queue/CovenQueue/Verdicts.lean) uses the merge
package's data-dependency rule for each row change, including changes in the
same write that have different outcomes. `changes_converge` and
`change_value_accounted` cover agreement and preservation of original values.

`capture_records_loss`, `snapshot_drop_stays_dropped` and
`snapshot_loss_preserves_cause` preserve source verdicts with snapshots,
independently of dismissible loss records. The examples in
[DataExamples.lean](queue/CovenQueue/DataExamples.lean) check mixed writes,
implicit own reads, actual setter evidence, chains through partially lost
writes, schema losses and empty-valued deletes.

## Conversion preserves originals

[Pending.lean](queue/CovenQueue/Pending.lean) distinguishes an untried original
from one with fixed preparation metadata. It makes no provider requests.
[Conversion.lean](queue/CovenQueue/Conversion.lean) keeps these originals
separate from the interpreted history used by the merge.

`conversions_preserve_uploads`, `conversions_preserve_attempt` and
`conversions_preserve_untried` prove that repeated conversions cannot rewrite
queued originals. `reload_matches_receiver`, `receive_matches_evaluation`
and `receive_agreement` give the same interpretation to the original author
and another receiver under the same selected boundaries and evidence.

Conversion first determines admission and data dependence. A dependent change
keeps its original values as a frozen loss; an independent change can be
converted. `dependent_change_not_converted`, `independent_change_converted`
and `converted_change_matches_receiver` prove these cases and their agreement
with receipt. `explicit_drop_preserves_values`, `lost_never_reconverted`
and `conversions_preserve_frozen` preserve losses through later schema changes.
Callbacks here are successful validated functions; executing application SQL
and handling a failed transaction are outside this conversion model.

[ConversionChecks.lean](queue/CovenQueue/ConversionChecks.lean) gives
conversion the merge package's admission guard as its per-change losses: the
change's sources in other writes, the owner check under the current declaration
and kept creators, the foreign-key check against the write's original schema, then
the changes of its own write that it depends on. `guard_none_iff` states when the
guard keeps a change. `failed_check_frozen` proves that a change failing its owner
or foreign-key check stays frozen. Its loss names the change's dropped sources when
another write supplied one of them, and the failed check otherwise.
`converted_passed_checks` proves that a change the converter reaches passed each
check. The owner policy, the reconstructed
execution and the dependency edges are inputs, as in the merge package. The
merge package's `receipts_against_the_model::receipt_matches_the_model` compares Rust's
verdicts with the guard; Rust's received interpretation converts only the
changes those verdicts keep.

[ConversionChain.lean](queue/CovenQueue/ConversionChain.lean) selects a chain
from migration statements. `statement_plans_agree` proves that devices select
the same chain. `row_classification_diverges` shows why classifying a migration
from the rows it happens to affect can give different answers.
`one_step_is_conversion` connects a one-step chain to the conversion above.
`additions_pass_unchanged` composes a range with no breaking steps by the
identity; `newest_breaking_write_admitted` proves admission with unchanged
values at the newest breaking version under a later additions-only raise.
`chain_available_iff` requires a converter for every crossed breaking step,
and `retained_step_required` proves that an older write uses that converter.
`explicit_drop_excludes_older` proves exclusion whenever a crossed breaking
step chooses `Drop`. `addition_raise_cases` checks both
schema versions below an additions-only raise to 3.

Declarations distinguish additions from breaking migrations with an explicit
`OldWrites` choice. `undeclared_breaking_refused` and
`declared_breaking_addition_refused` prove refusal in both directions.
`mismatch_preserves_state` and `accepted_prefix_does_not_commit_on_mismatch`
preserve the entire prior state, including accepted steps before a mismatch.
These proofs assume transactional staging, rather than proving SQLite.

[MigrationKinds.lean](queue/CovenQueue/MigrationKinds.lean) finds the
declarations that a kind is judged by. `declarationsAt` gives each version the
tables that the next breaking migration starts from, or the app's newest
declarations, and `kind` compares those before and after a migration.
`kinds_of_a_new_install` proves that a device finds the same kinds whatever it
recorded and whichever version it upgrades from, and
`recorded_classification_diverges` shows that deciding by the record does not.
`new_file_column_breaking` covers a file reference column that a migration
adds, and `started_table_breaking` and `left_table_breaking` a table that starts
or stops syncing. `admits` is the check of a device's record of declarations,
and `omitted_table_refused` and `changed_declaration_refused` state what it
refuses. `unstopped` is the check of a table that stops syncing:
`recorded_table_stays_declared` proves that after an open that passes, a table
that the last open declared and that no breaking migration of the run stopped is
declared. `skipped_release_runs_the_stop` shows that a device which skipped the
release with a stop runs it, and `versions_can_differ` that two devices at one
version can still differ on a table that one of them never declared.

`unstarted` is the check of a table that starts to sync, with whether the table
has rows and whether a migration of the device stopped it.
`declared_table_rows_recorded` proves that after an open that passes, each row
of a declared table has a merge record. `receives` is what a device does with a
change from storage, and `left_out_only_after_a_stop` states when it leaves one
out. `later_release_hides_a_stop` shows why the device records its stops.

The model takes each migration's renames, the tables it touches and whether it
drops or renames a table as inputs, which Rust finds from the statements.

## Merge and migration

[RowMerge.lean](queue/CovenQueue/RowMerge.lean) composes per-change verdicts
with the existing merge. `mergeInput_valid`, `rows_and_losses_converge` and
`row_value_accounted` cover surviving generation witnesses, agreement and
original-value accounting. [Migration.lean](queue/CovenQueue/Migration.lean)
authors ordinary deletes for the supplied hidden rows and freezes their
original values and setters. Converted edits keep their original generation;
they cannot overwrite a later incarnation.

[Keys.lean](queue/CovenQueue/Keys.lean) checks key-selection decisions given
membership, exposure and delivery facts. These facts are supplied by the
applied sequence; the queue model does not prove their selection or the
cryptography of the resulting ciphertext.

## Availability and commit refusals

`reloading_refused` in [Verdicts.lean](queue/CovenQueue/Verdicts.lean)
characterizes the reloads that refuse writes: resets, breaking raises, newly
readable circles, and rebuilds after the log judged a write otherwise than a
migration had. It doesn't model the write that completes a bound upload, which a
rebuild's wait lets through (coven.md §17.4). `reloading_blocks_commit` excludes
these reloads from a commit's touched audiences. `ordinary_reload_accepts` lets ordinary reloads
accept writes against the adopted view, including after the floor passes the
next slot. A failed reload preserves that view and its gate; successful
installation adopts the target view and its complete materialized state.

[AtomicReceive.lean](queue/CovenQueue/AtomicReceive.lean) models a local
transaction: changes are staged before the consumed number advances.
`never_half_visible` proves that observers see either the previous state or
the complete committed result. `crash_discards_transaction` discards only
uncommitted work. These theorems assume transaction semantics; they do not
prove SQLite's implementation.

## One shared log with migrations

[SharedLog.lean](queue/CovenQueue/SharedLog.lean) runs devices over one shared
log: they edit, read, send, update their app, raise audiences, announce and
load snapshots, join by invite, restore, and make each other admins or plain
members. An invited device's admission registers it before it loads; a restored
one loads, or applies the slots from the first, and registers after.
[LogReading.lean](queue/CovenQueue/LogReading.lean) has what a device reads from
the slots, and [DeviceSteps.lean](queue/CovenQueue/DeviceSteps.lean) how it loads,
waits, rebuilds and forgets. For each audience, a device has the shared state, or
its *own state*, which its migration made from the shared one before a raise
landed. [AudienceState.lean](queue/CovenQueue/AudienceState.lean) has the
functions that change a state: one row's cells and generation, and a record for
each change with its verdict and stop slot.

Ana's laptop migrates note 42 while her raise waits, then reads Ben's edit in
its own state. The edit replaces the title there, so the change that had set it
stops. That stop is *pending*: no device has read the slot where the laptop's
state becomes the shared one, which is the raise's. A load gives each pending
stop the raise's slot.

Ben's app migrates over an edit of his that waits in his queue. Ana makes him a
plain member before it lands, so the log refuses it, and what his migration did
is wrong. The audience then waits for a rebuild (`keepOrWait`), which runs his
migration again over the rows that had landed before its marker (`rebuilt`).
The search found these things about that rebuild:

- An edit in the marker's own slot, before the marker, is among those rows.
- The audience waits too when the log *accepts* an edit that the migration had
  seen refused. The marker counts as having read it, so it would be gone with no
  lost value.
- A circle's migration may have read the store. What the store accepts in a
  device's own state is certain once the store is raised, so the store is raised
  first, and a circle's rebuild leaves out what the store refused.
- The migration may leave a row as it was this time, where the first run had made
  or deleted it. A later edit names a generation of it that the row doesn't have.
  Such an edit is dropped when it names a migration write as the source of that
  generation. The merge would refuse the slot.
- An edit of the store that a migration captured and that the store then doesn't
  count makes the circles' rebuilds wait until the store is shared
  (`capturedFirst`). A rebuilt circle has no record of what its migration read
  there, so a later verdict couldn't make it wait again.
- A device that loads an older version again, after a raise to it or from a
  snapshot, keeps its markers (`waitAt`). A new marker would come after its later
  edits, which are in the new form, and the rebuild would lose them.
- A circle can be ahead of the store. Its rebuild first takes the store's rows
  through the device's own markers up to the circle's version, each at its place
  (`storeSteps`). Otherwise the circle's migration would not read an edit of the
  store that the device made between two markers.
- A device that updates again ends the raise that it had prepared at the older
  version (`migrationEndsRaise`). Landing after another device's newer marker, that
  raise would have rows that a rebuild under the marker doesn't start from, and a
  genuine edit would stop a device.

[OwnState.lean](queue/CovenQueue/OwnState.lean) proves, over the same functions:

- **A genuine edit's source counts exactly when it was accepted**, on each
  device, in the shared state or in its own (`genuine_counts`). `History` states
  what this assumes of the log: a raise's state follows from the shared state
  that its raiser's migration write had read, no other raise is between the two,
  and each stop that it adds is at the raise.
- **What a write had read** of the shared state is worked out from the log
  (`Facts.sharedRead`). The slot is never past what the author's own
  state had read before it left the shared one (`sharedRead_le_branch`), and a device's later
  write had read no less (`sharedRead_mono`).
- **Forgetting changes no verdict and no row** for a write that had read past
  what was forgotten (`forget_applyPart`).
- **The slots below a raise count the same** whether the raise's snapshot
  covers them or a loading device reads them after it, when their stops are at
  the raise (`dated_applyPart`).
- **Each kind of migration is covered**: a rewrite, a delete, a new row and a
  value from another row (`migrateRow_follows`).

`shared_log_search.sh` runs [SharedLogRunner.lean](queue/SharedLogRunner.lean),
which searches random sequences for one after which a promise fails. The
promises are that devices show the same rows and the same lost edits, that no
device stops, that each sends its writes, that a device that starts from
any usable snapshot ends the same, that no migration behind a raise had read an
edit that the log refused, and that no accepted edit is gone without a record. A
forged edit is left out of the promise on refused edits: a device's own state may
accept one that the shared state refuses, and its author could have written that
value openly. An
audience may wait for good while the app's migration can't run over its landed
rows. The search also checks that the running log
gives `genuine_counts` its answer, which the proof takes from `History`.
Each `shared_log_without_<rule>` runs a short sequence that breaks a promise
without that rule. Some devices forge edits: they name a source that they don't
show, or claim to have read less than they had.

A device below its app's breaking version has nothing of an audience until a
raise or its rebuild, and then what a new device that loads the audience has.
Until it is registered it queues no marker for that rebuild, and the commit
that applies its registration queues one. Each device refuses a write that
read less than the slot that registered its device (§7.1), so a restore whose
load queued the marker would stop the sync
(`markerAwaitsRegistration`).

The model has one row in each audience, no foreign keys, no owners, no resets
and no removed devices. A migration drops or rewrites columns, sets a value from
the row or from the store's, deletes a row by its value, makes one, or can't run
over some rows. Its converters accept or drop an old part. The model has no app
CHECK that refuses a converted edit.

## Checking and Rust comparison

Run `lake build` in `spec/proofs/queue`. Every retained module is imported by
the root and [Axioms.lean](queue/CovenQueue/Axioms.lean) audits the results.
`//spec/proofs/queue:build` rejects unfinished steps and custom axioms.

`authoredRunner` calls [Checked.lean](queue/CovenQueue/Checked.lean) and the
merge package's authored-source validation.
`write_sources::authored_sources_differential` uses `COVEN_AUTHORED_LEAN` to compare
the sources that Rust's capture names with the ones that the merge model expects of
the author's state, and requires both to refuse a write that names itself as a
source. The runner also checks the generation and the cell that each source
supports. Rust's receiver doesn't, so the test compares those for captured sources
alone.
`migration_receipt::conversion_chain_matches_lean` uses
`COVEN_CONVERSION_LEAN` to compare `conversionRunner` with actual database
receipt and migration refusal: additions after a breaking raise, explicit
drop choices, unchanged values, mismatched declarations with complete rollback,
and ordered conversion across additions, through receipt and reopening.
Row-merge and migration examples are checked in Lean; these runners do not
compare those entire subsystems. The sequence runner covers the shared-slot
rules separately.
