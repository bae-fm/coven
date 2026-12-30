# Proof of convergence

Owner and admin tables restrict direct writes. Schema-derived foreign-key
changes are verified against authorized direct causes; ordinary constraint
losses still apply to the rows of both. [B18](#b18-owner-tables-and-row-authenticity) states the
checked permissions, causal records, restoration, and SQL boundary.

- This document proves the convergence guarantee of [§2.2](../coven.md#22-convergence) for the merge of [§8](../coven.md#8-merging)
  and the audiences of [§15](../coven.md#15-circles).
- The proof is checked by machine: a Lean 4 development in
  `spec/proofs/merge/`, which has no unproven step and uses no axiom beyond
  Lean's own.
- Each claim names the Lean theorem that checks it;
  [B11](#b11-what-lean-checks-and-what-is-outside-the-model) lists the model's limits.

### B1 The claim

- Two devices that read the same audiences and applied the same writes and
  sequence entries, each in an order that respects causality, hold the same
  database:
  - the same generations of each row, the same write for each generation, and
    the same write for each cell;
  - the same rows in the app's tables, with the same values;
  - the same `_coven_lost` rows, for lost values and removed rows alike.
- This holds whatever order each device ran the removal rules in.
- Two devices that read different circles agree on every row both read,
  except which row shows for a key present in two audiences, and the rows
  taken out with it ([B9](#b9-audiences)).
- `_coven_writes` holds the same writes on both, under row ids of each
  device's own ([§8.1](../coven.md#81-cells)).

### B2 Terms

- *Write*, *row change*, *cell*, *generation*, *audience*: as in [§4](../coven.md#4-writing-locally), [§8](../coven.md#8-merging),
  [§8.3](../coven.md#83-deletes) and [§15](../coven.md#15-circles).
- *Row*: one table, key and audience. The store's note 1 and a circle's note
  1 are two rows, each with its own generations ([§15.4](../coven.md#154-moving-rows)).
- *Had read*: the recorded slot prefix includes `a` before making
  `w`, including its own earlier writes. Passing a position does not mean
  applying its data ([§7.1](../coven.md#71-causality)). Actual generation and
  replaced-cell sources are separate retained evidence in B17.
- *Causal order*: an order of applying writes in which each write comes after
  every write it had read. B17 derives this order from receive steps, with
  consumed inputs distinguished from retained effects at a boundary.
- *Closed set*: a set of writes that holds every write any of them had read.
  The ordinary applied set is closed. After exclusions, closure refers to
  retained inputs in the original boundary model. B17 keeps consumed causal
  metadata and filters individual changes by their data sources.
- *Incarnation*: one lifetime of a row. An insert made at generation `g`
  starts incarnation `g + 1`; an update or delete made at generation `g` acts
  on incarnation `g`.
- E.g. Ana creates note 43 at generation 0, so it lives in incarnation 1;
  she deletes it, and re-adds it at generation 2, starting incarnation 3.
- *Setter*: a write that sets a cell. Its value is the cell's value in that
  write.
- *Replacer* of a value: a write that sets the same cell of the same
  incarnation with a larger timestamp, or deletes that incarnation.
- *Merged state*: each row's generation, the write `_coven_rows` names for
  each generation, each cell's winning write and value, and the lost values
  ([§8](../coven.md#8-merging)).
- *Removed row*: a row present in the merged state that a removal rule takes
  out of the app's table.

### B3 Model and assumptions

- A write is an identifier with:
  - its timestamp, a number;
  - which writes it had read;
  - for each row it changes, one row change: insert, update or delete, the
    generation it was made at, and which columns it sets.
- A cell's value is identified with the write that set it, since a write
  sets one value per cell.
- The writes satisfy, by [§7.1](../coven.md#71-causality), [§7.2](../coven.md#72-timestamps) and [§8.3](../coven.md#83-deletes):
  - **assumption 1**: timestamps are unique;
  - **assumption 2**: a write's timestamp is larger than that of every write
    it had read;
  - **assumption 3**: a change's generation was reached on the authoring
    device: it is 0, or some write the author had read moved the row to it;
  - **assumption 4**: an insert is made at an even generation, an update or
    delete at an odd one. A row taken out is present in the merged state, so
    the app's insert of its key again is recorded as an update of it
    ([§8.4](../coven.md#84-rows-taken-out-and-rows-that-come-back)).
- What a device stores for the merged state:
  - each row's current generation;
  - per generation, the write `_coven_rows` names: of the writes that moved
    the row there, the one with the smallest timestamp;
  - per cell, the write whose value won;
  - per value, its `_coven_lost` row: the incarnation it was set in, and the
    write recorded as replacing it.
- In Lean: `Writes`, `Valid`, `St`, in `Model.lean`.

### B4 The merged state as a function of the writes

For a closed set `S` of writes, each part of the merged state is defined from
`S` alone, with no order of application:

- **Generation** of a row: the largest generation any write in `S` moved it
  to by an insert or delete; 0 if none.
- **Write per generation**: of the writes in `S` that moved the row to that
  generation, the one with the smallest timestamp ([§8.3](../coven.md#83-deletes)).
- **Cell**: of the writes in `S` that set the cell in the current
  incarnation, the one with the largest timestamp; nothing while the row is
  deleted ([§8.1](../coven.md#81-cells)).
- **Lost**: a value is lost when some write in `S` replaced it and no write
  in `S` that replaced it had read it ([§8.2](../coven.md#82-lost-values)).
- **Replaced by**, for a lost value of incarnation `k`:
  - if `k` was deleted: its earliest delete, which is the write `_coven_rows`
    names for generation `k + 1`;
  - otherwise: the cell's current winning write.
- E.g. the writes of [§8.1](../coven.md#81-cells) on note 42's title:

  ```
  write             value               stamp          had read
  Ana's write 3     "Grocery list"      12:00:00 #0
  Ana's write 4     "Groceries"         13:01:00 #0    Ana 3
  Ben's write 9     "Weekly groceries"  13:01:00 #1    Ana 3, Ana 4
  Carol's write 2   "Shopping"          14:00:00 #0    Ana 3
  ```

  - the title: Carol's write 2, the largest stamp;
  - "Grocery list": replaced by Ana 4, Ben 9 and Carol 2, which all had read
    it; not lost;
  - "Groceries": replaced by Ben 9 and Carol 2, and Ben 9 had read it; not
    lost;
  - "Weekly groceries": replaced by Carol 2 only, which hadn't read it; lost,
    replaced by Carol's write 2.
- In Lean: `IsSpec` in `Model.lean`.

### B5 Applying one write

A device applies an arriving write `w` to each row `r` it changes. Let `G` be
`r`'s generation on the device, and `g` the generation `w`'s change was made
at.

- **Generation**: an insert or delete with `g = G` moves the row to `G + 1`.
  Any other change leaves it.
- **Write per generation**: an insert or delete made at `g` competes for
  generation `g + 1`'s `_coven_rows` row: the smaller timestamp stays.
- **Cells**:
  - a delete with `g = G` empties the row's cells;
  - an insert with `g = G` starts a new incarnation with its values;
  - an update at `G`, or an insert at `G - 1` concurrent with the one that
    started the current incarnation, competes per cell with the cell's
    winning write: the larger timestamp stays ([§8.1](../coven.md#81-cells), [§8.3](../coven.md#83-deletes));
  - a change made at an older incarnation changes no cell.
- **`_coven_lost`**, for each value `a` of each cell of `r`:
  - `w`'s own value:
    - made at an incarnation already deleted: lost, replaced by the write
      `_coven_rows` names for that incarnation's delete ([§8.3](../coven.md#83-deletes));
    - made at the current incarnation with a smaller stamp than the cell's
      value: lost, replaced by the cell's winning write;
    - otherwise not lost;
  - a value already lost that `w` replaces:
    - if `w` had read it: no longer lost ([§8.2](../coven.md#82-lost-values));
    - otherwise still lost, and "replaced by" becomes the earlier delete or
      the later setter, by [B4](#b4-the-merged-state-as-a-function-of-the-writes);
  - the cell's current value, which `w` replaces without having read it:
    lost, replaced by `w`;
  - anything else: unchanged.
- The step reads only the device's state, the timestamps of writes it has
  applied, and the arriving write's record.
- In Lean: `step` in `Model.lean`.

### B6 Proof for the merged state

- **Step lemma**: let `S` be closed, the state be [B4](#b4-the-merged-state-as-a-function-of-the-writes)'s result for `S`, and
  `w` a write not in `S` whose had-read writes are all in `S`. Then applying
  `w` gives [B4](#b4-the-merged-state-as-a-function-of-the-writes)'s result for `S` plus `w`. Lean: `step_spec`.
- The step lemma rests on these facts:
  - no write in `S` had read `w`, since `S` is closed and `w` is not in it;
    so any replacer already applied hadn't read `w`;
  - `g ≤ G`, by assumption 3;
  - every generation from 1 to `G` was reached by a write in `S`, so with
    assumption 4 an incarnation was deleted exactly when it is older than
    `G`;
  - a value nobody replaced is the cell's current value;
  - the largest or smallest of a set, by timestamp, changes as the step
    does when `w` joins the set.
- **Induction**: applying a causal order write by write keeps [B4](#b4-the-merged-state-as-a-function-of-the-writes)'s result,
  from the empty database or from a snapshot. Lean: `foldl_isSpec`,
  `run_isSpec`.
- **Uniqueness**: two states that are both [B4](#b4-the-merged-state-as-a-function-of-the-writes)'s result for one set are equal.
  Lean: `isSpec_unique`.
- **Convergence**: two causal orders of the same writes give the same merged
  state. Lean: `merge_converges`.
- **Snapshots** ([§16.5](../coven.md#165-coming-back-after-a-long-absence)): loading a snapshot and applying the writes after it,
  with the covered writes counting as applied, gives the same merged state
  as applying every write from the start. Lean: `snapshot_converges`.
- **Timestamp order** is one causal order, by assumption 2, so every causal
  order gives the state applying the writes in timestamp order gives. Lean:
  `causalOrder_of_ts_sorted`.
- **A write made after seeing another wins over it** ([§7.2](../coven.md#72-timestamps), [§8.1](../coven.md#81-cells)):
  `write_after_read_wins` quantifies over every causal application order.
  When a write sets the same cell in the same incarnation, or deletes that
  incarnation, having read the earlier setter, the earlier value is neither
  current nor an unread loss. `cell_after_read_wins` and
  `delete_after_read_wins` also apply directly to any `IsSpec` state,
  including one reached from a snapshot. A third write may beat both;
  `cell_after_all_reads_wins` gives the exact winner when it read every
  competing setter in the current incarnation.
- **Deletion and re-insertion**: `deleted_row_has_no_cells` proves all cells
  absent at an even generation. `reinsert_after_delete_wins` proves that an
  insert after seeing the delete starts the next incarnation, retains the
  earlier delete's generation record, and excludes every old-incarnation
  setter regardless of timestamp. `older_incarnation_not_current` states
  that last fact for every later generation.
- **A deleted row stays deleted**
  ([§8.4](../coven.md#84-rows-taken-out-and-rows-that-come-back),
  [§9.2](../coven.md#92-keys-and-unique-values)): a dismissal and a key change
  record deletes. `deleted_returns_only_by_insert` proves that once a
  generation is deleted, the row is present again only through an insert made
  by a write that had read a delete of it at that generation or a later one; no
  update, and no reason a removal rule reads, brings it back.
  `inserted_stays_until_seen_delete` is the other half: a row an insert made
  stays present unless a write that had read an insert of it deletes it, so
  two devices changing one key at once both keep their new rows.
- **References of several columns merge as one value**
  ([§9.1](../coven.md#91-foreign-keys)): a write that changes any column of
  such a reference records every column. `grouped_columns_merge_as_one` proves
  that columns every write sets together hold the same winning write and the
  same lost values, so the tuple never mixes two writes.
- **The storage clock supplies the causal stamp inequality**:
  `stamp_supplies_past_ts` invokes the storage package's
  `CovenStorage.Clocks.stamp_after_every_read`. `packed_stamp_before` maps
  its timestamp order to the merge model's natural numbers using D2's
  64-bit device ids. A successful stamp after the greatest read timestamp
  therefore satisfies assumption 2, including when the wall clock is behind.
- E.g. Lean runs the step on the writes of [§8.1](../coven.md#81-cells) and [§8.3](../coven.md#83-deletes), in the
  arrival orders they describe:
  - Ben's phone and Carol's tablet both end with "Shopping" and one
    `_coven_lost` row, "Weekly groceries" replaced by Carol's write 2. Lean:
    `example_8_1`.
  - On Carol's tablet, "Groceries" is lost after Ana's write 4 arrives, and
    no longer lost after Ben's write 9. Lean: `example_8_2`.
  - Ben's edit of note 43 is lost, replaced by Ana's write 7, whether it
    arrives before Ana's delete or after her re-add, and generation 2's
    `_coven_rows` row names write 7. Lean: `example_8_3`.

### B7 The removal rules

- The removal rules' inputs come from the merged state and the applied sequence,
  never from which rows are removed:
  - which rows are present: an odd generation;
  - each row's references: the parent each points at, and whether it is
    *stale*: the parent's generation it carries has been deleted since
    ([§9.1](../coven.md#91-foreign-keys));
  - whether the row's merged values fail its table's schema
    ([§9.3](../coven.md#93-rows-that-fail-the-schema)): a CHECK, a generated
    column or an index expression that breaks, or gives no answer
    (`RowSchema.fails`);
  - the kept entry that deleted the row's circle, if any ([§15.9](../coven.md#159-deleting-a-circle));
  - each row's unique claims, ordered by the greatest `(slot, write number)`
    among the setters of its current constraint inputs, including a partial
    index's WHERE columns and the stored columns a generated column is
    computed from ([§9.2](../coven.md#92-keys-and-unique-values));
  - each key present in two audiences on the device ([§15.4](../coven.md#154-moving-rows)).
- **Set null** for a child whose parent's generation was deleted is part
  of the merged state, not the rules ([§9.1](../coven.md#91-foreign-keys)):
  - under set null, the cell holds null, which the schema and the unique
    constraints see like any value;
  - later writes to the cell compete with the stamp of the write whose
    reference won, as with any cell.
  - Lost values show what their setters wrote; these substitutions apply
    only to the app's rows, including a removed row when it comes back.
  - E.g. at 16:00 Ana deletes note 43 while Ben, offline, adds link 6
    pointing at it, under set null. Every device stores link 6 with
    `note_id` null, whichever write arrived first. Lean: `example_8_4`.
  - E.g. Ben adds link 6 at 16:00 pointing at note 43; Dan, having read
    Ben's write, points it at note 44 at 16:10; Ana, having read neither,
    deletes note 43 at 16:20.
  - A device that gets Ana's delete and Ben's insert first reads link 6 as
    null, with the cell naming Ben's write; Dan's write then wins over
    Ben's, so every device ends with link 6 on note 44. Lean:
    `example_8_4_later`.
  - Where the row would fail its schema with the reference null, the
    reference stays and counts as stale.
- The rules other than unique values and keys in two audiences take a
  present row out when:
  - **foreign keys**: one of its references is stale, or its parent is
    absent or taken out;
  - **schema**: its merged values fail;
  - **deleted circles**: it is in a circle the applied sequence has deleted.
- **Unique values**: a row loses when a row still present claims the same
  value of the same constraint with an earlier claim, or an equal claim and a
  smaller primary key. The removal model's numeric `stamp` input represents
  this claim order; [the sequence model](sequence.md) derives it from counted
  setters and proves release to the earliest surviving live claimant.
- **Keys in two audiences**: of two present rows with one key, the store's
  wins over a circle's, and of two circles' rows, the one whose current
  generation started in the earlier slot (the claim order unique values use,
  with the writes still in this device's queue last), never the one with the
  smaller timestamp; one write starting both is decided by the smaller circle id.
- [§8.4](../coven.md#84-rows-taken-out-and-rows-that-come-back)'s three steps:
  1. apply the other rules until none fires;
  2. judge unique values and keys in two audiences among the rows still
     present;
  3. apply the other rules again until none fires.
- A removed row's `_coven_lost` row names every rule that holds for it once
  the steps end, and the unique or other-audience rule from step 2.
- In Lean: `EntryInputs` and `entryView` carry the entry identity. They use
  `fires`, `rivalBefore`, `removal` and `view` in `Removal.lean` for the same
  three passes. `Inputs` retains Boolean circle inputs for the Boolean Rust
  differential; `EntryInputs.erase` supplies those Boolean tests from the
  entry, so there is only one removal algorithm. The entry-aware runner calls
  `entryView` and preserves the entry in its returned rules.

### B8 Proof for the removal rules

- **Monotone**: a rule is monotone when it keeps firing for a row as more
  rows are removed.
- Every rule other than unique values and keys in two audiences is
  monotone:
  - a stale reference stays stale, and a parent taken out stays out when
    more rows are removed;
  - CHECK and deleted-circle results don't depend on removals.
  - Lean: `fires_monotone`.
- For monotone rules over a finite set of rows:
  - **termination**: each step removes a row, so applying rules stops. Lean:
    `killStep_terminating`;
  - **local confluence**: two steps from one state, removing `x` and `y`,
    meet again: after removing `x`, the rule for `y` still fires, by
    monotonicity, and the reverse. Lean: `killStep_locallyConfluent`;
  - **one result**: by Newman's lemma, a terminating, locally confluent
    system ends in one state from each start, whatever order the steps take.
    Lean: `newman`, `kill_unique_normal`;
  - **least fixpoint**: that state is the smallest set of removed rows that
    contains the start and leaves no rule firing. Lean: `normal_least`.
- No pair of rules needs checking on its own: monotonicity covers every
  pair, and any rule added later that is monotone.
- **Why unique values are judged once**: the unique rule isn't monotone,
  since taking the winner out stops it firing for the loser. Applied as one
  more rule, it can end two ways:
  - Ana deletes folder 0; note 1 is in it, under cascade; note 2 is not; both
    are titled "Plan", note 1's claim first;
  - cascade first takes note 1 out, and note 2 then has no rival: note 2
    stays;
  - unique first takes note 2 out, then cascade takes note 1 out: neither
    stays.
  - Lean: `unique_with_others`.
- **[§8.4](../coven.md#84-rows-taken-out-and-rows-that-come-back)'s three steps have one result**: steps 1 and 3 have one result each
  by monotonicity, and step 2 is a function of step 1's result. In the
  example above, step 1 takes note 1 out, so note 2 keeps "Plan" on every
  device. Lean: `stratified_unique`, `judged_once`.
- **Any order**: coven's run of the rules is one of the orders the three
  steps allow, so every order gives the same removed rows. Lean:
  `removal_stratified`, `any_order_removal`.
- **A unique loser whose value is unchanged comes back** only when the
  winner is deleted, or taken out before unique values are judged.
  - E.g. notes are unique by title, and a sub-note points at its parent
    under cascade. Note 1 is "Ideas"; Ana adds note 2, "Plan", as a sub-note
    of note 1 in slot 1000; Ben's rename of note 1 to "Plan" claims slot 1100.
    - Step 2: note 2's earlier slot keeps "Plan"; note 1 is taken out.
    - Step 3: note 2 goes with its parent, by cascade.
    - Note 1 stays out: back, it would bring note 2 back, and lose to it
      again. Lean: `example_8_5_subnote`.
  - E.g. the same, but note 2 is a sub-note of note 3, which claims "Ideas"
    at slot 1200, and note 4 claims "Ideas" at slot 900.
    - Step 2: note 1 loses "Plan" to note 2, and note 3 loses "Ideas" to note
      4.
    - Step 3: note 2 goes with note 3.
    - Note 1 stays out: note 2 was present when unique values were judged.
      Lean: `example_8_5_step3`.
- **Every removed row names a rule**: a row removed by a run of monotone
  rules still meets a rule once the run ends, and a step 2 loser counts its
  rule from that step. Lean: `star_fires`, `removed_has_rule`.
- E.g. todos need `start <= end`, and todo 7 is in list 3. Ana deletes
  list 3 while Ben moves todo 7's start past its end. Todo 7's `_coven_lost`
  row names the foreign key and the CHECK, on every device, whichever rule a
  device ran first. Lean: `example_8`.
- **End to end**: the merged state converges ([B6](#b6-proof-for-the-merged-state)), and the rules, and
  therefore the app's tables and all active loss records, are functions of
  it and the applied sequence. `LossRecord` gives cells and removed rows one shape:
  row, generation, optional column, written values/setters and cause. Lean:
  `lossRecord`, `device_converges`,
  `rule_order_converges`.
- E.g. Lean runs the writes of [§9.1](../coven.md#91-foreign-keys), [§9.2](../coven.md#92-keys-and-unique-values), [§9.3](../coven.md#93-rows-that-fail-the-schema) and [§15.9](../coven.md#159-deleting-a-circle), with the
  rules reading the merged state it computes, in more than one arrival
  order:
  - [§9.1](../coven.md#91-foreign-keys): Carol's tablet applies Ana's delete of note 43, then Ben's
    attachment 9 on it: attachment 9 is taken out, and its `_coven_lost` row
    names the foreign key.
  - Ben's move of attachment 9 to note 44 then arrives: attachment 9 is
    back. Ben's phone, which gets Ana's delete last, never takes it out.
    Lean: `example_8_4`.
  - [§9.2](../coven.md#92-keys-and-unique-values): Ana renames the tag "urgent" to "important" while Ben tags note 44
    "urgent". Note 42 ends tagged "important", and Ben's `(44, "urgent")` is
    taken out, naming the foreign key. Lean: `example_8_5_key`.
  - [§9.3](../coven.md#93-rows-that-fail-the-schema): Ana sets start 10 while Ben sets end 8: the row is taken out,
    naming the CHECK. Ben's later end of 20 brings it back. Lean:
    `example_8_6`.
  - [§15.9](../coven.md#159-deleting-a-circle): Ben's entry deletes Gifts while Ana adds note 9.
    Notes 7, 8 and 9 stay at generation 1, hidden with that entry named in
    their losses. There is no circle deletion write. Lean: `example_14_7`.

### B9 Audiences

- A row is one table, key and audience, with its own generations ([§15.4](../coven.md#154-moving-rows)).
  Each row change sits in the part of its row's audience; a device applies
  the parts it can read and counts the rest as applied ([§15.6](../coven.md#156-writes-into-circles)).
- E.g. Ana moves note 1 into her circle; Ben, outside it, sees it deleted
  and re-adds note 1 in the store; then Carol, in the circle, edits the
  circle's note 1.
  - The store's note 1 is deleted by Ana's move and re-added by Ben: it ends
    at generation 3 with Ben's values, on Carol's device and on Dan's, who
    is outside the circle.
  - The circle's note 1 is a row of its own, at generation 1 with Carol's
    edit; only circle members have it.
  - Lean: `Moved.agree`.
- **Same audiences**: the writes as a device sees them still meet [B3](#b3-model-and-assumptions)'s
  assumptions, since a change's generation was reached by a change to the
  same row, in the same audience.
- So two devices that read the same audiences hold the same merged state.
  Lean: `valid_project`, `audience_converges`.
- **Different audiences**: a row's merged state depends only on the changes
  to that row, so devices agree on the merged state of every row both read.
  Lean: `fold_atRow`, `audiences_agree`.
- **Removals on devices with different rows**: two devices take out the same
  rows among any set of rows both have that holds, for each of its rows,
  every parent its references point at and every row whose claim rivals its
  own. Lean: `removal_local`, and `pass1_local` for step 1 alone.
- **Rows a change reaches**: take a set of rows that holds each row whose own
  inputs the change alters; the children of each row in it whose generation the
  change alters, or whether step 1 or the last step takes it out; and the rivals
  of each row in it whose claims among step 1's survivors the change alters.
  Every row outside the set is taken out after the change exactly when it was
  before, and names the same rules. A reference's staleness is one of a row's own
  inputs, so a parent's new generation alters its children's. Lean:
  `removal_unreached`.
- **Rows a local write adds**: rows a local write adds that are present, pass
  their CHECKs, lie outside deleted circles and have no rival in either
  direction, with no row outside them pointing at one of them, and every one
  of their references fresh, to one of them or to a row shown without them,
  all show; every other row keeps the removal it has without them. Lean:
  `fresh_rows_shown`.
- [§15.3](../coven.md#153-references-stay-readable) gives the parents: a row points only at rows every reader of it can
  read. The check allows a reference into the row's own audience or the
  store, and nothing else; its parent is then readable by every member who
  reads the row, under any membership, and the check refuses exactly the
  references some membership would leave unreadable. A write, a move
  included, is refused exactly when one of its references, with audiences
  as the write leaves them, isn't allowed. Lean: `allowed_readable`,
  `readable_allowed`, `moved_refused_iff`.
- Audiences are compared by value. That one circle has one spelling, and
  that each table's declared audience source holds at open, are Rust checks
  the models take as given ([§15.1](../coven.md#151-declaring-audiences)).
- [§15.2](../coven.md#152-unique-values-dont-cross-audiences) gives the unique rivals: a unique constraint on a root table
  includes the audience column, and one on a descendant table includes the
  foreign key it takes its audience from, so rivals share an audience;
  constraints that could span audiences are refused. Lean: `rivals_closed`.
- Every member's devices read the applied sequence, so they agree on which circles
  are deleted.
- **Keys in two audiences** are the one rule that reads rows another device
  may not have:
  - E.g. in the move above, Carol's device has note 1 in the store and in
    the circle. The store's shows; the circle's is taken out, naming the
    other-audience rule. Dan's device has only the store's, which shows.
    Lean: `Moved.store_wins`.
  - The store's row never loses, so devices agree on every store row.
  - A device in two circles can show a different circle row for one key
    than a device in only one of them, since each reads different rows.

### B10 The spec's examples, checked

- [§8.4](../coven.md#84-rows-taken-out-and-rows-that-come-back): todo 7 names both rules. Lean: `example_8`.
- [§8.1](../coven.md#81-cells): both orders end with "Shopping" and one lost value. Lean:
  `example_8_1`.
- [§8.2](../coven.md#82-lost-values): "Groceries" is lost on Carol's tablet until Ben's write 9 arrives.
  Lean: `example_8_2`.
- [§8.3](../coven.md#83-deletes): Ben's edit is replaced by Ana's write 7 in every order. Lean:
  `example_8_3`.
- [§9.1](../coven.md#91-foreign-keys): attachment 9 is taken out, then back when Ben's move arrives;
  link 6 holds null, then ends on note 44 once Dan's write arrives. Lean:
  `example_8_4`, `example_8_4_later`.
- [§9.2](../coven.md#92-keys-and-unique-values): a key change leaves Ben's `(44, "urgent")` taken out;
  a loser whose winner leaves in step 3 stays out. Lean:
  `example_8_5_key`, `example_8_5_subnote`,
  `example_8_5_step3`.
- [§9.3](../coven.md#93-rows-that-fail-the-schema): the row is taken out, then back when Ben sets end 20. Lean:
  `example_8_6`.
- [§15.4](../coven.md#154-moving-rows): the store's note 1 wins over the circle's. Lean: `Moved.agree`,
  `Moved.store_wins`.
- [§15.9](../coven.md#159-deleting-a-circle): existing and late circle rows keep their
  generations and setters and are hidden by the named entry. Lean: `example_14_7`.

### B11 What Lean checks, and what is outside the model

The merge proofs assume valid authored changes, authenticated inputs, supplied
schema and admission verdicts, and a sound snapshot. They prove convergence,
causal winners, rule-order independence and value accounting under those
assumptions. The [sequence model](sequence.md) supplies ordered prefixes,
claim settlement, cut-off, first-slot ownership and unique claims, snapshot
selection and retention. This package does not prove provider behavior,
cryptography, SQL extraction, or that SQLite's transactions are atomic. B21
models the checks SQLite makes as coven changes the app's tables: keys, unique
values, CHECKs, generated columns, index expressions and foreign keys.

Values are represented by their setters and cells. Frozen records retain old
column identities and original causes; they are not fed back into live removal
rules. References, claim ranks and schema consequences are inputs, and so is
what SQLite answers for each part of a table's schema on a row's values: the
model states which answers fail the row, not how SQLite computes them.
The foreign-key proofs below state the corresponding SQL extraction boundary.

`CovenMerge/Axioms.lean` audits the retained results. `//spec/proofs/merge:build`
builds all modules and rejects unfinished proofs and custom axioms, and the package's
other tests are the Rust differentials described in B16 and B18. Only `propext`, `Classical.choice`
and `Quot.sound` are allowed. A green model build establishes these Lean
statements; Rust agreement is a separate check.

### B12 Circle entries, migration deletes and frozen losses

For [§15.9](../coven.md#159-deleting-a-circle), `EntryInputs` holds the
responsible entry, and `entryView` records `deletedCircleEntry entry`.
`deleted_rule_names_entry` proves the row is hidden and its loss names that
entry. `circle_entries_preserve_merge` proves observation changes no merge
record. `row_returns` proves a present row returns when no reason remains.
`entry_device_converges` includes the named losses; `entry_device_rule_order`
allows every order within §8.4's three passes.

For [§18.7](../coven.md#187-lost-values-across-a-migration), `migrationRemoves` uses the
current three-pass removal result. Circle deletions in the applied sequence
are permanent; migration selection has no finality input.

`withHiddenDeletes` gives the migration write an ordinary delete at each
selected row's generation. `hidden_generation_delete`, `hidden_delete_even`
and `migration_keeps_generation_record` prove the next even generation,
empty live cells and retained delete identity. `migration_removes_live_loss`
proves the old active removed-row record disappears. `captureHidden` holds
one frozen whole-row record per deleted row, naming the breaking version and
migration write and keeping the original setters. `hidden_value_frozen`
proves this for every captured value, even when the migration had read it.

`late_edit_recorded` proves an eligible edit at the old generation changes
neither the generation nor the live cell, and records the arriving value
against the generation's delete. `migration_and_late_edit` checks the three
writes—insert, migration delete, concurrent edit—in both application orders.
The migration's known input is kept in its frozen whole-row loss; the unseen
edit is a separate cell loss. If several writes delete that incarnation,
§8.3 chooses the earliest delete. An uncovered old-schema edit excluded by
§18.6 instead gets the frozen schema loss proved by `excluded_values_recorded`.

`migration_converges` covers every valid causal order of the authored
migration and concurrent edits. The migration is authored from fixed inputs;
receivers do not recompute its delete generations from their arrival prefix.
`migration_capture_converges` proves equal author input sets also produce
equal frozen records.

Dropping a table or column calls `freezeDropped` on each affected pending
loss. `drop_freezes_affected`, `drop_preserves_pending` and
`drop_preserves_all_pending` prove the affected records become frozen and
that no record, setter, old name or original cause is removed. A whole-row
loss keeps the whole row. `dropped_schema_keeps_losses` checks both a pending
color value and a whole-row loss.

`droppedBy` is the affected predicate, by table and column identity: the
migration drops the loss's table, the column of a cell loss, or a column a
whole-row loss's values name. `dropSchema` is the merge state the drop
leaves: a dropped table's rows lose their merge history, a dropped column
its cells and cell losses. During this schema-drop substep, a hidden row keeps its live removed-row record. `hidden_row_after_drop`
proves that record is the old one without the dropped columns' values, and
`dropped_column_frozen_whole` that a record naming a dropped column is
frozen whole, that value included, while the live record no longer holds
it. The completed breaking migration then deletes hidden rows and replaces
their active records with the frozen records proved above.

### B13 Reset contents on every device

For [§19.4](../coven.md#194-resetting-an-audience), `ResetBoundary` distinguishes
writes consumed by the snapshot's slot prefix from writes that contributed to its merge
state. Ignored and excluded writes can have consumed slots without
contributing values, as [format D7](../format.md#d7-snapshots) requires.
`consumed_is_not_input` checks that distinction through a later reload.

`reloadReset` starts with the snapshot and applies only uncovered writes
whose `read_through` includes the reset slot. `reset_exact` gives that
complete state equality. `reset_covered_not_reapplied` and
`reset_ignored_no_effect` prove that covered writes and unread pre-reset
writes add nothing, including no merge losses. `post_reset_ignores_old_dependency`
proves that a post-reset write can read discarded history without inheriting
its effects. `reset_causal` proves that filtering those parts preserves the
causal order needed by merge.

`reset_every_device` replaces the target audience regardless of its previous
local state, including the author's. `reset_other_audience` preserves other
audiences. `reset_author_and_remote` checks a snapshot covering write 0,
ignored writes 1 and 2, and a post-reset write 3 that had read write 2. Both
author and remote end with write 3 and no losses for writes 1 or 2.

`reset_converges` allows different arrival orders and even different sets of
ignored writes, provided the eligible sets agree. `boundary_converges` and
`boundary_rule_order` use the shared `Snapshot.lean` proofs to extend this to
the app view, entry-named removed rows, cell losses, snapshot-frozen records
and schema-excluded records. Reset
eligibility is checked before schema exclusion: `boundary_reset_no_loss`
and `reset_ignored_never_schema_loss` prove that ignored parts do not gain
schema losses. Frozen records in the chosen snapshot remain included.

A boundary can have no reset entry. Then only the schema verdict filters
uncovered writes; `no_reset_cannot_ignore` proves none is reset-ignored.
`migration_without_reset` checks an eligible converted edit losing to the
snapshot's generation delete, an excluded edit becoming a frozen schema
loss, and a losing migration's computed value disappearing without a new
loss. Each uses the same selected snapshot and incoming write.

### B14 Where every value goes

For [§2.2](../coven.md#22-convergence), `value_accounted` quantifies over every
setter in the effective merge history. Each value is either still shown,
replaced by a write that read it, recorded as a lost cell, or captured in a
removed row with a rule that holds. `boundary_value_accounted` applies that
proof to the actual state produced by `boundaryDevice`.

`hidden_value_frozen` accounts for rows a migration deletes.
`drop_preserves_all_pending` accounts for losses whose schema disappears.
`excluded_values_recorded` keeps excluded changes, including an empty-valued
delete's identity. `boundary_accounted` proves the only other dispositions
are the snapshot, ordinary merge, or exactly the two stated exceptions:
reset-ignored writes and values computed by a losing migration. This is a
proof about the model's values and supplied schema verdicts, not a proof of
an arbitrary application's SQL migration.

`same_key_shows_once` proves two rows with ordered other-audience claims
cannot both be shown. Other removal rules can hide both.

### B15 Checked counterexamples and readings

`UniqueOnce.unique_with_others` shows why uniqueness cannot run in an
unrestricted loop with foreign-key removal: rule order can change the result.
The three passes in §8.4 avoid that ambiguity. Timestamps choose cells; supplied
claim ranks choose unique winners. These are different orders.

Snapshot coverage represents consumed inputs, which can include writes with
no data effects. Reset eligibility is checked before schema exclusion.
Original generation and setter evidence determines data dependence; a write's
recorded reads alone never make another change count.

### B16 Rust differentials

`MergeRunner.lean` compares the core merge, Boolean and entry-named removal,
frozen losses, and foreign-key permissions. `ReceiveRunner.lean` compares
`drop_dependents`, the rule by which a receiver drops the changes that used a
dropped change's data. The check script names each existing Rust
test exactly and fails if any named test is absent.

The merge crate's `lean_differential`, `entry_differential_histories` and
`entry_differential_agreement` compare merge fields and removal causes.
`dependency::tests::mg_differential_data_dependency` compares retained and
excluded changes, source chains and repeated sources. The database's
`composite_reference_differential_of_*` tests compare captured whole-tuple
setters and losses; `freeze_differential_histories` and `freeze_differential_agreement`
compare records preserved when a migration drops schema, after an earlier
breaking migration has frozen hidden rows. B18 describes the
foreign-key comparisons, and B21 the comparison of the statements that change
the app's tables. The sequence package owns first-slot creation,
cut-off and claim settlement.

Build the runners with `lake build` in `spec/proofs/merge`. Rust tests read
`COVEN_MERGE_LEAN` for `mergeRunner` and `COVEN_RECEIVE_LEAN` for
`receiveRunner`; Bazel's tests supply their paths.

### B17 Receive order, progress, and dropping by data

`DataDependency.dependsOnDropped` examines a change's original generation
source and replaced-cell setters at that row. `Authored` requires those
sources to exist, precede the change and match the generation, incarnation
and cell they support. `dependencyDecision` implements that predicate;
`depends_iff` proves its meaning. Missing or malformed evidence cannot become
an independent change. SQL capture must preserve it. A receiver checks that a
write had read each source that it names, and that the source is a change of the
same row. For a source that counts it also checks the table, and the column of a
setter. It doesn't check the source's generation, incarnation or operation, so
`Authored` is a premise about genuine writes. Afterwards a device stores no
sources. It keeps an entry for each accepted change that holds nothing of its row
any more (format.md D7.3), and a snapshot carries those entries.

`effective` leaves causal metadata intact and removes non-retained changes.
`dropped_stays_dropped`, `dependent_not_retained` and `independent_retained`
prove the decisions. `effective_valid` derives valid surviving generations:
a retained change's required generation source survived too. `Data.loss`
records dependent changes with their original values, generation and sources,
including empty-valued deletes. `dependent_recorded`,
`dependent_loss_preserves` and `Data.value_accounted` prove that accounting.

`Receive.lean` is an abstract downloaded/consumed-input model over a supplied
past relation, without per-device download constraints. `passed_causal` derives causal application;
`complete_past_eventually_passed`, `arriving_past_eventually_passed` and
`receive_eventually_applied` require eventual inputs, successful prerequisites
and fair retry scheduling. The concrete slot-prefix past and reader progress
are proved in [the sequence package](sequence.md), not by a per-device
frontier adapter.

`ReceiveMerge.Policy.admitted` supplies the sequence's base admission decision.
`unadmitted_no_effects` and `unadmitted_not_applied` keep refused inputs out of
the data merge. Schema and reset decisions remain separate inputs.
`receive_converges` and `receive_result_converges` compose causal receipt,
per-change classification, merge records and losses. Their premises include
valid authored evidence, equal admission facts and consumed inputs, and a
sound snapshot. `receive_value_accounted` includes original setters removed
before the merge. These are completed atomic results; SQLite transactions
are outside the Lean model.

`ForgetEdits.lean` proves that a device can forget the record of a change no
write still to be judged can name (coven.md §16.7). A change is `Current`
while it sets a present cell or supplies its row's generation.
`stopped_stays` and `stopped_stays_run` prove that a change that stopped
being current never becomes current again, using the invariant `GenBound`:
no generation above a row's has a write. `genuine_names_no_stopped` proves
that a write authored over the canonical state through its `read_through`
and its own queued writes (`NamesCurrent`) never names a change that stopped
by a slot it read (`StoppedBy`). The receipt check that reads never go back
is a checked premise of the receive model, not an assumption:
`receive_checked` proves that appending a write that passes it keeps the
landed order checked (`ReadsChecked`), and `later_reads_past` that a write a
device lands after one that read past a slot read past it too.

The judgement is modelled in the shape of `DataDependency.retained_iff`: a
change stands when it is admitted and every source it names counts
(`decision`). It is not wired into `DataDependency.retained` itself. A source
counts when its record is held, admitted, and not stopped at a slot the
write read (`counts`); a landed source with no record held is dropped.
`stopped_rule_spares_genuine` proves that, with stop slots kept faithfully
(`Faithful`), this gives a genuine write the decision of the rule without
stop slots (`countsBefore`). `forget_preserves_judgement` proves that, in a
checked landing order, a write whose device passed each forgotten record's
stop slot before it, or which read past that slot itself, gets the same
decision with the forgotten records removed (`forget`) as with them kept.
The premise covers each device whose write is still to be judged, the
forgetting device among them, so a device counts its own last landed write as
it counts the others'. This model has a record for each accepted change. A device
stores only the ones that stopped, as entries, and reads the others from the row;
[B22](#b22-judging-a-source-from-its-row) proves that the verdicts are the same over
merges of writes.

`Sources.lean` proves that a genuine write's sources have all landed before it
(coven.md §9.5). `current_run` proves a change current after writes applied
to a state came from that state or from one of the writes. `sources_present`
proves that a write authored over the canonical state through a
`read_through` no later than its own position, with queued writes that its
device numbered below it and so lands before it, names only changes of writes
before its position. A device judging the write has landed every write before
it, since it applies slots in order, so the verdict that waits for a source
whose write hasn't landed is never given to a genuine write: a write with
such a source is not genuine, and no later slot supplies it.

`ForgetEntries.lean` proves that a device can forget applied-write entries no
check reads (coven.md §16.7). An `Entry` holds a write's device, number,
slot, timestamp and `read_through`. `Retains log T kept` says the kept
entries include every one above `T`, each device's last landed write
(`Last`), and, for each entry at or below `T`, a kept one at or below `T`
stamped no earlier. With writes landing in number order with no omitted
predecessor (`NumberOrder`), `landed_by_number` proves a write landed exactly
when its device has a kept entry numbered at or above it. For a write that
read past `T`, `stamped_after_kept` proves it is stamped after every write it
read exactly when it is stamped after every kept one, and `forgotten_read`
and `read_kept_iff` that counting a forgotten write as read gives its past
exactly. With reads growing by number (`ReadsGrow`, which `ReadsChecked`
keeps), `reads_checked_kept` proves that checking a write's `read_through`
against its device's last kept write is checking it against all.

The same file models the pass each applied slot makes instead of taking
`Retains` as given. `Tracks log s` names the latest stamped entry at or below
slot `s`, `LatestIn log s t` the latest stamped one in the slots after `s`
through `t`, and `advance` the pass's choice between them;
`passed_tracks` proves the choice tracks the latest stamped entry at or below
`t`, `tracks_land` that writes landing above `s` leave it, and `tracks_reset`
that looking at every entry again starts from slot 0. `not_last_iff` proves
the pass's test for a last landed write, a kept later entry of its device,
is exact. `pass_retains` proves that forgetting only entries at or below `T`
that are neither a last landed write nor the tracked one yields `Retains`,
from what the last pass kept (`retains_later`) and the entries landed since
(`land_retains`).

### B18 Owner tables and row authenticity

Owner tables are a write permission. They do not promise that another member
cannot cause an owned row to disappear. A foreign key, CHECK, unique contest
or audience rule can remove it under the ordinary schema and merge rules.
There is no owner-specific delete trial, removal-set veto or schema predicate.

**Identity and direct permission.** `Policy` gives each table a `Permission`:
any member, each row's owner, or an admin. It derives each row's owner from
its original creating write's authenticated member.
The creator is supplied by the applied sequence's first counted creation,
ordered by slot and then write number; [the sequence ownership
proof](sequence/CovenSequence/Owners.lean) establishes that choice and its
preservation. `owner_fixed` retains the authenticated creator across copies
and reinsertions. The cell merge's generation setter does not select ownership.

`Admission.statement_authorized` proves the direct-target permission, including
a row whose direct and derived effects coalesce;
`every_applied_statement_authorized` proves it for every change that enters the
filtered history, for every valid authored history, except a change that the
device takes from its own migration's records (below).
Shared-trigger writes have direct origin, even when an FK action fires the
trigger. A derived label grants no permission by itself. `Evidence` separates the
proposed payload from the receiver's `Execution`, which supplies actual direct
targets, schema consequences and each row's complete derivation. The latter
is reconstructed, never taken from an unverified sender label.

**Admin tables.** `Policy.admin` says whether a write's author was an admin
in the sequence state just before the write's slot: `Authority.isAdmin` of
the ledger that [the sequence proof](sequence/CovenSequence/Authority.lean)
judges admin entries against (`applied_membership_authorized`). Like the
creator, it is an input to this model. `tableAllows` lets a write change an
admin table's row directly exactly when its author was an admin then, whoever
created the row (`non_admin_denied`, `admin_allowed`). `allowed` is `tableAllows`
or the exemption for the device's own migration (below).
`Admission.statement_allowed` proves that every kept statement or trigger
target passes `allowed`. For a change that a slot brought, `statement_admin` and
`every_applied_statement_admin` say that an admin wrote it. A refused change
names `notAdmin` as its cause instead of an owner (`refusal`). Foreign-key
actions follow the rule they follow on owned rows: the exact consequence of
an authorized direct change needs no permission of its own.
`FilterExamples.demoted_loss` refuses the changes that a member demoted
before their slots made to an admin table's row. The same changes survive as
under the owner rule (`demoted_same_base`, `demoted_keeps_unrelated`).
`promoted_applies` keeps them once the member was promoted before their
slots.

**A device's own migration.** `Policy.ownMigration` says whether the judging
device takes a write's change of a row from the records of a migration it ran
itself. `allowed` asks for no permission then (`own_migration_allowed`), so such
a change is kept when its payload is what the migration did
(`own_migration_kept`), and is lost when it used a dropped source
(`own_migration_source_dropped`). `takenFromOwnMigration` says when a device uses
the exemption: it wrote the write, and the rows of the changed row's audience are
the migration's there. Another device's write that calls itself a migration gets
none (`received_needs_permission`), and neither does the device's own in an
audience whose shared state replaced those rows (`replaced_needs_permission`).

**Exact foreign-key consequences.** `ForeignKey.evaluate` starts at a direct
change in this same write, checked against its target's owner. Each subsequent
step selects an effect from the receiver's schema interpretation. It produces
the expected payload without reading the proposed target payload.
`verifies` compares the entire result, including the row. With `Effect`, that
includes the incarnation, operation, columns and actual scalar values. A delete
has neither columns nor values: a receiver doesn't compare the old values that one
carries (format.md D5.6). A payload holds no generated cell: no row change or step
carries one, and a receiver refuses a write that names one before judging it (format.md D5.5).
So the comparison needs no exception for them, and
`Admission.derived_payload_unique` needs no assumption about the values SQLite
computes.
`evaluate_sound` and `evaluate_complete` identify successful certificates with
finite consequences of this schema; `evaluate_root` proves every certificate
has a direct root. `together` combines exact effects in authored order and
retains both sets of contributing roots. `combineEffects` checks row and
generation identity before coalescing complete scalar patches. A finite certificate cannot bootstrap an unrooted cycle.

`Admission.derived_payload_unique` proves that a fixed receiver execution
admits only one complete payload for a derived row. Neither a partial
consequence nor a different order of coalescing can replace it.
`Admission.derived_exact`, `derived_roots_authorized` and
`every_applied_derived_exact` compose that check with the real per-change
filter. `applied_payload_exact` additionally requires `Capture`: the checked
payload projects to the optional net row change actually passed to the core
merge. This prevents validating one operation and merging another. Direct
execution remains authenticated evidence even when its net projection is
absent; its additional generation/setter source roles remain in `Direct`.
`direct_source_dropped` proves that they still propagate a dropped source. Authentic scalar
interpretation uses that same original payload, not a second values map.

`resolvedSchema` computes DELETE CASCADE, SET NULL and referenced-key UPDATE
actions from resolved references. RESTRICT and NO ACTION supply no derived
change. `keyAfter` reads changed parent columns from its patch and retains
the original value for every unchanged component; the child receives the
whole compound tuple. The existing SET DEFAULT refusal is unchanged.

The general schema interpreter is an input, like the SQL-derived references,
schema results and claims in B7. It must reconstruct the authenticated authoring
execution, including statement order, trigger targets, multiple actions on
one row, and primary-key delete/insert normalization. Lean does not implement
a SQL parser or prove that SQLite capture produces that interpreter.
`resolvedSchema` is a checked concrete instance, not an implementation of
arbitrary SQL execution. Complete signed evidence, original schema versions,
resolved row identities and row/payload correspondence are admission
obligations. A supplied function unrelated to the schema would not establish
a SQL authorization claim. Missing evidence must wait or fail; it cannot
become a permissive result.

**Causes, losses and restoration.** `Admission.dependencies` combines the
existing generation and replaced-setter sources, additional source roles
retained by direct executions, and the root and intermediate rows recomputed from an FK certificate. The extra sources are in the same
write and name rows as well as writes. They preserve the cause of an actual
schema effect; they do not protect visibility or infer dependence from reads.
The change list must contain every original net change and direct execution
target, including targets with no net row change. Validation of those
additional execution sources belongs to the same authenticated SQL-extraction
boundary.

`seed_dropped`, `source_dropped` and `dropped_contributing_root_no_effect` prove that a
refused direct cause and its dependent FK changes have no merge effect.
The closure also carries prior per-change refusals and ordinary data losses.
`DataDependency.effective_valid` still establishes valid surviving generations.
`replay_restores_row` relates replay to the history with the dropped effects
absent, including generations, cells and cell losses. A remaining independent
delete or removal rule can still keep a row out.

`Ownership.excluded_recorded` retains every excluded change's identity,
generation and original values, including empty deletes. `guard` gives the cause.
It judges the sources that other writes supplied first: a change with a dropped
one names its dropped sources, whether or not its own check passes
(`guard_names_lost_source`). So a cascade over a reference that a refused write had
set names that write, not the row's owner. A refused change with no such source
names its target's owner or a failed FK derivation. A change that depends on a
dropped change of its own write names that change. `applied_derived_recorded` gives
every accepted derived change its payload, original write, target and all verified direct
causes. A local cascade is a recorded derived delete even when it knowingly
replaced the old values and no lost-cell record is required.

`constraint_effect_recorded` uses the existing ordinary loss recorder: every
hidden owned row has its values and a nonempty set of current causes. This
covers references, CHECKs, unique contests and audiences, without an additional
owner policy. `constraint_effect_reversed` uses `row_returns`: when the last
cause disappears, the row is shown and its active row loss disappears. Stale
SET NULL substitutions retain their original setter/reference as in B7; they
are not new authored edits or fabricated lost values.

**Agreement and termination.** `Admission.result_converges` includes the
merged state, final view, ordinary losses, rejected changes and derived causal
records in every causal order of the same authenticated inputs, for devices with
the same `ownMigration`. The device that ran a migration takes that migration's
changes, which the others get from the raise's snapshot, and it agrees with them
once it loads a shared state. Permission and
FK verification use those inputs, not an arrival prefix. Certificate order is
part of the canonical reconstructed evidence. `dropped_order_independent`
proves that changing the enumeration of the same change set cannot change
which causes propagate. `no_rejection_cycle` and the existing `close_normal`
prove termination without restoring a rejected change during the computation.
The core B6 and three-pass termination/convergence results remain unchanged.
No bound for SQL reconstruction or complete history replay is claimed.

**Checked cases.** `OwnerCascadeAuthorization.lean` retains the two-row,
three-write witness: Ben creates a track, Ana creates its review, and Ben
reads the review and deletes the track. `valid`, `provenance` and `causal`
check the authored history. `captured` connects its exact scalar payloads to
the original merge changes. `cascade_checked`, `cascade_applied` and
`cascade_recorded` accept both deletes and retain the track deletion as the
review deletion's cause. `cascade_reversed` drops that cause, restores both
original generations and Ana's setter, shows the review, and records the
excluded derived deletion as a dependency loss.

`restrict_no_derivation` denies the foreign child change under RESTRICT or
NO ACTION; SQLite's local constraint check refuses the parent deletion while
referenced. `trigger_is_direct` rejects the same target as a shared-trigger
write. `forged_payloads_refused` rejects an arbitrary edit, a different
generation and an extra scalar on a purported cascade. An unauthorized root
cannot authorize its child (`no_cause_no_permission`).

`OwnerForeignKeyExamples` checks both columns of a SET NULL action, refusal of
omitted or additional columns and wrong scalar values, referenced-key UPDATE
with an unchanged tuple component, stale incarnations and a transitive
cascade. `coalesced_actions_keep_both_causes` checks two SET NULL actions on
one child and the loss of the combined result when either cause drops.
`incomplete_coalescing_refused` rejects either partial patch while accepting
the reconstructed combined patch on another owner's row.
Its removal-input examples permit a shared CHECK to hide an owned
dependent and a SET NULL unique expression to hide an owned rival, record the
ordinary causes, and return the rows when the causes disappear. These examples
exercise supplied removal inputs; they do not execute SQL histories.
`OwnerFilterExamples` retains mixed-write rejection: the unauthorized row and
its dependent change lose while unrelated unowned changes apply, in both
causal arrival orders.

`OwnerTransientForeignKey` checks an UPDATE SET NULL case: the parent key
changes from 7 to 8 and back to 7 while the child remains NULL. `captured`
projects the direct parent execution to no net merge change while retaining
its authenticated payload and sources. `absent_net_cause_authorizes` and
`applied` accept the exact child effect, reject an arbitrary replacement value
and retain the direct cause. `changed_trace_refused` checks that the entire
captured execution is compared. `dropped_root_reverses` restores the child's
original setter when that cause drops. The same SQL statement sequence was
also executed against SQLite in memory; the Lean example uses the resulting
execution inputs, not a proved SQL interpreter.

**Telling actions from direct targets without labels.** A write lists its
SQL operations as steps and never says what made one (D5).
`ForeignKeyClassification.lean` models one write's steps in execution order
together with the references each row holds just before each step: the
authoring view, replayed through the write's earlier steps. `action_iff`
states the receiver's rule: a step is a foreign-key action exactly when it
equals the schema's consequence of an earlier step through a reference its
row holds at that moment. `cause` names the nearest such step. The rule reads
only the steps, the replayed references and the schema.

`Faithful` states what SQLite does at the extraction boundary: each action it
runs is the consequence of its cause through the reference the child holds
when the action reaches it. Under it, `action_classified` proves every real
action is classified as one, so an honest author's cascade is never refused
as a direct edit, and `direct_was_direct` proves that a step classified as
direct was made by a statement or a trigger. `certificate` builds, for every
step, a finite derivation in B18's model that `evaluate` maps exactly to that
step, rooted only in steps classified as direct; `edge_exact` ties each edge
to a real schema consequence. `every_step_rooted` composes this with the
direct permission: when every step classified as direct is on a row its
writer may change, every step of the write, also one on another member's row,
is an exact chain of consequences from such steps.
`forbidden_row_needs_action` is the converse view: a step on a row the writer
may not change is admitted only as an action.

Four checked histories bound the rule; each was also run on SQLite.
`TriggerFirst`: Ben deletes his track; the cascade deletes Ana's first review,
and a shared AFTER DELETE trigger fired by that deletion deletes her second
review before the cascade reaches it. `trigger_classified_as_action` shows
the trigger's step is classified as the track deletion's action. Its payload
is exactly the action's, so no rule reading only steps can tell them apart; a
receiver accepts nothing the schema would not have done. So "foreign-key
action" means "the schema's exact consequence" on every device, the
author's included, and a shared trigger's step stays direct whenever it
differs from every consequence. `FollowBack`: Ben changes his track's
referenced code and back, and Ana's review follows both times. `start_view_refuses_cascade` shows that
references read from the view before the write began classify the second
cascade as a direct edit, refusing an honest write; `replayed_classifies`
accepts both with references replayed through the earlier steps. `Retarget`:
after the follow-back Ben inserts another track holding the first code and
then sets Ana's review to that code himself. `values_accept_retarget` shows
that comparing values alone classifies his edit as the first cascade, one the
review had already taken, though it points her review at another track.
`parents_refuse_retarget` compares each step's named parents too (D5
`ColumnValue.parents`) and keeps the edit direct. `follows_cause` proves the
general fact: with named parents compared, a classified action names in
every reference it writes exactly the row and incarnation whose step caused
it, so an action cannot point a row at another parent. Like `consequence`,
these histories update a referenced key in place. Coven references only
primary keys and turns a key change into a delete and an insert (§9.2), so the
action names the inserted row, and a reference to the old key names an
incarnation that ended; that refuses `Retarget`'s edit even before parents are
compared. `FollowBack` holds either way: the second cascade's cause is a step
on the inserted row, which the view at the write's start never names.
`Affinity`: Ben's code has the INTEGER key 7, which Ana's tag holds in a TEXT
column as '7'; changing the code to 8 makes SQLite store the text '8' in the
tag. `unstored_refuses_cascade` shows that comparing the parent's new key as
the parent holds it calls that cascade a direct edit; `stored_classifies`
compares values as the child's columns store them (`storedRule`), as coven
does.

**What an author checks, and which net changes must end where their steps
do.** `ForeignKeyAuthoring.lean` states the author's check before a write
leaves (`LocalAccept`): the receivers' label-free rule, run on its own steps.
`local_accept_iff` proves the author accepts exactly the writes receivers
accept: those whose every step the rule calls direct is on a row its writer
may change. So no device keeps an effect the others refuse
(`rebuild_refusal_refuses`), and `accepted_rooted` composes the check with
`every_step_rooted`: every step of an accepted write has a certificate rooted
in direct steps its writer may change. `TriggerFirst.author_accepts`: the
trigger's step that equals the cascade's exact effect is accepted by its
author as by every receiver.

A row's net change is the payload that merges; its steps are the execution
classification reads. `checkSteps` is the receiver's check as coven runs it:
a direct row's net change must equal where its steps end only when its steps
cause actions, since only then do they justify effects on other rows.
`checkSteps_relaxed` reduces it to `Admission.check` over evidence in which
every other direct row proposes where its steps end, so every theorem above
holds for it, and the `receive` mode decides it. `applied_root_ends_where_steps_end`
proves what the condition buys: every root of an applied derived change has
its merged net change exactly where its steps end. `InconsistentCause` is the
counterexample without it: Ben's track whose steps delete it while its net
change only renames it would still set Ana's note's reference NULL
(`accepted_without_condition`), though the merge keeps the track; with it,
the track's change is refused and the note's change drops with it
(`refused_with_condition`).

**Actions through shared columns.** A cascade into a compound key also
writes the columns another reference of the child shares with it, and its
recorded step names that reference's parent too (D5).
`ForeignKeyOverlap.lean` checks when the write determines that parent.
`Overlap`: Ben changes his album's id; the cascade rewrites Ana's track's
artist column with the same value, so its artist reference keeps its parent
(`kept_classified`), and without that parent SQLite's action would be refused
(`unknown_refuses`). `Retargeted`: Ben inserts an artist and moves his album
to it; the cascade points the track's artist reference at that artist, whose
incarnation the insert made (`retargeted_classified`). `Untouched` and
`Stale` are why the receiver refuses the rest. When the cascade points the
reference at an artist the write never touched, or carries a reference whose
parent may have ended before the write, the step SQLite records depends on
that row's incarnation in the authoring view. Two authoring views with the
same write make different steps (`views_differ`), and `one_view_misjudged`
proves a receiver reading only the write accepts at most one of them: it
refuses SQLite's action in one view or accepts in the other a step that
points Ana's row at an ended incarnation. The author runs the receivers'
check before its write leaves, so it refuses such a write too
(`rebuild_refusal_refuses`).

**Where the steps leave a parent.** `ForeignKeyPlace.lean` models how the
receiver finds that parent. The author's view holds one parent key in at most
one audience at a time, and each SQL operation on it is a step on its row in
the audience it is in then; a move is a delete step there and an insert step
in the new audience, at one position (`emit`), whether an update of the row's
own audience made it or a move of an ancestor that carries the row along
(`Op.move`). The write can also change a row of the key at no step. A removed
row (§8.4) a move carries is one: SQLite's tables never held it, so it is
never the view's row (`Op.aside`). A forged write, or a migration
difference, can claim the same of a change that moves the key in the view
(`Op.unstepped`). Either leaves that row's record changed beyond its steps,
and the receiver sees only which rows (`marks`). `place` is
`StepIndex::place`: the latest earlier step on any row with the key, a move's
insert half after its delete half. `place_settles` proves the authoring view
holds the key where that step left it, at its incarnation, or nowhere after
a delete, and where it was before the write when no step touched it, unless a
change at no step moved it since, which marks the row it left and the row it
entered; with no marks, `place_sound`. `resolve` is the receiver's rule: a
step's view stands unless its row is marked, a delete's or a view the
reference can't name stands unless a row it can name is marked, and with no
step the setter's parent stands unless its row is marked. `resolve_sound`
proves whatever it accepts is the parent the author's capture names
(`capture`: present in the child's audience or the store) in every run with
the same steps and marks, forged ones included, given that the setter's
parent is the capture of the view before the write (§9.1). `recorded_sound`
lifts that to the parent an action records (`named`), where a reference the
action leaves as it was names its setter's parent. Ben moves his track into
Gifts and deletes Ana's pair in one write: her review's track reference names
Gifts' track, the row the move began, as SQLite's view holds it, and so does
the track Ben's album carries into Gifts. When the album he moves also
carries a removed copy of the track, that copy's row is marked, the shown
one is not, and the review keeps its parent (`aside_placed`).
`untouched_views_differ` and `unstepped_views_differ` are why the receiver
refuses the rest: two authoring views with the same steps and marks capture
different parents. Which key a reference's values name, and which rows the
write changed at no step of their own, are inputs to the model.

**Where the write leaves a parent.** A row's net change names its parents as
the whole write leaves them, which an action's step need not.
`readded_net_differs`: Ben deletes a combo and adds it again before the
cascade into Ana's review, so the step names the incarnation the re-add began,
while the combo's net change continues its old one and the review's net
change names that. `deferred_net_differs`: with a deferred key Ben adds the
combo only after the cascade, so the step names no combo and the net change
the one he added. `net_sound` proves the receiver's rule for the net change
(`namedNet`): where the steps leave the key at the end of the write, mapped
into the incarnation the write's own record of that row leaves it at (`ends`),
or the setter's parent when no step touched the key, resolved as `resolve`
does, is the parent the author's capture of the net change names in every
authoring view consistent with the steps and marks. So the check that a
derived row's net change is its actions' combined effect compares values with
the steps and parents with that rule.

**Moving owned rows.** `OwnerMoves.lean` treats every row a move carries as
a copy: a direct change of the mover's write, recorded as its move's two
halves, keeping its original creation. `refused_iff` proves a move is permitted exactly when its
writer may change every present row the declared audience parent carries,
the root included; `carried_foreign_refuses` refuses Ben's move of his own
album while it carries Ana's track (`Album.foreign_track_refuses`).
`copy_denied` refuses a copy wherever its original row's permission refuses
the writer, a non-admin's copy of an admin table's row included.
`copy_refused` proves such a copy fails `Admission.check` whatever origin a
sender proposes. Its loss names the original owner, or the copy's dropped sources
when another write supplied one of them; `admitted_permitted`
proves admitted copies mean a permitted move. These three are about a move that
an app's write makes. A copy that a device takes from its own migration's
records needs no permission there (above).

**Authorship a snapshot carries.** `OwnerSnapshotAuthors.lean` models the
evidence behind a snapshot's claims that a write created a row or set a present
cell (§9.6, format D7.5). A claim in a table with owners must be read from
leaves opened from trees whose roots signed history fixes: a write's, from its
signed header, or a schema raise's, from its announcement. A write proves its
own claims, unless it is a migration write. A raise proves the claims of the
tables it gave owners, and, in a table that had owners before it, those of a
migration write of its signer's device. Nothing exempts the claims of the
snapshot's signer, so the model has no notion of who signed a snapshot. How
leaves show a claim is a parameter: one leaf that names it, or the leaves of a
late write's change that the app's converters make it from. One tree's leaves
may be opened in several multiproofs. Which write is a migration write, and
which device signed a raise, are facts of history: a loader reads the first from
the write's signed header.

A device's openings come from the snapshot it loaded, the writes it received,
its own included, and the raises it made; it may forget those whose source
speaks for no claim it still makes (§16.7). A migration it runs makes claims
that nothing proves yet: they wait until its raise attests them.
`device_proves` shows that such a device can prove every claim it makes in a
table with owners that waits for no raise, and `loaded_device_writes_next` that
once none waits, the snapshot it writes, pruned to one support of each claim, is
accepted. `attestation_proves` covers the claims a raise speaks for, whatever
wrote the rows before. `owner_true` shows that a claim a loader accepts is read
from leaves of one tree that a source that speaks for it signed.
`migration_claim_attested` shows that an accepted claim of a migration write is
a raise signer's statement, and
`attested_before_owners_is_signers_migration` that in a table that had owners a
raise speaks only for a migration write of its signer's device.
`bounded_run_is_whole` shows that a run of one change's leaves with no leaf of
the change beside it is the whole change, which a loader requires before it
converts one. A loader reads positions in the tree size its records claim, which
the root does not fix, so it requires the records of one tree to claim one size;
`claimed_run_is_whole` shows that such a run of claimed positions stands for the
whole change in the signed tree.

These results assume unforgeable roots, one root for each source, and that each
present cell shows what a raise attested or what a loader reads from what its
write signed. They don't model the bytes of an attestation, what a converter
computes, or how a loader learns which raise gave a table its owners.

**Retained guarantees and scope.** `Ownership.value_accounted` extends B14
to every original setter: it has an ordinary accounting outcome or its original
value in a rejected-change loss. `originalCell`, `setter_has_cell_leaf` and
`authenticated_value_accounted` retain authentication of that exact original
cell and its disposition. `accepted_owner_matches_filter` connects a verified
creation opening to the permission's owner. The unchanged
[storage proofs](storage.md#signed-roots-and-row-authorship) retain authenticity,
opening completeness, hash minimality and exclusion of unrequested old scalar
openings. They do not establish SQL semantics or snapshot freshness.

Audience-move destination readability remains separately proved by
`move_safe`, using the complete merged descendant graph and replayed
membership. It confers no permission to forge a child's values. Owner identity
travels with copies. Transporting snapshots, discovering unreadable evidence,
SQL capture, local commit rollback, schema conversion, and atomic installation
remain implementation obligations. So do the replayed references:
`Trace.refs` is an input. The parent a step names for a reference over an
action's columns is the one `Place.recorded_sound` proves every authoring
view consistent with the write's steps and marks captures, and the receiver
refuses where two such views differ (`untouched_views_differ`,
`unstepped_views_differ`); a net change's is the one `Place.net_sound`
proves. Which key a reference's values name, and which rows
the write changed at no step of their own, stay inputs to that model, and the
receiver must check that a step's named parent holds the written key at that
moment, as B18 already requires resolved row identities.

**Rust differentials.** The `effects` mode evaluates `resolvedSchema` derivations with `evaluate` and
`verifies`. `captured_actions_are_the_models_consequences` runs SQL deletes,
referenced-key updates and compound and transitive actions on SQLite,
rebuilds each captured foreign-key action's `Reference` from the schema and
its cause's own captured step, and requires the model's exact consequence.
That checks the author's capture against B18's effects.
The `receive` mode decides `checkSteps` and `Admission.guard` for a
received write from the receiver's reconstructed execution: the references
behind each action the receiver found, each row's direct effect, each derived
row's paths combined with `together`, its proposed net change, and the
generation, setter and execution sources of every change with those that do
not survive. `store` gives a cascaded key as the child's column stores it.
`receipts_against_the_model::receipt_matches_the_model` receives direct,
derived, transitive, coalesced, trigger and unauthorized-root writes, a forged
action payload, actions across affinities, through references recorded by
value alone and through columns another reference shares, an action whose
cause's net change differs from its steps, an own row's net change that
differs from its steps but causes nothing, a set-NULL and a replaced parent's
cascade on rows with generated columns, and such a set-NULL whose net change
differs from its action,
and requires each recorded verdict to be the model's cause, with the roots of
each derived change (`applied_derived_recorded`) and the failed sources of each
dependent one (`dependencies`, `dropped_contributing_root_no_effect`).
A delete has no cells, in a direct effect, a derived one or the model's answer. A
converter can change a cell's value while its setter stays, so comparing a delete's
old values with the row would refuse genuine deletes, and the delete does the same
to the row whatever they are.
`receipts_against_the_model::cascade_delete_old_matches_the_model` compares the real
receiver's verdicts with the model's where a concurrent parent deletion has made a
reference of the deleted row display NULL, for the genuine delete and for one with a
forged old value.
The `classify` mode compares the receiver's classification itself, which
supplies those references. It takes every step of a received write as D5
records it, with the references the receiver replays for each step's row,
and returns `Classification.cause` under `heldRule`
([`ForeignKeyRecords.lean`](merge/CovenMerge/ForeignKeyRecords.lean)): a
`Held` reference carries what an action through it records besides its own
columns, the other cells sharing a reference with them and the parents the
other references name, and `heldConsequence` builds the whole recorded step,
named parents included. `held_follows_cause` is `follows_cause` for it.
`receipts_against_the_model::classification_matches_the_model` requires the
receiver's cause of every step of the same writes to be the model's. The
replayed references stay inputs, as `Trace.refs` is.

**A reference that a write replaces was one when its setter wrote it.** A receiver
reads such a reference from the setter's entry for the foreign key, and from the
row's cell when the setter has no entry that counts
([B22](#b22-judging-a-source-from-its-row)). A change gets those entries for the
columns that were references under its own schema version.
`RowReferences.named_reference_read` proves that they cover each reference that a
genuine write names, given the rule that
[`ReferenceSetters.lean`](merge/CovenMerge/ReferenceSetters.lean) states over the
merge model's state and schema versions: `Kept S version v st` says every cell of
`st` in a column version `v` reads as a reference was set by a write that wrote it
as one. `write_keeps` keeps it through `step` for a
write that fits: each column it sets that `v` reads as a reference was one
under its own version, as at its own version, after additions alone
(`addition_fits`), or through a converter that keeps references (api.md E13).
`addition_keeps` keeps it through an addition, which makes no column of an
existing table a reference. `migration_keeps` keeps it through a breaking
migration's write at the new version: the write updates every present row,
setting each column whose reference status changes, deletes each hidden row,
and is newer than every setter it read, so `step` leaves no older setter on
such a cell. `drop_keeps` covers dropping tables and columns. The schema
versions, columns as identities across renames, and the converter's check
are inputs. The `loaded_history_judges_alike_` tests of coven-database's
`owned_rows_received.rs`, one for each receipt case, check the Rust side:
judging a receipt case above against history loaded from a snapshot gives every
verdict and lost value that judging against applied history does.
The `place` mode runs the model's operations on one parent key from each kind
of view, inserts, updates, deletes, moves, changes at no step in the view and
beside it, and operations on other rows, and returns the steps they record,
the rows they mark, the model's `place`, and the parents `named` and
`namedNet` resolve for a reference of a row in one circle, given the
setter's parent and the incarnation each audience's row ends at.
`judge::place::tests::model::places_match_the_model` builds the receiver's
step index from those steps and marks for 4,000 such writes and requires
`StepIndex::place` to find the model's place in each, a move's half among
them, and `StepIndex::resolve` and `StepIndex::net_parent` the model's
parents.
The `admission` mode decides `Admission.check` for one local write, given
each changed row's table and owner. `local_admission_matches_the_model` runs
Ben's statements against Ana's rows on SQLite: an authorized cascade, a key
changed 7 to 8 and back, direct edits and deletes, a direct edit coalesced
with an authorized cascade, a shared trigger fired by a statement and one
fired by a cascade, and new rows. The real write commits exactly when the
model passes every row it changed (`statement_authorized`,
`derived_roots_authorized`); otherwise it fails with `DbError::NotOwner` and
leaves no row or upload. The storage
model's comparison is in [storage.md](storage.md#signed-roots-and-row-authorship).

```sh
COVEN_MERGE_LEAN="$PWD/spec/proofs/merge/.lake/build/bin/mergeRunner" \
  cargo test -p coven-database --all-features \
  --test execution_capture --test owned_rows_written_locally \
  --test receipts_against_the_model -- --ignored --exact \
  captured_actions_are_the_models_consequences \
  local_admission_matches_the_model \
  receipt_matches_the_model \
  classification_matches_the_model \
  cascade_delete_old_matches_the_model
COVEN_MERGE_LEAN="$PWD/spec/proofs/merge/.lake/build/bin/mergeRunner" \
  cargo test -p coven-database-domains --all-features -- --ignored --exact \
  judging::judge::place::tests::model::places_match_the_model
```

### B19 Local keys into values coven updates

Coven applies a change to a synced non-key column with an `UPDATE`, and
SQLite then runs every local foreign key's `ON UPDATE` action. Local rows
exist on one device only, so no write accounts for them.
`LocalUpdateAction.lean` checks the rule of [§9.1](../coven.md#91-foreign-keys).

**NO ACTION stops the apply for good.** `Stuck` is synced `parents.code = 'a'`
with a local pin on `'a'` under the default `ON UPDATE NO ACTION`; Ben's write
renames the code to `'b'`. `stuck_forever` proves that the commit check fails,
the apply rolls back to the same state, and every retry fails again.
`restrict_fails` shows RESTRICT failing at once. The Rust test
`a_local_key_that_does_not_follow_stops_every_apply` reproduces both attempts.

**CASCADE and SET NULL keep every key valid.** `rename_holds` and
`follow_holds` prove that a child renamed with its parent, to the new value or
to NULL, still references existing values. `chain_holds` extends this by
induction along a chain of local keys, each into the column the previous
key's action rewrites, which is the set of columns the schema check follows.
`accepted_apply` reruns the pin under both accepted actions.

**Outside the model.** A column is a list of values. Keys act independently,
as SQLite applies each key's action to its own columns; the model follows one
chain at a time and does not cover a local column two keys rewrite at once.
Primary-key changes are deletes and inserts (§9.2) and fall under the delete
rule, which this file does not model.

### B20 Installing a snapshot

A reload installs a snapshot's merge records as the snapshot holds them, and
then runs the removal rules only over a region of rows
([§16.5](../coven.md#165-coming-back-after-a-long-absence)). Every present row
outside the region is shown as its merged values, with no rule recorded.
Running the rules over every row would hold facts for each row of a large
store in memory; a consistent store gives the rules no row to start from.
`Install.lean` checks that the region gives the device replay gives.

**An example.** Release 0 is gone. Track 1 references it, and file 2
references track 1. Rows 3 and 4 claim one value, row 3's claim first.
Track 1 has a reason of its own: its parent is absent. File 2 has none, but
goes with its track. Row 4 loses to row 3. `Releases.removed` checks that
`view` removes track 1, file 2 and row 4 and shows row 3, and
`Releases.installed` that the install with the region `{1, 2, 3, 4}` gives the
same view.

**What the region holds.** `Region` states three things:

- every present row with a reason of its own: values that fail its table's
  schema (`RowSchema.fails`), a deleted circle, or a reference that is stale or names an absent
  parent;
- both rows of every rival claim, unique or other-audience;
- every row that references a row of the region.

`within` runs the rules over the region's rows alone. Every row outside it
keeps what its generation says: present, and never taken out.

**The rules over the region remove what the rules over every row remove.**
`install_removal` proves it from §8.4's three steps. No rule fires for a
present row outside the region: it has no reason of its own, and its parents
are outside the region too, so they are present and stay in. Step 1 over the
region therefore ends where step 1 over every row ends, and so does step 3.
Step 2 reads only rival claims, and both rows of each are in the region. So
the region's run is one of the orders `Stratified` allows over every row, and
`any_order_removal` makes it `removal`.

A region row's parents need not be in the region. A parent outside it is
present and never taken out, which is the answer the rules over every row
give for it.

**The install shows what replay shows.** `installView` takes the region's
view inside the region and shows every present row outside it.
`install_view` proves it is `view`; `outside_shown` states that a present row
outside the region is shown. `install_replays` composes this with B6: a sound
snapshot of a closed set of writes, the writes after it applied in a causal
order, and the rules run over a region give the same merged state, view and
loss records as `device` for any causal order of the same writes.
`install_entry_replays` does the same with deleted-circle rules naming their
entries (B12).

**Edge cases.** A region without file 2, which has no reason of its own,
shows the file though its track is taken out (`without_children`). A region
without row 3 shows row 4, which loses to it (`without_rival`). So children
and both rivals are needed, and a row's reasons alone are not enough.

**A row with no answer.** A region judges each row by its own values, so a part
that fails with an SQL error on one row's values says nothing about another, and
the row goes in the region like a row whose CHECK is false (`Unanswered`).

**Outside the model.** Which rows the region holds is an input, as
references, schema results and claims are in B7. `snapshot_conflicts::rows`
selects the rows with a reason, and `coven_merge::recompute` reaches
their children, parents and rivals; that the result meets `Region` is the
implementation's obligation, which tests check rather than prove.
Each of the 16 tests `snapshot_conflicts::tests::random_history_N_installs_what_replay_gives`
installs a random concurrent history of a library, from its own seed, on a new
device, once as the snapshot holds it and once with every removal its author
made undone,
so the device's own seeds and closure must find every row the rules take out:
deletes whose children the other device kept writing, CHECKs that fail only
once both devices' cells merge, positions and paths two rows claim. Each
install must show what its author shows, and running the rules over every row
must change nothing it left. Without the reference, CHECK or unique seeds it
fails. The copy of the merge records and the snapshot's soundness are as in
B11.

### B21 Changing the app's tables

The removal rules say which rows a device shows. Coven then changes the app's
tables from the rows they show to those, one row in each statement, and SQLite
checks a key, a unique value and a CHECK, and evaluates each generated column
and index expression, as each statement runs
([§8.4](../coven.md#84-rows-taken-out-and-rows-that-come-back)).
`ShownTable.lean` and `AppTable.lean` check that these statements exist for
every valid update.

**An example.** Track 1 shows position 1 and track 2 position 2. Ana makes them
trade, in one write. Ben's device receives the final values: position 2 for
track 1 and position 1 for track 2. SQLite refuses either update first, since
the other track still shows the value (`Trade.direct_refused`). Track 1 *stands
aside*: it takes a position that no track shows, track 2 takes position 1, and
track 1 takes position 2 (`Trade.aside_applies`). `TakesParentsName` is a
cycle with one update and one delete: row 1 leaves its parent, the parent is
deleted, and row 1 takes the value the parent had.

**Rows that two writes make fail.** With `g AS (coalesce(a, b)) NOT NULL`, Ana
clears `a` while Ben clears `b`: SQLite stores each write's row and not the
merged one (`Coalesced.merged_fails`). A CHECK that reads `data` as JSON where
`kind` is `'json'` has no answer for the row in which Ana set `kind` and Ben set
`data` to plain text (`Json.merged_fails`). `RowSchema` models a table's schema
as parts that coven evaluates each by itself: each holds, breaks or gives no
answer for a row's values. A row fails where a part doesn't hold
(`RowSchema.fails`), and the rules take it out as they take out a row whose
CHECK is false. SQLite refuses a row that fails (`failing_refused`), so without
the rule its statement can't run.

**The claim.** `valid_updates_apply` states it for a device whose tables hold
valid rows and which receives any number of slots, whichever parts of
the schema break or give no answer on the merged rows. For each slot there is a
finite list of statements on single rows. SQLite refuses none of them, every
foreign key holds at the commit, and the tables then show the rows the removal
rules leave. The device's first tables can be a new store's empty ones or hold
its own unsent writes: the claim relates no two devices' tables.

**The rows a device shows are valid.** `shown_valid` proves it from §8.4's
three steps, for tables with one row for a key whichever audience the row is
in. Two shown rows claim no unique value both, since the later claim loses in
step 2. Two rows with one key in two audiences claim that key, so one of them
is out ([§15.4](../coven.md#154-moving-rows)). A shown row fails no part of its
schema, and each of its references names a shown row, since step 3 ends with no rule left to
fire. `Merged` states what the proof takes from the merge and the schema:

- the rules see every present row, every reference and every complete unique
  value of its merged values;
- a row the rules don't find failing doesn't fail its schema;
- a unique constraint includes the column that fixes the audience
  ([§15.2](../coven.md#152-unique-values-dont-cross-audiences)), so a value two
  audiences' rows hold is one claim;
- claims of one rank belong to rows whose keys are ordered.

**The statements.** `exec` models what SQLite does with one statement. SQLite
refuses a row whose unique value another row shows, values that a generated
column or an index expression can't take, and a row that fails a CHECK unless
CHECKs are ignored for the statement. A delete takes with it the rows whose
cascading keys lead to it.
`Step` lists the statements coven may run next:

- `finish`: a row takes its final values, once no other row shows one of its
  unique values;
- `remove`: a row is deleted, once every row its cascades reach goes too and no
  other row would lose a reference to one of them;
- `aside`: a row that changes or goes takes values that SQLite stores and that
  no other row shows, or is to show, once. Ignoring CHECKs doesn't skip a
  generated column or an index (`Trade.unstored_refused`).

`steps_run` proves that SQLite refuses none of these, in whichever order they
run. `progress` proves that until the tables are the target, another statement
is there to run, unless a row that has to stand aside has no values to do it
with. `step_left` proves that each statement lowers one number: the rows that
don't show their final values, plus the rows that haven't stood aside. So a plan
has finitely many statements.

**Rows that stay.** `kept_shown` proves that a row shown before and after the
slot is shown throughout, so no cascade reaches its children, synced or
device-local. `child_follows` proves that a device-local child that names a
unique value of its row with ON UPDATE CASCADE ends naming the value the row
ends with, as after one update. A key with ON UPDATE SET NULL is set to NULL by
one update too when the write changes a column it names. When the write changes
none, coven gives none of them another value, which tests check.

**A row with no values to stand aside with** leaves the tables with every row
below it, and comes back once the values are free. `reaches_through` proves that
SQLite refuses none of those statements either, from any rows with different
unique values, so from the middle of a plan too. `reaches` puts the two
together. The rows below come back in the model because the target shows them.

**What a schema owes.** `Detachable` is the one premise about it: a row that is
deleted, and whose reference another delete would set to NULL, has values that
name no row, among rows with different unique values, and that SQLite stores.
The row can keep its own unique values, and a foreign key's columns can name a row that isn't there while
the key waits for the commit, so the premise fails only for a unique index whose
expression has few values and reads that reference, or where a generated column
or an index expression can't take any such values. The model ignores the CHECKs
for that statement. Coven doesn't where a trigger of the app's can write a row
with a CHECK, so there the row's CHECKs have to accept such a reference too.
Where no row can have such a reference, coven deletes the rows in turn, and the
slot fails if the schema refuses NULL in each reference that is left.

**Indexes and generated columns.** A claim is one value of one constraint, read
from the row's values. A partial index's claim is absent where its predicate
is false, an expression index's claim is the expression's value, and a
generated column's value is a function of the row's stored values. So the model
has no claim rule of its own for them. Whether they give a value at all is a
part of the row's schema.

**Outside the model.**

- *What SQLite answers.* `RowSchema` takes each part's answer on a row's values
  as an input. A stored column's NOT NULL and type hold, since each merged cell
  is one that a write stored. That coven asks SQLite as SQLite itself would
  judge the row, and tells a row's error from a failure of the device, is the
  implementation's obligation, which tests check.
- *What the app adds on this device.* A local trigger that raises an error or
  breaks a constraint, a local table's own CHECK or UNIQUE, and an error from a
  before-commit function can each refuse a statement or the commit. The app
  owes that they accept every valid row.
- *Device-local rows below a row that leaves.* Coven keeps their values and puts
  them back; tests check that, not the model.
- *Several keys of a local column.* `child_follows` covers one key, as B19 does.
- *Which rows and values Rust picks.* The model lets any row stand aside. Which
  one does, and with which values, is the implementation's choice, and SQLite
  judges it. A row that could stand aside can leave instead, which
  `reaches_through` covers for any set of rows with the rows below them.

**The differential.** `cascade_statements_match_the_model`,
`set_null_statements_match_the_model` and `no_action_statements_match_the_model`
make random valid writes on one device, over a table with a unique column, a
CHECK, a generated NOT NULL column and a reference to itself under one delete
action, and apply each slot on a second device. The
app's triggers there record each statement. The `statements` mode runs them
through `exec`, which has to accept each one and end at the target. The nodes'
device-local children have to stay. The three tests of
`rows_with_no_other_value_leave_and_come_back` do the same with an index of few
values, without the model, whose table has no such index.

### B22 Judging a source from its row

A device judges a source from the row and from a short entry, and stores no copy of
the source's change
([§9.5](../coven.md#95-dependent-changes),
[§9.6](../coven.md#96-owner-and-admin-tables),
[§16.7](../coven.md#167-forgetting-past-changes)).

[`RowRecord.lean`](merge/CovenMerge/RowRecord.lean) models what a device stores of
one row. A write *holds* something of the row while it sets one of the row's
cells or supplies its generation. An accepted change that holds nothing has an
*entry*: the write, and its *end*, the slot at which it stopped holding anything.
`Record.next` is the one function that changes a record. The theorems cover an
operation that `Fits`: a write that holds something afterwards held it before, or
the operation brings that write. `step_fits` proves this of coven's merge, and
`columns_drop_fits` of a migration that drops columns.

- `counts_accepted`: a source that counts was accepted, for a forged write too.
- `author_names`, `genuine_counts`: a genuine write names a source that its author
  saw hold something, and such a source counts exactly when it was accepted. Each
  end that the author hadn't seen has to be above what the write had read, and a
  migration write without a slot has to land later (`Lands`).
- `ended_stays`, `one_entry`: a write with an entry doesn't hold anything of the
  row again, and has one entry. Each change has to land once: no operation brings
  a write that has an entry (`New`).
- `redated_counts`: a device that migrates changes its rows before its raise has a
  slot, so it can't yet give the entries it makes an end. It gives each write the
  same verdict whichever slots they get later, as long as each slot is above what
  the write had read.
- `forget_run`: a device can forget the entries at or below a slot that each write
  still to be judged has read past, and no verdict changes.
- `queue_lands`: an author's verdicts on its unsent writes are those that they get
  when they land one after another, with no other write between them. The theorem
  takes a verdict as a function of the rows and of which sources count.
- `tracks_counts`, `tracks_next`: over merges of writes that have landed, the
  verdicts are those of B17's model (`ForgetEdits.counts`), which has a record for
  each accepted change. The arriving write has to be one with no record yet.

[`RowReferences.lean`](merge/CovenMerge/RowReferences.lean) gives each foreign key
of a column a record of the same shape, for one incarnation of the row. A
receiver uses it to recompute a write's foreign-key actions
([B18](#b18-owner-tables-and-row-authenticity)).

- `reference_run`, `drop_fits`: coven's merge of a column, and a migration that
  drops the column or the foreign key, are operations that `RowRecord`'s theorems
  cover.
- `read_was_written`, `dropped_was_written`: a receiver reads a value only when an
  accepted change of the named write set that column of that row, in the
  incarnation being changed. The first covers merges, and the second a history in
  which a migration drops the foreign key. Both hold for a forged write. A receiver
  uses such values to decide whether a foreign-key action may change another
  member's row.
- `dropped_read`, `dropped_key_counts`: a write whose author hadn't read the slot
  of a migration still finds a reference whose column or foreign key that
  migration dropped.
- `read_iff_counts`: a receiver that reads the setter's entry before the row's cell
  finds a value exactly when the setter counts. The cell has to show the parent
  that its setter wrote while the setter holds the reference, and none once the
  foreign key is dropped. `cell_first_loses` is a case where the other order loses
  a reference that counts.
- `named_reference_read`: entries for the columns that were references under a
  change's own schema are enough for each reference that a genuine write names. Its
  premise is `ReferenceSetters.Kept`
  ([B18](#b18-owner-tables-and-row-authenticity)).

Not covered:

- a check that reads more than the rows and which sources count, such as an
  entry's end, on an unsent write;
- a change that a migration or a reset ends, compared with B17's model: B17's
  theorems are about merges of writes alone;
- a row whose setter is a migration write although this device refused that
  write's change of the row: the row says that the write counts, and B17's model
  says that it doesn't. `tracks_next` doesn't cover this, since a write that isn't
  accepted has to hold nothing after its merge (`Fits`);
- which rows a foreign-key action reaches;
- the translation of the app's names between schema versions, and a converter's
  change of a value.
