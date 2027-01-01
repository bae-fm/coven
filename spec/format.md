# Coven storage format

Every device in a store reads the same shared sequence of slots, and there is no
server in between to translate. Not every device can open everything in it: a
circle's parts open only for that circle's members (§15), and other devices pass
over them unopened. But what two devices both read, they must read alike. So
every device must turn the same bytes into the same values, and the same values
back into the same bytes. Three parts of coven depend on that:

- **Settling a claim.** A device that lost the reply to a create compares the
  slot's bytes with the bytes it sent (§5.1). If one write had two encodings,
  Ana's own slot would look like someone else's.
- **Signatures.** Every signature and authentication tag covers exact bytes. A
  reader that re-encoded a value differently couldn't check them.
- **Retries.** A retry must reproduce its object byte for byte, so a lost reply
  never leaves two versions of one slot (§6.3).

This document gives every byte coven writes to storage, and every code a person
carries. [coven.md](coven.md) says what each object is for; this document says
exactly how it is laid out.

**How to read references.** A section sign (§) refers to coven.md. D1 to D15 are
this document's sections; the code, api.md and coven.md cite them by those
numbers, so the numbers never change. They are not coven.md's Appendix D, whose
parts are written with a dot (D.1 to D.6) and always as "Appendix D".

**Who implements it.** The `coven-format` crate is the byte codec. It encodes
and decodes everything here, using `coven-crypto`'s ciphers for the sealed
layers, and checks the rules an object's own bytes can show: bounds, order, tags
and the fields' agreement with each other. Rules that need the store's history
are checked by the crates that hold it
([coven.md Appendix F.1](coven.md#f1-crates)):

- `coven-database` checks a write's data sources against authenticated evidence
  (D5.6);
- `coven-sync` checks who may sign each slot and object, as of its place in the
  sequence (D5.3, D9).

For example, `coven-format` decodes a well-formed write whose `read_through` is
zero, whichever device wrote it. Only `coven-sync`'s check of signing authority
refuses it when that device isn't the store's first (§7.1).

**Format 1.** This document specifies format **1**, the first. It includes
stable member ids and replaceable member keys. Nothing has shipped and no older
format exists, so fixtures encode these layouts as format 1. After release:

- a layout change gets a new version, and readers of released versions stay;
- coven writes the newest format and reads every released older one, without a
  store-wide version raise ([§18.9](coven.md#189-covens-own-schema-and-format),
  Appendix C.2).

**What is not here.** Coven's local `_coven_` tables use the database's schema
version (Appendix C.1). Their names and encodings are not part of the storage
format.

**Examples.** They follow coven.md's household: Ana, Ben, Carol and Dan share
Household on Dropbox, and Ana and Ben share the Gifts circle. Ids in examples are
made up: Household's store id is `5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5`, and
Ana's phone is device 4242. Bytes are written in hex, two digits per byte;
spaces only separate fields for reading. Example times are UTC.

## Contents

- [A tour](#a-tour)
- [D1 Rules for every object](#d1-rules-for-every-object)
- [D2 Primitives](#d2-primitives)
- [D3 Ordered keys](#d3-ordered-keys)
- [D4 Plaintext frames](#d4-plaintext-frames)
- [D5 Writes](#d5-writes)
- [D6 Admin entries](#d6-admin-entries)
- [D7 Snapshots](#d7-snapshots)
- [D8 Floor and join frames](#d8-floor-and-join-frames)
- [D9 Sealed objects](#d9-sealed-objects)
- [D10 Paths](#d10-paths)
- [D11 Keys and contexts](#d11-keys-and-contexts)
- [D12 Files](#d12-files)
- [D13 Codes](#d13-codes)
- [D14 What the fixtures pin](#d14-what-the-fixtures-pin)
- [D15 The connection to a keeping computer](#d15-the-connection-to-a-keeping-computer)
- [What's proved](#whats-proved)

---

## A tour

### What coven stores

| Object | Where it lives | What it holds | Section |
| --- | --- | --- | --- |
| Sequence slot | `<store>/seq/<n>` | one of the four slot kinds below | D9 |
| · admin entry slot | | one membership or settings change | D6, D9 |
| · writes slot | | one device's queued writes, each an inner write | D5, D9 |
| · key copy slot | | one audience key sealed to one member | D9, D11 |
| · admission slot | | an admin entry admitting a member, registering their first device and making their circle, with that member's key copies and their own circle's copy, or creating the store, with that member's key copies | D6, D9, D11 |
| · snapshot announcement slot | | a snapshot's audience, coverage, breaking version, purpose and files, each with its slots, key, size, rows and hash, and, for a raise, what its signer attests | D9 |
| Inner write | inside a writes slot | one write: a header, then one part per audience | D5, D9 |
| Floor pointer | `<store>/floor` | the first kept slot, and the newest floor body's writer, number and digest | D8, D9 |
| Floor body | `<store>/floors/<device>/<n>` | the first kept slot, one snapshot per audience, and the original key copies a new device needs | D8, D9 |
| Snapshot | `<store>/snapshots/<audience>/<device>/<n>` | one audience's state at its coverage | D7, D9 |
| File | `<store>/files/<device>/<object>` | one stored file, encrypted in chunks | D12 |
| Join request | `<store>/join-requests/<device>/<invite>`, under the device that made the invite or pairing | the member id it answers for, public keys, device name and who asks: for a new person, their name | D8, D9 |
| Pairing's handover | `<store>/join-requests/<device>/<invite>`, in the request's place | the member's id and private pair, sealed to the request's sealing key | D8 |
| Ended invite's marker | `<store>/join-requests/<device>/<invite>`, in the request's or handover's place | when it may be deleted | D8 |
| Gone device's marker | `<store>/join-requests/<device>/gone`, beside the device's requests | nothing but its kind and format | D8 |
| Restore code, invite code, pairing code | on paper or a screen, never in storage | what a new device needs to find and open the store, or to ask for it | D13 |
| Saved restore code | iCloud Keychain or Block Store, never in storage | a restore code with the store's name, for the person's next devices | D13 |
| Location marker | `coven-location`, at the root of a location that holds one store: a Dropbox shared folder, a OneDrive folder, or an S3 bucket | the id of the one store that owns the location, as plain text | D10 |

### Three layers

Every stored object is built in three layers. Here they are for slot 41, the
writes slot Ana won in §5.1:

```
<store>/seq/41                          path (D10), bound into the object's authentication
└─ sealed object, kind 33               clear prefix, encrypted chunks, final signature (D9)
   └─ plaintext, carried in chunks      decrypted with the store key (D11)
      ├─ slot header frame, kind 14     device, claim number, author, previous slot (D9)
      └─ the batch: inner writes        each itself sealed, kind 32 (D9)
         └─ write header frame, kind 1, then one stream of record frames per part (D5)
            └─ values: RowId, Value, Timestamp, … (D2, D3)
```

- **Values** are built from fixed primitives (D2). Row keys use a special
  ordered encoding (D3).
- **Frames** are bounded plaintext units that carry values (D1). D4 lists them;
  D5 to D8 give their contents.
- **Sealed objects** wrap frames in encryption and signatures (D9), at paths
  from D10, using the keys and contexts of D11.

Files, codes, markers and handovers are the exceptions. A file has its own
simpler envelope (D12); a code is a frame turned into text (D13); the location
marker is a store id in plain text, with no envelope at all (D10). An ended
invite's marker is a kind, a format and a time; a gone device's marker is a kind
and a format. Neither is sealed (D8). A pairing's handover is one sealed box,
with no chunks or signature (D8).

### Kind numbers

Every object and every frame, except the location marker, starts with a kind byte.
Format 1 uses these:

| Kind | What | Section |
| --- | --- | --- |
| 1 | Write header frame | D5 |
| 2 | Row change frame | D5 |
| 3 | Dismissal frame | D5 |
| 4 | Admin entry frame | D6 |
| 5 | Snapshot header frame | D7 |
| 6 | Snapshot record frame; the floor also carries its announcement copies in kind-6 frames | D7, D8 |
| 7 | Snapshot end frame; also ends the floor's body | D7, D8 |
| 9 | Join request frame | D8 |
| 10 | Restore code frame | D13 |
| 11 | Invite code frame | D13 |
| 12 | Floor frame | D8 |
| 13 | Execution record frame | D5 |
| 14 | Slot header frame | D9 |
| 15 | Snapshot announcement frame | D9 |
| 16 | Key-copy acknowledgement frame | D9 |
| 17 | Saved restore code frame | D13 |
| 18 | Pairing code frame | D13 |
| 19 | Floor pointer header frame | D8 |
| 32 | Inner write | D9 |
| 33 | Sequence slot | D9 |
| 34 | Snapshot | D9 |
| 36 | Join request | D9 |
| 37 | Ended invite's marker | D8 |
| 38 | File | D12 |
| 39 | Floor | D9 |
| 40 | Gone device's marker | D8 |
| 41 | Pairing's handover | D8 |
| 42 | Floor pointer | D9 |

A kind not in this table doesn't exist in format 1, and a reader refuses it (D1).

### Reading order

The sections build on each other. Read them in this order:

1. **The rules every byte follows:** D1, then the primitive values (D2) and
   ordered keys (D3).
2. **What objects say:** the frame list (D4), then writes (D5), admin entries
   (D6), snapshots (D7), and the floor, the join request and what takes its
   place (D8).
3. **How objects are wrapped:** sealed objects (D9), paths (D10), and the keys and
   contexts that seal and sign them (D11).
4. **The two exceptions:** files (D12) and codes (D13).
5. **How the format is tested:** fixtures (D14).

To follow one object end to end instead, take slot 41: D9 for its envelope, D5
for the writes inside, D11 for the cryptography.

---

## D1 Rules for every object

Two devices that disagreed about one byte would disagree about everything built
on it: whose slot it is, whether a signature holds, which row a key names. So the
format allows exactly one encoding of each value, and a reader refuses anything
else rather than guessing.

**Integers** are big-endian, and signed ones are two's complement. No integer
has a variable length.

**Every stored object starts in the clear with `kind:u8 | version:u16`,** except
D10's unsealed location marker.

- A reader refuses an unknown kind.
- A reader that meets a newer version asks for an update instead of calling the
  object damaged (§18.9).
- The version of every layout in this document is 1, including inner frames and
  code frames.
- Cryptographic context labels keep their own versions (D11), such as
  `coven/object-nonce/v2`. A label's version doesn't identify a storage layout.

**Lengths are checked before allocation.** Within an object, every length is
checked against what remains before anything is allocated. Trailing bytes are
refused.

**One encoding per value.** Every decoded value is checked, and re-encoding it
gives the same bytes.

**Maps and sets** are written in increasing key order, with no duplicates. A
reader refuses any other order.

**A frame** is a bounded plaintext unit, `kind:u8 | version:u16 | length:u32 | payload`:

| Field | Type | Meaning |
| --- | --- | --- |
| `kind` | `u8` | which frame (D4) |
| `version` | `u16` | 1 |
| `length` | `u32` | the payload's length; the seven bytes before it aren't counted |
| `payload` | `length` bytes | the frame's fields |

A frame is at most 16 MiB in all. Sealed objects carry frames inside their
chunks (D9).

*Example.* The smallest frame is a key-copy acknowledgement (kind 16), whose
payload is empty: `10 0001 00000000`, seven bytes.

---

## D2 Primitives

Every field in this document is built from these types. Each has a single
encoding and fixed bounds, so a reader knows how much to allocate before it
reads.

### Types

| Name | Bytes | Rule |
| --- | --- | --- |
| `bytes` | `length:u32 \| bytes` | At most 8 MiB. |
| `text` | `bytes`, UTF-8 | Not normalized; may be empty or hold NUL. |
| `name` | `text` | 1 to 1,024 bytes, no NUL. Table, column, store, device and circle names. |
| `[T]` | `count:u32 \| T…` | At most 65,536 items. All collections in one frame together hold at most 65,536. |
| `map<K, V>` | `count:u32 \| (K V)…` | Keys strictly increasing. |
| `set<T>` | `count:u32 \| T…` | Strictly increasing. |
| `bool` | `u8` | `0` false, `1` true. Any other byte is refused. |
| `Option<T>` | `0`, or `1 \| T` | |
| `uuid` | 16 bytes | UUID byte order. Store, member, circle, invite, key, attempt and file ids. |
| `DeviceId` | `u64` | |
| `MemberId` | `uuid` | A member identity that coven takes from the app's id source, independent of keys. It never changes. |
| `SigningKey` | 32 bytes | An Ed25519 public key; weak and invalid points are refused. |
| `SealingKey` | 32 bytes | An X25519 public key. |
| `Timestamp` | `ms:u48 \| counter:u16 \| device:u64` | 16 bytes. Byte order is timestamp order ([§7.2](coven.md#72-timestamps)). |
| `WriteId` | `device:u64 \| number:u64` | The number is at least 1, assigned at local commit. |
| `Slot` | `u64` | A slot is at least 1. A consumed cursor, such as a snapshot's coverage, may be zero. |
| `SnapshotFileId` | `audience:Audience \| device:DeviceId \| number:u64` | Names the D10 path of one file of a snapshot. The number is positive and only identifies an object. |
| `Audience` | `0`, or `1 \| circle:uuid` | The store sorts first, then circles by id. |
| `Value` | `0` NULL, `1 \| i64`, `2 \| u64` (IEEE 754 bits), `3 \| text`, `4 \| bytes` | NaN and negative zero are refused. |
| `RowId` | `table:name \| key:bytes \| audience:Audience` | `key` is an ordered key (D3). |
| `Parent` | `row:RowId \| generation:u64` | The generation is odd: a present row. |
| `Columns` | `[name]` | In declaration order. |
| `ForeignKey` | `columns:Columns \| parent:name \| parent_columns:Columns` | Both lists nonempty and equally long. |
| `Unique` | `terms:[text] \| predicate:Option<text>` | Nonempty terms. Each term is a column or an expression, as written. Terms and predicates use `text`, not `name`. |
| `ColumnValue` | `value:Value \| parents:map<ForeignKey, Parent>` | A cell's value, and the parent each reference through it names. |
| `MemberKeys` | `signing:SigningKey \| sealing:SealingKey` | A member's public pair, independent of `MemberId`. |
| `MemberAccess` | `0 \| account:text`, `1 \| access_key_id:text`, or `2 \| key:32 bytes` | A provider account, the public id of an S3 key made in the provider's console, or the Ed25519 public key of the computer that keeps the store. Each text at most 1,024 UTF-8 bytes. |

### Examples

| Value | Bytes |
| --- | --- |
| the name `notes` | `00000005 6E6F746573` |
| `Value` NULL | `00` |
| `Value` integer 7 | `01 0000000000000007` |
| `Value` real 1.5 | `02 3FF8000000000000` |
| `Value` text `a` | `03 00000001 61` |
| `Audience` store | `00` |
| `Option<T>` absent | `00` |
| `WriteId` of Ana's phone's write 3 | `0000000000001092 0000000000000003` |

### Order

Maps, sets and snapshot sections are sorted, so every type needs one order.

- Identifiers order as their bytes, except where a row above says otherwise.
- Names order by their UTF-8 bytes.
- `RowId` orders by table, then encoded key, then audience.
- A `Value` keeps its SQLite storage class: an integer and an integral real have
  distinct encodings outside ordered keys. Infinities are valid reals.
- `ForeignKey` orders by its columns, then its parent, then the parent's columns.
- `Unique` orders by its terms, then its predicate, an absent predicate first.

So `title`, `lower(title)`, and `title WHERE active = 1` are three different
unique constraints.

### Size of a slot

- A complete admin, admission, key-copy or announcement slot is at most 4 MiB,
  including its prefix, framing, authentication and signature. An operation
  that would exceed it is rejected before it prepares anything. An admission
  carries a copy of every store key in history, 189 bytes each, so about
  22,000 store keys fit in one; a larger one is rejected with
  `AdmissionTooLarge` ([api.md](api.md)).
- A writes slot has no format-wide size limit. Its individual writes and frames
  keep their bounds.
- Provider transfer limits still apply ([§20](coven.md#20-what-coven-needs-from-a-provider)).

---

## D3 Ordered keys

Coven sorts rows by their encoded key bytes, and compares keys as bytes when it
merges. So the bytes of a key must sort exactly as SQLite sorts the key's values
([§9.2](coven.md#92-keys-and-unique-values)): numbers, then text by bytes, then
blobs by bytes. And two keys SQLite treats as one, such as `1` and `1.0`, must be
one key.

### Example

The key `(7, "a")` is `13 0434 E000000000000000 20 61 00 00`:

```
13 0434 E000000000000000      7: positive, exponent 0x0434 = 1076, significand
20 61 00 00                   "a": text tag, its byte, end
```

7 is `0xE000000000000000 × 2^(1076 − 1137)`.

| Key | Bytes |
| --- | --- |
| −1 | `11 FBCD 7FFFFFFFFFFFFFFF` |
| 0 | `12` |
| 1, or 1.0 | `13 0432 8000000000000000` |
| 1.5 | `13 0432 C000000000000000` |
| 7 | `13 0434 E000000000000000` |
| `"errands"` | `20 65 72 72 61 6E 64 73 00 00` |
| the blob `00 01` | `30 00 FF 01 00 00` |

The rows are in key order, and so are their bytes.

### Rules

**Components.** A key is its key columns' values, one component each.

- A key has 1 to 65,536 components, none NULL, and at most 8 MiB of encoded
  bytes.
- The components are inside the `RowId`'s `bytes`. They aren't a counted
  collection, so they don't count toward the frame's 65,536 collection items
  (D2).
- Components follow each other with no count and no end marker. A shorter key
  that is a prefix of a longer one sorts first.

**Binary collation.** Text compares by its bytes. Every key, unique and
foreign-key column of a synced table uses binary collation (§9.2), so equal keys
are equal bytes, as rows are in the merge model
([merge write-up, B2](proofs/merge.md#b2-terms)).

**Numbers.** Integers and reals share one encoding, so `1` and `1.0` are one key.

| Tag | Number | Then |
| --- | --- | --- |
| `0x10` | −∞ | nothing |
| `0x11` | negative | `!exponent:u16 \| !significand:u64` |
| `0x12` | zero | nothing |
| `0x13` | positive | `exponent:u16 \| significand:u64` |
| `0x14` | +∞ | nothing |

- The magnitude is `significand × 2^(exponent − 1137)`, with the significand's
  top bit set. A negative number writes both fields inverted (`!`), so larger
  magnitudes sort first.
- Integers are normalized exactly, without passing through a 64-bit float.
- On decoding, a number is an integer when it is whole and fits in i64.
  Otherwise it must be exactly representable as a nonzero finite IEEE 754 double.
  Any other exponent and significand pair is refused.
- NaN and negative zero are refused as inputs. Zero has only tag `0x12`.

**Text and blobs.** Text is tag `0x20`, a blob `0x30`. Then come the bytes, with
each `00` written `00 FF`, then `00 00`.

---

## D4 Plaintext frames

These are the frames that carry coven's content, with the section that gives each
payload. D1 gives the frame's own layout.

| Kind | Frame | Payload |
| --- | --- | --- |
| 1 | Write header | D5 |
| 2 | Row change | D5 |
| 3 | Dismissal | D5 |
| 4 | Admin entry | D6 |
| 5 | Snapshot header | D7 |
| 6 | Snapshot record | D7 |
| 7 | Snapshot end | empty |
| 9 | Join request | D8 |
| 10 | Restore code | D13 |
| 11 | Invite code | D13 |
| 12 | Floor | D8 |
| 13 | Execution record | D5 |
| 14 | Slot header | D9 |
| 15 | Snapshot announcement | D9 |
| 16 | Key-copy acknowledgement | empty; the box is in D9’s prefix |
| 17 | Saved restore code | D13 |
| 18 | Pairing code | D13 |
| 19 | Floor pointer header | D8 |

---

## D5 Writes

A write is one SQLite transaction on synced tables (§4). Its bytes must let
every receiver do four things, without trusting the sender's own account of
them: check who wrote it and against what history, merge each row change by
generation and timestamp (§8), check owner permission and foreign-key effects
(§9.6), and decide whether the data each change built on still counts (§9.5).
Those bytes are fixed when the write is first sent, and never change afterwards.

A write's plaintext is a header frame, then one stream per part. A *part* holds
the write's records for one audience.

### Example: Ana's write 3

In §4, Ana's write 3 fixes note 42's title and deletes the tag "errands". Both
rows are in the store, so the write has one part with two records.

Its header frame, at schema version 1:

```
01 0001 00000042              frame: kind 1, version 1, 66-byte payload
0000000000001092 0000000000000003
                              position: Ana's phone (4242), write 3
01A0FC7C4E00 0000 0000000000001092
                              timestamp: 2026-10-02 12:00:00.000, counter 0, Ana's phone
0000000000000014              read_through: slot 20
00000001                      schema_version: 1
00                            disposition: apply
00000001                      parts: one
  00                            audience: the store
  0000000000000002              rows: two records
  <u64>                         length: bytes of the two record frames below
```

Then the part's stream: two row-change frames, in `RowId` order (`notes` before
`tags`). The first, for note 42:

| Field | Value |
| --- | --- |
| `row` | `notes`, note 42's key, the store |
| `generation` | 1, the row's generation before the change |
| `operation` | 1, update |
| `columns` | `title` → `"Grocery list"`, with no parents (`title` is no reference) |
| `generation_source` | present: Ana's write 1 at note 42, which created the row |
| `replaced_setters` | `title` → Ana's write 1 at note 42, column `title` |
| `creator` | absent |
| `execution` | one step, whose change is `0` (the row change's own); no further sources |

The second deletes `tags` row `"errands"`, whose key is
`20 65 72 72 61 6E 64 73 00 00` (D3). A delete has no `columns` field; its `old`
map holds each of the tag's cells with the value its setter wrote. The update
of note 42 has no `old` field: the misspelled title it replaced is in no
record.

### D5.1 The write header

The header (kind 1):

```
position        WriteId
timestamp       Timestamp          its device is the write's
read_through    u64                last applied slot when authored
schema_version  u32
disposition     u8                 0 apply · 2 migration
parts           [audience:Audience | rows:u64 | length:u64]
```

| Field | Rule |
| --- | --- |
| `position` | the write's device and number |
| `timestamp` | its device is the write's device |
| `read_through` | the last slot the device had applied when the write was made (§7.1) |
| `schema_version` | zero is representable |
| `disposition` | `0` apply, `2` migration |
| `parts` | in increasing audience order. `rows` counts the part's row changes, execution records and dismissals; each part has at least one. `length` is the part's stream length (D5.4). |

**Migration writes.** A migration write (§18.4) has no parts. Every other write
has at least one.

**Read history.** The device's own earlier writes are implicit reads. The
containing slot comes after `read_through`, and an earlier own write is in an
earlier slot or in this batch. `read_through` is never below that of the
device's last landed write: a device's applied slot never goes back
([coven.md §7.1](coven.md#71-causality)). It is at least 1: every device
applies slot 1 before its first write, and a write in a slot with
`read_through` 0 is invalid.

### D5.2 Schema versions: what the receiver decides

A write made at an old schema can arrive after a breaking change (§18.6). The
write's bytes never record whether it was excluded: schema exclusion is a
*received interpretation*, never a transmitted disposition.

- Tried and untried uploads keep their original schema, disposition and
  plaintext. Readers derive conversion or loss from the current schema and the
  row changes' actual data sources (§9.5, §18.6).
- When a breaking migration in the write's range declares `OldWrites::Drop`
  (§18.3), the received interpretation keeps each original change as a frozen
  schema lost value.
- When every breaking migration in the range declares `OldWrites::Convert`,
  one received part can contain converted changes and frozen dependent
  originals. The original inner write keeps the layout below.
- Exclusion is never inherited through `read_through`, including implicit own
  reads.

*Example.* Ben's untried old-schema `title` edit uploads unchanged after he
migrates. The receiving callback can interpret it as a `name` edit without
rewriting that object.

### D5.3 Authenticating a write, and cut-offs

- **Slot order.** The containing slot supplies slot order.
- **Cut-off.** A removal or replacement in a lower slot consumes the writes
  without effect (§14.1).
- **Signature.** The original write is authenticated with its device owner's
  signing key at `read_through`, which is at least 1.
- **Reads never go back.** A write whose `read_through` is below that of its
  device's last landed write is invalid, and its slot is refused, as a
  repeated write number is. Forgetting past changes relies on it
  ([coven.md §16.7](coven.md#167-forgetting-past-changes)).
- **Repeated write numbers.** A write its device already landed, or one
  numbered below a write of its device that landed in an earlier slot, is a
  repeat, and its slot is refused. A device tells by number: it may have
  forgotten the earlier write's entry, but keeps its device's last landed
  one, and a device's writes land in the order it numbered them
  ([coven.md §16.7](coven.md#167-forgetting-past-changes)).
- **History is kept.** Historical bindings and source evidence are retained.
  Claim retries, conversion and snapshot reload never alter this authored past.

### D5.4 The part stream

A part's stream is its records, one frame each, in increasing `RowId` order,
each in the part's audience.

- `length` counts every byte of the records, including each seven-byte frame
  prefix.
- Record counts and total stream lengths have only their `u64` bound.
  Individual frames keep D1's and D2's bounds.
- There is no surrounding collection count.

Three kinds of record can appear: row changes (D5.5), execution records (D5.9)
and dismissals (D5.10).

### D5.5 Row changes (kind 2)

A row change is one row's insert, update or delete:

```
row         RowId
generation  u64                    the row's generation before the change
operation   u8                     0 insert · 1 update · 2 delete
columns     map<name, ColumnValue> new values; insert and update only, nonempty
old         map<name, Value>       each replaced cell; delete only
generation_source option<ChangeId> absent exactly at generation zero
replaced_setters  map<name, CellSource>
creator     Option<ChangeId>       an audience copy's original creation
execution   Execution              the SQL operations on this row

ChangeId   = write:WriteId | row:RowId
CellSource = change:ChangeId | column:name
Execution  = steps:[Step] | generation_source:Option<ChangeId> |
             replaced_setters:map<name, CellSource>
Step       = sequence:u32 | change | half:u8
```

| Field | Type | Rule |
| --- | --- | --- |
| `row` | `RowId` | the row's table, key and audience |
| `generation` | `u64` | the row's generation before the change (§8.3) |
| `operation` | `u8` | `0` insert, `1` update, `2` delete |
| `columns` | `map<name, ColumnValue>` | new values. Insert and update only, nonempty. A delete omits the field completely. |
| `old` | `map<name, Value>` | each cell a delete replaced, with the value its setter wrote. Delete only: an insert or update omits the field completely, and carries no value it replaced. |
| `generation_source` | `Option<ChangeId>` | the change that supplied the row's generation. Absent exactly at generation zero. |
| `replaced_setters` | `map<name, CellSource>` | the change that set each cell this change replaced |
| `creator` | `Option<ChangeId>` | present only on an audience copy (D5.7) |
| `execution` | `Execution` | the SQL operations on this row (D5.8) |

A `ChangeId` names one row change: its write and its row. A `CellSource` names a
change and one of its columns.

**Merge checks.** Generations and references obey merge's parity, advancement
without overflow, and parent-generation and audience checks (§8, §9.1).

**References of several columns.** Setting any component of a multi-column
foreign key supplies all its components in `columns`, even unchanged ones, with
the same recorded parent on every component.

- A tuple containing NULL records no parent for that key.
- Overlapping keys expand together (§9.1).
- Incomplete tuples are refused.

**One change per row.** A row has at most one change in a write.

**Replaced values.** Only a delete carries the values it replaced: a delete that
can't count keeps them as its frozen lost value. Nothing reads the value an
update replaced: its `replaced_setters` name the changes it built on (D5.6),
and a converter sees only the values it writes (api.md E13). So an update
carries none, and the record of a 4 MiB note's edit holds the new value once.

**No generated columns.** No name in a row change is a generated column of the
write's schema: not in `columns`, `old` or `replaced_setters`, and not in a
step's columns (D5.8). SQLite computes each generated column from the row's
other columns, on every device (§8.1). A receiver refuses a write that names
one, as inconsistent, before it judges any of the write's changes, so none of
its values merges or is kept as a lost value. A part consumed without effects,
after a cut-off or a reset, is not checked: none of its values counts (§14.1,
§19.4).

**File records.** A file's record (§17.2) is a row change of coven's own synced
table `coven_files`, in the part of the file's audience, keyed by the file's id.

- An insert carries every cell: `id`, `audience`, `size`, `hash`,
  `coordinates` (D12) and `namespace`.
- An update carries exactly `coordinates` and `hash`, together. A file's id,
  size and namespace never change.
- `hash` is NULL or 32 bytes, and is set exactly when the coordinates name
  stored bytes.
- A receiver refuses a record change that breaks any of these.
- An app row's file reference names its file's record as a foreign key parent
  in the row's own audience (§9.1).

### D5.6 Data sources

Every row change carries the changes whose data it built on: the write that
supplied the row's generation, and the write that set each cell it replaced. A
receiver uses them to drop a change whose data didn't count (§9.5). They must be
the actual sources on the authoring device, so they are named exactly and
checked against authenticated evidence.

**What a change must name.**

- Sources name changes at the same table, key and audience. Generation zero has
  no source.
- An insert has no replaced setters.
- An update includes each previously set cell it replaces.
- A delete includes every current cell setter. Its `old` map holds exactly those
  cells, each with the value its setter wrote, never a displayed substitution
  such as a stale reference's NULL. A receiver doesn't check the values: they
  serve the lost value of a delete that doesn't count, and nothing else.
- A cell never set in the author's merge state has no setter (the model's
  `St.cell = none`).

**Names.**

- `ChangeId.row` and `CellSource.column` use the source's original authored
  names, before any conversion.
- Setter map keys use this change's authored column names, in strictly
  increasing name order.
- Schema name matching tracks the original table and column identities across
  explicit renames. It never uses scalar equality or the receiver's current
  generation winner.

**Role order.** The generation source is the first source role, followed by the
setters in map order. A source identity repeated in distinct roles is kept once
per role.

**Checking.** A receiver checks each source that a row change names (§9.5):

- The author had read the source's write. A source whose write hasn't landed
  is refused.
- The source names the change's own row: its key, its audience and, when the
  source counts, its table. A setter names the column it is listed for. The
  names are those of the source's own schema version, read through later
  renames.
- Whether it counts. A source counts while it sets a cell of its row or supplies
  the row's generation, or when it has an entry (D7.3) whose end is above what
  the write had read.
- A source that doesn't count is checked no further, and neither its table nor
  its column is: a device that forgot the entry couldn't check them.
- A receiver doesn't check which role a source had. A forged write can name an
  accepted change of the row as its generation source though that change set a
  title, and each device accepts that alike. The author could have made the same
  edit with the right source, so the claim gives them nothing.
- Nothing else stands in for a source: not numeric generations, old scalar
  values, read frontiers, or the current canonical generation winner.

**What is kept.** A received change is held whole only while its write is
judged and applied: the sources, a delete's old values and the operations
serve that judgement. Afterwards the row's own merge record says what the change
holds of it. An accepted change that holds nothing gets an entry with its
write, its row and its end, and each reference it no longer holds gets one with
the reference (D7.3), until no write can still name it
([coven.md §16.7](coven.md#167-forgetting-past-changes)). A change that wasn't
accepted leaves its lost value alone.

**Edge cases: frozen and dependent changes.** A change whose sources were
dropped is kept as a frozen lost value. Its bytes must survive everything that
follows; what is lost, and what dismissing can't erase, is §9.5's.

- Source evidence and received frozen-change representations preserve the
  original write, row and column identities through conversion and renaming.
- A frozen dependent loss keeps its generation, old names and scalar values,
  with the failed source identities in authored role order: generation first,
  then replaced setters. Repeated identities stay when one write supplied
  several roles.
- Frozen display values have no live parent links.
- Converted changes and frozen originals can share a received part. Frozen
  originals never enter conversion callbacks or current removal rules. Their
  values and original causes survive later raises and snapshot reloads.
- Which changes count stays separate from the lost values an app can dismiss
  (§9.5): dismissing a change's lost value doesn't make it count.

### D5.7 Copies between audiences: `creator`

When an app puts a taken-out row into another audience by inserting it again
(§8.4), the owner must stay the person who first created it (§9.6). `creator`
carries that.

- `creator` is present only on a generation-zero insert that copies a row from
  another audience. It names the copied row's original creation, at the same
  table and key in another audience, which the author must have read.
- The copy's owner is that creation's author (§9.6).
- A receiver takes the claim as its author wrote it. A device that can't open the
  other audience, or that forgot the creation, couldn't check it, and each
  device has to reach the same verdict.
- Every other change has no creator. A generation-zero insert's own write is its
  creation.

### D5.8 Execution: the SQL operations on a row

A row change records the net effect of a write on a row. But owner checks (§9.6)
must tell an authorized direct change from a foreign-key action, and a write can
touch a row several times. So each row change also lists every SQLite operation
the write's SQL made on that row: app statements, shared triggers and foreign-key
actions, as SQLite ran them.

**Sequence.** A step's `sequence` is its position among all of the write's
operations, across all its parts. The write's first operation is at position 0,
and each later operation takes the next number, except as below.

*Example.* If Ana's write 3 updated note 42 first and then deleted the tag, note
42's step is at 0 and the tag's step at 1.

- Only the steps of one operation that changes several rows share a position:
  - A primary-key update is a delete of the old key, with `half` 1, and an
    insert of the new one. The old key's foreign keys follow their ON UPDATE
    actions, not ON DELETE (§9.2).
  - An update that changes the row's own audience moves it (§15.4): a delete of
    its row in the old audience and an insert of its row in the new one, both
    with `half` 2. SQLite still holds the row, so no foreign key acts on that
    delete. When the new audience has a removed row with that key, the insert
    half is an update setting every column, as inserting a removed row's key is.
  - Each descendant the move carries along, a row of the app's tables whose
    audience follows from the moved row through any chain of audience parents,
    moves the same way at the same position, a descendant the write inserted
    earlier included. So does each row an insert carries, when it adds the
    audience parent of rows still naming a parent the write deleted.
- `half` is 0 everywhere else.
- A receiver checks that each row's steps are in strictly increasing sequence
  order. It doesn't check that the write's positions start at 0 or run without
  gaps.

**The step's change.**

- `change` is `0` when the step is exactly the row change's own
  `generation | operation | columns`, which is then written only once.
- Otherwise it is `1 | generation:u64 | operation:u8 | columns`.
- That `columns` has the row change's own shape (D5.5): an insert or update step
  carries a `map<name, ColumnValue>`, and a delete step omits the field. Despite
  the name, it is not D2's `Columns` list.
- An execution record's steps (D5.9) always use `1`.
- Writing the own change again with `1` is refused, so every step list has one
  encoding.

**What each step sets.**

- A step's generation is the row's before that operation. Each step starts at
  the generation the previous one left.
- An insert step sets every stored column.
- An update step sets the columns that operation changed, expanded to complete
  reference tuples like a row change, with the parents its references named at
  that moment. NULL assigned to a reference that already reads null is no change
  (§9.1).
- A delete step sets none.
- Inserting a removed row's key is an update step setting every column.
- Generated columns are never set (D5.5).

**Steps and the row change.** A step's references name their parents as the
write's earlier operations left them. The row change's own name them as the
whole write leaves them, at the incarnation the write's net changes leave each
parent at. The two can differ. Ben deletes a combo, adds it again and changes
his pair's key, which cascades into Ana's review: the cascade's step names the
combo at generation 3, which the re-add began, while the combo's net change, if
any, is an update at generation 1, so the review's row change names generation
1. With a deferred key, the combo can be added only after the cascade: the step
names no combo, the row change the one he added. A receiver checks each against
its own moment (§9.6).

**No labels.** No step says whether a statement, a trigger or a foreign-key
action made it. A receiver reconstructs that from the original schema and the
steps themselves, never from a sender's label or cause list (§9.6). It compares
whole steps, with their columns' parents, against the consequences of earlier
steps, through the references as replayed up to each step.

**Execution sources.** `Execution`'s `generation_source` and `replaced_setters`
are the sources the steps used beyond those the net change already names, in the
same role order (D5.6).

**Changes without SQL.** Migration differences have no steps. Nor does a row
removal rules took out that a move carries along with its ancestor: SQLite's
tables never held it. A receiver places a reference through a key one of whose
rows such a change touched only while that row can't be where the reference
looks: not the row the key's last step names, nor the setter's parent, nor,
where the reference would name no parent, a row in the child's audience or the
store (§9.6).
A dismissal records its deletes as steps, a parent before the children whose
deletes it causes, so receivers can verify the children's permission (§9.6).

### D5.9 Execution records (kind 13)

A write's SQL can change a row and leave no net change: insert it and delete it
again, or set it back to the values it began with. Those steps still matter: they
can cause foreign-key actions on other rows, and their sources are data sources
like a row change's (§9.5). An execution record keeps them.

```
row        RowId
execution  Execution
```

That is, `row:RowId | execution:Execution`.

- It has at least one step.
- A row has a row change or an execution record, never both. Both kinds share
  the part's `RowId` order and count in its `rows`.

**Authorship.** Every row change and execution record also commits to its part's
authorship root (D9, D11).

### D5.10 Dismissals (kind 3)

A dismissal names a lost value the app dismissed
([api.md E4](api.md#e4-reading)). A frozen delete can have no old values, so it
needs a target even when there is no column to name:

```
row     RowId
target  u8: 0 cell, 1 empty frozen row
column  name, only for target 0
write   WriteId
```

- For a cell, `write` is its setter. For an empty frozen row, it is the
  original change's write; the target applies only while that loss is empty.
- Dismissing a removed row is a delete of it, an ordinary row change, not a
  dismissal.
- Changes come before dismissals of the same row. Cell dismissals come next,
  ordered by column then write; dismissals of empty rows follow, ordered by write.
- There are no duplicates. Each names a write the author had read.

### D5.11 Checking a part

- A part's record count and byte length must match its header.
- A frame announced beyond the part's end is refused before allocation.

---

## D6 Admin entries

Every change to membership or settings is an admin entry in its own slot (§10.2).
Its slot fixes everything outside the entry: the entry is identified by its
slot number, and its slot header names its author (D9). So the entry's frame
carries only what changed.

An admin frame (kind 4) is `change:u8 | fields`.

- It is validated against the state immediately before its slot.
- Every claimed entry is final. There is no timestamp selection or landing-time
  admission.

| Tag | Change | Fields |
| --- | --- | --- |
| 0 | Create store | `store:uuid \| name:name \| admin:MemberKeys \| device_name:name \| key:uuid \| key_hash:32 bytes \| person:name \| circle:NewCircle \| circles:[NewCircle]`; only in an admission slot |
| 1 | Admit member | `member:MemberId \| keys:MemberKeys \| role:u8 \| access:MemberAccess \| device:DeviceId \| device_name:name \| person:name \| circle:NewCircle`; only in an admission slot |
| 2 | Remove member | `member:MemberId` |
| 3 | Change role | `member:MemberId \| role:u8` |
| 4 | Add device | `name:name \| replaces:Option<DeviceId> \| keeps:Option<64 bytes>`; registers the writing device, which `replaces` must not name. `keeps` is the keeper proof of a device on the computer that keeps the store (D15) |
| 5 | Remove device | `device:DeviceId` |
| 6 | Create circle | `circle:uuid \| name:name \| breaking_version:u32 \| key:uuid \| key_hash:32 bytes` |
| 7 | Rename circle | `circle:uuid \| name:name` |
| 8 | Delete circle | `circle:uuid` |
| 9 | Add circle member | `circle:uuid \| member:MemberId` |
| 10 | Remove circle member | `circle:uuid \| member:MemberId \| key:uuid \| key_hash:32 bytes`; the key is the circle's replacement, introduced by this entry |
| 11 | Raise schema | `version:u32 \| announcement:Slot` |
| 13 | Reset | `announcement:Slot` |
| 14 | Set access | `member:MemberId \| access:MemberAccess` |
| 15 | Rotate key | `audience:Audience \| key:uuid \| key_hash:32 bytes` |
| 16 | Replace member keys | `member:MemberId \| expected:MemberKeys \| keys:MemberKeys` |
| 17 | Rename store | `name:name` |
| 18 | Add invite share | `invite:uuid \| account:text` |
| 19 | End invite share | `invite:uuid` |
| 20 | Recover member | `member:MemberId \| expected:MemberKeys \| keys:MemberKeys \| access:Option<MemberAccess> \| device:DeviceId \| device_name:name \| circle:NewCircle`; only in an admission slot |
| 21 | Set up storage | `access:MemberAccess` |

- Tag 12 is unused.
- A role is `0` admin or `1` member.

### Creating the store

Creation occupies slot 1 (§10.3). Nobody is a member yet, so the slot carries
what it needs to check itself.

- Its slot header's author is the first admin's stable id, and its device is the
  first device. Its payload supplies the signing key, in `admin`.
- Check the slot's signature with that key, and check the store id against the
  path's.
- It records no storage access. Set up storage does, once storage exists.
- `person` and `circle` are the creator's join facts, as an admit-member's are
  a joiner's: her name, which follows the `name` rule (D2), and her private
  circle, which the entry makes before `circles`, with her as its only member.
- `circles` lists the circles the creator's first write asked for, in the order
  it asked: each is made as a Create circle entry makes it, with the creator as
  its first member, and its `key` is the circle's first key. A circle id that
  repeats, or that names a circle already made, `circle`'s among them, is
  refused.
- It is an admission slot: its clear prefix carries one box for each key the
  entry introduces, the creator's own copy of the store key and of each circle's
  first key, her private circle's among them, all routed to the creator's id and
  the `admin` pair's sealing key and in increasing `(audience, key)` order (D9).
  The slot's own body is sealed with the store key. The device decides these
  bytes when it creates the store, before any storage exists, and keeps them as
  its attempt at slot 1 (§10.3).

### Rules for each change

**Signing.** Every other entry uses the signing binding immediately before its
slot.

**Store name.** Rename-store requires an admin in the preceding state and
replaces the current name. Creation supplies the initial name (§10.3).

**Devices.** Add-device registers the slot's writing device. A replacement
retires a distinct older device of the same member. Admit-member and
recover-member register the device they name, which is never the writing
device: the first device of the member they admit (below).

**Admissions.** An approved join request becomes one admission slot (§13.2):
its entry admits the request's member with the request's pair, registers the
request's device and makes the request's circle, and its clear prefix carries
that member's key copies and their own copy of the circle's key (D9). Both
changes are an admin's, written by the device that made the invite.
Admit-member also records `person`, the name the request carried (D8), which
follows the `name` rule (D2). Recover-member records none, since the member
already has a profile.

A member's state keeps the facts of their latest admission: `person`, absent
after a recover-member, and the circle it made. Create store records the same
facts for the store's creator: her `person` and her private `circle`. The facts
are no new field of a snapshot: it carries the original creation and admissions
(D7.6), and every device rebuilds the state, the facts among it, by applying
them. They appear in no column of `coven_members`. The
app's joining write reads them as each device of the member registers (§13.2).

`NewCircle` is `circle:uuid | name:name | breaking_version:u32 | key:uuid |
key_hash:32 bytes`, the fields of Create circle, repeated verbatim from the
request (D8).

- Admit-member: the member id has never been bound, and both keys have never
  been used. Recover-member: the member is active, its current binding equals
  `expected`, and both new keys have never been used; it rebinds the member
  like replace-member-keys, and, when `access` is present, sets it as
  set-access does. A recovery keeps the member's role, existing device records
  and every circle someone else is in. It takes the member out of each live
  circle the member alone is in, which deletes that circle at this slot
  ([coven.md §13.3](coven.md#133-losing-everything)). The member's earlier
  devices are gone for good from this slot (§14.1).
- `device` has never been registered. `access` is of the kind Set up storage's
  `access` has, so an admission needs Set up storage to have applied.
- The circle's id has never been used: no circle, live or deleted, has it. The
  circle's key is introduced by the entry, with `key_hash` as its commitment,
  as Create circle introduces one.
- The prefix's copies are all routed to the entry's `member` and
  `keys.sealing`, and name every store key introduced before the slot, each
  once. A circle key copy may follow, for a circle the member belongs to.
- The prefix's own copy is routed to the entry's `member` and `keys.sealing`,
  for the entry's circle and key.
- The slot's own body is sealed with one of the store keys it copies.
- Applying it binds the pair, records the access, registers the device for the
  member and makes the circle with the member as its first and only member and
  the base its `breaking_version` gives it (below), in one transaction, and
  replaces the member's admission facts with its own. An admission whose member, pair, role,
  access and device all match the state already, with the circle there
  holding the member under that name, is satisfied and changes nothing.

**Replacing member keys.**

- The target's current binding must equal `expected`.
- Both new public keys must never have been used.
- Only this change alters an existing member's binding.
- A competing completed replacement requires a new call, not an automatic
  overwrite (§10.4, §12.3).

**Set up storage.** Its author must be an admin, and no Set up storage has
applied before it; otherwise it is refused. It records `access` as its
author's own, and `access` is the kind of access every member has from then
on. The same author recording the same credential again is satisfied and
changes nothing. Until it applies, admit-member, a recover-member's present
`access`, set-access and add-invite-share are refused: the store has no kind
of access to keep to.

**Access.** Set-access changes its author's own access, or an admin's target
member's S3 key. The named member must be active. Admit-member, a
recover-member's present `access` and set-access name access of the kind
Set up storage's `access` has, a provider account or an S3 key; the other kind
is refused. A member's access is absent until one of these, or Set up storage,
records it.

**The account that holds the store.** When Set up storage's `access` is a
provider account, that account holds the store, and the member reaching storage
through it can't be removed or move to another account: that remove-member, or
that set-access, is refused (`StoreOwner`).

**The device that keeps the store.** When Set up storage's `access` is a
computer's key, every member has that same access, and the device that wrote the
entry keeps the store ([coven.md §10.1](coven.md#101-who-may-do-what)).

- Remove-device of that device, and remove-member of its member, are refused
  (`KeepsStore`).
- An add-device with `keeps` is refused unless the signature is valid for that
  key, the store and the device the entry registers. From its slot on, that
  device keeps the store.
- An add-device whose `replaces` names the device that keeps the store, without
  `keeps`, is refused.

**Invite shares** record the provider account an invite shares the store with
(§13.2).

- Add-invite-share requires an admin whose provider account holds the store.
  `account` is 1 to 1024 bytes of text, not only spaces. Each invite id is
  recorded once: the same device recording the same open share again, with
  the account compared without case or surrounding space, is satisfied and
  changes nothing; any other entry naming a recorded id is refused.
- End-invite-share requires the device that recorded the share. Ending an
  ended share is satisfied and changes nothing.
- A share counts until its end, or until the device that recorded it is gone
  for good (§14.1).

**Removals and circles.** Remove and circle changes use the immediately preceding
state, including deleting a circle whose last member leaves.

**A circle's base.** Create-circle's `breaking_version` is the version of the
newest breaking migration its author's app had run, zero if none. The circle's
base is the later of that version and the store's version at the slot that
makes it (coven.md §15.5). The circle holds that schema version until a raise
of its own, which must name a higher one (§16.3).

**Keys.** `key` and `key_hash` name the key being introduced, and the SHA-256 of
its exact 32 bytes. Both are inside the encryption.

- Rotation changes no membership. Its author must belong to that audience.
- Remove-circle-member's key is the circle's replacement. The copies of it
  name only the members who stay, and sit in key copy slots below the entry
  (D11). Its author may be the member removed only when no other member stays,
  since the author makes the key.
- Successive rotations take effect in slot order.

**Raises and resets.**

- A raise names an earlier announcement for its audience, and a positive schema
  version.
- A reset names its reset announcement.
- Before claiming, the author verifies purpose, coverage, schema and
  authorization under §16.3, §18 and §19.4. A later reader checks the same facts.

---

## D7 Snapshots

A snapshot replaces deleted history for one audience (§16). A device that loads
it must end in exactly the state it would have reached by applying every slot
through the snapshot's coverage, and must still be able to judge every late
write against that history: its generations, its data sources, who created each
owned row, and who was a member when. So a snapshot carries both the
audience's state and the evidence old writes still need.

### Layout

A snapshot's plaintext is a header frame, its record frames in order, then an
end frame (kind 7).

The header (kind 5) is `id:SnapshotFileId | schema_version:u32 | counts:13×u64`:

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | `SnapshotFileId` | which file (D2) |
| `schema_version` | `u32` | the writing device's app schema version, the shape of the rows it holds: the audience's raised version (§18.3) or a later one reached only by additions |
| `counts` | `13×u64` | the number of records in each section below |

The slots whose changes it holds are in the sealed prefix, not the header (D9).

Each record (kind 6) is `section:u8 | record`. Sections come in order, each sorted
as shown. Empty sections emit nothing.

| Section | Record | Order |
| --- | --- | --- |
| 0 | Applied write: `id:WriteId \| slot:Slot \| timestamp:Timestamp \| read_through:u64 \| schema_version:u32` | `WriteId` |
| 1 | Synced column: `table:name \| column:name` | table, column |
| 2 | Listed row: `table:name \| key:blob` | table, key |
| 3 | Merge row: `row:RowId \| generations:map<u64, WriteId> \| cells:map<name, Cell>` | `RowId` |
| 4 | Loss: `row:RowId \| generation:u64 \| frozen:bool \| values \| cause` | identity, below |
| 5 | Past change: `change:ChangeId \| reference:Option<PastReference> \| ended:Stop` | the change's row, then its write, a change's own entry before those of its references, which go by column and foreign key |
| 6 | Creation: `row:RowId \| write:WriteId \| creator:ChangeId` | `RowId` |
| 7 | Write evidence: `tag:u8 \| record` (D7.5) | write evidence by `WriteId`, then attestations by `device` and `number`; records of one tree by their first opened leaf |
| 8 | Original admin or admission slot: `slot:Slot \| object:bytes \| applied:u8` | slot |
| 9 | Original key-copy slot: `slot:Slot \| object:bytes` | slot |
| 10 | Original announcement slot: `slot:Slot \| object:bytes` | slot |
| 11 | Last included claim: `device:DeviceId \| number:u64 \| digest:Option<32 bytes>` | device |
| 12 | Migration write: `write:WriteId \| read_through:u64 \| schema_version:u32` | `WriteId` |

`Cell` is `write:WriteId | value:ColumnValue`: the write that set a cell, and the
value it set.

### D7.1 Writes, the row list and merge records (sections 0 to 3)

These sections are the audience's state, in the shape of coven's merge records
(Appendix B.1). A row's values are its merge row's cells, and nothing else
holds them again: a 4 MiB note's value is in its merge row, not also in a record
of the rows the app sees. Those rows follow from the merge rows,
so a device works them out on loading:

- **A row shows** when its merge row is present and the device's removal rules
  don't take it out (coven.md §16.5).
- **Its values** are its cells, as written, and each column no cell sets holds
  the column's default. A column added after the row was written has no cell.
- These values can differ from what the app's tables show: when a nullable
  reference's parent is deleted, the app reads NULL, but the cell keeps the
  written parent key.

The sections:

- **No generated columns.** No section names a generated column, as no write
  does (D5.5). A device loading the snapshot computes them, and refuses a
  snapshot that names one.
- **Applied writes** (section 0) name each applied write that something in the
  snapshot reads more of than its identity: the setter of a merge row's cell,
  the write that moved it to a generation, an active lost value's setter and
  replacer, and the write of each past change (section 5), whose
  `schema_version` says what its names mean. They also name
  each device's last write through coverage, whose `read_through` and number
  later writes are checked against, and each write that the writer keeps of the
  slots that the file covers. So a snapshot's files together have the latest
  stamped write that
  [coven.md §16.7](coven.md#167-forgetting-past-changes) keeps. Their
  timestamps name their devices. `read_through` is below the containing slot,
  with own earlier writes implicit. `schema_version` is the one in the write's
  header: the write's names for tables and columns are those of that version.
- **Synced columns** (section 1) name each synced column.
- **The row list** (section 2) names, by table and key, each row that a merge row,
  a lost value, a past change or a creation of the snapshot is about. When a
  migration renamed the row's table, the writer lists the row under each name
  that such a record uses. The writer doesn't list a row that only its unsent
  writes made: the row's key would tell the audience of an edit that no slot has.
- **Merge rows** (section 3) hold each row's generations, with the write that
  moved it to each, and each cell's setting write and value.

**Checks.**

- Each applied write is in a slot from 1 to the snapshot's coverage, and is
  stamped after every write it had read: each in a slot up to its
  `read_through`, and its own device's earlier writes (§7.2).
- A write that a merge row, an active lost value or a past change names must be
  in section 0. Any other named write, of a creation, a copy's creator, a lost
  value's failed source, write evidence or a frozen lost value, is named only as
  an identity: it is covered when section 0 holds a write of its device
  numbered at or above it, since a device's writes land in number order.
  For example, Ana's write 7 that a lost value's cause names is covered by
  her write 8 in section 0, though write 7's own entry was forgotten.
- Each merge row, lost value, past change and creation is of a listed row.
- A merge row must have contiguous generations, valid transition and cell
  timestamps, no cells when deleted, and valid parent generations and audiences.
  Its references obey merge's written-parent checks.
- A present merge row has a cell for every key and reference column, and its
  key cells give its key.
- Each cell of a row that the loading device's removal rules don't reach holds
  what SQLite stores for its column (coven.md §16.5). A row removal rules took
  out keeps its cells as written, whatever the columns became since.
- A row deleted by a migration still carries its advanced even generation in
  section 3 (§18.7).

### D7.2 Lost values (section 4)

Every lost value uses section 4, whatever caused it: a cell lost concurrently, a
schema change that excluded a write, or a breaking migration that froze a removed
row's lost values (§18.7). A snapshot leaves out one kind: the lost value of a
row that removal rules take out now. The device that loads the snapshot works it
out (coven.md §16.5), and the author's record would be out of date once a later
slot changed the row's parent or rival. Appendix B.3 describes the same record as
coven keeps it locally, where those values are too.

| Field | Type | Meaning |
| --- | --- | --- |
| `row` | `RowId` | the row |
| `generation` | `u64` | which generation the value belongs to (below) |
| `frozen` | `bool` | whether the values are kept outside the merge (below) |
| `values` | `0 \| column:name \| cell:Cell` or `1 \| cells:map<name, Cell>` | one cell, or a whole row |
| `cause` | below | what replaced or dropped the values |

**Values.** All values are as written, without foreign-key null substitution.
Dismissed cells are absent, and a dismissal that empties a row removes its
record.

**Causes.**

| Bytes | Cause | Values |
| --- | --- | --- |
| `0 \| replacing:WriteId` | replaced by a write that hadn't read it (§8.2) | a cell |
| `1 \| rules:set<Rule>` | taken out by removal rules (§8.4), and frozen in a snapshot | a row |
| `2 \| write:WriteId \| version:u32` | excluded by a schema change (§18.6) | a row |
| `3 \| write:WriteId \| sources:[ChangeId]` | a dependent row change (§9.5) | |
| `4 \| write:WriteId \| reason` | an unauthorized row change (§9.6) | |

- **Schema-excluded (2).** `write` is the excluded write, or the migration write
  that deleted a hidden row through its generation. The version is positive and
  at most the snapshot's schema version. Excluded-write values name that write
  as setter; a migration-deleted row keeps each original setter. The identity
  remains even for an excluded deletion with no old values.
- **Dependent (3).** `sources` lists the write's failed sources in role order,
  repeats retained: the generation source, the replaced setters, and additional
  execution sources, each naming the lost value's key and audience. Then come
  the foreign-key causes, which are changes of the lost value's own write (§9.6).
- **Unauthorized (4).** `reason` is `0 | owner:MemberId` for a change of that
  member's owned row, `1` for a foreign-key effect not derived exactly from
  authorized changes, or `2` for a change of an admin table's row by an author
  who wasn't an admin just before the write's slot.
- Resets create no lost-value records (§19.4).

**Generations.**

- A cell's generation is its incarnation. A removed row's is its generation when
  captured. Both are positive and odd.
- A removed row's cells and rules are nonempty.
- An excluded row keeps the generation of its row change. Inserts and updates
  keep their new scalar values; deletes keep their old scalar values. Like every
  frozen value (D5.6), they have empty parent maps.
- Dependent and unauthorized values name their own write as setter and have
  empty parent maps. The identity remains for a delete with no old values.

**Frozen.** `frozen` is true for schema-excluded, dependent and unauthorized
rows, and for lost values frozen by a breaking migration.

- Active lost values follow merge and removal rules; frozen ones don't.
- All frozen values have empty parent maps, whatever froze them. They keep their
  written scalar values and names independently of the current schema.
- A frozen value has no link to its file either: a loader reads the file's id
  from the value (coven.md §17.2).
- Dropping a table or column freezes its affected pending lost values, with their
  original cause, names and setters. A row's lost value keeps its whole value
  map. Freezing doesn't require current schema columns (§18.7).

**Checks.**

- Active cell lost values must have valid incarnations, and replacing writes
  that hadn't read their setters (§8.2). There is at most one per row, column and
  setter.
- A decoder refuses a snapshot with an active removed-row lost value.
- Frozen lost values need no live cells or current schema columns.

**Identity and order.** Section 4 is sorted by each record's identity: its row,
generation, values identity, frozen flag, cause tag, then the write id of a
schema, dependency or unauthorized lost value when present.

- A values identity is `0 | column:name | setter:WriteId` for a cell, or
  `1 | setters:map<name, WriteId>` for a row.
- Columns and maps compare logically, as in D2: by their values, not their
  encoded bytes.
- Duplicate identities are refused.

**Rules.** A `Rule` names one removal rule:

| Bytes | Rule |
| --- | --- |
| `0 \| ForeignKey` | a foreign key |
| `1 \| check:text` | a CHECK: `check` is its declared name, or, when unnamed, its full schema expression with outer ASCII whitespace removed |
| `2 \| entry:Slot` | a deleted circle, with the entry that deleted it |
| `3` | another audience's row |
| `4 \| Unique` | a unique constraint |
| `5 \| column:name` | a generated column that the row's values fail (coven.md §9.3) |
| `6 \| index:name` | an index that fails with an SQL error on the row's values (coven.md §9.3) |

- Rules order by tag, then by the foreign-key identity, CHECK text, entry id,
  unique identity, column name or index name.
- CHECK expression text keeps quoting, comments and internal whitespace. It is
  never SQLite's abbreviated failure token. For example, `"n">0` and `"n"<10`
  stay distinct rule names in a lost value (Appendix B.5).
- Rules use this one representation in SQLite metadata and in snapshot lost
  values. There is no abbreviated-name decoding form.
- Another audience's row names no winner, and imposes no order on which circle
  can win.
- Deleted-circle and other-audience rules require a circle.
- A deleted-circle rule names the entry that deleted it, at or below the
  snapshot's covered slot. A delete-circle entry has no companion write or row
  list (D6).

### D7.3 Past changes (section 5)

A late write can depend on a change that the snapshot already judged (§9.5). For
most changes the merge rows answer that: a change that sets a cell of its row, or
supplies the row's generation, was accepted, and the row names it. Section 5 has
the accepted changes that hold nothing of their row any more, as long as a write
can still name them
([coven.md §16.7](coven.md#167-forgetting-past-changes)). A change that wasn't
accepted is in neither, so a source that is in neither doesn't count.

*Example.* Ana edits note 42's 16 KiB body a hundred times. The snapshot holds
the body once, in the note's merge row (D7.1), which names her last edit. Each of
the other 99 has an entry of about 60 bytes until each device has written past it:
her write, the note's row and the slot of the edit that replaced it. No record
says what the 99 bodies were.

**Layout.** One record per entry:

| Field | Meaning |
| --- | --- |
| `change` | the change's `ChangeId`: its write, and its row as the write named it |
| `reference` | absent for the entry of the change itself; otherwise one reference that it wrote and the row no longer shows, below |
| `ended` | the change's `Stop`, below: where it stopped holding anything of its row, or where the row stopped showing the reference |

| Stop | Meaning |
| --- | --- |
| `0 \| slot:Slot` | at that slot, at or below the snapshot's coverage |
| `1` | pending: in the own state of the device that wrote the snapshot, before a raise gave that state a slot ([coven.md §18.5](coven.md#185-the-migrating-devices-own-queue)) |

Two kinds of snapshot can hold a pending stop: one prepared for a raise, and the
output of a device's own rebuild, which is never stored. Loading a raise's
snapshot turns each into the raise's slot. A loader refuses any other snapshot
that holds one. A file check reads no stop (coven.md §17.10), so it names the
files of a raise's snapshot before the raise lands or after another won.

**References.** A receiver recomputes a write's foreign-key actions from what the
row referenced when the write was made (§9.6). So an entry of a reference keeps
what the change wrote:

```
PastReference = column:name | foreign_key:ForeignKey | incarnation:u64
              | value:Value | parent:Option<Parent>
```

| Field | Meaning |
| --- | --- |
| `column`, `foreign_key` | the column and one foreign key that includes it, as the schema of the change's write names them |
| `incarnation` | the generation of the row that the change wrote it in, which is odd |
| `value` | the value it wrote in the column |
| `parent` | the parent it named through that key, if it named one |

- A column in two foreign keys has an entry for each.
- A change can have entries for its references while it still holds another cell
  of the row, and then has none of its own.
- A migration that drops a column or a foreign key makes such entries, since the
  rows can't show the reference afterwards.
- No other value is kept: no judgement reads one.

**Rules.**

- An entry's names are those of its write's schema version, which section 0 gives.
  No migration renames them.
- A change has at most one entry of its own, and it holds nothing of its row.
- A decoder refuses an entry whose slot is above the coverage, whose column isn't
  one of its foreign key's, or whose incarnation is even.
- Dismissing a lost value changes no entry.
- A loader replaces the audience's entries with the snapshot's. Folding the
  device's own queue over them then makes the entries of the unsent writes
  (coven.md §16.5).

**Edge cases.**

- A dependent change's original generation, operation, column names and values,
  even an empty-valued delete, are kept in its frozen lost value (D7.2). Its
  dependency cause names failed sources in generation-then-setter role order,
  keeping repeated ids.
- A later reader, conversion, lost-value dismissal or snapshot reload can't make
  a change count that was dropped.
- A successor snapshot has the entries that its writer still has. Physical
  deletion of slots follows §16.6.

### D7.4 Creations (section 6)

An owned row's owner is the member whose write created it first (§9.6), and that
must survive deletion and reloads. Section 6 holds each row's selected creation.

- `write` is the generation-zero insert with the lowest slot, then the lowest
  write number.
- `creator` is the creation it names: `write` and `row` themselves, unless that
  insert copied the row from another audience (D5.7).
- `creator` has the row's key, and names its table as its own write did, before
  any later rename. It is in another audience exactly when `write` copied it.
- Section 6 holds a row whenever any write has created it, through deletion,
  removal and dismissal.
- A loader replaces the audience's creations with these.

### D7.5 Write evidence (section 7)

A snapshot carries only one audience's rows, but owner checks need proof of who
wrote them. Carol's snapshot can't simply claim that Ana created an owned row:
it must carry signed evidence. Section 7 lets the snapshot prove authorship
without the writes' parts.

The snapshot's own signer gets no exception. Ana's signature on her snapshot
proves nothing about her rows to a device that loads a later snapshot from Dan.
So Ana's snapshot carries evidence for her own rows too: Dan's device keeps that
evidence, and his snapshot carries it
([coven.md §9.6](coven.md#96-owner-and-admin-tables)).

**What it holds.** For every creation of an `owner_only()` row, and every cell
of a present owned row, section 7 holds an opening that proves it, and the
header of each migration write that such an opening needs. Each record starts
with its tag:

| Tag | Record |
| --- | --- |
| 0 | write evidence: a write's signed header, with openings of its leaves |
| 1 | attestation: openings of what the signer of a schema raise attested |

**Write evidence** is:

```
write:WriteId | prefix:bytes | header:bytes | roots:[32 bytes]
  | header_signature:64 bytes | proof:Multiproof
```

| Field | Meaning |
| --- | --- |
| `write` | the write |
| `prefix` | the write object's exact cleartext `kind \| version \| prefix` |
| `header` | its sealed header chunk, with its length field |
| `roots`, `header_signature` | the D9 header tail |
| `proof` | a multiproof, below |

**The proof** opens, in this audience's part, each needed creation leaf and each
leaf of a cell the row still shows from that write, and nothing else (D11):

```
Multiproof = leaves:u64 | opened:[index:u64 | leaf:bytes] | hidden:[32 bytes]
```

- `opened` is in increasing index order.
- `hidden` has one root for each maximal subtree with no opened leaf, left to
  right.
- An overwritten value is never opened, and its subtree's hash stands in for
  it, unless it belongs to a converted change that a claim is read from.
- A migration write sets no leaves. Its evidence has an empty proof, and its
  authenticated header's disposition shows that it is one. That header proves
  no claim of the write: an attested leaf does (below).

*Example.* Ana's write 3's part has four leaves (D11): note 42's title, its step,
the tag's delete, and its step. To prove the title alone: `leaves` is 4,
`opened` holds leaf 0, and `hidden` holds leaf 1's hash and the hash of the
subtree over leaves 2 and 3.

**A converted late write.** The app's converters change a late write in an old
shape as each device receives it (coven.md §18.6), so a row can show a value
that its author never signed. The snapshot proves such a value from what the
converters read: it opens every creation and cell leaf of the row's change, and
the leaf on each side of them, so that a loader sees that none of the change's
leaves is missing
([`claimed_run_is_whole`](proofs/merge/CovenMerge/OwnerSnapshotAuthors.lean)).
The loader converts those leaves with the same converters. It does not know
which raise judged the write, so it accepts the value they give up to any
breaking step they reach from the write's version, read through the renames
after that step. A converter's failure refuses the snapshot, with that error,
only when nothing else proves the claim.

**A large opening.** One record's proof has at most 32,768 opened leaves and
hidden hashes together, and at most 4 MiB of them, unless it opens one leaf. A
tree with more to open gets several records, each a multiproof of that tree.

**Attestations.** A raise's signer states what no write signed
([coven.md §9.6](coven.md#96-owner-and-admin-tables)). Ana's app version 2
declares notes `owner_only()`. Before it, any member could change a note, and a
device that loaded an older snapshot holds no evidence of who made each one.
The signer of the raise that declares the owners attests them. A migration write
signs no leaves either, so what a migration did to a table that had owners is
the signer's statement too. The raise's snapshot hashes a tree with one
*attested leaf* for each of:

- each creation and each present cell of the tables that the raise gives owners;
- each creation and each present cell, of a table that had owners before the
  raise, that names a migration write of the signer's device and that no
  attestation of an earlier applied raise proves.

```
AttestedLeaf = write:WriteId | leaf:D11 leaf
```

The signer finds the second kind by the write that each one names. A raise can
carry several migration writes: after a second breaking migration before it
(coven.md §18.5), the cells that the second one left still name the first. A
raise with no claim of either kind attests nothing. Nobody attests a deleted
row's generations or who set a value in an admins' table: a loader checks
neither.

- `write` is the write that created the row or set the cell.
- `leaf` is D11's creation leaf, or a cell leaf of kind 1 whose generation is
  the row's, with its table and column named as the raise's schema version names
  them.
- The tree is D11's, keyed with the authorship key of the audience key that
  seals the raise's snapshot. Its root is the announcement's `attests` (D9).

An attestation record is
`snapshot:SnapshotFileId | key:KeyId | proof:Multiproof`:

| Field | Meaning |
| --- | --- |
| `snapshot` | the raise's snapshot, in this audience |
| `key` | the audience key that hashes the leaves |
| `proof` | a multiproof that opens the attested leaves this snapshot needs |

A rebuild's snapshot (coven.md §18.3) attests the same way. Nothing announces
it: the device that writes it loads it itself, and takes the root from its own
capture. The device doesn't keep that attestation, since the raise that follows attests
the same claims again.

**Loading.**

For write evidence:

1. Open the header with the store key its prefix names.
2. Verify the header signature with the signing key of the write device's owner,
   as of the header's `read_through`.
3. Check `proof` against the root of this audience's part.

For an attestation:

1. Find the raise announcement of `snapshot` that has `attests`. An applied
   raise entry must name it, unless `snapshot` is the snapshot being loaded.
   When `snapshot` is announced more than once, the announcement an applied
   raise names counts.
2. Check `proof` against `attests` with the audience key `key`.

A leaf's position follows from the tree size its proof claims, `leaves`, and the
root does not fix that size. So the records that open one tree, a write's part
or a raise's attestation, must claim one size, and then their opened leaves keep
the signed tree's order, neighbours and ends
([`claimed_run_is_whole`](proofs/merge/CovenMerge/OwnerSnapshotAuthors.lean)).

A key not yet held waits, and any other failure refuses the snapshot. Then every
creation and present cell the snapshot holds in an owned table must be read, at
the row, incarnation, column and value it claims, from opened leaves of one of
these:

- its write's evidence, when the write's header doesn't say that it is a
  migration write;
- an attestation whose raise gave the table its owners;
- an attestation of a raise before which the table had owners, when the claim
  names a migration write of the device that signed the raise: the `device` of the
  attestation's `SnapshotFileId`. The write's evidence, with its header, shows that
  it is a migration write. The migration writes of D7.8 don't: they are the
  snapshot signer's word alone, and a circle's snapshot lists none.

A leaf that names the claim shows it, and so do the leaves of a whole change
that the app's converters make it from. A leaf names tables and columns, its
references' included, as its write or raise did, and a loader reads them through
later renames. A raise gave a table its owners when the table had none at the
version the audience had reached by the raise snapshot's coverage, and has them
at the version the raise selects. A table had owners before a raise when it had
them at the version reached by that coverage. The app's migrations show which
(coven.md §18.1). A table needs evidence only in a snapshot at or after
the version that gave it owners.

So a snapshot can't name a member as an owned row's creator or setter without
that member's signature on what the claim is read from, or the statement of a
raise's signer about the tables that raise gave owners or about its own
migration writes
([`owner_true`, `migration_claim_attested`](proofs/merge/CovenMerge/OwnerSnapshotAuthors.lean)).

**What a device keeps.** For a part it held whole, a device keeps what each leaf
is that a snapshot can need: a creation or a cell of a row in a table that has
owners. It keeps the part's leaf hashes, which the proof needs, as long as it
keeps one such leaf, and the write's header evidence as long as it keeps a leaf
or an opening of one of its parts, its own writes' included. A cell's leaf goes
when its change stops holding anything of the row, and a creation's when section
5 doesn't list it. A write of tables without owners leaves no evidence. For a
part that a loaded snapshot proved it keeps the openings, and for a part the
app's converters change it keeps each leaf it received, until no leaf of the
part can be needed. A migration write has no leaves, and a device keeps its
header only while a claim of it can need one (coven.md §16.7). It keeps the
openings of each applied raise's attestation that it loads from a snapshot. Its
own later snapshot reuses them, so it can carry evidence for parts it never held
and for rows written before their table had owners. A load replaces the openings
the device kept of each write's part it has evidence for, and the audience's
attestations, with the snapshot's.

### D7.6 Original slots (sections 8 to 10)

A device that loads the store snapshot must still check old signatures and know
which keys reached whom. So the store snapshot keeps the signed slots
themselves, not a summary.

- Sections 8 to 10 occur only in the store snapshot.
- They keep the original signed admin, admission and key-copy slots through
  coverage, including creation, and the announcement slots their writer
  accepted and still keeps; section 8 holds admin slots and admissions. Verify
  each object using its original slot path.
- A record of section 8 ends with a byte that says whether the entry took
  effect: 1 when it did, and 0 when the devices refused it or it changed
  nothing. A reader refuses any other byte. A reader takes the answer of a raise
  or a reset from the byte. The reader works out the answer of each other entry
  from the slots before that entry, and an answer that differs from the byte is
  damage
  ([§16.8](coven.md#168-forgetting-announcements)).
- A refused announcement is in none of them. No rule reads one again
  ([§16.1](coven.md#161-what-a-snapshot-holds)). Nor is one its writer forgot:
  section 10 holds those an applied raise or reset names, each audience's
  newest and those newer than its newest ordinary one, those at its greatest
  coverage, and those at or after the floor's `first` or named by a journaled
  floor write ([§16.8](coven.md#168-forgetting-announcements)).
- These records preserve historical bindings, key introductions, exposure and
  announcements. Admin state is derived from them in order; retained later slots
  supply newer bindings.

### D7.7 Last included claims (section 11)

A device settles a claim whose slot was deleted from this section (§5.3); which
claims count is [§16.1's](coven.md#161-what-a-snapshot-holds).

- It occurs in every snapshot, once per device known through its coverage.
- It records that device's last claim: the greatest claim number among the
  covered slots, and the SHA-256 of that slot's complete bytes. When two covered
  slots hold the same number, the later slot's digest is kept; that can happen
  only when two copies share a device id (§19.3). A device with no such claim
  has number zero and no digest.
- Authenticate the snapshot before using these numbers. They establish that
  claims were included, not that their effects survived.

### D7.8 Migration writes (section 12)

A write that a device makes after a migration, before a raise reaches the
audience, had read the audience only through that migration
([coven.md §18.5](coven.md#185-the-migrating-devices-own-queue)). A device that
judges the write needs the migration write's `read_through` and version, long
after the entry of the migration write in section 0 was forgotten.

*Example.* Ben's migration write 8 had read through slot 20 at version 2. His
write 12 lands with `read_through` 40, and Garden is still at version 1. Carol's
new phone starts from a store snapshot that covers slot 45. Section 12 lists
write 8, so her phone knows that write 12 had read Garden through slot 20.

- Only a store snapshot has records here. It lists every migration write in the
  slots it covers, one for each breaking migration of each device, and none is
  forgotten.
- A circle's snapshot has none: a device loads it beside the store.
- `read_through` is below the snapshot's coverage. One device's records rise in
  `read_through` and `schema_version` with their numbers, or stay equal: its reads
  and its app never go back.

### D7.9 Edge cases

**Audiences and coverage.**

- Rows and the plaintext header have the prefix's audience.
- Every named published write and source has a containing slot at or below
  coverage: its own entry in section 0, or a later write of its device there
  (D7.1).
- The consumed prefix includes cut-off and reset-ignored writes; their verdicts
  remain.
- Reset eligibility uses `read_through`.
- Passing unreadable circle parts doesn't prove they were loaded. Rejoining
  reloads them (§15.7).

**What the decoder refuses.** Incorrect order, duplicate identities, and
mismatched counts, audiences or coverage. End of file without the end frame is
truncation, and nothing may follow the end frame.

**Nothing local.** No local row ids, upload queues, operation journals or local
paths occur in a snapshot. Loading leaves these local obligations intact.

---

<a id="d8-small-frames"></a>

## D8 Floor and join frames

### The floor body (kind 12)

Old slots are deleted once snapshots cover them (§16.6). The floor records what
was deleted and where to start instead: the first kept slot, and the newest
applicable snapshot of each audience that holds a part or has one
([§16.4](coven.md#164-the-floor)). Its large part is the *body*, at
`<store>/floors/<device>/<n>`; the *pointer* at `<store>/floor` names the newest
body (below).

```
author     DeviceId
at         u64
first      Slot
snapshots  [announcement:Slot]
```

| Field | Rule |
| --- | --- |
| `author` | the device that signed the floor |
| `at` | the signer's applied slot. It covers all named announcements. Verify the signer against the membership at that slot (D9). |
| `first` | the first kept slot; must equal the clear prefix's `first` (D9) |
| `snapshots` | the slot of each named snapshot's announcement, in audience order, store first |

- Every named snapshot covers at least `first - 1`. Different audiences may have
  different coverages.

**The body.** The floor's encrypted body starts with this frame. Then it carries
each named announcement slot as a kind-6 frame, `slot:Slot | object:bytes`.

- Each announcement occurs once, in header order, followed by the kind-7 end
  frame.
- There is no total-size bound. Individual frames keep D1's bounds.

*Example.* From §16.4: the store's snapshot covers 560 and Gifts' covers 520,
with `first` at 501. Say they were announced at slots 562 and 523, and Carol's
laptop writes the floor having applied through 570. Then `author` is Carol's
laptop, `at` is 570, `first` is 501, and `snapshots` is `[562, 523]`: store
first. Both snapshots cover at least 500. The body carries slot 562's object,
then slot 523's, then the end frame.

**Numbering it.** Retention creates each body once, at the next number of the
writing device's own, then replaces the pointer before deleting slots below
`first`. A body is never replaced; a device deletes its own once the pointer
names another. Conflicts reread the floor, and can't move it backward (§16.6).

D9 gives the body's sealed envelope, which also carries the original key copies
a new device needs.

### The floor pointer header (kind 19)

The pointer is the small record at `<store>/floor` that names the newest body.
Its encrypted part is this frame:

```
author     DeviceId
at         u64
```

| Field | Rule |
| --- | --- |
| `author` | the device that signed the pointer |
| `at` | the signer's applied slot; it covers the body's named announcements. Verify the signer against the membership at that slot (D9). |

The pointer's clear prefix (D9) names the body's writer, number and digest, and
carries `first`. *Example.* Carol's laptop writes body 7 and replaces the
pointer: the prefix names her device and number 7 with the body's digest, and
the header names her device and `at` 570. Replacing the pointer is one
request, conditional on the revision she read.

### The join request (kind 9)

Dan's phone asks to join by writing a join request (§13.2), and Ana's new
laptop asks to be paired with one of the same layout. It is
`invite:uuid | member:MemberId | keys:MemberKeys | device:DeviceId |
device_name:name | joiner:Joiner`:

```
invite       uuid
member       MemberId
keys         MemberKeys
device       DeviceId
device_name  name
joiner       u8, then a name for a new person, then the circle for either
             kind of invite
```

`JoiningCircle` is `circle:uuid | name:name | breaking_version:u32 | key:uuid |
key_hash:32 bytes | copy:CopyBox`: the circle an admission makes for the person
(D6), with the circle key's one copy. The joining phone makes the circle and
its key with the request, with `breaking_version` the version of its app's
newest breaking migration, and seals the key to its own new sealing key as an
own copy (D9, D11); the key is kept nowhere else. The copy's audience is the
circle and its key id is `key`, or the request is refused.

- `invite` is the invite's or the pairing's id, which names the request's
  path (D10).
- Verify its supplied signing key: the request is signed with the key it
  carries.
- Require the invite's or pairing's fixed member id.
- `keys` is the joiner's new pair, which an invite's approval binds to the
  member. A pairing's is the new device's pair for its handover alone, which
  nothing binds: approval seals the handover to its `sealing` key.
- `device` is the joining installation's own id, fixed when the join begins.
  An invite's approval registers it (D6); a paired device registers it itself,
  with its own add-device entry.
- `joiner` says who asks. Tag 0 is a member's new keys: the member already has a
  profile, so the request carries no name, only the circle that replaces the
  private one they can no longer read. Tag 1 is a new person, followed by the
  name they typed, which the admin sees with the request and the admission
  records for the app's joining write, and then their circle (§13.2). Tag 2 is the member's own
  new device, asking to be paired, with no name and no circle. Any other tag is
  refused. The invite's `admits` fixes whether a request may carry tag 0 or tag
  1, and a pairing takes tag 2 alone; the device that made it refuses any other.

### A pairing's handover (kind 41)

When Ana approves her laptop's request, her phone puts the handover in the
request's place: the same path, created once (§13.2). It carries her member's
private pair, so it is sealed to the request's sealing key alone, in an
anonymous box (D11). It is one box with no chunks or final signature: the box
authenticates every byte, and the pair it carries proves nothing until the
laptop's loading checks it against history. It is
`kind:u8 | version:u16 | ephemeral:32 bytes | nonce:24 bytes | ciphertext |
tag:16 bytes`:

```
kind         41
version      u16, the format version
ephemeral    32 bytes, the box's fresh X25519 public key
nonce        24 bytes, random
ciphertext   the sealed plaintext, as long as it
tag          16 bytes
```

The plaintext is `member:MemberId | member_keys:bytes`: the member whose pair
it is, and the pair as D13's restore code holds it, `CVMK 01 | signing seed:32
bytes | sealing secret:32 bytes`. A handover is 164 bytes.

- Open it with the private half of the request's `sealing` key, which only the
  asking device holds.
- Require `member` to be the pairing's member. A pair that isn't that member's
  current one fails the new device's restore (§13.1).
- The bytes are fixed when the approving write seals them. A retry of the
  create repeats them, and an occupied path must hold exactly these bytes.
- It goes when the pairing ends: the marker of its end replaces it (below), or
  a gone device's marker sweep deletes it.

### An ended invite's marker (kind 37)

When an invite or a pairing ends, the device that made it puts a marker in its
request's place (§13.2): the same path, created once. It replaces the request,
or a pairing's handover. It is the only object at a join request's path that is
neither a request nor a handover. Like the location marker and a gone
device's marker (below), it isn't sealed: it holds no secret. It is eleven
bytes, `kind:u8 | format:u16 | kept_until:u64`:

```
kind         37
format       u16, the format version
kept_until   u64, seconds since the Unix epoch
```

- `kept_until` is when the marker may be deleted: a week after the invite's or
  the pairing's expiry.
- A joining or pairing device that finds a marker at its request's path, when
  sending or when checking for its request, ends its join or pairing as
  declined.
- *Example.* An invite expiring at 1,700,000,000 leaves
  `25 0001 00000000655D2B80`: 1,700,604,800 is a week later.

### A gone device's marker (kind 40)

When an admin's device applies the entry that stops another device for good,
it creates that device's gone marker, once, at
`<store>/join-requests/<device>/gone`, and then deletes the requests, handovers
and ended invites' markers beside it (§13.2). It is three bytes, `kind:u8 | format:u16`,
and holds nothing else: its path says which device is gone.

```
kind         40
format       u16, the format version
```

- It is never deleted. A request can be sent to the gone device at any time,
  and no device will ever answer it.
- A joining or pairing device checks for it before sending its request, and
  while its request waits. Finding it before sending, it sends nothing; finding
  it beside its waiting request, it deletes the request. Either way its join or
  pairing ends as declined.
- *Example.* Every gone device's marker is `28 0001`.

---

## D9 Sealed objects

Everything coven stores, except files, markers and a pairing's handover (D8),
is wrapped the same way. The provider
must see only what it needs to route and frame an object. Members must be able to
check who wrote it before trusting any of it. And a retry must produce the same
bytes. This section gives that wrapping, the *envelope*, and the slot, inner
write, floor and key formats built on it.

### The envelope

Stored objects use `kind:u8 | version:u16 | prefix | chunks | signature`, except
D12 files. Inner writes use the same framing but are not separate storage
objects.

| Kind | Object | Prefix |
| --- | --- | --- |
| 32 | Inner write | `header_key:uuid \| part_keys:[uuid]` |
| 33 | Sequence slot | `slot_kind:u8 \| key:uuid \| copy:Option<CopyBox>`, or for an admission `slot_kind:u8 \| key:uuid \| copies:[CopyBox] \| own:Option<CopyBox>` |
| 34 | Snapshot | `audience:Audience \| key:uuid \| after:u64 \| through:u64 \| purpose:Purpose` |
| 36 | Join request | empty |
| 39 | Floor | `key:uuid \| first:Slot \| copies:[slot:Slot \| object:bytes]` |

- The kind, version and prefix are in the clear.
- The chunks hold the encrypted plaintext (below).
- The signature authenticates everything before it (below).

**`Purpose`** says why a snapshot was taken (§16.3):

| Value | Purpose |
| --- | --- |
| `0` | ordinary |
| `1 \| version:u32` | a schema raise. The version is positive and equals the snapshot's schema. |
| `2` | a reset |

The raise or reset admin entry names the exact announcement whose prepared state
it activates (D6).

### Sequence slots (kind 33)

Every slot has the same envelope, whatever it holds.

**The prefix.**

| Field | Rule |
| --- | --- |
| `slot_kind` | `0` admin, `1` writes, `2` key copy, `3` snapshot announcement, `4` admission |
| `key` | names the store key that seals the slot's body. A prerequisite copy's body uses an accepted store key (§12.1). |
| `copy` | present exactly for kind 2 (below); kinds 0, 1 and 3 write it absent |
| `copies` | kind 4 only, in place of `copy`: one or more boxes, all to one recipient and sealing key (below) |

**The slot header.** Every slot starts its encrypted body with a kind-14 header,
`device:DeviceId | claim:u64 | author:MemberId | after:u64`:

| Field | Type | Rule |
| --- | --- | --- |
| `device` | `DeviceId` | the claiming device |
| `claim` | `u64` | positive; from the device's one counter for all slot kinds (§5.1). Retries of that claim keep its number. It is independent of inner write numbers. |
| `author` | `MemberId` | the device's member |
| `after` | `u64` | exactly the slot's number minus one |

Every member can read the device and claim number; the provider can't.

**Signing.**

- Admin, admission, copy and announcement slots use the device owner's
  preceding current key. Creation supplies it in its D6 payload.
- Registration uses the new device's existing member key.
- A writes slot uses the signing credential its inner writes share, resolved from
  their authored views. Check that historical signature before consuming a batch
  cut off by an earlier retirement or replacement (§14.1).

**The body.** After the header, the plaintext body is:

| Slot kind | Body |
| --- | --- |
| admin | one D6 frame |
| admission | one D6 frame: admit-member, recover-member or create-store, and no other |
| writes | `count:u64`, at least 1, then `length:u64 \| inner write` for each queued write, the length positive and within the body: in strictly increasing write-number order, all by the header's device, with no omitted unconfirmed predecessor |
| key copy | one empty kind-16 frame |
| announcement | one kind-15 frame: `audience:Audience \| covers:u64 \| breaking_version:u32 \| content` (below) |

**Announcements.**

- The coverage is positive and below the announcement's own slot.
- `breaking_version` is the version of the newest breaking migration the body
  went through, zero if none. Applying the announcement refuses one above the
  version its audience had reached by the coverage: its latest raise's, or
  before any raise its base, zero for the store and for a circle the one the
  slot that made it gave it (coven.md §15.5). A raise's announcement may name
  up to the version it raises to (§16.3).
- `content` starts with one byte that says the snapshot's purpose:

  | Byte | Purpose | Then |
  | --- | --- | --- |
  | 0 | ordinary | `files:[SnapshotFile]`, at least one |
  | 1 | raise | `version:u32 \| file:SnapshotFile \| attests:Option<32 bytes>` |
  | 2 | reset | `file:SnapshotFile` |

- A `SnapshotFile` is `device:DeviceId | number:u64 | after:u64 | through:u64 |
  key:KeyId | size:u64 | rows:u64 | digest:32 bytes`. With the announcement's
  audience, `device` and `number` name the file's D10 path. The file covers the
  slots after `after` through `through`, and `after` is below `through`. `rows`
  is how many rows the file lists (D7.1), and `size` its length in bytes, which
  is positive. `digest` is the SHA-256 of the complete file.
- An ordinary announcement's files are in the order of (`through`, `after`,
  `device`, `number`), and no two have the same device and number. Their sizes
  together fit in a `u64`. A raise's or a reset's file is the announcing
  device's, with `after` 0 and `through` the coverage.
- Applying the announcement refuses files that leave out a slot from 1 through
  the coverage, or cover a slot past it. It refuses an ordinary one with a file
  that is neither in the audience's newest usable announcement, equal in each
  field, nor the announcing device's own with `through` at or past the
  audience's last raise or reset entry (coven.md §16.2).
- `attests` is the root of what a raise's signer attests (D7.5). Only a raise's
  announcement has one, and only when the signer attests some claim.
- Applying the announcement uses only these signed fields. A reader that loads a
  file checks it against the digest and the size, and checks its prefix against
  the announced audience, slots and key. An ordinary announcement can name the
  file of a raise or a reset. The reader refuses it unless the audience's last
  raise or reset entry through the coverage names that file. A raise's or a
  reset's announcement refuses a file whose prefix has another purpose.

**Chunking.**

- A writes slot's body streams across 64-KiB chunks. There is no enclosing
  bounded collection or frame. Check every length before allocation, and stream
  each inner write.
- Every other slot holds its two frames in one chunk, subject to D2's
  complete-slot limit.
- A completed create includes all uploaded parts. A partial slot is never visible
  (§20.6).

#### Example: slot 41

Slot 41 is the writes slot Ana won in §5.1. Say it carries two of her queued
writes, 9 and 10, under her phone's claim number 15. At
`5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41`:

```
Clear prefix
  21                        kind 33: sequence slot
  0001                      version 1
  01                        slot_kind: writes
  <16 bytes>                key: the id of the store key sealing the body
  00                        copy: absent

Chunks, streamed; their plaintext:
  0E 0001 00000028          slot header frame: kind 14, 40-byte payload
    0000000000001092        device: Ana's phone, 4242
    000000000000000F        claim: 15
    <16 bytes>              author: Ana's MemberId
    0000000000000028        after: 40
  0000000000000002          count: two inner writes
  <u64> <inner write 9>     length, then the sealed inner write (kind 32)
  <u64> <inner write 10>

Signature
  <64 bytes>                Ed25519 by Ana's signing key, over the path and every byte above
```

Ben's attempt at slot 41 has his own header and writes, so its bytes differ; the
provider stores only one. If Ana's reply is lost, her journal holds these exact
bytes, and the content-bound nonces (D11) let a retry reproduce them byte for
byte. If she had lost and claimed slot 42 instead, only this outer envelope
would change: inner writes 9 and 10 keep every byte.

### Key copies

A key copy seals an audience key to one member (§12.1). Its routing must be
readable before the recipient holds any key, so Dan can find his copy. So the
box sits in the slot's clear prefix: a key-copy slot's one box, whose body is
only an acknowledgement, or each of an admission's boxes, beside the entry
that admits their recipient. An admission's last box, `own`, is the recipient's
copy of the circle the entry makes: the copy the join request carried, verbatim.
The prefix holds a flag byte, 1 with `own` after it, 0 for a creation, whose
circles' copies are among its other boxes.

`CopyBox` is:

```
audience:Audience | key:uuid | member:MemberId | sealing:SealingKey |
ephemeral:32 bytes | nonce:24 bytes | ciphertext:bytes | tag:16 bytes
```

| Field | Meaning |
| --- | --- |
| `audience` | whose key is copied |
| `key` | the copied key's id (not the slot prefix's `key`, which names the store key sealing the body) |
| `member` | the recipient |
| `sealing` | the exact sealing key it is sealed to |
| `ephemeral`, `nonce`, `ciphertext`, `tag` | the anonymous box (D11). The ciphertext is 48 bytes for a store key, or 64 for a circle key. |

- The box is the only encryption around the copied key. It is sealed to its
  recipient alone; no store key wraps it. The slot's `key` seals only the body,
  the acknowledgement.
- The kind and routing stay in the clear. The anonymous box and the slot's final
  signature authenticate them.
- The box may be opened tentatively before the store key is held. But
  membership, introduction and slot signatures must verify before anything is
  applied.
- A box routed to a pair the reader holds opens only at its original slot's
  path. One that doesn't open makes that slot damaged, wherever the reader found
  the copy: in the sequence, the floor's `copies` or a store snapshot. It is
  never a local failure, since the reader's own keys are what it was sealed to.
- The box's context uses the slot prefix through `sealing`, leaving out the
  ephemeral key and ciphertext. D11 adds the ephemeral key separately. In an
  admission, the prefix in that context is the slot's kind, version,
  `slot_kind`, `key`, the box's index in `copies` as a `u32`, and its routing.
- An admission's boxes are in increasing order of `(audience, key)`, with no
  duplicates. An admitted member's `own` follows them, goes to the same member
  and sealing key, and holds a circle's key; its context is the own copy's
  (D11), not a slot's, so it is no box of an index. The slot that creates the
  store has no `own`.
- The slot that creates the store is an admission by this layout. Its boxes
  are the creator's, routed to the author and the entry's `admin` sealing key,
  and name exactly the keys the entry introduces, each once.

### The floor pointer (kind 42)

The pointer is a one-chunk sealed stream like the body: a clear prefix, one
sealed chunk holding the kind-19 header (D8), and a signature.

```
kind     42
format   u16
key      KeyId
first    Slot
device   DeviceId
number   Slot
body     [u8; 32]
```

- `key` names the store key that seals the header.
- `first` guides a keyless joiner's scan past deleted slots (§13.2). It grants
  no authority until the floor authenticates, and must equal the body's `first`.
- `device` and `number` name the body, `<store>/floors/<device>/<number>`.
- `body` is the SHA-256 of the body's complete bytes, signature included. A
  reader requires the body it reads to match it, or refuses the floor as
  damaged.
- The signer is `author`, in the state at `at`; the signature covers every byte
  before it, and the path `<store>/floor` is bound into the sealing and the
  signature.

*Example.* Carol's laptop, device 4, writes body 7 with `first` 501: the prefix
is `2a 0001`, the key id, 501, 4, 7 and the body's digest.

### The floor body (kind 39)

The body's prefix carries the first kept slot and the key copies a new device
needs before it holds any key (§16.4).

- `key` names the store key that seals the floor's body.
- `first` guides a keyless joiner's scan past deleted slots (§13.2). It is
  positive, like every `Slot`, and is authenticated with the complete prefix.
  Until then it grants no authority. After opening the body, require its `first`
  to equal the prefix's; refuse a mismatch as damaged.
- `copies` keeps the exact, complete original slots carrying the copies needed
  to open that key, key-copy slots and admissions, in slot order, from history
  applied through `at`. They are evidence, not newly sealed copies.
- Verify each copy with its original slot path and historical binding, from the
  authenticated store snapshot.
- The floor's signer is `author`, in the state at `at`; `at` covers all
  referenced announcements. The encrypted `author` and `at` fields have no
  authority until verified.
- Require the announcements to name the store first, then audiences in order,
  once each, each introduced by `at`, and every audience with an announcement
  at or before `at`. An introduced audience left out has none: it holds no part,
  and a loader starts it empty as of `at` (§16.4).
- Verify the floor and the snapshots' historical evidence before committing a
  reload.

### Snapshots (kind 34)

A device reads a snapshot's prefix to learn its coverage before it downloads the
rest (§6.5). So snapshots carry a second signature, over the prefix alone.

- A 64-byte prefix signature comes immediately after the prefix, before the
  chunks.
- It signs `context("coven/prefix-signature/v1", path,
  kind | version | prefix)`.
- Check it before using the coverage. Verify the final signature before loading.
- The snapshot holds the changes of the slots from `after + 1` to `through`, its
  coverage. `after` is below `through`.
- A snapshot whose `after` is zero is a whole file. A file with a later `after`
  has the rows that changed in its slots alone
  ([coven.md §16.2](coven.md#162-taking-a-snapshot)). A load of such a file also
  needs files that cover the slots from 1 through `after`, and refuses the
  snapshot when one of those slots is missing
  ([coven.md §16.5](coven.md#165-coming-back-after-a-long-absence)).
- Resolve the snapshot device's key at `through`. A store snapshot's author comes
  from its own original slots (D7.6); any other snapshot's comes from the
  reader's history through the slot that announced it. Either one holds every
  admin slot through that slot, so no slot the reader fetches later can add the
  author there.
- So an author that isn't an active device of a present member in that history
  at `through` makes the snapshot damaged (`Refusal::NotAuthorized`). Waiting for
  it would never end.
- A reader takes the body in one stream after the prefix signature, in order:
  each chunk adds to the digest, then opens, and its frames decode. It uses no
  decoded record until the stream ends. Then it checks, in order, the complete
  object's SHA-256 against the announced digest, the final signature, and the
  prefix signature. A chunk or frame that fails does not stop the digest: the
  rest of the object is still read, so an object that differs from its
  announcement is refused for its digest first (§16.2).

### Inner writes (kind 32)

A write keeps its bytes from its first attempt, whichever slot it finally lands
in (§5.1, §6.3). So an inner write is sealed and signed against its own stable
identity, not a slot path.

```
kind (32) | version | prefix | header chunk | roots:(32 bytes)×parts |
header_signature:64 bytes | part chunks | signature:64 bytes
```

**Identity.** Its context identity is the UTF-8 text
`coven/write/<store>/<device>/<number>`, with D10's canonical id spellings. Ana's
write 9 is `coven/write/5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/4242/9`.

- This is not a storage path.
- Both signatures, chunk authentication and nonce derivation use this identity
  where other objects use their path.
- Claiming another slot changes only the outer envelope. The inner bytes and the
  authored `read_through` stay fixed.

**Roots and the header signature.** The header signature lets a reader check who
wrote the write, and the authorship root of every part, without opening parts
it can't read.

- Each root is D11's keyed authorship root for that part.
- The header signature signs the context `coven/write-header-signature/v1`, the
  identity, the exact clear prefix, the complete sealed header chunk, and the
  concatenated roots.
- Resolve its signing key at `read_through`. Check each opened part against its
  root.
- The final signature covers the roots and header signature too.

**Who sees the audiences.** `header_key` names a store key, so every member can
read D5's part audiences before opening parts with their audience keys. The
provider sees neither these audiences nor the slot's device or claim number. The
slot's kind, key-copy routing and object framing stay in the clear.

### Chunks

A chunk is:

```
length:u32 | nonce:24 bytes | ciphertext | tag:16 bytes
```

- It is sealed with XChaCha20-Poly1305 under the named key's derived key (D11).
- `length` is the plaintext size.
- A frame chunk holds 7 bytes through 16 MiB.
- Stream chunks hold 1 through 65,536 bytes. Only the last in a section may be
  shorter.
- Empty chunks fail.

**Sections.**

- An inner write's header is section 0, under `header_key`. Each part is section
  `i+1`, under `part_keys[i]`.
- All other objects have section 0.
- Snapshots, floors and writes slots stream. Admin, copy and announcement slots,
  and join requests, use one chunk.
- Inner part counts and lengths come from D5.
- Unreadable parts are hashed and passed over without opening them.

**Associated data.** A chunk's associated data is D11's context of
`coven/object-chunk/v1`, the path or inner identity, the complete clear prefix,
the section and the chunk index. Snapshot prefix signatures are outside this
context.

**Nonces.** Inner writes and slots derive deterministic nonces, as D11 specifies.
Other objects keep random nonces, and keep their sealed bytes across retries.
Each new sealing of a floor draws fresh nonces, so two sealings of the same floor
differ in their chunks' bytes, and both authenticate.

### The final signature

- It is Ed25519 over the context of `coven/object-signature/v1`, the path or
  inner identity, and the SHA-256 of every preceding byte.
- It authenticates lengths, headers and skipped ciphertext.
- Check the complete signature before committing a slot or snapshot.

### Stream lengths

A snapshot or floor stream's encrypted length follows from the complete object's
length minus its prefix and signatures. With `c = 65536 + 44`:

- `n = ceil(sealed_length / c)` chunks;
- the plaintext size is `sealed_length - 44*n`.

44 is each chunk's overhead: the length field, the nonce and the tag. Require a
nonempty stream, a final chunk of 45 through c bytes, and the plaintext end
frame. Length alone never authenticates the body.

*Example.* A snapshot with 100,000 bytes of plaintext has two chunks, of 65,536
and 34,464 plaintext bytes. Sealed, they are 65,580 and 34,508 bytes: 100,088 in
all. A reader computes `n = ceil(100,088 / 65,580) = 2`, and a plaintext size of
100,088 − 88 = 100,000.

### Retries

Claim retries follow [§5.1](coven.md#51-claiming-a-slot) and §5.3. The journal
fixes the slot path and bytes before each create.

---

## D10 Paths

Every object has exactly one path, so two devices never spell one object two
ways. Every encrypted object's path is also bound into its authentication, so the
provider can't move one object into another's place.

| Path | Holds |
| --- | --- |
| `coven-location` | Create-once ownership marker at the root of a location that holds one store (§20.3) |
| `<store>/seq/<n>` | One create-once sequence slot |
| `<store>/floor` | The floor pointer: the first retained slot and the newest body's writer, number and digest, signed; conditional replacement, in one request |
| `<store>/floors/<device>/<n>` | One floor body: signed, encrypted snapshot references, the first retained slot and the key copies; created once, deleted by its writer once the pointer names another |
| `<store>/snapshots/<audience>/<device>/<n>` | One file of a snapshot, discovered by an announcement; a device gone for good's folders are listed once, for files that no load can read (§16.6) |
| `<store>/files/<device>/<object>` | An uploaded file, by its object id from the app's id source |
| `<store>/join-requests/<device>/<invite>` | A join request to the device that made the invite or pairing, a pairing's handover in the request's place, or the marker of its end |
| `<store>/join-requests/<device>/gone` | The marker of a device gone for good, beside its requests; never deleted |
| `<store>/.coven-uploads/<device>/<session>` | One upload temporary or provider session of the device whose connection staged it; never a published object (§20.6) |

*Example.* Household's slot 41 is
`5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41`, and a store snapshot Ana's phone
numbered 3 is `5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/snapshots/store/4242/3`.

**Spellings.**

- Device ids and numbers are decimal, without leading zeros. `n` starts at 1.
- An audience is `store` or a circle's UUID.
- Store, member, circle, invite, pairing, attempt and file ids are canonical
  lowercase hyphenated UUIDs, and so is an upload's `<session>`. A pairing's id
  takes the invite's place in its paths.
- A path has only this spelling, and is bound into its encrypted object's
  authentication.

**Rules.**

- The sequence has no gaps before retention.
- Snapshot numbers identify objects; they are never discovery cursors.
- Every immutable path is created once, and retries compare exact bytes. Only
  the floor pointer is replaceable.
- Bootstrap discovers store creation at slot 1, or in the floor's store
  snapshot. The location marker (below) reserves ownership only; it doesn't mark
  creation.

### The location marker

On Dropbox and OneDrive a folder is shared with a store's members whole, and on
S3 coven takes each member key to reach the whole bucket. A member of one store
could delete another store's objects in the same folder or bucket. So there,
every store has its own location: its own folder or bucket (§20.3). A listing
of the location's root can't enforce that alone: an object stored within the
listing margin may be missing from it, so two stores set up in one location at
nearly the same time could both pass. The location marker closes that gap. It
is one object at the location's root, created once, naming the one store that
owns the location.

*Example.* Ana sets up Household in the Dropbox shared folder `Household`. Its
first setup creates the object `coven-location` at the folder's root, whose
complete bytes are Household's store id as text:

```
35 64 30 63 38 65 32 61 2D 37 62 31 66 2D 34 63 33 65 2D 39 61 36 34 2D 30 66 32 64 38 62 37 31 63 33 65 35
                              "5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5": 36 bytes
```

If someone tries to set up Garden in the same folder, its create of
`coven-location` finds the name taken, reads these bytes, sees another store's
id, and is refused with `OwnLocationRequired`. A retry of Household's own setup
reads equal bytes and proceeds. In an S3 bucket the
marker is the same object at the bucket's root.

**Rules.**

- The marker's complete bytes are the owning store id's canonical lowercase
  hyphenated UUID: 36 ASCII bytes, with no header, newline, encryption or
  signature. It has no `kind | version` prefix (D1).
- Its path has no store prefix.
- It exists only in a location that holds one store: a Dropbox shared folder, a
  OneDrive folder, or an S3 bucket. A Dropbox App folder has none, and neither
  has the folder of a store that a computer keeps, which is inside that store's
  own directory (§20.3).
- First setup alone creates it. Reconnect, restore and join require an exact
  match of its bytes (§20.3).
- It is never replaced or deleted, including by local store deletion. Only the
  development tool `empty_s3_bucket`, which empties a whole bucket, removes it
  ([api.md E14](api.md#e14-development-tools)).

### The files of a store that a computer keeps

A cloud provider keeps an object's time and revision beside its bytes. A file
system has no such place that one step changes together with the bytes. So the
computer that keeps a store puts a record of 52 bytes in front of each object in
its file ([Appendix E.13](coven.md#e13-the-keeping-computer)). The file's name is
the object's path inside the store's `storage` folder.

```
kind        8 bytes   63 6F 76 65 6E 6F 62 01   "covenob", then the layout's version
seconds     u64       when the object was published, since the Unix epoch
nanos       u32       below 1,000,000,000
object      uuid      the object's id, which a replacement keeps
revision    uuid      new with each replacement
bytes       the rest of the file
```

*Example.* Household's floor pointer, replaced on 2027-01-15 at 08:00:00.5 UTC,
starts with:

```
63 6F 76 65 6E 6F 62 01                             kind
00 00 00 00 6B 49 D2 00                             1,800,000,000 seconds
1D CD 65 00                                         500,000,000 nanoseconds
```

- The record is no part of the object: a status gives the size without it, and
  a range counts from the byte after it.
- A file shorter than its record, or of a kind that isn't one of the two here,
  is a failure of the read, never an absent object.
- The file of an upload session (`.coven-uploads`) has 52 bytes of room in
  front, which publication fills with the record.
- `.coven-staged`, beside the store's id in the folder, is for files that have
  no name yet. No path of an object starts with it.

**A described object.** The keeping computer stores no copy of its person's own
files (§20.3). At the path of such an object, the file has a *description* in
place of the object's bytes: what coven needs to make those bytes from the
person's original. The file starts with the same record of 52 bytes under a kind
of its own, so neither form can be read as the other:

```
kind        8 bytes   63 6F 76 65 6E 6F 64 01   "covenod", then the layout's version
seconds, nanos, object, revision                as in the record above
header      11 bytes  the object's own header (D12): its kind, version and size
key         32 bytes  the file's key
modified    13 bytes  the original's modification time: u8 0 from the Unix epoch on
                      and 1 before it, then the u64 seconds and u32 nanoseconds
                      between the time and the epoch
path        u32 length, then the original's path in the operating system's bytes
hashes      32 bytes for each 64 KiB chunk of the original: its SHA-256
```

*Example.* Ana's computer keeps Household and has the track
`/Users/ana/Music/Intro.flac`, 100,000 bytes. Its description has a path of 27
bytes and two hashes, so the file is 52 + 11 + 32 + 13 + 4 + 27 + 64 = 203 bytes
long. A status of the object gives 100,043: the header, and two chunks with a
tag of 16 bytes each (D12).

- The object's bytes are those of D12 for that header, key, path and plaintext.
  The path and index that each chunk authenticates are the object's, and not the
  original's.
- A range reads the hashes of the chunks that it covers, and no others.
- The file ends after the last hash. A description of any other length, with a
  header that isn't a file's, or with more than 999,999,999 nanoseconds, is a
  failure of the read.

---

## D11 Keys and contexts

Coven derives several keys from one audience key, and signs and encrypts many
different things. If two of those could ever produce the same input bytes, a
signature or tag made for one could be accepted for the other. So coven builds
those inputs as *contexts*: lists of length-prefixed byte strings, each starting
with a label that says what it is for.

### Contexts

A context encodes a list of byte strings as each one's `length:u64 | bytes`.

- It is used as associated data, as HKDF's info, for nonce derivation, for
  confirmation numbers, and for the messages signed under D9's
  `coven/object-signature/v1`, `coven/prefix-signature/v1` and
  `coven/write-header-signature/v1` and under D15's labels.
- A number in a context, such as a section or a chunk's index, is one string of
  its 8 bytes, as a `u64`.

*Example.* Section 1 enters a context as `0000000000000008 0000000000000001`:
the string's length, 8, then the number.

**Labels.**

| Label | Used for | Where |
| --- | --- | --- |
| `coven/encryption/v1` | the key that seals objects | below |
| `coven/row-authorship/v1` | the key for authorship leaves | below |
| `coven/object-chunk/v1` | a chunk's associated data | D9 |
| `coven/object-signature/v1` | an object's final signature | D9 |
| `coven/prefix-signature/v1` | a snapshot's prefix signature | D9 |
| `coven/write-header-signature/v1` | an inner write's header signature | D9 |
| `coven/object-nonce/v2` | deterministic nonces | below |
| `coven/join-request/v1` | a join request's key | below |
| `coven/confirmation-number/v1` | a join request's confirmation number | below |
| `coven/sealed-box/v1` | a sealed key's box | below |
| `coven/handover/v1` | a pairing's handover's box | below |
| `coven/own-copy/v1` | a join request's own copy of its circle's key | below |
| `coven/file-chunk/v1` | a file chunk's associated data | D12 |
| `coven/computer-access/v1` | a device's statement to the computer that keeps the store | D15 |
| `coven/computer-code/v1` | the statement of an invite's or a pairing's code | D15 |
| `coven/computer-keeper/v1` | the keeper proof | D15 |

### Derived keys

From a store or circle key, HKDF-SHA256 with no salt derives 32-byte keys by
label:

- `coven/encryption/v1` for sealing objects;
- `coven/row-authorship/v1` for authorship leaves.

Every HKDF in this document works the same way: the input is a 32-byte secret,
there is no salt, the info is a context (above), and the output is 32 bytes. Here the
context holds the label alone.

### Authorship roots

A write's signatures must cover its row changes, including parts some readers
can't open (§12). The authorship root does that: a hash tree over a part's
records, whose leaves a snapshot can later open one by one (D7.5).

**The tree.** A write part's authorship root is a binary hash tree over its
leaves, split as RFC 6962 splits a Merkle tree: a tree of `n > 1` leaves has the
largest power of two below `n` on its left.

- A leaf is `HMAC-SHA256(authorship_key, 0x00 | leaf bytes)`, with the key
  derived from the part's key.
- A branch is `SHA-256(0x01 | left | right)`.
- An empty part's root is `SHA-256(0x02)`.
- Keying the leaves keeps a reader of another audience from testing a guessed row
  against a published root.
- Branches are unkeyed, so a device that kept a part's leaf hashes can open its
  leaves again without the key.

**Leaves** follow the part's record order. A row change has its value leaves,
then one leaf per step. An execution record has one per step. Dismissals have
none.

```
0 | row:RowId | generation:u64 | creator:Option<ChangeId>     an insert's creation
1 | row:RowId | generation:u64 | kind:u8 | column:name | value:ColumnValue
                                 each column an insert (kind 0) or update (1) set
2 | row:RowId | generation:u64                                a delete
3 | row:RowId | sequence:u32 | generation:u64 | operation:u8 | columns | half:u8
                                                              each SQL operation
```

- An insert has its creation leaf even when it sets no other column. That leaf
  carries no values, so ownership stays checkable after every inserted value is
  overwritten.
- Generations are the row's before the change.
- A step leaf's `columns` is the step's, as in D5.8: a `map<name, ColumnValue>`
  for an insert or update, absent for a delete. It is not D2's `Columns`.

*Example.* Ana's write 3's one part has four leaves: a value leaf for note 42's
title (kind 1), note 42's step, the tag's delete leaf, and the tag's step. With
four leaves, the left subtree holds two:

```
root = SHA-256(01 | SHA-256(01 | L0 | L1) | SHA-256(01 | L2 | L3))
```

where each `Li` is the HMAC of `00` and that leaf's bytes.

### Nonces for inner writes and slots

A retried write or slot must reproduce its bytes exactly (§5.1), including its
ciphertext, which a random nonce can't do. And a restored backup that forgot an
attempt must never seal different plaintext under a nonce it already used
(§19.3). So the nonce is computed from the chunk itself.

For each inner-write or slot chunk, its 24-byte nonce is:

```
HMAC-SHA256(encryption_key,
  context(UTF8("coven/object-nonce/v2"), UTF8(path), prefix,
    u64(section), u64(index), SHA256(plaintext)))[0..24]
```

| Input | Meaning |
| --- | --- |
| `encryption_key` | the 32-byte key derived with `coven/encryption/v1` |
| `path` | the exact D10 path, or the D9 inner-write identity |
| `prefix` | the exact cleartext `kind \| version \| prefix` from D9 |
| `section`, `index` | big-endian eight-byte strings; both start at zero, as in D9 |
| `plaintext` | this chunk's complete plaintext, including any frame bytes |

Each context field is length-prefixed as above.

**Why these inputs.**

- The label separates nonce derivation from other contexts.
- Hashing bounds the content field at 32 bytes, and uses the existing SHA-256
  primitive.
- Neither the plaintext nor its unkeyed hash is published. Only the keyed nonce
  reaches storage.
- A different chunk or prefix changes these inputs, even after rollback or
  copying a device.
- Collision resistance, rather than mathematical injectivity of a 24-byte value,
  is the cryptographic boundary.
- The plaintext, prefix, format and sealing key ids stay fixed for retries, so
  deterministic sealing and Ed25519 signing reproduce the complete object byte
  for byte.

This derivation does not apply to snapshots, anonymous boxes, floors, join
requests or handovers. Snapshots, sealed keys and handovers keep their
originally sealed bytes.

### Join request keys

An invite's or a pairing's secret derives its join request's key with
`coven/join-request/v1`:
HKDF-SHA256 of the 32-byte secret, with no salt, the context of that label alone
as its info, and a 32-byte output.

### Confirmation numbers

Every join request shows a six-digit confirmation number on both devices
(§13.2). It is SHA-256 of a context of three strings:
`coven/confirmation-number/v1`, the invite's or pairing's id's 16 bytes, and
the 64 bytes of the request's `keys:MemberKeys` encoding. The first 8 bytes of the hash, as a
big-endian `u64`, modulo 1,000,000, give the number. It is shown with leading
zeros as two groups of three digits: `041 778`.

*Example.* Ana's pair from signing and sealing seeds `0x33`, answering the
invite `0x55` repeated, has the number `181 205`.

- The invite secret is not an input. Anyone who saw the code has it, so it adds
  nothing a stranger lacks.
- The number names only the keys, never the device name, which the requester
  chooses freely. For a pairing it names the pair the handover is sealed to.

### Sealed keys

A sealed audience key in a sequence slot has D9's clear routing prefix and box.

- **The shared secret** is X25519 of a fresh ephemeral key and the member's exact
  sealing key named in D9's prefix. A contribution of all zeros is refused. The
  prefix must match the recipient key the box actually uses.
- **The box key** is HKDF-SHA256 of the shared secret, with no salt and a
  32-byte output. Its info is the context of `coven/sealed-box/v1`; `store` or
  `circle`; the path; the exact D9 clear prefix; the ephemeral key;
  and the member's sealing key, in that order. That context is also the
  associated data. For a box in an admission, the clear prefix in it is the
  one D9 gives for that box: the slot's fixed fields, the box's index and its
  routing, so no box can be moved to another index or slot.
- **The plaintext** is `key:uuid | key bytes:32` for a store key, and
  `circle:uuid | key:uuid | key bytes:32` for a circle key.

**Own copies.** The copy of its circle's key that a join request carries (D8) is
sealed by the joining phone before any slot or path is known, so it can't use
a slot's context. It has its own label: its box key is HKDF-SHA256 of the shared
secret, with no salt and a 32-byte output, and its info is the context of
`coven/own-copy/v1`; `circle`; the store id's 16 bytes and the box's D9 routing
(`audience | key | member | sealing`); the ephemeral key; and the member's
sealing key, in that order. That context is also the associated data, and the
plaintext is a circle key's. Everything it binds is readable from the box and
its store, so it opens like any box, before or without the entry. Moved
elsewhere in the same store it gives the same key to the same recipient; the
separate label keeps it from standing in for a slot's box or a handover. The
approval puts it in the admission's prefix as `own` (D9), and opening checks
the key against the introduction as for any box.

**Opening.**

- The recipient must match the prefix's member and sealing credential. It opens
  with that historical private key, rather than trying the latest binding.
- It checks the opened audience and key id against its prefix.
- It checks the SHA-256 of the 32 key bytes against the authorized D6
  introduction. A mismatch is invalid, not another value under that key id.

### Handover keys

A pairing's handover is an anonymous box of its own (D8), sealed the way a key
copy's is, under its own label so neither can stand in for the other.

- **The shared secret** is X25519 of a fresh ephemeral key and the request's
  exact `sealing` key. A contribution of all zeros is refused.
- **The box key** is HKDF-SHA256 of the shared secret, with no salt and a
  32-byte output. Its info is the context of `coven/handover/v1`; the path;
  the handover's clear `kind | version`, three bytes; the ephemeral key; and the
  request's sealing key, in that order. That context is also the associated
  data of the XChaCha20-Poly1305 seal, under the handover's random nonce.
- So the box opens only at its own path, for that request's key: it can't be
  moved to another pairing or opened with another request's key.

---

## D12 Files

A file can be hundreds of megabytes, and a song must play from any point
without downloading the rest (§17.7). So a file isn't a sealed object of D9: it
is fixed-size chunks at computable offsets, each authenticated on its own.

### The object

A stored file at `<store>/files/<device>/<object>` is:

```
kind:u8 (38) | version:u16 | size:u64 | chunks
```

- `size` is the file's plaintext size.
- Chunks are `ciphertext | tag:16 bytes`, each 65,536 bytes (64 KiB) of the file
  except the last, which may be shorter. A file of size 0 has none.
- Each chunk is XChaCha20-Poly1305 under the file's own key, chosen when it
  was staged ([§17.3](coven.md#173-staging-a-file)). Its nonce is its index, as a 24-byte
  big-endian number. Its associated data is D11's context of
  `coven/file-chunk/v1`, the path, the 11-byte cleartext header
  `kind | version | size`, and the index as an eight-byte big-endian string.
- Chunk `i` starts at `11 + i × (65,536 + 16)`, so any range is read without the
  rest.

*Example.* A 150,000-byte photo has chunks of 65,536, 65,536 and 18,928 bytes.
Its object is 11 + 150,000 + 3 × 16 = 150,059 bytes, its complete encrypted
size (§17.6). Chunk 2 starts at 11 + 2 × 65,552 = 131,115.

### Coordinates

A file's record (§17.2) holds where the file is in its `coordinates` cell, one
of two texts, never both places and never neither
([§17.3](coven.md#173-staging-a-file)):

```
file <device id> <object id> <key in lowercase hex>
device <device id>
```

- `file` names stored bytes: the uploader's device, the stored object's id and
  the file's key. The store id is the record's store, which gives the fixed
  path `<store>/files/<device>/<object>`. The key stays inside encrypted write
  data.
- `device` names the one device the file is on until its upload completes.
- The device id is decimal, without leading zeros. The object id is its
  canonical UUID. The key is 32 bytes, written as 64 lowercase hex digits.
- Components have one ASCII space between them, and no surrounding spaces. Any
  other text is invalid.

*Example.* A photo Ana's phone stages has `device 4242` until its upload
completes, then `file 4242 0b7e5c1a-3d2f-4e8b-9c6a-1f0e2d3c4b5a ` followed by 64
hex digits of its key.

**Edge cases.**

- No write carries `file` coordinates before their object is stored. The
  staging write carries `device` coordinates, and the write completing the
  upload switches them. On the computer that keeps the store, staging stores the
  object first, so the staging write carries `file` coordinates (§20.3). The
  write that makes a computer the keeping one has one exception: a cover whose
  bytes there the disk lost gets `file` coordinates with no object, and reads as
  lost.
- The content hash is set exactly when the coordinates are `file`: a record
  change carries both together (D5.5).
- Pinning and caching never change the coordinates.
- File status follows [§17.6](coven.md#176-a-files-status); a write doesn't
  record availability.

---

## D13 Codes

A new device has nothing yet: no key, no store, often not even the storage
location. A code carries what it needs, on paper or a screen (§13). It must be
short enough to type or scan, and must catch typing mistakes. Every character
adds to the QR code a phone's camera has to read, so every field is packed,
without names.

### Restore code (kind 10)

A restore code lets a member's new device stand in for them (§13.1). It is
`store:uuid | member:MemberId | member_keys:bytes | storage:bytes`:

```
store        uuid
member       MemberId
member_keys  bytes
storage      bytes
```

- `member_keys` is `CVMK 01 | signing seed:32 bytes | sealing secret:32 bytes`:
  the member's private pair. `CVMK 01` is the four ASCII bytes `CVMK`, then the
  byte `01`.
- `storage` is the code's storage part (below): the store's location and, on
  S3, whether the member's access key follows, then the key. Dropbox and
  OneDrive locations include the member's display-only account label, so saved
  codes can distinguish accounts without carrying credentials. They never
  include the folder's name and web address that each device reads when it
  connects and records beside its location
  ([§20.2](coven.md#202-the-providers-and-signing-in)): those are one
  account's view, and each device reads its own.
- The private-pair blob is unchanged, and explicitly belongs to `member`.
  Restore requires that id's current pair; an old code can't rebind it.
- No store name is encoded. A code written down can't be corrected after a
  rename, so a restoring device learns the name after loading. The copy coven
  saves for the person carries a name beside the code instead (below).
- A restore code never carries OAuth tokens. It carries an S3 key only in a
  restore's record on the device (§13.1). No code coven returns or saves for
  the person carries one: the key is the person's to keep apart, or in its own
  saved entry.

### Saved restore code (kind 17)

Coven saves a member's restore code with the store's name, in iCloud Keychain
or Block Store, so the person's next devices can list it by name (§13.1). The entry's bytes
are this frame, `name:name | named_at:Slot | code:bytes`:

```
name      name
named_at  Slot
code      bytes
```

- `name` is the store's name as the saving device last had it. In Block Store
  the frame and its entry name together take at most 1,024 bytes, so a name too
  long to fit is saved shortened, cut between characters (§13.1).
- `named_at` is the slot that set that name: 1 for the name chosen at creation,
  or the slot of the rename. A device rewrites the name only with one from a
  later slot, so a device that is behind never puts back an older name.
- `code` holds a whole restore code frame (kind 10), as above. Its store id
  names the entry's store. It carries no S3 key: the key is its own saved
  entry beside it (§13.1), and a reader refuses a saved code that carries one.
- For a store that a computer keeps, `code` has that computer's full address
  list. Where that makes the entry too long for Block Store, it has the shorter
  list that a code for a person has (below), and `name` is shortened after that.
  A device replaces the list inside `code` by the list's number, and changes
  nothing else there (§13.1).
- It has no text form: it is never typed, scanned or shown.

### Invite code (kind 11)

An invite code lets a new person ask to join (§13.2). It is
`store:uuid | name:name | inviter:name | admits:u8 | expires_at:u64 | invite:uuid |
member:MemberId | secret:32 bytes | initial_key:uuid | inviting_writer:DeviceId |
read_through:u64 | storage:bytes`:

```
store            uuid
name             name
inviter          name
admits           u8
expires_at       u64
invite           uuid
member           MemberId
secret           32 bytes
initial_key      uuid
inviting_writer  DeviceId
read_through     u64
storage          bytes
```

| Field | Rule |
| --- | --- |
| `name` | the current store name copied when the invite is made; loading the store supplies its current name (§13.2) |
| `inviter` | the inviting admin's name, as the app gave it when it made the invite: the joining device can't read who is who until it is let in, so its screens name whom to tell the code and whom it waits for (§13.2) |
| `admits` | 0 when the invite admits a new person, 1 when it admits an existing member's new keys, the member already having a profile. It fixes which `joiner` the request carries (D8); the code carries no person's name, which the joining person types and their request carries (§13.2) |
| `expires_at` | when the invite ends, in whole seconds since the Unix epoch by the inviting device's clock: the joining device sends no first request after it (§13.2) |
| `invite` | the join request's path |
| `member` | fixed by the admin: a fresh id for an addition, or an existing active id for a replacement. The signed request must repeat that id. |
| `secret` | the invite secret, which derives the join request's key (D11) |
| `initial_key` | the key introduced by creation |
| `inviting_writer` | the inviting device, whose approval the joiner trusts |
| `read_through` | the inviting device's applied slot when it issued the invite |
| `storage` | the code's storage part (below): the provider location, what the new person needs to accept it, and on S3 the access key the joining member reaches storage with, which another member may use too (§14.3) |

**Joining.**

- A joiner checks the routing of subsequent slots for its copy, or follows the
  floor when that prefix is gone (§13.2).
- Routing scans establish no applied progress or authority.
- Approval publishes the request's exact pair, device and circle in one
  admission, whose prefix carries the joiner's copies and the request's own
  copy of the circle's key (D6, D9).
- Bootstrap requires a claimed admission from the approving writer named in
  the invite, binding the request's id and pair and registering its device.
  Never merely an active id, another writer's equal pair, or an available key
  copy.

### Pairing code (kind 18)

A pairing code lets the person's new device ask one of their devices for their
keys (§13.2). It holds no keys: only what the asking device needs to find the
store and to send a request its showing device can open. It is
`store:uuid | expires_at:u64 | pairing:uuid | member:MemberId |
secret:32 bytes | showing:DeviceId | storage:bytes`:

```
store       uuid
expires_at  u64
pairing     uuid
member      MemberId
secret      32 bytes
showing     DeviceId
storage     bytes
```

| Field | Rule |
| --- | --- |
| `expires_at` | when the pairing ends, 30 minutes after it was made, in whole seconds since the Unix epoch by the showing device's clock: the asking device sends no first request after it (§13.2) |
| `pairing` | the request's path, in the invite's place (D10) |
| `member` | the showing device's member, whose pair the handover carries. The signed request must repeat it. |
| `secret` | the pairing secret, which derives the request's key (D11) |
| `showing` | the device that made the pairing, under whose id the request goes |
| `storage` | the code's storage part (below): the store's location, and on S3 whether the key the showing device connects with follows, then the key |

- The code carries no store name: the new device learns it once it has
  loaded, as a restore does.
- On S3 one pairing has two codes, the same but for `storage`: the QR code's
  carries the key, and the one the person copies or shares as text carries
  none (§13.2). Elsewhere it has one.
- The asking device's request carries `joiner` tag 2 (D8), and its approval is
  a handover in the request's place, never an entry (D8).

### Storage parts

A code's `storage` field tells the new device where the store lives and how it
reaches it. `coven-storage` writes and checks it; the format's codecs carry it
as bytes, at most 16 KiB. It is packed from D2's primitives, with no field
names. As JSON with field names it was most of a code. A restore code with its
S3 key, for a bucket on a service whose settings setup detected, took 930
characters with the key as JSON beside it; packed it takes 444, a QR code of
version 13 instead of 25.

*Example.* Household on Dropbox, in the shared folder with namespace id
`4815162342`, which Ana signed in to as `ana@example.com`. Her restore code's
storage part is:

```
01                              Dropbox
01 0000000A 34383135313632333432  the shared folder 4815162342
01 0000000F 616E61406578616D706C652E636F6D  account label ana@example.com
```

A Dropbox location is the end of a restore code's storage part. On S3, one
more byte says whether a key follows.

**A location** is the provider's tag, then that provider's own fields:

| Tag | Provider | Fields |
| --- | --- | --- |
| 0 | S3 | `bucket:text \| region:text \| endpoint:Option<text> \| profile:Option<S3Profile>` |
| 1 | Dropbox | `0` for the App folder, or `1 \| namespace_id:text` for a shared folder; then `account_label:Option<text>` |
| 2 | OneDrive | `drive_id:text \| folder_id:text \| account_label:Option<text>` |
| 3 | CloudKit | `container:text \| owner:text \| zone:text` |
| 4 | A computer that keeps the store | `key:32 bytes \| addresses:Option<AddressList>`: the computer's Ed25519 public key, and its address list once it has served the store |

- `endpoint` is the URL as it serializes itself: `https://s3.example.net/`, with
  its slash. A reader refuses any other spelling, so a location has one
  encoding.
- `S3Profile` is `0 | name:u8` for a catalogued service, or `1 | settings:u16`
  for custom settings (Appendix E.3). The names are 0 AWS, 1 GCS, 2 R2,
  3 RustFS, 4 SeaweedFS, 5 Ceph RGW and 6 Versity Gateway.
- A reader refuses a `key` that is no Ed25519 public key.
- `AddressList` is `number:u64 | complete:u8 | name:text |
  external:Option<Address> | count:u8 | local | relay:u8`: the list's number,
  whether it is the full one of that number (1) or has some left out (0), the
  computer's name, its external address, `count` local ones, and whether devices
  also reach the computer through a relay (1) or not (0) (§20.2). A list has at least one
  address and at most 16 local ones. A reader refuses any other.
- An address is `host | port:u16`, and the host is `0 | 4 bytes` for an IPv4
  address, `1 | 16 bytes` for an IPv6 one, or `2 | text` for a name in lowercase.
  A reader refuses port 0 and a name that DNS can't have.
- A code that a person sees, whether a restore code, an invite or a pairing code,
  has room for 320 bytes of addresses. Coven adds the external address first,
  since the local ones are of no use away from home and the app can find the
  computer on its own network (§20.2). Coven then adds the local ones in the app's
  order while they fit, and leaves out the rest. When coven leaves out an address,
  it writes `complete` as 0. Any address in the list leads to the computer, which
  tells the device the full list (D15). A phone's camera couldn't read a QR code
  with many more addresses.
- The account label only tells the person which account it is. It never
  routes or authorizes.
- A reader checks the location as setup checks one: an empty bucket, a
  catalogued host without https, or a profile that contradicts its host is
  refused (Appendix E.3).

**Custom settings** take one bit field each, from the lowest bit. The top four
bits are zero.

| Bits | Setting | Values |
| --- | --- | --- |
| 0 | signing | 0 AWS SigV4, 1 Google HMAC |
| 1 | single-PUT condition | 0 `If-None-Match: *`, 1 `x-goog-if-generation-match: 0` |
| 2–4 | copy publication | 0 never; 1, 2, 3 multipart uploads; 4, 5, 6 every object. Within each, the destination condition is `If-None-Match: *`, `x-goog-if-generation-match: 0`, then `cf-copy-destination-if-none-match: *`. 7 is refused. |
| 5 | native multipart timestamp | 0 completion, 1 start |
| 6–7 | checksum policy | 0 scope stated, 1 unstated scope ignored, 2 none returned; 3 is refused |
| 8 | listing | 0 V2, 1 V1 |
| 9 | revision | 0 ETag, 1 generation |
| 10 | response headers | 0 S3, 1 Google |
| 11 | reads request checksums | 0 no, 1 yes |

*Example.* A computer called "Ana's Mac" keeps Household, at `192.168.1.20:4710`,
`[fd12:3456:789a:1::20]:4710` and `household.example.net:4710`. An invite for
Dan takes 564 characters, a QR code of version 15 at error correction M, and a
pairing code takes 468, one of version 13. Ana writes down a restore code of 380
characters. With the longest name and addresses that a code takes, they are
1,383, 1,287 and 1,199, versions 25, 24 and 23. The saved restore code always fits
in Block Store's 1,024 bytes (§13.1): as a frame, the longest of these is 742
bytes.

**After the location** comes what the code's provider needs, and nothing else.

| Code | S3 | Dropbox | OneDrive | CloudKit | A computer that keeps the store |
| --- | --- | --- | --- | --- | --- |
| restore | `s3_key:Option<S3Key>` | nothing | nothing | nothing | `0` |
| invite | `s3_key:S3Key` | `shared_with:SharedWith` | `share_token:Option<text> \| shared_with:SharedWith` | `share_url:text` | `maker:MemberId \| signature:64 bytes` |
| pairing | `s3_key:Option<S3Key>` | nothing | nothing | nothing | `1 \| signature:64 bytes` |

`signature` is the maker's signature of the code's statement (D15), which covers
the code's other fields: for an invite `invite`, `inviting_writer` and
`expires_at` with `maker`, and for a pairing `pairing`, `showing`, `expires_at`
and `member`.

`S3Key` is `access_key_id:text | secret_access_key:text`, and neither may be
empty.

`SharedWith` is `address:text | id:Option<text>`: the account the inviting
device shared the folder with. `address` is the address the invite went to,
trimmed and lowercase; `id` is Dropbox's `account_id` for the account when the
share reported one, which it does for an address that has an account. A OneDrive
invite carries no `id`. The joining device compares the account it is
signed in as with `id` when present, else with `address` (§13.2). S3 and
CloudKit invites carry none.

**Edge cases.**

- An invite's Dropbox location must be a shared folder, which the new person
  mounts; an App folder can't be shared, and a reader refuses it.
- A reader refuses a `SharedWith` that is empty, whose `address` is not in the
  normal form (trimmed, lowercase), or whose `id` is present and empty; and a
  Dropbox or OneDrive invite without one, or an S3 or CloudKit invite with one.
- A OneDrive invite carries no share token when the folder is already shared
  with the new person's account. A token, when present, is not empty.
- A CloudKit invite's share URL uses https.
- An unknown tag, a text that isn't UTF-8, a length past what remains, and
  trailing bytes are all refused.

### As text

A code's text is its prefix, then unpadded uppercase base32 (`A`–`Z`, `2`–`7`)
of its frame followed by a CRC-32C of the frame, big-endian.

| Code | Prefix |
| --- | --- |
| restore | `CVR1-` |
| invite | `CVI1-` |
| pairing | `CVP1-` |

- These text envelopes and `CVMK 01` identify their own encoding; the inner frame
  carries storage format 1.
- CRC-32C uses the reflected polynomial `0x82F63B78`, with initial and final XOR
  `0xFFFFFFFF`. The check value of `123456789` is `E3069283`.
- Unused trailing bits are zero. There is no other spelling.
- The whole is at most 19 KiB before encoding: room for an invite with two
  1,024-byte names and 16 KiB of storage.
- The checksum catches typing mistakes, not tampering.

---

## D14 What the fixtures pin

The format is a contract between devices running different builds. Fixtures
pin it: fixed bytes that every build must decode and reproduce.

**What exists.** Each supported format requires fixtures of every frame, slot
kind, sealed object, file and code. Format 1 includes:

- a writes slot containing store and circle parts, streaming chunks, authorship
  roots, SQL execution records and a migration write;
- every admin tag and first-slot creation, stable member ids, expected and
  replacement member keys, access key ids and key introductions;
- key copies for old and current credentials, with signed clear routing, and
  an admission whose box opens only at its own index and whose own circle box
  opens for its store and routing alone;
- snapshot announcements, and snapshots with every evidence section,
  active and frozen lost values, first-slot creations and per-device last-claim
  numbers;
- a floor with original boxes, announcements and the first kept slot;
- restore and invite codes with S3 storage parts, which `coven-storage`'s
  tests decode and reproduce, a saved restore code and signed join requests,
  each with its circle and the copy of its key;
- pairing codes with and without an S3 key, a pairing's request, and a
  handover sealed to that request's key, which opens only at its own path.

**Decoding.**

- Every successful decode re-encodes to the same bytes.
- Tests decode every truncation and every single-bit change of every fixture
  without panicking, except inside the sealed bodies of the large fixtures and
  inside the blob of the plaintext write and of the plaintext snapshot. A
  change anywhere in a sealed body fails the same tag check, so those bodies
  change only at their first, middle and last bytes and in their tag. A decoder
  copies a blob's bytes without reading them, so those blobs change only at
  their first, middle and last bytes and at the byte on each side of each
  chunk boundary inside them.

**Cryptography.**

- Fixture keys and nonces are public test data.
- `coven-format/fixtures/generate-deterministic.py` calculates every fixture's
  ciphertext, derivations, confirmation numbers, boxes and signatures independently,
  with Python's hashlib and hmac and libsodium, and a test reruns it and
  compares every byte; Rust then opens them.
- Mutations must reject changed paths, routing credentials, slot order, authored
  views, roots and signatures.
- A retry at the same slot repeats every byte. A different slot changes its outer
  authentication, while keeping each inner write exactly.

**Retention and claims.**

- Fixtures cover an advanced floor with deletion unfinished.
- They cover last-claim numbers settling lost-reply claims of every slot kind.
  Refused slots, and writes with reset-ignored parts, count too.
- They cover snapshots for audiences at different slots, and the schema rule of
  §16.3. Format-1 ciphertext and signatures are regenerated for these layouts.

**Nonces.** Fixtures must pin D11's content-bound nonce recipe. Ana retries an
identical chunk, changes its plaintext at the same path, and changes only the
cleartext prefix. The first case repeats every byte; the other two use different
nonce inputs.

**The connection to a keeping computer.** A test in `coven-storage` pins the text
of each message (D15): every build reads and writes it alike.

---

## D15 The connection to a keeping computer

When a computer of the household keeps a store, the other devices reach its
storage over a connection to that computer
([coven.md §20.2](coven.md#202-the-providers-and-signing-in)). The two ends can
run different builds of coven, so what they say has one form, given here. The
objects that go over it are the ones of D9 to D12, byte for byte.

### The handshake

The connection is TLS 1.3. Each end shows a raw public key (RFC 7250), an
Ed25519 one, and proves the private half. The protocol's name, which both ends
negotiate as ALPN, is `coven-storage/1`; a later form of what follows takes
another name. The computer shows the key that the store's location names, and the
device its access key. Neither sends a certificate, and a device resumes no
earlier session.

### Frames

Inside TLS each end sends *frames*, `kind:u8 | length:u32 | body`:

| Kind | Body | Longest |
| --- | --- | --- |
| 1 | a message: JSON, as UTF-8 | 256 KiB |
| 2 | bytes of an object | 64 KiB |

A frame of another kind, an empty one or a longer one ends the connection, before
the reader makes room for it.

*Example.* A device asks for the status of Household's slot 41:

```
01 00 00 00 41   {"Status":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41"}}
```

### Messages

A message names its variant, and its fields by name. Ids are written as in D10,
keys and signatures in hex, times as seconds and nanoseconds, and addresses as
text, `192.168.1.20:4710` or `[fd00::20]:4710`. A reader refuses a field it
doesn't know.

**The greeting.** The device speaks first, with a *hello*:

| Field | What it says |
| --- | --- |
| `store` | the store it wants |
| `statements` | at most two statements of who connects (below), none for a device that pairs and has no pair of its member's yet |
| `code` | the statement of the code it joins or pairs by, or null |
| `addresses` | the address list of this computer that the device has, or null |

The computer answers `Welcome` with its address list, or `Refused`, with one of
the refusals below, and then closes. The list has a `number`, `full`, the
computer's `name`, its `external` address or null, its `local` addresses, and
`relay`, which is true while the computer has the relay on (§20.2). `full` is
true: the computer tells the whole list. The list in the hello has the same
fields, and its `full` can be false. The list in a `Welcome` is the
one that the device said, or one that replaces it (§20.2), except where the device
said a number above 2⁶³ or the computer can't save its list.

**A list that changes.** While the computer waits for a request, it sends `Told`
with its address list each time the list has changed. A device listens for it on
each open connection. A `Told` can cross with a request on its way, so a device
also takes one wherever it waits for the reply to a request, and goes on
waiting.

**Requests.** After a `Welcome` the device sends one request at a time, and the
computer answers each. A request with a `length` is followed by that many bytes in
data frames. That is at most 8 MiB, and at most 64 KiB for the request that a
code gives its holder.

| Request | Answer |
| --- | --- |
| `Create` with `path`, `length` | `Created` with the stored object |
| `Replace` with `previous`, the object it replaces, and `length` | `Done` |
| `Status` with `path` | `Status` with the stored object, or null |
| `Read` with `path` and `range`, two offsets or null | `Reading` with the stored object, then its bytes in data frames |
| `List` with `prefix` | `Listed` with `objects` and `more`, again until `more` is false |
| `Delete` with `path` | `Done` |
| `ResumeUpload` with `path`, `id`, `total`, `confirmed` | `Resumed`, and whether the object is `published` |
| `SendPart` with the `upload` and `length` | `Done`, once the part is on the disk |
| `FinishUpload`, as `ResumeUpload` | `Done` |
| `DeviceUploads` with `device` | `Uploads` with their ids |
| `EndUpload` with `device`, `id` | `Done` |
| `GivePhone` with `phone`, the id of this phone's key at the relay (D16) as 64 lowercase hexadecimal digits | `PhoneKept`, with whether the relay has the phone as `listed`, or null while the computer isn't connected there (§20.2) |

Any request can be answered by one of these instead:

- `Refused` with a refusal: the computer did nothing for the request, and closes
  the connection. A refusal is `AnotherStore`, `Stopped` with its `kind` and
  `slot`, `NotAdmitted` with `ended`, `InviteEnded`, `NotAllowed` or
  `Unavailable` (§14.2, Appendix E.13). It can come before the request's bytes
  have gone out.
- `Failed`, and the connection goes on: `AlreadyExists`, `Conflict`, `NotFound`,
  `InvalidRange`, `SessionExpired`, `DiskFull`, `Unavailable`, or `Original` with
  what is wrong with the person's original that the object is made from:
  `Missing`, `Changed`, `PermissionDenied` or `Unreadable` (§17.6). `Original`
  can also come between the data frames of a `Reading`, and ends them.

The `kind` of a stop is `DeviceRemoved`, `MemberRemoved`, `DeviceReplaced`, or
`MemberKeysReplaced` with the `member`.

### Signed statements

Each is an Ed25519 signature over a context (D11), which starts with the label.

| Statement | Signed by | Context after the label |
| --- | --- | --- |
| who connects, `coven/computer-access/v1` | the member's signing key | `store`, the computer's key, `member`, `device`, the access key that the connection proved |
| a code, `coven/computer-code/v1` | the signing key of the member who made it | `store`, the computer's key, `member`, `device`, `invite`, `expires_at` |
| the keeper proof, `coven/computer-keeper/v1` | the computer's private key | `store`, `device` |

- A statement of who connects has `member`, `device`, the public half `signing`
  and the `signature`. The computer fills in the access key from the handshake,
  so a statement is valid on connections of that access pair alone.
- A code's statement has `invite` (an invite's or a pairing's id), the `device`
  and the `member` that made it, `expires_at` and the `signature`. The computer
  checks it against each pair that history has bound to that member, since the
  maker may have replaced theirs after making the code.
- The keeper proof is the `keeps` field of an add-device entry (D6).

## D16 The relay

Where no address of the keeping computer answers, a device reaches it through a
relay that the app names
([coven.md §20.2](coven.md#202-the-providers-and-signing-in)). The device and the
computer each open a WebSocket (RFC 6455) to the relay, over HTTPS at port 443. The
bytes of a D15 connection, its TLS included, go over the two as a *stream*. This
section has each message that coven sends the relay or hears from it.

| Path | Who opens it |
| --- | --- |
| `/computer/<key>` | the computer, whose public key is the store's location |
| `/device/<key>` | a device, for the computer with this key |
| `/enroll` | a phone that enrolls its key |
| `/phone/<id>` | a phone, by the id of its enrolled key |

`<key>` and `<id>` are 32 bytes as 64 lowercase hexadecimal digits. A message is one
binary WebSocket message: `kind:u8`, then the fields. Numbers have the high byte
first, as in D1, and a time is a `u64` of seconds since 1970 in UTC, with 0 for no
time. The last field runs to the end of the message.

| Kind | Who sends it | Message | Fields |
| --- | --- | --- | --- |
| 1 | relay, to the computer and a phone | challenge | `challenge:32 bytes` |
| 32 | computer | proof | `signature:64 bytes` (below) |
| 2 | relay, to the computer | vouches | for each phone that vouches for the computer: `phone:32 bytes \| end:time` |
| 3 | relay, to the computer | agreement asked | `phone:32 bytes \| challenge:32 bytes` |
| 33 | computer | agree | `phone:32 bytes \| challenge:32 bytes \| signature:64 bytes` (below) |
| 34 | computer | disagree | `phone:32 bytes \| challenge:32 bytes` |
| 35 | computer | end agreement | `phone:32 bytes` |
| 4, 10 | relay, to the computer | agreement ended, or not ended | `phone:32 bytes` |
| 5 | relay, to both | opened | `stream:u32` |
| 6 | relay, to the computer | ended | `stream:u32 \| reason:u16 \| time` |
| 36 | computer | end stream | `stream:u32` |
| 16 | device, computer, relay | data | `stream:u32 \| bytes`, from 1 to 65,536 of them |
| 17 | device, computer, relay | grant | `stream:u32 \| count:u32` |
| 48 | phone | enroll | `platform:u8`, 1 for an iPhone and 2 for Android, `\| attestation` |
| 49, 50, 51 | phone | vouch, renew, or read the vouch | `computer:32 bytes \| signature` |
| 7 | relay, to a phone | refused | `code:u16 \| time` |
| 8 | relay, to a phone | enrolled | none |
| 9 | relay, to a phone | vouched | `end:time` |

- **The computer's proof** is an Ed25519 signature with the computer's private key
  over `"bae relay computer" \| 0 \| length:u8 \| relay \| challenge`, where
  `relay` is the relay's name in lowercase. The label keeps the signature from
  being valid anywhere else in coven or in TLS, and the name keeps another server
  from passing a challenge on. The computer proves its key once, as the connection
  opens. The relay accepts the proof by sending the vouches. Until they arrive, the
  computer doesn't count itself as connected, and its next wait keeps growing.
- **Vouches.** A vouch says that a phone lets the computer use the relay until a
  time (§20.2). For a new one the relay asks for the computer's agreement. The
  computer agrees with an Ed25519 signature over `"bae relay agreement" \| 0 \|
  length:u8 \| relay \| challenge \| phone`, with the challenge of the question. The
  computer withdraws its agreement with *end agreement*. The relay acts on the two
  in the order in which the computer sent them.
- **A phone** has an id at the relay: the SHA-256 of its key's 65-byte uncompressed
  P-256 point. The phone opens a connection for each message, hears a challenge, sends
  one message of the kinds 48 to 51, and hears one answer, or the close. To enroll,
  the phone attests its key over `"bae relay enrollment" \| 0 \| length:u8 \| relay \|
  challenge`. Each other message it signs with that key, over `"bae relay request"
  \| 0 \| length:u8 \| relay \| challenge \| kind:u8 \| computer`. Apple's and
  Android's formats say what the attestation and the signature contain, and the app
  gives both to coven as bytes.
- **A stream's number** is 0 on the device's connection, which has the one stream.
  The relay numbers a computer's streams from 1 up for each connection.
- **Credit.** Each direction of a stream starts with room for no bytes. The
  receiver grants the sender the bytes that it has room for, at most 524,288
  granted and not yet received, and the sender sends no more. So a device that
  reads slowly holds up its own stream and no other. Coven grants the most as the
  stream opens, and then again after each 131,072 bytes that were taken, since each
  message wakes the relay.
- **The end of a stream.** A device closes its connection with the code 1000, and
  the computer sends *end stream*. A message about a stream that has ended can cross
  with the end, and its receiver drops it.
- **Still there.** Each side sends the text message `ping` every 30 seconds, which
  the relay answers with the text `pong`. A side that hears nothing for 90 seconds
  takes the connection as lost.

The relay closes a connection with a code, or says it as the `reason` of *ended* or
in *refused*.
The text of the close is a name, and after a space the time from which the relay
accepts again, if there is one: `day-limit 1798848000`. §20.2 says what coven does
after each.

| Code | What it says |
| --- | --- |
| 1000 | the other side finished |
| 4000 | the side broke the protocol |
| 4001 | the computer's signature is wrong |
| 4002 | the side was silent, or proved no key in time |
| 4003 | a later connection proved the same key |
| 4004 | the relay's owner blocked the computer |
| 4005 | the relay failed |
| 4006 | too many connections from this network |
| 4010 | the computer isn't there |
| 4011 | too many devices are connected to the computer |
| 4012 | the day's bytes of the computer are used up, until the time given |
| 4013 | the last vouch for the computer ended |
| 4014 | the relay lost the device |
| 4020 | too many phones were enrolled from this network |
| 4021 | the relay takes no phone of this platform |
| 4022 | the relay's list of certificates that the phone's maker revoked is out of date |
| 4023 | the attestation is wrong |
| 4024 | the attestation is another app's |
| 4025 | the attestation is a development build's |
| 4026 | the phone is unlocked |
| 4027 | the phone's certificates are revoked |
| 4030 | the relay doesn't know the phone's key |
| 4031 | the phone's signature is wrong |
| 4032 | too many requests of this phone, until the time given |
| 4033 | the phone vouches for as many computers as it may, until the time given |
| 4034 | the phone vouched for too many computers in 30 days, until the time given |
| 4035 | the computer isn't there to agree |
| 4036 | the computer disagrees, or ended its agreement meanwhile |
| 4037 | the computer didn't answer in time |
| 4038 | the vouch reached its end |
| 4039 | the computer ended its agreement |
| 4040 | the phone has no vouch for the computer |

Coven takes a connection that ends with no code, or with one that this table
lacks, as one that got no answer.

---

## What's proved

The Lean models under [proofs/](proofs/) check the rules this format serves, not
the encodings themselves: no proof covers the byte layouts. Each row names the
claim in plain words, its theorems, their file, and the section here it
supports. coven.md Appendix G lists every other proof.

| Claim | Theorems | File | Section |
| --- | --- | --- | --- |
| Conversions leave the queued uploads unchanged. Two receptions of the same write, under the same conversion, schema view and history, each meeting the receipt's prerequisites, reach the same record and verdict, and the same lost value | `conversions_preserve_uploads`, `receive_losses_converge` | `proofs/queue/CovenQueue/Conversion.lean` | D5.2 |
| Ben's example: an untried upload stays untried with its original record through conversions, and two receptions of a write under the same conversion, schema view and history, each meeting the receipt's prerequisites, agree | `conversions_preserve_untried`, `receive_agreement` | `proofs/queue/CovenQueue/Conversion.lean` | D5.2 |
| A step counts as a foreign-key action exactly when it equals the schema's consequence of an earlier step, through a reference its row holds at that moment; the classification reads only the steps, the replayed references and the schema, never a sender's label. In the model's construction of steps and their parents, a classified step names, in every reference it writes, the row and incarnation whose step caused it. A reference over columns another reference shares names the parent every author view consistent with the steps holds where they leave its key, a move's halves included, and a row change's reference the parent where the whole write's steps leave its key, in the write's net incarnations | `action_iff`, `follows_cause`, `Place.place_sound`, `Place.recorded_sound`, `Place.net_sound` | `proofs/merge/CovenMerge/ForeignKeyClassification.lean`, `proofs/merge/CovenMerge/ForeignKeyPlace.lean` | D5.8 |
| The merge model's row is one table, key and audience, so equal keys must be one row; binary collation and D3 make equal keys equal bytes. The model abstracts keys, so B2 doesn't prove the byte order: Rust compares `RowId` keys as bytes, and `coven-format`'s key tests show D3's bytes sort as SQLite does | write-up B2 | [`proofs/merge.md`](proofs/merge.md#b2-terms) | D3 |
| Entries for the columns that were references under a change's own schema are enough for each reference that a genuine write names: every schema change keeps each cell of a reference column set by a write that wrote it as a reference | `named_reference_read`, `write_keeps`, `addition_keeps`, `migration_keeps`, `drop_keeps` | `proofs/merge/CovenMerge/RowReferences.lean`, `proofs/merge/CovenMerge/ReferenceSetters.lean` | D7.3 |
| A source counts exactly when its change was accepted, by what the row and its entries say, before and after a merge, a migration, a raise and forgetting; a receiver reads a reference only as an accepted change of the named write wrote it | write-up B22 | [`proofs/merge.md`](proofs/merge.md#b22-judging-a-source-from-its-row) | D5.6, D7.3 |
| The data rule: receive order, progress, and dropping a change by its data, whose evidence the merge rows, section 5 and lost-value cause 3 supply | write-up B17 | [`proofs/merge.md`](proofs/merge.md#b17-receive-order-progress-and-dropping-by-data) | D7.3 |
