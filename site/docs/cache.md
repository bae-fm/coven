# Cache

An uploaded file lives in storage, encrypted. To show a photo or play a song, a
device needs its bytes on local disk. The cache is where those bytes live: each
device keeps uploaded files, and pieces of them, within a size budget the app
sets. This page covers the budget, pinning and progress. How a
file is staged, uploaded and read is the [Files](/docs/files) page.

The cache holds only uploaded files, so everything in it can be fetched again.
A file still waiting to upload is read from its source on this device: the
user's original, or coven's own copy of app-provided bytes. The cache keeps the
encrypted chunks as storage holds them, checked as they arrived; reads decrypt
them.

## The budget

Each namespace the app declares when it opens the store has a cache budget in
bytes ([Files](/docs/files#declaring-files)). Each namespace evicts on its own,
so a big namespace can't push out a small one:

```rust
vec![
    Namespace::new("audio", Provenance::UserProvided, 2 << 30),
    Namespace::new("covers", Provenance::AppProvided, 64 << 20),
]
```

The declared budget applies when the namespace is first declared. After that,
`sql.set_cache_budget("audio", bytes)`, a step of the app's write, changes it
and evicts down to it in that write (`handle.set_cache_budget` does the same in
a write of its own), and
`handle.get_cache_budget("audio")` reads it. Declaring a namespace twice fails
opening (`SchemaError::DuplicateNamespace`).

When a namespace is over budget, the least recently used files and chunks go
first. Freeing space never fails a read. Pinned files don't count toward the
budget: with 20 GB pinned in a namespace budgeted at 20 GB, the next track
played from the cloud is still cached, up to 20 GB, and nothing pinned goes.

`sql.evict_file(id)`, a step of the app's write, removes a stored file's
copies from the cache, pinned or not, and `handle.evict_file(id)` does it in a
write of its own. It never touches storage or a file waiting to upload; a later
read downloads it again.

`sql.clear_cache("audio")`, also a step of the app's write, removes every
unpinned file and chunk of a namespace. Pinned copies and the partial downloads
pins left stay, as does every other namespace; `handle.clear_cache("audio")`
does it in a write of its own. An undeclared namespace fails with
`DbError::UndeclaredNamespace`.

Cached bytes last while a record on the device names them. When the last row
naming a file goes, the write deleting its record removes the file's cached
copies too, pinned or not. A file several records share, such as a moved row's
new file and the one it was made over, keeps its cached copies while any of
them is on the device. Making a file device-only takes them the same way. A
download under way meanwhile keeps nothing: a read still returns its bytes but
caches none. A download that names the file fails, with the pending reason
`FileUnavailable(NotStored)`, and the app cancels it or asks again for the files
that are left.

## Reads fill the cache

A device caches a file when it reads it; a record arriving downloads nothing.
Reading a stored file that isn't cached fetches only the chunks the read
needs and keeps them, so reading the same range again costs nothing. Ben plays
the first minute of a song on his laptop: those chunks are cached. He seeks to
the chorus: only the chunks under the new position are fetched.

## Pinning

The cache is evictable. Pinning keeps a file whole on the device whatever the
budget, until the app unpins it, and its bytes don't count toward the budget: the gesture for "keep this for the flight".

```rust
coven::write!(KeepAlbumOffline(album: String), r#"
    UPDATE albums SET offline = 1 WHERE id = :album
"#);

handle.write(move |sql| {
    sql.pin(&album, &track_files)?; // asks; coven downloads and pins them together
    sql.run(&KeepAlbumOfflineParams { album })?;
    Ok::<_, CovenError>(())
}).await?;
```

`pin` asks for a *download*, a group of files under a name the app gives, here
the album's id. Coven does the rest while sync is started. It runs one download
at a time in the order asked, and keeps the queue across restarts. For each file
it puts a complete cache file together from the chunks already cached and the
ones it fetches, checks it against the record's content hash, and syncs it to
disk. Then one write pins every file of the download, so an album is never
offline in part. `handle.pin(&album, &files)` asks in a write of its own. Only
stored files are pinned: the pin of a file still on one device only as the pin
runs, this one included while it uploads, fails, and the app retries it once the
file is stored.

A download whose connection drops waits, and goes on from the bytes it has. So
does one that storage answered with an error that passes, such as a 503, on the
schedule that uploads use. While the platform says that the device is offline,
coven asks for nothing and waits for the network. While the app moves files only
on unmetered networks (`set_unmetered_only`, [Files](/docs/files)), a pin waits
on a metered one. Reads don't wait: a song that isn't pinned still streams. A
download fails only when trying again can't help: a full disk, no access to
storage, a file that storage lost, or a store with no storage connected.

The app shows its downloads from two views and a table ([Coven's state in
SQL](/docs/local-data#coven-s-state-in-sql)). `coven_download_phases` says what
each download is doing and what it waits for, `coven_download_pause` whether the
app paused them, and the table `coven_downloads` can have local triggers. The
steps that change a download are parts of the app's write too:

- `set_downloads_paused(true)` stops the running download at once, keeping its
  bytes and its place. The setting lasts across restarts.
- `cancel_download(name)` ends a download and removes the bytes it fetched.
- `retry_download(name)` tries one download again, and
  `retry_failed_downloads()` each one that failed, from the bytes they have.
- `pin` or `make_device_only` under a name already in the queue changes that
  download at its place.

`handle.subscribe_download_ends()` tells the app once as each download finishes
or fails, and `handle.subscribe_download_transfers()` how many bytes of each file
have arrived.

To keep a file here as it goes to the cloud, stage it with
`Place::CloudKeptHere`, or move it with
`MoveFile::AppKeptHere` or `MoveFile::UserKeptHere`. The write that switches it
to the cloud pins it, and coven makes that pin itself, resuming after a restart:
an app file's cache copy comes from coven's own copy of its bytes, with no
request to storage, and a user's file downloads, since coven never reads an
original for the cache. Its failures retry under the shared backoff, with
pending records of subject `PendingSubject::Keep`.

`sql.unpin(&ids)`, a step of the app's write, stops keeping them and removes
their copies from the device in that same write, cached chunks included and
whatever room the budget has, so the app can record the change in its own rows
as it happens; a later read downloads the file again. `handle.unpin(&ids)` is
the same step in a write of its own. To show which files are kept offline, `files_pinned(files)`
answers with one `Option<bool>` per file id, `None` for a file this device has
no record of, and `subscribe_files_pinned` keeps the answer current. The app's
SQL reads the same answer from the `coven_pins` table, which lists every pinned
file by id, to count or filter its own rows by it, and its local triggers can
follow it
([Coven's state in SQL](/docs/local-data#coven-s-state-in-sql)).

## What the device keeps

`handle.local_bytes()` reads what a store takes on the device: for each
declared namespace its budget, the bytes of its cached chunks and headers
(`cached`, which the budget counts) and of its pinned files (`pinned`, which it
doesn't); the partial downloads of files still to be pinned (`pinning`); the store's own
files (`library`); and, while a reset's old installation is still there, its
size (`before_reset`, removed by `handle.delete_discarded_devices(on_progress)`,
which tells `on_progress` how many files have gone).
`handle.subscribe_local_bytes()` is the same read as a live query, which runs
again after each write that changes one of these; reading a cached file
starts no run. Coven reads every figure from tables the app's SQL can read
too, so a query can sum them with the app's own rows
([Coven's state in SQL](/docs/local-data#coven-s-state-in-sql)).

## Progress and failures

Pin progress is a [`PinProgress`](rustdoc:struct:coven::PinProgress):
files completed and requested, and bytes cached and total. It counts only
checked bytes committed to the cache, never bytes merely received, so after a
restart the first reads show the same progress, even before storage
reconnects.

Reads and pins of one file share its cached ranges. A read that fails returns
its typed error at once, and nothing goes on the pending list, since nothing is
left to finish once the caller has it: a player shows a song it couldn't fetch
offline, and the pending list stays empty.

A download is work that coven finishes, so its failure is a pending record, one
for the whole download, and its bytes stay. Ben's laptop is pinning an album
when Wi-Fi drops in the middle of a song. The platform says that there is no
network, so the download stops and waits, records nothing, and goes on from that
song's bytes when Wi-Fi returns. Storage that gives no answer while the device is
online leaves a record, and coven tries again on its schedule. A failure that
trying again can't clear fails the download. The app shows why, and
`retry_download(name)` tries once more when the person has cleared it. A failed
download holds back none of the others.

| Pending reason | When | The download |
| --- | --- | --- |
| `Storage { .. }` | no answer, a server error, a provider's cooldown, or bytes damaged on their way here (`Corrupted`) | tries again by itself |
| `Storage { .. }` | the provider refuses the sign-in or the permission | fails |
| `NoStorage` | no storage connected, and none coming | fails |
| `FileUnavailable(Lost)` | storage confirms nothing at the path the record names | fails |
| `FileUnavailable(NotStored)` | the file isn't in the cloud, or its record went | fails |
| `FileUnavailable(Original(..))` | the computer that keeps the store can't read the person's original | waits for it, and the next download goes on |
| `Refused(Decryption)`, `Refused(ContentHash)` | a complete chunk or the whole file failed its check | fails |
| `Copy { path, problem }` | a move to this device can't write a copy at the path the app named | fails |
| `Failed(DiskFull)`, `Failed(DiskDenied)` | the disk is full, or refuses coven a folder or a file | fails |
| `Failed(FileTooLarge)` | the volume can't have a file of this size | fails |
| `Failed(DiskOther)` | the disk failed in another way | tries again by itself |
