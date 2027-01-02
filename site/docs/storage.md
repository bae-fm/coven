# Storage

Coven runs no server and needs none. A store lives in cloud storage the household
already has: an S3-compatible bucket, a Dropbox or OneDrive folder, or iCloud
through CloudKit. A person can also have their own computer keep the store, in a
folder on its disk, and the app there serves the folder to the other devices. And
whoever makes an app can run a
[storage service](#a-storage-service) that keeps stores for its households.
Everything that keeps a store consistent, such as exactly one
device winning slot 41, rests on a handful of things the provider does. This
page names them, then says how each provider supplies them and how the app
sets storage up.

## What coven needs from a provider

A store lives on exactly one provider. Every member reaches a cloud provider
with their own account, or on S3 their own access key. When a person's own
computer keeps the store, the other devices connect to that computer, which
lets in the devices that the store's history has. A storage service lets in the
devices that the members' devices tell it of.

- **Create once.** Create an object only if its path is empty, and refuse an
  occupied path without touching its bytes. Ana and Ben both try to create
  slot 41; the provider must store exactly one and refuse the other, whether the
  two requests race or one is a retry, and whether the object goes up in one
  request or in parts. Without this, two devices would each believe they hold
  slot 41 and history would split. A provider that can't do this can't hold a
  store.
- **Conditional replace.** Replace the floor only if its revision is still the
  one the device read, in one step. Without this, two devices moving the floor
  at once could overwrite each other.
- **Complete reads,** whole and by byte range, streamed so the reader checks
  each chunk as it arrives.
- **Exact status.** Asked about one exact path, the provider answers "absent"
  or the object's size, time, id and revision. An error is never absence: a
  timeout read as "absent" would make a present slot look like the end of the
  sequence.
- **Listing** one prefix. The sequence never depends on a listing; listings
  serve files and setup checks.
- **Delete** an object by its exact path.
- **Sharing,** where the provider has it: grant and take back one member's
  access. S3 has no sharing that works the same on every service, so coven
  shares nothing there; each member has their own access key instead.

Times come from the provider and not from the clock of the device that asks. On a
computer that keeps the store, they come from that computer's clock, and at a
storage service from the service's. Coven keeps
each with the precision the provider reported. They describe what the provider did;
they don't order slots or act as deadlines.

## Where a store lives

Every object path starts with the store's id:

| Path | Holds |
| --- | --- |
| `<store>/seq/<n>` | one slot of the sequence, created once |
| `<store>/floor` | the first kept slot and the snapshots each audience relies on; the only object ever replaced |
| `<store>/snapshots/<audience>/<device>/<n>` | one snapshot, found through its announcement |
| `<store>/files/<device>/<file>` | one uploaded file |
| `<store>/join-requests/<device>/<invite>` | a join request, under the device that made the invite |
| `<store>/join-requests/<device>/gone` | the marker of a device gone for good, which turns its requests away |

So several stores can share one Dropbox or OneDrive folder or one CloudKit
zone. An S3 bucket holds one store, whose paths start at the bucket's root
([below](#a-bucket-of-its-own)). Finding the sequence never lists anything:
reading `seq/41` never enumerates Ana's 20,000 photos, or another store's
objects.

## Setting up storage

A store works on the device before any storage exists. Setting storage up
creates the store at a location, the first time, and connects this device to
it. It returns the person's restore code and starts syncing.

```rust
match handle
    .setup_s3_storage(storage, access_key_id, SecretText::new(secret), show_setup_step)
    .await
{
    Ok(setup) => {
        remember(setup.connection.storage);
        show_blurred_qr_code(setup.restore_code.as_str());
    }
    Err(error) => show_setup_error(error),
}
```

There is one call per kind of provider: `setup_s3_storage`,
`setup_oauth_storage` for Dropbox and OneDrive, `setup_cloudkit_storage`,
`setup_own_computer_storage`, and `setup_storage_service`.
Each calls its last argument with every step it runs, as a
`Progress<StorageSetupStep>`, so the app can say what setup is doing: checking
an S3 bucket, detecting settings, connecting and checking the provider,
creating the store, or loading what other devices published.

Before setup commits anything, it checks the provider with the credentials just
supplied: it creates a fresh sealed test object, requires a second create at
that path to be refused, reads it back whole and by range, runs a scoped
listing, deletes it, and confirms it is gone. It also checks that the floor can
be replaced at a matching revision and not at a stale one. A failure returns
`StorageSetupError::ProviderCheck` naming the
[`StorageCheck`](rustdoc:enum:coven::StorageCheck) that failed, and leaves the
previous connection in place. Credentials, keys, location and restore code
commit together once the connection is ready.

Setting up a store that already exists elsewhere fails with
`StorageFailure::StoreExists`: another installation claimed slot 1 there first,
so this device should restore or join instead. Once a location is recorded,
setup reconnects at it, such as after this device's credentials were lost;
a different location fails with
`StorageSetupError::LocationChangeUnsupported`, because the store's other
devices still use the old one. Setup doesn't reconnect to a storage service:
`setup_storage_service` fails with the same error once the store has storage, and
a device that lost its credentials restores with its code.

## Dropbox and OneDrive

**Signing in.** coven does the sign-in itself, so no token passes through the
app. The app registers its own provider apps with
[`OAuthClients`](rustdoc:struct:coven::OAuthClients) (coven ships none) and gives
the builder one [`OAuthPresenter`](rustdoc:trait:coven::OAuthPresenter):
something that opens an authorization page and returns the provider's redirect,
or a cancellation. On desktops coven supplies `DesktopOAuthPresenter`, which
opens the browser and listens locally; iOS and Android apps supply their
platform's sign-in sheet. `authenticate` runs the sign-in; coven builds the
request, checks the redirect, exchanges the code and keeps the tokens.

```rust
handle.authenticate(OAuthAccess::OneDrive).await?;
handle
    .setup_oauth_storage(StorageConfig::OneDrive { drive_id, folder_id }, show_setup_step)
    .await?;
```

Coven uses a token until the provider rejects it with HTTP 401, then refreshes
once and retries that request once. If that fails, the caller gets the failure;
`OAuthError::Reauthorize` means the person has to sign in again. Token expiry
never consults the device clock: Ben sets his laptop's clock back a year, and
his token still works until Dropbox rejects it.

**Dropbox access levels.** Dropbox offers two kinds of app key. An *App-folder*
key reaches only the app's own folder, and Dropbox refuses sharing inside it. A
*Full Dropbox* key reaches the whole account and can share. The level is fixed
when the store is created, by its
[`DropboxLocation`](rustdoc:enum:coven::DropboxLocation): `AppFolder` for a
store only one person will use, `SharedFolder { namespace_id }` for one that can
be shared. With both keys registered, the app asks the person; there is no
default. Ana chooses not-shared for her Notes store; when she later tries to
invite Carol, `create_invite` fails with
`StorageFailure::DropboxAppFolderNotShareable` before changing anything at
Dropbox.

On Dropbox, OneDrive and iCloud, coven shares a store and takes sharing back
only from the account that holds it. That is coven's rule; Dropbox editors and
CloudKit administrators could also do it
([Sharing](/docs/sharing#provider-access)).

## iCloud (CloudKit)

CloudKit is built into coven on Apple platforms. The app supplies its container
identifier and the iCloud entitlement for it, and calls
`setup_cloudkit_storage(container, on_progress)`. The store is a zone in the
owner's private database, shared with members through a CloudKit share. Other
platforms refuse CloudKit at setup with `StorageFailure::ProviderUnavailable`.
A Mac program without the entitlement gets
`StorageFailure::InvalidConfiguration`.

## A computer that keeps the store

`setup_own_computer_storage(on_progress)` has the computer it runs on keep the
store. The storage is a folder inside the store's own directory, so there is no
sign-in and no folder to choose. Coven reports an object as stored only after the
object's bytes and its file name are on the disk, so a power loss can't remove an
object that coven has reported.

The other devices reach the folder while the app on that computer serves the
store:

```rust
handle
    .start_serving(ServingOptions {
        // Where this computer listens.
        listen: "0.0.0.0:4710".parse()?,
        // Where devices on the same network reach it, then where others do.
        local: vec!["192.168.1.20".parse()?],
        external: Some("household.example.net:4710".parse()?),
        name: "Living room Mac".into(),
    })
    .await?;
```

`stop_serving()` and closing the store end the service. `stop_sync()` leaves it
on. `serving()` says how the store is served now. A server that can't start says
why in `NotServing`, such as `PortInUse`. Coven doesn't open the operating
system's firewall or forward a port of the router.

- Serve the store before the first invite or pairing, since their codes carry
  the computer's name and addresses. Until then both fail with
  `StorageFailure::InvalidConfiguration`. Show the person their restore code
  after that too: the code that setup returns has no address, so other devices
  can't restore from it.
- Call `start_serving` again when an address or the name changes. Each device
  hears the change over its open connection or its next one, and coven puts the
  new addresses in the person's saved restore code.
- A device tries all the computer's addresses together. The device uses a local
  address when one answers. If only the external address answers at first, the
  device moves to a local address as soon as one answers. `coven_sync_status.route`
  says which kind carries the connection: `local`, `external` or `none`.
- Give the builder a `computer_finder` that browses the local network for the
  computer, as with Bonjour. Coven asks it to look while no local address answers,
  so a printed code with old addresses still works on the computer's own network.
- Call `computer_needed()` when the app comes to the front or the person opens
  something that the computer has. A device that waits between two tries then
  tries at once.
- An invite takes `InviteAccess::Keeper`. There is no account to share
  with and no key to hand over.
- A device accepts the computer by its public key, which the codes carry, at
  whichever address it answers. Coven makes the key pair at setup and keeps it in
  that computer's custody. With the private key lost, set the store up anew: no
  other device accepts another key.
- The computer lets in the devices that the store's history has. It refuses a
  device that history stopped, and tells it why
  ([Sharing](/docs/sharing#provider-access)).
- While no address answers as that computer, the sync state is
  `ComputerNotReached`, and it counts what this device hasn't sent. The state
  clears once the computer serves the store again.
- The store needs that computer. Coven refuses to remove its device, or the
  member whose device it is, with `OperationRejection::KeepsStore`. The
  `keeps_store` column of `coven_devices` is 1 for that device.
- `delete_store` and `discard_store` delete the storage with the store. Tell the
  person before you call one.
- `reset_device` and `restore_device` leave the storage as it is.
- With the folder gone, requests fail with `StorageFailure::ContainerNotFound`.
  Coven never makes an empty one in its place.
- `coven_library_bytes` gives the folder's size in its `storage` row.

## A storage service

A storage service is a program that the maker of an app runs for households with
no cloud account they want to use. The service stores the store's encrypted
objects and has no key that opens one. Coven has the service's rules, in the crate
`coven-service`, and runs no service itself.

```rust
let address = ServiceAddress::new("https://cloud.example.net")?;
handle.setup_storage_service(address, permit, show_setup_step).await?;
```

The person makes no account. A *permit*, which whoever runs the service signs,
names the store, how many bytes it may store, and the day that amount ends. How a
person gets a permit is the app's business.

- Objects of up to 64 KiB go through the service. Larger ones go straight between
  the device and the service's storage supplier, by links that the service signs.
  No device gets a key of the supplier.
- The service decides what is at each path, so one device wins slot 41 whatever
  the supplier does.
- The service lets in the devices that belong to the store. A device that claims
  a slot tells it what the slot's entry changes, such as Ben's removal. The
  service refuses his next request, and his phone stops for good.
- An invite takes `InviteAccess::Keeper`, and a restore needs the restore code
  alone.
- `storage_amount()` tells the amount, its end and what is used. Once the store
  has used up its amount, or the amount has ended, new files fail with
  `StorageFailure::StorageFull`, and stay queued. Rows still sync, and so do files
  of bound references, such as covers. The service deletes nothing.
- `present_storage_permit(permit)` gives the service a later permit.
- The service limits each store's requests and downloaded bytes. When a store
  passes a limit, its devices get `RateLimited`. The limit on downloads delays
  downloads alone.
- A store can't move to a service or away from one.

[Threat model](/docs/threat-model#a-storage-service) says what whoever runs the
service sees.

## S3 services

S3 is a protocol many services implement, and they differ on exactly the
points coven depends on: which header makes a write create-once, whether
multipart uploads honour it, how objects are dated. Garage, for example,
accepts a write to an occupied name, so it can't hold a store.

coven describes a service's behaviour as data,
[`S3Settings`](rustdoc:struct:coven::S3Settings), one choice per behaviour. A
location's `profile` picks them:

- **none:** the endpoint's host picks the service. No endpoint is AWS,
  `storage.googleapis.com` is Google Cloud Storage, and hosts ending in
  `.r2.cloudflarestorage.com` are Cloudflare R2;
- **a known service by name** (`S3Profile::Named`): `Aws`, `Gcs`, `R2`, or one
  of the self-hosted `RustFs`, `SeaweedFs`, `CephRgw` and `VersityGw`, which have
  no fixed hostname;
- **custom settings** (`S3Profile::Custom`).

An endpoint that matches no known host and names no profile is detected at
setup, and its settings are recorded as the location's custom profile, so the
restore code and every other device use the same ones.

**Detection.** `handle.detect_s3_settings(..)` probes a bucket with the
person's key, writing only fresh objects under the store's `.coven-check`
prefix and deleting them afterwards. Its [`S3Detection`](rustdoc:struct:coven::S3Detection)
holds the detected settings and one result per probe, so an app with an
advanced-settings screen can prefill it, and `detection.check(&settings)` says
whether an override agrees with what was observed. Setup runs detection on
every S3 location anyway and refuses settings that contradict it, naming the
first failed check: `CreateOnce`, `MultipartCreateOnce`, `PublicationTime` or
`Behavior`. A service no setting makes safe, such as Garage, fails
`CreateOnce`.

### A bucket of its own

Each member has their own S3 access key, made by hand in the service's
console. Some services can limit a key to a folder inside a bucket and some
can't, and coven never sees the key's policy, so it takes every key to reach
the whole bucket: a member of one store could delete another store's objects
in the same bucket. So **every S3 store has its own bucket from creation**.
Creating a store in a bucket that holds anything else, another store or anyone's
other files, fails with `StorageFailure::OwnLocationRequired`. Ana creates
Household in the bucket `household`; creating Garden in that bucket is refused,
so Garden gets the bucket `garden`.

### Versioned buckets

A versioned bucket can break create-once in a way one-at-a-time tests don't
see: a versioned Ceph RGW bucket accepted two racing creates of one name as
separate versions. So setup reads the bucket's versioning state, and `Enabled`
or `Suspended` requires the profile to be certified with versioning on;
otherwise setup fails with `StorageSetupError::S3VersioningUnsupported`. Setup
never changes the bucket's versioning.

### Certification

A service is *certified* when coven's live suite has raced many writers against
a real bucket and every race kept exactly one winner. Racing matters:
SeaweedFS 4.48 refused occupied names one request at a time, but two racing
multipart completions of one name both succeeded, so its profile now publishes
every object by a conditional copy, which passed.

| Service | Certified |
| --- | --- |
| Google Cloud Storage | yes, versioning off only |
| Cloudflare R2 | yes (R2 has no versioning) |
| RustFS 1.0.1 | yes, versioning off and on |
| SeaweedFS 4.48 | yes, versioning off and on, publishing every object by copy |
| Ceph RGW 20.2.4 | versioning off only |
| Versity Gateway 1.9.0 | yes, versioning off and on |
| AWS S3 | no: there is no live account to run against |

Certification never skips setup's own checks. Every S3 location, certified or
not, runs them.

**Clock skew.** S3 signs requests with the device's clock. When a service
answers `RequestTimeTooSkewed`, coven retries once using the offset the
response's date gives; if that still fails, it reports
`StorageFailure::ClockSkew`.

**Member keys.** The person makes and deletes each member's S3 key in the
provider's console. [Sharing](/docs/sharing#s3-access-keys) covers it.

## Large objects

A file or writes slot up to the provider's single-request limit, or 32 MiB,
whichever is less, goes up in one create. A larger one goes up in parts. Where
the provider's own resumable upload keeps unfinished parts invisible, refuses an
occupied name and dates the object by when it was complete, coven uses it:
Dropbox's upload sessions, CloudKit's atomic save, and conditional multipart
completion on most S3 services. Where it doesn't, coven uploads to a private
temporary at `<store>/.coven-uploads/<device>/<session>` and publishes it with one copy
that refuses an occupied name: OneDrive always, and AWS and GCS for multipart
uploads. On a computer that keeps the store, coven collects the parts in a file at
that same path inside the storage folder, and publishes it with one rename that
refuses an occupied name.

One S3 copy moves at most 5 GiB, so on a profile that publishes by copy (AWS,
SeaweedFS) a larger object fails with `StorageFailure::CopyTooLarge` before any
request.

## Errors

Every storage failure carries one [`StorageFailure`](rustdoc:enum:coven::StorageFailure)
classification through setup, sync status, uploads and reads, inside a
[`StorageError`](rustdoc:enum:coven::StorageError) that keeps the provider's
native cause. `Network` is no route, a timeout or an interrupted response;
`Authentication` and `PermissionDenied` are refused credentials or access;
`QuotaExceeded`, `RateLimited`, `NotFound`, `AlreadyExists`, `ContainerNotFound`
and the rest name what the provider said. `error.retryable()` is true only for
network interruptions and throttling. A provider's response body is never
printed, because providers can echo credentials.

## What a store costs

A quiet pass makes two requests: the next slot, which is missing, and the
floor. Each kind of work adds its own:

| Work | Adds |
| --- | --- |
| a slot arrives | its read |
| a claim | its create, and a floor read after it lands |
| losing a race | the occupied slot's read, and each further attempt |
| admin preparation | its actual requests: key copies, access changes, snapshot uploads |
| a snapshot | its upload and its announcement |
| a reload | the floor's snapshots, and the slots after them |
| deleting history | one conditional floor write, and the deletes |
| files | their own reads, upload parts and deletes, outside the pass |

A device far behind finds the end of the sequence in a logarithmic number of
existence checks, then reads each slot it still needs or reloads from
snapshots. Provider metadata requests, redirects, listing pages, upload parts
and retries are counted separately.
