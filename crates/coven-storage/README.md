# coven-storage

Encrypted object storage for S3, Dropbox, OneDrive, native
CloudKit on Apple platforms, a storage service that keeps stores, and a folder on
the computer that keeps a store, with the server and the client by which other
devices reach that folder. This crate owns provider requests, transfer sessions, account
sharing and recipient acceptance. Sync owns sequence claims, member/invite accounting, retention eligibility
and adjacent-chunk grouping.
Credentials and session recordings are supplied by owners; this crate does not
commit key custody or database state.

## Object and transfer contract

Every path and listing prefix begins with the canonical store UUID. Stores can
share a provider location without sharing object names, except on S3: there a
store has the bucket to itself, its paths start at the bucket's root, and
creating it refuses a bucket holding anything else (§20.7). Writers compete for shared sequence slots. `create` refuses an occupied path with
`AlreadyExists`; the caller counts a retry as stored only after comparing the
occupant's complete bytes (§5.1). Only `<store>/floor` can be replaced, conditioned
on the fetched native revision; a stale condition returns `Conflict`. Slots use
`<store>/seq/<n>` and exact reads. Stored files use foundation `ObjectId` UUIDs. Listings
serve file scans and provider setup, not sequence discovery. A range is half-open and must fit
inside the complete object; callers may combine neighbouring encrypted chunks
in a request up to 1 MiB.

`single_request_limit` exposes the adapter's body threshold: S3 5 GiB,
Dropbox 150 MiB, OneDrive 250,000,000 bytes, CloudKit 8 MiB, the folder on
the computer that keeps a store 8 MiB, and a storage service 64 KiB. OneDrive uses
a decimal byte count conservatively from its published MB value; these are
adapter routing thresholds, not live measurements of server enforcement.
[OneDrive content upload](https://learn.microsoft.com/en-us/graph/api/driveitem-put-content?view=graph-rest-1.0).
Creates past it, or
past 32 MiB on any provider (`goes_in_parts`), use
resumable or multipart transfer for every object family, including writes and
snapshots. Transfer failure aborts the unfinished session; `StorageError::Cleanup`
retains both causes if abort fails too. Floor pointer replacements use one conditional request; an oversized
replacement returns `SingleRequestTooLarge` before any mutation. This is a provider transfer
limit, not a format bound.
For crash continuation, callers begin a session, commit its secret
recording, and retain the bytes. Resume asks the provider for confirmed progress;
`restart_upload` begins a new session at the same destination and total length
after expiry, with zero confirmed bytes; a completed session cannot restart.
Decoding validates the provider, location, state variant, nonempty identifiers,
part counts/sizes and confirmed offset. A session for another location is
refused before a request.
Sessions cannot target the floor. Lost completion replies are checked against
the immutable destination or the provider's publication identity. Abort accepts
already closed or absent sessions and preserves published objects. An S3
recording without its native upload ID, whose first part may have started an
upload whose reply was lost or never recorded, recovers or aborts by aborting
every upload at its name, only where that name is its own: its private staging
path, or a destination in its device's file or snapshot folders. At a shared
destination it aborts nothing and lists nothing: it reads the destination. Its
own marker there means its bytes are published; another object is
`AlreadyExists`; an empty destination starts a fresh session at the same name,
beside the upload the lost start may have begun, which can never publish. It
never aborts another claimant’s upload.
OneDrive records a temporary UUID under `<store>/.coven-uploads/<device>/`, uploads there,
then publishes with a conflict-refusing server-side copy and waits for its monitor.
Successful and definitively refused copies delete the temporary; failed deletion
keeps the recording incomplete. Abort deletes it as part of session cleanup.
Published-object listings exclude this reserved namespace.

`list` follows every provider page and returns path, encrypted byte size and
provider storage time, rejecting missing or malformed metadata. Dropbox uses
`server_modified`, OneDrive
the top-level `lastModifiedDateTime`, CloudKit the publication record's server
time, and S3 `LastModified`. The folder on the computer that keeps a store has
each object's time in the object's file, read from that computer's clock as it
publishes. OneDrive copy preserves the temporary's creation
time, so its modification time records publication. AWS's native multipart
timestamp records initiation and remains a publication-time limitation (§20.6).
Writes slots can go up in parts; a provider profile must supply
complete-publication time through conditional completion or conditional copy.
[AWS metadata documentation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html).

Bootstrap reads slot 1 or the floor's authenticated store snapshot before
committing the connection. The storage join checks exact floor status without
listing a device directory; the floor may be absent before retention. Other stores and unrelated root
content are outside the store's namespace. Provider folders inside that namespace
must be ancestors in coven's layout; empty layout folders left by interrupted
uploads contain no stored objects. The provider check removes its test object
even after an unconfirmed create and retains both operation and cleanup failures.
Changing an established store's location returns `LocationChangeUnsupported`.
Storage exposes `delete`, not a deletion-rights query: sync chooses the deleting
device under §16.6. A refusal retains its native cause.

## Provider operations and test evidence

Each provider has a sibling `_tests.rs` suite. HTTP providers use local servers;
CloudKit tests its native conditional operation construction, payloads, completion
callbacks, naming, metadata and NSError conversions, with ignored
[signed-host conformance tests](cloudkit-live.md) for framework operations. The shared conformance suite exercises
slot creation and identical retries, immutable replacement refusal, floor
conditional updates and stale revisions,
whole and range reads, prefix listing, repeated deletion, and independent stores
using the same slot numbers in one location.
Provider-specific suites exercise recorded sessions, lost replies, expiry,
sharing authority and error causes. Passing a stub does not prove a provider's
server-side guarantee.
S3 selects shared behaviors from the const [profile table](src/providers/s3_profile.rs).
The ignored `s3_certification` test reads `COVEN_LIVE_S3_ENV`, detects native
behavior, exercises the adapter and deletes its live objects and uploads. GCS
and R2 passed suite version 1 on 2026-10-13; AWS remains uncertified without a
live account. See the [procedure](../../spec/coven.md#e6-running-the-certification-suite)
and [raw evidence](../../spec/storage-certification.md).
Every live test that reads an env file (`COVEN_LIVE_S3_ENV`,
`COVEN_LIVE_DROPBOX_ENV`, `COVEN_LIVE_DROPBOX_B_ENV`,
`COVEN_LIVE_ONEDRIVE_ENV`, `COVEN_LIVE_SERVICE_ENV`) reads it through one reader that fails the run on a
setting its loader does not read, so a misplaced setting is never silently
ignored. Process settings such as `COVEN_LIVE_S3_PROFILE` stay in the
environment.

| Provider | Objects and listing | Recorded uploads | Sharing and recipient access |
| --- | --- | --- | --- |
| [S3](src/providers/s3.rs) | Profile-selected conditional PUT, floor PUT with the observed ETag or generation, `GetObject`/Range, paged listing V2 or V1, `DeleteObject`. R2 ignores checksums without stated scope. | Native multipart ID, part ETags and unique publication metadata; paged `ListParts`, conditional completion (AWS/R2) or conditional copy from a recorded temporary (GCS), and HEAD recovery. | Explicit member access key, made in the provider's console; grant/sign-out return console instructions; the person deletes keys in the console. The member policy guided console steps show is in [`s3_member_policy.rs`](src/providers/s3_member_policy.rs). No credential discovery. |
| [Dropbox](src/providers/dropbox.rs) | App-folder-relative or namespace-scoped strict add or revision-conditioned update, download/Range, recursive paged listing, delete. | Start/append/finish, offset recovery, immutable-byte completion verification; close for cancellation. | App folders reject sharing. Shared namespaces use owner checks, direct/inherited member pages, viewer updates and asynchronous removal. Recipient mounts the invited shared folder. |
| [OneDrive](src/providers/onedrive.rs) | Path parents, conflict-refusing content PUT, floor PUT with If-Match, preauthenticated download/Range without bearer, recursive paged children excluding temporaries, delete. | Recorded temporary UUID and native upload URL, bounded/multiple missing ranges, conditional copy and monitor, immutable-byte recovery verification; cancellation and temporary deletion. | Account-drive ownership check, permission pages and account identity resolution; only exclusive target-account permissions deleted. Invite carries native share token for recipient redemption. |
| [CloudKit](src/providers/cloudkit.rs) | Canonical paths as record names in a custom zone; create-once and retained-change-tag replacement, bounded CKAsset reads, paged prefix queries and server publication dates. | Recorded session UUID and 8 MiB asset parts; each part and confirmed boundary saved atomically; destination creation and session publication saved atomically. | Current account compared with zone owner; private read/write zone CKShare, participant removal, share metadata validation and native acceptance. |
| [The keeping computer](src/providers/own_computer.rs) | One file per object, with its time, id and revision in front of its bytes; a flushed file gets its name in a rename that refuses an occupied one, floor replacement at the observed revision, folder flush before each answer, delete. | Recorded session UUID and 8 MiB parts in one file under `.coven-uploads`; a flush confirms each part, and a rename publishes the file. | None: grant and revoke return `InvalidConfiguration`. The server lets a device in by the store's history ([`access.rs`](src/computer/access.rs)). |
| [Another device's computer](src/computer/client.rs) | Each operation is an exchange on a TLS 1.3 connection ([`wire.rs`](src/computer/wire.rs), format.md D15), which either end accepts by its public key alone. [The server](src/computer/server.rs) runs it on the folder as above. | As on the keeping computer, one part in an exchange. | None, as above. |
| [A storage service](src/providers/storage_service.rs) | One signed request for each operation ([format.md D16](../../spec/format.md#d16-the-requests-to-a-storage-service)), with an object of up to 64 KiB in it. The service orders a store's requests and answers a larger read with a link to its supplier. | The device makes the upload's UUID and records it. Each part is a PUT to a link that the service signs for its length and SHA-256; the service lists the parts that arrived and completes the upload. | None, as above. The service lets a device in by what the members' devices tell it ([§14.2](../../spec/coven.md#142-provider-access)). |

OAuth uses each device's account and one presenter-based flow. The presenter
opens an authorization URL and returns the complete redirect or cancellation;
state-bound PKCE, redirect checks, code exchange and refresh stay inside coven.
The desktop presenter opens the system browser and owns the loopback listener.
iOS and Android apps supply their native sign-in sheet. Restore codes carry
provider locations, never S3 keys or OAuth tokens. Microsoft uses the common authority for personal and
work/school accounts. After custody commits refreshed tokens, the owner calls
`set_oauth_tokens`; tests verify the next request on the same adapter uses them.

Dropbox creation explicitly selects `DropboxLocation::AppFolder` or
`SharedFolder`; the app supplies the corresponding registered key. App-folder
paths omit `Dropbox-API-Path-Root` and cannot be shared. Changing that choice
requires relocation, which this API does not perform. Token custody records
the issuing client and granted access; refresh uses the same registration.

The opt-in `provider_access_live_dropbox_app_folder` test uses
`COVEN_LIVE_DROPBOX_ENV` to create, reopen and remove a store with an
App-folder app, through the production OAuth flow and adapters.

Sharing is per account. Sync must keep an account shared while a member or an
owner's open invite still needs it. Storage retains grants that also reach other
accounts and returns actionable `RetainedAccess` details. It never
removes the owner. Repeated revocation may remove a concurrent re-invitation, as
the protocol permits. Unknown account identities are reported, not guessed. An ID-only OneDrive
grant with no mapping to the requested email remains accessible and is returned
as `UnidentifiedAccount`; automatic revocation of arbitrary aliases is not
established by these tests. OneDrive resolves identities across all permission
pages and keeps email-bearing grants until dependent ID-only removals succeed,
so retries can identify them. Business/SharePoint do not return `inheritedFrom`;
the explicit-inheritance stub cases do not establish native inheritance handling
there, and native mutation refusals are preserved.
[Microsoft permission fields](https://learn.microsoft.com/en-us/graph/api/resources/permission?view=graph-rest-1.0).
`StorageInvitation` records only native recipient-acceptance material, not a
per-invite grant identity; ordinary formatting redacts its secrets.

Before changing sharing, adapters check Dropbox's folder `access_type`,
OneDrive's current-account drive id, or CloudKit's current user record id
compared with the recorded zone owner. A non-owner gets `NotStoreOwner` (`PermissionDenied`) before any
mutation. Owner-only sharing is coven's rule, not every provider's: Dropbox
editors (under the `editors` ACL update policy) and CloudKit administrators (OS
26 and later) could also change sharing (spec §13.2). Inviting the owner's own account gets `InviteeIsStoreOwner`. Dropbox
(the folder member with `owner` access) and OneDrive (the signed-in `mail` or
`userPrincipalName`) refuse before any mutation. CloudKit's participant lookup
gives the owner's own address no user record, so the adapter learns it from
the saved share: CloudKit drops the added participant and only the owner
remains. S3's console-key instructions need no account-ownership check.
Dropbox pages
direct and inherited memberships separately, removes only direct account
membership, waits for its native removal job and reports group/parent access.
Viewer upgrades use `update_folder_member`; a pending viewer without an account
id gets `AccountIdUnavailable` (`Refused`) and retains its invitation.

Joining checks invitation location and provider before onboarding, then verifies
readability. Dropbox mounts the shared namespace; OneDrive verifies the share's
drive/folder before redemption; CloudKit validates metadata before native
acceptance. Removal while joining returns the provider's permission failure;
an admin can invite again. The facade verifies coven's identity and commits keys
and credentials only after bootstrap succeeds.

`MemoryStorage::builder()` supplies a shared test location and byte-sized transfer
limits; `.clock(...)` controls publication timestamps and token expiry.
Its sessions are named when begun and started by their first part, as S3's
are, and a plan at a path in its device's own folders ends what its first part
may have started. Its `Faults` can lose a session's start, part or completion
replies and expire pending sessions.
Completed uploads discard pending parts and retain their immutable publication
identity. `MemoryStorage::for_recipient(owner, email)` shares the backend with a
separate account and sign-in; grants and acceptance govern its reads, writes and
uploads. Revocation leaves the owner and other recipients untouched. Clones
share their account's sign-in, and replacement OAuth tokens govern subsequent
calls on the same adapter. S3 keys are outside this account-sharing fake. It
does not implement provider HTTP or substitute for the provider suites.

## Native limitations and unchecked boundaries

- Dropbox's documented viewer-update selector needs a native account ID. A
  pending viewer without that ID receives typed `AccountIdUnavailable` and
  retains the invitation. An in-place upgrade for that case has not been
  established. [Official sharing schema](https://github.com/dropbox/dropbox-api-spec/blob/main/sharing.stone).
- CloudKit calls Apple's framework through `objc2-cloud-kit` and `block2`, awaiting
  completion handlers through oneshot channels. Setup takes the entitled container
  identifier, obtains the owner and creates a store-specific custom zone. Other
  platforms return `ProviderUnavailable`. A Mac program without the iCloud
  entitlement gets `InvalidConfiguration`: the adapter reads the program's
  entitlement through `objc2-security` before the first `CKContainer` call. Query
  completeness uses the common one-hour listing margin; this is coven's assumption,
  not an Apple indexing deadline. The native operations and account sharing require the ignored
  [live tests](cloudkit-live.md); those have not been run.

The opt-in OneDrive live suite checks a personal account: conditional copy above
the single-request threshold, exact bytes, publication time bracketed by markers,
time stability for at least ten minutes, hidden unfinished uploads, temporary
cleanup, create-once behavior, replacement revisions and listings.
Not checked: OneDrive Business accounts, S3 console policies or SigV4 principal
isolation, real browser consent, arbitrary account aliases, mobile/non-macOS
execution, and provider versioned-bucket cleanup. Database/sync and key-custody transactions,
retention scheduling, chunk authentication/cache and chunk grouping are outside
this crate's audit.
