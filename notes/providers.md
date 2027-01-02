# Providers: terms and the S3 services coven doesn't name

Why coven reaches each provider the way it does, from the providers' own
terms, and what the documentation of S3 services coven has no profile for
says about them. Section numbers point into [spec/coven.md](../spec/coven.md);
certified S3 services and their evidence are in
[spec/s3-certification.md](../spec/s3-certification.md). Nothing here was
tested live unless it says so.

## What the terms require

- **Each member signs in with their own Dropbox account.** Dropbox's
  developer terms (§2.6(c)) forbid using "any Dropbox login credentials or
  access tokens in a manner that allows multiple users of the Developer App to
  access a single Dropbox account". So a shared store is a folder each member
  mounts in their own account (§20.2), and a restore code carries the storage
  location but never a sign-in token (§13.1): a code that moved the owner's
  token to another person would break that term.
- **CloudKit only on Apple platforms.** Apple's developer agreement licenses
  the iCloud service to "Applications", software "for specific use with an
  Apple-branded product running iOS, iPadOS, macOS, tvOS, visionOS, or
  watchOS", and to "Web Software" with feature parity to such an app. An
  Android, Windows or Linux app is neither, so CloudKit Web Services from one
  falls outside the license. Coven builds CloudKit in on Apple platforms only;
  other platforms refuse it at setup with `StorageFailure::ProviderUnavailable`
  (§20.2).
- **Each app registers its own keys.** Dropbox: developers who wrap its
  platform for others "must still sign up for their own Dropbox app key", one
  key per app (one app on several platforms may share one). Apple: an app may
  not share its iCloud entitlement "with any third party", so each app has its
  own CloudKit container. OneDrive: each app registers its own client. Coven
  ships no key, client or container of its own; the app embedding it supplies
  them.
- **Usage counts against the member's own account** (§20.1). Dropbox
  documents its rate limits per user who linked the app, and bills no API
  use. CloudKit's private and shared databases count against the user's own
  iCloud storage, or the zone owner's; its public database counts against the
  app's container, and Apple says a user "can't do anything about" it when
  full. Google counts every Drive API request against the app's Cloud project,
  which is why coven has no Drive provider; GCS through S3 bills the bucket's
  owner.

## S3 services without a profile

Coven names seven S3 services (§20.7); any other endpoint is detected and
checked at setup, and refused if it fails. What the documentation of other
services says on the points coven depends on:

| Service | Create-once (single PUT / multipart) | Consistency | Price per TB-month; egress | Finest member key scope |
|---|---|---|---|---|
| Wasabi | not documented | "always consistent" | $7.99; free up to stored; 1 TB and 90-day minimums | prefix (AWS-style IAM, `s3:prefix`) |
| Hetzner Object Storage | PUT implied, multipart unknown (runs Ceph RGW); unsupported on versioned buckets | not documented | €6.49 a month including 1 TB stored and 1 TB egress | bucket, through a bucket policy; no API makes keys (console only) |
| Scaleway | yes / yes | strong, including listings | €8–16; 75 GB of egress free | prefix through a bucket policy, only with a project of its own |
| Storj | yes / yes, from its gateway's source | strong read after write | $7; $7 per TB egress | prefix (the restriction is computed locally on an access grant) |
| Tigris | yes / not documented; a Global bucket is consistent only per region, so use a single- or multi-region one | strong for single- and multi-region buckets | $20; free | bucket |
| OVHcloud | yes / yes; its source checks with a HEAD before writing, a possible race | not documented | about €7–14; free | object prefix through a user policy |
| Linode / Akamai | not documented; runs Ceph, completion likely unchecked | strong, including listings | $5 a month including 250 GB, then $20 | not checked |

### Expected to be refused

Setup refuses a service that accepts a write to an occupied path, and these
are expected to fail that check:

- **Backblaze B2** answers conditional writes with 501. Coven refuses it as an S3
  service, and a storage service can still keep files there
  ([below](#backblaze-b2-under-a-storage-service)).
- **DigitalOcean Spaces** documents `If-None-Match` for GET and HEAD only.
- **Cubbit** accepts the conditions and ignores them, overwriting the object.
- **Supabase Storage** always overwrites, by its source.
- **OpenStack Swift before 2.36** (Infomaniak among others) answers 501.
- **Alibaba Cloud OSS** answers 501.
- **Garage** ignores `If-None-Match` and `If-Match` on every write: they are
  parsed only for GET, HEAD and a copy's source, while PutObject,
  CompleteMultipartUpload and a copy's destination insert unconditionally
  (`src/api/s3/put.rs`, `multipart.rs`, `copy.rs`). Its documentation calls
  conditional writes impossible without consensus. Setup refuses it with
  `CreateOnce`, and the certification suite fails it (spec/s3-certification.md).

### MinIO

MinIO has no profile. Its community repository is archived (last release
2025-10-15); its successor, AIStor, is a separate product. An endpoint
running it is detected and checked like any other unnamed service.

## Backblaze B2 under a storage service

A storage service (§20.11) decides itself what is at a path, so it needs less of
its storage supplier than an S3 store does. What Backblaze's S3 interface did in
live tests on 2027-01-02, in a bucket in us-east-005:

- **Conditional writes:** PUT, copy and multipart completion with
  `If-None-Match: *` get 501. Some clients see the connection of the PUT close
  instead.
- **Signed upload links:** a link whose signature has the size refuses another
  size and another name with 403. It works again until it ends, also with other
  bytes of that size. With `x-amz-checksum-sha256` signed too, other bytes are
  refused: 400 `BadDigest` when the header has the signed sum, and 403 when it has
  another or is missing. Parts of a multipart upload behave alike, and the same
  part can be sent again until the upload completes.
- **A link to a part dies with its upload.** After the completion or the abort it
  gets 404 `NoSuchUpload`. A second completion and a second abort get the same.
- **Completion** names the object's version in `x-amz-version-id`. A wrong ETag
  gets 400 `InvalidPart`. After a completion whose reply was lost, a HEAD of the
  name gives the version.
- **Signed download links** work for a whole object, for one version and for one
  range. With `range` signed, another range and none get 403. A link that ended
  gets 401.
- **A transfer that began outlasts its link.** A read of 64 MiB by a link of 4
  seconds took 16 seconds, and each byte came.
- **Deletion:** a deleted or replaced object stays as an old version until someone
  deletes the version. Nothing removes old versions by itself. Deleting a version
  that is gone succeeds.
- **Time to the first byte,** from a Mac on a home connection: a median of 78 ms
  on an open connection and 128 ms on a new one.
- Backblaze closes idle connections now and then, and a request on one fails
  without an answer.
- **Requests signed in the query** work with no other header for each request that
  a service sends: a POST that begins or completes an upload, a DELETE, a HEAD, and
  the listings of an upload's parts, of unfinished uploads and of versions, by a
  prefix. A Cloudflare Worker's `fetch` sends them unchanged.

coven's storage suites passed on 2027-01-02 through a service that ran the rules in
a Cloudflare Durable Object over this bucket (Appendix E.14), with 500 races
between 2 and between 8 writers that had one winner each.

**Usage doesn't count against a member's own account** at a storage service, as
§20.1 asks of each other provider. The service's own limits on each store take
that place.
