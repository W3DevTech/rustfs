# Google Drive Client and ILM Tier

**Use this when:** you change `crates/gdrive-client`, the Google Drive warm backend, the `gdrive` tier configuration or its persisted encoding, the transition-source provenance metadata, `PUT /rustfs/admin/v3/backup/lifecycle`, or the restore job and its routes; or you must decide whether a mixed-version fleet may hold a Drive tier.

**Source of truth:** `crates/gdrive-client/src/lib.rs` (client surface and error classes), `crates/backup/src/` (backup core: `status.rs`, `layout.rs`, `worker.rs`, `reconciler.rs`, `restore.rs`, `storage_api.rs`), `rustfs/src/app/backup_restore.rs` (restore write path), `crates/ecstore/src/services/tier/warm_backend_gdrive.rs` (layout, identity, trash), `crates/ecstore/src/services/tier/tier_config.rs` (`TierGDrive`, redaction), `crates/ecstore/src/services/tier/tier.rs` (credential merge, persisted encoding, backend identity), `crates/ecstore/src/set_disk/transition_gdrive_tests.rs` (end-to-end transition contract), `rustfs/src/app/bucket_usecase.rs` (`merge_tier_ttl_rule`), `rustfs/src/admin/handlers/tier.rs` (`PutTierTtlLifecycle`). Operator procedure: [Google Drive tier operations](../operations/gdrive-backup.md).

This document covers the Drive client, the Drive ILM tier, and the backup core (status records, leader-only reconcile, uploader). The backup admin API and metrics, and the restore job, are specified in the sections below.

## Boundaries

- `crates/gdrive-client` is a leaf crate: it depends on no other RustFS crate. It owns service-account authentication (scope `drive`), `supportsAllDrives=true` on every call, resumable upload, ranged download, request pacing, retry with backoff, and error classification. `FakeDrive` (feature `test-util`) is the in-process Drive used by every test above the client.
- The warm backend lives in `crates/ecstore` behind the cargo feature `gdrive` (off by default in `rustfs-ecstore`, on by default in `rustfs`). A build without the feature still decodes, redacts, and re-encodes a `gdrive` tier so its configuration survives; `new_warm_backend` answers `501 Not Implemented` for it.
- The warm backend never needs the network to be constructed: the tier folder is resolved on first use.

## Drive layout

```
<folder_id, or the Shared Drive root>/tier/<tier name>/<prefix segments>/<object file>
```

- The file name is the transition object name with `%` and `/` escaped, because Drive does not document that `/` is accepted in names and names are not unique within a folder.
- There is deliberately **no deployment-id level**. Every read and delete verifies that the file sits in this tier's folder under this object's name, so the folder path is part of object identity. A deployment-ID level would tie every stored object to an ID that is not recorded in its metadata, and a deployment rebuilt under a new ID could no longer read its tiered objects. Isolation between deployments that share one Shared Drive comes from distinct `folderId`, `prefix`, or tier name; two deployments must not share all three, because `in_use` and name probes would see each other's files.
- Folder and file names are limited to 255 bytes without control characters (the documented Drive limit is unknown; 255 is the conservative ceiling).

## Identity and deletion

- The remote version of a transitioned object is the **Drive file ID**. It is never empty and must match `[A-Za-z0-9_-]{1,128}`; `validate_remote_version_id` rejects anything else before remote I/O.
- The stored ID is untrusted metadata. `get`, `remove`, and exact probes fetch the file and require: not trashed, not a folder, name equal to the object's escaped name, and the tier folder among its parents. A mismatch is `InvalidData`, never a read or a trash of the foreign file.
- An empty remote version (legacy or probe path) resolves by name and fails with `InvalidData` when more than one live file matches.
- `remove` and `remove_exact` **trash** the file; they never call Drive `delete`. A trashed file is not served and is idempotent to remove again. Trashed items still count toward the Shared Drive item cap until Drive purges them.
- `get` reads the requested range into memory before returning it (the read is bounded by the expected length, and a short read is `UnexpectedEof`). A whole-object GET of a very large Drive-tiered object therefore needs memory proportional to the object size.

## File metadata

Each tier file carries only `appProperties` (each key plus value at most 124 bytes):

| Key | Value |
|-----|-------|
| `rfs_kind` | `tier` |
| `rfs_tier` | tier name (omitted if it cannot fit) |
| `rfs_kh` | lowercase SHA-256 hex of the source object key |
| `rfs_b` | source bucket (when known and it fits) |
| `rfs_v` | source version ID (when the version is not null and it fits) |

`rfs_b` and `rfs_v` come from the transition upload metadata. `transition_object` writes `transition-source-bucket` and `transition-source-version-id` under both `x-rustfs-internal-` and `x-minio-internal-` prefixes (`metadata_compat::insert_str`). The S3-family warm backends drop every internal key except the two transition IDs, and the GCS backend ignores the map, so the keys reach only backends that read them. Dropping a value that does not fit is correct: provenance is a recovery aid and never a reason to fail a transition. The caller's content type is never forwarded to Drive, because a `google-apps` type would make Drive convert or reinterpret the upload.

## Credentials

- `TierGDrive.creds` holds the service-account JSON. It is redacted in `TierConfig::redacted`, in `Debug` output, and in the tier list response; errors never echo key material.
- Credentials are stored in the tier configuration like the GCS tier's (unsealed). Add and edit validate that the JSON has `"type": "service_account"`.
- `EditTier` rotates the key through the madmin `creds` field (base64 service-account JSON). Static access/secret keys and AWS role fields are rejected for a Drive tier. A failed edit leaves the stored credentials unchanged.
- The backend identity of a Drive tier is the destination (Shared Drive, root, prefix), not the service account, so rotating the key keeps leases and recorded transitions valid while still replacing the driver.

## Opaque remote versions and the fleet gate

A Drive file ID is not a UUID, so persisting it as a transitioned object's remote version needs the existing operator-attested fleet capability gate that also covers other opaque-version tiers: `RUSTFS_TIER_REMOTE_VERSION_STATE_WRITE=true` and `RUSTFS_TIER_REMOTE_VERSION_STATE_FLEET_CONFIRMED=true` on the writing node, plus a current live fleet proof (see [Tier / ILM transition debugging](../operations/tier-ilm-debugging.md) and [ILM tiering persistence contracts](ilm-tiering-persistence-contracts.md)).

- With the gate closed, `transition_object` fails with `Unsupported` ("opaque remote tier versions require the operator-attested live fleet capability gate"), trashes the file it just uploaded, and leaves the object local and readable. Every transition attempt repeats this until the gate opens, so the symptom of a missing gate is a Drive tier that never moves data and uploads, then trashes, each candidate.
- The confirmation flag is an operational contract, not discovery: set it only after every node that can write or read transitioned-object metadata supports remote version state.
- Recovery and cleanup of an ambiguous Drive candidate also fail closed while the proof is absent or stale; they never delete a guessed ID.

## Persisted encoding and mixed versions

A Drive tier is stored in the external tiering blob as tier type code `5` using the compatible-backend payload: `bucket` is the Shared Drive ID, `endpoint` is the optional folder ID, `secret_key` is the service-account JSON, `prefix` is the prefix. The wire layout is unchanged.

**Fleet gate.** A node whose build predates the Drive tier decodes code `5` as `Unsupported` with no payload, and the next tier-configuration save from that node rewrites the entry as `Unsupported`, destroying the Drive configuration and credentials. A node built without the `gdrive` feature preserves the configuration but cannot serve a GET for an object tiered to Drive. The remote versions are opaque Drive file IDs, so no other backend can resolve them either. Therefore:

1. Every node must run a build that includes `gdrive` before a Drive tier is added or the TTL rule is installed.
2. Do not downgrade or replace a node with a build lacking the feature while any object is transitioned to a Drive tier.
3. Treat `gdrive` in the node's enabled build features (reported at startup) as the readiness signal for each node. There is no server-side capability negotiation for this tier type.

## Error and retry contract

`DriveError` classes drive behavior: `RateLimited` and `Transient` retry with exponential backoff and jitter (default 5 retries, 1 s base, 32 s cap, 10 requests per second client-side); `DailyUploadLimit`, `ItemLimit`, `StorageQuota`, `InvalidRequest`, and `NotFound` do not retry. At the tier boundary `NotFound` becomes an S3-style 404 `NoSuchKey` and `Auth` becomes a 403 `AccessDenied` response, so existing tier callers classify them like any other remote-tier error; everything else is an opaque I/O error. A failed upload leaves no data file, and a failed transition leaves the object local and readable.

## TTL lifecycle helper

`PUT /rustfs/admin/v3/backup/lifecycle?bucket=<b>&tier=<t>&days=<n>` (action `SetTierAction`, high-risk route) installs one lifecycle rule.

- The rule has ID `rustfs-gdrive-ttl`, status `Enabled`, an empty-prefix filter (the whole bucket), and one `Transition{Days, StorageClass=<tier>}`. `days` defaults to 90 and must be 1 to 36500.
- The tier must exist and be of type `gdrive`.
- The call is idempotent: if the bucket already holds exactly that rule nothing is written and the result is `unchanged`. A different `days` or tier replaces the rule in place; unrelated rules keep their order and content.
- It refuses (`InvalidRequest`) when another **enabled** rule transitions current versions, because the new rule matches every object and the two would compete. Disabled rules, expiration-only rules, and noncurrent-version-only rules do not conflict.
- The merged configuration is stored through the ordinary PutBucketLifecycleConfiguration use case, so validation, peer reload, site replication, and the transition scan behave as for an S3 client. A concurrent lifecycle edit between the read and the write is last-writer-wins, as for any client read-modify-write.
- The response is deterministic JSON: `bucket`, `tier`, `days`, `ruleId`, `result` (`applied` or `unchanged`).

## E2E endpoint override

`crates/gdrive-client` has a feature `e2e-test-hooks` (enabled through `rustfs/e2e-test-hooks` and `rustfs-ecstore/e2e-test-hooks`, never in a release build). With it, a Drive client created by the server reads `RUSTFS_E2E_GDRIVE_API_BASE` and talks to that URL instead of Google, ignoring proxies. The E2E suite points it at `FakeDrive`, whose `accept_any_token` mode takes the self-signed service-account token the server presents.

## Tests that guard this contract

- `crates/gdrive-client/tests/fake_drive.rs`: client behavior against `FakeDrive`, including fault injection.
- `crates/ecstore/src/services/tier/warm_backend_gdrive.rs` tests: layout, identity checks, trash, probes, redaction.
- `crates/ecstore/src/set_disk/transition_gdrive_tests.rs`: a real erasure-coded object transitions to a Drive tier, its local shards are released, full and ranged GETs stream from Drive, the tier sweeper trashes the recorded file, and both a closed fleet gate and a persistent Drive 5xx leave the object local (and no live Drive file behind). Run with `cargo test -p rustfs-ecstore --features gdrive,test-util --lib gdrive`.
- `rustfs/src/app/bucket_usecase.rs` and `rustfs/src/admin/handlers/tier.rs` tests: rule merge, query parsing, authorization wiring; `rustfs/src/admin/route_policy.rs` and `rustfs/src/admin/route_registration_test.rs`: route registration and action.
- `crates/gdrive-client/tests/live_drive.rs`: opt-in live checks against a real Shared Drive, enabled by `RUSTFS_GDRIVE_LIVE_TEST_CREDS` and `RUSTFS_GDRIVE_LIVE_TEST_DRIVE_ID`; never required in CI.

## Backup core

`crates/backup` (`rustfs-backup`) backs up the **latest version** of every object in the selected buckets to a Shared Drive. It reaches ECStore only through `crates/backup/src/storage_api.rs` (registered in [ECStore API facade inventory](ecstore-api-facade-inventory.md)); everything else is generic over the `BackupStorage` trait, so the logic is tested against an in-memory store and `FakeDrive`. The `rustfs` binary starts it from `startup_background.rs` behind the `gdrive` feature when the `backup_gdrive` config subsystem (or `RUSTFS_BACKUP_GDRIVE_ENABLE=true`) enables it; a bad configuration is logged and leaves the server running without backup.

### Status record (the journal)

Each object version carries `backup-gdrive` internal metadata, written under both `x-rustfs-internal-` and `x-minio-internal-` via `metadata_compat`:

```
v1;<driveFileId|~tier>;<etag>;<unix_ts>
```

- A version is backed up iff its record's ETag equals the version's current ETag. There is no separate queue or WAL, so a crash cannot lose "what still needs backing up".
- The stamp is written with `put_object_metadata` after the upload, with the ETag the version was read at as an `if_match` precondition. `SetDisks::put_object_metadata` evaluates it under the object write lock, so a PUT that lands between the last re-check and the stamp is refused (`PreconditionFailed`, surfaced as `StoreError::Changed` and counted as `superseded`) instead of being stamped. The record also names its ETag, so even an unguarded stale record is self-invalidating. An object with no ETag is identified by its mtime and stamped without the precondition.
- A missing, conflicting (the two prefixes disagree), or unparsable record is treated as missing and rewritten by the next upload. `~tier` is outside the Drive file-id alphabet, so it never collides with an id.
- Recorded file ids are untrusted: before overwriting or trashing one, the worker fetches the file and requires it to be a live, non-folder file in the bucket folder with `rfs_kind=backup` and `rfs_kh` equal to the key hash.

### Drive layout and file metadata

```
<root folder or Shared Drive>/rustfs-<deployment-id>/backup/<bucket>/<object file>
```

- The file name is the key with `%` and `/` escaped, or the key hash when the key is longer than 255 bytes or has control characters. Names are not identity.
- `appProperties`: `rfs_kind=backup`, `rfs_kh` (SHA-256 hex of the key), `rfs_b`, `rfs_v`, `rfs_e` (each dropped if it would exceed 124 bytes).
- Public `properties` hold a restore blob: key, bucket, version id, ETag, size, mtime, content type, `x-amz-meta-*` and standard content headers, and tags, as JSON, deflated, base64url, split over `m00`.. (120 bytes each) with a header `m_h` (`v1;<pieces>;<digest prefix>`). The blob uses at most 29 of the 30 property slots; an object whose metadata does not fit fails with `MetadataTooLarge` and is not backed up (no sidecar file is written, because each file consumes a Shared Drive item). The Drive content type is never set from the object (`google-apps` types would convert the upload).
- Finding an existing file for a key uses `rfs_kh`. That lookup is what makes a crash between upload and stamp idempotent: the orphan is found and updated in place, so the item count stays flat.

### What is skipped

| Version | Behavior |
|---------|----------|
| delete marker | skipped; the key counts as deleted (see Fast path and deletes) |
| SSE-C object | skipped and counted (`skipped_ssec`); it cannot be read without the client key |
| transitioned (tier complete) | one-copy rule: the tier file is the only data copy. Any Drive backup copy owned by this key (the recorded one, or an orphan found by `rfs_kh` after a crash between upload and stamp) is trashed, the restore blob is written onto the tier file, and the record becomes `~tier`; nothing is uploaded |
| any other version | uploaded (plaintext as the object reader returns it; SSE-S3/KMS objects are decrypted by the reader, so Drive holds plaintext until client-side encryption ships) |

### Transitioned versions

The transition stores the data in the tier file, whose remote version (the Drive file ID) is in the version's transition metadata. The backup writes the same restore blob a backup copy carries (key, bucket, version, ETag, size, mtime, content type, user metadata, tags) onto that file's public `properties`, so a restore can recreate the object's metadata without a second copy or a sidecar. The write happens only when the file is this key's tier copy: live, not a folder, `rfs_kind=tier`, and `rfs_kh`/`rfs_b` equal to the key hash and bucket when recorded. A tier that is not Drive (the id is unknown to Drive), a file the account cannot see, or a file for another key is left untouched, and the version is still recorded as `~tier`. The same update records the deployment ID in `appProperties` (`rfs_dep`), which is the filter a restore uses to take only this deployment's tier files from a drive that other clusters share.

### Leader, budget, cursor

- Only one node runs a pass: `new_ns_lock(RUSTFS_META_BUCKET, "backup-gdrive.lock")` taken with `get_write_lock_quiet`, held for the whole pass and checked with `is_lock_lost()` before each batch and before persisting the cursor. A node that loses the lease stops without touching Drive or shared state. Other nodes retry every 5 minutes.
- A pass runs every `RUSTFS_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS` (default 6 hours; first pass 60 seconds after start). Candidates are processed in batches of 4 per worker.
- Upload budget: a sliding 24 hour byte window (`RUSTFS_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES`, default 700 GiB). An object larger than the whole limit runs alone. When the budget is spent, or Drive answers `dailyLimitExceeded`/`uploadLimitExceeded`, the pass ends as `paused` and resumes later. After a Drive refusal the budget pauses until the oldest reservation in the window expires (the whole 24 hours when this process knows no older upload, never less than a minute), because Drive does not document whether its window rolls or resets. `teamDriveFileLimitExceeded` ends the pass as `item_limit`, logs at `error`, and sets `item_limit_reached`. Authentication and storage-quota failures abort the pass instead of failing every object.
- Request pacing uses the client's `max_requests_per_second` (`RUSTFS_BACKUP_GDRIVE_QPS`, default 10).
- The per-bucket cursor is `config/backup-gdrive/cursor/<bucket>.bin` (`v1\n<last key>`), saved after each fully processed batch and every 1000 walked entries, never past an unprocessed (paused or aborted) batch, and cleared when a bucket's walk ends. `ECStore::walk` returns the marker key itself, so the ECStore facade drops it: a resumed walk starts strictly after the cursor. A failed object does not hold the cursor: it is retried by the next full pass.

### Fast path and deletes

The reconcile pass is the correctness path; the fast path only shortens the delay.

- After a successful PUT, COPY, CompleteMultipartUpload, snowball member, DeleteObject, or DeleteObjects entry, the S3 handler calls `rustfs_backup::notify_object_changed(bucket, key)` (through `rustfs/src/app/backup_hint.rs`, which compiles to a no-op without the `gdrive` feature). The call is synchronous and returns nothing: it checks a process-wide handle (absent while backup is off), filters by the configured buckets, and `try_send`s onto a bounded queue (4096 hints). A full queue, or a stopped consumer, drops the hint and counts `hints_dropped`; the request is never delayed or failed. Prefix deletes and the other paths that do not name a key are left to the next pass.
- A hint is only `(bucket, key)`. The consumer reads the key's current latest version: if it exists, it applies the same rules as the pass (`Worker::process`); if it is gone or is a delete marker, it marks the Drive copy as deleted. Duplicate hints therefore coalesce naturally (the second sees an up-to-date key). Hints are handled on whichever node served the request, not only on the leader, by `workers` concurrent tasks. A budget pause or a Drive error leaves the work to the pass.
- `Worker::process` serializes per key inside the process, so the pass and the fast path never create two Drive files for one key. Across nodes a hint and the leader's pass can still race on the same brand-new key; the loser's file is an extra item that the in-place overwrite rule never reuses. The window is the time between one `find_by_property` and one upload.
- Delete handling never deletes at once. The Drive copy gets the `appProperties` key `rfs_deleted_at` (unix seconds). A leader-only sweep (`gc.rs`, every `gc_interval` (default 7 days, minimum 1 hour), run after a pass, using the same lock as the pass so the two never overlap) lists each selected bucket's backup folder and, for every file whose metadata blob names a key that matches its `rfs_kh`: marks it when the key is gone (this covers prefix deletes, expiry, and missed hints), clears the mark when the key exists again, and **trashes** it when the mark is older than `delete_retention_days`. The destructive step re-reads the local object immediately before it acts, and only a clean not-found counts as gone. A re-upload of a key whose copy is marked clears the mark. Files without a matching blob (not made by this service) are never touched. Trashed items still count toward the item cap until Drive purges them.
- Limits: the sweep covers buckets that still exist; the Drive copies of a deleted bucket are not collected. Versioned buckets keep only the latest version in Drive, so removing a version that is not the latest changes nothing there.

### Admin API, pause, and metrics

Routes (`rustfs/src/admin/handlers/backup.rs`, all in `route_policy.rs`, `route_registration_test.rs` and the handler authorization tests; they exist in every build and answer "not running" when the `gdrive` feature is off or backup is not enabled):

| Route | Action | Risk | Result |
|---|---|---|---|
| `GET /rustfs/admin/v3/backup/status` | `admin:BackupStatus` | sensitive | 200, `{"enabled": false}` while the service is not running, else the report below with `"enabled": true` |
| `GET /rustfs/admin/v3/backup/config` | `admin:BackupStatus` | sensitive | 200, the effective Drive settings of this node (`enabled`, `running`, `credentials_configured`, `service_account_email`, `project_id`, `shared_drive_id`, `root_folder_id`, `deployment_folder`, `drive_url`, `buckets`, intervals, limits, `settings_source`, `restart_required_to_change`) plus the configured Drive ILM tiers (`tiers`: name and Drive location only). Never the service-account key: only its `client_email` and `project_id` are read |
| `GET /rustfs/admin/v3/backup/objects?bucket=&prefix=&marker=&max-keys=` | `admin:BackupStatus` | sensitive | 200, one page (default 100, max 1000) of the latest version of each key with `location` (`local`, `local_and_drive`, `drive`), `backup_state` (`none`, `pending`, `current`, `tier`), `backed_up_at`, `drive_file_id`, `tier`, plus per-page `counts`, `next_marker` and `truncated`. 400 `InvalidArgument` for a missing bucket or bad `max-keys`; 404 `NoSuchBucket`. Transitioned versions report `drive` whatever the tier type is |
| `POST /rustfs/admin/v3/backup/reconcile` | `admin:BackupControl` | high | 202 `{"result":"accepted"}`: wakes this node's reconcile loop for a pass now; the pass does work only if this node takes the leader lock. 409 `BackupPaused` while paused |
| `POST /rustfs/admin/v3/backup/pause` | `admin:BackupControl` | high | 200 `{"paused":true}`; idempotent |
| `POST /rustfs/admin/v3/backup/resume` | `admin:BackupControl` | high | 200 `{"paused":false}`; idempotent; also requests a pass |
| `POST /rustfs/admin/v3/backup/restore` | `admin:BackupRestore` | high | 202 with the initial restore status; see Restore |
| `POST /rustfs/admin/v3/backup/restore/cancel` | `admin:BackupRestore` | high | 202 with the status; 409 `RestoreNotRunning` when no restore is running; see Restore |
| `GET /rustfs/admin/v3/backup/restore/status` | `admin:BackupRestore` | sensitive | 200 with the latest restore status (`{"state":"idle"}` before the first) |

Controls answer 400 `BackupNotRunning` when the service is not running on the node, and 500 `BackupControlFailed` (with a failure class only) when the pause flag cannot be persisted. `PUT /rustfs/admin/v3/backup/lifecycle` keeps `admin:SetTier` (see the TTL helper above). `admin:BackupStatus`, `admin:BackupControl` and `admin:BackupRestore` are three separate grants (restore writes objects, so neither of the others reaches it); `admin:*` covers all three.

- Pause is cluster-wide. The flag is a small record next to the bucket cursors (`config/backup-gdrive/cursor/_control.bin`, `v1\npaused` or `v1\nrunning`; `_` is not valid in a bucket name, so it cannot collide with a cursor). The node that handled the request applies it at once; every node re-reads the record every 30 seconds, and a restarted node reads it before its first pass. An unreadable or unrecognised record keeps the node's current state, so a storage error can neither pause nor resume the backup. While paused, no new pass starts, a running pass stops before its next batch (`CycleEnd::OperatorPaused`, cursor unmoved so the resumed pass redoes that batch), the fast path leaves hints to the next pass, and delete sweeps do not run. Uploads already in flight finish.
- The status report (`ServiceReport` in `crates/backup/src/report.rs`) holds counts, unix timestamps and stable labels only: `paused`, `item_limit_reached`, `pending`, `uploaded_objects`, `uploaded_bytes`, `tier_linked`, `up_to_date`, `cycles`, `failures` (class to count), `skipped` (`ssec`, `delete_marker`, `superseded`), `last_reconcile` (`finished_unix`, `result`), `last_completed_reconcile_unix`, `lag_seconds`, `budget` (`limit_bytes`, `remaining_bytes`), `hints` and `delete_gc`. Counters are node-local and restart at zero with the process; only the leader's figures describe the whole backup, and `pause` is the one cluster-wide field. `pending` is the versions queued in the running pass plus hints not yet handled, not a bucket-wide backlog. `lag_seconds` and `last_completed_reconcile_unix` are absent until a pass has walked every selected bucket; a pass that did not lead, or stopped early, does not refresh them.
- Metrics (`crates/obs/src/metrics/schema/backup_gdrive.rs`, subsystem `backup_gdrive`, registered through `register_backup_gdrive_metrics_source` so the obs crate does not depend on the backup crate): `rustfs_backup_gdrive_pending`, `_uploaded_bytes_total`, `_uploaded_objects_total`, `_failures_total{class}`, `_lag_seconds`, `_budget_remaining_bytes`, `_last_reconcile_timestamp`, `_skipped_total{reason}`. Nothing is exported while the service is not running. The label sets are the fixed failure classes and skip reasons, never bucket or object names.
- Console: the web console is outside this tree; its contract is the routes and report above. UI work is a follow-up.

### Restore

`POST /rustfs/admin/v3/backup/restore` starts a background job; `POST /rustfs/admin/v3/backup/restore/cancel` asks it to stop, and `GET /rustfs/admin/v3/backup/restore/status` reports it. All three need `admin:BackupRestore`. The implementation is `crates/backup/src/restore.rs` (the job) and `rustfs/src/app/backup_restore.rs` (the write path).

Request (strict: unknown fields are refused, 400 `InvalidRestoreRequest`):

| Field | Meaning |
|---|---|
| `bucket` | required; the bucket the objects were backed up from |
| `prefix` | only keys starting with it |
| `target_bucket` | bucket to write into; must already exist (404 `RestoreTargetNotFound`). Defaults to `bucket`. A restore never creates a bucket: versioning, encryption, Object Lock, lifecycle and policy are bucket configuration that the backup does not record, so a bucket created on the restore's behalf would silently lack them |
| `overwrite` | default `false`: a key already in the target is kept and counted in `skipped_existing` |
| `source_deployment_id` | deployment whose backup is read; defaults to this deployment. A rebuilt cluster has a new deployment ID, so it names the old one here |

Contract:

- **Leader-only.** The job takes the same cluster-wide lock as a reconcile pass and holds it until its final status is stored, so no pass or delete sweep runs beside it. If another node holds the lock the start is refused with 409 `RestoreBusy` (pause the backup and retry); a second start on the same node answers 409 `RestoreRunning`. The lease is checked between objects; a lost lease ends the job as `failed` with result `lease_lost`.
- **Sources, in order.** (1) The bucket's backup folder `rustfs-<source deployment>/backup/<bucket>/`, every non-trashed file with `rfs_kind=backup`. Files whose delete mark (`rfs_deleted_at`) is still inside the retention window are restored too. (2) The `tier` folder under the configured base folder, walked to a depth of 16 folders: only files with `rfs_kind=tier`, `rfs_b=<bucket>`, and `rfs_dep=<source deployment>` (the reconciler writes `rfs_dep` together with the restore blob when it links a transitioned version). A tier file without that link, or linked by another deployment sharing the drive, is invisible to the restore. Neither folder is created by a restore. The metadata blob, not the listing properties, decides what a file is: a file whose blob names another bucket or a key outside `prefix` is ignored, and an undecodable blob is a `status` failure.
- **One write per key.** A key is claimed when first seen; a second file for it is skipped and counted in `skipped_duplicate`. The backup copy is read first, so it wins over any tier file. Several tier files can name one key (the reconciler links only the latest version, and nothing unlinks the file of an earlier one when a newer version is transitioned), and Drive lists files in no useful order, so the tier tree is walked twice: a first pass records, per key, the file whose blob has the newest modification time (ties go to the later Drive creation time, then the file ID), and the second pass restores only that file. The older files are counted in `skipped_duplicate`. If the newest file cannot be restored (for example `skipped_opaque`), the key is skipped rather than served from an older version. The first pass keeps one small entry per tier-linked key in scope in memory and downloads nothing.
- **Tier data is restored as data, only when it is plain.** The tier file holds the version's stored bytes. When its size equals the recorded plaintext size the bytes are the content and are downloaded and written. When it differs (encrypted or compressed at rest) the file cannot be turned back into the object without the version's envelope, so it is skipped and counted in `skipped_opaque`. Recreating transitioned stubs is not implemented, and cannot be done from the recorded metadata alone: the blob carries only client-visible metadata, not the sealed key, compression state or erasure layout that a stub of an encrypted or compressed object needs, and a stub is written by the transition machinery, not by the PutObject path the restore uses. The tier file stays where it is and is never trashed by a restore.
- **Write path.** Every object goes through the internal put entry point `DefaultObjectUsecase::internal_put_object`, the one on-demand migration uses: bucket default encryption, quota, versioning, Object Lock defaults and replication scheduling apply as for a client PUT, and the object becomes a new current version. Content type, `x-amz-meta-*`, `cache-control`, `content-disposition`, `content-language`, `content-encoding` and tags are restored from the blob. Not restored: the modification time (the object gets the write time, so a lifecycle rule counts its age from the restore), the version ID and noncurrent versions (Drive holds only the latest), the ETag of a multipart object (a new single-part ETag is computed), and the bucket's own configuration. Creation events are not published. When Drive reports an `md5Checksum` it is passed as the body digest, so a corrupted download commits nothing.
- **Per-object failures do not stop the job.** They are counted by class (`failures`) and the job continues. A failure every object would hit (credentials, storage quota) ends it as `failed` with that class as `result`.
- **Status.** `state` (`idle`, `running`, `completed`, `failed`, `cancelled`), the request echoed back, `started_unix`, `finished_unix`, `scanned`, `restored`, `bytes_restored`, `skipped_existing`, `skipped_duplicate`, `skipped_opaque`, `failed`, `failures`, `result`. Counts and labels only; never keys, file IDs or credentials. Progress is stored as `config/backup-gdrive/cursor/_restore.bin` (`v1\n<json>`) after each page of files, so any node can answer; a node that is not running the job reports the stored record. A record that says `running` while the backup lock is free (the leader died mid-job, since a live job holds the lock until its end state is stored) is reported as `failed` with result `interrupted`; the stored record itself is replaced by the next start. A restore is idempotent while `overwrite` is false: start it again to continue.
- **Cancellation.** `POST /rustfs/admin/v3/backup/restore/cancel` writes a stop request (`config/backup-gdrive/cursor/_restore_cancel.bin`) that the running job, on whichever node, polls every 500 ms and between pages and objects; the job ends as `cancelled` with the objects already written kept. The request is cleared when a job starts and when it ends, so it cannot stop a later restore. The answer is 409 `RestoreNotRunning` when nothing is running (including a record left `running` by a dead node). The job also stops, as `cancelled`, when the server shuts down.
- **Older backups.** A backup file written before user metadata was recorded in the blob (by the first backup-core build, before the restore feature) has no `x-amz-meta-*`, content headers or tags in it. The reconciler does not re-upload an object whose content has not changed, so such a file restores with the right bytes but without that metadata until the object changes or its backup copy is replaced. Objects backed up by this build or later carry it.

### Settings

The `backup_gdrive` config subsystem (`crates/config/src/constants/backup_gdrive.rs` for names, `crates/ecstore/src/config/backup_gdrive.rs` for defaults, help in `rustfs/src/admin/handlers/config_admin.rs`) holds `enable`, `credentials_secret`, `shared_drive_id`, `root_folder_id`, `buckets`, `reconcile_interval` (seconds), `delete_retention_days`, `max_daily_upload_bytes`, `workers`, and `qps`. It persists through the scalar-section encoding of the server config like `scanner` and `heal`. `credentials_secret` is redacted by name in every config read and history entry. Each `RUSTFS_BACKUP_GDRIVE_*` environment variable overrides its stored key; `RUSTFS_BACKUP_GDRIVE_CREDENTIALS_FILE` (env only) is read when the inline env secret is unset and takes precedence over the stored secret. The settings are read once at startup, so a change applies after a restart (the subsystem is not dynamic). Credentials are stored like the tier's, unsealed; move them to the sealed credential store when one ships. See the [operations guide](../operations/gdrive-backup.md#backup-core).

### Tests that guard this contract

- `crates/backup/src/status.rs`, `layout.rs`, `budget.rs`, `config.rs`: record format, blob round trip and limits, tier-file ownership, budget window and refusal pause, configuration sources (stored value, environment override, credentials precedence), validation and secret redaction.
- `crates/backup/src/tests.rs`: the pass against `FakeDrive` and an in-memory store (first upload, no-op second pass, in-place overwrite, crash between upload and stamp, SSE-C and delete-marker skips, tier link with restore metadata on the tier file, orphan copy of a transitioned object, foreign-file safety, overwrite during upload and between re-check and stamp, budget pause and cursor, Drive daily cap pause, item limit, auth abort, leader exclusion, lost lease, service loop, hint upload without a pass, concurrent hints for one key, delete mark and retention, sweep marking unhinted deletes and clearing revived keys, foreign-file safety in the sweep, a full hint queue, the running fast path).
- `crates/backup/src/tests.rs` (pause and control section), `crates/backup/src/budget.rs`: pause persisted and honored by the pass, the fast path and the resume, another node's pause adopted and garbage ignored, reconcile request refused while paused, the status report. `crates/obs/src/metrics/collectors/backup_gdrive.rs`: series and labels. `crates/policy/src/policy/action.rs`, `rustfs/src/admin/route_policy.rs`, `rustfs/src/admin/route_registration_test.rs` and `rustfs/src/admin/handlers/backup.rs` tests: the two actions, route registration, the status-versus-control split and credential refusal.
- `crates/backup/src/restore.rs` and the `restore` module of `crates/backup/src/tests.rs`: request validation and strictness, wipe-then-restore equality of bytes and metadata, the stored end state, keep-versus-overwrite, prefix and target bucket, refusals (missing target, busy leader, invalid request) that change nothing, per-object failure isolation, lost lease, credential failure class, restore on a rebuilt deployment, tier data restored as data, opaque and foreign tier files skipped, one write per key including the newest of several tier files for a key in either listing order and no fallback to an older file when the newest is skipped, a stop request that ends the job and does not outlive it, and a record left `running` by a dead node read as `interrupted`. `rustfs/src/app/backup_restore.rs`: the mapping onto the internal put request and the body pump. `rustfs/src/admin/handlers/backup.rs`: restore routes refuse credential-less requests and use only `admin:BackupRestore`. `crates/e2e_test/src/gdrive_backup_restore_test.rs`: the real binary against a fake Drive (write, backup, wipe, restore, byte and metadata equality; transition to a Drive tier and read back through Drive; a transitioned object with no backup copy restored from its tier file into a second bucket).
- `crates/backup/src/hint.rs`: a full or closed queue drops hints without blocking or failing the caller, bucket filtering, and the process-wide hook.
- `crates/backup/tests/ecstore_backup.rs`: the same flow against a real erasure-coded `ECStore`, including the stamp read-back through a bucket walk and a budget-paused pass resumed from its saved cursor by a fresh service. `SetDisks::put_object_metadata` `if_match` behavior is covered in `crates/ecstore/src/set_disk/ops/object.rs`; the `backup_gdrive` config defaults, persistence and redaction are covered in `crates/ecstore/src/config/` and `rustfs/src/admin/handlers/config_admin.rs`.
