# Google Drive Tier Operations

**Use this when:** you set up, rotate credentials for, verify, or troubleshoot a Google Drive ILM tier or the Drive backup, restore a bucket from it, install the 90-day TTL transition rule on a bucket, or must decide whether a cluster is ready for a Drive tier.

**Source of truth:** [Google Drive client and ILM tier](../architecture/gdrive-backup-and-tier.md) (contracts), `crates/ecstore/src/services/tier/warm_backend_gdrive.rs`, `rustfs/src/admin/handlers/tier.rs`, `crates/gdrive-client/src/options.rs` (client defaults). For transitioned-object diagnosis see [Tier / ILM transition debugging](tier-ilm-debugging.md).

After an object transitions to a Drive tier, **the Drive file is the only data copy**. Treat the Shared Drive like primary storage: restrict its membership, keep its trash retention in mind, and never purge tier files by hand.

## Before you start: fleet readiness

Drive file IDs are opaque remote versions. Persisting one is allowed only behind the operator-attested fleet capability gate, so the order below matters.

1. Every node runs a RustFS build that includes the `gdrive` feature (default in release builds of `rustfs`). A node reports it in its enabled build features at startup.
2. Every node that can write or read transitioned-object metadata supports the remote version-state schema (the same requirement as any other tier with opaque version IDs, such as Backblaze B2).
3. Only then set `RUSTFS_TIER_REMOTE_VERSION_STATE_WRITE=true` and `RUSTFS_TIER_REMOTE_VERSION_STATE_FLEET_CONFIRMED=true` on every node and restart. The second variable is your attestation of step 2; RustFS does not verify it by discovery, and a node without both settings and a current fleet proof refuses to persist a Drive version.
4. No node will later be replaced by an older or feature-less build while Drive-tiered objects exist. An older node reads the tier as `Unsupported` and erases its configuration on its next tier save; a feature-less node keeps the configuration but cannot serve the objects. Drive remote versions are opaque file IDs, so no other tier can read them.

If the gate is closed, a transition attempt fails with "opaque remote tier versions require the operator-attested live fleet capability gate", and the object stays local. The gate is checked before uploading, so a closed gate sends nothing to Drive; it is checked again before the commit, and only a gate that closes during the upload leaves a copy to trash. Adding the tier and reading already-tiered objects are not affected; only new transitions are.

## Google side setup

1. In a Google Cloud project, enable the **Google Drive API**.
2. Create a **service account** and a JSON key for it. The key is a secret; deliver it only through the admin API below.
3. Create a **Shared Drive** (Google Workspace). Service accounts have no storage quota and cannot hold files in My Drive, so a Shared Drive is required.
4. Add the service account's email as a member of the Shared Drive with role **Content manager**. Use **Manager** only if you want the account to be able to purge trash.
5. Note the Shared Drive ID (the last path segment of its URL, usually starting with `0A`). Optionally create a folder in it and note the folder ID to confine the tier to that folder.

## Add the tier

The tier name must be uppercase. `creds` is the service-account JSON as a string.

```bash
cat > tier.json <<'EOF'
{
  "type": "gdrive",
  "name": "COLD-DRIVE",
  "gdrive": {
    "name": "COLD-DRIVE",
    "creds": "<service account JSON, JSON-escaped>",
    "sharedDriveId": "0AExampleSharedDriveId",
    "folderId": "",
    "prefix": "site-a"
  }
}
EOF
awscurl --service s3 --region us-east-1 --access_key "$ACCESS_KEY" --secret_key "$SECRET_KEY" \
  -X PUT -d @tier.json http://HOST:9000/rustfs/admin/v3/tier
```

Adding a tier probes it (a small put, get, and remove through the real backend), so a wrong Shared Drive ID, a missing membership, or a bad key fails here. Files land under `<folderId or the Shared Drive root>/tier/COLD-DRIVE/<prefix>/`.

Two clusters that share one Shared Drive must differ in `folderId`, `prefix`, or tier name.

Verify later with `GET /rustfs/admin/v3/tier/COLD-DRIVE`. `GET /rustfs/admin/v3/tier` lists tiers with `creds` shown as `REDACTED`.

## Install the TTL rule

```bash
awscurl --service s3 --region us-east-1 --access_key "$ACCESS_KEY" --secret_key "$SECRET_KEY" \
  -X PUT "http://HOST:9000/rustfs/admin/v3/backup/lifecycle?bucket=photos&tier=COLD-DRIVE&days=90"
```

The response is `{"bucket":"photos","tier":"COLD-DRIVE","days":90,"ruleId":"rustfs-gdrive-ttl","result":"applied"}`. Repeating the call returns `"result":"unchanged"`; a different `days` updates the rule in place. `days` defaults to 90.

- The rule transitions **every** current object in the bucket, by object age, after `days` days. It does not touch noncurrent versions.
- The call is refused with `InvalidRequest` if another enabled lifecycle rule already transitions current versions. Disable or remove that rule first, or manage the bucket's lifecycle yourself with a standard PutBucketLifecycleConfiguration.
- The caller needs the tier-administration permission (`admin:SetTier`). Installing the rule also queues a transition scan of existing objects, exactly as an S3 lifecycle change does.

## Rotate credentials

```bash
CREDS_B64=$(base64 -w0 new-key.json)
awscurl --service s3 --region us-east-1 --access_key "$ACCESS_KEY" --secret_key "$SECRET_KEY" \
  -X POST -d "{\"creds\":\"$CREDS_B64\"}" http://HOST:9000/rustfs/admin/v3/tier/COLD-DRIVE
```

The new key is probed before it replaces the stored one; a rejected key leaves the old one in place. Add the new service account to the Shared Drive first. Access and secret keys are rejected for this tier type.

## Limits to plan around

| Limit | Value | Effect |
|-------|-------|--------|
| Upload volume | Google documents 750 GB per day per user for uploads and copies | A large first transition run slows or fails with a rate-limit error until the window rolls; the object stays local and is retried by the next transition pass. |
| Items per Shared Drive | 500,000 files, folders and trashed items (design to 400,000) | Trashed files count until Drive purges them (30 days). `ItemLimit` is not retryable; free space by purging trash or use another Shared Drive. |
| Client request pacing | 10 requests per second per node, 5 retries with backoff to 32 s | Bounds throughput per node; large objects use 8 MiB resumable chunks. |
| Read memory | A GET buffers the requested range in memory | Whole-object GETs of very large objects need memory proportional to the object size; prefer ranged reads or restore (`RestoreObject`) for large objects. |
| Egress | Google documents 1 TB per day per project | Bounds bulk reads and restores. |

Names and metadata: a Drive file name is the escaped transition object name (at most 255 bytes); provenance uses at most five `appProperties` per file.

## What deletion does

Deleting or expiring a transitioned object lets the tier sweeper **trash** its Drive file; it never permanently deletes. Drive keeps trashed files for its trash retention (30 days), so an accidental delete is recoverable from the Shared Drive trash during that window. To recover, restore the file from the Shared Drive trash in the Drive UI: it keeps its file ID, which is what the object's metadata references, so the object is readable again with no RustFS-side action. If the object's metadata is gone as well, the file's `appProperties` (`rfs_b` bucket, `rfs_v` version, `rfs_kh` SHA-256 of the key) identify what it was.

## Troubleshooting

| Symptom | Likely cause | Action |
|---------|--------------|--------|
| Add tier fails with "Unable to setup remote tier" | Key is not valid service-account JSON, wrong Shared Drive ID, or the account is not a member | Check the JSON `type` is `service_account`, the ID, and membership. |
| 403 `AccessDenied` on transition or GET | Account removed from the Shared Drive or key disabled | Restore membership or rotate the key. Objects stay local until a transition succeeds. |
| Every transition fails with "opaque remote tier versions require the operator-attested live fleet capability gate" | The fleet gate is closed on the node doing the transition | Complete the readiness steps, then set both `RUSTFS_TIER_REMOTE_VERSION_STATE_*` variables and restart. Nothing is uploaded while the gate is closed. |
| Transitions retry and objects stay local | Rate limit, daily upload cap, or a Drive outage | Expected back-pressure; the next scanner pass retries. Check Google Cloud quota metrics. |
| `NoSuchKey` on GET of a transitioned object | The Drive file was trashed or purged outside RustFS | Restore it from the Shared Drive trash within the retention window. |
| Tier shows as unsupported after a node change | An older or feature-less build saved or loaded the tier | See fleet readiness; re-add the tier configuration from the original JSON on a capable node. |
| Lifecycle helper returns `InvalidRequest` | Another enabled rule transitions current versions | Disable that rule or edit the bucket lifecycle directly. |
| Lifecycle helper returns `InvalidArgument` | `days` outside 1-36500, missing bucket or tier, or the tier is not a Drive tier | Fix the query. |

Never paste the service-account key into tickets or logs; RustFS redacts it in listings, debug output, and errors.

## Backup core

The backup service copies the latest version of every object in the selected buckets into the Shared Drive and keeps it current. It runs on every node but only the elected leader does work. Backup is **off by default**.

Prerequisites are the same as for the tier: a service account with Content manager access to the Shared Drive (see "Google side setup"). Backup files go under `rustfs-<deployment-id>/backup/<bucket>/` and never mix with tier files.

Configure it with the `backup_gdrive` config subsystem, or with environment variables, which override the stored values. The settings are read at server start; restart after a change.

Through the admin config API (`PUT /rustfs/admin/v3/set-config-kv`, `GET /rustfs/admin/v3/help-config-kv?subSys=backup_gdrive`) the directive is one line:

```
backup_gdrive enable=on shared_drive_id=0AExampleSharedDriveId credentials_secret="<service account JSON, quoted>" buckets=photos,docs
```

`credentials_secret` is redacted in every config read and history entry.

| Config key | Environment variable | Default | Meaning |
|------------|----------------------|---------|---------|
| `enable` | `RUSTFS_BACKUP_GDRIVE_ENABLE` | `off` | turn the service on |
| `credentials_secret` | `RUSTFS_BACKUP_GDRIVE_CREDENTIALS_SECRET` | | service-account JSON (a secret) |
| | `RUSTFS_BACKUP_GDRIVE_CREDENTIALS_FILE` | | path to the JSON key; used when the inline environment secret is unset, and wins over the stored secret |
| `shared_drive_id` | `RUSTFS_BACKUP_GDRIVE_SHARED_DRIVE_ID` | | required |
| `root_folder_id` | `RUSTFS_BACKUP_GDRIVE_ROOT_FOLDER_ID` | Shared Drive root | optional folder to confine the backup |
| `buckets` | `RUSTFS_BACKUP_GDRIVE_BUCKETS` | `*` | `*` or a comma-separated list |
| `reconcile_interval` | `RUSTFS_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS` | `21600` | seconds between passes (minimum 60) |
| `gc_interval` | `RUSTFS_BACKUP_GDRIVE_GC_INTERVAL_SECS` | `604800` | seconds between delete sweeps (minimum 3600) |
| `delete_retention_days` | `RUSTFS_BACKUP_GDRIVE_DELETE_RETENTION_DAYS` | `30` | days a deleted object's backup copy is kept before it is trashed |
| `max_daily_upload_bytes` | `RUSTFS_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES` | 700 GiB | upload budget per 24 hours; keep it below Drive's 750 GB/day cap |
| `workers` | `RUSTFS_BACKUP_GDRIVE_WORKERS` | `4` | concurrent uploads (1 to 64) |
| `qps` | `RUSTFS_BACKUP_GDRIVE_QPS` | `10` | Drive API requests per second |

Set the same values on every node. The service starts about a minute after the node does; the first full backup of a large bucket takes as many days as the upload budget needs.

What to expect:

- A pass logs one `backup_cycle_finished` line with counts. `result` is `completed`, `paused` (budget spent or Drive's daily cap; the pass resumes on its own, after the oldest upload in the 24 hour window expires when Drive refused), `item_limit` (the Shared Drive is full: free items, remember that trash counts), `lease_lost`, or an error class such as `auth` (credentials or membership wrong) or `storage_quota` (the account has no access to a Shared Drive).
- SSE-C objects are not backed up. Objects encrypted with SSE-S3 or KMS are stored in Drive as **plaintext**; restrict the Shared Drive membership accordingly.
- A transitioned object is not copied: the tier file is its only data copy, any backup copy of it (including one left by a crash) is moved to the Drive trash, and its metadata (key, content type, user metadata, tags) is recorded on the tier file for restore.
- Changes reach Drive within seconds: after a PUT, copy, multipart completion or delete, the node that served the request queues a hint and a background task backs the key up. If the queue is full or Drive is slow, the hint is dropped and the next pass does the work, so nothing is lost; `hints_dropped` counts the drops.
- Deleting an object does not delete its backup. The Drive copy is marked (`rfs_deleted_at`) and a leader-only sweep (weekly by default, see `gc_interval`) moves it to the Drive trash once it is older than `delete_retention_days`. Within the retention window you can still restore the object from the backup; a key written again before the sweep clears the mark. Prefix deletes and expiry are found by the sweep, not by a hint. The sweep logs `backup_gc_finished` with `marked`, `cleared` and `trashed`. Backups of deleted buckets are not collected.
- Do not delete or edit files under `rustfs-<deployment-id>/backup/`. A pass trusts a version's status record and does not re-check that the Drive file still exists, so a file removed by hand is not re-uploaded until the object changes.

### Monitor and control

All routes are under `/rustfs/admin/v3/backup/`. Reading needs `admin:BackupStatus`; the three control routes need `admin:BackupControl` (`admin:*` covers both).

```
curl --aws-sigv4 "aws:amz:us-east-1:s3" --user "$ACCESS_KEY:$SECRET_KEY" http://HOST:9000/rustfs/admin/v3/backup/status
curl ... -X POST http://HOST:9000/rustfs/admin/v3/backup/pause
curl ... -X POST http://HOST:9000/rustfs/admin/v3/backup/resume
curl ... -X POST http://HOST:9000/rustfs/admin/v3/backup/reconcile
```

- `status` answers for the node you ask. Counters are node-local and restart with the process, so read the leader (the node whose `last_reconcile` is set; a node that never led has none) for the whole picture. `{"enabled": false}` means the service is not running on that node.
- `pause` and `resume` apply to the whole cluster within about 30 seconds. Pause stops new passes, the fast path and delete sweeps; uploads already in flight finish, and a running pass stops before its next batch. A restart does not clear a pause. `resume` also requests a pass.
- `reconcile` asks the node you call for a pass now and answers 202 at once; read `status` for the outcome. It does work only if that node can take the leader lock, so call it again on another node if `last_reconcile` does not move.
- `pending` counts what the running pass has queued plus unhandled change hints; it is not a bucket-wide backlog. `lag_seconds` is the time since a pass last walked every selected bucket; alert on it growing past a few reconcile intervals.
- Prometheus series: `rustfs_backup_gdrive_pending`, `_uploaded_bytes_total`, `_uploaded_objects_total`, `_failures_total{class}`, `_lag_seconds`, `_budget_remaining_bytes`, `_last_reconcile_timestamp`, `_skipped_total{reason}`. `_budget_remaining_bytes` at zero for a long time means uploads are waiting on the daily budget.

## Restore

Restore writes objects back from Drive into a bucket. Use it after objects were deleted or lost, or to rebuild a bucket on a new cluster. It needs `admin:BackupRestore`, which is separate from `admin:BackupStatus` and `admin:BackupControl` (`admin:*` covers all three).

Before you start:

1. **The target bucket must exist.** A restore never creates a bucket, so a bucket you recreate first keeps the versioning, encryption, Object Lock and lifecycle settings you chose. Bucket configuration is not backed up.
2. **The restore needs the backup lock.** It runs as the backup leader and holds the lock until it ends, so no backup pass runs beside it. If a pass is running the start answers 409 `RestoreBusy`: pause the backup (`POST /rustfs/admin/v3/backup/pause`), wait up to 30 seconds, and retry. Resume it afterwards.
3. **On a rebuilt cluster, name the old deployment.** The backup folder is `rustfs-<deployment-id>` and a new cluster has a new deployment ID. Find the old one in the Shared Drive's folder name and pass it as `source_deployment_id`. The new cluster's service must use the same Shared Drive (and `root_folder_id`, if one was set) and a service account with access to it.

Start a restore and watch it:

```
curl ... -X POST http://HOST:9000/rustfs/admin/v3/backup/restore \
  -d '{"bucket":"photos","prefix":"2026/","target_bucket":"photos-recovered","overwrite":false,"source_deployment_id":"<old deployment id>"}'
curl ... http://HOST:9000/rustfs/admin/v3/backup/restore/status
```

Only `bucket` is required. The start answers 202 with the initial status; poll `restore/status` until `state` is `completed`, `failed` or `cancelled`. Read `restored`, `skipped_existing`, `skipped_opaque`, `failed` and `failures` (class to count); a restore that ends `completed` with `failed` above zero restored everything else. Restoring again is safe: with `overwrite` false it keeps what exists, so it also continues a job that died with its node (the status then reads `failed` with result `interrupted`). Progress is stored in the cluster, so any node answers the status route.

To stop a running restore, send `POST /rustfs/admin/v3/backup/restore/cancel` to any node (202; 409 `RestoreNotRunning` when none is running). The job stops within a second or two and ends as `cancelled`; objects already written stay, and a later start continues where it left off.

What a restore does and does not bring back:

- It writes each object as a new current version through the normal PutObject path: the bucket's default encryption, quota, versioning and replication rules apply, and creation events are not sent. Bytes, content type, `x-amz-meta-*`, `cache-control`, `content-disposition`, `content-language`, `content-encoding` and tags are restored.
- The modification time is the restore time, so a lifecycle transition rule counts the object's age from the restore. Version IDs and older versions are not restored (Drive holds only the latest version), and a multipart object gets a new single-part ETag.
- If a key has several tier files (a versioned bucket where more than one version was transitioned), only the one for the newest version is restored; the others are counted in `skipped_duplicate`. A copy in `backup/<bucket>` takes precedence over any tier file.
- Backups written by the first backup-core build, before restore existed, hold the bytes but no user metadata, content headers or tags. Those objects restore without that metadata until they change and are backed up again. Anything backed up by this build or later is complete.
- Transitioned objects whose tier file holds the plain bytes (not encrypted or compressed at rest) are restored as ordinary local data from the tier file. Others are reported as `skipped_opaque` and stay on the tier; read them through the tier or the S3 `RestoreObject` call while the cluster still has the stubs. The tier file is never trashed by a restore, and a restored object that is later transitioned again creates a new tier file, so remove the old one by hand once you are sure of the restore.
- Objects deleted within `delete_retention_days` are still restored. Once the sweep has trashed a backup copy, recover it from the Shared Drive trash first (it keeps its ID and metadata), then restore.
- Every restored object is backed up again by the next pass, in place, so the item count stays flat.

Limits: a restore reads at Drive's pace (the client's request pacing and Google's 1 TB per day per project egress cap), downloads up to `workers` files at once, and buffers nothing beyond a few chunks per file. Drive trash that holds the file you need can only be restored from the Drive UI. Clusters that share one Shared Drive should use different `root_folder_id` values: the `tier` folder is shared by everything under one base folder, and the restore filters it by the deployment that linked each file.
