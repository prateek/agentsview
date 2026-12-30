---
last_edited: 2026-12-30
title: S3 Recovery Protection
description: Verify independently retained S3 copies before removing local Claude or Codex transcripts.
---

## Verify a second copy before removing a transcript

Keep original transcripts until an independent backup system has protected and
restored them. AgentsView can upload, search and recover encrypted history
without a second store. Removing an original with
[`s3-evict-native --apply`](/docs/commands/#reclaim-space-from-standalone-originals-on-a-mac)
requires two current restores and a signed retention receipt. The managed cache
command `s3-evict` has its own checks.

## Set up independent recovery

1. Use an encrypted archive and keep a current signed writer checkpoint.
   Preserve a recovery key offline. Give the verifier a reader key.
1. Have a separate backup system copy the complete archive to another
   S3-compatible endpoint using the same logical bucket name and object keys.
   Include the root mode marker, commits, payloads and inventories. Preserve
   older versions. A new revision can refer to old payloads.
1. Give the writing Mac read-only credentials for each verification endpoint.
   Keep the replica's write credentials, retention controls and receipt
   signing key off that Mac. Use independent administrative accounts. Two
   hostnames can resolve to the same store.
1. Test recovery with the primary unavailable. Where the backend versions
   objects, save the protected version IDs outside the writer's control. A
   newer version or a delete marker can hide retained bytes from the ordinary
   reader. Recover the verified versions to an isolated endpoint under the
   original logical name.
1. Use a trusted transfer to install the verifier's public policy. Fetch a fresh
   receipt from that verifier after the replica completes verification.
   Preview removal before applying it.

## Run the independent verifier

Run `agentsview source raw s3-protect` separately on an independent host. The
sender does not need the verifier to upload. Only the verifier can sign
receipts. No command installs a daemon, changes bucket policy or deletes an
object. Supervise one job per bucket with a local timer.

### Enroll a bucket

Choose a clean, versioned replica with a default COMPLIANCE lock. Use the same
bucket name at the two endpoints. Keep administration off both the writer and
the verifier. Set the default duration longer than the local minimum plus the
time between renewals. For example, with a 30-day minimum and a 90-day lock,
renew the oldest protected versions well before day 60. Renewing a receipt does
not extend a lock. New uploads do not refresh old objects such as the root
marker. Have a separate administrator extend protection on the **recorded
versions** or migrate and verify a new replica. Never replace an existing key to
renew it.

The verifier checks the first new version in each batch before uploading the
rest. If an upload lacks the required lock, stop verification and have the
storage administrator check the default policy and the affected version IDs.
Fixing the default alone leaves existing versions unchanged. Protect those exact
versions or migrate to a new replica, then verify again before removing any
originals.

```sh
export AWS_S3_ENDPOINT=https://primary.example
export AWS_REGION=auto
export AGENTSVIEW_S3_REPLICA_ENDPOINT=https://backup.example
export AGENTSVIEW_S3_REPLICA_REGION=us-east-1
agentsview source raw s3-protect init --state-dir ./protection \
  --s3-bucket example-history --minimum-remaining 720h
```

The directory must be new. Preserve `issuer.seed` only on the verifier or in an
offline backup. Transfer `policy.json` separately to trusted storage and install
it on the writer. Back up the verifier directory independently of the sender.
Reserve it for this job, including its temporary `stage` directory.

### Publish and check a receipt

Supply each role's `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY` and optional
`SESSION_TOKEN` with the prefix below. Use distinct key IDs. Give the verifier a
separate reader key and a private, authenticated copy of the writer's signed
checkpoint. Automate checkpoint delivery through a restricted file transfer that
publishes complete files atomically. Never give the writer access to the
verifier's state directory.

| Environment prefix             | Access                                                         |
| ------------------------------ | -------------------------------------------------------------- |
| `AGENTSVIEW_S3_VERIFY_`        | List and read the primary                                      |
| `AGENTSVIEW_S3_REPLICA_WRITE_` | Create replica objects                                         |
| `AGENTSVIEW_S3_REPLICA_`       | List versions, read exact versions and inspect their retention |

```sh
export AGENTSVIEW_S3_KEY_FILE=./keys/reader.json
export AGENTSVIEW_S3_CHECKPOINT=./inbox/checkpoint
agentsview source raw s3-protect run --state-dir ./protection
agentsview source raw s3-protect status --state-dir ./protection --warn-before 168h
```

A run verifies all encrypted history, restores the current heads and signed
snapshots and copies missing referenced keys with conditional creates. It reads
back the protected versions and checks recovery independently before signing. A
changed source, unexpected version, delete marker, insufficient retention,
missing previous dependency or failed restore blocks issuance. Interrupted
uploads can be retried. Only one process can run per state directory.

Reserve room for two encrypted copies plus temporary plaintext restores on a
private disk. Each verification reads the full archive. The defaults allow 64
GiB per encrypted copy (`--max-archive-bytes`), 500,000 keys per store and 30
minutes per command (`--timeout`). Measure the verification time and request
costs before scheduling. Schedule a run after the checkpoint arrives and before
removal. The receipt is valid for ten minutes after verification. A continuously
healthy outbox needs successful refreshes within that window.

Both `run` and `status` emit JSON. Alert on a nonzero exit, absent heartbeat or
`healthy: false`. The offline status check verifies the latest signed inventory
and deadline. It checks checkpoint freshness when `AGENTSVIEW_S3_CHECKPOINT` is
set. `--warn-before` adds a lead time to the minimum for this check only.
Monitor the timer separately in case it stops. A failed refresh clears the local
receipt after obtaining the lock. If the local disk fails, an older receipt may
still be readable. Export a receipt only after a successful run and status
check. Already delivered receipts remain usable until their signed expiry.

A new snapshot can leave the writer's checkpoint unchanged. Confirm the snapshot
ID is present in the protected inventory and rehearse recovery before relying on
it. The verifier cannot detect a snapshot that was lost before it first observed
it.

Preserve `records/<record>` under its original digest name away from the sender
before returning `receipt` to the writer. Each immutable record holds the signed
checkpoint, exact version inventory and its first signature. Keep the public
policy separate. Protect the history and state against rollback. An operator who
can replace the verifier's state or signing seed can undermine the guarantees.

### Restore when the primary is gone

Use a trusted policy, a previously saved record, the replica endpoint and
region, read-only replica credentials and the offline recovery key. Recovery
reads the version IDs named in the signed inventory, including when a newer
version hides the protected bytes. It needs no issuer key or live primary.
Receipt expiry stops local removal. It does not block restoration of surviving
versions.

```sh
export AGENTSVIEW_S3_KEY_FILE=./offline/recovery.json
agentsview source raw s3-protect recover ./recovered \
  --record-dir "./records/$RECORD" --policy ./offline/policy.json
```

The destination must be new. Use `--manifest ID` or `--snapshot ID` to recover a
historical selection. Recovery verifies the complete signed commit catalog and
fetches only the selected payloads. Preserve the catalog, version IDs, keys and
records together. Losing the offline key or a required object can make recovery
impossible. Rehearse regularly with the primary unavailable.

## Choose a retention policy

Set `AGENTSVIEW_S3_PROTECTION_PUBLIC_KEY` to a private JSON file with two
fields. `public_key` is the verifier's 32-byte Ed25519 public key encoded using
standard padded base64. It must differ from the archive writer's key.
`minimum_remaining_seconds` is a positive integer. Choose how long the copy must
remain protected **after local removal**. For example, 2592000 requires 30 days
of remaining protection even for an older object.

Set `AGENTSVIEW_S3_PROTECTION_RECEIPT` to the binary receipt. Store both files
in a private directory under the invoking user's control with file mode `0600`.
Each file is limited to 4096 bytes. Never accept a trust policy supplied by an
untrusted writer or by the receipt itself. Protect the local clock and
configuration. A process controlling that account could change this policy or
delete the originals directly.

## Contract for a receipt issuer

Before signing, independently authenticate the encrypted checkpoint and restore
its exact heads from the replica with a reader key. Verify that the retained
inventory covers the mode marker, full ancestry and all referenced objects,
including shared payloads and any promised snapshot inventories. Check the
retention of the actual versions used for recovery. Recheck the inventory for
changes after the restore. Refuse partial listings, expired dependencies,
mismatches and uncertainty. Keep dated inventories and recovery evidence outside
the sending machine.

A receipt consists of a 64-byte Ed25519 signature followed by a UTF-8 JSON
object. Sign the ASCII bytes `agentsview-replica-retention-v1`, a single zero
byte, and the exact JSON bytes, in that order. Do not reserialize the JSON after
signing. The JSON fields are required. Times are integer Unix seconds in UTC.

| Field               | Value                                                                                                      |
| ------------------- | ---------------------------------------------------------------------------------------------------------- |
| `bucket`            | Exact original bucket name                                                                                 |
| `endpoint`          | Canonical replica endpoint, lowercase scheme and host, no default port or trailing slash                   |
| `checkpoint_sha256` | Lowercase hex SHA-256 of the entire signed checkpoint file, including its signature                        |
| `inventory_sha256`  | Hex SHA-256 of the issuer's retained inventory identifying protected keys, versions, digests and deadlines |
| `verified_at`       | Time the independent verification completed                                                                |
| `expires_at`        | Exclusive end of receipt validity, at most 900 seconds after verification                                  |
| `retain_until`      | Earliest guaranteed retention deadline among all dependencies, at least through receipt expiry             |

The inventory digest identifies the issuer's audit record. The client trusts the
issuer's statement about retention. It independently validates the signed
checkpoint, its exact manifest and generation, the replica identity and the
restored file bytes. A checkpoint hash covers every pinned head, so updates to
any head require a fresh receipt.

## When removal is deferred

Check that both stores contain the same current revision and that both reader
credentials work. Refresh the receipt if the checkpoint advances or the receipt
expires. Extend protection at the storage layer if any object falls short of the
local minimum. Stop other writers before retrying. If a file was detached and
rollback could not restore its original name, preserve both files and run
`agentsview source raw s3-evict-native --recover` on the original Mac.
