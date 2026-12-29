---
last_edited: 2026-12-29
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

The verifier is an external service you operate. AgentsView does not run it,
copy your archive, or infer retention from a successful upload. Without an
independent verifier and receipt, keep your originals. Offline
`s3-evict-native --recover` remains available after interruption.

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
