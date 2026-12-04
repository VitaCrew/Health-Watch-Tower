# Original files on record revisions

Super Planet can store originals such as GLB models, videos, and PDFs in a private filesystem volume. PostgreSQL holds the file's metadata and links each file to the revision that references it. The default Compose deployment mounts the `watch-tower-files` volume on the API. For a standalone API, provision a private directory writable by the API user and set `WATCH_TOWER_FILES_DIR`. All API replicas sharing a database must see the same files. Keep this directory outside static web roots.

## Upload and attach

Use unpadded UTF-8 Base64URL for the domain path segment. For example, `notes` becomes `bm90ZXM`. Authenticate with the user's OIDC bearer and domain write consent. A managed collector uses its existing source bearer plus `X-Watch-Tower-Managed-Source: 1`. The collector must be allowed to write the registered record type.

1. Send JSON to `POST /files/v1/uploads/bm90ZXM`. Use a stable `request_key`, the registered `record_type`, `filename`, `media_type`, `byte_count`, and the lower-case hexadecimal `sha256` digest of the original bytes. The response supplies `file_id`, `upload_path`, `status`, and `expires_at`. A repeat with matching metadata returns the same file ID during the reservation.
2. Send the original bytes as the body of `PUT` to `upload_path` with the same authentication. The API streams and verifies the bytes before returning `ready`; a failed transfer can be retried using the same URL. A ready file remains immutable. The file size limit is 1 GiB. An unattached file expires one hour after reservation.
3. Send `attachment_ids` with the normal `write_data_record` creation or full update. For an existing record, include its ID and `expected_revision` as usual. Up to 20 verified files can be linked, with each file bound to a single record. Omit `attachment_ids` to carry the previous links forward, or submit an empty list to clear the links on the new revision. A replacement leaves earlier retained revisions pointing to the originals they used. For approval-protected records, submit the same fields to `propose_record_correction`; approve before the unattached files expire. An attachment update is a record revision and participates in existing record rule processing.

## Resume a transfer

Use `HEAD` on the reservation's `upload_path` with the same identity. It returns `Upload-Offset` and `Upload-Length`, in bytes. Start a `PATCH` with `Upload-Offset` set to that offset and send the next bytes in the request body. A successful `PATCH` returns `204` and the newly committed offset. On `409`, use the returned offset to recover from a stale retry. When the offset reaches the length, the file is available for attachment. If the final SHA-256 differs, the server returns `422` and retains the prior committed offset. A retry discards any uncommitted tail. Existing whole-file PUT clients can still use a fresh reservation.

## Compare and restore attachments

Call `get_record_attachments` with the current `revision` and an earlier `restore_attachments_from` to compare the two attachment sets. The current set is in `attachments` and the proposed set is in `restore_preview.attachments`. Apply through `write_data_record` with `operation: update_record`, `domain_id`, `record_type`, `id`, `expected_revision`, and `restore_attachments_from`. Omit attachment IDs, payload, timestamps and items. The operation creates a new revision that uses the old attachment set and keeps the current fields and items. Restoring an empty set clears the links. Approval-protected types use `propose_record_correction` with the same fields and a `request_key`. Both paths require read and write permission.

## Store previews and playback files

The uploader of a ready original that is attached to an active record can reserve a separate file by supplying `original_file_id`, `variant_role`, and an optional positive `variant_version` starting at 1. The caller or collector supplies the actual preview bytes. Choose `pdf_preview`, `video_poster` or `model_thumbnail` for PNG, JPEG or WebP. Use `playback` for MP4 or WebM. The API verifies the variant's bytes and lists ready variants under the original, newest generation first for each role. Each generation has its own ID, checksum and authenticated download path. Uploading a new generation leaves the original and earlier generations intact. The original's record access and physical erasure apply to its variants.

## Read and dispose

Call MCP `get_record_attachments` with `domain_id`, `record_id`, and `revision` to get file metadata and relative `download_path` values. The record revision MCP resource also includes the attachments when present. Send a `GET` to the download path with the authorized user's OIDC bearer. Downloads use the current record access policy. Send a single `Range: bytes=...` header for a `206` partial response. A valid unsatisfiable range returns `416`. A checksum ETag is available for conditional resume with `If-Range`. Managed-source tokens are for intake.

Ordinary record deletion blocks reads and retains history under the record's policy. Expiration or permanent erasure queues physical removal of all originals owned by the record. Unattached files are also removed after their reservation expires. The API retries file deletion. If an erasure returns `awaiting_file_deletion`, repeat the erasure command after cleanup until `erased` is true.

Take PostgreSQL and file snapshots together with writes paused. Restore the matching pair with public ingress disabled, then [reapply the erasure manifest](privacy-erasure-and-backup-restore.md#restore-a-database-backup). For offline cleanup, run `watch-tower-api cleanup-record-files` with the restored database and volume configured. It processes up to 100 queued deletions per run and reports `pending_files`. Finish pending deletion and recheck the manifest before opening ingress.

Use `watch-tower-api verify-record-files` with the same database and volume to verify retained bytes before opening ingress. It reports missing files, size and SHA-256 mismatches, and unexpected file IDs. Active reservations, expired reservations and pending deletes have separate statuses. It emits JSON and exits with an error when it finds a storage discrepancy. For a consistent snapshot of file and database state, pause uploads and cleanup during the audit.
