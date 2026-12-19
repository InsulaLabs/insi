# Blob removal handoff

This document is a removal brief for another agent. It inventories every place blob support currently exists and outlines the work at a high level. It is not product documentation.

## Goal

Remove blob storage from Insi so the product is values, cache, events, entities, and Raft clustering.

After removal:

- No public or private blob HTTP routes
- No per-node blob files or blob replication
- No blob CLI, client, or FWI blob APIs
- Disk quotas remain, and they apply to the value store
- Entity deletion cleans value-store keys for the deleted data scope
- All tests are updated: blob-only tests are deleted, and remaining tests no longer call blob APIs
- No data migration is required. There is no existing deploy to preserve or convert.

## Current blob architecture

Blobs are a second storage path beside Raft.

- **Metadata** lives in the Raft FSM under `blob:{data_scope_uuid}:{key}`
- **Bytes** live on each node at `{insiHome}/{nodeId}/blobs/{data_scope_uuid}/{sha256(key)}`
- Uploads and deletes are leader operations
- Followers replicate files after the `_:blob:uploaded` event by calling `GET /db/internal/v1/blob/download`
- Deletes write a tombstone, then a 30-second leader runner publishes `_:blob:deleted` so each node removes its local file
- Downloads are served from the contacted node's local file
- Blob routes use the `values` rate-limit category and count against `bytes_on_disk`

Raft snapshots include blob metadata because that metadata is in Badger. Snapshots do not include blob files. Catch-up of files depends on live events, and events older than 30 seconds are skipped by `EventReplayWindow` in `db/rft/fsm.go`.

Value-store keys and values are capped at `MaxValueSize` (1 MiB) in `db/core/core.go`. Blobs are the current path for larger payloads.

## Keep

These features stay. They are shared with blobs today, and they still belong to the value store after removal.

- Value store, cache, events, API keys, aliases, admin, join, process extension
- `bytes_on_disk` / `BytesOnDisk` limits and usage tracking
- Disk-limit response headers `X-Current-Disk-Usage` and `X-Disk-Usage-Limit`
- Client `ErrDiskLimitExceeded` handling in `client/client.go` and `client/common.go`
- Data-scope namespacing for values and events
- The entity tombstone runner itself, after its scan target is changed

## Required replacement work

Blob removal is incomplete unless these are done in the same change.

### 1. Entity deletion must clean value-store keys

`execTombstoneDeletion` in `db/core/core.go` currently iterates `blob:{data_scope_uuid}:` and publishes `_:blob:deleted`. Docs already note that value-store keys under `{data_scope_uuid}:` are not scanned.

After blobs are gone, the runner must delete keys with prefix `{data_scope_uuid}:` in batches, then continue with alias and key-metadata cleanup.

Relevant docs:

- `docs/api_keys.md`
- `docs/rate_limiting_and_security.md`

### 2. Update every test that mentions or uses blobs

Blob removal is incomplete if any test still uploads, downloads, iterates, or deletes blobs.

Required test work:

- Delete the dedicated blob suite
- Unhook that suite from the integration runner
- Rewrite disk-limit and key-deletion tests so they use the value store
- Update test coverage docs and `tests/ABOUT.md`
- Grep `tests/` afterward and confirm no remaining blob commands, files, or assertions

Keep disk-quota coverage. Change the mechanism from `insic blob upload` to `insic set`.

### 3. FWI filesystem needs an explicit decision

`entity.GetFS()` in `fwi/fwi.go` builds a VFS from the value store and blob store. `fwi/vfs.go` stores file bytes as blobs. `examples/fwi-fs/main.go` exercises that API. Docs already mark the VFS as not ready for general use.

Choose one:

- Remove `GetFS()`, `fwi/vfs.go`, and `examples/fwi-fs/`
- Reimplement VFS file bytes on the value store, accepting the 1 MiB value cap

Do not leave `GetFS()` calling a removed blob API.

### 4. Metrics JSON is a public shape

`GET /db/api/v1/admin/metrics/ops` currently returns `op_blobs`. Removing that field is a breaking change for any metrics consumer. Drop it from the server, models, CLI printer, and docs together.

## Inventory

### Server core

| Path | What to remove or change |
|------|--------------------------|
| `db/core/blob.go` | Entire blob service, handlers, replication, blob tombstone runner, internal download |
| `db/models/blob.go` | `models.Blob` metadata type |
| `db/core/core.go` | `blobService` field, `newBlobService`, start/stop, public `/db/api/v1/blob/*` routes, private `/db/internal/v1/blob/download`, blob branch of entity tombstone cleanup, `BlobMaxTombstoneLimit` if it becomes unused |
| `db/core/metrics.go` | `OP_Blobs`, `IndBlobsOp()`, blob sampling and log field |
| `db/models/metrics.go` | `op_blobs` JSON field |

Public routes currently registered in `Core.Run()`:

- `POST /db/api/v1/blob/set`
- `GET /db/api/v1/blob/get`
- `POST /db/api/v1/blob/delete`
- `GET /db/api/v1/blob/iterate/prefix`

Private route:

- `GET /db/internal/v1/blob/download?key=&scope=`

Blob service internals to delete with `db/core/blob.go`:

- Local directory creation under `{insiHome}/{nodeId}/blobs`
- Peer list built from `cluster.yaml`
- Upload handler: multipart parse, hash, local write, metadata `fsm.Set`, disk-usage bump, `_:blob:uploaded` publish
- Download handler: tombstone check, metadata check, `http.ServeFile` of the local path
- Delete handler: tombstone write, disk-usage decrement, `202 Accepted`
- Iterate handler: metadata prefix scan, tombstone filter
- Internal download handler used by followers
- Event subscribers for `_:blob:uploaded`, `_:blob:deleted`, and `{nodeId}:blob:retry`
- Leader blob-tombstone loop every 30 seconds

FSM keys and topics that exist only for blobs:

- `blob:{data_scope_uuid}:{key}` metadata
- `_:blob:tombstone:{metadata_key}`
- `_:blob:uploaded`
- `_:blob:deleted`
- `{nodeId}:blob:retry`

Constants defined in `db/core/blob.go` that are currently unused or blob-only and should leave with that file:

- `KeyPrimitiveBlobInstance`
- `KeyPrimitiveBlobTombstone`
- `KeyPrimitiveBlobTombstoneNodeFlag`
- `KeyPrefixBlobROS`
- `KeyPrefixNodeIdentityChallenge`

`db/core/core.go` still uses `CheckDiskUsage` and `AssignBytesToTD(..., StorageTargetDisk, ...)` for value-store writes. Keep those.

The loopback client in `Core.New` is created for cluster-internal calls and is passed into the blob service. After blob removal, confirm whether anything else still needs that client. If nothing does, remove the unused loopback client.

`GetObjectHttpClient()` on the Go client is used only by blob replication in `db/core/blob.go`.

### HTTP client

File: `client/client.go`

Remove:

- `UploadBlob`
- `GetBlob`
- `DeleteBlob`
- `IterateBlobKeysByPrefix`
- Blob-specific branches in upload/download redirect handling
- `db/api/v1/blob/iterate` from the 404-to-`ErrKeyNotFound` path
- `mime/multipart` usage if nothing else needs it
- `objectClient`, `ObjectClientTimeout`, and `GetObjectHttpClient()` if they become unused
- `ErrHashMismatch` if it is only used for blob downloads

Keep:

- Generic disk-limit handling on `400` responses, because value-store writes still return those headers
- `ErrConflict`, which is also used by setnx/cas; update the comment that currently mentions blobs

`client/common.go` treats `ErrHashMismatch` as a non-retryable error. Remove that branch if the error type goes away.

### CLI

File: `cmd/insic/main.go`

Remove:

- `blob` command dispatch
- Usage lines for `blob upload|download|delete|iterate`
- `handleBlob`, `handleBlobUpload`, `handleBlobDownload`, `handleBlobDelete`, `handleBlobIterate`
- `Blobs:` line in the admin ops printer

### FWI

Files: `fwi/fwi.go`, `fwi/vfs.go`

Remove or replace:

- `Blobs` interface
- `blobsImpl` and `GetBlobs()`
- `var _ Blobs = &blobsImpl{}`
- `GetFS()` dependency on blobs
- VFS blob reads, writes, and deletes in `fwi/vfs.go`
- `io` import in `fwi/fwi.go` if it is only used by blob methods

`examples/fwi-usage/main.go` does not use blobs. `examples/fwi-fs/main.go` does, through `GetFS()`.

### Runtime

`runtime/runtime.go` has leftover client names `setObject`, `getObject`, `deleteObject`, `iterateObject`, and `getObjectList`. Those names are unused object-era leftovers. They are not the blob API, but they can be cleaned up in the same pass if desired.

`cmd/insid` has no blob-specific code.

### On-disk layout

Each node currently creates and uses:

```text
{insiHome}/{nodeId}/blobs/{data_scope_uuid}/{sha256(key)}
```

After removal, new nodes should stop creating that directory. There is no existing deploy, so no blob-file sweeper, FSM key migration, or snapshot conversion is required.

### Rate limiting and quotas

Blob routes currently share the `values` IP limiter and the per-entity data RPS limit. No blob-specific limiter category exists in `cluster.yaml`.

Disk quota accounting currently includes both value-store bytes and blob bytes. After removal, `bytes_on_disk` remains and tracks value-store usage only.

### Events

Blob replication and deletion are implemented as Raft-published events. Removing blobs removes those internal topics. User-facing pub/sub stays.

`EventReplayWindow` in `db/rft/fsm.go` stays for user events. Blob catch-up comments or behavior tied to that window can go away with the blob service.

### Tests

Update the whole test tree. Deleting `blob.sh` alone is not enough, because other scripts still call blob commands.

Go unit tests currently have no blob cases. `make test` still needs to pass after the code removal. `badge/badge_test.go`, `db/tkv/impl_test.go`, and `extensions/process/procman/procman_test.go` do not mention blobs.

#### Delete

| Path | Why |
|------|-----|
| `tests/tkv-data-tests/blob.sh` | Dedicated blob lifecycle, iterate, download, multi-node file replication, and physical delete checks |

#### Unhook from the runner

`tests/run-all.sh` currently:

- Copies every file from `tkv-data-tests/`, including `blob.sh`
- Runs `blob.sh` as the last integration script

Remove the `blob.sh` invocation. After `blob.sh` is deleted, the copy step will no longer pick it up.

`tests/ABOUT.md` currently says the suite runs ten scenarios and lists blob storage as its own category. Update the scenario count, category list, disk-quota description, and any other blob wording.

#### Rewrite scripts that still use blobs

`tests/tkv-data-tests/usage.sh`

- `test_disk_usage_limit` uploads blobs to prove disk quotas
- Rewrite that function to use value-store `set` / oversized values
- Keep the same quota assertions: initial zero usage, reject over-limit writes, no usage on failure, track successful writes, reject cumulative overflow
- `test_value_store_disk_usage_tracking` already uses the value store and can stay

`tests/tkv-data-tests/api-keys.sh`

- `test_alias_shared_limits` uploads a blob with the alias and parent key to prove shared disk limits. Rewrite it to `set` a value larger than the disk limit.
- `test_blob_cleanup_on_parent_deletion` uploads a blob, checks files on every node, deletes the parent key, then checks that blob files are gone. Replace this with a value-store cleanup test: write a key, delete the parent API key, wait for the tombstone runner, then assert the value is gone.
- Remove the `test_blob_cleanup_on_parent_deletion` call from `main`
- `test_api_key_limits` and `test_api_get_limits_for_other_key` only set and read disk-limit numbers. They can stay.

#### Update coverage docs

| Path | Action |
|------|--------|
| `tests/tkv-data-tests/usage-test-coverage.md` | Change the disk-limit section from blob uploads to value-store writes |
| `tests/tkv-data-tests/api-test-coverage.md` | Change shared-limit and data-deletion notes so they no longer mention blobs |

#### Leave unchanged unless a grep finds blob text

These current test files do not mention blobs:

- `tests/tkv-data-tests/crud-iter.sh`
- `tests/tkv-data-tests/cas-setnx.sh`
- `tests/tkv-data-tests/insight.sh`
- `tests/tkv-data-tests/metrics.sh`
- `tests/tkv-data-tests/metrics.md`
- `tests/tkv-cache-tests/get-set-delete.sh`
- `tests/tkv-cache-tests/cache-cas-setnx.sh`
- `tests/tkv-event-tests/events.sh`
- `tests/tkv-event-tests/events-purge-advanced.sh`
- `tests/tkv-event-tests/events-test-coverage.md`
- `tests/test-cluster.yaml`

Integration tests still start a 3-node cluster with `insid --host`. That harness can stay.

#### Test verification

After the test updates:

- `rg -n -i 'blob' tests` returns no matches
- `tests/tkv-data-tests/blob.sh` is gone
- `tests/run-all.sh` does not invoke `blob.sh`
- Disk-limit tests still exist and use value-store writes
- Parent-key deletion still proves entity data cleanup, using value-store keys
- `cd tests && bash run-all.sh` passes

### Docs and README

Update or delete blob references in:

- `README.md` — product summary, feature list, blob endpoint section, docs index, architecture bullets
- `docs/blob.md` — delete the file
- `docs/cli.md` — blob commands
- `docs/client.md` — public binding list, multipart note, blob section, `op_blobs` example
- `docs/admin_and_system_apis.md` — `op_blobs` in the metrics example
- `docs/fwi.md` — blob and VFS sections
- `docs/configuration.md` — `insiHome` description and `{nodeId}/blobs/...` layout
- `docs/clustering_and_distribution.md` — leader blob GC, write/read lists, internal blob download, data layout, backup notes
- `docs/operational_guide.md` — internal blob download, metrics fields, blob log signals, data layout, backup notes
- `docs/api_keys.md` — disk-usage description, data RPS description, tombstone cleanup steps
- `docs/rate_limiting_and_security.md` — values limiter, data RPS, public routes, tombstone notes
- `docs/value_store_and_cache.md` — keep disk-limit headers; they still apply to values

### Historical and non-product files

These mention blobs and are optional cleanup. They are not required for the product to compile or run.

- `x/1.blob-post.md`
- `x/0.how-hard-can-it-be.md` if it mentions blobs
- `x/x-post.md` if it mentions blobs
- `x/client-analysis/sticky-client.md`
- `x/fw-stress-0-june-21.log`

Leave them unless the removal task also asks for a clean tree.

## Suggested order of work

1. Replace entity tombstone cleanup so deleted scopes lose value-store keys.
2. Remove server blob routes, blob service, blob model, and blob metrics.
3. Remove client, CLI, and FWI blob APIs. Resolve `GetFS()` in the same step.
4. Update all tests: delete `blob.sh`, unhook it from `run-all.sh`, rewrite remaining blob-using scripts, and update test docs.
5. Update README and docs. Delete `docs/blob.md`.
6. Grep the tree for leftover `blob`, `Blob`, `op_blobs`, and `/blob/` references, including `tests/`.
7. Run `make test` and `cd tests && bash run-all.sh`.

## Verification

The removal is done when all of the following are true:

- `insid` starts a cluster with no blob routes and no blob service
- `GET /db/api/v1/blob/get` and the other blob routes return not found
- `insic blob ...` is gone from help and command dispatch
- Go client and FWI no longer export blob methods
- Value-store set/get/delete/iterate, cache, events, API keys, aliases, and admin still work
- Disk limits still reject oversized value-store writes
- Deleting an API key eventually removes that entity's value-store keys
- `make test` passes
- `cd tests && bash run-all.sh` passes without `blob.sh`
- `rg -n -i 'blob' tests` returns no matches
- Product docs no longer describe blob storage as a supported feature
- No migration scripts or leftover-data cleanup steps were added

## Out of scope

This handoff does not include:

- Raising `MaxValueSize`
- Adding a replacement large-object store
- Cluster membership resize, node shutdown APIs, or lite nodes
- Data migration, blob-file sweepers, or conversion of existing cluster stores. There is no existing deploy.

If large payloads still matter after blobs are gone, that is a separate product decision.
